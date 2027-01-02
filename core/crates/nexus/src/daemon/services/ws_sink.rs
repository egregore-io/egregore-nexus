//! Daemon event-sink projection and gateway publication.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use crate::daemon::chat_history::Destination;
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;
use uuid::Uuid;

use nexus_contracts::{
    EventSink, GatewayProjectionEffect, GatewayProjectionKind, Notification, WsEvent,
    JSONRPC_VERSION,
};
use nexus_store::repos::{
    AgentAccessGrants, AgentRuntimes, Agents, AppendOutcome, ChildStreamBounds, ChildStreamEvents,
    DaemonState, IdentitySessions, Sessions,
};
use nexus_store::Store;

use crate::daemon::transcript_archive::archive_codex_once;

const MAX_PROJECTION_REREAD_ATTEMPTS: usize = 8;
const MAX_STEP_CACHE_ENTRIES: usize = 4_096;

#[derive(Clone)]
struct OpenStepEntry {
    kind: &'static str,
    stamp: nexus_store::repos::StepStamp,
}

#[derive(Default)]
struct StepStampCache {
    by_dedup_key: HashMap<(String, String, String), nexus_store::repos::StepStamp>,
    open_step: HashMap<(String, String), OpenStepEntry>,
}

impl StepStampCache {
    fn get_by_dedup(
        &self,
        session_id: &str,
        helper_key: &str,
        dedup_key: &str,
    ) -> Option<nexus_store::repos::StepStamp> {
        self.by_dedup_key
            .get(&(
                session_id.to_string(),
                helper_key.to_string(),
                dedup_key.to_string(),
            ))
            .cloned()
    }

    fn get_open_same_kind(
        &self,
        session_id: &str,
        helper_key: &str,
        kind: &'static str,
    ) -> Option<nexus_store::repos::StepStamp> {
        // Only streamed text and thinking deltas may share an open step without an ID;
        // consecutive ID-less messages or tool calls must always receive distinct step numbers.
        if !matches!(kind, "text" | "thinking") {
            return None;
        }
        self.open_step
            .get(&(session_id.to_string(), helper_key.to_string()))
            .filter(|entry| entry.kind == kind)
            .map(|entry| entry.stamp.clone())
    }

    fn record(
        &mut self,
        session_id: &str,
        helper_key: &str,
        kind: &'static str,
        dedup_key: Option<&str>,
        stamp: nexus_store::repos::StepStamp,
    ) {
        if let Some(dk) = dedup_key {
            if self.by_dedup_key.len() >= MAX_STEP_CACHE_ENTRIES {
                self.by_dedup_key.clear();
            }
            self.by_dedup_key.insert(
                (
                    session_id.to_string(),
                    helper_key.to_string(),
                    dk.to_string(),
                ),
                stamp.clone(),
            );
        }
        if self.open_step.len() >= MAX_STEP_CACHE_ENTRIES {
            self.open_step.clear();
        }
        self.open_step.insert(
            (session_id.to_string(), helper_key.to_string()),
            OpenStepEntry { kind, stamp },
        );
    }

    fn clear_open(&mut self, session_id: &str, helper_key: &str) {
        self.open_step
            .remove(&(session_id.to_string(), helper_key.to_string()));
        self.by_dedup_key
            .retain(|(sid, hkey, _), _| sid != session_id || hkey != helper_key);
    }
}

const MAX_SEALED_TURNS_PER_LANE: usize = 64;
const MAX_TOOL_CALL_OWNERS: usize = 4_096;
const MAX_TURN_LANES: usize = 1_024;

#[derive(Clone, Debug)]
struct ActiveLaneTurn {
    turn_id: String,
    next_piece_seq: u64,
    producer_turn_id: Option<String>,
    client_message_id: Option<String>,
    accepted_client_message_ids: Vec<String>,
    stop_requested: bool,
    incomplete_continuation: bool,
    resumed_native: bool,
}

#[derive(Clone, Debug)]
struct SealedLaneTurn {
    turn_id: String,
    producer_turn_id: Option<String>,
    client_message_id: Option<String>,
    #[allow(dead_code)]
    closed_by_stop: bool,
    #[allow(dead_code)]
    piece_count: u64,
}

#[derive(Default)]
struct LaneTurnSlot {
    active: Option<ActiveLaneTurn>,
    sealed: VecDeque<SealedLaneTurn>,
    pending_native_stop_ends: VecDeque<String>,
}

impl LaneTurnSlot {
    fn is_sealed_turn_id(&self, tid: &str) -> bool {
        self.sealed.iter().any(|s| s.turn_id == tid)
    }

    fn sealed_turn_id_by_producer(&self, pid: &str) -> Option<String> {
        self.sealed
            .iter()
            .rev()
            .find(|s| s.producer_turn_id.as_deref() == Some(pid))
            .map(|s| s.turn_id.clone())
    }

    fn sealed_turn_id_by_client_message(&self, cid: &str) -> Option<String> {
        self.sealed
            .iter()
            .rev()
            .find(|s| s.client_message_id.as_deref() == Some(cid))
            .map(|s| s.turn_id.clone())
    }

    fn remove_pending_stop_marker(&mut self, tid: &str) {
        if let Some(pos) = self.pending_native_stop_ends.iter().position(|x| x == tid) {
            self.pending_native_stop_ends.remove(pos);
        }
    }

    fn push_sealed(&mut self, sealed: SealedLaneTurn) {
        self.sealed.push_back(sealed);
        while self.sealed.len() > MAX_SEALED_TURNS_PER_LANE {
            self.sealed.pop_front();
        }
    }
}

#[derive(Default)]
struct TurnLaneRegistry {
    lanes: HashMap<(String, String), LaneTurnSlot>,
    tool_call_owner: HashMap<(String, String, String), String>,
    pending_client_turn_keys: VecDeque<(String, String, String)>,
}

enum TurnAdmission {
    Drop,
    NonTurn,
    LateAfterEnd,
    StandaloneSettlement,
    TurnPiece,
}

fn is_interrupted_end_status(status: Option<&str>) -> bool {
    matches!(
        status.map(str::trim),
        Some("interrupted" | "cancelled" | "canceled" | "stopped" | "aborted")
    )
}

fn is_turn_numbered_kind(kind: nexus_contracts::AgentUpdateKind, data: &serde_json::Value) -> bool {
    use nexus_contracts::AgentUpdateKind;
    if is_empty_text_or_thinking(kind, data) {
        return false;
    }
    match kind {
        AgentUpdateKind::UserInput
        | AgentUpdateKind::Text
        | AgentUpdateKind::Thinking
        | AgentUpdateKind::ToolCall
        | AgentUpdateKind::Plan
        | AgentUpdateKind::Compaction
        | AgentUpdateKind::TurnEnd => true,
        AgentUpdateKind::DeliveryStatus => {
            data.get("kind").and_then(serde_json::Value::as_str) == Some("turn_error")
        }
        AgentUpdateKind::Commands => false,
    }
}

impl TurnLaneRegistry {
    fn active_turn_id(&self, session_id: &str, helper_key: &str) -> Option<String> {
        self.lanes
            .get(&(session_id.to_string(), helper_key.to_string()))
            .and_then(|slot| slot.active.as_ref())
            .map(|a| a.turn_id.clone())
    }

    fn is_sealed(&self, session_id: &str, helper_key: &str, turn_id: &str) -> bool {
        self.lanes
            .get(&(session_id.to_string(), helper_key.to_string()))
            .is_some_and(|slot| slot.is_sealed_turn_id(turn_id))
    }

    fn stale_turn_to_close_for_client_message_binding(
        &self,
        session_id: &str,
        client_message_id: &str,
        producer_turn_id: &str,
    ) -> Option<String> {
        let cmsg_id = client_message_id.trim();
        let prod_tid = producer_turn_id.trim();
        if cmsg_id.is_empty() || prod_tid.is_empty() {
            return None;
        }
        let slot = self
            .lanes
            .get(&(session_id.to_string(), String::new()))?;
        // Never cut active turn B if this clientMessageId belongs to an already-sealed turn A.
        if slot
            .sealed
            .iter()
            .any(|s| s.client_message_id.as_deref() == Some(cmsg_id))
        {
            return None;
        }
        let active = slot.active.as_ref()?;
        if active.client_message_id.as_deref() == Some(cmsg_id) {
            return None;
        }
        // Only cut active turn A when cmsg_id was accepted while A was open AND the completion
        // owner minted a distinct producer_turn_id (proving a new turn, not a mid-turn steer).
        if active.accepted_client_message_ids.iter().any(|c| c == cmsg_id)
            && active
                .producer_turn_id
                .as_deref()
                .is_some_and(|old_pid| old_pid != prod_tid)
        {
            return Some(active.turn_id.clone());
        }
        None
    }

    fn bind_producer_turn_id_for_client_message(
        &mut self,
        session_id: &str,
        client_message_id: &str,
        producer_turn_id: &str,
        seed_if_idle: bool,
    ) {
        let cmsg_id = client_message_id.trim();
        let prod_tid = producer_turn_id.trim();
        if cmsg_id.is_empty() || prod_tid.is_empty() {
            return;
        }
        let lane_key = (session_id.to_string(), String::new());
        if let Some(slot) = self.lanes.get_mut(&lane_key) {
            if let Some(active) = slot.active.as_mut() {
                if active.client_message_id.as_deref() == Some(cmsg_id) {
                    if active.producer_turn_id.is_none() {
                        active.producer_turn_id = Some(prod_tid.to_string());
                    }
                    return;
                }
            }
            if let Some(sealed) = slot
                .sealed
                .iter_mut()
                .rev()
                .find(|s| s.client_message_id.as_deref() == Some(cmsg_id))
            {
                if sealed.producer_turn_id.is_none() {
                    sealed.producer_turn_id = Some(prod_tid.to_string());
                }
                return;
            }
            if seed_if_idle && slot.active.is_none() {
                slot.active = Some(ActiveLaneTurn {
                    turn_id: format!("turn_{}", Uuid::new_v4()),
                    next_piece_seq: 1,
                    producer_turn_id: Some(prod_tid.to_string()),
                    client_message_id: Some(cmsg_id.to_string()),
                    accepted_client_message_ids: vec![cmsg_id.to_string()],
                    stop_requested: false,
                    incomplete_continuation: false,
                    resumed_native: false,
                });
                return;
            }
        }
        if !self
            .pending_client_turn_keys
            .iter()
            .any(|(sid, cid, _)| sid == session_id && cid == cmsg_id)
        {
            self.pending_client_turn_keys.push_back((
                session_id.to_string(),
                cmsg_id.to_string(),
                prod_tid.to_string(),
            ));
            while self.pending_client_turn_keys.len() > 256 {
                self.pending_client_turn_keys.pop_front();
            }
        }
    }

    fn peek_pending_client_turn_key(
        &self,
        session_id: &str,
        client_message_id: &str,
    ) -> Option<String> {
        self.pending_client_turn_keys
            .iter()
            .rev()
            .find(|(sid, cid, _)| sid == session_id && cid == client_message_id)
            .map(|(_, _, pid)| pid.clone())
    }

    fn take_pending_client_turn_key(
        &mut self,
        session_id: &str,
        client_message_id: &str,
    ) -> Option<String> {
        let pos = self
            .pending_client_turn_keys
            .iter()
            .rposition(|(sid, cid, _)| sid == session_id && cid == client_message_id)?;
        self.pending_client_turn_keys
            .remove(pos)
            .map(|(_, _, pid)| pid)
    }

    fn mark_stop_requested(
        &mut self,
        session_id: &str,
        helper_key: &str,
        target_turn_id: Option<&str>,
    ) {
        if let Some(slot) = self
            .lanes
            .get_mut(&(session_id.to_string(), helper_key.to_string()))
        {
            if let Some(active) = slot.active.as_mut() {
                if target_turn_id.is_none_or(|t| t == active.turn_id) {
                    active.stop_requested = true;
                }
            }
        }
    }

    fn admit_and_stamp(
        &mut self,
        session_id: &str,
        helper_key: &str,
        kind: nexus_contracts::AgentUpdateKind,
        data: &mut serde_json::Value,
    ) -> TurnAdmission {
        use nexus_contracts::AgentUpdateKind;

        let synthetic_stop = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_syntheticStop"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let wildcard_idle = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_wildcardIdle"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let no_pending_stop_marker = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_noPendingStopMarker"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let target_turn_id = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_targetTurnId"))
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
        let proven_boundary = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_provenBoundary"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let proven_pre_write_settlement = data
            .as_object_mut()
            .and_then(|obj| obj.remove("_provenPreWriteSettlement"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        // Reserved strictly for internal TurnAdmission::StandaloneSettlement stream_events rows.
        if let Some(obj) = data.as_object_mut() {
            obj.remove("standaloneSettlement");
        }
        let scoped_after_end = data
            .get("scopedAfterEnd")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);

        if scoped_after_end {
            return TurnAdmission::LateAfterEnd;
        }

        if !is_turn_numbered_kind(kind, data) {
            return TurnAdmission::NonTurn;
        }

        if self.lanes.len() >= MAX_TURN_LANES
            && !self
                .lanes
                .contains_key(&(session_id.to_string(), helper_key.to_string()))
        {
            self.lanes.retain(|_, slot| slot.active.is_some());
        }
        let lane_key = (session_id.to_string(), helper_key.to_string());
        let incoming_tid = first_non_empty_str(data, &["turnId", "turn_id"]);
        let incoming_cmsg_id = first_non_empty_str(data, &["clientMessageId", "client_message_id"]);
        let incoming_prod_tid = first_non_empty_str(
            data,
            &["producerTurnId", "runId", "run_id"],
        )
        .or_else(|| {
            if kind == AgentUpdateKind::UserInput && helper_key.is_empty() {
                incoming_cmsg_id
                    .as_deref()
                    .and_then(|cid| self.take_pending_client_turn_key(session_id, cid))
            } else {
                None
            }
        })
        .or_else(|| incoming_tid.clone());
        // Adoption marks a missing opener until the harness sees a user
        // message. Here we have proved that opener and its persisted prefix.
        if !synthetic_stop && data["status"] != "incomplete" && data["incomplete"] != true
            && data["dropped"] != true
            && self.lanes.get(&lane_key).and_then(|lane| lane.active.as_ref()).is_some_and(|active| {
            active.resumed_native && !matches!((&active.producer_turn_id, &incoming_prod_tid),
                (Some(a), Some(b)) if a != b)
        }) {
            if let Some(obj) = data.as_object_mut() {
                obj.remove("incompleteContinuation");
            }
        }
        let incoming_incomplete = data
            .get("incompleteContinuation")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);

        // 1. Check ToolCall ownership against sealed turns so a late terminal tool result from
        //    stopped turn A never contaminates turn B or reopens Presence::Busy.
        if kind == AgentUpdateKind::ToolCall {
            if let Some(tool_id) = first_non_empty_str(data, &["toolCallId", "tool_call_id", "id"])
            {
                let owner_key = (
                    session_id.to_string(),
                    helper_key.to_string(),
                    tool_id.clone(),
                );
                if let Some(owner_tid) = self.tool_call_owner.get(&owner_key).cloned() {
                    let is_sealed_owner = self.lanes.get(&lane_key).is_some_and(|slot| {
                        slot.is_sealed_turn_id(&owner_tid)
                            && slot.active.as_ref().map(|a| a.turn_id.as_str())
                                != Some(owner_tid.as_str())
                    });
                    if is_sealed_owner {
                        if let Some(obj) = data.as_object_mut() {
                            obj.insert(
                                "turnId".to_string(),
                                serde_json::Value::String(owner_tid),
                            );
                            obj.insert("lateAfterEnd".to_string(), serde_json::Value::Bool(true));
                            obj.remove("pieceSeq");
                            obj.remove("pieceCount");
                        }
                        return TurnAdmission::LateAfterEnd;
                    }
                }
            }
        }

        let slot = self.lanes.entry(lane_key.clone()).or_default();

        // 2. Terminal `TurnEnd` handling (both synthetic-stop and native, plus Stop-A / Start-B).
        if kind == AgentUpdateKind::TurnEnd {
            let status_str = data
                .get("status")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);

            if synthetic_stop {
                let target = target_turn_id.as_deref();
                if let Some(tid) = target {
                    if slot.is_sealed_turn_id(tid) {
                        return TurnAdmission::Drop;
                    }
                    if slot.active.as_ref().map(|a| a.turn_id.as_str()) != Some(tid) {
                        return TurnAdmission::Drop;
                    }
                } else if !wildcard_idle {
                    return TurnAdmission::Drop;
                }
                let Some(mut active) = slot.active.take() else {
                    return TurnAdmission::Drop;
                };
                let seq = active.next_piece_seq;
                active.next_piece_seq = seq.saturating_add(1);
                let tid = active.turn_id.clone();
                let incomplete = active.incomplete_continuation || incoming_incomplete;
                slot.push_sealed(SealedLaneTurn {
                    turn_id: tid.clone(),
                    producer_turn_id: active.producer_turn_id.clone(),
                    client_message_id: active.client_message_id.clone(),
                    closed_by_stop: true,
                    piece_count: seq,
                });
                if !no_pending_stop_marker {
                    slot.pending_native_stop_ends.push_back(tid.clone());
                    while slot.pending_native_stop_ends.len() > 16 {
                        slot.pending_native_stop_ends.pop_front();
                    }
                }
                stamp_turn_fields(
                    data,
                    &tid,
                    seq,
                    Some(seq),
                    incomplete,
                    active.producer_turn_id.as_deref(),
                );
                return TurnAdmission::TurnPiece;
            }

            // Native TurnEnd: drop if it explicitly names an already-sealed turn by turnId,
            // producerTurnId, or clientMessageId, removing ONLY that matched turn's pending stop
            // marker (never spending another stopped turn's marker).
            if let Some(ref tid) = incoming_tid {
                if slot.is_sealed_turn_id(tid) {
                    slot.remove_pending_stop_marker(tid);
                    return TurnAdmission::Drop;
                }
            }
            if let Some(ref pid) = incoming_prod_tid {
                if slot
                    .active
                    .as_ref()
                    .and_then(|a| a.producer_turn_id.as_deref())
                    != Some(pid.as_str())
                {
                    if let Some(matched_tid) = slot.sealed_turn_id_by_producer(pid) {
                        slot.remove_pending_stop_marker(&matched_tid);
                        return TurnAdmission::Drop;
                    }
                }
            }
            if let Some(ref cid) = incoming_cmsg_id {
                if slot
                    .active
                    .as_ref()
                    .and_then(|a| a.client_message_id.as_deref())
                    != Some(cid.as_str())
                {
                    if let Some(matched_tid) = slot.sealed_turn_id_by_client_message(cid) {
                        slot.remove_pending_stop_marker(&matched_tid);
                        return TurnAdmission::Drop;
                    }
                }
            }

            let interrupted = is_interrupted_end_status(status_str.as_deref());

            // Proven pre-write prompt settlement (stopped between claim and first write):
            // preserve for Gateway/WS without consuming pending native stop markers or sealing an
            // unrelated active foreground turn.
            if proven_pre_write_settlement {
                let tid = format!("turn_{}", Uuid::new_v4());
                slot.push_sealed(SealedLaneTurn {
                    turn_id: tid.clone(),
                    producer_turn_id: incoming_prod_tid.clone(),
                    client_message_id: incoming_cmsg_id.clone(),
                    closed_by_stop: interrupted,
                    piece_count: 1,
                });
                stamp_turn_fields(
                    data,
                    &tid,
                    1,
                    Some(1),
                    incoming_incomplete,
                    incoming_prod_tid.as_deref(),
                );
                return if slot.active.is_some() {
                    TurnAdmission::StandaloneSettlement
                } else {
                    TurnAdmission::TurnPiece
                };
            }

            // No active turn open: consume pending stop marker if any, drop standalone TurnEnd unless proven.
            if slot.active.is_none() {
                if !proven_boundary {
                    if (incoming_tid.is_none()
                        && incoming_prod_tid.is_none()
                        && incoming_cmsg_id.is_none())
                        || interrupted
                        || status_str.is_none()
                    {
                        let _ = slot.pending_native_stop_ends.pop_front();
                    }
                    return TurnAdmission::Drop;
                }
                let tid = format!("turn_{}", Uuid::new_v4());
                slot.push_sealed(SealedLaneTurn {
                    turn_id: tid.clone(),
                    producer_turn_id: incoming_prod_tid.clone(),
                    client_message_id: incoming_cmsg_id.clone(),
                    closed_by_stop: interrupted,
                    piece_count: 1,
                });
                stamp_turn_fields(
                    data,
                    &tid,
                    1,
                    Some(1),
                    incoming_incomplete,
                    incoming_prod_tid.as_deref(),
                );
                return TurnAdmission::TurnPiece;
            }

            // Active turn B is open: enforce strict equality on explicit turn/producer/client IDs,
            // and drop late untagged interrupted ends while a prior synthetic stop is pending.
            if let Some(active_ref) = slot.active.as_ref() {
                let explicitly_matches_active = incoming_tid.as_deref()
                    == Some(active_ref.turn_id.as_str())
                    || (incoming_prod_tid.is_some()
                        && active_ref.producer_turn_id == incoming_prod_tid)
                    || (incoming_cmsg_id.is_some()
                        && active_ref.client_message_id == incoming_cmsg_id);
                let explicitly_mismatches_active = incoming_tid
                    .as_deref()
                    .is_some_and(|tid| tid != active_ref.turn_id.as_str())
                    || (incoming_prod_tid.is_some()
                        && active_ref.producer_turn_id.is_some()
                        && active_ref.producer_turn_id != incoming_prod_tid)
                    || (incoming_cmsg_id.is_some()
                        && active_ref.client_message_id.is_some()
                        && active_ref.client_message_id != incoming_cmsg_id);
                if !explicitly_matches_active && explicitly_mismatches_active {
                    // A proven interrupted prompt settlement for another admitted prompt on this
                    // lane (e.g. multiple interrupted prompts settling out of order while an
                    // earlier prompt still owns the active slot) must still publish without
                    // sealing the unrelated active foreground turn.
                    let is_admitted_cmsg = incoming_cmsg_id.as_deref().is_some_and(|cid| {
                        active_ref
                            .accepted_client_message_ids
                            .iter()
                            .any(|c| c == cid)
                    });
                    if proven_boundary && interrupted && is_admitted_cmsg {
                        let tid = format!("turn_{}", Uuid::new_v4());
                        slot.push_sealed(SealedLaneTurn {
                            turn_id: tid.clone(),
                            producer_turn_id: incoming_prod_tid.clone(),
                            client_message_id: incoming_cmsg_id.clone(),
                            closed_by_stop: true,
                            piece_count: 1,
                        });
                        stamp_turn_fields(
                            data,
                            &tid,
                            1,
                            Some(1),
                            incoming_incomplete,
                            incoming_prod_tid.as_deref(),
                        );
                        return TurnAdmission::StandaloneSettlement;
                    }
                    return TurnAdmission::Drop;
                }
                let is_untagged = incoming_tid.is_none()
                    && incoming_prod_tid.is_none()
                    && incoming_cmsg_id.is_none();
                if is_untagged && !slot.pending_native_stop_ends.is_empty() && interrupted {
                    let _ = slot.pending_native_stop_ends.pop_front();
                    return TurnAdmission::Drop;
                }
                if explicitly_matches_active || !interrupted {
                    slot.pending_native_stop_ends.clear();
                }
            }

            let mut active = slot.active.take().expect("active turn checked above");
            let seq = active.next_piece_seq;
            active.next_piece_seq = seq.saturating_add(1);
            let tid = active.turn_id.clone();
            let incomplete = active.incomplete_continuation || incoming_incomplete;
            slot.push_sealed(SealedLaneTurn {
                turn_id: tid.clone(),
                producer_turn_id: active.producer_turn_id.clone(),
                client_message_id: active.client_message_id.clone(),
                closed_by_stop: active.stop_requested || interrupted,
                piece_count: seq,
            });
            stamp_turn_fields(
                data,
                &tid,
                seq,
                Some(seq),
                incomplete,
                active.producer_turn_id.as_deref(),
            );
            return TurnAdmission::TurnPiece;
        }

        // 3. Explicit late piece targeting a sealed turn (e.g. post-end error notice).
        if let Some(ref tid) = incoming_tid {
            if slot.is_sealed_turn_id(tid)
                && slot.active.as_ref().map(|a| a.turn_id.as_str()) != Some(tid.as_str())
            {
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("lateAfterEnd".to_string(), serde_json::Value::Bool(true));
                    obj.remove("pieceSeq");
                    obj.remove("pieceCount");
                }
                return TurnAdmission::LateAfterEnd;
            }
        }

        // 4. Compaction without a running turn is a standalone lifecycle event, NOT a numbered
        //    turn (never mints a turnId/pieceSeq or opens an unclosed turn). Within a running turn
        //    it stays a numbered piece of that turn.
        if kind == AgentUpdateKind::Compaction && slot.active.is_none() {
            if let Some(obj) = data.as_object_mut() {
                obj.remove("turnId");
                obj.remove("turn_id");
                obj.remove("pieceSeq");
                obj.remove("piece_seq");
                obj.remove("pieceCount");
                obj.remove("piece_count");
            }
            return TurnAdmission::NonTurn;
        }

        // 5. Ordinary numbered turn piece: mint active Core turnId if none is open.
        //    (No turn is ever sealed here without its own numbered `turn_end`; a new prompt
        //    carrying a distinct `producerTurnId` emits a real numbered `turn_end` in `emit()`
        //    first, while a mid-turn steer sharing the same key stays inside the same turn.)
        let active = slot.active.get_or_insert_with(|| ActiveLaneTurn {
            turn_id: format!("turn_{}", Uuid::new_v4()),
            next_piece_seq: 1,
            producer_turn_id: incoming_prod_tid.clone(),
            client_message_id: incoming_cmsg_id.clone(),
            accepted_client_message_ids: incoming_cmsg_id.iter().cloned().collect(),
            stop_requested: false,
            incomplete_continuation: incoming_incomplete,
            resumed_native: false,
        });
        if incoming_incomplete {
            active.incomplete_continuation = true;
        }
        if active.producer_turn_id.is_none() && incoming_prod_tid.is_some() {
            active.producer_turn_id = incoming_prod_tid.clone();
        }
        if let Some(ref cid) = incoming_cmsg_id {
            if active.client_message_id.is_none() {
                active.client_message_id = Some(cid.clone());
            }
            if kind == AgentUpdateKind::UserInput
                && !active.accepted_client_message_ids.iter().any(|c| c == cid)
                && active.accepted_client_message_ids.len() < 32
            {
                active.accepted_client_message_ids.push(cid.clone());
            }
        }
        let seq = active.next_piece_seq;
        active.next_piece_seq = seq.saturating_add(1);
        let tid = active.turn_id.clone();
        let incomplete = active.incomplete_continuation;
        let producer = active.producer_turn_id.clone();

        if kind == AgentUpdateKind::ToolCall {
            if let Some(tool_id) = first_non_empty_str(data, &["toolCallId", "tool_call_id", "id"])
            {
                if self.tool_call_owner.len() >= MAX_TOOL_CALL_OWNERS {
                    self.tool_call_owner.clear();
                }
                self.tool_call_owner.insert(
                    (session_id.to_string(), helper_key.to_string(), tool_id),
                    tid.clone(),
                );
            }
        }

        stamp_turn_fields(data, &tid, seq, None, incomplete, producer.as_deref());
        TurnAdmission::TurnPiece
    }
}

fn stamp_turn_fields(
    data: &mut serde_json::Value,
    turn_id: &str,
    piece_seq: u64,
    piece_count: Option<u64>,
    incomplete_continuation: bool,
    producer_turn_id: Option<&str>,
) {
    if let Some(obj) = data.as_object_mut() {
        if let Some(prod) = producer_turn_id {
            if prod != turn_id && !obj.contains_key("producerTurnId") {
                obj.insert(
                    "producerTurnId".to_string(),
                    serde_json::Value::String(prod.to_string()),
                );
            }
        }
        obj.insert(
            "turnId".to_string(),
            serde_json::Value::String(turn_id.to_string()),
        );
        obj.insert("pieceSeq".to_string(), serde_json::Value::from(piece_seq));
        if let Some(n) = piece_count {
            obj.insert("pieceCount".to_string(), serde_json::Value::from(n));
        }
        if incomplete_continuation {
            obj.insert(
                "incompleteContinuation".to_string(),
                serde_json::Value::Bool(true),
            );
        }
    }
}

#[derive(Default)]
struct ProjectionDiffCache {
    daemon_epoch: Option<String>,
    invalidation_gen: u64,
    identities: HashMap<String, serde_json::Value>,
    runtimes: HashMap<String, serde_json::Value>,
}

impl ProjectionDiffCache {
    fn sync_epoch(
        &mut self,
        gateway_stream: Option<&crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    ) {
        let Some(gateway_stream) = gateway_stream else {
            return;
        };
        let epoch = gateway_stream.projection_stats().daemon_epoch;
        if self.daemon_epoch.as_deref() != Some(epoch.as_str()) {
            self.daemon_epoch = Some(epoch);
            self.identities.clear();
            self.runtimes.clear();
        }
    }

    fn invalidate(&mut self, effect: &GatewayProjectionEffect) {
        match effect.kind {
            GatewayProjectionKind::IdentityUpserted
            | GatewayProjectionKind::IdentityRemoved
            | GatewayProjectionKind::IdentityMetadataUpdated => {
                if let Some(agent_id) = effect.payload.get("agentId").and_then(|v| v.as_str()) {
                    self.identities.remove(agent_id);
                }
            }
            GatewayProjectionKind::RuntimeUpserted
            | GatewayProjectionKind::RuntimeStopped
            | GatewayProjectionKind::PresenceChanged => {
                if let Some(runtime_id) = effect.payload.get("runtimeId").and_then(|v| v.as_str()) {
                    self.runtimes.remove(runtime_id);
                }
            }
            _ => {}
        }
    }
}

/// The daemon's [`EventSink`]. Every service emits `WsEvent`s through this; the sink buffers live
/// session activity in the volatile store, materializes finalized `/agent` history rows at turn
/// end, and publishes in-process notifications for local observers. Cheap to clone (the channel
/// sender is shared).
#[derive(Clone)]
pub struct WsSink {
    tx: broadcast::Sender<Notification>,
    gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    /// Store for the projected ACP stream. The sink appends every `agent.update` to volatile
    /// `mem.stream_events`, then materializes compact durable `/agent` history rows on `turn_end`.
    /// `None` on the mock/test seam (no DB) means broadcast-only, no persistence.
    store: Option<Arc<Store>>,
    /// Per-owner-session bounds of the volatile child lane (`mem.child_stream_events`).
    child_stream_bounds: ChildStreamBounds,
    /// The daemon boot epoch, captured once from the store's daemon state. Child lane rows are
    /// recorded only under this captured authority, never under a placeholder.
    boot_epoch: Arc<std::sync::OnceLock<String>>,
    /// Last-emitted canonical projection payloads for `project_runtime_binding`, keyed by
    /// `agent_id` / `runtime_id` and scoped to the active `daemon_epoch`.
    projection_cache: Arc<Mutex<ProjectionDiffCache>>,
    /// Serializes `project_runtime_binding` reads and cache-diff publication so concurrent calls
    /// cannot observe stale SQLite snapshots and overwrite newer cached projections.
    projection_serial: Arc<tokio::sync::Mutex<()>>,
    /// Edge-triggered per-session presence cache so turn-activity `AgentUpdate`s only write
    /// `Online <-> Busy` transitions once per turn boundary (T-1545).
    turn_presence_cache: Arc<Mutex<HashMap<String, nexus_contracts::Presence>>>,
    /// Shared per-runtime foreground-turn activity state (T-1184). Separate from background
    /// work so `TurnEnd` keeps `Presence::Busy` while background work is live and Lens can
    /// distinguish active foreground turns from background-only work.
    foreground_turn_active: Arc<Mutex<HashMap<String, bool>>>,
    /// Optional shared runtime subagent / background-work registry consulted on turn boundaries
    /// and background-work transitions (T-1184).
    subagents: Arc<Mutex<Option<Arc<crate::daemon::subagents::RuntimeSubagentRegistry>>>>,
    /// Optional shared activity-based liveness tracker fed by stream updates and turn ends (T-1147).
    activity_liveness:
        Arc<Mutex<Option<Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>>>>,
    /// In-memory open-step and dedup cache so streamed chunks never issue per-chunk SQLite writes.
    step_cache: Arc<Mutex<StepStampCache>>,
    /// Single core event hub for direct plugin live streaming beside the Gateway.
    core_events: Arc<Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>,
    /// Cached `session_id -> agent_id` lookup so live frames always carry `agentId`.
    session_agent_ids: Arc<Mutex<HashMap<String, String>>>,
    /// Optional shared listener registry for durable `message.settled` plugin hook notices.
    settled_listeners: Arc<Mutex<Option<Arc<crate::daemon::plugin_hooks::MessageListeners>>>>,
    /// Optional callback invoked after `TurnEnd` leaves the lane lock so daemon sign-in
    /// observers can inspect post-acceptance terminal errors and clear active sign-in waits.
    turn_end_sign_in_observer: Arc<
        Mutex<
            Option<
                Arc<dyn Fn(&nexus_contracts::SessionId, Option<&str>, &serde_json::Value) + Send + Sync>,
            >,
        >,
    >,
    /// Per-`(sessionId, helperId)` authoritative Core turn identity and `1..=n` piece sequencer.
    turn_registry: Arc<Mutex<TurnLaneRegistry>>,
    /// Per-`(sessionId, helperId)` async mutex serializing turn admission, piece numbering,
    /// recorder observation, stream append, and live fanout before presence effects.
    lane_locks: Arc<Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>>,
    /// Cached until TurnEnd. None means native ownership. A proxy owner
    /// supplies the exact turn for native-only inputs, even after its end.
    proxy_turn_decisions: Arc<Mutex<HashMap<String, Option<String>>>>,
    /// Per-turn remembered `clientMessageId` captured from earlier pieces of a delegated turn
    /// so `TurnEnd` without `clientMessageId` still resolves the exact proxy turn.
    proxy_turn_client_ids: Arc<Mutex<HashMap<String, String>>>,
}

impl WsSink {
    /// New sink with a bounded broadcast buffer and an optional durable store for stream capture.
    pub fn new(capacity: usize, store: Option<Arc<Store>>) -> Self {
        let (tx, _rx) = broadcast::channel(capacity);
        WsSink {
            tx,
            gateway_stream: None,
            store,
            child_stream_bounds: ChildStreamBounds::default(),
            boot_epoch: Arc::new(std::sync::OnceLock::new()),
            projection_cache: Arc::new(Mutex::new(ProjectionDiffCache::default())),
            projection_serial: Arc::new(tokio::sync::Mutex::new(())),
            turn_presence_cache: Arc::new(Mutex::new(HashMap::new())),
            foreground_turn_active: Arc::new(Mutex::new(HashMap::new())),
            subagents: Arc::new(Mutex::new(None)),
            activity_liveness: Arc::new(Mutex::new(None)),
            step_cache: Arc::new(Mutex::new(StepStampCache::default())),
            core_events: Arc::new(Mutex::new(None)),
            session_agent_ids: Arc::new(Mutex::new(HashMap::new())),
            settled_listeners: Arc::new(Mutex::new(None)),
            turn_end_sign_in_observer: Arc::new(Mutex::new(None)),
            turn_registry: Arc::new(Mutex::new(TurnLaneRegistry::default())),
            lane_locks: Arc::new(Mutex::new(HashMap::new())),
            proxy_turn_decisions: Arc::new(Mutex::new(HashMap::new())),
            proxy_turn_client_ids: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn resume_chat(&self, store: &Store, sid: &str, helper: &str) {
        if !store.has_split_authority() {
            return;
        }
        let key = (sid.to_owned(), helper.to_owned());
        if self.turn_registry.lock().unwrap().lanes.contains_key(&key) {
            return;
        }
        match crate::daemon::chat_history::resume(store, sid, helper).await {
            Ok(Some(turn)) => {
                let mut registry = self.turn_registry.lock().unwrap();
                let lane = registry.lanes.entry(key).or_default();
                lane.active.get_or_insert_with(|| ActiveLaneTurn {
                    turn_id: turn.id,
                    next_piece_seq: turn.next,
                    producer_turn_id: turn.producer,
                    accepted_client_message_ids: turn.clients,
                    client_message_id: turn.client,
                    stop_requested: false,
                    incomplete_continuation: turn.incomplete,
                    resumed_native: false,
                });
            }
            Ok(None) => (),
            Err(error) => tracing::error!(%error,"could not restore open chat"),
        }
    }

    const REPORTED_OWNER: &'static str = "SELECT turn_id,producer,client FROM chat_turn_owners t
             WHERE session_id=?1 AND helper_id=?2 AND owner='pact' AND finished IS NULL
               AND position=(SELECT MAX(position) FROM chat_turn_owners WHERE session_id=?1 AND helper_id=?2)
               AND (producer=?3 OR EXISTS (SELECT 1 FROM chat_tool_owners
                   WHERE session_id=?1 AND helper_id=?2 AND tool_id=?4 AND turn_position=t.position))
               AND NOT EXISTS (SELECT 1 FROM chat_tool_owners
                   WHERE session_id=?1 AND helper_id=?2 AND tool_id=?4 AND turn_position<>t.position)
               AND (?3 IS NULL OR producer IS NULL OR producer=?3)";

    // Called under the lane lock before numbering the first event of a
    // reattached producer. Never guess from the most recent session alone.
    async fn resume_reported_lane(
        &self, store: &Store, sid: &str, helper: &str,
        kind: nexus_contracts::AgentUpdateKind, data: &serde_json::Value,
    ) {
        use nexus_contracts::AgentUpdateKind as Kind;
        let key = (sid.to_owned(), helper.to_owned());
        if self.turn_registry.lock().unwrap().lanes.contains_key(&key) {
            return;
        }
        let tool = (kind == Kind::ToolCall)
            .then(|| crate::daemon::chat_history::tool_id(data)).flatten();
        let producer = first_non_empty_str(data, &["producerTurnId", "runId", "run_id"]);
        if tool.is_none() && producer.is_none() { return; }
        let Some(feeder) = self.gateway_stream.as_ref().and_then(|g| g.daemon_pact_feeder()) else {
            return;
        };
        let Ok(mut rows) = store.identity_conn().query(
            Self::REPORTED_OWNER,
            libsql::params![sid,helper,producer.as_deref(),tool],
        ).await else { return };
        let Ok(Some(row)) = rows.next().await else { return };
        let (Ok(turn), Ok(prior), Ok(client)) = (
            row.get::<String>(0), row.get::<Option<String>>(1), row.get::<Option<String>>(2)
        ) else { return };
        drop(rows);
        let Some(next) = feeder.spool().reported_next(sid, helper, &turn).await else { return };
        self.turn_registry.lock().unwrap().lanes.entry(key).or_default().active
            .get_or_insert_with(|| ActiveLaneTurn {
                turn_id: turn,
                next_piece_seq: next,
                producer_turn_id: prior.or(producer),
                accepted_client_message_ids: client.iter().cloned().collect(),
                client_message_id: client,
                stop_requested: false,
                incomplete_continuation: false,
                resumed_native: true,
            });
    }

    async fn native_input_recorded(&self, store: &Store, sid: &str, helper: &str, cid: &str) -> bool {
        if crate::daemon::chat_history::native_input_recorded(store, sid, helper, cid).await.unwrap_or(false) {
            return true;
        }
        let Some(feeder) = self.gateway_stream.as_ref().and_then(|g| g.daemon_pact_feeder()) else {
            return false;
        };
        matches!(feeder.spool().pending_input(sid, helper, cid).await, Ok(Some(_)))
    }

    async fn admit_chat(
        &self,
        store: &Store,
        sid: &str,
        helper: &str,
        kind: nexus_contracts::AgentUpdateKind,
        data: &mut serde_json::Value,
    ) -> TurnAdmission {
        // A synthetic end re-enters emit() after the preflight lock is
        // released. Recheck the triggering input under the end's lane lock
        // before touching the active turn in case the proxy just linked it.
        let trigger = if kind == nexus_contracts::AgentUpdateKind::UserInput {
            first_non_empty_str(data, &["clientMessageId", "client_message_id"])
        } else if kind == nexus_contracts::AgentUpdateKind::TurnEnd && data["_syntheticStop"] == true {
            data.as_object_mut().and_then(|o| o.remove("_unlessRecorded"))
                .and_then(|v| v.as_str().map(str::to_owned))
        } else {
            None
        };
        if let Some(cid) = trigger {
            if store.has_split_authority() && self.native_input_recorded(store, sid, helper, &cid).await {
                return TurnAdmission::Drop;
            }
        }
        if store.has_split_authority() && kind == nexus_contracts::AgentUpdateKind::ToolCall {
            match crate::daemon::chat_history::sealed_tool(store, sid, helper, data).await {
                Ok(Some(id)) => {
                    if let Some(obj) = data.as_object_mut() {
                        obj.insert("turnId".into(), id.into());
                        obj.insert("lateAfterEnd".into(), true.into());
                        for field in [
                            "pieceSeq",
                            "pieceCount",
                            "piece_seq",
                            "piece_count",
                            "standaloneSettlement",
                        ] {
                            obj.remove(field);
                        }
                    }
                    return TurnAdmission::LateAfterEnd;
                }
                Err(error) => {
                    tracing::error!(%error,"cannot resolve tool owner");
                    return TurnAdmission::Drop;
                }
                Ok(None) => (),
            }
        }
        self.turn_registry
            .lock()
            .expect("turn registry poisoned")
            .admit_and_stamp(sid, helper, kind, data)
    }

    /// Append a proxy-only steer to the native owner without opening a
    /// second turn or emitting a second live event. Hold the same lane lock
    /// as emit() so the next native piece sees the advanced sequence.
    pub(crate) async fn record_proxy_input(
        &self, store: &Store, feeder: &crate::daemon::pact_recorder::PactRecorderFeeder,
        sid: &nexus_contracts::SessionId, helper: &str, owner: &str, input: &serde_json::Value,
        created: i64,
    ) -> Result<(), ()> {
        let lock = self.lane_mutex(&sid.0, helper);
        let _guard = lock.lock().await;
        self.record_peer_input_locked(store, feeder, sid, helper, owner, input, created).await
    }

    // A steer can arrive on either side of the owning turn. Under a proxy
    // owner it is unnumbered, leaving the adapter's sequence untouched.
    async fn record_peer_input_locked(
        &self, store: &Store, feeder: &crate::daemon::pact_recorder::PactRecorderFeeder,
        sid: &nexus_contracts::SessionId, helper: &str, owner: &str, input: &serde_json::Value,
        created: i64,
    ) -> Result<(), ()> {
        use crate::daemon::chat_history;
        let Some(cid) = first_non_empty_str(input, &["clientMessageId", "client_message_id"]) else {
            return Ok(());
        };
        let spool = feeder.spool();
        let pending = spool.pending_input(&sid.0, helper, &cid).await.map_err(|_| ())?;
        if pending.as_ref().is_some_and(|(turn, _)| turn != owner) {
            return Err(());
        }
        if let Some(linked) = chat_history::owner_turn_for_client_message(store, &sid.0, helper, &cid)
            .await.map_err(|_| ())? {
            if pending.is_some() && !owner.starts_with("seen-turn-") {
                if linked != owner { return Err(()); }
                spool.settle_input(&sid.0, helper, &cid, owner).await.map_err(|_| ())?;
            }
            return Ok(());
        }
        self.resume_chat(store, &sid.0, helper).await;
        let key = (sid.0.clone(), helper.to_owned());
        let seq = match &pending {
            Some((_, original)) => *original,
            None => self.turn_registry.lock().unwrap().lanes.get(&key)
                .and_then(|lane| lane.active.as_ref()).filter(|a| a.turn_id == owner)
                .map(|a| a.next_piece_seq),
        };
        let mut data = input.clone();
        data["turnId"] = owner.into();
        if let Some(obj) = data.as_object_mut() {
            obj.remove("pieceCount");
            obj.remove("pieceSeq");
        }
        if let Some(seq) = seq {
            data["pieceSeq"] = seq.into();
        } else {
            data["scopedAfterEnd"] = true.into();
        }
        let state = chat_history::seen_turn_completion_state(store, &sid.0, helper, owner)
            .await.map_err(|_| ())?;
        let pact = state != chat_history::TurnCompletionState::Missing;
        let advance = || {
            if let Some(active) = self.turn_registry.lock().unwrap().lanes.get_mut(&key)
                .and_then(|lane| lane.active.as_mut()).filter(|a| a.turn_id == owner) {
                if let Some(seq) = seq {
                    active.next_piece_seq = active.next_piece_seq.max(seq.saturating_add(1));
                }
                if active.accepted_client_message_ids.len() < 32 && !active.accepted_client_message_ids.contains(&cid) {
                    active.accepted_client_message_ids.push(cid.clone());
                }
            }
        };
        if pact {
            if pending.is_none() {
                feeder.observe_native_input_durable(store, sid, &data, created).await?;
            }
            // Enqueue consumed this number even if the independent identity
            // transaction below fails. A retry repairs only its missing link.
            advance();
        }
        chat_history::record(store, sid, nexus_contracts::AgentUpdateKind::UserInput,
            &data, created, true, true).await.map_err(|_| ())?;
        // Keep the unnumbered claim until the proxy seals its turn. A later
        // exchange can still contain this exact client ID.
        if owner.starts_with("seen-turn-") && state == chat_history::TurnCompletionState::Open {
            return Ok(());
        }
        if pact {
            spool.settle_input(&sid.0, helper, &cid, owner).await.map_err(|_| ())?;
        } else {
            advance();
        }
        Ok(())
    }

    async fn proxy_owner(
        store: &Store, sid: &str, helper: &str, kind: nexus_contracts::AgentUpdateKind,
        data: &serde_json::Value,
    ) -> Option<String> {
        use crate::daemon::chat_history;
        if !store.has_split_authority() { return None; }
        if let Some(cid) = first_non_empty_str(data, &["clientMessageId", "client_message_id"]) {
            if let Ok(Some(owner)) = chat_history::owner_turn_for_client_message(store, sid, helper, &cid).await {
                if owner.starts_with("seen-turn-") && data["turnId"] != owner {
                    return Some(owner);
                }
            }
        }
        if kind == nexus_contracts::AgentUpdateKind::ToolCall {
            let tool = chat_history::tool_id(data)?;
            return chat_history::owner_turn_for_tool_call(store, sid, helper, tool)
                .await.ok().flatten().filter(|id| id.starts_with("seen-turn-") && data["turnId"] != id.as_str());
        }
        None
    }

    async fn record_chat(
        &self,
        store: &Store,
        sid: &nexus_contracts::SessionId,
        kind: nexus_contracts::AgentUpdateKind,
        data: &mut serde_json::Value,
        created: i64,
    ) -> Destination {
        let helper_id = data["helperId"]
            .as_str()
            .or_else(|| data["helper_id"].as_str())
            .unwrap_or("");
        if let Some(gateway) = &self.gateway_stream {
            let turn_key = data
                .get("turnId")
                .or_else(|| data.get("turn_id"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|tid| format!("{}\0{}\0{}", sid.0, helper_id, tid));
            let existing_decision = turn_key.as_ref().and_then(|k| {
                self.proxy_turn_decisions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(k)
                    .cloned()
            });
            let delegated_to_proxy = match existing_decision {
                Some(decided) => decided,
                None => {
                    let decided = Self::proxy_owner(store, &sid.0, helper_id, kind, data).await;
                    if let Some(ref k) = turn_key {
                        let mut map = self
                            .proxy_turn_decisions
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if map.len() >= 1_024 && !map.contains_key(k) {
                            map.clear();
                        }
                        map.insert(k.clone(), decided.clone());
                    }
                    decided
                }
            };
            if kind == nexus_contracts::AgentUpdateKind::TurnEnd {
                if let Some(ref k) = turn_key {
                    self.proxy_turn_decisions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(k);
                }
            }
            if let Some(owner) = delegated_to_proxy {
                if kind == nexus_contracts::AgentUpdateKind::UserInput && data["pieceSeq"].as_u64().is_some_and(|n| n > 1) {
                    if let Some(feeder) = gateway.daemon_pact_feeder() {
                        if self.record_peer_input_locked(store, &feeder, sid, helper_id, &owner, data, created).await.is_err() {
                            tracing::error!(session = %sid.0, %owner, "could not persist native input under proxy owner");
                            feeder.native_health.report(&sid.0, data["agentId"].as_str(), true);
                        }
                    }
                }
                let captured_client_id =
                    self.remember_or_capture_client_message_id(sid, kind, data);
                let backup_spool_path =
                    gateway.spool_proxy_backup_piece(sid, kind, data, created,
                        self.session_agent_ids.lock().unwrap_or_else(|e| e.into_inner()).get(&sid.0).cloned());
                gateway
                    .observe_agent_output_tools_only(store, sid, kind, data)
                    .await;
                if kind == nexus_contracts::AgentUpdateKind::TurnEnd {
                    if let Some(owned_store) = self.store.clone() {
                        self.schedule_open_proxy_turn_check(
                            gateway.clone(),
                            owned_store,
                            sid.clone(),
                            data,
                            captured_client_id,
                            backup_spool_path,
                        );
                    }
                }
                return Destination::Pact;
            }
        }
        let mut destination = Destination::Pact;
        if store.has_split_authority()
            && (data.get("pieceSeq").is_some()
                || data["lateAfterEnd"] == true
                || data["scopedAfterEnd"] == true)
        {
            let hook = self
                .gateway_stream
                .as_ref()
                .is_some_and(|g| g.has_recording_hook());
            let premark_pact_incomplete = self
                .gateway_stream
                .as_ref()
                .is_some_and(|g| g.has_daemon_pact_recorder());
            destination = match crate::daemon::chat_history::record(
                store,
                sid,
                kind,
                data,
                created,
                hook,
                premark_pact_incomplete,
            )
            .await
            {
                Ok(result) => result,
                Err(error) => {
                    tracing::error!(%error,"could not establish chat ownership or persist piece");
                    if let Some(feeder) = self.gateway_stream.as_ref().and_then(|g| g.daemon_pact_feeder()) {
                        feeder.native_health.report(&sid.0, data["agentId"].as_str(), true);
                    }
                    if let (Some(hub), Some(turn_id)) = (
                        self.core_events_hub(),
                        data.get("turnId")
                            .or_else(|| data.get("turn_id"))
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty()),
                    ) {
                        let agent_id = data
                            .get("agentId")
                            .or_else(|| data.get("agent_id"))
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string);
                        let helper_id = data
                            .get("helperId")
                            .or_else(|| data.get("helper_id"))
                            .and_then(serde_json::Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        hub.mark_turn_dropped(
                            agent_id,
                            &sid.0,
                            helper_id,
                            turn_id.to_string(),
                            "sqlite_write_failed",
                            created,
                        );
                    }
                    Destination::Incomplete
                }
            };
        }
        if destination == Destination::AlreadyOwnedByPeer {
            // Once the opener is ours, a shared tool or input only owns its own
            // piece. Keep the live update, but do not leave a hole in native
            // history. Both callers hold the lane lock through this write.
            if let Some(seq) = data["pieceSeq"].as_u64().filter(|n| *n > 1) {
                let key = (sid.0.clone(), helper_id.to_owned());
                {
                    let mut registry = self.turn_registry.lock().expect("turn registry poisoned");
                    if let Some(active) = registry.lanes.get_mut(&key)
                        .and_then(|lane| lane.active.as_mut())
                        .filter(|a| data["turnId"] == a.turn_id && a.next_piece_seq == seq + 1)
                    {
                        active.next_piece_seq = seq;
                    }
                }
                if let Some(obj) = data.as_object_mut() {
                    obj.remove("pieceSeq");
                }
                if let Some(gateway) = &self.gateway_stream {
                    gateway.observe_agent_output_tools_only(store, sid, kind, data).await;
                }
                return Destination::Pact;
            }
            // Atomic cross-path claim lost to peer writer (e.g. proxy vs native race): pin this
            // native turnId as delegated so remaining pieces of the duplicate turn are skipped too,
            // and never forward a duplicate copy to PACT or emit a second receipt.
            if let Some(turn_id) = data
                .get("turnId")
                .or_else(|| data.get("turn_id"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let k = format!("{}\0{}\0{}", sid.0, helper_id, turn_id);
                let owner = Self::proxy_owner(store, &sid.0, helper_id, kind, data).await;
                let mut map = self
                    .proxy_turn_decisions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if kind == nexus_contracts::AgentUpdateKind::TurnEnd {
                    map.remove(&k);
                } else {
                    if map.len() >= 1_024 && !map.contains_key(&k) {
                        map.clear();
                    }
                    map.insert(k, owner);
                }
            }
            if let Some(gateway) = &self.gateway_stream {
                let captured_client_id =
                    self.remember_or_capture_client_message_id(sid, kind, data);
                let backup_spool_path =
                    gateway.spool_proxy_backup_piece(sid, kind, data, created,
                        self.session_agent_ids.lock().unwrap_or_else(|e| e.into_inner()).get(&sid.0).cloned());
                gateway
                    .observe_agent_output_tools_only(store, sid, kind, data)
                    .await;
                if kind == nexus_contracts::AgentUpdateKind::TurnEnd {
                    if let Some(owned_store) = self.store.clone() {
                        self.schedule_open_proxy_turn_check(
                            gateway.clone(),
                            owned_store,
                            sid.clone(),
                            data,
                            captured_client_id,
                            backup_spool_path,
                        );
                    }
                }
            }
            return Destination::Pact;
        }
        if let Some(gateway) = &self.gateway_stream {
            gateway
                .observe_agent_output(store, sid, kind, data, destination != Destination::Pact)
                .await;
        }
        destination
    }

    fn remember_or_capture_client_message_id(
        &self,
        sid: &nexus_contracts::SessionId,
        kind: nexus_contracts::AgentUpdateKind,
        data: &serde_json::Value,
    ) -> Option<String> {
        let helper_id = data
            .get("helperId")
            .or_else(|| data.get("helper_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let native_turn_id = data
            .get("turnId")
            .or_else(|| data.get("turn_id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let incoming = data
            .get("clientMessageId")
            .or_else(|| data.get("client_message_id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let Some(tid) = native_turn_id else {
            return incoming;
        };
        let key = format!("{}\0{}\0{}", sid.0, helper_id, tid);
        let mut map = self
            .proxy_turn_client_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if kind == nexus_contracts::AgentUpdateKind::TurnEnd {
            let remembered = map.remove(&key);
            return incoming.or(remembered);
        }
        if let Some(ref cid) = incoming {
            if map.len() >= 1_024 && !map.contains_key(&key) {
                map.clear();
            }
            map.insert(key, cid.clone());
        }
        incoming
    }

    fn schedule_open_proxy_turn_check(
        &self,
        gateway: crate::daemon::gateway_stream_socket::GatewayStreamPublisher,
        store: Arc<Store>,
        sid: nexus_contracts::SessionId,
        data: &serde_json::Value,
        client_message_id: Option<String>,
        backup_spool_path: Option<std::path::PathBuf>,
    ) {
        if !store.has_split_authority() {
            return;
        }
        let agent_id = self
            .session_agent_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&sid.0)
            .cloned()
            .or_else(|| {
                data.get("agentId")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
            });
        let helper_id = data
            .get("helperId")
            .or_else(|| data.get("helper_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string();
        let native_turn_id = data
            .get("turnId")
            .or_else(|| data.get("turn_id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let core_events = self
            .core_events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            if let Some(native) = native_turn_id.as_deref() {
                if crate::daemon::pact_spool::recovery::recover(
                    &gateway, &store, &sid, &helper_id, native,
                ).await.is_some() {
                    return;
                }
            }
            let exact_proxy_turn_id = match client_message_id.as_deref() {
                Some(cid) => crate::daemon::chat_history::owner_turn_for_client_message(
                    &store,
                    &sid.0,
                    &helper_id,
                    cid,
                )
                .await
                .ok()
                .flatten(),
                None => None,
            }
            .or_else(|| native_turn_id.clone());
            let Some(proxy_turn_id) = exact_proxy_turn_id else {
                // Without an exact turn identity, keep spool entries untouched rather than
                // mislabeling or pruning another turn.
                return;
            };
            let state = match crate::daemon::chat_history::seen_turn_completion_state(
                &store,
                &sid.0,
                &helper_id,
                &proxy_turn_id,
            )
            .await
            {
                Ok(s) => s,
                Err(_) => return,
            };
            match state {
                crate::daemon::chat_history::TurnCompletionState::Completed => {
                    // Recovery retains ambiguous or incomplete backups for inspection.
                }
                crate::daemon::chat_history::TurnCompletionState::Open
                | crate::daemon::chat_history::TurnCompletionState::Missing => {
                    let write_err = gateway
                        .flush_backup_spool_status(
                            &sid,
                            &helper_id,
                            native_turn_id.as_deref().unwrap_or(""),
                        )
                        .await;
                    let reason = if state == crate::daemon::chat_history::TurnCompletionState::Open
                    {
                        "proxy_turn_left_open"
                    } else {
                        "proxy_turn_missing_in_pact"
                    };
                    let spool_str = backup_spool_path.as_ref().map(|p| p.display().to_string());
                    let backup_clause = match (&write_err, &spool_str) {
                        (Some(err), _) => format!("BACKUP WRITE FAILED ({err})"),
                        (None, Some(path)) => format!("backup output kept in {path}"),
                        (None, None) => "backup spool unavailable".to_string(),
                    };
                    let detected_at_ms = nexus_common::now();
                    let msg = format!(
                        "turn {proxy_turn_id} did not finish in PACT ({reason}, agent={}, session={}); {backup_clause}",
                        agent_id.as_deref().unwrap_or("unknown"),
                        sid.0,
                    );
                    tracing::warn!(
                        target: "nexus::pact_recorder",
                        event = "pact.proxy_turn_left_open",
                        reason,
                        agent_id = agent_id.as_deref().unwrap_or("unknown"),
                        session_id = %sid.0,
                        turn_id = %proxy_turn_id,
                        native_turn_id = native_turn_id.as_deref().unwrap_or(""),
                        backup_spool_path = spool_str.as_deref().unwrap_or(""),
                        backup_write_error = write_err.as_deref().unwrap_or(""),
                        "{msg}"
                    );
                    gateway.record_open_proxy_turn_warning(
                        crate::daemon::pact_recorder::OpenProxyTurnWarning {
                            agent_id,
                            session_id: sid.0.clone(),
                            turn_id: proxy_turn_id,
                            native_turn_id,
                            backup_spool_path: if write_err.is_some() {
                                None
                            } else {
                                spool_str
                            },
                            detected_at_ms,
                        },
                    );
                    if let Some(ref hub) = core_events {
                        hub.publish_recording_fallback_notice(
                            &sid.0,
                            reason,
                            &msg,
                            detected_at_ms,
                        );
                    }
                }
            }
        });
    }

    fn plain_receipt(
        hub: &crate::daemon::core_events::CoreEventHub,
        destination: Destination,
        sid: &str,
        agent_id: Option<String>,
        helper_id: Option<String>,
        data: &serde_json::Value,
        at: i64,
    ) {
        let complete = destination == Destination::Plain;
        let field = |key: &str| data[key].as_str().map(str::to_string);
        hub.publish_turn_recorded_receipt(crate::daemon::core_events::TurnRecordedReceipt {
            agent_id,
            session_id: sid.into(),
            helper_id,
            step: data["stepNumber"].as_u64(),
            step_id: field("stepId"),
            turn_id: field("turnId"),
            client_message_id: field("clientMessageId"),
            complete,
            expected_pieces: data["pieceCount"].as_u64(),
            recorded_pieces: if complete {
                data["pieceCount"].as_u64()
            } else {
                None
            },
            missing_pieces: Vec::new(),
            dropped: data["dropped"] == true,
            reason: if complete {
                "complete_1_to_n"
            } else {
                "marked_incomplete"
            }
            .into(),
            occurred_at: at,
        });
    }

    pub(crate) fn lane_mutex(&self, session_id: &str, helper_key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key = (session_id.to_string(), helper_key.to_string());
        let mut map = self.lane_locks.lock().expect("lane locks poisoned");
        if map.len() >= MAX_TURN_LANES && !map.contains_key(&key) {
            map.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        map.entry(key)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn next_foreground_sequence(&self, sid: &nexus_contracts::SessionId) -> Option<u64> {
        let registry = self.turn_registry.lock().unwrap();
        Some(registry.lanes.get(&(sid.0.clone(), String::new()))?.active.as_ref()?.next_piece_seq)
    }

    /// Return Core's currently active foreground `turnId` for `session_id`, if any.
    pub fn active_foreground_turn_id(
        &self,
        session_id: &nexus_contracts::SessionId,
    ) -> Option<String> {
        self.turn_registry
            .lock()
            .ok()
            .and_then(|reg| reg.active_turn_id(&session_id.0, ""))
    }

    /// Return `true` if `turn_id` was already sealed on the foreground lane for `session_id`.
    pub fn is_foreground_turn_sealed(
        &self,
        session_id: &nexus_contracts::SessionId,
        turn_id: &str,
    ) -> bool {
        self.turn_registry
            .lock()
            .ok()
            .is_some_and(|reg| reg.is_sealed(&session_id.0, "", turn_id))
    }

    /// Mark that Stop/interrupt was requested for the active foreground turn (optionally pinned to
    /// `target_turn_id`) so its native interrupted end is recognized as belonging to that turn.
    pub fn mark_foreground_stop_requested(
        &self,
        session_id: &nexus_contracts::SessionId,
        target_turn_id: Option<&str>,
    ) {
        if let Ok(mut reg) = self.turn_registry.lock() {
            reg.mark_stop_requested(&session_id.0, "", target_turn_id);
        }
    }

    /// Attach the shared `message.settled` plugin hook listener registry across all clones.
    pub fn attach_settled_listeners(
        &self,
        listeners: Arc<crate::daemon::plugin_hooks::MessageListeners>,
    ) {
        if let Ok(mut slot) = self.settled_listeners.lock() {
            *slot = Some(listeners);
        }
    }

    async fn resolve_agent_id(&self, session_id: &nexus_contracts::SessionId) -> Option<String> {
        if let Ok(cache) = self.session_agent_ids.lock() {
            if let Some(cached) = cache.get(&session_id.0) {
                return Some(cached.clone());
            }
        }
        let store = self.store.as_ref()?;
        let from_session = Sessions::new(store)
            .find_by_session_id(session_id)
            .await
            .ok()
            .flatten()
            .and_then(|row| row.agent_id);
        let agent_id = match from_session {
            Some(aid) => aid,
            None => nexus_store::repos::AgentRuntimes::new(store)
                .find_by_runtime_id(&session_id.0)
                .await
                .ok()
                .flatten()
                .map(|rt| rt.agent_id)?,
        };
        if let Ok(mut cache) = self.session_agent_ids.lock() {
            if cache.len() >= 1024 {
                cache.clear();
            }
            cache.insert(session_id.0.clone(), agent_id.clone());
        }
        Some(agent_id)
    }

    /// Attach the shared core event hub across all clones of this sink so live pieces and agent
    /// status flow directly to subscribed plugins beside the Gateway.
    pub fn attach_core_events(&self, hub: Arc<crate::daemon::core_events::CoreEventHub>) {
        if let Some(gateway_stream) = &self.gateway_stream {
            gateway_stream.attach_core_events(hub.clone());
        }
        if let Ok(mut slot) = self.core_events.lock() {
            *slot = Some(hub);
        }
    }

    fn core_events_hub(&self) -> Option<Arc<crate::daemon::core_events::CoreEventHub>> {
        self.core_events.lock().ok().and_then(|slot| slot.clone())
    }

    /// Attach the shared runtime subagent / background-work registry across all clones of this
    /// sink so presence transitions obey the shared idleness rule (T-1184).
    pub fn attach_subagents(
        &self,
        registry: Arc<crate::daemon::subagents::RuntimeSubagentRegistry>,
    ) {
        if let Ok(mut slot) = self.subagents.lock() {
            *slot = Some(registry);
        }
    }

    /// Attach the shared activity-based liveness tracker across all clones of this sink (T-1147).
    pub fn attach_activity_liveness(
        &self,
        tracker: Arc<crate::daemon::activity_liveness::ActivityLivenessTracker>,
    ) {
        if let Ok(mut slot) = self.activity_liveness.lock() {
            *slot = Some(tracker);
        }
    }

    /// Attach the daemon sign-in observer invoked on non-synthetic `TurnEnd` events.
    pub fn attach_turn_end_sign_in_observer(
        &self,
        observer: Arc<
            dyn Fn(&nexus_contracts::SessionId, Option<&str>, &serde_json::Value) + Send + Sync,
        >,
    ) {
        if let Ok(mut slot) = self.turn_end_sign_in_observer.lock() {
            *slot = Some(observer);
        }
    }

    /// Current foreground-turn activity state observed by this sink for `runtime_id` (T-1184).
    pub fn is_foreground_turn_active(&self, runtime_id: &str) -> Option<bool> {
        self.foreground_turn_active
            .lock()
            .ok()
            .and_then(|map| map.get(runtime_id).copied())
    }

    /// Build a lightweight read-only probe for `IdentityAdminService` to project `turnActive`.
    pub fn turn_active_probe(&self) -> Arc<dyn Fn(&str) -> Option<bool> + Send + Sync> {
        let map = self.foreground_turn_active.clone();
        Arc::new(move |runtime_id: &str| map.lock().ok().and_then(|m| m.get(runtime_id).copied()))
    }

    fn has_live_background_work(&self, runtime_id: &str) -> bool {
        self.subagents
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .is_some_and(|reg| reg.has_live_for_runtime(runtime_id))
    }

    /// Reconcile presence for `runtime_id` after background work starts or finishes (T-1184).
    pub async fn sync_background_work_presence(&self, runtime_id: &str, has_live_bg: bool) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let session_id = nexus_contracts::SessionId(runtime_id.to_string());
        let turn_active = if let Ok(mut active_map) = self.foreground_turn_active.lock() {
            if active_map.len() >= 1024 {
                active_map.clear();
            }
            *active_map.entry(runtime_id.to_string()).or_insert(false)
        } else {
            false
        };
        let target = crate::daemon::idle::effective_presence_for_activity(turn_active, has_live_bg);
        if let Some(status_event) = self.sync_turn_presence(store, &session_id, target).await {
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            let _ = self.tx.send(WsSink::to_notification(&status_event));
        }
    }

    /// Non-blocking wrapper invoked from synchronous registry mutation hooks (T-1184).
    pub fn spawn_sync_background_work_presence(&self, runtime_id: String, has_live_bg: bool) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let sink = self.clone();
            handle.spawn(async move {
                sink.sync_background_work_presence(&runtime_id, has_live_bg)
                    .await;
            });
        }
    }

    /// Replace the default child lane bounds with the daemon's configured values.
    pub fn with_child_stream_bounds(mut self, bounds: ChildStreamBounds) -> Self {
        self.child_stream_bounds = bounds;
        self
    }

    /// The boot epoch this daemon recorded, captured once. `None` until the daemon state holds
    /// one (or when the read fails): the child lane then records nothing rather than something
    /// under a reusable placeholder.
    async fn captured_boot_epoch(&self, store: &Store) -> Option<String> {
        if let Some(epoch) = self.boot_epoch.get() {
            return Some(epoch.clone());
        }
        match DaemonState::new(store).boot_epoch().await {
            Ok(Some(epoch)) if !epoch.is_empty() => {
                let _ = self.boot_epoch.set(epoch.clone());
                Some(epoch)
            }
            Ok(_) => None,
            Err(e) => {
                tracing::warn!(
                    target: "nexus::child_streams",
                    error = %e,
                    "boot epoch read failed; child stream update not recorded"
                );
                None
            }
        }
    }

    /// Attach the daemon-to-gateway publisher. Ordinary stream frames follow row append;
    /// an explicitly attached optional observer receives separate pre-append hook admission.
    pub fn with_gateway_stream(
        mut self,
        gateway_stream: crate::daemon::gateway_stream_socket::GatewayStreamPublisher,
    ) -> Self {
        if let Some(hub) = self.core_events_hub() {
            gateway_stream.attach_core_events(hub);
        }
        self.gateway_stream = Some(gateway_stream);
        self
    }

    /// Edge-triggered `Online <-> Busy` presence synchronization driven by authoritative
    /// `WsEvent::AgentUpdate` turn boundaries (T-1545). Never resurrects `Offline`,
    /// `NeedsSetup`, or `NotResponding` sessions.
    async fn sync_turn_presence(
        &self,
        store: &Store,
        session_id: &nexus_contracts::SessionId,
        target: nexus_contracts::Presence,
    ) -> Option<WsEvent> {
        use nexus_contracts::Presence;

        {
            if let Ok(cache) = self.turn_presence_cache.lock() {
                if cache.get(&session_id.0).copied() == Some(target) {
                    return None;
                }
            }
        }
        let session = match Sessions::new(store).find_by_session_id(session_id).await {
            Ok(Some(row)) => row,
            _ => return None,
        };
        if !session.is_agent() {
            return None;
        }
        let current_presence = session.presence.as_deref();
        let should_transition = matches!(
            (current_presence, target),
            (Some("online"), Presence::Busy) | (Some("busy"), Presence::Online)
        );
        if !should_transition {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                if cache.len() >= 1024 {
                    cache.clear();
                }
                let parsed = match current_presence {
                    Some("online") => Some(Presence::Online),
                    Some("busy") => Some(Presence::Busy),
                    Some("offline") => Some(Presence::Offline),
                    Some("needs_setup") => Some(Presence::NeedsSetup),
                    Some("not_responding") => Some(Presence::NotResponding),
                    Some("quota_exhausted") => Some(Presence::QuotaExhausted),
                    _ => None,
                };
                if let Some(parsed) = parsed {
                    cache.insert(session_id.0.clone(), parsed);
                }
            }
            return None;
        }
        if let Err(err) = Sessions::new(store).set_presence(session_id, target).await {
            tracing::warn!(
                target: "nexus::presence",
                session = %session_id,
                ?target,
                error = %err,
                "failed to persist turn-driven presence transition"
            );
            return None;
        }
        let _ = AgentRuntimes::new(store)
            .set_presence_if_running(&session_id.0, target)
            .await;
        if matches!(target, Presence::Online | Presence::Busy) {
            crate::daemon::routing::clear_availability_notices_for_recipient(
                session.agent_id.as_deref(),
                &session_id.0,
                session.name.as_deref(),
            );
        }
        if let Ok(mut cache) = self.turn_presence_cache.lock() {
            if cache.len() >= 1024 {
                cache.clear();
            }
            cache.insert(session_id.0.clone(), target);
        }
        Some(WsEvent::AgentStatus {
            session_id: session_id.clone(),
            presence: target,
            paused: session.paused,
        })
    }

    /// Synchronize activity-based `Online <-> Busy` presence through `WsSink`'s edge-triggered
    /// `turn_presence_cache` and emit `WsEvent::AgentStatus` when a transition occurs (T-1147).
    /// Never overwrites `Offline`, `NeedsSetup`, or `NotResponding`.
    pub async fn sync_activity_presence(
        &self,
        store: &Store,
        session_id: &nexus_contracts::SessionId,
        target: nexus_contracts::Presence,
    ) -> bool {
        if let Ok(mut cache) = self.turn_presence_cache.lock() {
            cache.remove(&session_id.0);
        }
        if let Some(status_event) = self.sync_turn_presence(store, session_id, target).await {
            self.emit(status_event).await;
            true
        } else {
            false
        }
    }

    /// Record transcript activity directly into the attached `ActivityLivenessTracker` (T-1147).
    pub fn record_transcript_activity(&self, session_id: &str) {
        if let Ok(slot) = self.activity_liveness.lock() {
            if let Some(tracker) = slot.as_ref() {
                tracker.record_transcript_or_hook_activity(session_id, nexus_common::now());
            }
        }
    }

    /// Reconcile foreground turn state and presence when Nexus confirms a turn ended or is
    /// verified idle (e.g. after Stop / cancel, T-1744).
    ///
    /// - If this sink still considers the foreground turn active (no `TurnEnd` was emitted yet),
    ///   emits a definite `AgentUpdateKind::TurnEnd` (`{"status": status}`) so downstream AG-UI
    ///   streams (`RUN_FINISHED`) and presence sync settle together.
    /// - Otherwise, still reconciles `Presence::Busy -> Presence::Online` (preserving
    ///   `Presence::Busy` with `turnActive: false` while live background work runs, T-1184) so
    ///   stale `busy` presence never strands Lens on "Working".
    pub async fn confirm_foreground_turn_idle(
        &self,
        session_id: &nexus_contracts::SessionId,
        status: Option<&str>,
    ) {
        self.confirm_foreground_turn_idle_inner(session_id, None, true, status)
            .await;
    }

    /// Reconcile foreground turn state and presence scoped to `expected_turn_id` when known.
    /// If `expected_turn_id` is already sealed, or `None` (captured before first output) while a
    /// newer turn B is now active, or a newer turn B is active, never touches B.
    pub async fn confirm_foreground_turn_idle_for_turn(
        &self,
        session_id: &nexus_contracts::SessionId,
        expected_turn_id: Option<&str>,
        status: Option<&str>,
    ) {
        self.confirm_foreground_turn_idle_inner(session_id, expected_turn_id, false, status)
            .await;
    }

    async fn confirm_foreground_turn_idle_inner(
        &self,
        session_id: &nexus_contracts::SessionId,
        expected_turn_id: Option<&str>,
        wildcard_idle: bool,
        status: Option<&str>,
    ) {
        let active_matches_expected = {
            let active_tid = self.active_foreground_turn_id(session_id);
            match (expected_turn_id, active_tid.as_deref()) {
                (Some(expected), Some(active)) if expected == active => true,
                (Some(expected), _) if self.is_foreground_turn_sealed(session_id, expected) => {
                    return;
                }
                (Some(_), Some(_other_active)) => {
                    // Turn B is already active; a late idle confirmation for turn A must never
                    // seal B or flip B's presence back to Online.
                    return;
                }
                (Some(_), None) => false,
                (None, Some(_)) if wildcard_idle => true,
                (None, Some(_)) => {
                    // Stop captured before first output (None) must never seal a newly started
                    // turn B or flip B's presence back to Online.
                    return;
                }
                (None, None) => false,
            }
        };
        if active_matches_expected {
            let mut end_data = serde_json::json!({
                "status": status.unwrap_or("interrupted"),
                "_syntheticStop": true,
            });
            if wildcard_idle {
                if let Some(obj) = end_data.as_object_mut() {
                    obj.insert("_wildcardIdle".to_string(), serde_json::Value::Bool(true));
                }
            }
            if let (Some(tid), Some(obj)) = (expected_turn_id, end_data.as_object_mut()) {
                obj.insert(
                    "_targetTurnId".to_string(),
                    serde_json::Value::String(tid.to_string()),
                );
            }
            self.emit(WsEvent::AgentUpdate {
                session_id: session_id.clone(),
                kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                data: end_data,
            })
            .await;
            return;
        }
        if let Ok(mut active_map) = self.foreground_turn_active.lock() {
            if active_map.len() >= 1024 {
                active_map.clear();
            }
            active_map.insert(session_id.0.clone(), false);
        }
        let Some(store) = &self.store else {
            return;
        };
        if let Ok(slot) = self.activity_liveness.lock() {
            if let Some(tracker) = slot.as_ref() {
                tracker.record_turn_ended(&session_id.0, nexus_common::now());
            }
        }
        let has_bg = self.has_live_background_work(&session_id.0);
        let effective_target =
            crate::daemon::idle::effective_presence_for_activity(false, has_bg);
        if effective_target == nexus_contracts::Presence::Online {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                cache.remove(&session_id.0);
            }
        }
        let mut status_event = self
            .sync_turn_presence(store, session_id, effective_target)
            .await;
        if status_event.is_none() && has_bg && effective_target == nexus_contracts::Presence::Busy {
            if let Ok(Some(session)) = Sessions::new(store).find_by_session_id(session_id).await {
                if session.is_agent() && session.presence.as_deref() == Some("busy") {
                    status_event = Some(WsEvent::AgentStatus {
                        session_id: session_id.clone(),
                        presence: nexus_contracts::Presence::Busy,
                        paused: session.paused,
                    });
                }
            }
        }
        if let Some(status_event) = status_event {
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            if let Err(err) = self.tx.send(WsSink::to_notification(&status_event)) {
                tracing::debug!(
                    session = %session_id,
                    error = %err,
                    "no live broadcast subscribers for confirmed-idle AgentStatus"
                );
            }
        }
    }

    /// Emit a proxy-interrupted `turn_error` notice scoped strictly to `target_turn_id` and seal
    /// that turn once if native `TurnEnd` did not already seal it. Never mints a new turn or
    /// touches a newer active turn B.
    pub async fn emit_scoped_turn_error_and_seal(
        &self,
        session_id: &nexus_contracts::SessionId,
        target_turn_id: Option<&str>,
        mut error_data: serde_json::Value,
        end_status: &str,
    ) {
        let active_tid = self.active_foreground_turn_id(session_id);
        let target_still_active = match (target_turn_id, active_tid.as_deref()) {
            (Some(target), Some(active)) => target == active,
            _ => false,
        };
        if target_still_active {
            if let (Some(tid), Some(obj)) = (target_turn_id, error_data.as_object_mut()) {
                obj.insert(
                    "turnId".to_string(),
                    serde_json::Value::String(tid.to_string()),
                );
            }
            self.emit(WsEvent::AgentUpdate {
                session_id: session_id.clone(),
                kind: nexus_contracts::AgentUpdateKind::DeliveryStatus,
                data: error_data,
            })
            .await;
            self.confirm_foreground_turn_idle_for_turn(session_id, target_turn_id, Some(end_status))
                .await;
        } else {
            // Native TurnEnd already sealed A (or B is now running): emit A-scoped notice without
            // minting/reopening a turn or sealing B.
            if let Some(obj) = error_data.as_object_mut() {
                if let Some(tid) = target_turn_id {
                    obj.insert(
                        "turnId".to_string(),
                        serde_json::Value::String(tid.to_string()),
                    );
                }
                obj.insert("scopedAfterEnd".to_string(), serde_json::Value::Bool(true));
            }
            self.emit(WsEvent::AgentUpdate {
                session_id: session_id.clone(),
                kind: nexus_contracts::AgentUpdateKind::DeliveryStatus,
                data: error_data,
            })
            .await;
        }
    }

    /// Return the optional daemon-to-gateway publisher used for side-channel developer events.
    pub(crate) fn gateway_stream_publisher(
        &self,
    ) -> Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher> {
        self.gateway_stream.clone()
    }

    /// Subscribe a local observer to the in-process notification stream.
    pub fn subscribe(&self) -> broadcast::Receiver<Notification> {
        self.tx.subscribe()
    }

    pub fn publish_notification(&self, notification: Notification) {
        let _ = self.tx.send(notification);
    }

    fn publish_projection_effect(&self, effect: GatewayProjectionEffect) {
        if effect.kind == GatewayProjectionKind::RuntimeUpserted {
            if let Some(hub) = self.core_events_hub() {
                if let Some(session_id) = effect
                    .payload
                    .get("sessionId")
                    .or_else(|| effect.payload.get("runtimeId"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let agent_id = effect
                        .payload
                        .get("agentId")
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    let mut update = serde_json::Map::new();
                    for key in [
                        "presence",
                        "turnActive",
                        "stoppedAt",
                        "accountLoginHandle",
                        "accountLoginName",
                        "supervisionReport",
                    ] {
                        if let Some(val) = effect.payload.get(key) {
                            update.insert(key.to_string(), val.clone());
                        }
                    }
                    if let Some(report) = effect.payload.get("modelReport").filter(|v| !v.is_null())
                    {
                        let (model, running_model, effort, running_effort) =
                            crate::daemon::session_views::extract_model_and_effort_from_value(
                                report,
                            );
                        update.insert("modelReport".into(), report.clone());
                        update.insert("model".into(), serde_json::json!(model));
                        update.insert("runningModel".into(), serde_json::json!(running_model));
                        update.insert("effort".into(), serde_json::json!(effort));
                        update.insert("runningEffort".into(), serde_json::json!(running_effort));
                    }
                    if !update.is_empty() {
                        hub.publish_runtime_update(
                            agent_id,
                            session_id,
                            serde_json::Value::Object(update),
                            nexus_common::now(),
                        );
                    }
                }
            }
        }
        if let Some(gateway_stream) = &self.gateway_stream {
            gateway_stream.publish_projection(
                effect.event_id,
                effect.kind,
                effect.occurred_at,
                effect.payload,
            );
        }
    }

    /// Wrap a [`WsEvent`] into a JSON-RPC [`Notification`] (dotted `type` → `method`).
    fn to_notification(event: &WsEvent) -> Notification {
        let value = serde_json::to_value(event).unwrap_or(serde_json::Value::Null);
        let method = value
            .get("type")
            .and_then(|t| t.as_str())
            .unwrap_or("unknown")
            .to_string();
        Notification {
            jsonrpc: JSONRPC_VERSION.to_string(),
            method,
            params: Some(value),
        }
    }

    async fn lifecycle_projection_effects(&self, event: &WsEvent) -> Vec<GatewayProjectionEffect> {
        let Some(store) = &self.store else {
            return Vec::new();
        };
        match event {
            WsEvent::AgentSpawned {
                session_id,
                name: _,
                agent_id,
            } => {
                let session = match Sessions::new(store).find_by_session_id(session_id).await {
                    Ok(Some(row)) if row.is_agent() => row,
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            session_id = %session_id,
                            %error,
                            "failed to load lifecycle projection session kind"
                        );
                        return Vec::new();
                    }
                };
                let Some(agent_id) = agent_id.as_deref() else {
                    return Vec::new();
                };
                if session.agent_id.as_deref() != Some(agent_id) {
                    return Vec::new();
                }
                let agent = match Agents::new(store).find_by_id(agent_id).await {
                    Ok(Some(row)) => row,
                    Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            agent_id,
                            %error,
                            "failed to load identity projection payload"
                        );
                        return Vec::new();
                    }
                };
                let access_grants =
                    match AgentAccessGrants::new(store).list_for_agent(agent_id).await {
                        Ok(rows) => rows
                            .into_iter()
                            .map(|row| {
                                serde_json::json!({
                                    "principalProject": row.principal_project,
                                    "principalName": row.principal_name,
                                    "principalSessionId": row.principal_session_id,
                                    "principalAgentId": row.principal_agent_id,
                                    "role": row.role,
                                })
                            })
                            .collect::<Vec<_>>(),
                        Err(error) => {
                            tracing::warn!(
                                target: "nexus::gateway_projection",
                                agent_id,
                                %error,
                                "failed to load identity access grants"
                            );
                            return Vec::new();
                        }
                    };
                // Native resurrection metadata enriches the descriptor when available, but it is
                // not part of the canonical agent/runtime ownership proof (compatibility stores
                // predating split authority may not expose this table at all).
                let capsule = IdentitySessions::new(store)
                    .find(&session_id.0)
                    .await
                    .ok()
                    .flatten();
                let runtime = match AgentRuntimes::new(store)
                    .find_by_runtime_id(&session_id.0)
                    .await
                {
                    Ok(Some(row)) if row.agent_id == agent_id => row,
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            target: "nexus::gateway_projection",
                            runtime_id = %session_id,
                            %error,
                            "failed to load runtime projection payload"
                        );
                        return Vec::new();
                    }
                };
                let canonical_name = agent.name.clone();
                let agent_metadata = agent
                    .metadata_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .filter(|value| value.is_object())
                    .unwrap_or_else(|| serde_json::json!({}));
                let identity_payload = serde_json::json!({
                    "agentId": agent.agent_id,
                    "name": canonical_name,
                    "kind": session.kind,
                    "project": agent.project,
                    "defaultHarness": agent.default_harness,
                    "role": agent.role,
                    "tier": agent.tier,
                    "owner": agent.owner_name,
                    "ownerProject": agent.owner_project,
                    "ownerSessionId": agent.owner_session_id,
                    "ownerAgentId": agent.owner_agent_id,
                    "accessGrants": access_grants,
                    "disabledAt": agent.disabled_at,
                    "createdAt": agent.created_at,
                    "agentMetadata": agent_metadata,
                    "metadataRevision": agent.metadata_revision,
                });
                let nexus_home_for_sanitize = store
                    .persistent_db_path()
                    .and_then(|p| p.parent().map(std::path::Path::to_path_buf))
                    .unwrap_or_else(nexus_common::resolve_nexus_home);
                let projected_cwd = crate::daemon::workspace_cwd::sanitize_projected_cwd(
                    runtime.cwd.as_deref(),
                    &nexus_home_for_sanitize,
                );
                let mut runtime_payload = serde_json::json!({
                    "runtimeId": runtime.runtime_id,
                    "sessionId": session_id.0,
                    "agentId": runtime.agent_id,
                    "kind": session.kind,
                    "harness": runtime.harness,
                    "mode": capsule.as_ref().map(|row| row.mode.as_str()),
                    "backend": capsule.as_ref().and_then(|row| row.backend.as_deref()),
                    "cwd": projected_cwd,
                    "transport": runtime.transport,
                    "presence": runtime.presence,
                    "active": runtime.active,
                    "startedAt": runtime.started_at,
                    "stoppedAt": runtime.stopped_at,
                    "nativeResumeKey": capsule
                        .as_ref()
                        .and_then(|row| row.native_resume_key.as_deref()),
                    "name": canonical_name,
                });
                // Supervision is a durable candidate observation, including
                // inactive/backoff/capped/disabled episodes. Native presence is
                // still owned solely by the exact runtime descriptor above.
                if let Some(report) = DaemonState::new(store)
                    .startup_revive_state()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|plan| {
                        plan.candidates.into_iter().find(|candidate| {
                            candidate.runtime_id == session_id.0 && candidate.agent_id == agent_id
                        })
                    })
                    .and_then(|candidate| {
                        candidate.supervision.map(|supervision| supervision.report)
                    })
                {
                    runtime_payload["supervisionReport"] = serde_json::json!(report);
                }
                // The report and its durable revision come from the same exact-owner runtime
                // read above. Omit legacy absence; never expose the private observer token.
                if let Some(report) = runtime.model_report {
                    runtime_payload["modelReport"] = serde_json::json!(report);
                }
                if let Some(turn_active) = self.is_foreground_turn_active(&session_id.0) {
                    runtime_payload["turnActive"] = serde_json::json!(turn_active);
                }
                let presence_allows_login = runtime
                    .presence
                    .as_deref()
                    .map(|p| !matches!(p.to_ascii_lowercase().as_str(), "stopped" | "offline" | "stale"))
                    .unwrap_or(true);
                let observed_login =
                    if runtime.active && runtime.stopped_at.is_none() && presence_allows_login {
                        runtime
                            .account_login_handle
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    } else {
                        None
                    };
                let observed_name =
                    if runtime.active && runtime.stopped_at.is_none() && presence_allows_login {
                        runtime
                            .account_login_name
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .or(observed_login)
                    } else {
                        None
                    };
                runtime_payload["accountLoginHandle"] = match observed_login {
                    Some(handle) => serde_json::json!(handle),
                    None => serde_json::Value::Null,
                };
                runtime_payload["accountLoginName"] = match observed_name {
                    Some(name) => serde_json::json!(name),
                    None => serde_json::Value::Null,
                };
                vec![
                    lifecycle_effect(
                        "identity",
                        nexus_contracts::GatewayProjectionKind::IdentityUpserted,
                        identity_payload,
                    ),
                    lifecycle_effect(
                        "runtime",
                        nexus_contracts::GatewayProjectionKind::RuntimeUpserted,
                        runtime_payload,
                    ),
                ]
            }
            WsEvent::AgentStatus {
                session_id,
                presence,
                paused,
            } => {
                let session = match Sessions::new(store).find_by_session_id(session_id).await {
                    Ok(Some(row)) if row.is_agent() && row.agent_id.is_some() => row,
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            event = "store.error",
                            session_id = %session_id.0,
                            %error,
                            "ws_sink failed to load session for AgentStatus projection"
                        );
                        return Vec::new();
                    }
                };
                let runtime = match AgentRuntimes::new(store)
                    .find_by_runtime_id(&session_id.0)
                    .await
                {
                    Ok(Some(row)) if Some(row.agent_id.as_str()) == session.agent_id.as_deref() => {
                        row
                    }
                    Ok(Some(_)) | Ok(None) => return Vec::new(),
                    Err(error) => {
                        tracing::warn!(
                            event = "store.error",
                            session_id = %session_id.0,
                            %error,
                            "ws_sink failed to load runtime for AgentStatus projection"
                        );
                        return Vec::new();
                    }
                };
                let mut payload = serde_json::json!({
                    "runtimeId": runtime.runtime_id,
                    "presence": presence,
                    "paused": paused,
                });
                if let Some(turn_active) = self.is_foreground_turn_active(&session_id.0) {
                    payload["turnActive"] = serde_json::json!(turn_active);
                }
                vec![lifecycle_effect(
                    "presence",
                    nexus_contracts::GatewayProjectionKind::PresenceChanged,
                    payload,
                )]
            }
            WsEvent::AgentRemoved { session_id, name } => vec![lifecycle_effect(
                "runtime",
                nexus_contracts::GatewayProjectionKind::RuntimeStopped,
                serde_json::json!({
                    "runtimeId": session_id.0,
                    "name": name,
                    "stopped": true,
                }),
            )],
            _ => Vec::new(),
        }
    }

    async fn project_runtime_binding_inner<F, Fut>(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
        mut after_read: F,
    ) where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        // Reuse the exact canonical builder without emitting a duplicate spawn notification.
        // Missing/mismatched store authority yields no projection.
        let binding = WsEvent::AgentSpawned {
            session_id: session.clone(),
            name: None,
            agent_id: Some(agent.0.clone()),
        };
        let _serial = self.projection_serial.lock().await;
        for attempt in 0..MAX_PROJECTION_REREAD_ATTEMPTS {
            let pre_gen = self.projection_cache.lock().unwrap().invalidation_gen;
            let effects = self.lifecycle_projection_effects(&binding).await;
            if effects.is_empty() {
                return;
            }
            after_read(attempt).await;
            let mut cache = self.projection_cache.lock().unwrap();
            if cache.invalidation_gen != pre_gen {
                continue;
            }
            cache.sync_epoch(self.gateway_stream.as_ref());
            for effect in effects {
                let should_emit = match effect.kind {
                    GatewayProjectionKind::IdentityUpserted => {
                        let key = effect
                            .payload
                            .get("agentId")
                            .and_then(|v| v.as_str())
                            .unwrap_or(agent.0.as_str());
                        if cache.identities.get(key) == Some(&effect.payload) {
                            false
                        } else {
                            cache
                                .identities
                                .insert(key.to_string(), effect.payload.clone());
                            true
                        }
                    }
                    GatewayProjectionKind::RuntimeUpserted => {
                        let key = effect
                            .payload
                            .get("runtimeId")
                            .and_then(|v| v.as_str())
                            .unwrap_or(session.0.as_str());
                        if cache.runtimes.get(key) == Some(&effect.payload) {
                            false
                        } else {
                            cache
                                .runtimes
                                .insert(key.to_string(), effect.payload.clone());
                            true
                        }
                    }
                    _ => true,
                };
                if should_emit {
                    self.publish_projection_effect(effect);
                }
            }
            return;
        }
        tracing::warn!(
            target: "nexus::gateway_projection",
            session_id = %session,
            agent_id = %agent,
            attempts = MAX_PROJECTION_REREAD_ATTEMPTS,
            "aborted runtime binding projection after concurrent invalidations persisted across bounded rereads"
        );
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn project_runtime_binding_with_hook<F, Fut>(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
        after_read: F,
    ) where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        self.project_runtime_binding_inner(session, agent, after_read)
            .await;
    }
}

fn lifecycle_effect(
    prefix: &str,
    kind: nexus_contracts::GatewayProjectionKind,
    payload: serde_json::Value,
) -> GatewayProjectionEffect {
    let canonical = serde_json::to_vec(&payload).unwrap_or_default();
    let digest = Sha256::digest(canonical);
    GatewayProjectionEffect {
        // Repeating a previously-seen state is still a new committed lifecycle fact. A payload
        // digest alone would suppress transitions such as grant -> revoke back to an empty ACL.
        event_id: format!("{prefix}:{}:{digest:x}", Uuid::new_v4().simple()),
        occurred_at: nexus_common::now(),
        kind,
        payload,
    }
}

#[async_trait]
impl EventSink for WsSink {
    fn delivery_health_changed(&self) {
        if let Some(hub) = self.core_events_hub() {
            hub.request_health_refresh();
        }
    }

    async fn bind_producer_turn_id_for_client_message(
        &self,
        session: &nexus_contracts::SessionId,
        client_message_id: &str,
        producer_turn_id: &str,
    ) {
        if let Some(store) = self
            .store
            .as_ref()
            .filter(|store| store.has_split_authority())
        {
            let lane = self.lane_mutex(&session.0, "");
            let _guard = lane.lock().await;
            self.resume_chat(store, &session.0, "").await;
        }
        let stale_tid = self
            .turn_registry
            .lock()
            .expect("turn registry poisoned")
            .stale_turn_to_close_for_client_message_binding(
                &session.0,
                client_message_id,
                producer_turn_id,
            );
        let closed_stale = stale_tid.is_some();
        if let Some(stale_tid) = stale_tid {
            let end_data = serde_json::json!({
                "status": "incomplete",
                "incompleteContinuation": true,
                "_syntheticStop": true,
                "_noPendingStopMarker": true,
                "_targetTurnId": stale_tid,
            });
            Box::pin(self.emit(WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                data: end_data,
            }))
            .await;
        }
        let lane_lock = self.lane_mutex(&session.0, "");
        let _lane_guard = lane_lock.lock().await;
        self.turn_registry
            .lock()
            .expect("turn registry poisoned")
            .bind_producer_turn_id_for_client_message(
                &session.0,
                client_message_id,
                producer_turn_id,
                closed_stale,
            );
    }

    async fn project_runtime_binding(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
    ) {
        self.project_runtime_binding_inner(session, agent, |_| std::future::ready(()))
            .await;
    }

    async fn resync_runtime_binding(
        &self,
        session: &nexus_contracts::SessionId,
        agent: &nexus_contracts::AgentId,
    ) {
        // Same canonical builder and store validation as a binding refresh, but never suppressed
        // by the already-projected cache: the Gateway lost the earlier descriptor (T-1004). The
        // resync id lets the bounded backlog defer it rather than evict a retained event.
        let binding = WsEvent::AgentSpawned {
            session_id: session.clone(),
            name: None,
            agent_id: Some(agent.0.clone()),
        };
        let _serial = self.projection_serial.lock().await;
        for mut effect in self.lifecycle_projection_effects(&binding).await {
            if effect.kind != GatewayProjectionKind::RuntimeUpserted {
                continue;
            }
            effect.event_id = format!(
                "{}{}",
                crate::daemon::gateway_projection_backlog::RESYNC_EVENT_PREFIX,
                effect.event_id
            );
            self.project(effect).await;
        }
    }

    async fn project(&self, effect: GatewayProjectionEffect) {
        if effect.kind == GatewayProjectionKind::DeliverySettled {
            let listeners = self
                .settled_listeners
                .lock()
                .ok()
                .and_then(|slot| slot.clone());
            if let (Some(store), Some(listeners)) = (self.store.as_ref(), listeners) {
                crate::daemon::plugin_hooks::note_settled_delivery(store, &listeners, &effect)
                    .await;
            }
        }
        let mut cache = self.projection_cache.lock().unwrap();
        cache.sync_epoch(self.gateway_stream.as_ref());
        cache.invalidate(&effect);
        cache.invalidation_gen = cache.invalidation_gen.wrapping_add(1);
        self.publish_projection_effect(effect);
    }

    async fn emit(&self, mut event: WsEvent) {
        // CHILD STREAMS → BOUNDED LANE: a harness-attributed native child update never touches
        // the parent's stream lane, the gateway projection, the materializer or the archive. It
        // is appended to the volatile child lane under the current boot epoch, then broadcast
        // like any other event. Refusals and store failures are logged, never redirected.
        if let (
            Some(store),
            WsEvent::ChildAgentUpdate {
                session_id,
                child,
                kind,
                source_ref,
                data,
            },
        ) = (&self.store, &mut event)
        {
            let lane_lock = self.lane_mutex(&session_id.0, child.locator.as_str());
            let _lane_guard = lane_lock.lock().await;
            self.resume_chat(store, &session_id.0, child.locator.as_str())
                .await;
            let event_created_at =
                extract_agent_update_created_at_ms(data).unwrap_or_else(nexus_common::now);
            let parent_turn = data
                .get("parentTurnId")
                .or_else(|| data.get("parent_turn_id"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| Some(child.root.clone()));
            if let Some(obj) = data.as_object_mut() {
                obj.entry("helperId".to_string())
                    .or_insert_with(|| serde_json::Value::String(child.locator.clone()));
                if let Some(ref pt) = parent_turn {
                    obj.entry("parentTurnId".to_string())
                        .or_insert_with(|| serde_json::Value::String(pt.clone()));
                }
                if extract_agent_update_created_at_ms(&serde_json::Value::Object(obj.clone()))
                    .is_none()
                {
                    obj.insert(
                        "createdAt".to_string(),
                        serde_json::Value::Number(event_created_at.into()),
                    );
                }
            }
            let admission = self
                .admit_chat(store, &session_id.0, child.locator.as_str(), *kind, data)
                .await;
            if matches!(admission, TurnAdmission::Drop) {
                return;
            }
            if !matches!(admission, TurnAdmission::LateAfterEnd) {
                stamp_agent_update_step(
                    store,
                    &self.step_cache,
                    &session_id.0,
                    Some(child.locator.as_str()),
                    parent_turn.as_deref(),
                    *kind,
                    data,
                    event_created_at,
                )
                .await;
            }
            // Observe stamped child pieces on the recorder hook as well so child/helper turns
            // receive durable recording + receipts under their own `(sessionId, helperId, turnId)`.
            let destination = self
                .record_chat(store, session_id, *kind, data, event_created_at)
                .await;
            let kind_str = serde_json::to_value(*kind)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            if !is_empty_text_or_thinking(*kind, data) {
                if let Some(hub) = self.core_events_hub() {
                    let step_number = data
                        .get("stepNumber")
                        .or_else(|| data.get("step_number"))
                        .and_then(serde_json::Value::as_u64);
                    let step_id = data
                        .get("stepId")
                        .or_else(|| data.get("step_id"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string);
                    let turn_id = data
                        .get("turnId")
                        .or_else(|| data.get("turn_id"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string);
                    let resolved_agent_id = data
                        .get("agentId")
                        .or_else(|| data.get("agent_id"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                        .or(self.resolve_agent_id(session_id).await);
                    hub.publish_live_piece(
                        resolved_agent_id.clone(),
                        &session_id.0,
                        Some(child.locator.clone()),
                        parent_turn.clone(),
                        Some(child.harness.clone()),
                        &kind_str,
                        step_number,
                        step_id.clone(),
                        turn_id.clone(),
                        None,
                        event_created_at,
                        data.clone(),
                    );
                    if destination != Destination::Pact
                        && *kind == nexus_contracts::AgentUpdateKind::TurnEnd
                    {
                        Self::plain_receipt(
                            &hub,
                            destination,
                            &session_id.0,
                            resolved_agent_id,
                            Some(child.locator.clone()),
                            data,
                            event_created_at,
                        );
                    }
                }
            }
            match self.captured_boot_epoch(store).await {
                None => {
                    tracing::warn!(
                        target: "nexus::child_streams",
                        session = %session_id, harness = %child.harness, root = %child.root,
                        "child stream update not recorded: boot epoch unavailable (live broadcast still sent)"
                    );
                }
                Some(epoch) => match ChildStreamEvents::new(store)
                    .append(
                        session_id,
                        &epoch,
                        child,
                        &kind_str,
                        source_ref,
                        &data.to_string(),
                        &self.child_stream_bounds,
                    )
                    .await
                {
                    Ok(AppendOutcome::Stored(_)) => {}
                    Ok(AppendOutcome::Refused(by)) => {
                        tracing::warn!(
                            target: "nexus::child_streams",
                            session = %session_id, harness = %child.harness, root = %child.root,
                            locator = %child.locator, refused_by = ?by,
                            "child stream update refused by a lane bound (live broadcast still sent)"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "nexus::child_streams",
                            session = %session_id, error = %e,
                            "failed to buffer child_agent.update in mem.child_stream_events (live broadcast still sent)"
                        );
                    }
                },
            }
        }
        if let WsEvent::AgentStatus {
            session_id,
            presence,
            ..
        } = &event
        {
            if let Ok(mut cache) = self.turn_presence_cache.lock() {
                if cache.len() >= 1024 {
                    cache.clear();
                }
                cache.insert(session_id.0.clone(), *presence);
            }
            if *presence == nexus_contracts::Presence::Offline {
                if let (Some(gw), Some(store)) = (&self.gateway_stream, &self.store) {
                    if let Some(home) = store.identity_home() {
                        gw.warn_pending_backups(store,home,Some(session_id),"agent_stopped").await;
                    }
                }
                if let Ok(mut active_map) = self.foreground_turn_active.lock() {
                    active_map.insert(session_id.0.clone(), false);
                }
                if let Ok(slot) = self.activity_liveness.lock() {
                    if let Some(tracker) = slot.as_ref() {
                        tracker.clear_session(&session_id.0);
                    }
                }
            } else if *presence == nexus_contracts::Presence::Online {
                if let Ok(mut active_map) = self.foreground_turn_active.lock() {
                    active_map.insert(session_id.0.clone(), false);
                }
                if let Ok(slot) = self.activity_liveness.lock() {
                    if let Some(tracker) = slot.as_ref() {
                        tracker.record_turn_ended(&session_id.0, nexus_common::now());
                    }
                }
            }
        }
        let mut derived_status_event: Option<WsEvent> = None;
        // STREAM → STORE: serialize admission, turn identity + `1..=n` piece numbering, recorder
        // observation, volatile stream append, and live fanout per `(sessionId, helperId)` lane
        // BEFORE presence effects. Helper updates never mutate foreground turn activity/presence.
        let mut pending_presence_sync: Option<(nexus_contracts::SessionId, nexus_contracts::Presence, bool)> = None;
        let mut notify_foreground_parent_turn_end = false;
        if let (
            Some(store),
            WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
            },
        ) = (&self.store, &mut event)
        {
            let helper_id = data
                .get("helperId")
                .or_else(|| data.get("helper_id"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let helper_key = helper_id.as_deref().unwrap_or("");

            if store.has_split_authority() {
                let lock = self.lane_mutex(&session_id.0, helper_key);
                let _guard = lock.lock().await;
                self.resume_chat(store, &session_id.0, helper_key).await;
                self.resume_reported_lane(store, &session_id.0, helper_key, *kind, data).await;
                if *kind == nexus_contracts::AgentUpdateKind::UserInput {
                    if let Some(cid) = first_non_empty_str(data, &["clientMessageId", "client_message_id"]) {
                        if self.native_input_recorded(store, &session_id.0, helper_key, &cid).await {
                            return;
                        }
                    }
                }
            }
            // 0. If a UserInput carries (or has a pre-bound clientMessageId mapping to) an
            //    explicit producerTurnId different from the open turn's producerTurnId, emit a
            //    real numbered TurnEnd (incomplete) for the old turn BEFORE acquiring `lane_lock`
            //    so no turn is ever sealed without its own numbered `turn_end` and `emit()` never
            //    re-enters under the lane mutex. Ordinary accepted prompts with no producer key
            //    and mid-turn steers sharing the active producerTurnId stay inside the same turn.
            if *kind == nexus_contracts::AgentUpdateKind::UserInput {
                let incoming_cmsg_id =
                    first_non_empty_str(data, &["clientMessageId", "client_message_id"]);
                let direct_prod_tid =
                    first_non_empty_str(data, &["producerTurnId", "runId", "run_id"]);
                let stale_tid = {
                    let reg = self.turn_registry.lock().expect("turn registry poisoned");
                    let resolved_prod_tid = direct_prod_tid.or_else(|| {
                        if helper_key.is_empty() {
                            incoming_cmsg_id
                                .as_deref()
                                .and_then(|cid| reg.peek_pending_client_turn_key(&session_id.0, cid))
                        } else {
                            None
                        }
                    });
                    resolved_prod_tid.as_deref().and_then(|inc_pid| {
                        reg.lanes
                            .get(&(session_id.0.clone(), helper_key.to_string()))
                            .and_then(|slot| {
                                slot.active
                                    .as_ref()
                                    .filter(|a| {
                                        a.producer_turn_id
                                            .as_deref()
                                            .is_some_and(|cur_pid| cur_pid != inc_pid)
                                    })
                                    .map(|a| a.turn_id.clone())
                            })
                    })
                };
                if let Some(stale_tid) = stale_tid {
                    let mut end_data = serde_json::json!({
                        "status": "incomplete",
                        "incompleteContinuation": true,
                        "_syntheticStop": true,
                        "_noPendingStopMarker": true,
                        "_targetTurnId": stale_tid,
                        "_unlessRecorded": incoming_cmsg_id,
                    });
                    if let Some(ref hid) = helper_id {
                        if let Some(obj) = end_data.as_object_mut() {
                            obj.insert(
                                "helperId".to_string(),
                                serde_json::Value::String(hid.clone()),
                            );
                        }
                    }
                    Box::pin(self.emit(WsEvent::AgentUpdate {
                        session_id: session_id.clone(),
                        kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                        data: end_data,
                    }))
                    .await;
                }
            }

            let lane_lock = self.lane_mutex(&session_id.0, helper_key);
            let _lane_guard = lane_lock.lock().await;

            let kind_str = serde_json::to_value(*kind)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            warn_if_missing_producer_id(session_id, *kind, data);
            let event_created_at = extract_agent_update_created_at_ms(data)
                .unwrap_or_else(nexus_common::now);
            let mut stamped_data = data.clone();
            if matches!(
                *kind,
                nexus_contracts::AgentUpdateKind::Text
                    | nexus_contracts::AgentUpdateKind::Thinking
                    | nexus_contracts::AgentUpdateKind::ToolCall
                    | nexus_contracts::AgentUpdateKind::UserInput
                    | nexus_contracts::AgentUpdateKind::Plan
                    | nexus_contracts::AgentUpdateKind::Compaction
                    | nexus_contracts::AgentUpdateKind::DeliveryStatus
            ) && extract_agent_update_created_at_ms(&stamped_data).is_none()
            {
                if let Some(obj) = stamped_data.as_object_mut() {
                    obj.insert(
                        "createdAt".to_string(),
                        serde_json::Value::Number(event_created_at.into()),
                    );
                }
            }
            let parent_turn_id = stamped_data
                .get("parentTurnId")
                .or_else(|| stamped_data.get("parent_turn_id"))
                .and_then(|v| v.as_str())
                .map(str::to_string);

            // 1. Authoritative Core turn identity + `1..=n` piece numbering BEFORE every sink.
            let admission = self
                .admit_chat(store, &session_id.0, helper_key, *kind, &mut stamped_data)
                .await;
            if matches!(admission, TurnAdmission::Drop) {
                return;
            }
            let is_non_turn_compaction = matches!(admission, TurnAdmission::NonTurn)
                && *kind == nexus_contracts::AgentUpdateKind::Compaction;
            let preserve_active_foreground = matches!(
                admission,
                TurnAdmission::LateAfterEnd | TurnAdmission::StandaloneSettlement
            );
            if *kind == nexus_contracts::AgentUpdateKind::TurnEnd
                && helper_key.is_empty()
                && !preserve_active_foreground
                && !is_non_turn_compaction
                && data
                    .get("_syntheticStop")
                    .and_then(serde_json::Value::as_bool)
                    != Some(true)
            {
                notify_foreground_parent_turn_end = true;
            }

            // 2. Step stamping (never overwrites Core's authoritative `turnId`, and never clears
            //    an unrelated active foreground turn's open step cache on a standalone settlement).
            if !preserve_active_foreground && !is_non_turn_compaction {
                stamp_agent_update_step(
                    store,
                    &self.step_cache,
                    &session_id.0,
                    helper_id.as_deref(),
                    parent_turn_id.as_deref(),
                    *kind,
                    &mut stamped_data,
                    event_created_at,
                )
                .await;
            }
            // 3. Observe the ALREADY-STAMPED piece on the Gateway recorder hook so `turnId`,
            //    `pieceSeq`, and `turn_end.pieceCount` match live stream & openTurns verbatim.
            let destination = self
                .record_chat(store, session_id, *kind, &mut stamped_data, event_created_at)
                .await;
            *data = stamped_data.clone();

            // 4. Volatile stream append + CoreEventHub live fanout + Gateway live stream.
            //    Mark standalone settlements in stream_events only so a deferred foreground fold
            //    ignores another prompt's terminal row without leaking an internal field on wire.
            let stream_event_json = if matches!(admission, TurnAdmission::StandaloneSettlement) {
                let mut row_data = stamped_data.clone();
                if let Some(obj) = row_data.as_object_mut() {
                    obj.insert(
                        "standaloneSettlement".to_string(),
                        serde_json::Value::Bool(true),
                    );
                }
                row_data.to_string()
            } else {
                stamped_data.to_string()
            };
            match nexus_store::repos::StreamEvents::new(store)
                .append_at(session_id, &kind_str, &stream_event_json, event_created_at)
                .await
            {
                Ok(stream_event_id) => {
                    if !is_empty_text_or_thinking(*kind, &stamped_data) {
                        if let Some(hub) = self.core_events_hub() {
                            let step_number = stamped_data
                                .get("stepNumber")
                                .or_else(|| stamped_data.get("step_number"))
                                .and_then(serde_json::Value::as_u64);
                            let step_id = stamped_data
                                .get("stepId")
                                .or_else(|| stamped_data.get("step_id"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_string);
                            let turn_id = stamped_data
                                .get("turnId")
                                .or_else(|| stamped_data.get("turn_id"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_string);
                            let agent_id = stamped_data
                                .get("agentId")
                                .or_else(|| stamped_data.get("agent_id"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_string)
                                .or(self.resolve_agent_id(session_id).await);
                            let program = stamped_data
                                .get("program")
                                .or_else(|| stamped_data.get("harness"))
                                .or_else(|| stamped_data.get("provider"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_string);
                            hub.publish_live_piece(
                                agent_id.clone(),
                                &session_id.0,
                                helper_id.clone(),
                                parent_turn_id.clone(),
                                program,
                                &kind_str,
                                step_number,
                                step_id,
                                turn_id,
                                Some(stream_event_id),
                                event_created_at,
                                stamped_data.clone(),
                            );
                            if destination != Destination::Pact
                                && *kind == nexus_contracts::AgentUpdateKind::TurnEnd
                                && !matches!(admission, TurnAdmission::LateAfterEnd)
                            {
                                Self::plain_receipt(
                                    &hub,
                                    destination,
                                    &session_id.0,
                                    agent_id,
                                    helper_id.clone(),
                                    &stamped_data,
                                    event_created_at,
                                );
                            }
                        }
                    }
                    if let Some(gateway_stream) = &self.gateway_stream {
                        gateway_stream.publish_agent_update(
                            session_id,
                            stream_event_id,
                            *kind,
                            stamped_data,
                        );
                    }
                    if !store.has_split_authority() && !preserve_active_foreground {
                        match crate::daemon::agent_session_materializer::materialize_agent_update_with_receipt(
                            store,
                            session_id,
                            stream_event_id,
                            *kind,
                            data,
                        )
                        .await
                        {
                            Ok(saved) => {
                                if saved && *kind == nexus_contracts::AgentUpdateKind::TurnEnd {
                                    if let Some(hub) = self.core_events_hub() {
                                        let step_number = data
                                            .get("stepNumber")
                                            .or_else(|| data.get("step_number"))
                                            .and_then(serde_json::Value::as_u64);
                                        let step_id = data
                                            .get("stepId")
                                            .or_else(|| data.get("step_id"))
                                            .and_then(serde_json::Value::as_str)
                                            .map(str::to_string);
                                        let turn_id = data
                                            .get("turnId")
                                            .or_else(|| data.get("turn_id"))
                                            .and_then(serde_json::Value::as_str)
                                            .map(str::to_string);
                                        let agent_id = data
                                            .get("agentId")
                                            .or_else(|| data.get("agent_id"))
                                            .and_then(serde_json::Value::as_str)
                                            .map(str::to_string)
                                            .or(self.resolve_agent_id(session_id).await);
                                        let client_message_id = data
                                            .get("clientMessageId")
                                            .or_else(|| data.get("client_message_id"))
                                            .and_then(serde_json::Value::as_str)
                                            .map(str::to_string);
                                        hub.publish_turn_recorded(
                                            agent_id,
                                            &session_id.0,
                                            helper_id.clone(),
                                            step_number,
                                            step_id,
                                            turn_id,
                                            client_message_id,
                                            nexus_common::now(),
                                        );
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    target: "nexus::agent_session_materializer",
                                    session = %session_id, stream_event_id, error = %e,
                                    "failed to materialize agent.update (live broadcast still sent)"
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        target: "nexus::stream_events",
                        session = %session_id, error = %e,
                        "failed to buffer agent.update in mem.stream_events (live broadcast still sent)"
                    );
                }
            }

            // 5. Foreground-only activity liveness & presence target calculation (helper updates
            //    and post-end late tool/error notices NEVER touch foreground turn activity).
            if helper_id.is_none() && !preserve_active_foreground {
                if let Ok(slot) = self.activity_liveness.lock() {
                    if let Some(tracker) = slot.as_ref() {
                        let now_ms = nexus_common::now();
                        match *kind {
                            nexus_contracts::AgentUpdateKind::ToolCall => {
                                let tool_id = data
                                    .get("toolCallId")
                                    .or_else(|| data.get("tool_call_id"))
                                    .or_else(|| data.get("id"))
                                    .and_then(|v| v.as_str());
                                let completed = matches!(
                                    data.get("status").and_then(|v| v.as_str()),
                                    Some("completed" | "failed" | "error" | "done")
                                );
                                if completed {
                                    tracker.record_tool_call_finished(&session_id.0, tool_id, now_ms);
                                } else {
                                    tracker.record_tool_call_started(&session_id.0, tool_id, now_ms);
                                }
                                tracker.record_acp_turn_activity(&session_id.0, now_ms);
                            }
                            nexus_contracts::AgentUpdateKind::Text
                            | nexus_contracts::AgentUpdateKind::Thinking
                                if is_empty_text_or_thinking(*kind, data) => {}
                            nexus_contracts::AgentUpdateKind::Text
                            | nexus_contracts::AgentUpdateKind::Thinking
                            | nexus_contracts::AgentUpdateKind::Plan
                            | nexus_contracts::AgentUpdateKind::UserInput => {
                                tracker.record_acp_turn_activity(&session_id.0, now_ms);
                            }
                            nexus_contracts::AgentUpdateKind::Compaction
                                if !is_non_turn_compaction
                                    && data.get("phase").and_then(|v| v.as_str()) == Some("started") =>
                            {
                                tracker.record_acp_turn_activity(&session_id.0, now_ms);
                            }
                            nexus_contracts::AgentUpdateKind::TurnEnd => {
                                tracker.record_turn_ended(&session_id.0, now_ms);
                            }
                            _ => {}
                        }
                    }
                }
                if let Some(turn_target) = turn_presence_for_agent_update(*kind, data) {
                    let turn_active = matches!(turn_target, nexus_contracts::Presence::Busy);
                    let prev_turn_active = if let Ok(mut active_map) =
                        self.foreground_turn_active.lock()
                    {
                        if active_map.len() >= 1024 {
                            active_map.clear();
                        }
                        active_map.insert(session_id.0.clone(), turn_active)
                    } else {
                        None
                    };
                    let turn_active_changed = prev_turn_active != Some(turn_active);
                    let has_bg = self.has_live_background_work(&session_id.0);
                    let effective_target =
                        crate::daemon::idle::effective_presence_for_activity(turn_active, has_bg);
                    if effective_target == nexus_contracts::Presence::Online {
                        if let Ok(mut cache) = self.turn_presence_cache.lock() {
                            cache.remove(&session_id.0);
                        }
                    }
                    pending_presence_sync =
                        Some((session_id.clone(), effective_target, turn_active_changed));
                }
            }
            if *kind == nexus_contracts::AgentUpdateKind::TurnEnd && !store.has_split_authority() {
                let store = store.clone();
                let session_id = session_id.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        archive_codex_once(store, &session_id, Some("Stop".to_string())).await
                    {
                        tracing::warn!(
                            target: "nexus::transcript_archive",
                            session = %session_id,
                            error = %error,
                            "Codex rollout archive lifecycle pass failed"
                        );
                    }
                });
            }
        } else if let WsEvent::AgentUpdate { data, .. } = &mut event {
            if let Some(obj) = data.as_object_mut() {
                obj.remove("_provenBoundary");
                obj.remove("_provenPreWriteSettlement");
                obj.remove("_syntheticStop");
                obj.remove("_targetTurnId");
                obj.remove("_wildcardIdle");
            }
        }
        // Presence DB sync runs AFTER releasing the per-lane admission/fanout lock.
        if let (Some(store), Some((presence_session, effective_target, turn_active_changed))) =
            (&self.store, pending_presence_sync)
        {
            derived_status_event = self
                .sync_turn_presence(store, &presence_session, effective_target)
                .await;
            if derived_status_event.is_none()
                && turn_active_changed
                && effective_target == nexus_contracts::Presence::Busy
            {
                if let Ok(Some(session)) =
                    Sessions::new(store).find_by_session_id(&presence_session).await
                {
                    if session.is_agent() && session.presence.as_deref() == Some("busy") {
                        derived_status_event = Some(WsEvent::AgentStatus {
                            session_id: presence_session,
                            presence: nexus_contracts::Presence::Busy,
                            paused: session.paused,
                        });
                    }
                }
            }
        }
        let lifecycle_projection_effects = self.lifecycle_projection_effects(&event).await;
        // Presence and lifecycle facts are projected once. Gateway publishes the
        // current visible values through the same ephemeral bus as other status.
        for effect in lifecycle_projection_effects {
            self.project(effect).await;
        }
        // Broadcast is best-effort: a send with zero live receivers is not an error.
        if let (
            Some(hub),
            WsEvent::AgentStatus {
                session_id,
                presence,
                paused,
            },
        ) = (self.core_events_hub(), &event)
        {
            let turn_active = self.is_foreground_turn_active(&session_id.0).unwrap_or(false);
            let presence_str = serde_json::to_value(presence)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            let agent_id = self.resolve_agent_id(session_id).await;
            hub.publish_agent_status(
                agent_id,
                &session_id.0,
                &presence_str,
                *paused,
                turn_active,
                nexus_common::now(),
            );
        }
        let _ = self.tx.send(WsSink::to_notification(&event));
        if notify_foreground_parent_turn_end {
            if let (
                Some(_),
                WsEvent::AgentUpdate {
                    session_id,
                    kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                    data,
                },
            ) = (&self.store, &event)
            {
                let observer = self
                    .turn_end_sign_in_observer
                    .lock()
                    .ok()
                    .and_then(|slot| slot.clone());
                if let Some(observer) = observer {
                    let agent_id = self
                        .session_agent_ids
                        .lock()
                        .ok()
                        .and_then(|map| map.get(&session_id.0).cloned())
                        .or_else(|| {
                            data.get("agentId")
                                .and_then(serde_json::Value::as_str)
                                .map(ToOwned::to_owned)
                        });
                    observer(session_id, agent_id.as_deref(), data);
                }
            }
        }
        if let Some(status_event) = derived_status_event {
            if let (
                Some(hub),
                WsEvent::AgentStatus {
                    session_id,
                    presence,
                    paused,
                },
            ) = (self.core_events_hub(), &status_event)
            {
                let turn_active = self.is_foreground_turn_active(&session_id.0).unwrap_or(false);
                let presence_str = serde_json::to_value(presence)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();
                let agent_id = self.resolve_agent_id(session_id).await;
                hub.publish_agent_status(
                    agent_id,
                    &session_id.0,
                    &presence_str,
                    *paused,
                    turn_active,
                    nexus_common::now(),
                );
            }
            let status_effects = self.lifecycle_projection_effects(&status_event).await;
            for effect in status_effects {
                self.project(effect).await;
            }
            let _ = self.tx.send(WsSink::to_notification(&status_event));
        }
    }
}

fn is_empty_text_alias(
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) -> bool {
    kind == nexus_contracts::AgentUpdateKind::Text
        && data
            .get("text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(str::is_empty)
        && data
            .get("aliases")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|aliases| !aliases.is_empty())
}

/// Content-free `Text` / `Thinking` updates (such as headed Claude's post-turn `text_alias_event`
/// `{ text: "", itemId, aliases }` or empty thinking frames) carry no renderable body and are
/// skipped by PACT history (`raw_block_from_hook_doc`). They must never open a turn, steal a
/// `pieceSeq`, flip presence, or publish into `CoreEventHub::open_turns`. Whitespace-only
/// streaming text tokens (e.g. `" "` or `"\n"`) remain non-empty and keep normal numbering.
fn is_empty_text_or_thinking(
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) -> bool {
    if is_empty_text_alias(kind, data) {
        return true;
    }
    matches!(
        kind,
        nexus_contracts::AgentUpdateKind::Text | nexus_contracts::AgentUpdateKind::Thinking
    ) && !["text", "delta", "content"].iter().any(|key| {
        data.get(*key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.is_empty())
    })
}

fn turn_presence_for_agent_update(
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) -> Option<nexus_contracts::Presence> {
    use nexus_contracts::{AgentUpdateKind, Presence};
    if is_empty_text_or_thinking(kind, data) {
        return None;
    }
    match kind {
        AgentUpdateKind::UserInput
        | AgentUpdateKind::Text
        | AgentUpdateKind::Thinking
        | AgentUpdateKind::ToolCall
        | AgentUpdateKind::Plan => Some(Presence::Busy),
        AgentUpdateKind::TurnEnd => Some(Presence::Online),
        _ => None,
    }
}

fn extract_agent_update_created_at_ms(data: &serde_json::Value) -> Option<i64> {
    let raw = data
        .get("createdAt")
        .or_else(|| data.get("created_at"))
        .or_else(|| data.get("timestamp"))
        .or_else(|| data.get("when"))?;
    raw.as_i64()
        .or_else(|| raw.as_u64().and_then(|u| i64::try_from(u).ok()))
        .filter(|&ms| ms > 0)
}

fn has_non_empty_str(data: &serde_json::Value, keys: &[&str]) -> bool {
    keys.iter().any(|key| {
        data.get(*key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
    })
}

fn warn_if_missing_producer_id(
    session_id: &nexus_contracts::SessionId,
    kind: nexus_contracts::AgentUpdateKind,
    data: &serde_json::Value,
) {
    use nexus_contracts::AgentUpdateKind;
    let missing = match kind {
        AgentUpdateKind::Text => !has_non_empty_str(data, &["itemId", "item_id"]),
        AgentUpdateKind::Thinking => {
            data.get("status").and_then(serde_json::Value::as_str) != Some("compaction")
                && !has_non_empty_str(data, &["itemId", "item_id"])
        }
        AgentUpdateKind::UserInput => {
            !has_non_empty_str(data, &["clientMessageId", "client_message_id"])
        }
        AgentUpdateKind::ToolCall => !has_non_empty_str(data, &["id", "toolCallId"]),
        _ => false,
    };
    if missing {
        tracing::warn!(
            target: "nexus::message_identity",
            session_id = %session_id,
            kind = ?kind,
            "renderable agent.update entered WsSink without a producer-stamped stable ID"
        );
    }
}

fn first_non_empty_str(data: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        data.get(*key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

/// Stamp durable monotonic `stepNumber`, `stepId`, `turnId` (and helper stream fields when
/// applicable) onto a renderable `AgentUpdate` / `ChildAgentUpdate` payload before it enters
/// `StreamEvents`, `ChildStreamEvents`, Gateway push, hooks, or the PACT recorder.
///
/// Allocates in `nexus.db` once when a step begins and keeps the open step + dedup stamp in memory:
/// - Streamed chunks with the same provider ID hit the in-memory cache with zero store writes.
/// - Streamed chunks without an ID attach to the currently open step of the same kind in memory
///   rather than minting a new step per chunk.
/// - Proxy and harness observations with the same provider ID derive the identical canonical
///   `dedup_key`, guaranteeing one step number per logical step.
/// - Allocation errors are logged at error level and surfaced on the payload, never silently ignored.
async fn stamp_agent_update_step(
    store: &Store,
    step_cache: &Arc<Mutex<StepStampCache>>,
    session_id: &str,
    helper_id: Option<&str>,
    parent_turn_id: Option<&str>,
    kind: nexus_contracts::AgentUpdateKind,
    data: &mut serde_json::Value,
    occurred_at_ms: i64,
) {
    use nexus_contracts::AgentUpdateKind;
    let helper_key = helper_id.map(str::trim).unwrap_or("");

    if matches!(kind, AgentUpdateKind::TurnEnd) {
        if let Ok(mut cache) = step_cache.lock() {
            cache.clear_open(session_id, helper_key);
        }
        return;
    }

    if is_empty_text_or_thinking(kind, data) {
        return;
    }

    let (step_kind, provider_id) = match kind {
        AgentUpdateKind::UserInput => (
            "message",
            first_non_empty_str(
                data,
                &["clientMessageId", "client_message_id", "messageId", "id"],
            ),
        ),
        AgentUpdateKind::Text => (
            "text",
            first_non_empty_str(
                data,
                &["itemId", "item_id", "messageId", "message_id", "id"],
            ),
        ),
        AgentUpdateKind::Thinking => (
            "thinking",
            first_non_empty_str(
                data,
                &["itemId", "item_id", "messageId", "message_id", "id"],
            ),
        ),
        AgentUpdateKind::ToolCall => (
            "tool_call",
            first_non_empty_str(data, &["toolCallId", "tool_call_id", "id"]),
        ),
        AgentUpdateKind::Plan => (
            "plan",
            first_non_empty_str(data, &["id", "planId", "plan_id"]),
        ),
        AgentUpdateKind::Compaction => (
            "compaction",
            first_non_empty_str(data, &["operationId", "operation_id"]),
        ),
        AgentUpdateKind::DeliveryStatus => {
            let is_error = data.get("kind").and_then(serde_json::Value::as_str)
                == Some("turn_error");
            if !is_error {
                return;
            }
            (
                "error",
                first_non_empty_str(data, &["clientMessageId", "client_message_id"]),
            )
        }
        AgentUpdateKind::Commands | AgentUpdateKind::TurnEnd => return,
    };

    let exchange_id = first_non_empty_str(data, &["exchangeId", "exchange_id"]);
    let dedup_key = nexus_store::repos::canonical_step_dedup_key(
        step_kind,
        provider_id.as_deref(),
        exchange_id.as_deref(),
        None,
    );

    if let Some(existing_num) = data
        .get("stepNumber")
        .or_else(|| data.get("step_number"))
        .and_then(serde_json::Value::as_u64)
        .filter(|n| *n > 0)
    {
        if let Some(existing_id) = first_non_empty_str(data, &["stepId", "step_id"]) {
            let stamp = nexus_store::repos::StepStamp {
                step_number: existing_num,
                step_id: existing_id,
                turn_id: first_non_empty_str(data, &["turnId", "turn_id"]),
                helper_id: helper_id.map(str::to_string),
                parent_turn_id: parent_turn_id.map(str::to_string),
            };
            if let Ok(mut cache) = step_cache.lock() {
                cache.record(
                    session_id,
                    helper_key,
                    step_kind,
                    dedup_key.as_deref(),
                    stamp,
                );
            }
        }
        return;
    }

    // Fast path 1: in-memory dedup hit (zero SQLite lock / zero write).
    if let Some(ref dk) = dedup_key {
        let cached = step_cache
            .lock()
            .ok()
            .and_then(|cache| cache.get_by_dedup(session_id, helper_key, dk));
        if let Some(stamp) = cached {
            if let Ok(mut cache) = step_cache.lock() {
                cache.record(session_id, helper_key, step_kind, Some(dk), stamp.clone());
            }
            nexus_store::repos::stamp_payload_with_step(data, &stamp);
            return;
        }
    } else {
        // Fast path 2: chunk without an ID belongs to the currently open step of the same kind.
        let open = step_cache
            .lock()
            .ok()
            .and_then(|cache| cache.get_open_same_kind(session_id, helper_key, step_kind));
        if let Some(stamp) = open {
            nexus_store::repos::stamp_payload_with_step(data, &stamp);
            return;
        }
    }

    let turn_id = first_non_empty_str(data, &["turnId", "turn_id", "runId", "run_id"]);
    match nexus_store::repos::ConversationSteps::new(store)
        .allocate_step(nexus_store::repos::NewConversationStep {
            session_id: session_id.to_string(),
            helper_id: helper_id.map(str::to_string),
            turn_id,
            parent_turn_id: parent_turn_id.map(str::to_string),
            step_id: None,
            dedup_key: dedup_key.clone(),
            kind: step_kind.to_string(),
            source: "harness".to_string(),
            occurred_at_ms: Some(occurred_at_ms),
            payload: None,
        })
        .await
    {
        Ok(allocated) => {
            let stamp = allocated.step.stamp();
            if let Ok(mut cache) = step_cache.lock() {
                cache.record(
                    session_id,
                    helper_key,
                    step_kind,
                    dedup_key.as_deref(),
                    stamp.clone(),
                );
            }
            nexus_store::repos::stamp_payload_with_step(data, &stamp);
        }
        Err(error) => {
            tracing::error!(
                target: "nexus::conversation_steps",
                session_id = %session_id,
                helper_id = ?helper_id,
                kind = step_kind,
                error = %error,
                "failed to allocate durable conversation step number"
            );
            if let Some(obj) = data.as_object_mut() {
                obj.insert(
                    "stepAllocationError".to_string(),
                    serde_json::Value::String(error.to_string()),
                );
            }
        }
    }
}

#[cfg(test)]
mod step_stamping_tests {
    use super::*;
    use nexus_contracts::{
        AgentUpdateKind, ChildResolution, ChildStream, EventSink, SessionId, WsEvent,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn ws_sink_stamps_prompts_text_tools_and_isolated_helpers_before_stream_and_broadcast() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        nexus_store::repos::ConversationSteps::new(&store)
            .ensure_schema()
            .await
            .unwrap();

        let sink = WsSink::new(64, Some(Arc::clone(&store)));
        let mut rx = sink.subscribe();
        let sid = SessionId("s_ws_steps".into());

        // 1. Prompt typed in terminal / ACP
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "clientMessageId": "cm_1",
                "turnId": "turn_1",
                "text": "check status"
            }),
        })
        .await;

        // 2. Two streamed text chunks with same itemId -> must share step 2
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "itemId": "msg_1", "turnId": "turn_1", "text": "Checking " }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "itemId": "msg_1", "turnId": "turn_1", "text": "now..." }),
        })
        .await;

        // 3. ToolCall start + Allow/Result update with same id -> must share step 3
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: serde_json::json!({ "id": "call_9", "turnId": "turn_1", "tool": "Read", "status": "running" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: serde_json::json!({ "id": "call_9", "turnId": "turn_1", "status": "completed", "approved": true }),
        })
        .await;

        // 4. Helper/subagent child update -> own sequence starting at 1 with parentTurnId
        sink.emit(WsEvent::ChildAgentUpdate {
            session_id: sid.clone(),
            child: ChildStream {
                harness: "claude".into(),
                root: "turn_1".into(),
                id: Some("helper_sub_9".into()),
                locator: "helper_sub_9".into(),
                parent: Some("turn_1".into()),
                parent_ref: None,
                depth: Some(1),
                resolution: ChildResolution::LineageVerified,
                evidence: None,
            },
            kind: AgentUpdateKind::Text,
            source_ref: "sub_ref_1".into(),
            data: serde_json::json!({ "itemId": "sub_msg_1", "parentTurnId": "turn_1", "text": "helper reply" }),
        })
        .await;

        // Collect all 6 broadcast notifications (ignoring any derived AgentStatus events)
        let mut main_steps = Vec::new();
        let mut child_steps = Vec::new();
        while let Ok(notif) = rx.try_recv() {
            let v = serde_json::to_value(&notif).unwrap();
            let params = &v["params"];
            match params["type"].as_str() {
                Some("agent.update") => {
                    main_steps.push((
                        params["kind"].as_str().unwrap().to_string(),
                        params["data"]["stepNumber"].as_u64(),
                        params["data"]["stepId"].as_str().map(str::to_string),
                    ));
                }
                Some("child_agent.update") => {
                    child_steps.push((
                        params["data"]["stepNumber"].as_u64(),
                        params["data"]["helperId"].as_str().map(str::to_string),
                        params["data"]["parentTurnId"].as_str().map(str::to_string),
                    ));
                }
                _ => {}
            }
        }

        let base = nexus_store::repos::LIVE_STEP_NUMBER_BASE;
        assert_eq!(main_steps.len(), 5);
        assert_eq!(main_steps[0].1, Some(base));
        assert_eq!(main_steps[1].1, Some(base + 1));
        assert_eq!(main_steps[2].1, Some(base + 1));
        assert_eq!(main_steps[1].2, main_steps[2].2, "streamed chunks share stepId");
        assert_eq!(main_steps[3].1, Some(base + 2));
        assert_eq!(main_steps[4].1, Some(base + 2));
        assert_eq!(main_steps[3].2, main_steps[4].2, "tool start and result/approval share stepId");

        assert_eq!(child_steps.len(), 1);
        assert_eq!(child_steps[0].0, Some(base));
        assert_eq!(child_steps[0].1.as_deref(), Some("helper_sub_9"));
        assert_eq!(child_steps[0].2.as_deref(), Some("turn_1"));
    }

    #[tokio::test]
    async fn streamed_chunks_with_and_without_ids_perform_exactly_one_store_write() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();

        let sink = WsSink::new(128, Some(Arc::clone(&store)));
        let mut rx = sink.subscribe();
        let sid = SessionId("s_stream_cache".into());

        let writes_before = store.step_store_write_count();

        // First chunk opens the step (1 DB write).
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "itemId": "msg_stream_1", "text": "chunk 0" }),
        })
        .await;

        // 24 more chunks with the same itemId: 0 DB writes.
        for i in 1..25 {
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: serde_json::json!({ "itemId": "msg_stream_1", "text": format!("chunk {i}") }),
            })
            .await;
        }

        // 25 more chunks WITHOUT any itemId: must attach to the open Text step with 0 DB writes.
        for i in 25..50 {
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::Text,
                data: serde_json::json!({ "text": format!("untagged chunk {i}") }),
            })
            .await;
        }

        let writes_after = store.step_store_write_count();
        assert_eq!(
            writes_after - writes_before,
            1,
            "50 streamed chunks (with and without itemId) must issue exactly 1 store write"
        );

        let mut seen_numbers = Vec::new();
        let mut seen_ids = std::collections::HashSet::new();
        while let Ok(notif) = rx.try_recv() {
            let params = notif.params.unwrap();
            if notif.method == "agent.update" {
                seen_numbers.push(params["data"]["stepNumber"].as_u64());
                if let Some(id) = params["data"]["stepId"].as_str() {
                    seen_ids.insert(id.to_string());
                }
            }
        }
        assert_eq!(seen_numbers.len(), 50);
        assert!(seen_numbers.iter().all(|n| *n == Some(nexus_store::repos::LIVE_STEP_NUMBER_BASE)));
        assert_eq!(seen_ids.len(), 1);
    }

    #[tokio::test]
    async fn idless_messages_and_tool_calls_get_distinct_numbers_and_legacy_pact_sorts_strictly_before_live() {
        let dir = std::env::temp_dir().join(format!("nexus-ws-legacy-base-{}", uuid::Uuid::new_v4()));
        let sid_str = "s_legacy_real_path";
        // Real binary pactree recording on disk (never opened or read by nexus.db allocation).
        let rec_dir = dir.join("recordings").join("hooks").join(sid_str);
        std::fs::create_dir_all(&rec_dir).unwrap();
        let legacy_pact = rec_dir.join("agent.pact");
        let pact_bytes = b"\x00PACTREE_BINARY_LEGACY_SEGMENT\x01\x02\x03";
        std::fs::write(&legacy_pact, pact_bytes).unwrap();

        let db_path = dir.join("nexus.db");
        let daemon_store = nexus_store::DaemonStore::open(db_path.to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon_store.compatibility_store());
        let sink = WsSink::new(64, Some(Arc::clone(&store)));
        let mut rx = sink.subscribe();
        let sid = SessionId(sid_str.into());

        // Legacy PACT read assigns 1..=5; live WsSink::emit starts at LIVE_STEP_NUMBER_BASE (1_000_000_000).
        let legacy_steps = nexus_store::repos::number_legacy_records(&[
            serde_json::json!({ "kind": "message" }),
            serde_json::json!({ "kind": "text" }),
            serde_json::json!({ "kind": "tool_call" }),
            serde_json::json!({ "kind": "text" }),
            serde_json::json!({ "kind": "message" }),
        ]);
        let mut combined: Vec<u64> = legacy_steps
            .iter()
            .map(|v| v["stepNumber"].as_u64().unwrap())
            .collect();

        // 2 consecutive ID-less UserInput + 2 consecutive ID-less ToolCall -> distinct live numbers.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "first idless prompt" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "second idless prompt" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: serde_json::json!({ "name": "Read" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: serde_json::json!({ "name": "Edit" }),
        })
        .await;

        let mut live_numbers = Vec::new();
        while let Ok(notif) = rx.try_recv() {
            let params = notif.params.unwrap();
            if notif.method == "agent.update" {
                live_numbers.push(params["data"]["stepNumber"].as_u64().unwrap());
            }
        }
        assert_eq!(std::fs::read(&legacy_pact).unwrap(), pact_bytes);
        let _ = std::fs::remove_dir_all(&dir);

        let base = nexus_store::repos::LIVE_STEP_NUMBER_BASE;
        assert_eq!(live_numbers, vec![base, base + 1, base + 2, base + 3]);
        combined.extend(live_numbers);
        let unique: std::collections::HashSet<u64> = combined.iter().copied().collect();
        assert_eq!(unique.len(), combined.len(), "zero duplicate numbers across legacy + live");
        assert!(combined.windows(2).all(|w| w[0] < w[1]), "every legacy step sorts strictly before every live step");
    }

    #[tokio::test]
    async fn offline_and_online_status_clear_stale_foreground_turn_after_midturn_kill() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        let sink = WsSink::new(16, Some(store));
        let sid = SessionId("s_killed_midturn".to_string());

        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "text": "partial answer before kill" }),
        })
        .await;
        assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(true));

        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: nexus_contracts::Presence::Offline,
            paused: false,
        })
        .await;
        assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(false));

        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "text": "replayed tail before online" }),
        })
        .await;
        assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(true));

        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: nexus_contracts::Presence::Online,
            paused: false,
        })
        .await;
        assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(false));
    }

    #[tokio::test]
    async fn standalone_settlement_preserves_open_step_cache_and_skips_materializer_fold() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let sid = SessionId("s_standalone_settle".to_string());
        Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: sid.clone(),
                name: Some("standalone-settle".into()),
                agent: Some("demo".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("ck_standalone_settle".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        let sink = WsSink::new(32, Some(store.clone()));
        let mut rx = sink.subscribe();

        // A input, B admitted on same lane, A ID-less text.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "prompt A", "clientMessageId": "cm_a" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "prompt B", "clientMessageId": "cm_b" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "text": "A first chunk" }),
        })
        .await;

        // B settles as a proven interrupted TurnEnd while A still owns the active turn.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: serde_json::json!({
                "status": "interrupted",
                "reason": "interrupted",
                "clientMessageId": "cm_b",
                "_provenBoundary": true,
            }),
        })
        .await;

        // A continues streaming ID-less text on the same turn and open step.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::Text,
            data: serde_json::json!({ "text": "A second chunk" }),
        })
        .await;

        let mut a_chunks = Vec::new();
        let mut b_ends = 0usize;
        while let Ok(notif) = rx.try_recv() {
            if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
                notif.params.map(serde_json::from_value::<WsEvent>)
            {
                if kind == AgentUpdateKind::Text {
                    a_chunks.push((
                        data["turnId"].as_str().unwrap().to_string(),
                        data["stepNumber"].as_u64().unwrap(),
                    ));
                } else if kind == AgentUpdateKind::TurnEnd && data["clientMessageId"] == "cm_b" {
                    assert!(
                        data.get("standaloneSettlement").is_none(),
                        "internal standaloneSettlement marker must not leak on wire: {data}"
                    );
                    b_ends += 1;
                }
            }
        }
        assert_eq!(b_ends, 1, "B's proven interrupted TurnEnd must publish");
        assert_eq!(a_chunks.len(), 2);
        assert_eq!(
            a_chunks[0].0, a_chunks[1].0,
            "A's active turnId must not be sealed by B's standalone settlement"
        );
        assert_eq!(
            a_chunks[0].1, a_chunks[1].1,
            "A's open step cache must not be cleared by B's standalone settlement"
        );
        assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(true));

        let mut rows = store
            .conn
            .query(
                "SELECT COUNT(*) FROM agent_session_messages WHERE session_id = ?1",
                [sid.0.clone()],
            )
            .await
            .unwrap();
        let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
        assert_eq!(
            count, 0,
            "B's standalone settlement must not fold A's buffered events as interrupted"
        );

        // Check B's stored row and catch-up replay BEFORE A commits (unified store evicts
        // stream_events on each foreground turn_end commit).
        let (rows_before_a_end, _) = nexus_store::repos::StreamEvents::new(&store)
            .since_with_eviction(&sid, 0)
            .await
            .unwrap();
        let mut saw_b_stored = false;
        for row in &rows_before_a_end {
            let raw: serde_json::Value = serde_json::from_str(&row.data).unwrap();
            let replay = crate::daemon::gateway_stream_socket::decode_agent_catchup_data(row);
            assert!(
                replay.get("standaloneSettlement").is_none(),
                "standaloneSettlement must not leak on catch-up replay: {replay}"
            );
            if raw["clientMessageId"] == "cm_b" && row.kind == "turn_end" {
                assert_eq!(raw["standaloneSettlement"], serde_json::json!(true));
                saw_b_stored = true;
            }
        }
        assert!(saw_b_stored, "B's standalone settlement row must be stored before A commits");

        // Now A finishes normally: deferred fold must record A's turn as `final`, NOT `interrupted`.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: serde_json::json!({
                "status": "done",
                "clientMessageId": "cm_a",
            }),
        })
        .await;
        let mut turn_rows = store
            .conn
            .query(
                "SELECT status FROM agent_session_turns WHERE session_id = ?1",
                [sid.0.clone()],
            )
            .await
            .unwrap();
        let mut statuses = Vec::new();
        while let Some(row) = turn_rows.next().await.unwrap() {
            statuses.push(row.get::<String>(0).unwrap());
        }
        assert_eq!(
            statuses,
            vec!["final".to_string()],
            "A's successful TurnEnd must materialize as final despite B's earlier standalone interrupted TurnEnd"
        );

        // Verify an ordinary incoming TurnEnd cannot smuggle standaloneSettlement to suppress fold.
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "prompt C", "clientMessageId": "cm_c" }),
        })
        .await;
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: serde_json::json!({
                "status": "interrupted",
                "clientMessageId": "cm_c",
                "standaloneSettlement": true,
            }),
        })
        .await;
        let mut saw_c_live = false;
        while let Ok(notif) = rx.try_recv() {
            if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
                notif.params.map(serde_json::from_value::<WsEvent>)
            {
                if kind == AgentUpdateKind::TurnEnd && data["clientMessageId"] == "cm_c" {
                    assert!(
                        data.get("standaloneSettlement").is_none(),
                        "ordinary TurnEnd must strip standaloneSettlement on live wire: {data}"
                    );
                    saw_c_live = true;
                }
            }
        }
        assert!(saw_c_live, "C's interrupted TurnEnd must publish on live wire");
        let mut turn_rows = store
            .conn
            .query(
                "SELECT status FROM agent_session_turns WHERE session_id = ?1 ORDER BY last_stream_event_id ASC, id ASC",
                [sid.0.clone()],
            )
            .await
            .unwrap();
        let mut statuses = Vec::new();
        while let Some(row) = turn_rows.next().await.unwrap() {
            statuses.push(row.get::<String>(0).unwrap());
        }
        assert_eq!(
            statuses,
            vec!["final".to_string(), "interrupted".to_string()],
            "ordinary TurnEnd must never inherit reserved standaloneSettlement marker"
        );
    }
}

#[cfg(test)]
mod resumed_boundary_tests {
    use super::*;
    use nexus_contracts::AgentUpdateKind as Kind;
    use serde_json::json;

    #[test]
    fn resumed_native_keeps_incomplete_boundary_when_next_producer_starts() {
        let mut registry = TurnLaneRegistry::default();
        let mut a = json!({"clientMessageId":"one","producerTurnId":"a","text":"first"});
        registry.admit_and_stamp("session","",Kind::UserInput,&mut a);
        let key = ("session".to_string(), String::new());
        registry.lanes.get_mut(&key).unwrap().active.as_mut().unwrap().resumed_native = true;
        let mut end = json!({"status":"incomplete","incompleteContinuation":true,
            "_syntheticStop":true,"_noPendingStopMarker":true,"_targetTurnId":a["turnId"]});
        registry.admit_and_stamp("session","",Kind::TurnEnd,&mut end);
        assert_eq!(end["incompleteContinuation"],true);
        assert_eq!(end["pieceCount"],2);
        let mut b = json!({"clientMessageId":"two","producerTurnId":"b","text":"second"});
        registry.admit_and_stamp("session","",Kind::UserInput,&mut b);
        assert_ne!(b["turnId"],a["turnId"]);
        assert_eq!(b["pieceSeq"],1);
    }

    #[tokio::test]
    async fn producer_and_tool_must_agree_on_reported_owner() {
        let dir = tempfile::tempdir().unwrap();
        let daemon = nexus_store::DaemonStore::open_with_transport(
            &dir.path().join("nexus.db").to_string_lossy(),
            &dir.path().join("transport.db").to_string_lossy(),
        ).await.unwrap();
        let store = daemon.compatibility_store();
        let conn = store.identity_conn();
        for id in ["b","a"] {
            conn.execute("INSERT INTO chat_turn_owners(session_id,helper_id,turn_id,owner,segment,producer,started,incomplete)
                VALUES ('s','',?1,'pact',?1,?1,1,1)",libsql::params![id]).await.unwrap();
        }
        conn.execute("INSERT INTO chat_tool_owners SELECT session_id,helper_id,producer,position FROM chat_turn_owners",()).await.unwrap();
        for (producer,tool,accept) in [("a","a",true),("a","b",false),("b","a",false)] {
            let mut rows=conn.query(WsSink::REPORTED_OWNER,libsql::params!["s","",producer,tool]).await.unwrap();
            assert_eq!(rows.next().await.unwrap().is_some(),accept);
        }
    }
}

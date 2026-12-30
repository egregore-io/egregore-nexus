//! Stop-interrupted prompt origin tracking, matching, priority bus recovery, and non-cancellable
//! operator interruption settlement.
//!
//! All concrete harness rendering rules stay behind the owning harness boundary; this module
//! manages harness-neutral origin tracking, post-Stop keystroke proof, owned bus recovery
//! obligations, and durable operator settlement reconciliation.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_common::input_receipt::InputReceiptKind;
use nexus_harness_claude::native::{
    forwarder::ClaudeForwarderStats,
    model_reporting::ClaudeResponseModel,
    receipt::matches_submitted_prompt,
    turn_observation::{ClaudeNativeTurnRecord, ClaudeNativeTurnRecordKind},
};
use nexus_pty::TurnAcceptanceObserver;

use super::claude_native_forwarder::{
    prune_transcript_accepted, ClaudeAcceptedInputRegistration, ClaudeActivity,
    ClaudeTurnCompletion, PendingAcceptedInput,
};

const MAX_TRACKED_DELIVERED_PROMPTS: usize = 64;

/// Origin of a prompt delivered to a headed session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveredPromptOrigin {
    /// ALL `<nexus ...>` bus deliveries (DM, channel, thread, topic, notification).
    Bus,
    /// Raw operator chat `prompt` via `command_intents` / `admit_operator_prompt`.
    Operator,
}

/// Target identity for an interrupted prompt match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InterruptedMatchTarget {
    Tracked(u64),
    BusRecovery(u64),
}

/// Match result when a headed composer holds an interrupted Nexus-delivered prompt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InterruptedPromptMatch {
    pub(crate) target: InterruptedMatchTarget,
    pub(crate) pending_id: u64,
    pub(crate) origin: DeliveredPromptOrigin,
    pub(crate) raw_text: String,
    pub(crate) was_native_queued: bool,
}

/// Outcome of waiting for an operator prompt's native `.jsonl` acceptance, mid-turn native queue
/// binding, or Stop interruption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OperatorAcceptance {
    Accepted,
    Queued,
    Interrupted,
}

/// Atomic outcome of attempting to retain an operator prompt as natively queued.
pub(crate) enum OperatorQueueRetain {
    Accepted,
    Interrupted(ClaudeAcceptedInputRegistration),
    Retained,
}

#[derive(Clone)]
pub(crate) struct TrackedDeliveredPrompt {
    pub(crate) id: u64,
    pub(crate) pending_id: u64,
    pub(crate) origin: DeliveredPromptOrigin,
    pub(crate) raw_text: String,
    pub(crate) native_session: Option<String>,
    pub(crate) prompt_id: Option<String>,
    pub(crate) delivered_to_tui: bool,
    /// Wall-clock ms when this prompt first reached the native terminal. An interruption Claude
    /// recorded before this moment cannot be about this prompt (T-1050 redirect).
    pub(crate) delivered_at_ms: Option<u64>,
    pub(crate) replied: bool,
    pub(crate) interrupted: bool,
    pub(crate) interrupted_at: Option<Instant>,
    pub(crate) turn_closed_by_interrupt: bool,
    pub(crate) transcript_credited: bool,
    pub(crate) settled: bool,
    pub(crate) interrupt_key_mark: Option<u64>,
    pub(crate) was_native_queued: bool,
    pub(crate) observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    pub(crate) interrupt_claimed: bool,
}

/// Original un-accepted queue receipt linked to an interrupted bus recovery obligation.
#[derive(Clone)]
pub(crate) struct LinkedOriginalBusReceipt {
    pub(crate) pending_id: u64,
    pub(crate) observer: Arc<dyn TurnAcceptanceObserver>,
    pub(crate) settlement_override: Arc<Mutex<Option<Result<(), String>>>>,
}

/// Owned priority recovery obligation for an interrupted bus prompt.
///
/// Created before the first destructive composer clear and retained across cancellations and
/// pre-entry deferrals until a fresh redelivery attempt either succeeds (`Accepted`/`Queued`) or
/// crosses an uncertain Enter/session rotation.
#[derive(Clone)]
pub(crate) struct BusRecoveryObligation {
    pub(crate) id: u64,
    pub(crate) orig_pending_id: u64,
    pub(crate) raw_text: String,
    pub(crate) native_session: Option<String>,
    pub(crate) interrupt_key_mark: Option<u64>,
    pub(crate) clear_attempted: bool,
    pub(crate) composer_cleared: bool,
    pub(crate) in_flight: bool,
    pub(crate) linked_original: Option<LinkedOriginalBusReceipt>,
}

/// Retained operator interruption settlement obligation when a durable store write fails or is
/// running asynchronously in a non-cancellable task.
#[derive(Clone)]
pub(crate) struct RetainedOperatorSettlement {
    pub(crate) id: u64,
    pub(crate) observer: Arc<dyn TurnAcceptanceObserver>,
    pub(crate) reason: String,
    pub(crate) delivered: bool,
    pub(crate) in_flight: bool,
}

#[derive(Default)]
pub(crate) struct InterruptedPromptTracker {
    pub(crate) prompts: VecDeque<TrackedDeliveredPrompt>,
    pub(crate) bus_recoveries: VecDeque<BusRecoveryObligation>,
    pub(crate) retained_operator_settlements: VecDeque<RetainedOperatorSettlement>,
    next_id: u64,
    next_recovery_id: u64,
    next_settlement_id: u64,
}

impl InterruptedPromptTracker {
    pub(crate) fn new() -> Self {
        Self {
            prompts: VecDeque::new(),
            bus_recoveries: VecDeque::new(),
            retained_operator_settlements: VecDeque::new(),
            next_id: 1,
            next_recovery_id: 1,
            next_settlement_id: 1,
        }
    }

    pub(crate) fn push_tracked(
        &mut self,
        pending_id: u64,
        origin: DeliveredPromptOrigin,
        raw_text: String,
        native_session: Option<String>,
        delivered_to_tui: bool,
        observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.prompts.push_back(TrackedDeliveredPrompt {
            id,
            pending_id,
            origin,
            raw_text,
            native_session,
            prompt_id: None,
            delivered_to_tui,
            delivered_at_ms: delivered_to_tui.then(delivered_now_ms),
            replied: false,
            interrupted: false,
            interrupted_at: None,
            turn_closed_by_interrupt: false,
            transcript_credited: false,
            settled: false,
            interrupt_key_mark: None,
            was_native_queued: false,
            observer,
            interrupt_claimed: false,
        });
        while self.prompts.len() > MAX_TRACKED_DELIVERED_PROMPTS {
            self.prompts.pop_front();
        }
        id
    }

    pub(crate) fn remove_undelivered_for_pending(&mut self, pending_id: u64) {
        self.prompts
            .retain(|tracked| !(tracked.pending_id == pending_id && !tracked.delivered_to_tui));
    }

    pub(crate) fn mark_delivered_to_tui(&mut self, pending_id: u64, was_native_queued: bool) {
        if let Some(tracked) = self
            .prompts
            .iter_mut()
            .rev()
            .find(|tracked| tracked.pending_id == pending_id)
        {
            tracked.delivered_to_tui = true;
            tracked.delivered_at_ms.get_or_insert_with(delivered_now_ms);
            if was_native_queued && !tracked.transcript_credited {
                tracked.was_native_queued = true;
            }
        }
    }

    /// A native receipt proves this prompt reached Claude no later than the receipt's own time;
    /// never stamp delivery later than that (an interruption recorded after the receipt but
    /// observed after it must still be attributable to this prompt).
    pub(crate) fn stamp_native_receipt(&mut self, pending_id: u64, native_at_ms: Option<u64>) {
        let Some(native_at_ms) = native_at_ms else {
            return;
        };
        if let Some(tracked) = self
            .prompts
            .iter_mut()
            .rev()
            .find(|tracked| tracked.pending_id == pending_id)
        {
            tracked.delivered_at_ms = Some(
                tracked
                    .delivered_at_ms
                    .map_or(native_at_ms, |stamped| stamped.min(native_at_ms)),
            );
        }
    }

    pub(crate) fn mark_transcript_credited(&mut self, pending_id: u64) {
        if let Some(tracked) = self
            .prompts
            .iter_mut()
            .rev()
            .find(|tracked| tracked.pending_id == pending_id)
        {
            tracked.delivered_to_tui = true;
            tracked.delivered_at_ms.get_or_insert_with(delivered_now_ms);
            tracked.was_native_queued = false;
            tracked.transcript_credited = true;
        }
    }

    pub(crate) fn retire_settled_operator_prompts(&mut self) {
        self.prompts.retain(|tracked| {
            !(tracked.origin == DeliveredPromptOrigin::Operator && tracked.settled)
        });
    }

    pub(crate) fn retire_settled_operator_prompts_on_key_advance(&mut self, key_seq: u64) {
        self.prompts.retain(|tracked| {
            !(tracked.origin == DeliveredPromptOrigin::Operator
                && tracked.settled
                && tracked
                    .interrupt_key_mark
                    .is_some_and(|mark| key_seq > mark))
        });
    }

    pub(crate) fn mark_interrupted_on_stop(
        &mut self,
        native_session: Option<&str>,
        key_mark: Option<u64>,
    ) {
        let now = Instant::now();
        for tracked in self.prompts.iter_mut() {
            if tracked.delivered_to_tui
                && !tracked.replied
                && (tracked.native_session.is_none()
                    || native_session.is_none()
                    || tracked.native_session.as_deref() == native_session)
            {
                mark_tracked_interrupted(tracked, key_mark, now, false);
            }
        }
    }

    pub(crate) fn mark_back_in_composer(&mut self, pending_ids: &[u64], key_mark: Option<u64>) {
        if pending_ids.is_empty() {
            return;
        }
        let now = Instant::now();
        for tracked in self.prompts.iter_mut() {
            if !tracked.replied
                && !tracked.transcript_credited
                && pending_ids.contains(&tracked.pending_id)
            {
                tracked.was_native_queued = true;
                mark_tracked_interrupted(tracked, key_mark, now, false);
            }
        }
    }

    pub(crate) fn retain_for_session(
        &mut self,
        native_session: Option<&str>,
    ) -> Vec<LinkedOriginalBusReceipt> {
        self.prompts
            .retain(|tracked| tracked.native_session.as_deref() == native_session);
        let mut dropped_links = Vec::new();
        let mut kept = VecDeque::with_capacity(self.bus_recoveries.len());
        while let Some(ob) = self.bus_recoveries.pop_front() {
            if ob.native_session.as_deref() == native_session {
                kept.push_back(ob);
            } else if let Some(link) = ob.linked_original {
                dropped_links.push(link);
            }
        }
        self.bus_recoveries = kept;
        dropped_links
    }

    pub(crate) fn match_readable(
        &self,
        native_session: Option<&str>,
        box_text: &str,
        key_seq: u64,
        active_obligation_id: Option<u64>,
        matcher: fn(&str, &str) -> bool,
    ) -> Option<InterruptedPromptMatch> {
        if let Some(tracked) = self.prompts.iter().rev().find(|tracked| {
            tracked.delivered_to_tui
                && !tracked.replied
                && tracked.interrupted
                && !tracked.interrupt_claimed
                && tracked.interrupt_key_mark == Some(key_seq)
                && (tracked.native_session.is_none()
                    || native_session.is_none()
                    || tracked.native_session.as_deref() == native_session)
                && matcher(&tracked.raw_text, box_text)
        }) {
            return Some(InterruptedPromptMatch {
                target: InterruptedMatchTarget::Tracked(tracked.id),
                pending_id: tracked.pending_id,
                origin: tracked.origin,
                raw_text: tracked.raw_text.clone(),
                was_native_queued: tracked.was_native_queued,
            });
        }
        self.bus_recoveries
            .iter()
            .find(|ob| {
                !ob.composer_cleared
                    && (!ob.in_flight || active_obligation_id == Some(ob.id))
                    && ob.interrupt_key_mark == Some(key_seq)
                    && (ob.native_session.is_none()
                        || native_session.is_none()
                        || ob.native_session.as_deref() == native_session)
                    && ((active_obligation_id == Some(ob.id) && ob.clear_attempted)
                        || matcher(&ob.raw_text, box_text))
            })
            .map(|ob| InterruptedPromptMatch {
                target: InterruptedMatchTarget::BusRecovery(ob.id),
                pending_id: ob.orig_pending_id,
                origin: DeliveredPromptOrigin::Bus,
                raw_text: ob.raw_text.clone(),
                was_native_queued: ob.linked_original.is_some(),
            })
    }

    pub(crate) fn match_placeholder(
        &self,
        native_session: Option<&str>,
        key_seq: u64,
        active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        if let Some(tracked) = self.prompts.iter().rev().find(|tracked| {
            tracked.delivered_to_tui
                && !tracked.replied
                && tracked.interrupted
                && !tracked.interrupt_claimed
                && tracked.interrupt_key_mark == Some(key_seq)
                && (tracked.native_session.is_none()
                    || native_session.is_none()
                    || tracked.native_session.as_deref() == native_session)
        }) {
            return Some(InterruptedPromptMatch {
                target: InterruptedMatchTarget::Tracked(tracked.id),
                pending_id: tracked.pending_id,
                origin: tracked.origin,
                raw_text: tracked.raw_text.clone(),
                was_native_queued: tracked.was_native_queued,
            });
        }
        self.bus_recoveries
            .iter()
            .find(|ob| {
                !ob.composer_cleared
                    && (!ob.in_flight || active_obligation_id == Some(ob.id))
                    && ob.interrupt_key_mark == Some(key_seq)
                    && (ob.native_session.is_none()
                        || native_session.is_none()
                        || ob.native_session.as_deref() == native_session)
            })
            .map(|ob| InterruptedPromptMatch {
                target: InterruptedMatchTarget::BusRecovery(ob.id),
                pending_id: ob.orig_pending_id,
                origin: DeliveredPromptOrigin::Bus,
                raw_text: ob.raw_text.clone(),
                was_native_queued: ob.linked_original.is_some(),
            })
    }

    pub(crate) fn claim_next_bus_recovery(&mut self) -> Option<(u64, String, bool)> {
        let ob = self.bus_recoveries.iter_mut().find(|ob| !ob.in_flight)?;
        ob.in_flight = true;
        Some((ob.id, ob.raw_text.clone(), ob.composer_cleared))
    }

    pub(crate) fn stage_bus_recovery_from_tracked(
        &mut self,
        tracked_id: u64,
        linked_original: Option<LinkedOriginalBusReceipt>,
    ) -> Option<(u64, String, bool)> {
        let pos = self.prompts.iter().position(|tracked| {
            tracked.id == tracked_id && tracked.origin == DeliveredPromptOrigin::Bus
        })?;
        let tracked = self.prompts.remove(pos)?;
        let id = self.next_recovery_id;
        self.next_recovery_id += 1;
        let raw_text = tracked.raw_text.clone();
        self.bus_recoveries.push_back(BusRecoveryObligation {
            id,
            orig_pending_id: tracked.pending_id,
            raw_text: tracked.raw_text,
            native_session: tracked.native_session,
            interrupt_key_mark: tracked.interrupt_key_mark,
            clear_attempted: false,
            composer_cleared: false,
            in_flight: true,
            linked_original,
        });
        Some((id, raw_text, false))
    }

    pub(crate) fn claim_existing_bus_recovery(
        &mut self,
        obligation_id: u64,
    ) -> Option<(u64, String, bool)> {
        let ob = self
            .bus_recoveries
            .iter_mut()
            .find(|ob| ob.id == obligation_id && !ob.in_flight)?;
        ob.in_flight = true;
        Some((ob.id, ob.raw_text.clone(), ob.composer_cleared))
    }

    pub(crate) fn mark_bus_recovery_clear_attempted(&mut self, obligation_id: u64) {
        if let Some(ob) = self
            .bus_recoveries
            .iter_mut()
            .find(|ob| ob.id == obligation_id)
        {
            ob.clear_attempted = true;
        }
    }

    pub(crate) fn mark_bus_recovery_composer_cleared(&mut self, obligation_id: u64) {
        if let Some(ob) = self
            .bus_recoveries
            .iter_mut()
            .find(|ob| ob.id == obligation_id)
        {
            ob.composer_cleared = true;
        }
    }

    pub(crate) fn retire_bus_recovery(
        &mut self,
        obligation_id: u64,
    ) -> Option<BusRecoveryObligation> {
        let pos = self
            .bus_recoveries
            .iter()
            .position(|ob| ob.id == obligation_id)?;
        self.bus_recoveries.remove(pos)
    }

    pub(crate) fn release_bus_recovery_for_retry(
        &mut self,
        obligation_id: u64,
        composer_still_cleared: bool,
    ) {
        if let Some(ob) = self
            .bus_recoveries
            .iter_mut()
            .find(|ob| ob.id == obligation_id)
        {
            ob.in_flight = false;
            if !composer_still_cleared {
                ob.composer_cleared = false;
            }
        }
    }

    pub(crate) fn claim_operator_interrupt(&mut self, tracked_id: u64) -> Option<bool> {
        let tracked = self.prompts.iter_mut().find(|tracked| {
            tracked.id == tracked_id
                && tracked.origin == DeliveredPromptOrigin::Operator
                && !tracked.interrupt_claimed
        })?;
        tracked.interrupt_claimed = true;
        Some(tracked.settled)
    }

    pub(crate) fn release_operator_interrupt(&mut self, tracked_id: u64) {
        if let Some(tracked) = self.prompts.iter_mut().find(|t| t.id == tracked_id) {
            tracked.interrupt_claimed = false;
        }
    }

    pub(crate) fn take_operator_interrupt(
        &mut self,
        tracked_id: u64,
    ) -> Option<TrackedDeliveredPrompt> {
        let pos = self
            .prompts
            .iter()
            .position(|tracked| tracked.id == tracked_id)?;
        self.prompts.remove(pos)
    }

    pub(crate) fn stage_operator_settlement(
        &mut self,
        observer: Arc<dyn TurnAcceptanceObserver>,
        reason: String,
        delivered: bool,
    ) -> u64 {
        let id = self.next_settlement_id;
        self.next_settlement_id += 1;
        self.retained_operator_settlements
            .push_back(RetainedOperatorSettlement {
                id,
                observer,
                reason,
                delivered,
                in_flight: true,
            });
        id
    }

    pub(crate) fn complete_operator_settlement(&mut self, settlement_id: u64) {
        self.retained_operator_settlements
            .retain(|entry| entry.id != settlement_id);
    }

    pub(crate) fn release_failed_operator_settlement(&mut self, settlement_id: u64) {
        if let Some(entry) = self
            .retained_operator_settlements
            .iter_mut()
            .find(|entry| entry.id == settlement_id)
        {
            entry.in_flight = false;
        }
    }

    pub(crate) fn claim_operator_settlements_for_reconcile(
        &mut self,
    ) -> Vec<(u64, Arc<dyn TurnAcceptanceObserver>, String, bool)> {
        let mut out = Vec::new();
        for entry in self.retained_operator_settlements.iter_mut() {
            if !entry.in_flight {
                entry.in_flight = true;
                out.push((
                    entry.id,
                    entry.observer.clone(),
                    entry.reason.clone(),
                    entry.delivered,
                ));
            }
        }
        out
    }

    pub(crate) fn mark_active_prompts_replied(
        &mut self,
        native_session: Option<&str>,
        prompt_id: Option<&str>,
    ) {
        mark_active_prompts_replied(&mut self.prompts, native_session, prompt_id);
    }

    pub(crate) fn mark_prompts_interrupted(
        &mut self,
        native_session: Option<&str>,
        prompt_id: Option<&str>,
        key_mark: Option<u64>,
        recorded_at_ms: Option<u64>,
    ) {
        mark_prompts_interrupted(
            &mut self.prompts,
            native_session,
            prompt_id,
            key_mark,
            recorded_at_ms,
        );
    }

    pub(crate) fn update_prompts_on_stop(
        &mut self,
        native_session: Option<&str>,
        prompt_id: Option<&str>,
        key_mark: Option<u64>,
    ) {
        update_prompts_on_stop(&mut self.prompts, native_session, prompt_id, key_mark);
    }
}

fn mark_tracked_interrupted(
    tracked: &mut TrackedDeliveredPrompt,
    key_mark: Option<u64>,
    now: Instant,
    closed_turn: bool,
) {
    tracked.interrupted = true;
    if tracked.interrupted_at.is_none() {
        tracked.interrupted_at = Some(now);
    }
    if closed_turn {
        tracked.turn_closed_by_interrupt = true;
    }
    tracked.interrupt_key_mark = match (tracked.interrupt_key_mark, key_mark) {
        (Some(prev), Some(next)) => Some(prev.min(next)),
        (None, next) => next,
        (prev, None) => prev,
    };
}

pub(crate) fn mark_active_prompts_replied(
    prompts: &mut VecDeque<TrackedDeliveredPrompt>,
    native_session: Option<&str>,
    prompt_id: Option<&str>,
) {
    let matches_session = |tracked: &TrackedDeliveredPrompt| {
        tracked.native_session.is_none()
            || native_session.is_none()
            || tracked.native_session.as_deref() == native_session
    };
    if let Some(pid) = prompt_id {
        let mut any = false;
        for tracked in prompts.iter_mut() {
            if tracked.delivered_to_tui
                && !tracked.was_native_queued
                && !tracked.settled
                && matches_session(tracked)
                && tracked.prompt_id.as_deref() == Some(pid)
            {
                tracked.replied = true;
                tracked.interrupted = false;
                tracked.interrupted_at = None;
                tracked.turn_closed_by_interrupt = false;
                any = true;
            }
        }
        if any {
            return;
        }
    }
    if let Some(tracked) = prompts.iter_mut().rev().find(|tracked| {
        tracked.delivered_to_tui
            && !tracked.was_native_queued
            && !tracked.settled
            && matches_session(tracked)
            && (prompt_id.is_none() || tracked.prompt_id.is_none())
    }) {
        tracked.replied = true;
        tracked.interrupted = false;
        tracked.interrupted_at = None;
        tracked.turn_closed_by_interrupt = false;
    }
}

fn delivered_now_ms() -> u64 {
    u64::try_from(nexus_common::now()).unwrap_or(0)
}

/// `prompt_id` names the interrupted turn; `recorded_at_ms` is when Claude recorded the
/// interruption, when known (transcript records). The newest-unreplied fallback only covers a
/// prompt whose own Claude id is not known yet, so it never takes a prompt delivered after the
/// interruption was recorded: a redirect's own Esc interrupts the turn before it, and that record
/// can be observed after the redirect's Enter (T-1050).
pub(crate) fn mark_prompts_interrupted(
    prompts: &mut VecDeque<TrackedDeliveredPrompt>,
    native_session: Option<&str>,
    prompt_id: Option<&str>,
    key_mark: Option<u64>,
    recorded_at_ms: Option<u64>,
) {
    let now = Instant::now();
    let matches_session = |tracked: &TrackedDeliveredPrompt| {
        tracked.native_session.is_none()
            || native_session.is_none()
            || tracked.native_session.as_deref() == native_session
    };
    if let Some(pid) = prompt_id {
        let mut any = false;
        for tracked in prompts.iter_mut() {
            if tracked.delivered_to_tui
                && !tracked.replied
                && matches_session(tracked)
                && tracked.prompt_id.as_deref() == Some(pid)
            {
                mark_tracked_interrupted(tracked, key_mark, now, true);
                any = true;
            }
        }
        if any {
            return;
        }
    }
    if let Some(tracked) = prompts.iter_mut().rev().find(|tracked| {
        tracked.delivered_to_tui
            && !tracked.replied
            && !tracked.was_native_queued
            && matches_session(tracked)
            && !matches!(
                (recorded_at_ms, tracked.delivered_at_ms),
                (Some(recorded), Some(delivered)) if recorded < delivered
            )
    }) {
        mark_tracked_interrupted(tracked, key_mark, now, true);
    }
}

pub(crate) fn update_prompts_on_stop(
    prompts: &mut VecDeque<TrackedDeliveredPrompt>,
    native_session: Option<&str>,
    prompt_id: Option<&str>,
    key_mark: Option<u64>,
) {
    let now = Instant::now();
    let matches_session = |tracked: &TrackedDeliveredPrompt| {
        tracked.native_session.is_none()
            || native_session.is_none()
            || tracked.native_session.as_deref() == native_session
    };
    let handle = |tracked: &mut TrackedDeliveredPrompt| {
        if tracked.replied {
            tracked.interrupted = false;
            tracked.interrupted_at = None;
            tracked.turn_closed_by_interrupt = false;
        } else {
            mark_tracked_interrupted(tracked, key_mark, now, false);
        }
    };
    if let Some(pid) = prompt_id {
        let mut any = false;
        for tracked in prompts.iter_mut() {
            if tracked.delivered_to_tui
                && !tracked.was_native_queued
                && matches_session(tracked)
                && tracked.prompt_id.as_deref() == Some(pid)
            {
                handle(tracked);
                any = true;
            }
        }
        if any {
            return;
        }
    }
    if let Some(tracked) = prompts.iter_mut().rev().find(|tracked| {
        tracked.delivered_to_tui && !tracked.was_native_queued && matches_session(tracked)
    }) {
        handle(tracked);
    }
}

impl ClaudeTurnCompletion {
    pub(crate) fn mark_prompt_delivered_to_tui(&self, pending_id: u64, was_native_queued: bool) {
        let mut state = self.activity.lock().unwrap();
        state
            .interrupted
            .mark_delivered_to_tui(pending_id, was_native_queued);
    }

    /// Record an explicit interrupt (`interrupt_active_turn()`) on all un-replied delivered
    /// prompts for this session and capture `key_seq` for post-Stop verification.
    pub(crate) fn mark_interrupted_on_stop(&self, key_seq: Option<u64>) {
        let key_mark = key_seq.or_else(|| self.current_key_seq());
        let marked = {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            let session = state.native_session.clone();
            state
                .interrupted
                .mark_interrupted_on_stop(session.as_deref(), key_mark);
            true
        };
        if marked {
            self.notify.notify_waiters();
            self.submission_notify.notify_waiters();
        }
    }

    pub(crate) fn retire_settled_operator_prompts_on_key_advance(&self, key_seq: u64) {
        let mut state = self.activity.lock().unwrap();
        state
            .interrupted
            .retire_settled_operator_prompts_on_key_advance(key_seq);
    }

    pub(crate) fn is_pending_interrupted(&self, pending_id: u64) -> bool {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return false;
        }
        let inputs = self.accepted_inputs.lock().unwrap();
        if inputs
            .iter()
            .any(|p| p.id == pending_id && (p.transcript_credited || p.accepting))
        {
            return false;
        }
        state
            .interrupted
            .prompts
            .iter()
            .rev()
            .any(|t| t.pending_id == pending_id && t.interrupted && !t.replied && !t.settled)
    }

    pub(crate) fn is_prompt_interrupted_on_stop(&self, written: &str) -> bool {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return false;
        }
        let inputs = self.accepted_inputs.lock().unwrap();
        let matches_candidate = |pending: &PendingAcceptedInput| {
            pending.owner == self.owner
                && !pending.accepted.load(Ordering::SeqCst)
                && !pending.transcript_credited
                && !pending.retained_after_queue_admission
                && !pending.superseded_by_redelivery
                && matches_submitted_prompt(&pending.text, written)
        };
        let Some(pending) = inputs
            .iter()
            .rev()
            .find(|p| p.redelivering && matches_candidate(p))
            .or_else(|| inputs.iter().rev().find(|p| matches_candidate(p)))
        else {
            return false;
        };
        state
            .interrupted
            .prompts
            .iter()
            .rev()
            .any(|t| t.pending_id == pending.id && t.interrupted && !t.replied && !t.settled)
    }

    fn deadline_operator_outcome(
        &self,
        pending_id: u64,
        accepted: &AtomicBool,
    ) -> Result<OperatorAcceptance, String> {
        let state = self.activity.lock().unwrap();
        let inputs = self.accepted_inputs.lock().unwrap();
        if accepted.load(Ordering::SeqCst) {
            return Ok(OperatorAcceptance::Accepted);
        }
        if !state.valid_owner {
            return Err("native binding was replaced".into());
        }
        let in_flight_transcript = inputs
            .iter()
            .any(|p| p.id == pending_id && (p.transcript_credited || p.accepting));
        if !in_flight_transcript
            && state
                .interrupted
                .prompts
                .iter()
                .rev()
                .any(|t| t.pending_id == pending_id && t.interrupted && !t.replied && !t.settled)
        {
            return Ok(OperatorAcceptance::Interrupted);
        }
        Err("native input receipt timed out; submission outcome is unknown".to_string())
    }

    pub(crate) async fn wait_pending_operator_accepted(
        &self,
        pending_id: u64,
        accepted: &AtomicBool,
        queued_in_active_turn: &AtomicBool,
        timeout: Duration,
        interrupt_grace: Duration,
    ) -> Result<OperatorAcceptance, String> {
        let interrupt_key_gap = crate::daemon::pty_supervisor::INTERRUPT_KEY_GAP;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let changed = self.notify.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.is_current() {
                return Err("native binding was replaced".into());
            }
            if accepted.load(Ordering::SeqCst) {
                return Ok(OperatorAcceptance::Accepted);
            }
            let mut wake_after: Option<Duration> = None;
            let check_composer_text: Option<String> = {
                let state = self.activity.lock().unwrap();
                let inputs = self.accepted_inputs.lock().unwrap();
                let in_flight_transcript = inputs
                    .iter()
                    .any(|p| p.id == pending_id && (p.transcript_credited || p.accepting));
                let interrupted_tracked = state
                    .interrupted
                    .prompts
                    .iter()
                    .rev()
                    .find(|t| t.pending_id == pending_id && t.interrupted && !t.replied);
                if in_flight_transcript {
                    None
                } else if let Some(tracked) = interrupted_tracked {
                    if tracked.turn_closed_by_interrupt {
                        return Ok(OperatorAcceptance::Interrupted);
                    }
                    let elapsed = tracked
                        .interrupted_at
                        .map(|at| at.elapsed())
                        .unwrap_or(Duration::ZERO);
                    if elapsed >= interrupt_grace {
                        return Ok(OperatorAcceptance::Interrupted);
                    }
                    if elapsed >= interrupt_key_gap {
                        wake_after = Some(
                            Duration::from_millis(25).min(interrupt_grace.saturating_sub(elapsed)),
                        );
                        Some(tracked.raw_text.clone())
                    } else {
                        wake_after = Some(
                            interrupt_key_gap
                                .saturating_sub(elapsed)
                                .min(interrupt_grace.saturating_sub(elapsed)),
                        );
                        None
                    }
                } else if queued_in_active_turn.load(Ordering::SeqCst) {
                    return Ok(OperatorAcceptance::Queued);
                } else {
                    None
                }
            };
            if let Some(raw_text) = check_composer_text {
                if self.composer_shows(&raw_text) {
                    return Ok(OperatorAcceptance::Interrupted);
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return self.deadline_operator_outcome(pending_id, accepted);
            }
            let remaining = deadline.saturating_duration_since(now);
            match wake_after {
                Some(wait_slice) => {
                    let slice = wait_slice.min(remaining);
                    tokio::select! {
                        () = &mut changed => {}
                        () = tokio::time::sleep(slice) => {}
                    }
                }
                None => {
                    if tokio::time::timeout(remaining, changed).await.is_err() {
                        return self.deadline_operator_outcome(pending_id, accepted);
                    }
                }
            }
        }
    }

    /// Mark active non-queued turn(s) replied when assistant reply text or tool activity arrives.
    pub(crate) fn observe_forwarder_stats(&self, stats: &ClaudeForwarderStats) {
        if stats.text_events == 0 && stats.tool_call_events == 0 {
            return;
        }
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let open_prompt_id = state.open.as_ref().and_then(|open| open.prompt_id.clone());
        let session = state.native_session.clone();
        state
            .interrupted
            .mark_active_prompts_replied(session.as_deref(), open_prompt_id.as_deref());
    }

    /// Check if `box_text` (extracted from `ComposerDraftState::Readable`) strictly matches an
    /// un-replied interrupted prompt delivered by Nexus with zero post-Stop human keystrokes.
    pub(crate) fn match_interrupted_readable(
        &self,
        box_text: &str,
        key_seq: u64,
        active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return None;
        }
        state
            .interrupted
            .retire_settled_operator_prompts_on_key_advance(key_seq);
        let session = state.native_session.clone();
        state.interrupted.match_readable(
            session.as_deref(),
            box_text,
            key_seq,
            active_obligation_id,
            nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text,
        )
    }

    /// Check if a sole collapsed `[Pasted text #N +M lines]` placeholder matches an un-replied
    /// interrupted prompt delivered by Nexus with zero intervening human keystrokes since Stop.
    pub(crate) fn match_interrupted_placeholder(
        &self,
        key_seq: u64,
        active_obligation_id: Option<u64>,
    ) -> Option<InterruptedPromptMatch> {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return None;
        }
        state
            .interrupted
            .retire_settled_operator_prompts_on_key_advance(key_seq);
        let session = state.native_session.clone();
        state
            .interrupted
            .match_placeholder(session.as_deref(), key_seq, active_obligation_id)
    }

    pub(crate) fn claim_operator_interrupt(&self, tracked_id: u64) -> Option<bool> {
        let mut state = self.activity.lock().unwrap();
        state.interrupted.claim_operator_interrupt(tracked_id)
    }

    pub(crate) fn release_operator_interrupt(&self, tracked_id: u64) {
        let mut state = self.activity.lock().unwrap();
        state.interrupted.release_operator_interrupt(tracked_id);
    }

    /// Settle an in-flight interrupted operator prompt immediately without waiting for the next
    /// prompt to clear the composer. Retains the `TrackedDeliveredPrompt` with `settled = true`
    /// and `observer = None` if `composer_cleared == false`, so a subsequent delivery still
    /// recognizes and clears the returned text without saving a draft or re-emitting `TurnEnd`.
    pub(crate) fn settle_in_flight_interrupted_operator(
        &self,
        pending_id: u64,
        reason: &str,
        composer_cleared: bool,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let (observer, delivered) = {
            let mut state = self.activity.lock().unwrap();
            let mut inputs = self.accepted_inputs.lock().unwrap();
            let mut native_recorded = false;
            if let Some(input_pos) = inputs.iter().position(|pending| pending.id == pending_id) {
                let pending = inputs.remove(input_pos).unwrap();
                if pending.accepted.load(Ordering::SeqCst) || pending.transcript_credited {
                    native_recorded = true;
                }
                *pending.settlement_override.lock().unwrap() = Some(Ok(()));
            }
            let pos = state
                .interrupted
                .prompts
                .iter()
                .position(|tracked| tracked.pending_id == pending_id);
            let observer = if let Some(pos) = pos {
                if composer_cleared {
                    let tracked = state.interrupted.prompts.remove(pos).unwrap();
                    native_recorded |= tracked.transcript_credited;
                    tracked.observer
                } else {
                    let tracked = &mut state.interrupted.prompts[pos];
                    native_recorded |= tracked.transcript_credited;
                    tracked.settled = true;
                    tracked.interrupt_claimed = false;
                    tracked.observer.take()
                }
            } else {
                None
            };
            (observer, native_recorded)
        };
        self.notify.notify_waiters();
        self.receipt_poll_wake.notify_waiters();
        let observer = observer?;
        let reason = reason.to_string();
        let settlement_id = {
            let mut state = self.activity.lock().unwrap();
            state
                .interrupted
                .stage_operator_settlement(observer.clone(), reason.clone(), delivered)
        };
        spawn_operator_settlement_task(
            &self.activity,
            settlement_id,
            observer,
            reason,
            delivered,
            "interrupted operator settlement failed durable commit; retaining obligation for reconciliation",
        )
    }

    /// Retire an interrupted operator prompt after clearing it from the composer and settle its
    /// durable state + observer inside a non-cancellable spawned completion task.
    pub(crate) async fn finish_interrupted_operator(
        &self,
        tracked_id: u64,
        reason: &str,
    ) {
        if let Some(handle) = self.spawn_interrupted_operator_settlement(tracked_id, reason) {
            let _ = handle.await;
        }
    }

    /// Launch a detached, non-cancellable settlement task for an interrupted operator prompt.
    pub(crate) fn spawn_interrupted_operator_settlement(
        &self,
        tracked_id: u64,
        reason: &str,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let (observer, delivered) = {
            let mut state = self.activity.lock().unwrap();
            let mut inputs = self.accepted_inputs.lock().unwrap();
            let tracked = state.interrupted.take_operator_interrupt(tracked_id)?;
            let mut native_recorded = tracked.prompt_id.is_some();
            if let Some(input_pos) = inputs
                .iter()
                .position(|pending| pending.id == tracked.pending_id)
            {
                let pending = inputs.remove(input_pos).unwrap();
                if pending.accepted.load(Ordering::SeqCst)
                    || pending.receipt_bound.load(Ordering::SeqCst)
                    || pending.transcript_credited
                    || pending.receipt.is_some()
                {
                    native_recorded = true;
                }
                *pending.settlement_override.lock().unwrap() = Some(Ok(()));
            }
            (tracked.observer, native_recorded)
        };
        self.notify.notify_waiters();
        let observer = observer?;
        let reason = reason.to_string();
        let settlement_id = {
            let mut state = self.activity.lock().unwrap();
            state
                .interrupted
                .stage_operator_settlement(observer.clone(), reason.clone(), delivered)
        };
        spawn_operator_settlement_task(
            &self.activity,
            settlement_id,
            observer,
            reason,
            delivered,
            "interrupted operator settlement failed durable commit; retaining obligation for reconciliation",
        )
    }

    /// Synchronously claim retained operator interruption settlements and spawn an independent,
    /// non-cancellable task for each so caller cancellation cannot strand or drop publication.
    pub(crate) fn reconcile_interrupted_operator_settlements(
        &self,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let items = {
            let mut state = self.activity.lock().unwrap();
            state.interrupted.claim_operator_settlements_for_reconcile()
        };
        let mut handles = Vec::with_capacity(items.len());
        for (settlement_id, observer, reason, delivered) in items {
            if let Some(handle) = spawn_operator_settlement_task(
                &self.activity,
                settlement_id,
                observer,
                reason,
                delivered,
                "retained operator interruption settlement retry failed",
            ) {
                handles.push(handle);
            }
        }
        handles
    }

    pub(crate) fn retained_operator_settlements_count(&self) -> usize {
        self.activity
            .lock()
            .unwrap()
            .interrupted
            .retained_operator_settlements
            .len()
    }

    /// Claim any pending priority bus recovery obligation left behind by an earlier cancel or
    /// pre-entry deferral.
    pub(crate) fn claim_next_priority_bus_recovery(&self) -> Option<(u64, String, bool)> {
        let mut state = self.activity.lock().unwrap();
        state.interrupted.claim_next_bus_recovery()
    }

    /// Stage an owned priority bus recovery obligation BEFORE any destructive composer clear.
    pub(crate) fn begin_redeliver_interrupted_bus(
        &self,
        target: InterruptedMatchTarget,
    ) -> Option<(u64, String, bool)> {
        let mut state = self.activity.lock().unwrap();
        match target {
            InterruptedMatchTarget::Tracked(tracked_id) => {
                let pending_id = state
                    .interrupted
                    .prompts
                    .iter()
                    .find(|t| t.id == tracked_id && t.origin == DeliveredPromptOrigin::Bus)
                    .map(|t| t.pending_id)?;
                let mut inputs = self.accepted_inputs.lock().unwrap();
                let linked = inputs
                    .iter_mut()
                    .find(|p| {
                        p.id == pending_id
                            && p.owner == self.owner
                            && !p.accepted.load(Ordering::SeqCst)
                            && !p.receipt_bound.load(Ordering::SeqCst)
                            && !p.accepting
                            && p.receipt.is_none()
                    })
                    .map(|p| {
                        p.superseded_by_redelivery = true;
                        p.retained_after_queue_admission = false;
                        p.orphan_since = None;
                        LinkedOriginalBusReceipt {
                            pending_id: p.id,
                            observer: p.observer.clone(),
                            settlement_override: p.settlement_override.clone(),
                        }
                    });
                state
                    .interrupted
                    .stage_bus_recovery_from_tracked(tracked_id, linked)
            }
            InterruptedMatchTarget::BusRecovery(obligation_id) => {
                state.interrupted.claim_existing_bus_recovery(obligation_id)
            }
        }
    }

    pub(crate) fn mark_redeliver_clear_attempted(&self, obligation_id: u64) {
        let mut state = self.activity.lock().unwrap();
        state
            .interrupted
            .mark_bus_recovery_clear_attempted(obligation_id);
    }

    pub(crate) fn mark_redeliver_composer_cleared(&self, obligation_id: u64) {
        let mut state = self.activity.lock().unwrap();
        state
            .interrupted
            .mark_bus_recovery_composer_cleared(obligation_id);
    }

    /// Allocate a brand-new `PendingAcceptedInput` and fresh receipt probe for one redelivery
    /// attempt of `obligation_id`, strictly isolated from any original callback/receipt.
    pub(crate) fn arm_redeliver_bus_attempt(
        &self,
        obligation_id: u64,
    ) -> Option<(u64, Arc<dyn Fn() -> bool + Send + Sync>)> {
        let (transcript_after_offset, transcript_file_id) =
            self.snapshot_transcript_tail_for_registration();
        let mut state = self.activity.lock().unwrap();
        let after_offset = self.current_hook_offset(&state);
        let (raw_text, linked_orig_pair, observer) = {
            let ob = state
                .interrupted
                .bus_recoveries
                .iter()
                .find(|ob| ob.id == obligation_id)?;
            let (observer, linked_orig) = match &ob.linked_original {
                Some(link) => (
                    link.observer.clone(),
                    Some((link.pending_id, link.settlement_override.clone())),
                ),
                None => {
                    struct NoopRedeliverObserver;
                    #[async_trait]
                    impl TurnAcceptanceObserver for NoopRedeliverObserver {
                        async fn accepted(&self) {}
                    }
                    (
                        Arc::new(NoopRedeliverObserver) as Arc<dyn TurnAcceptanceObserver>,
                        None,
                    )
                }
            };
            (ob.raw_text.clone(), linked_orig, observer)
        };
        let now_ns = nexus_common::time::now_ns();
        let id = self.next_accepted_input_id.fetch_add(1, Ordering::SeqCst);
        let accepted = Arc::new(AtomicBool::new(false));
        let receipt_bound = Arc::new(AtomicBool::new(false));
        let queued_in_active_turn = Arc::new(AtomicBool::new(false));
        let terminal = Arc::new(AtomicBool::new(false));
        let settlement_override = Arc::new(Mutex::new(None));
        let receipt_kind = InputReceiptKind::bus_from_envelope(&raw_text);
        let mut inputs = self.accepted_inputs.lock().unwrap();
        prune_transcript_accepted(&mut inputs);
        inputs.push_back(PendingAcceptedInput {
            id,
            text: raw_text.clone(),
            receipt_kind,
            observer: observer.clone(),
            accepted: accepted.clone(),
            receipt_bound: receipt_bound.clone(),
            queued_in_active_turn,
            owner: self.owner,
            native_session: state.native_session.clone(),
            after_offset,
            transcript_after_offset,
            transcript_file_id,
            receipt: None,
            accepting: false,
            retained_after_queue_admission: false,
            terminal,
            registered_at_ns: now_ns,
            transcript_credited: false,
            hook_absorbed: false,
            registration_dropped: false,
            accepted_at: None,
            orphan_since: None,
            awaiting_enter: None,
            bus_queue: false,
            redelivering: true,
            superseded_by_redelivery: false,
            settlement_override,
            linked_orig: linked_orig_pair,
            stop_release_attempted: false,
            stop_queue_keyed: None,
            stop_queue_entered: false,
            stop_queue_row: None,
        });
        let native_session = state.native_session.clone();
        state.interrupted.push_tracked(
            id,
            DeliveredPromptOrigin::Bus,
            raw_text,
            native_session,
            false,
            Some(observer),
        );
        drop(inputs);
        drop(state);
        self.receipt_poll_wake.notify_waiters();
        let probe: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
            accepted.load(Ordering::SeqCst) || receipt_bound.load(Ordering::SeqCst)
        });
        Some((id, probe))
    }

    pub(crate) fn finish_redeliver_bus_accepted(
        &self,
        obligation_id: u64,
        pending_id: Option<u64>,
    ) {
        let mut state = self.activity.lock().unwrap();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let ob = state.interrupted.retire_bus_recovery(obligation_id);
        let mut resolved_orig = None;
        if let Some(pid) = pending_id {
            if let Some(pending) = inputs.iter_mut().find(|p| p.id == pid) {
                pending.redelivering = false;
                if !pending.accepted.load(Ordering::SeqCst) {
                    pending.retained_after_queue_admission = true;
                    pending.bus_queue = true;
                    pending.orphan_since = None;
                } else if let Some(link) = pending.linked_orig.take() {
                    resolved_orig = Some(link);
                }
            }
            state.interrupted.mark_delivered_to_tui(pid, false);
        } else if let Some(link) = ob.and_then(|ob| ob.linked_original) {
            resolved_orig = Some((link.pending_id, link.settlement_override));
        }
        if let Some((orig_id, orig_override)) = resolved_orig {
            *orig_override.lock().unwrap() = Some(Ok(()));
            inputs.retain(|p| p.id != orig_id);
        }
        drop(inputs);
        drop(state);
        self.notify.notify_waiters();
    }

    pub(crate) fn finish_redeliver_bus_queued(&self, obligation_id: u64, pending_id: Option<u64>) {
        let mut state = self.activity.lock().unwrap();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let _ = state.interrupted.retire_bus_recovery(obligation_id);
        if let Some(pid) = pending_id {
            if let Some(pending) = inputs.iter_mut().find(|p| p.id == pid) {
                pending.redelivering = false;
                if !pending.accepted.load(Ordering::SeqCst) {
                    pending.retained_after_queue_admission = true;
                    pending.bus_queue = true;
                    pending.orphan_since = None;
                }
            }
            state.interrupted.mark_delivered_to_tui(pid, true);
        }
    }

    pub(crate) fn abort_redeliver_bus(
        &self,
        obligation_id: u64,
        pending_id: Option<u64>,
        enter_attempted: bool,
        paste_written: bool,
        cancelled: bool,
        err: &str,
    ) {
        let mut state = self.activity.lock().unwrap();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let retain_obligation = !enter_attempted
            && (cancelled
                || nexus_pty::parse_headed_pre_entry_deferred(err).is_some()
                || nexus_pty::parse_headed_operator_action_deferred(err).is_some());
        if retain_obligation {
            if let Some(pid) = pending_id {
                inputs.retain(|p| p.id != pid);
                state.interrupted.remove_undelivered_for_pending(pid);
            }
            let composer_still_cleared = !paste_written;
            state
                .interrupted
                .release_bus_recovery_for_retry(obligation_id, composer_still_cleared);
            return;
        }
        // Enter was attempted or outcome is uncertain: retire obligation without blind replay.
        let ob = state.interrupted.retire_bus_recovery(obligation_id);
        let mut linked_orig = None;
        if let Some(pid) = pending_id {
            if let Some(pos) = inputs.iter().position(|p| p.id == pid) {
                let mut pending = inputs.remove(pos).unwrap();
                if let Some(link) = pending.linked_orig.take() {
                    linked_orig = Some(link);
                }
            }
            state.interrupted.remove_undelivered_for_pending(pid);
        }
        if linked_orig.is_none() {
            if let Some(link) = ob.and_then(|ob| ob.linked_original) {
                linked_orig = Some((link.pending_id, link.settlement_override));
            }
        }
        if let Some((orig_id, orig_override)) = linked_orig {
            let settle_err =
                if cancelled && nexus_pty::parse_headed_delivery_uncertain(err).is_none() {
                    nexus_pty::headed_delivery_uncertain_error(err)
                } else {
                    err.to_owned()
                };
            *orig_override.lock().unwrap() = Some(Err(settle_err));
            inputs.retain(|p| p.id != orig_id);
        }
        drop(inputs);
        drop(state);
        self.notify.notify_waiters();
    }
    pub(super) fn observe_turn_records_and_notify(
        &self,
        state: &mut ClaudeActivity,
        records: &[(ClaudeResponseModel, u64)],
        turn_records: &[(ClaudeNativeTurnRecord, u64)],
        root: Option<&str>,
        key_mark: Option<u64>,
    ) {
        if observe_delivered_prompt_turn_records(state, records, turn_records, root, key_mark) {
            self.notify.notify_waiters();
            self.submission_notify.notify_waiters();
        }
    }
}

pub(super) fn observe_delivered_prompt_turn_records(
    state: &mut ClaudeActivity,
    records: &[(ClaudeResponseModel, u64)],
    turn_records: &[(ClaudeNativeTurnRecord, u64)],
    root: Option<&str>,
    key_mark: Option<u64>,
) -> bool {
    let mut interrupted_ids: HashSet<String> = HashSet::new();
    let mut saw_interrupted = false;
    let mut saw_assistant = false;
    for (record, _) in turn_records {
        if root.is_some_and(|r| r != record.native_session_id) {
            continue;
        }
        match &record.kind {
            ClaudeNativeTurnRecordKind::Interrupted { prompt_id, .. } => {
                if let Some(pid) = prompt_id {
                    interrupted_ids.insert(pid.clone());
                }
                saw_interrupted = true;
                state.interrupted.mark_prompts_interrupted(
                    root,
                    prompt_id.as_deref(),
                    key_mark,
                    Some(record.at_ms),
                );
            }
            ClaudeNativeTurnRecordKind::Assistant { .. } => {
                saw_assistant = true;
            }
            ClaudeNativeTurnRecordKind::Input { .. } | ClaudeNativeTurnRecordKind::Link => {}
        }
    }
    if !saw_assistant {
        saw_assistant = records
            .iter()
            .any(|(record, _)| root.is_none_or(|r| r == record.native_session_id));
    }
    if saw_assistant {
        if let Some(open) = state.open.as_ref() {
            let pid = open.prompt_id.clone();
            if pid
                .as_deref()
                .is_none_or(|id| !interrupted_ids.contains(id))
            {
                state
                    .interrupted
                    .mark_active_prompts_replied(root, pid.as_deref());
            }
        }
    }
    saw_interrupted
}

/// Settle a retained operator receipt privately if its binding or queue entry disappears.
pub(crate) fn watch_operator_receipt(
    settlement: nexus_contracts::NativeQueueSettlement,
    observer: Arc<dyn TurnAcceptanceObserver>,
) {
    tokio::spawn(async move {
        if let Err(reason) = settlement.await {
            observer.delivery_unknown(&reason).await;
        }
    });
}

/// Atomically decide under the `activity -> accepted_inputs` lock whether an operator submission
/// has already been accepted/credited, was interrupted by Stop, or should be retained as
/// `NativeQueued` with a receipt watcher.
pub(crate) fn try_retain_operator_queued(
    mut accepted: ClaudeAcceptedInputRegistration,
    observer: Arc<dyn TurnAcceptanceObserver>,
) -> Result<OperatorQueueRetain, String> {
    let mut state = accepted.completion.activity.lock().unwrap();
    let mut inputs = accepted.completion.accepted_inputs.lock().unwrap();
    let pending_idx = inputs.iter().position(|pending| {
        pending.id == accepted.id
            && pending.native_session == state.native_session
            && !pending.superseded_by_redelivery
    });
    let Some(pending_idx) = pending_idx.filter(|_| state.valid_owner) else {
        return Err("native binding was replaced".into());
    };
    if accepted.was_accepted()
        || inputs[pending_idx].transcript_credited
        || inputs[pending_idx].accepting
    {
        state.interrupted.mark_delivered_to_tui(accepted.id, false);
        drop(inputs);
        drop(state);
        return Ok(OperatorQueueRetain::Accepted);
    }
    let is_interrupted = state
        .interrupted
        .prompts
        .iter()
        .rev()
        .any(|t| t.pending_id == accepted.id && t.interrupted && !t.replied && !t.settled);
    if is_interrupted {
        drop(inputs);
        drop(state);
        return Ok(OperatorQueueRetain::Interrupted(accepted));
    }
    let settlement = accepted.queued_settlement();
    inputs[pending_idx].retained_after_queue_admission = true;
    inputs[pending_idx].bus_queue = false;
    inputs[pending_idx].redelivering = false;
    state.interrupted.mark_delivered_to_tui(accepted.id, true);
    accepted.remove_on_drop = false;
    drop(inputs);
    drop(state);
    watch_operator_receipt(settlement, observer);
    Ok(OperatorQueueRetain::Retained)
}

fn spawn_operator_settlement_task(
    activity: &Arc<Mutex<ClaudeActivity>>,
    settlement_id: u64,
    observer: Arc<dyn TurnAcceptanceObserver>,
    reason: String,
    delivered: bool,
    failure_message: &'static str,
) -> Option<tokio::task::JoinHandle<()>> {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let activity = Arc::clone(activity);
        Some(handle.spawn(async move {
            match observer.input_interrupted(&reason, delivered).await {
                Ok(()) => {
                    let mut state = activity.lock().unwrap();
                    state
                        .interrupted
                        .complete_operator_settlement(settlement_id);
                }
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::interrupted_prompt",
                        settlement_id,
                        %err,
                        "{failure_message}"
                    );
                    let mut state = activity.lock().unwrap();
                    state
                        .interrupted
                        .release_failed_operator_settlement(settlement_id);
                }
            }
        }))
    } else {
        let mut state = activity.lock().unwrap();
        state
            .interrupted
            .release_failed_operator_settlement(settlement_id);
        None
    }
}

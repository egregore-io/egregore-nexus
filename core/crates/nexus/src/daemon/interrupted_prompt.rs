//! Stop-interrupted prompt origin tracking, matching, priority bus recovery, and non-cancellable
//! operator interruption settlement.
//!
//! All concrete harness rendering rules stay behind the owning harness boundary; this module
//! manages harness-neutral origin tracking, post-Stop keystroke proof, owned bus recovery
//! obligations, and durable operator settlement reconciliation.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use nexus_pty::TurnAcceptanceObserver;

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

#[derive(Clone)]
pub(crate) struct TrackedDeliveredPrompt {
    pub(crate) id: u64,
    pub(crate) pending_id: u64,
    pub(crate) origin: DeliveredPromptOrigin,
    pub(crate) raw_text: String,
    pub(crate) native_session: Option<String>,
    pub(crate) prompt_id: Option<String>,
    pub(crate) delivered_to_tui: bool,
    pub(crate) replied: bool,
    pub(crate) interrupted: bool,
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
            replied: false,
            interrupted: false,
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
            if was_native_queued {
                tracked.was_native_queued = true;
            }
        }
    }

    pub(crate) fn mark_interrupted_on_stop(
        &mut self,
        native_session: Option<&str>,
        key_mark: Option<u64>,
    ) {
        for tracked in self.prompts.iter_mut() {
            if tracked.delivered_to_tui
                && !tracked.replied
                && (tracked.native_session.is_none()
                    || native_session.is_none()
                    || tracked.native_session.as_deref() == native_session)
            {
                tracked.interrupted = true;
                if tracked.interrupt_key_mark.is_none() {
                    tracked.interrupt_key_mark = key_mark;
                }
            }
        }
    }

    pub(crate) fn mark_back_in_composer(
        &mut self,
        pending_ids: &[u64],
        key_mark: Option<u64>,
    ) {
        if pending_ids.is_empty() {
            return;
        }
        for tracked in self.prompts.iter_mut() {
            if !tracked.replied && pending_ids.contains(&tracked.pending_id) {
                tracked.interrupted = true;
                tracked.was_native_queued = true;
                if tracked.interrupt_key_mark.is_none() {
                    tracked.interrupt_key_mark = key_mark;
                }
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
                    && matcher(&ob.raw_text, box_text)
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
        let pos = self
            .prompts
            .iter()
            .position(|tracked| tracked.id == tracked_id && tracked.origin == DeliveredPromptOrigin::Bus)?;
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

    pub(crate) fn claim_operator_interrupt(&mut self, tracked_id: u64) -> Option<u64> {
        let tracked = self.prompts.iter_mut().find(|tracked| {
            tracked.id == tracked_id
                && tracked.origin == DeliveredPromptOrigin::Operator
                && !tracked.interrupt_claimed
        })?;
        tracked.interrupt_claimed = true;
        Some(tracked.pending_id)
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
    ) {
        mark_prompts_interrupted(&mut self.prompts, native_session, prompt_id, key_mark);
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
                && matches_session(tracked)
                && tracked.prompt_id.as_deref() == Some(pid)
            {
                tracked.replied = true;
                tracked.interrupted = false;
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
            && matches_session(tracked)
            && (prompt_id.is_none() || tracked.prompt_id.is_none())
    }) {
        tracked.replied = true;
        tracked.interrupted = false;
    }
}

pub(crate) fn mark_prompts_interrupted(
    prompts: &mut VecDeque<TrackedDeliveredPrompt>,
    native_session: Option<&str>,
    prompt_id: Option<&str>,
    key_mark: Option<u64>,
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
                && !tracked.replied
                && matches_session(tracked)
                && tracked.prompt_id.as_deref() == Some(pid)
            {
                tracked.interrupted = true;
                if tracked.interrupt_key_mark.is_none() {
                    tracked.interrupt_key_mark = key_mark;
                }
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
    }) {
        tracked.interrupted = true;
        if tracked.interrupt_key_mark.is_none() {
            tracked.interrupt_key_mark = key_mark;
        }
    }
}

pub(crate) fn update_prompts_on_stop(
    prompts: &mut VecDeque<TrackedDeliveredPrompt>,
    native_session: Option<&str>,
    prompt_id: Option<&str>,
    key_mark: Option<u64>,
) {
    let matches_session = |tracked: &TrackedDeliveredPrompt| {
        tracked.native_session.is_none()
            || native_session.is_none()
            || tracked.native_session.as_deref() == native_session
    };
    let handle = |tracked: &mut TrackedDeliveredPrompt| {
        if tracked.replied {
            tracked.interrupted = false;
        } else {
            tracked.interrupted = true;
            if tracked.interrupt_key_mark.is_none() {
                tracked.interrupt_key_mark = key_mark;
            }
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

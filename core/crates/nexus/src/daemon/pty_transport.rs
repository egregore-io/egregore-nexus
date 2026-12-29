//! `PtyTransport` — the ONE swap vs. the ACP path.
//!
//! Implements [`AgentTurnExecutionPort`] for a native-TUI harness running in a daemon-owned PTY.
//! Its [`inject_turn`](PtyTransport::inject_turn) renders the drained `<nexus-batch>` with
//! recipient addressee framing and WRITES it into the recipient's PTY input as a single
//! bracketed-paste block followed by a carriage return — instead of an ACP `session/prompt`. The
//! drain / `in_flight` machinery is unchanged; this is how DMs/threads/operator-sends reach a native
//! harness. Prompt-readiness misses from a headed tmux pane are retried with short backoff so a
//! transient TUI compaction redraw does not permanently strand a pending bus row. PTY launch is
//! `PtySupervisor`'s job, so [`launch`](PtyTransport::launch) returns an error here.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use nexus_agent::ActiveTurnTracker;
use nexus_common::render_identified_input_for;
use nexus_contracts::batch::NexusBatch;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::{
    AgentTurnExecutionPort, ContractError, EventSink, InjectError, InjectResult, InputHealth,
    PortResult,
};
use nexus_contracts::{
    RemoveRequest, RemoveResponse, SpawnRequest, SpawnResponse, SteerCapability, WsEvent,
};
use nexus_pty::bus_paste::{BusPasteRecovery, BusTurnContext};
use nexus_pty::{HarnessInput, TurnAcceptanceObserver, TurnCompletionEvidence};
use serde_json::Value;

const PROMPT_READY_RETRY_DELAYS: [std::time::Duration; 3] = [
    std::time::Duration::from_millis(250),
    std::time::Duration::from_secs(1),
    std::time::Duration::from_secs(3),
];

/// Delivers a drained batch to a native-harness agent by handing the rendered `<nexus-batch>` to its
/// bound [`HarnessInput`] backend (a raw [`PtySession`](nexus_pty::PtySession) for the cat-based
/// tests, or a [`MuxHarness`](nexus_pty::MuxHarness) in production), instead of an ACP
/// `session/prompt`. This is the ONE swap vs. the ACP path; the drain/`in_flight`/`render_batch`
/// machinery is unchanged. Prompt-readiness errors are retried because TUI compaction can redraw
/// the pane long enough for the first readiness wait to miss.
#[derive(Default, Clone)]
pub struct PtyTransport {
    sessions: Arc<Mutex<HashMap<SessionId, Arc<HeadedBinding>>>>,
    active_turns: ActiveTurnTracker,
    paste_recovery: Arc<Mutex<Option<Arc<dyn BusPasteRecovery>>>>,
}

/// Identity is this registration occurrence, not the input Arc (which may be re-registered).
pub(crate) struct HeadedBinding {
    input: Arc<dyn HarnessInput>,
    live: Mutex<HeadedBindingState>,
}

struct HeadedBindingState {
    current: bool,
    // One ephemeral external attachment owner per binding; never a durable queue or history.
    sender: Option<nexus_contracts::AcpSender>,
    // Ephemeral daemon-internal dispatch attachments; revoked on binding retirement without
    // evicting an active external ACP client or sibling queued-prompt watcher.
    internal_senders: Vec<nexus_contracts::AcpSender>,
}

impl std::ops::Deref for HeadedBinding {
    type Target = dyn HarnessInput;
    fn deref(&self) -> &Self::Target {
        self.input.as_ref()
    }
}

/// Atomic snapshot of one captured headed PTY registration occurrence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadedWitnessState {
    /// Exact registration occurrence is still bound, alive, and input-healthy.
    Healthy,
    /// Exact registration occurrence is still bound and alive, but input screen is unresponsive.
    Unresponsive,
    /// Exact registration occurrence is still bound (not replaced/unbound), but its child exited.
    ChildExited,
    /// Binding occurrence was replaced by a newer registration or explicitly unbound.
    ReplacedOrUnbound,
}

impl HeadedBinding {
    pub(crate) fn is_current(&self) -> bool {
        self.live.lock().unwrap().current
    }

    pub(crate) fn is_alive(&self) -> bool {
        self.input.is_alive()
    }

    /// Check that THIS exact registration occurrence is still current and its underlying child is
    /// still alive, retiring it if the child has exited.
    pub(crate) fn is_current_and_alive(&self) -> bool {
        if !self.is_current() {
            return false;
        }
        let alive = self.input.is_alive();
        if !alive {
            self.retire();
        }
        alive
    }

    /// Fresh input-readiness check bound strictly to THIS exact registration occurrence.
    pub(crate) fn current_input_health(&self) -> InputHealth {
        if !self.is_current_and_alive() {
            return InputHealth::Dead;
        }
        self.input.check_input_health()
    }

    fn retire(&self) {
        let mut live = self.live.lock().unwrap();
        if !live.current {
            return;
        }
        live.current = false;
        if let Some(sender) = live.sender.take() {
            sender.revoke();
        }
        for sender in live.internal_senders.drain(..) {
            sender.revoke();
        }
        self.input.invalidate_observation_owner();
    }
}

impl Drop for HeadedBinding {
    fn drop(&mut self) {
        self.retire();
    }
}

/// A private captured registration. No method re-resolves the session after an await.
pub(crate) struct CapturedHarnessInput(Arc<HeadedBinding>);

/// The headed ACP bridge's view of one captured registration: the same operator-prompt path
/// and active-turn accounting as `PtyTransport::admit_operator_prompt`, never re-resolved.
struct CapturedHeadedTurns {
    binding: Arc<HeadedBinding>,
    active_turns: ActiveTurnTracker,
    session: SessionId,
}

impl CapturedHeadedTurns {
    fn check(&self) -> Result<(), String> {
        if self.binding.live.lock().unwrap().current {
            Ok(())
        } else {
            Err("captured headed binding was replaced".into())
        }
    }
}

#[async_trait::async_trait]
impl super::headed_acp::HeadedTurnPort for CapturedHeadedTurns {
    fn is_current(&self) -> bool {
        self.binding.live.lock().unwrap().current
    }

    fn uses_native_result(&self) -> bool {
        self.binding.input.headed_acp_uses_native_result()
    }

    fn supports_prompt_controls(&self) -> bool {
        self.binding.input.headed_acp_supports_prompt_controls()
    }

    async fn admit_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.admit_prompt_with_kind(
            text,
            observer,
            crate::daemon::headed_acp::HeadedPromptKind::Operator,
        )
        .await
    }

    async fn admit_prompt_with_kind(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        kind: crate::daemon::headed_acp::HeadedPromptKind,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        use crate::daemon::headed_acp::HeadedPromptKind;
        self.check()?;
        let input = self.binding.input.clone();
        let _active_turn = self.active_turns.begin(&self.session);
        match kind {
            HeadedPromptKind::Operator => {
                if !input.accepts_prompt_while_busy() {
                    crate::daemon::input_priority::as_operator_prompt(
                        send_turn_observed_with_prompt_retries(input, text, observer, None),
                    )
                    .await?;
                    return Ok(nexus_contracts::OperatorPromptAdmission::Submitted);
                }
                input.admit_operator_prompt(text, observer).await
            }
            HeadedPromptKind::Bus => {
                if input.turn_completion_evidence() == TurnCompletionEvidence::InputAcceptedOnly {
                    return Err(format!(
                        "native harness {} cannot observe context acceptance; this delivery path is \
                         unsupported for durable v0.1 settlement",
                        self.session.0
                    ));
                }
                let context = BusTurnContext::new(self.session.clone(), Vec::new(), None);
                send_turn_observed_with_prompt_retries(input, text, observer, Some(&context))
                    .await?;
                Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
            }
            HeadedPromptKind::BusQueued => {
                if !input.accepts_prompt_while_busy() {
                    let context = BusTurnContext::new(self.session.clone(), Vec::new(), None);
                    send_turn_observed_with_prompt_retries(input, text, observer, Some(&context))
                        .await?;
                    return Ok(nexus_contracts::OperatorPromptAdmission::Submitted);
                }
                match input.submit_bus_prompt_observed(text, observer).await? {
                    nexus_contracts::BusPromptAdmission::Submitted => {
                        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
                    }
                    nexus_contracts::BusPromptAdmission::NativeQueued(_) => {
                        Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
                    }
                }
            }
            HeadedPromptKind::Steer => {
                if input.accepts_prompt_while_busy() {
                    input.submit_prompt_observed(text, observer, true).await?;
                } else {
                    input.interrupt_active_turn().await?;
                    send_turn_observed_with_prompt_retries(input, text, observer, None).await?;
                }
                Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
            }
        }
    }

    async fn interrupt(&self) -> Result<(), String> {
        self.check()?;
        self.binding.input.interrupt_active_turn().await
    }

    async fn stop(&self, deliver_queued: bool) -> Result<nexus_pty::HeadedStopOutcome, String> {
        self.check()?;
        self.binding
            .input
            .stop_active_turn_with_outcome(deliver_queued)
            .await
    }

    async fn compact(
        &self,
        instructions: Option<&str>,
    ) -> Result<nexus_pty::HeadedCompactOutcome, String> {
        self.check()?;
        compact_with_instructions_and_retries(self.binding.input.clone(), instructions).await
    }

    async fn send_queued_now(&self) -> Result<bool, String> {
        self.check()?;
        self.binding.input.send_queued_now().await
    }

    fn supports_background_active_task(&self) -> bool {
        self.binding.input.supports_background_active_task()
    }

    async fn background_active_task(&self) -> Result<bool, String> {
        self.check()?;
        self.binding.input.background_active_task().await
    }

    fn supports_model_switch(&self) -> bool {
        self.binding
            .input
            .acp_config_methods()
            .contains(nexus_contracts::headed_models::QUEUE_MODEL_SWITCH)
    }

    async fn queue_model_switch(
        &self,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.check()?;
        self.binding
            .input
            .acp_call(nexus_contracts::headed_models::QUEUE_MODEL_SWITCH, params)
            .await
            .map_err(|error| error.message)
    }
}

pub(crate) fn configuration_outcome_unknown() -> ContractError {
    ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: "ACP configuration route changed after dispatch; outcome unknown; do not retry automatically".into(),
    }
}

impl CapturedHarnessInput {
    fn check(&self) -> PortResult<()> {
        if self.0.live.lock().unwrap().current {
            Ok(())
        } else {
            Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "captured headed binding was replaced".into(),
            })
        }
    }

    pub(crate) async fn acp_state(&self) -> PortResult<Value> {
        self.check()?;
        let result = self.0.input.acp_state().await;
        self.check()?;
        result
    }

    pub(crate) async fn attach_acp(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.check()
            .map_err(|_| nexus_contracts::AcpPortError::StaleBinding)?;
        let attachment = self.0.input.attach_acp(target).await?;
        self.own_attachment(&attachment);
        Ok(attachment)
    }

    /// Bind an acquired attachment to this registration: retirement revokes it, and a newer
    /// attachment replaces the previous one. Never awaits cleanup.
    pub(crate) fn own_attachment(&self, attachment: &nexus_contracts::AcpAttachment) {
        let mut live = self.0.live.lock().unwrap();
        if !live.current {
            attachment.revoke();
        } else if !attachment.is_revoked() {
            if let Some(old) = live.sender.replace(attachment.sender()) {
                old.revoke();
            }
        }
    }

    /// Bind an acquired daemon-internal dispatch attachment to this registration so retirement
    /// revokes it without evicting an active external client attachment.
    pub(crate) fn own_internal_attachment(&self, attachment: &nexus_contracts::AcpAttachment) {
        let mut live = self.0.live.lock().unwrap();
        live.internal_senders.retain(|sender| !sender.is_revoked());
        if !live.current {
            attachment.revoke();
        } else if !attachment.is_revoked() {
            live.internal_senders.push(attachment.sender());
        }
    }

    pub(crate) async fn acp_call(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, nexus_contracts::RpcError> {
        self.check()?;
        if !self.0.input.acp_config_methods().contains(method) {
            return Err(ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "headed ACP configuration method is unsupported".into(),
            }
            .into());
        }
        let result = self.0.input.acp_call(method, params).await;
        if self.check().is_err() {
            return Err(configuration_outcome_unknown().into());
        }
        result
    }
}

impl PtyTransport {
    pub(crate) fn set_paste_recovery(&self, reporter: Arc<dyn BusPasteRecovery>) {
        *self.paste_recovery.lock().unwrap() = Some(reporter);
    }

    fn bus_context(&self, recipient: &SessionId, batch: &NexusBatch) -> BusTurnContext {
        BusTurnContext::new(
            recipient.clone(),
            batch.message_ids.clone(),
            self.paste_recovery.lock().unwrap().clone(),
        )
    }

    pub(crate) async fn flush_paste_notices(&self) {
        let reporter = self.paste_recovery.lock().unwrap().clone();
        if let Some(reporter) = reporter {
            reporter.flush_notices().await;
        }
    }

    /// Bind a recipient session to the harness backend that should receive its injected turns. The
    /// backend is any [`HarnessInput`]: a raw `PtySession` (tests) or a `MuxHarness` (production).
    pub fn bind(&self, session: SessionId, input: Arc<dyn HarnessInput>) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(old) = sessions.remove(&session) {
            old.retire();
        }
        sessions.insert(
            session,
            Arc::new(HeadedBinding {
                input,
                live: Mutex::new(HeadedBindingState {
                    current: true,
                    sender: None,
                    internal_senders: Vec::new(),
                }),
            }),
        );
    }

    pub(crate) fn unbind(&self, session: &SessionId) {
        if let Some(binding) = self.sessions.lock().unwrap().remove(session) {
            binding.retire();
        }
    }

    pub(crate) fn current_binding(&self, session: &SessionId) -> Option<Arc<HeadedBinding>> {
        self.sessions.lock().unwrap().get(session).cloned()
    }

    /// Whether `expected` is still the exact registered occurrence for `session` (even if its
    /// child has since exited and retired it). Returns `false` if replaced or unbound.
    pub(crate) fn is_same_registered_binding(
        &self,
        session: &SessionId,
        expected: &Arc<HeadedBinding>,
    ) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|cur| Arc::ptr_eq(cur, expected))
    }

    /// Atomically inspect `expected` under the transport map lock, distinguishing replacement or
    /// unbind from child exit even if an earlier liveness probe already retired the dead child.
    pub(crate) fn inspect_binding_state(
        &self,
        session: &SessionId,
        expected: &Arc<HeadedBinding>,
    ) -> HeadedWitnessState {
        let sessions = self.sessions.lock().unwrap();
        let Some(current) = sessions.get(session) else {
            return HeadedWitnessState::ReplacedOrUnbound;
        };
        if !Arc::ptr_eq(current, expected) {
            return HeadedWitnessState::ReplacedOrUnbound;
        }
        if !expected.is_current() || !expected.input.is_alive() {
            expected.retire();
            return HeadedWitnessState::ChildExited;
        }
        match expected.input.check_input_health() {
            InputHealth::Healthy => HeadedWitnessState::Healthy,
            InputHealth::Dead => {
                expected.retire();
                HeadedWitnessState::ChildExited
            }
            InputHealth::Unresponsive(_) => HeadedWitnessState::Unresponsive,
        }
    }

    /// Conditionally unbind and retire `session` only if `expected` is still the current binding
    /// registration occurrence. Returns `false` if a replacement binding already won.
    pub(crate) fn unbind_if_current(
        &self,
        session: &SessionId,
        expected: &Arc<HeadedBinding>,
    ) -> bool {
        let removed = {
            let mut sessions = self.sessions.lock().unwrap();
            if sessions
                .get(session)
                .is_some_and(|cur| Arc::ptr_eq(cur, expected))
            {
                sessions.remove(session)
            } else {
                None
            }
        };
        if let Some(binding) = removed {
            binding.retire();
            true
        } else {
            false
        }
    }

    /// Whether `session` has a PTY/tmux harness bound here. This is the per-launch mode signal the
    /// `RoutingTurnExec` routes on: bound → headed (deliver via this transport), unbound → headless
    /// (deliver via the ACP agent). O(1); no I/O.
    pub fn is_bound(&self, session: &SessionId) -> bool {
        self.sessions.lock().unwrap().contains_key(session)
    }

    pub(crate) fn uses_native_plugin_bridge(&self, session: &SessionId) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|binding| binding.input.uses_native_plugin_bridge())
    }

    /// The harness backend bound for `recipient`, or a "no harness bound" port error. Shared by
    /// [`inject_turn`](AgentTurnExecutionPort::inject_turn) (drained bus batch) and
    /// [`prompt`](AgentTurnExecutionPort::prompt) (raw operator text) — both deliver to the SAME
    /// bound `HarnessInput`; only the payload differs.
    pub(crate) fn harness_for(&self, recipient: &SessionId) -> PortResult<Arc<dyn HarnessInput>> {
        let input = {
            let map = self.sessions.lock().unwrap();
            map.get(recipient).map(|binding| binding.input.clone())
        };
        input.ok_or_else(|| ContractError {
            code: -32004,
            message: format!("no harness bound for session {}", recipient.0),
        })
    }

    pub(crate) fn capture_acp_input(&self, recipient: &SessionId) -> Option<CapturedHarnessInput> {
        self.sessions
            .lock()
            .unwrap()
            .get(recipient)
            .cloned()
            .map(CapturedHarnessInput)
    }

    /// Capture this exact registration for the harness-neutral headed ACP bridge, only when the
    /// bound input opted in. Every operation is fenced on this registration staying current.
    pub(crate) fn capture_headed_turns(
        &self,
        recipient: &SessionId,
    ) -> Option<Arc<dyn super::headed_acp::HeadedTurnPort>> {
        let binding = self.sessions.lock().unwrap().get(recipient).cloned()?;
        binding.input.headed_acp_turns().then(|| {
            Arc::new(CapturedHeadedTurns {
                binding,
                active_turns: self.active_turns.clone(),
                session: recipient.clone(),
            }) as Arc<dyn super::headed_acp::HeadedTurnPort>
        })
    }

    async fn inject_turn_inner(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        accepted_event: Option<(Arc<dyn EventSink>, WsEvent)>,
    ) -> PortResult<()> {
        let input = self.harness_for(recipient)?;
        let _active_turn = self.active_turns.begin(recipient);
        let context = self.bus_context(recipient, batch);
        let trace_ids: Vec<String> = batch.message_ids.iter().map(|id| id.0.clone()).collect();
        let result = crate::daemon::delivery_timeline::with_delivery_trace(
            recipient.0.clone(),
            trace_ids,
            send_turn_with_prompt_retries(
                input,
                &render_identified_input_for(batch, &recipient.0),
                Some(&context),
            ),
        )
        .await;
        if result.is_err() {
            self.flush_paste_notices().await;
        }
        result.map_err(|e| ContractError {
            code: -32004,
            message: e,
        })?;
        if let Some((events, event)) = accepted_event {
            events.emit(event).await;
        }
        Ok(())
    }
}

async fn send_turn_with_prompt_retries(
    input: Arc<dyn HarnessInput>,
    text: &str,
    bus_context: Option<&BusTurnContext>,
) -> Result<(), String> {
    let mut last_error = None;
    for attempt in 0..=PROMPT_READY_RETRY_DELAYS.len() {
        let result = match bus_context {
            Some(context) => input.send_bus_turn(text, context).await,
            None => input.send_turn(text).await,
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) if prompt_readiness_error(&error) => {
                last_error = Some(error);
                if let Some(delay) = PROMPT_READY_RETRY_DELAYS.get(attempt) {
                    tokio::time::sleep(*delay).await;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| "prompt readiness retry exhausted".to_string()))
}

async fn send_turn_observed_with_prompt_retries(
    input: Arc<dyn HarnessInput>,
    text: &str,
    observer: Arc<dyn TurnAcceptanceObserver>,
    bus_context: Option<&BusTurnContext>,
) -> Result<(), String> {
    let mut last_error = None;
    for attempt in 0..=PROMPT_READY_RETRY_DELAYS.len() {
        let result = match bus_context {
            Some(context) => {
                input
                    .send_bus_turn_observed(text, observer.clone(), context)
                    .await
            }
            None => input.send_turn_observed(text, observer.clone()).await,
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) if prompt_readiness_error(&error) => {
                last_error = Some(error);
                if let Some(delay) = PROMPT_READY_RETRY_DELAYS.get(attempt) {
                    tokio::time::sleep(*delay).await;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| "prompt readiness retry exhausted".to_string()))
}

struct EmitAcceptedEvent {
    pending: Mutex<Option<(Arc<dyn EventSink>, WsEvent)>>,
    interrupt_target: Mutex<Option<(Arc<dyn EventSink>, SessionId, Option<String>)>>,
    interrupted: AtomicBool,
    interrupted_settled: AtomicBool,
}

struct IgnoreAcceptedEvent;

#[async_trait]
impl TurnAcceptanceObserver for IgnoreAcceptedEvent {
    async fn accepted(&self) {}
}

impl EmitAcceptedEvent {
    fn new(events: Arc<dyn EventSink>, event: WsEvent) -> Self {
        let interrupt_target = if let WsEvent::AgentUpdate {
            session_id, data, ..
        } = &event
        {
            let client_message_id = data
                .get("clientMessageId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string);
            Some((events.clone(), session_id.clone(), client_message_id))
        } else {
            None
        };
        Self {
            pending: Mutex::new(Some((events, event))),
            interrupt_target: Mutex::new(interrupt_target),
            interrupted: AtomicBool::new(false),
            interrupted_settled: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl TurnAcceptanceObserver for EmitAcceptedEvent {
    fn client_message_id(&self) -> Option<String> {
        self.interrupt_target
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|(_, _, cid)| cid.clone())
    }

    async fn accepted(&self) {
        if self.interrupted.load(Ordering::SeqCst) {
            return;
        }
        let pending = self.pending.lock().unwrap().take();
        if let Some((events, event)) = pending {
            if self.interrupted.load(Ordering::SeqCst) {
                return;
            }
            events.emit(event).await;
        }
    }

    async fn delivery_unknown(&self, reason: &str) {
        if self.interrupted.load(Ordering::SeqCst) {
            return;
        }
        let _ = self.interrupt_target.lock().unwrap().take();
        let pending = self.pending.lock().unwrap().take();
        if let Some((events, _)) = pending {
            if self.interrupted.load(Ordering::SeqCst) {
                return;
            }
            events.input_delivery_unknown(reason).await;
        }
    }

    async fn input_interrupted(&self, reason: &str, delivered: bool) -> Result<(), String> {
        self.interrupted.store(true, Ordering::SeqCst);
        let _ = self.pending.lock().unwrap().take();
        if self.interrupted_settled.load(Ordering::SeqCst) {
            return Ok(());
        }
        let target = self.interrupt_target.lock().unwrap().as_ref().cloned();
        if let Some((events, session_id, client_message_id)) = target {
            let mut data = serde_json::json!({
                "status": "interrupted",
                "reason": "interrupted",
            });
            if let Some(id) = client_message_id.as_deref() {
                data["clientMessageId"] = Value::String(id.to_string());
            }
            events
                .input_interrupted(
                    WsEvent::AgentUpdate {
                        session_id,
                        kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                        data,
                    },
                    reason,
                    delivered,
                )
                .await?;
            self.interrupted_settled.store(true, Ordering::SeqCst);
            let _ = self.interrupt_target.lock().unwrap().take();
        } else {
            self.interrupted_settled.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Additive evidence on the caller-bound `agent.update` user input: `"receipt": "text_only"`
    /// says the native receipt confirmed only the text left after the harness extracted attachment
    /// paths, not the attachments. Exact receipts carry no `receipt` field.
    async fn accepted_text_only(&self) {
        if self.interrupted.load(Ordering::SeqCst) {
            return;
        }
        let pending = self.pending.lock().unwrap().take();
        if let Some((events, mut event)) = pending {
            if self.interrupted.load(Ordering::SeqCst) {
                return;
            }
            if let WsEvent::AgentUpdate {
                data: Value::Object(data),
                ..
            } = &mut event
            {
                data.insert("receipt".into(), Value::from("text_only"));
            }
            events.emit(event).await;
        }
    }
}

async fn compact_with_prompt_retries(input: Arc<dyn HarnessInput>) -> Result<(), String> {
    compact_with_instructions_and_retries(input, None)
        .await
        .map(|_| ())
}

async fn compact_with_instructions_and_retries(
    input: Arc<dyn HarnessInput>,
    instructions: Option<&str>,
) -> Result<nexus_pty::HeadedCompactOutcome, String> {
    let mut last_error = None;
    for attempt in 0..=PROMPT_READY_RETRY_DELAYS.len() {
        match input.compact_with_instructions(instructions).await {
            Ok(outcome) => return Ok(outcome),
            Err(error) if prompt_readiness_error(&error) => {
                last_error = Some(error);
                if let Some(delay) = PROMPT_READY_RETRY_DELAYS.get(attempt) {
                    tokio::time::sleep(*delay).await;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| "prompt readiness retry exhausted".to_string()))
}

const PROMPT_NOT_READY_DEFER_RETRY_MS: u64 = 5_000;
const OPERATOR_ACTION_HOLD_RETRY_MS: u64 = 10_000;

fn prompt_readiness_error(error: &str) -> bool {
    if nexus_pty::parse_headed_pre_entry_deferred(error).is_some()
        || nexus_pty::parse_headed_operator_action_deferred(error).is_some()
    {
        return false;
    }
    let error = error.to_ascii_lowercase();
    error.contains("input prompt never rendered") || error.contains("terminal did not become ready")
}

fn prompt_not_ready_reason(reason: &str) -> bool {
    let lower = reason.to_ascii_lowercase();
    lower.contains("input prompt never rendered") || lower.contains("terminal did not become ready")
}

/// Operator prompt errors keep their published meaning: a full native queue was refused before
/// any write; an uncertain delivery may have reached the agent and is never retried.
pub(crate) fn operator_prompt_error(error: String) -> ContractError {
    let code = if error == super::claude_native_forwarder::CLAUDE_NATIVE_QUEUE_FULL
        || error == super::antigravity_native_forwarder::ANTIGRAVITY_NATIVE_QUEUE_FULL
    {
        nexus_contracts::codes::COMMAND_QUEUE_FULL
    } else if nexus_pty::parse_headed_delivery_uncertain(&error).is_some() {
        nexus_contracts::codes::DELIVERY_UNCERTAIN
    } else {
        return contract_harness_error(error);
    };
    ContractError {
        code,
        message: error,
    }
}

fn contract_harness_error(error: String) -> ContractError {
    ContractError {
        code: -32004,
        message: error,
    }
}

pub(crate) fn inject_harness_error(recipient: &SessionId, error: String) -> InjectError {
    if let Some(reason) = nexus_pty::parse_headed_operator_action_deferred(&error) {
        return InjectError::OperatorActionHold {
            session: recipient.clone(),
            reason: reason.to_string(),
            retry_after_ms: Some(OPERATOR_ACTION_HOLD_RETRY_MS),
        };
    }
    if let Some(reason) = nexus_pty::parse_headed_pre_entry_deferred(&error) {
        let retry_after_ms =
            prompt_not_ready_reason(reason).then_some(PROMPT_NOT_READY_DEFER_RETRY_MS);
        return InjectError::Deferred {
            session: recipient.clone(),
            reason: reason.to_string(),
            retry_after_ms,
        };
    }
    classify_structured_harness_error(recipient, &error)
        .unwrap_or_else(|| InjectError::Contract(contract_harness_error(error)))
}

fn classify_structured_harness_error(recipient: &SessionId, error: &str) -> Option<InjectError> {
    nexus_harness_opencode::plugin_bridge::classify_provider_error(recipient, error)
}

// `bracketed_paste` now lives in `nexus_pty` (shared with the `PtySession` `HarnessInput` impl).

#[async_trait]
impl AgentTurnExecutionPort for PtyTransport {
    async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
        self.inject_turn_inner(recipient, batch, None).await
    }

    async fn inject_turn_observed(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> InjectResult<()> {
        let input = self.harness_for(recipient).map_err(InjectError::Contract)?;
        if input.turn_completion_evidence() == TurnCompletionEvidence::InputAcceptedOnly {
            return Err(InjectError::Contract(ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!(
                    "native harness {} cannot observe context acceptance; this delivery path is \
                     unsupported for durable v0.1 settlement",
                    recipient.0
                ),
            }));
        }
        let _active_turn = self.active_turns.begin(recipient);
        let context = self.bus_context(recipient, batch);
        let trace_ids: Vec<String> = batch.message_ids.iter().map(|id| id.0.clone()).collect();
        let result = crate::daemon::delivery_timeline::with_delivery_trace(
            recipient.0.clone(),
            trace_ids,
            send_turn_observed_with_prompt_retries(
                input,
                &render_identified_input_for(batch, &recipient.0),
                Arc::new(EmitAcceptedEvent::new(events, accepted_event)),
                Some(&context),
            ),
        )
        .await;
        if result.is_err() {
            self.flush_paste_notices().await;
        }
        result.map_err(|error| inject_harness_error(recipient, error))?;
        Ok(())
    }

    /// DIRECT operator→agent prompt (the web `/agent` view's send): inject the operator's RAW text
    /// straight into the recipient's native harness — exactly like a person typing into the TUI —
    /// with NO `<nexus-batch>` envelope. That envelope is for drained agent-to-agent mail; an
    /// operator prompt IS the harness's own input. Opt-in terminals use native input queuing and an
    /// exact submit receipt; other backends retain their `send_turn` semantics. The trait's default `prompt` is a silent
    /// no-op (it assumed an ACP `session/prompt`); without this override every web→TUI send was
    /// accepted (`delivered: true`) yet dropped, because a tmux harness has no ACP session.
    async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
        let input = self.harness_for(recipient)?;
        let _active_turn = self.active_turns.begin(recipient);
        let result = if input.accepts_prompt_while_busy() {
            input
                .submit_prompt_observed(&text, Arc::new(IgnoreAcceptedEvent), false)
                .await
        } else {
            send_turn_with_prompt_retries(input, &text, None).await
        };
        result.map_err(|e| ContractError {
            code: -32004,
            message: e,
        })?;
        Ok(())
    }

    async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        let input = self.harness_for(recipient)?;
        let _active_turn = self.active_turns.begin(recipient);
        let observer = Arc::new(EmitAcceptedEvent::new(events, accepted_event));
        let result = if input.accepts_prompt_while_busy() {
            input.submit_prompt_observed(&text, observer, false).await
        } else {
            send_turn_observed_with_prompt_retries(input, &text, observer, None).await
        };
        result.map_err(|e| ContractError {
            code: -32004,
            message: e,
        })?;
        Ok(())
    }

    async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::BusPromptAdmission> {
        let input = self.harness_for(recipient)?;
        let _active_turn = self.active_turns.begin(recipient);
        let observer = Arc::new(EmitAcceptedEvent::new(events, accepted_event));
        if !input.accepts_prompt_while_busy() {
            let context = BusTurnContext::new(recipient.clone(), Vec::new(), None);
            send_turn_observed_with_prompt_retries(input, &text, observer, Some(&context))
                .await
                .map_err(|e| ContractError {
                    code: -32004,
                    message: e,
                })?;
            return Ok(nexus_contracts::BusPromptAdmission::Submitted);
        }
        input
            .submit_bus_prompt_observed(&text, observer)
            .await
            .map_err(|error| ContractError {
                code: -32004,
                message: error,
            })
    }

    async fn admit_operator_prompt(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        let input = self.harness_for(recipient)?;
        if !input.accepts_prompt_while_busy() {
            // Lens prompts take single-lane harness inputs (those without busy-prompt queuing)
            // ahead of bus input that has not been written.
            crate::daemon::input_priority::as_operator_prompt(self.prompt_observed(
                recipient,
                text,
                events,
                accepted_event,
            ))
            .await?;
            return Ok(nexus_contracts::OperatorPromptAdmission::Submitted);
        }
        let _active_turn = self.active_turns.begin(recipient);
        let observer = Arc::new(EmitAcceptedEvent::new(events, accepted_event));
        input
            .admit_operator_prompt(&text, observer)
            .await
            .map_err(operator_prompt_error)
    }

    async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::SteerResponse> {
        let input = self.harness_for(recipient)?;
        let _active_turn = self.active_turns.begin(recipient);
        let observer = Arc::new(EmitAcceptedEvent::new(events, accepted_event));
        if input.accepts_prompt_while_busy() {
            input.submit_prompt_observed(&text, observer, true).await
        } else {
            input
                .interrupt_active_turn()
                .await
                .map_err(contract_harness_error)?;
            send_turn_observed_with_prompt_retries(input, &text, observer, None).await
        }
        .map_err(contract_harness_error)?;
        Ok(nexus_contracts::SteerResponse {
            session_id: Some(recipient.clone()),
            accepted: true,
            delivery: nexus_contracts::SteerDelivery::InterruptedAndStarted,
            turn_id: None,
        })
    }

    /// Headed inputs with a native input queue settle bus input at their receipt.
    fn settles_bus_turn_at_receipt(&self, recipient: &SessionId) -> bool {
        self.accepts_prompt_while_busy(recipient)
    }

    fn busy_input_behavior(&self, recipient: &SessionId) -> nexus_contracts::BusyInputBehavior {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        input.map_or(
            nexus_contracts::BusyInputBehavior::NexusMainTurnQueue,
            |input| input.busy_input_behavior(),
        )
    }

    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        input.is_some_and(|input| input.accepts_prompt_while_busy())
    }

    fn admits_operator_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(recipient)
            .is_some_and(|input| input.admits_operator_prompt_while_busy())
    }

    /// Ordinary bus dispatch must never acquire interrupt authority, even if a separate
    /// native-queue capability read races a binding change. Explicit operator actions use
    /// `observe_turn()` and `steer_observed()` rather than this scheduling capability.
    fn steer_capability(&self, _recipient: &SessionId) -> SteerCapability {
        SteerCapability::None
    }

    fn request_fast_turn_observation(&self, recipient: &SessionId) {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        if let Some(input) = input {
            input.request_fast_turn_observation();
        }
    }

    fn observe_turn(&self, recipient: &SessionId) -> nexus_contracts::TurnObservation {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        match input {
            Some(input) => nexus_contracts::TurnObservation {
                steer_capability: SteerCapability::InterruptAndSend,
                ..input.observe_turn()
            },
            None => nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::Unavailable,
                ..Default::default()
            },
        }
    }

    fn observe_native_queue(
        &self,
        recipient: &SessionId,
    ) -> Option<nexus_contracts::NativeQueueState> {
        let input = self.sessions.lock().unwrap().get(recipient).cloned()?;
        input.observe_native_queue(&recipient.0)
    }

    fn active_turn_sessions(&self) -> Vec<SessionId> {
        let mut active = self.active_turns.sessions();
        let sessions: Vec<(SessionId, Arc<HeadedBinding>)> = self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .map(|(session, input)| (session.clone(), input.clone()))
            .collect();
        for (session, input) in sessions {
            if input.has_observed_open_turn() && !active.contains(&session) {
                active.push(session);
            }
        }
        active
    }

    fn shutdown_drain_turn_sessions(&self) -> Vec<SessionId> {
        // Only drain short in-flight daemon writes on shutdown; long-running observed interactive
        // turns stay alive inside their detached terminal process across daemon restart.
        self.active_turns.sessions()
    }

    async fn wait_for_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        self.active_turns.wait_for_completion(recipient).await;
        if let Ok(input) = self.harness_for(recipient) {
            input.wait_for_observed_turn_completion().await;
        }
        Ok(())
    }

    async fn wait_for_shutdown_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        self.active_turns.wait_for_completion(recipient).await;
        Ok(())
    }

    async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        self.harness_for(recipient)?
            .interrupt_active_turn()
            .await
            .map_err(|message| ContractError {
                code: -32004,
                message,
            })
    }

    async fn stop_active_turn(
        &self,
        recipient: &SessionId,
        mode: nexus_contracts::ports::StopMode,
    ) -> PortResult<()> {
        let input = self.harness_for(recipient)?;
        let result = match mode {
            nexus_contracts::ports::StopMode::DeliverQueued => input.stop_active_turn().await,
            nexus_contracts::ports::StopMode::InterruptOnly => input.interrupt_active_turn().await,
        };
        result.map_err(|message| ContractError {
            code: -32004,
            message,
        })
    }

    /// Native compaction for a HEADED harness: ask the bound harness input to run its compaction
    /// command. The default command is `/compact`, though individual harnesses may override it
    /// (for example, to `/compress`).
    async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        self.compact_with_instructions(recipient, None).await
    }

    async fn compact_with_instructions(
        &self,
        recipient: &SessionId,
        instructions: Option<&str>,
    ) -> PortResult<()> {
        let input = self.harness_for(recipient)?;
        compact_with_instructions_and_retries(input, instructions)
            .await
            .map_err(|e| ContractError {
                code: -32004,
                message: e,
            })?;
        Ok(())
    }

    async fn send_queued_now(&self, recipient: &SessionId) -> PortResult<bool> {
        let input = self.harness_for(recipient)?;
        input.send_queued_now().await.map_err(|e| ContractError {
            code: -32004,
            message: e,
        })
    }

    fn is_harness_alive(&self, recipient: &SessionId) -> Option<bool> {
        // Reuse this existing operational-health probe; ACP must never add one.
        // Keep the exact registration/tombstone under the same map lock, so a
        // false result cannot retire a successor or authorize headless fallback.
        let sessions = self.sessions.lock().unwrap();
        let Some(binding) = sessions.get(recipient) else {
            return Some(false);
        };
        if !binding.live.lock().unwrap().current {
            return Some(false);
        }
        let alive = binding.input.is_alive();
        if !alive {
            binding.retire();
        }
        Some(alive)
    }

    fn check_harness_input_health(&self, recipient: &SessionId) -> Option<InputHealth> {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        Some(match input {
            Some(input) => input.check_input_health(),
            None => InputHealth::Dead,
        })
    }

    fn check_prompt_readiness(&self, recipient: &SessionId) -> nexus_contracts::PromptReadiness {
        let input = self.sessions.lock().unwrap().get(recipient).cloned();
        match input {
            Some(input) => input.check_prompt_readiness(),
            None => nexus_contracts::PromptReadiness::NotReady("unbound_pty_backend".into()),
        }
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        Err(ContractError {
            code: -32601,
            message: "PtyTransport does not launch; use PtySupervisor".into(),
        })
    }

    async fn remove(&self, req: RemoveRequest) -> PortResult<RemoveResponse> {
        Err(ContractError {
            code: -32601,
            message: format!(
                "PtyTransport does not remove sessions; use PtySupervisor (req: {:?})",
                req
            ),
        })
    }
}

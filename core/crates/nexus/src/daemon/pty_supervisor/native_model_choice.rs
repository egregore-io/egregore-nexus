use super::{
    native_queue_rows, AntigravityRawPtyInput, AntigravityTurnCompletion, ScreenModelBackend,
    TerminalBackend, TuiSubmitStrategy,
};
use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_contracts::{codes, ContractError, TurnState};
use nexus_harness_antigravity::native::model_selection::{
    discover, ModelCatalog, Selection, CONFIRMATION_SOURCE,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const STRATEGY: TuiSubmitStrategy = AntigravityRawPtyInput::COMPOSER_PROFILE.strategy;
const POLL: Duration = Duration::from_millis(100);
const AUTH_AND_FENCE_HEARTBEAT: Duration = Duration::from_millis(250);
const SLOW_WAIT_LOG_THRESHOLD: Duration = Duration::from_secs(1);
const UNREADY_BUDGET: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, PartialEq, Eq)]
enum SwitchPhase {
    Turn,
    Composer,
    Submitting,
}

impl SwitchPhase {
    fn reason(self) -> &'static str {
        match self {
            Self::Turn => "waiting_for_turn",
            Self::Composer => "waiting_for_composer",
            Self::Submitting => "submitting",
        }
    }

    fn prompt_wait_message(self) -> &'static str {
        match self {
            Self::Turn => {
                "queued model switch is still waiting for the current turn to finish; message was not sent yet"
            }
            Self::Composer => {
                "queued model switch is still waiting for the composer to be ready; message was not sent yet"
            }
            Self::Submitting => {
                "queued model switch is still applying in the terminal; message was not sent yet"
            }
        }
    }
}

#[derive(Default)]
pub(super) struct NativeModelChoice {
    discovery: tokio::sync::OnceCell<Option<ModelCatalog>>,
    discovery_in_flight: AtomicBool,
    state: Mutex<Switch>,
    switch_done: tokio::sync::Notify,
    on_change: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

#[derive(Default)]
struct Switch {
    revision: u64,
    pending: Option<SwitchPhase>,
    pending_request_id: Option<u64>,
    requested: Value,
    confirmed: Value,
    confirmed_choice: Option<Selection>,
    rejected: Value,
}

pub(super) struct PendingSwitchGuard {
    choice: Arc<NativeModelChoice>,
    request_id: u64,
    armed: bool,
}

impl PendingSwitchGuard {
    fn new(choice: Arc<NativeModelChoice>, request_id: u64) -> Self {
        Self {
            choice,
            request_id,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingSwitchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let cleared = {
            let mut switch = self.choice.state.lock().unwrap();
            if switch.pending_request_id == Some(self.request_id) {
                switch.pending = None;
                switch.pending_request_id = None;
                switch.revision += 1;
                true
            } else {
                false
            }
        };
        if cleared {
            self.choice.switch_done.notify_waiters();
            self.choice.notify_change();
        }
    }
}

impl Switch {
    fn facts(&self, owner: &str) -> Value {
        json!({"bindingId":owner, "requested":self.requested, "confirmed":self.confirmed,
               "rejected":self.rejected, "reason":self.pending.map(SwitchPhase::reason)})
    }
}

type Authorization = Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync>;

impl NativeModelChoice {
    pub(super) fn set_on_change(&self, cb: Arc<dyn Fn() + Send + Sync>) {
        *self.on_change.lock().unwrap() = Some(cb);
    }

    fn notify_change(&self) {
        if let Some(cb) = self.on_change.lock().unwrap().clone() {
            cb();
        }
    }

    pub(super) fn cached_catalog(&self) -> Option<&ModelCatalog> {
        self.discovery.get().and_then(Option::as_ref)
    }

    pub(super) fn trigger_background_catalog_discovery(self: &Arc<Self>) {
        if self.discovery.get().is_some() {
            return;
        }
        if self
            .discovery_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.discovery_in_flight.store(false, Ordering::Release);
            return;
        };
        let this = Arc::clone(self);
        handle.spawn(async move {
            struct DiscoveryInFlightGuard(Arc<NativeModelChoice>);
            impl Drop for DiscoveryInFlightGuard {
                fn drop(&mut self) {
                    self.0.discovery_in_flight.store(false, Ordering::Release);
                }
            }
            let _guard = DiscoveryInFlightGuard(Arc::clone(&this));
            let _ = this.catalog().await;
        });
    }

    pub(super) async fn catalog(&self) -> Option<&ModelCatalog> {
        let mut newly_discovered = false;
        let result = self
            .discovery
            .get_or_init(|| async {
                let discovered = discover().await;
                if discovered.is_some() {
                    newly_discovered = true;
                }
                discovered
            })
            .await
            .as_ref();
        if newly_discovered {
            self.notify_change();
        }
        result
    }

    pub(super) fn snapshot(&self, owner: &str) -> (u64, Value) {
        let state = self.state.lock().unwrap();
        (state.revision, state.facts(owner))
    }

    pub(super) fn configured(
        &self,
        root: &str,
        screen: &ScreenModelBackend,
        catalog: Option<&ModelCatalog>,
    ) -> Option<Value> {
        let pane = screen.contents_for_input()?;
        let confirmed = {
            let state = self.state.lock().unwrap();
            state
                .confirmed_choice
                .clone()
                .map(|choice| (state.confirmed.clone(), choice))
        };
        if let Some((fact, choice)) = confirmed {
            if fact["nativeSessionId"].as_str() == Some(root) && choice.matches_footer(&pane) {
                return Some(fact);
            }
        }
        // T-1763: read the harness's live selected model directly from `agy`'s terminal footer
        // (e.g. `Gemini 4 Neon · medium`) even when no Nexus-queued model switch has run yet.
        let choice = catalog?.match_footer(&pane)?;
        Some(json!({
            "kind": "configured",
            "modelId": choice.model_id,
            "effort": choice.effort,
            "source": CONFIRMATION_SOURCE,
            "observedAt": nexus_common::now(),
            "nativeSessionId": root,
        }))
    }

    pub(super) fn has_pending_switch(&self) -> bool {
        self.state.lock().unwrap().pending.is_some()
    }

    #[cfg(test)]
    pub(super) fn pending_request_id(&self) -> Option<u64> {
        self.state.lock().unwrap().pending_request_id
    }

    #[cfg(test)]
    pub(super) fn begin_pending_for_test(self: &Arc<Self>) -> (u64, PendingSwitchGuard) {
        let mut switch = self.state.lock().unwrap();
        assert!(switch.pending.is_none(), "pending switch already active");
        switch.revision += 1;
        let request_id = switch.revision;
        switch.pending = Some(SwitchPhase::Turn);
        switch.pending_request_id = Some(request_id);
        (request_id, PendingSwitchGuard::new(self.clone(), request_id))
    }

    #[cfg(test)]
    pub(super) fn stale_armed_guard_for_test(
        self: &Arc<Self>,
        request_id: u64,
    ) -> PendingSwitchGuard {
        PendingSwitchGuard::new(self.clone(), request_id)
    }

    #[cfg(test)]
    pub(super) fn settle_pending_for_test(
        &self,
        guard: &mut PendingSwitchGuard,
        request_id: u64,
    ) -> bool {
        let settled = {
            let mut switch = self.state.lock().unwrap();
            guard.disarm();
            if switch.pending_request_id == Some(request_id) {
                switch.pending = None;
                switch.pending_request_id = None;
                switch.revision += 1;
                true
            } else {
                false
            }
        };
        if settled {
            self.switch_done.notify_waiters();
            self.notify_change();
        }
        settled
    }

    pub(super) fn pending_wait_message(&self) -> &'static str {
        self.state
            .lock()
            .unwrap()
            .pending
            .map_or(
                "queued model switch did not finish in time; message was not sent yet",
                SwitchPhase::prompt_wait_message,
            )
    }

    /// Wait (event-driven, bounded by `timeout`) for any queued model switch to settle before a
    /// subsequent message is pasted into the terminal. Never overtakes an in-flight model switch.
    pub(super) async fn wait_for_pending_switch(
        &self,
        timeout: Duration,
    ) -> Result<(), &'static str> {
        let deadline = Instant::now() + timeout;
        loop {
            let done = self.switch_done.notified();
            tokio::pin!(done);
            done.as_mut().enable();
            let pending = self.state.lock().unwrap().pending;
            let Some(phase) = pending else {
                return Ok(());
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(phase.prompt_wait_message());
            }
            let _ = tokio::time::timeout(remaining, done).await;
        }
    }

    pub(super) fn queue(
        self: &Arc<Self>,
        owner: Arc<AntigravityTurnCompletion>,
        screen: Arc<ScreenModelBackend>,
        root: String,
        catalog: &ModelCatalog,
        params: QueuedModelSwitchParams,
        authorized: Authorization,
    ) -> Result<Value, ContractError> {
        let choice = catalog
            .select(&params.model_id, params.effort.as_deref())
            .ok_or_else(|| refusal("model or effort is not offered"))?;
        authorized().map_err(refusal)?;
        let binding = owner.owner_id().to_string();
        let (request_id, request, reply) = {
            let mut state = self.state.lock().unwrap();
            if state.pending.is_some() {
                return Err(refusal("a native model switch is already pending"));
            }
            state.revision += 1;
            let request_id = state.revision;
            state.rejected = Value::Null;
            state.pending = Some(if owner.has_open_turn() {
                SwitchPhase::Turn
            } else {
                SwitchPhase::Composer
            });
            state.pending_request_id = Some(request_id);
            let request = json!({"bindingId":binding,"requestId":request_id,"modelId":choice.model_id,
                "effort":choice.effort,"source":"nexus.queue_model_switch","observedAt":nexus_common::now()});
            state.requested = request.clone();
            (request_id, request, json!({"modelSwitch":state.facts(&binding)}))
        };
        let mut pending_guard = PendingSwitchGuard::new(self.clone(), request_id);
        self.notify_change();
        owner.request_fast_observation_poll();
        let state = self.clone();
        tokio::spawn(async move {
            let result = switch_model_for_request(
                &state,
                Some(request_id),
                &owner,
                &screen,
                &root,
                &choice,
                &authorized,
            )
            .await;
            let settled = {
                let mut switch = state.state.lock().unwrap();
                pending_guard.disarm();
                if switch.pending_request_id == Some(request_id) {
                    switch.pending = None;
                    switch.pending_request_id = None;
                    switch.revision += 1;
                    let mut fact = request;
                    fact["observedAt"] = json!(nexus_common::now());
                    match result {
                        Ok(()) => {
                            tracing::info!(
                                target: "nexus::native_model_choice",
                                binding = %binding,
                                native_session = %root,
                                model = %choice.model_id,
                                effort = %choice.effort,
                                "headed native model switch confirmed"
                            );
                            fact["source"] = json!(CONFIRMATION_SOURCE);
                            fact["kind"] = json!("configured");
                            fact["nativeSessionId"] = json!(root);
                            switch.rejected = Value::Null;
                            switch.confirmed = fact;
                            switch.confirmed_choice = Some(choice);
                        }
                        Err(reason) => {
                            tracing::warn!(
                                target: "nexus::native_model_choice",
                                binding = %binding,
                                model = %choice.model_id,
                                effort = %choice.effort,
                                reason,
                                "headed native model switch failed"
                            );
                            fact["reason"] = json!(reason);
                            switch.rejected = fact;
                        }
                    }
                    true
                } else {
                    false
                }
            };
            if settled {
                state.switch_done.notify_waiters();
                state.notify_change();
            }
        });
        Ok(reply)
    }

    fn publish_phase(&self, request_id: Option<u64>, phase: SwitchPhase) {
        let changed = {
            let mut state = self.state.lock().unwrap();
            if request_id.is_some() && state.pending_request_id != request_id {
                false
            } else if state.pending != Some(phase) {
                state.pending = Some(phase);
                state.revision += 1;
                true
            } else {
                false
            }
        };
        if changed {
            self.notify_change();
        }
    }
}

pub(super) async fn switch_model(
    state: &NativeModelChoice,
    owner: &AntigravityTurnCompletion,
    terminal: &ScreenModelBackend,
    root: &str,
    choice: &Selection,
    authorized: &Authorization,
) -> Result<(), &'static str> {
    switch_model_for_request(state, None, owner, terminal, root, choice, authorized).await
}

async fn switch_model_for_request(
    state: &NativeModelChoice,
    request_id: Option<u64>,
    owner: &AntigravityTurnCompletion,
    terminal: &ScreenModelBackend,
    root: &str,
    choice: &Selection,
    authorized: &Authorization,
) -> Result<(), &'static str> {
    let _poll_guard = owner.enter_model_switch_wait();
    // Known turns and drafts may outlast any screen-readiness budget. Keep
    // the exact request queued and leave the input lane free between probes.
    let mut ready_deadline = None;
    let wait_started = Instant::now();
    let mut logged_slow_wait = false;
    let command = choice.command();
    let (lane, key_mark, mux_viewer_seq, submission) = loop {
        // Register event listeners BEFORE reading turn or screen state so a Stop hook or PTY
        // repaint landing between the check and the await wakes this loop immediately.
        let turn_wake = owner.turn_notify().notified();
        tokio::pin!(turn_wake);
        turn_wake.as_mut().enable();
        let frame_wake = terminal.frame_notify().notified();
        tokio::pin!(frame_wake);
        frame_wake.as_mut().enable();

        authorized()?;
        if owner.model_binding().as_deref() != Some(root) {
            return Err("native_binding_changed");
        }
        if owner.has_open_turn() {
            state.publish_phase(request_id, SwitchPhase::Turn);
            ready_deadline = None;
            if !logged_slow_wait && wait_started.elapsed() >= SLOW_WAIT_LOG_THRESHOLD {
                logged_slow_wait = true;
                log_slow_switch_wait(owner, terminal, root, SwitchPhase::Turn, wait_started);
            }
            tokio::select! {
                () = &mut turn_wake => {}
                () = tokio::time::sleep(AUTH_AND_FENCE_HEARTBEAT) => {}
            }
            continue;
        }
        state.publish_phase(request_id, SwitchPhase::Composer);
        if composer_has_pending_input(terminal) {
            ready_deadline = None;
            if !logged_slow_wait && wait_started.elapsed() >= SLOW_WAIT_LOG_THRESHOLD {
                logged_slow_wait = true;
                log_slow_switch_wait(owner, terminal, root, SwitchPhase::Composer, wait_started);
            }
            tokio::select! {
                () = &mut frame_wake => {}
                () = &mut turn_wake => {}
                () = tokio::time::sleep(AUTH_AND_FENCE_HEARTBEAT) => {}
            }
            continue;
        }
        let deadline = *ready_deadline.get_or_insert_with(|| Instant::now() + UNREADY_BUDGET);
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("native_composer_not_ready");
        }
        if ready(owner, terminal) {
            if let Ok(lane) =
                tokio::time::timeout(POLL.min(remaining), owner.lock_operator_input()).await
            {
                match stage_if_ready(
                    owner, terminal, root, choice, authorized, &command, deadline,
                )
                .await?
                {
                    Some(Staging::AlreadyConfigured) => return Ok(()),
                    Some(Staging::Written {
                        key_mark,
                        mux_viewer_seq,
                        submission,
                    }) => break (lane, key_mark, mux_viewer_seq, submission),
                    None => {}
                }
            }
        }
        if !logged_slow_wait && wait_started.elapsed() >= SLOW_WAIT_LOG_THRESHOLD {
            logged_slow_wait = true;
            log_slow_switch_wait(owner, terminal, root, SwitchPhase::Composer, wait_started);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("native_composer_not_ready");
        }
        let quiet_wait = next_quiet_window_remaining(terminal);
        let fallback_wait = quiet_wait
            .map_or(AUTH_AND_FENCE_HEARTBEAT, |quiet| {
                quiet.min(AUTH_AND_FENCE_HEARTBEAT)
            })
            .min(remaining);
        tokio::select! {
            () = &mut turn_wake => {}
            () = &mut frame_wake => {}
            () = tokio::time::sleep(fallback_wait) => {}
        }
    };

    state.publish_phase(request_id, SwitchPhase::Submitting);
    let type_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let frame_wake = terminal.frame_notify().notified();
        tokio::pin!(frame_wake);
        frame_wake.as_mut().enable();
        let turn_wake = owner.turn_notify().notified();
        tokio::pin!(turn_wake);
        turn_wake.as_mut().enable();

        enum SubmitIntent {
            Wait,
            Cancel,
            Submit,
        }
        enum SubmitStep {
            Wait,
            Cancel(nexus_pty::PendingAutomatedWrite),
            Submit(nexus_pty::PendingAutomatedWrite),
        }
        let step = {
            let _raw = owner.raw_write_lane.lock().unwrap();
            let _keys = terminal.lock_key_fence();
            let unchanged = || {
                owner.model_binding().as_deref() == Some(root)
                    && terminal.key_input_snapshot() == key_mark
                    && terminal.human_input_snapshot().mux_viewer_seq == mux_viewer_seq
                    && owner.submission_snapshot() == submission
            };
            if !unchanged() {
                return Err("native_composer_changed");
            }
            let intent = terminal
                .with_input_frame(STRATEGY, |frame| {
                    if !keyboard_clear(owner, terminal, &frame)
                        || !choice.shows_command(&frame.full)
                        || !choice.command_focused(
                            &frame.physical_rows,
                            frame.cursor_row,
                            frame.cursor_col,
                        )
                    {
                        return Ok(SubmitIntent::Wait);
                    }
                    if owner.model_binding().as_deref() != Some(root)
                        || owner.submission_snapshot() != submission
                    {
                        return Err("native_composer_changed");
                    }
                    if authorized().is_err() {
                        // The same focused composer still shows only our literal command.
                        return Ok(SubmitIntent::Cancel);
                    }
                    Ok(SubmitIntent::Submit)
                })
                .unwrap_or(Ok(SubmitIntent::Wait))?;
            match intent {
                SubmitIntent::Wait => SubmitStep::Wait,
                SubmitIntent::Cancel | SubmitIntent::Submit => {
                    if !unchanged() {
                        return Err("native_composer_changed");
                    }
                    if matches!(intent, SubmitIntent::Cancel) || authorized().is_err() {
                        SubmitStep::Cancel(terminal.begin_automated_delivery_write(
                            &vec![0x7f; command.len()],
                            mux_viewer_seq,
                        ))
                    } else {
                        SubmitStep::Submit(
                            terminal.begin_automated_delivery_write(b"\r", mux_viewer_seq),
                        )
                    }
                }
            }
        };
        let sent = match step {
            SubmitStep::Wait => false,
            SubmitStep::Cancel(pending) => {
                let _ = pending.wait().await;
                return Err("native_model_command_canceled");
            }
            SubmitStep::Submit(pending) => {
                pending
                    .wait()
                    .await
                    .map_err(|_| "model_command_outcome_unknown")?;
                true
            }
        };
        if sent {
            break;
        }
        let remaining = type_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("native_model_command_not_visible");
        }
        let wait = next_quiet_window_remaining(terminal)
            .map_or(POLL, |quiet| quiet.min(POLL))
            .min(remaining);
        tokio::select! {
            () = &mut frame_wake => {}
            () = &mut turn_wake => {}
            () = tokio::time::sleep(wait) => {}
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut canceled_picker = false;
    loop {
        let frame_wake = terminal.frame_notify().notified();
        tokio::pin!(frame_wake);
        frame_wake.as_mut().enable();
        let turn_wake = owner.turn_notify().notified();
        tokio::pin!(turn_wake);
        turn_wake.as_mut().enable();

        if owner.model_binding().as_deref() != Some(root)
            || terminal.key_input_snapshot() != key_mark
            || terminal.human_input_snapshot().mux_viewer_seq != mux_viewer_seq
        {
            return Err("native_model_confirmation_lost");
        }
        enum ConfirmIntent {
            Confirmed,
            CancelPicker,
            Pending,
        }
        enum ConfirmStep {
            Confirmed,
            CancelPicker(nexus_pty::PendingAutomatedWrite),
            Pending,
        }
        let step = {
            let _raw = owner.raw_write_lane.lock().unwrap();
            let _keys = terminal.lock_key_fence();
            let unchanged = || {
                owner.model_binding().as_deref() == Some(root)
                    && terminal.key_input_snapshot() == key_mark
                    && terminal.human_input_snapshot().mux_viewer_seq == mux_viewer_seq
                    && owner.submission_snapshot() == submission
            };
            let intent = terminal.with_input_frame(STRATEGY, |frame| {
                if !unchanged() {
                    return Err("native_model_confirmation_lost");
                }
                if choice.shows_confirmation(&frame.full) {
                    return Ok(ConfirmIntent::Confirmed);
                }
                let picker_open =
                    nexus_harness_antigravity::native::model_selection::picker_search_focused(
                        &frame.full,
                        &frame.physical_rows,
                        frame.cursor_row,
                    );
                if picker_open && !canceled_picker {
                    return Ok(ConfirmIntent::CancelPicker);
                } else if canceled_picker
                    && empty_composer_focused(&frame)
                    && !nexus_harness_antigravity::native::model_selection::shows_picker(
                        &frame.full,
                    )
                {
                    return Err("native_model_picker_canceled");
                }
                Ok(ConfirmIntent::Pending)
            });
            match intent.transpose()? {
                Some(ConfirmIntent::Confirmed) => ConfirmStep::Confirmed,
                Some(ConfirmIntent::CancelPicker) => {
                    if !unchanged() {
                        return Err("native_model_confirmation_lost");
                    }
                    // The named command came from our exact empty composer. Only
                    // its own recognized picker is safe to dismiss.
                    canceled_picker = true;
                    ConfirmStep::CancelPicker(
                        terminal.begin_automated_delivery_write(b"\x1b", mux_viewer_seq),
                    )
                }
                Some(ConfirmIntent::Pending) | None => ConfirmStep::Pending,
            }
        };
        match step {
            ConfirmStep::Confirmed => {
                drop(lane);
                return Ok(());
            }
            ConfirmStep::CancelPicker(pending) => {
                pending
                    .wait()
                    .await
                    .map_err(|_| "native_model_picker_cancel_failed")?;
            }
            ConfirmStep::Pending => {}
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("native_model_confirmation_timeout");
        }
        tokio::select! {
            () = &mut frame_wake => {}
            () = &mut turn_wake => {}
            () = tokio::time::sleep(POLL.min(remaining)) => {}
        }
    }
}

fn log_slow_switch_wait(
    owner: &AntigravityTurnCompletion,
    terminal: &ScreenModelBackend,
    root: &str,
    phase: SwitchPhase,
    wait_started: Instant,
) {
    let turn_state = owner.observe_turn().state;
    let has_open_turn = owner.has_open_turn();
    let composer_pending = composer_has_pending_input(terminal);
    let keyboard_settled_now = keyboard_settled(terminal.key_input_snapshot());
    let daemon_quiet_ms = terminal
        .daemon_keys_quiet_remaining()
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let question_open = owner.question_open();
    let native_queue_empty = native_queue_rows(terminal, STRATEGY).map(|rows| rows.is_empty());
    let (prompt_rendered, empty_focused, cursor_row, cursor_col) = terminal
        .with_input_frame(STRATEGY, |frame| {
            (
                Some(STRATEGY.prompt_rendered(&frame.full)),
                Some(empty_composer_focused(&frame)),
                Some(frame.cursor_row),
                Some(frame.cursor_col),
            )
        })
        .unwrap_or((None, None, None, None));
    tracing::info!(
        target: "nexus::native_model_choice",
        binding = %owner.owner_id(),
        native_session = %root,
        phase = phase.reason(),
        elapsed_ms = u64::try_from(wait_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        ?turn_state,
        has_open_turn,
        composer_pending,
        keyboard_settled = keyboard_settled_now,
        ?daemon_quiet_ms,
        question_open,
        ?native_queue_empty,
        ?prompt_rendered,
        ?empty_focused,
        ?cursor_row,
        ?cursor_col,
        "queued headed native model switch still waiting for idle composer"
    );
}

fn next_quiet_window_remaining(terminal: &ScreenModelBackend) -> Option<Duration> {
    let human = terminal.key_input_snapshot().and_then(|(_, at)| {
        let elapsed = at?.elapsed();
        nexus_pty::HUMAN_TYPING_QUIET_WINDOW
            .checked_sub(elapsed)
            .filter(|left| !left.is_zero())
    });
    let daemon = terminal.daemon_keys_quiet_remaining();
    match (human, daemon) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn refusal(reason: &str) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: reason.into(),
    }
}

fn composer_has_pending_input(terminal: &ScreenModelBackend) -> bool {
    terminal
        .with_input_frame(STRATEGY, |frame| {
            !nexus_harness_antigravity::native::input_queue::native_queue_entries(&frame.full)
                .is_empty()
                || nexus_harness_antigravity::native::model_selection::shows_picker(&frame.full)
                || (STRATEGY.prompt_rendered(&frame.full)
                    && matches!(
                        STRATEGY.inspect_composer_draft(&frame.full, &frame.non_dim),
                        nexus_pty::ComposerDraftState::Readable(_)
                    ))
        })
        .unwrap_or(false)
}

enum Staging {
    AlreadyConfigured,
    Written {
        key_mark: Option<(u64, Option<Instant>)>,
        mux_viewer_seq: u64,
        submission: u64,
    },
}

enum StageIntent {
    AlreadyConfigured,
    StageCommand,
}

enum StageAction {
    AlreadyConfigured,
    Pending {
        key_mark: Option<(u64, Option<Instant>)>,
        mux_viewer_seq: u64,
        submission: u64,
        pending: nexus_pty::PendingAutomatedWrite,
    },
}

async fn stage_if_ready(
    owner: &AntigravityTurnCompletion,
    terminal: &ScreenModelBackend,
    root: &str,
    choice: &Selection,
    authorized: &Authorization,
    command: &str,
    deadline: Instant,
) -> Result<Option<Staging>, &'static str> {
    let action = {
        let _raw = owner.raw_write_lane.lock().unwrap();
        let _keys = terminal.lock_key_fence();
        authorized()?;
        if owner.model_binding().as_deref() != Some(root) {
            return Err("native_binding_changed");
        }
        let key_mark = terminal.key_input_snapshot();
        let mux_viewer_seq = terminal.human_input_snapshot().mux_viewer_seq;
        if !keyboard_settled(key_mark) {
            return Ok(None);
        }
        let submission = owner.submission_snapshot();
        let intent = terminal
            .with_input_frame(STRATEGY, |frame| {
                if owner.model_binding().as_deref() != Some(root) {
                    return Err("native_binding_changed");
                }
                if !keyboard_clear(owner, terminal, &frame)
                    || !STRATEGY.prompt_rendered(&frame.full)
                    || STRATEGY.inspect_composer_draft(&frame.full, &frame.non_dim)
                        != nexus_pty::ComposerDraftState::Empty
                    || !empty_composer_focused(&frame)
                    || owner.submission_snapshot() != submission
                    || Instant::now() >= deadline
                {
                    return Ok(None);
                }
                authorized()?;
                if choice.matches_footer(&frame.full) {
                    return Ok(Some(StageIntent::AlreadyConfigured));
                }
                Ok(Some(StageIntent::StageCommand))
            })
            .unwrap_or(Ok(None))?;
        match intent {
            None => None,
            Some(StageIntent::AlreadyConfigured) => Some(StageAction::AlreadyConfigured),
            Some(StageIntent::StageCommand) => {
                authorized()?;
                if owner.model_binding().as_deref() != Some(root) {
                    return Err("native_binding_changed");
                }
                if terminal.key_input_snapshot() != key_mark
                    || terminal.human_input_snapshot().mux_viewer_seq != mux_viewer_seq
                    || owner.submission_snapshot() != submission
                    || Instant::now() >= deadline
                {
                    None
                } else {
                    Some(StageAction::Pending {
                        key_mark,
                        mux_viewer_seq,
                        submission,
                        pending: terminal
                            .begin_automated_delivery_write(command.as_bytes(), mux_viewer_seq),
                    })
                }
            }
        }
    };
    match action {
        None => Ok(None),
        Some(StageAction::AlreadyConfigured) => Ok(Some(Staging::AlreadyConfigured)),
        Some(StageAction::Pending {
            key_mark,
            mux_viewer_seq,
            submission,
            pending,
        }) => {
            pending
                .wait()
                .await
                .map_err(|_| "model_command_write_failed")?;
            Ok(Some(Staging::Written {
                key_mark,
                mux_viewer_seq,
                submission,
            }))
        }
    }
}

fn empty_composer_focused(frame: &nexus_pty::InputFrame) -> bool {
    let row = usize::from(frame.cursor_row);
    let border = |index| {
        frame.physical_rows.get(index).is_some_and(|line: &String| {
            let line = line.trim_end();
            line.starts_with("────────") && line.chars().all(|ch| ch == '─')
        })
    };
    frame.cursor_col == 2
        && row.checked_sub(1).is_some_and(border)
        && border(row + 1)
        && frame
            .physical_rows
            .get(row)
            .is_some_and(|line| line.trim_end() == ">" || line.starts_with("> "))
}

fn keyboard_clear(
    owner: &AntigravityTurnCompletion,
    terminal: &ScreenModelBackend,
    frame: &nexus_pty::InputFrame,
) -> bool {
    owner.observe_turn().state == TurnState::VerifiedIdle
        && !owner.question_open()
        && terminal.daemon_keys_quiet_remaining().is_none()
        && STRATEGY.blocking_dialog(&frame.full).is_none()
        && nexus_harness_antigravity::native::input_queue::native_queue_entries(&frame.full)
            .is_empty()
}

fn keyboard_settled(mark: Option<(u64, Option<Instant>)>) -> bool {
    mark.is_some_and(|(_, at)| {
        at.is_none_or(|at| at.elapsed() >= nexus_pty::HUMAN_TYPING_QUIET_WINDOW)
    })
}

fn ready(owner: &AntigravityTurnCompletion, terminal: &ScreenModelBackend) -> bool {
    keyboard_settled(terminal.key_input_snapshot())
        && owner.observe_turn().state == TurnState::VerifiedIdle
        && !owner.question_open()
        && terminal.daemon_keys_quiet_remaining().is_none()
        && native_queue_rows(terminal, STRATEGY).is_some_and(|rows| rows.is_empty())
}

//! One volatile selection per native binding. Requests, terminal writes and native
//! observations are separate facts. Only the binding owner supplies fresh observations.
use super::model_catalog::{is_valid_token, ModelCatalog};
use super::transcript::ClaudeHookRecord;
use nexus_contracts::{codes, headed_models::QueuedModelSwitchParams, ContractError};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

pub const MANUAL: &str = "needs_confirmation_in_terminal";
pub const QUEUED: &str = "waiting_for_idle";
pub const AWAITING_NATIVE: &str = "waiting_for_native_model_record";
/// Unified 8-second ceiling for every state that holds input or bus delivery:
/// `check_composer`, staged/confirming states (`MANUAL`, `AWAITING_NATIVE`),
/// unproved-stage waits (`TurnUnknown`, `HookUnobserved`, etc.), and `/compact`.
pub const HOLD_TIMEOUT: Duration = Duration::from_secs(8);
const STAGE_WAIT: Duration = HOLD_TIMEOUT;
/// Hard time limit for a `QUEUED` switch blocked on an unproved native boundary
/// (`TurnUnknown`, `HookUnobserved`, `HookAdvanced`, `TurnAmbiguous`, `AwaitingSubmit`,
/// `InputLaneBusy`) when no turn is open.
pub const QUEUED_UNPROVED_STAGE_WAIT: Duration = HOLD_TIMEOUT;
const PENDING_AUTH_RECHECK: Duration = Duration::from_secs(5);
const NATIVE_RECORD_WAIT: Duration = HOLD_TIMEOUT;
/// Upper bound on how long a post-switch `check_composer` fence may hold prompt delivery when
/// the terminal layout cannot be positively matched as `EmptyComposer`.
pub const COMPOSER_CHECK_WAIT: Duration = HOLD_TIMEOUT;
/// Non-blocking grace window after a submitted `/model` or `/effort` switch times out at
/// `HOLD_TIMEOUT`. Does NOT hold prompt delivery; ensures any late-arriving confirmation dialog
/// that Nexus itself caused (e.g. sent mid-turn) is still answered or cancelled, never left open.
pub const LATE_DIALOG_WATCH_WINDOW: Duration = Duration::from_secs(120);

/// Typed outcome emitted once when a native `/model` or `/effort` switch cannot be staged or
/// confirmed in time. Consumed by the daemon's proxy fallback (`proxy_control::claude_route`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelSwitchNotConfirmed {
    pub binding_id: String,
    pub request_id: u64,
    pub native_session_id: String,
    pub requested_model: String,
    pub resolved_model_id: Option<String>,
    /// Set when the `/model` step succeeded natively and only `/effort` failed to confirm.
    pub confirmed_model: Option<String>,
    pub requested_effort: Option<String>,
    pub reason: &'static str,
    pub stage_guard: Option<&'static str>,
}

/// Native `PostModelSwitch` observation emitted for both queued and manual terminal `/model`
/// switches so the daemon can clear any active proxy fallback override.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostModelSwitchObserved {
    pub native_session_id: String,
    pub requested: String,
    pub resolved: String,
}

/// A current-binding precondition that prevented staging any bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelStageGuard {
    TurnOpen,
    /// Another prompt joined the open turn, so no single prompt owns it, and Claude's own
    /// footer shows that it is still working.
    TurnJoined,
    AwaitingSubmit,
    InputLaneBusy,
    HookUnobserved,
    HookAdvanced,
    TurnAmbiguous,
    TurnUnknown,
    ComposerUnavailable,
    WriteFenceChanged,
}

impl ModelStageGuard {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TurnOpen | Self::TurnJoined => "native_turn_open",
            Self::AwaitingSubmit => "native_submit_unobserved",
            Self::InputLaneBusy => "input_lane_busy",
            Self::HookUnobserved => "hook_tail_unobserved",
            Self::HookAdvanced => "hook_tail_changed",
            Self::TurnAmbiguous => "native_turn_ambiguous",
            Self::TurnUnknown => "native_turn_unknown",
            Self::ComposerUnavailable => "composer_not_writable",
            Self::WriteFenceChanged => "pty_write_fence_changed",
        }
    }

    fn waiting_for_composer(self) -> bool {
        matches!(self, Self::ComposerUnavailable | Self::WriteFenceChanged)
    }

    fn is_unproved_native_boundary(self) -> bool {
        matches!(
            self,
            Self::AwaitingSubmit
                | Self::HookUnobserved
                | Self::HookAdvanced
                | Self::TurnAmbiguous
                | Self::TurnJoined
                | Self::TurnUnknown
        )
    }

    fn wait_reason(self) -> &'static str {
        match self {
            Self::TurnOpen | Self::TurnJoined => "waiting_for_turn",
            guard if guard.waiting_for_composer() => "waiting_for_composer",
            _ => "waiting_for_native_proof",
        }
    }
}

pub struct SwitchControl {
    binding_id: String,
    next_request_id: u64,
    request: Option<Request>,
    rejected: Option<Value>,
    not_sent: Option<Value>,
    unconfirmed: Option<Value>,
    pending_fallback: Option<ModelSwitchNotConfirmed>,
    /// One-shot plain-language failure notice surfaced to the operator's next message so it
    /// never silently runs on the old model after a switch fails. Never blocks bus messages.
    unreported_operator_failure: Option<String>,
    pending_post_model_switch: Option<PostModelSwitchObserved>,
    // A superseded command can still own a draft or a modal.
    barrier: Option<String>,
    saw_dialog: bool,
    staged_draft: Option<StagedDraft>,
    late_dialog_watch: Option<LateDialogWatch>,
    last_response: Option<(String, String)>,
    last_confirmed_choice: Option<(String, String)>,
    pub startup_offset: Option<u64>,
    /// A settled selection must yield its composer before another prompt is written,
    /// bounded by `COMPOSER_CHECK_WAIT` so an unverifiable screen layout can never hold
    /// the delivery queue head indefinitely.
    pub check_composer: bool,
    check_composer_since: Option<Instant>,
    pub hook_len: Option<u64>,
    pub awaiting_submit: Option<std::time::Instant>,
}

impl Default for SwitchControl {
    fn default() -> Self {
        Self {
            binding_id: nexus_common::new_binding_id(),
            next_request_id: 0,
            request: None,
            rejected: None,
            not_sent: None,
            unconfirmed: None,
            pending_fallback: None,
            unreported_operator_failure: None,
            pending_post_model_switch: None,
            barrier: None,
            saw_dialog: false,
            staged_draft: None,
            late_dialog_watch: None,
            last_response: None,
            last_confirmed_choice: None,
            startup_offset: None,
            check_composer: false,
            check_composer_since: None,
            hook_len: None,
            awaiting_submit: None,
        }
    }
}

type ConfigureCheck = std::sync::Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync>;

/// How often one request may be typed again after something else interrupted it before Enter.
const MAX_STAGE_RETRIES: u8 = 3;

/// A command this binding typed into the composer and has not seen leave it. It outlives its
/// request, so a change that failed never leaves its command behind for the next action.
struct StagedDraft {
    command: String,
    /// Real keystrokes counted before the command was typed; a later one makes the text theirs.
    key_seq: Option<u64>,
    staged_at: Instant,
    /// Enter was handed to the terminal, so an unsent command can no longer be proved.
    submit_attempted: bool,
    /// Something other than the composer stopped the submit: type the command again later.
    retry: bool,
}

struct LateDialogWatch {
    root: String,
    command: String,
    hints: Vec<String>,
    submitted_key_seq: Option<u64>,
    check: ConfigureCheck,
    armed_at: Instant,
    attempted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActiveStep {
    Model,
    Effort,
}

struct Request {
    binding_id: String,
    id: u64,
    check: ConfigureCheck,
    root: String,
    model_id: String,
    resolved_model_id: Option<String>,
    confirmation_hints: Vec<String>,
    effort: Option<String>,
    step: ActiveStep,
    confirmed_model: Option<String>,
    requested_at: i64,
    after_offset: u64,
    evidence_after: i64,
    transcript_floor: Option<u64>,
    previous_model: Option<String>,
    sent_at: Option<i64>,
    step_sent_at: Option<i64>,
    submitted_key_seq: Option<u64>,
    confirmation_attempted_at: Option<Instant>,
    phase_started_at: Option<Instant>,
    unproved_wait_started_at: Option<Instant>,
    stage_guard: Option<ModelStageGuard>,
    stage_write_unsettled: bool,
    stage_retries: u8,
    last_pending_auth_check: Option<Instant>,
    picker_cancelled: bool,
    confirmed: Option<Value>,
    reason: Option<&'static str>,
}

impl SwitchControl {
    #[allow(clippy::too_many_arguments)]
    pub fn queue(
        &mut self,
        root: String,
        params: QueuedModelSwitchParams,
        catalog: &ModelCatalog,
        active_model_id: Option<&str>,
        active_choice_id: Option<&str>,
        floor: u64,
        transcript_floor: Option<u64>,
        check: ConfigureCheck,
    ) -> Result<bool, ContractError> {
        check().map_err(|reason| ContractError {
            code: codes::UNAUTHORIZED,
            message: reason.into(),
        })?;
        let now = nexus_common::now();
        let id = self
            .next_request_id
            .checked_add(1)
            .filter(|id| *id <= 9_007_199_254_740_991)
            .ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "model_request_id_exhausted".into(),
            })?;
        self.next_request_id = id;

        let Some(option) = catalog.find(&params.model_id) else {
            let mut rejected = json!({
                "bindingId": self.binding_id,
                "requestId": id,
                "modelId": params.model_id,
                "observedAt": now,
                "reason": "model_not_offered"
            });
            if let Some(effort) = params.effort {
                rejected["effort"] = effort.into();
            }
            self.rejected = Some(rejected);
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "model_not_offered".into(),
            });
        };
        if let Some(effort) = params.effort.as_deref() {
            if !option.efforts.iter().any(|offered| offered == effort) {
                self.rejected = Some(json!({
                    "bindingId": self.binding_id,
                    "requestId": id,
                    "modelId": params.model_id,
                    "effort": effort,
                    "observedAt": now,
                    "reason": "effort_not_offered"
                }));
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: "effort_not_offered".into(),
                });
            }
        }
        if self.barrier.is_some()
            || self.stage_write_unsettled()
            || matches!(self.reason(), Some(MANUAL | AWAITING_NATIVE))
        {
            let mut rejected = json!({
                "bindingId": self.binding_id,
                "requestId": id,
                "modelId": params.model_id,
                "observedAt": now,
                "reason": "model_switch_in_progress"
            });
            if let Some(effort) = params.effort {
                rejected["effort"] = effort.into();
            }
            self.rejected = Some(rejected);
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "model_switch_in_progress".into(),
            });
        }

        let current_model = active_model_id.map(str::to_owned).or_else(|| {
            self.last_response
                .as_ref()
                .filter(|(id, _)| *id == root)
                .map(|(_, model)| model.clone())
        });
        let model_matches_active = active_choice_id.is_some_and(|choice| choice == option.model_id)
            || current_model.as_deref().is_some_and(|active| {
                active == option.model_id
                    || option
                        .resolved_model_id
                        .as_deref()
                        .is_some_and(|resolved| resolved == active)
            });
        let effort_only = params.effort.is_some() && model_matches_active;
        let initial_step = if effort_only {
            ActiveStep::Effort
        } else {
            ActiveStep::Model
        };
        let initial_confirmed_model = effort_only.then(|| {
            current_model
                .clone()
                .or_else(|| option.resolved_model_id.clone())
                .unwrap_or_else(|| option.model_id.clone())
        });

        if let Some(r) = self.request.as_mut().filter(|r| {
            r.root == root
                && r.model_id == params.model_id
                && r.effort == params.effort
                && r.reason == Some(QUEUED)
                && r.sent_at.is_none()
                && !r.stage_write_unsettled
        }) {
            // Coalesce only an unwritten command. This caller receives a fresh
            // correlation id and authorization; an older receipt cannot own it.
            r.id = id;
            r.check = check;
            r.requested_at = now;
            r.after_offset = floor;
            r.evidence_after = now;
            r.transcript_floor = transcript_floor;
            r.previous_model = current_model;
            r.resolved_model_id = option.resolved_model_id.clone();
            r.confirmation_hints = option.confirmation_hints();
            r.step = initial_step;
            r.confirmed_model = initial_confirmed_model;
            r.phase_started_at = None;
            r.stage_guard = None;
            r.last_pending_auth_check = None;
            return Ok(false);
        }

        self.unconfirmed = None;
        self.not_sent = None;
        self.unreported_operator_failure = None;
        self.late_dialog_watch = None;
        self.request = Some(Request {
            binding_id: self.binding_id.clone(),
            id,
            check,
            previous_model: current_model,
            root,
            model_id: params.model_id,
            resolved_model_id: option.resolved_model_id.clone(),
            confirmation_hints: option.confirmation_hints(),
            effort: params.effort,
            step: initial_step,
            confirmed_model: initial_confirmed_model,
            requested_at: now,
            evidence_after: now,
            after_offset: floor,
            transcript_floor,
            sent_at: None,
            step_sent_at: None,
            submitted_key_seq: None,
            confirmation_attempted_at: None,
            phase_started_at: None,
            unproved_wait_started_at: None,
            stage_guard: None,
            stage_write_unsettled: false,
            stage_retries: 0,
            last_pending_auth_check: None,
            picker_cancelled: false,
            confirmed: None,
            reason: Some(QUEUED),
        });
        self.pending_fallback = None;
        Ok(true)
    }

    /// Called with the binding and input lane held immediately before each terminal step.
    pub fn check_authority(&mut self) -> bool {
        let Some(request) = &self.request else {
            return false;
        };
        if let Err(reason) = (request.check)() {
            self.rejected = Some(request.failure_fact(reason));
            self.request = None;
            // A successful Stage already wrote editable text. Keep prompts fenced until it
            // is taken back (bounded by COMPOSER_CHECK_WAIT); dropping a request must never
            // press Enter.
            if self.barrier.take().is_some() {
                self.arm_composer_check(Instant::now());
            }
            return false;
        }
        true
    }

    pub fn observe_hook(&mut self, record: &ClaudeHookRecord) {
        match record.kind.as_deref() {
            Some("SessionStart") => {
                self.startup_offset = Some(record.end_offset);
                self.awaiting_submit = None;
                self.staged_draft = None;
                if self
                    .last_confirmed_choice
                    .as_ref()
                    .is_some_and(|(root, _)| record.session_id.as_ref() != Some(root))
                {
                    self.last_confirmed_choice = None;
                }
                if self
                    .request
                    .as_ref()
                    .is_some_and(|r| record.session_id.as_ref() != Some(&r.root))
                {
                    self.clear_composer_check();
                    self.request = None;
                    self.barrier = None;
                    self.saw_dialog = false;
                }
                if self
                    .late_dialog_watch
                    .as_ref()
                    .is_some_and(|w| record.session_id.as_ref() != Some(&w.root))
                {
                    self.late_dialog_watch = None;
                }
            }
            Some("UserPromptSubmit") => {
                self.awaiting_submit = None;
                self.startup_offset = None;
                if record.prompt.as_deref().is_some_and(|text| {
                    let trimmed = text.trim_start();
                    !trimmed.starts_with("/model") && !trimmed.starts_with("/effort")
                }) && self
                    .late_dialog_watch
                    .as_ref()
                    .is_some_and(|w| record.session_id.as_ref() == Some(&w.root))
                {
                    self.late_dialog_watch = None;
                }
            }
            Some("PostModelSwitch") => {
                if self
                    .startup_offset
                    .is_some_and(|offset| record.end_offset > offset)
                {
                    self.startup_offset = Some(record.end_offset);
                }
                if self
                    .late_dialog_watch
                    .as_ref()
                    .is_some_and(|w| record.session_id.as_ref() == Some(&w.root))
                {
                    self.late_dialog_watch = None;
                }
                if let (Some(session_id), Some(fact)) =
                    (record.session_id.as_ref(), record.model_switch.as_ref())
                {
                    self.pending_post_model_switch = Some(PostModelSwitchObserved {
                        native_session_id: session_id.clone(),
                        requested: fact.requested.clone(),
                        resolved: fact.resolved.clone(),
                    });
                }
            }
            _ => {}
        }
        // Someone else's prompt says nothing about a command that is still in the composer.
        let typed_without_enter = self.typed_without_enter();
        let Some(r) = self.request.as_mut() else {
            return;
        };
        if record.end_offset <= r.after_offset || record.session_id.as_ref() != Some(&r.root) {
            return;
        }
        if !typed_without_enter
            && record.kind.as_deref() == Some("UserPromptSubmit")
            && record.prompt.as_deref().is_some_and(|text| {
                let trimmed = text.trim_start();
                !trimmed.starts_with("/model") && !trimmed.starts_with("/effort")
            })
        {
            self.barrier = None;
            if matches!(r.reason, Some(MANUAL | AWAITING_NATIVE)) {
                let reason = "terminal_input_resumed_without_confirmation";
                r.reason = Some(reason);
                self.unconfirmed = Some(r.failure_fact(reason));
                self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
                self.pending_fallback = Some(r.not_confirmed_outcome(reason, None));
            }
        }
        let Some(fact) = record.model_switch.as_ref() else {
            return;
        };
        let expected_barrier = format!("/model {}", fact.requested);
        if self.barrier.as_deref() == Some(expected_barrier.as_str()) {
            self.barrier = None;
        }
        let should_complete = r.confirmed.is_none()
            && r.step == ActiveStep::Model
            && (r.model_id == fact.requested || r.matches_observed_model(&fact.resolved))
            && r.reason != Some(QUEUED);
        if should_complete {
            self.complete_model_step(
                &fact.resolved,
                "claude.hook.PostModelSwitch",
                nexus_common::now(),
            );
        }
    }

    pub fn observe_response(
        &mut self,
        root: &str,
        model: &str,
        start_offset: Option<u64>,
        reported_at: Option<i64>,
    ) -> bool {
        self.last_response = Some((root.into(), model.into()));
        let Some(r) = self.request.as_ref() else {
            return false;
        };
        if r.root != root
            || r.confirmed.is_some()
            || r.step != ActiveStep::Model
            || r.reason == Some(QUEUED)
            || !r
                .transcript_floor
                .zip(start_offset)
                .is_some_and(|(floor, start)| start >= floor)
            || !reported_at.is_some_and(|at| at > r.evidence_after)
            || !r
                .previous_model
                .as_deref()
                .is_some_and(|prior| prior != model)
            || !r.matches_observed_model(model)
        {
            return false;
        }
        self.complete_model_step(model, "claude.transcript.assistant", nexus_common::now());
        true
    }

    /// Observe a fresh `statusline.json` sample for `root`. May confirm a pending `/model`
    /// change (when model changed from `previous_model`) or a pending `/effort` change.
    pub fn observe_statusline(
        &mut self,
        root: &str,
        model_id: Option<&str>,
        effort: Option<&str>,
        observed_at: i64,
    ) -> bool {
        let Some(r) = self.request.as_ref() else {
            return false;
        };
        if r.root != root
            || r.confirmed.is_some()
            || r.reason == Some(QUEUED)
            || r.step_sent_at.is_none()
            || observed_at <= r.evidence_after
        {
            return false;
        }
        match r.step {
            ActiveStep::Model => {
                let Some(model) = model_id else {
                    return false;
                };
                if !r.matches_observed_model(model)
                    || !r
                        .previous_model
                        .as_deref()
                        .is_some_and(|prior| prior != model)
                {
                    return false;
                }
                self.complete_model_step(model, super::statusline::SOURCE, observed_at);
                true
            }
            ActiveStep::Effort => {
                let (Some(target), Some(observed)) = (r.effort.as_deref(), effort) else {
                    return false;
                };
                if !observed.eq_ignore_ascii_case(target) {
                    return false;
                }
                if let Some(model) = model_id {
                    if let Some(req) = self.request.as_mut() {
                        if req.confirmed_model.is_none() {
                            req.confirmed_model = Some(model.to_owned());
                        }
                    }
                }
                self.complete_effort_step(super::statusline::SOURCE, observed_at);
                true
            }
        }
    }

    /// Observe Claude's `local_command` transcript output (e.g. `"Set effort level to high"`)
    /// as fallback confirmation for `/effort <level>` when `statusline.json` lags.
    ///
    /// When both `transcript_floor` and `record_offset` are known, the record's end offset must be
    /// strictly past the write floor (`offset > floor`). When offset proof is unavailable, a
    /// positive timestamp at or after `evidence_after` is required; untimestamped backlog records
    /// without offset proof are never accepted.
    pub fn observe_effort_command_output(
        &mut self,
        root: &str,
        output: &str,
        observed_at: Option<i64>,
        record_offset: Option<u64>,
    ) -> bool {
        let Some(observed_effort) = parse_effort_command_output(output) else {
            return false;
        };
        let Some(r) = self.request.as_ref() else {
            return false;
        };
        if r.root != root
            || r.confirmed.is_some()
            || r.step != ActiveStep::Effort
            || r.reason == Some(QUEUED)
            || r.step_sent_at.is_none()
            || observed_at.is_some_and(|at| at < r.evidence_after)
        {
            return false;
        }
        let has_offset_proof = match (r.transcript_floor, record_offset) {
            (Some(floor), Some(offset)) => {
                if offset <= floor {
                    return false;
                }
                true
            }
            _ => false,
        };
        if !has_offset_proof && !observed_at.is_some_and(|at| at >= r.evidence_after) {
            return false;
        }
        if !r
            .effort
            .as_deref()
            .is_some_and(|target| observed_effort.eq_ignore_ascii_case(target))
        {
            return false;
        }
        self.complete_effort_step(
            "claude.transcript.local_command",
            observed_at.unwrap_or_else(nexus_common::now),
        );
        true
    }

    fn arm_composer_check(&mut self, now: Instant) {
        self.check_composer = true;
        self.check_composer_since.get_or_insert(now);
    }

    fn clear_composer_check(&mut self) {
        self.check_composer = false;
        self.check_composer_since = None;
    }

    /// Returns `true` while a post-switch composer check is still within its bounded lifetime.
    /// Once `COMPOSER_CHECK_WAIT` elapses, returns `false` so delivery is never held forever.
    pub fn composer_check_active(&self, now: Instant) -> bool {
        if !self.check_composer {
            return false;
        }
        self.check_composer_since
            .is_none_or(|since| now.saturating_duration_since(since) < COMPOSER_CHECK_WAIT)
    }

    /// Expire an armed `check_composer` fence once `HOLD_TIMEOUT` (8s) has elapsed.
    /// Returns `true` if the fence was cleared.
    pub fn expire_composer_check_if_due(&mut self, now: Instant) -> bool {
        if !self.check_composer {
            self.check_composer_since = None;
            return false;
        }
        let since = *self.check_composer_since.get_or_insert(now);
        if now.saturating_duration_since(since) >= COMPOSER_CHECK_WAIT {
            self.clear_composer_check();
            return true;
        }
        false
    }

    fn arm_late_dialog_watch_from_request(r: &Request, now: Instant) -> Option<LateDialogWatch> {
        if r.step_sent_at.is_none() {
            return None;
        }
        let command = r.current_command()?;
        Some(LateDialogWatch {
            root: r.root.clone(),
            command,
            hints: r.current_hints(),
            submitted_key_seq: r.submitted_key_seq,
            check: std::sync::Arc::clone(&r.check),
            armed_at: now,
            attempted: false,
        })
    }

    pub fn has_active_late_dialog_watch(&self, now: Instant) -> bool {
        self.late_dialog_watch.as_ref().is_some_and(|w| {
            !w.attempted && now.saturating_duration_since(w.armed_at) < LATE_DIALOG_WATCH_WINDOW
        })
    }

    pub fn expire_late_dialog_watch_if_due(&mut self, now: Instant) -> bool {
        let expired = self.late_dialog_watch.as_ref().is_some_and(|w| {
            w.attempted || now.saturating_duration_since(w.armed_at) >= LATE_DIALOG_WATCH_WINDOW
        });
        if expired {
            self.late_dialog_watch = None;
        }
        expired
    }

    /// Return `(command, hints, submitted_key_seq, authorized)` for a non-blocking late
    /// dialog cleanup watch armed after a submitted switch expired at `HOLD_TIMEOUT`.
    pub fn late_dialog_command(
        &self,
        root: &str,
        now: Instant,
    ) -> Option<(String, Vec<String>, Option<u64>, bool)> {
        let w = self.late_dialog_watch.as_ref()?;
        if w.root != root
            || w.attempted
            || now.saturating_duration_since(w.armed_at) >= LATE_DIALOG_WATCH_WINDOW
        {
            return None;
        }
        Some((
            w.command.clone(),
            w.hints.clone(),
            w.submitted_key_seq,
            (w.check)().is_ok(),
        ))
    }

    /// Claim the one-shot late-dialog cleanup write before sending Enter or Esc.
    pub fn claim_late_dialog_cleanup(&mut self) -> bool {
        let Some(w) = self.late_dialog_watch.as_mut() else {
            return false;
        };
        if w.attempted {
            return false;
        }
        w.attempted = true;
        true
    }

    /// Settle an active switch after cancelling a mismatched confirmation dialog with Esc.
    pub fn mark_confirmation_canceled(&mut self) {
        self.saw_dialog = false;
        self.barrier = None;
        self.late_dialog_watch = None;
        self.clear_composer_check();
        if let Some(r) = self.request.as_mut() {
            let reason = "model_switch_confirmation_mismatch";
            r.reason = Some(reason);
            r.stage_write_unsettled = false;
            self.unconfirmed = Some(r.failure_fact(reason));
            self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
            self.pending_fallback = Some(r.not_confirmed_outcome(reason, None));
        }
    }

    /// Unified 8-second expiry for any holding state (`check_composer`, `MANUAL`, or
    /// `AWAITING_NATIVE`). On expiry, clears pending state completely (`barrier`, `saw_dialog`,
    /// `check_composer`), records a visible `unconfirmed` outcome + `ModelSwitchNotConfirmed`
    /// fallback, and releases the delivery queue so later messages never trip over stale state.
    pub fn expire_holding_state_if_due(&mut self, now: Instant) -> bool {
        let mut changed = self.expire_composer_check_if_due(now);
        let expired = self.request.as_ref().is_some_and(|r| {
            matches!(r.reason, Some(MANUAL | AWAITING_NATIVE))
                && r.phase_started_at
                    .is_some_and(|at| now.saturating_duration_since(at) >= HOLD_TIMEOUT)
        });
        if expired && self.typed_without_enter() {
            self.saw_dialog = false;
            self.barrier = None;
            self.settle_not_sent(ModelStageGuard::ComposerUnavailable);
            return true;
        }
        if expired {
            if let Some(r) = self.request.as_mut() {
                let reason = if r.reason == Some(MANUAL) {
                    "model_switch_confirmation_timeout"
                } else {
                    "native_model_record_not_observed"
                };
                self.late_dialog_watch = Self::arm_late_dialog_watch_from_request(r, now);
                self.saw_dialog = false;
                self.barrier = None;
                r.reason = Some(reason);
                r.stage_write_unsettled = false;
                self.unconfirmed = Some(r.failure_fact(reason));
                self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
                self.pending_fallback = Some(r.not_confirmed_outcome(reason, None));
                self.clear_composer_check();
                changed = true;
            }
        }
        changed
    }

    /// The current step's command is typed into the composer and Enter was never pressed.
    fn typed_without_enter(&self) -> bool {
        self.staged_draft.as_ref().is_some_and(|draft| {
            !draft.submit_attempted
                && self
                    .request
                    .as_ref()
                    .is_some_and(|r| r.current_command().as_deref() == Some(draft.command.as_str()))
        })
    }

    fn complete_model_step(&mut self, resolved_model: &str, source: &str, at: i64) {
        let Some(r) = self.request.as_mut() else {
            return;
        };
        r.confirmed_model = Some(resolved_model.to_owned());
        self.last_confirmed_choice = Some((r.root.clone(), r.model_id.clone()));
        self.unconfirmed = None;
        self.unreported_operator_failure = None;
        self.barrier = None;
        self.saw_dialog = false;
        self.late_dialog_watch = None;
        if r.effort.is_some() {
            r.step = ActiveStep::Effort;
            r.reason = Some(QUEUED);
            r.step_sent_at = None;
            r.submitted_key_seq = None;
            r.confirmation_attempted_at = None;
            r.phase_started_at = None;
            r.stage_guard = None;
            r.last_pending_auth_check = None;
            r.picker_cancelled = false;
            r.evidence_after = at.max(nexus_common::now());
        } else {
            r.confirm(resolved_model, source, at);
            self.pending_fallback = None;
        }
        self.arm_composer_check(Instant::now());
    }

    fn complete_effort_step(&mut self, source: &str, at: i64) {
        let Some(r) = self.request.as_mut() else {
            return;
        };
        let model = r
            .confirmed_model
            .clone()
            .or_else(|| r.resolved_model_id.clone())
            .unwrap_or_else(|| r.model_id.clone());
        self.last_confirmed_choice = Some((r.root.clone(), r.model_id.clone()));
        self.unconfirmed = None;
        self.unreported_operator_failure = None;
        self.pending_fallback = None;
        self.barrier = None;
        self.saw_dialog = false;
        self.late_dialog_watch = None;
        r.confirm(&model, source, at);
        self.arm_composer_check(Instant::now());
    }

    /// Drain the pending not-confirmed switch outcome once so the daemon can invoke
    /// the proxy fallback (`proxy_control::claude_route`).
    pub fn take_not_confirmed_fallback(&mut self) -> Option<ModelSwitchNotConfirmed> {
        self.pending_fallback.take()
    }

    /// Consume any one-shot switch failure notice before delivering the operator's next message.
    pub fn take_unreported_operator_failure(&mut self) -> Option<String> {
        self.unreported_operator_failure.take()
    }

    /// Drain the most recent native `PostModelSwitch` observation (from either a queued or
    /// manual terminal `/model` command) so the daemon can clear any active proxy override.
    pub fn take_post_model_switch_observed(&mut self) -> Option<PostModelSwitchObserved> {
        self.pending_post_model_switch.take()
    }

    pub fn last_confirmed_choice(&self, root: &str) -> Option<&str> {
        self.last_confirmed_choice
            .as_ref()
            .filter(|(r, _)| r == root)
            .map(|(_, choice)| choice.as_str())
    }

    /// Return `(request_id, requested_model_id, effort)` when the active request for `root` is confirmed.
    pub fn confirmed_selection(&self, root: &str) -> Option<(u64, String, Option<String>)> {
        let r = self.request.as_ref()?;
        (r.root == root && r.confirmed.is_some())
            .then(|| (r.id, r.model_id.clone(), r.effort.clone()))
    }

    pub fn queued_command(&self) -> Option<String> {
        let r = self.request.as_ref()?;
        (r.reason == Some(QUEUED))
            .then(|| r.current_command())
            .flatten()
    }

    pub fn reason(&self) -> Option<&'static str> {
        let reason = self.request.as_ref()?.reason;
        if reason == Some(QUEUED) && self.barrier.is_some() {
            Some(MANUAL)
        } else {
            reason
        }
    }
    pub fn blocks_prompt(&self) -> bool {
        matches!(self.reason(), Some(MANUAL | QUEUED | AWAITING_NATIVE))
    }
    /// Whether the currently active slash-command step (`/model` or `/effort`) has been submitted.
    pub fn sent(&self) -> bool {
        self.request
            .as_ref()
            .is_some_and(|r| r.step_sent_at.is_some())
    }
    pub fn blocked_by_old_command(&self) -> bool {
        self.barrier.is_some()
    }

    pub fn stage_guard(&self) -> Option<ModelStageGuard> {
        self.request.as_ref()?.stage_guard
    }

    /// Called only while the input lane is owned, before any pending stage
    /// write. Stable guards must not keep revoked authority indefinitely.
    pub fn waiting_authorized(&mut self, guard: ModelStageGuard, now: Instant) -> bool {
        let Some(r) = self.request.as_mut().filter(|r| r.reason == Some(QUEUED)) else {
            return false;
        };
        if r.stage_guard == Some(guard)
            && r.last_pending_auth_check
                .is_some_and(|at| now.saturating_duration_since(at) < PENDING_AUTH_RECHECK)
        {
            return true;
        }
        r.last_pending_auth_check = Some(now);
        self.check_authority()
    }

    /// Once Stage has been handed to the terminal, no pre-send snapshot can
    /// certify that it wrote zero bytes, even if the await is canceled.
    pub fn stage_write_enqueued(&mut self) {
        if let Some(r) = &mut self.request {
            r.stage_guard = None;
            r.stage_write_unsettled = true;
        }
    }

    /// Remember the exact text a Stage write puts into the composer.
    pub fn draft_staged(&mut self, command: &str, key_seq: Option<u64>) {
        self.staged_draft = Some(StagedDraft {
            command: command.to_owned(),
            key_seq,
            staged_at: Instant::now(),
            submit_attempted: false,
            retry: true,
        });
    }

    pub fn submit_enqueued(&mut self) {
        if let Some(draft) = &mut self.staged_draft {
            draft.submit_attempted = true;
        }
    }

    /// The terminal host refused Enter without writing it.
    pub fn submit_rejected_before_bytes(&mut self) {
        if let Some(draft) = &mut self.staged_draft {
            draft.submit_attempted = false;
        }
    }

    /// The composer never showed the command as typed: typing it again would end the same way.
    pub fn submit_exhausted(&mut self) {
        if let Some(draft) = &mut self.staged_draft {
            draft.retry = false;
        }
    }

    /// The typed command that must still be taken back out of the composer. Keystrokes since
    /// then make the text the operator's own, which is never touched.
    pub fn staged_draft(&mut self, key_seq: Option<u64>, now: Instant) -> Option<String> {
        let draft = self.staged_draft.as_ref()?;
        if draft.key_seq != key_seq
            || now.saturating_duration_since(draft.staged_at) >= LATE_DIALOG_WATCH_WINDOW
        {
            self.staged_draft = None;
            return None;
        }
        Some(draft.command.clone())
    }

    pub fn has_staged_draft(&self) -> bool {
        self.staged_draft.is_some()
    }

    /// The typed command was taken back out of the composer. Without an Enter this proves that
    /// it had no effect, so an interrupted change goes back to waiting and any other one ends.
    pub fn draft_retracted(&mut self) {
        let Some(draft) = self.staged_draft.take() else {
            return;
        };
        self.barrier = None;
        self.saw_dialog = false;
        let Some(r) = self.request.as_mut().filter(|r| {
            r.step_sent_at.is_none()
                && matches!(r.reason, Some(MANUAL | QUEUED))
                && r.current_command().as_deref() == Some(draft.command.as_str())
        }) else {
            return;
        };
        r.stage_write_unsettled = false;
        if draft.submit_attempted {
            let reason = "native_model_record_not_observed";
            r.reason = Some(reason);
            self.unconfirmed = Some(r.failure_fact(reason));
            self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
            self.pending_fallback = Some(r.not_confirmed_outcome(reason, None));
            self.clear_composer_check();
        } else if draft.retry && r.stage_retries < MAX_STAGE_RETRIES {
            r.stage_retries += 1;
            r.reason = Some(QUEUED);
            r.stage_guard = None;
            r.phase_started_at = None;
            r.last_pending_auth_check = None;
        } else {
            self.settle_not_sent(ModelStageGuard::ComposerUnavailable);
        }
    }

    /// End the current request with proof that its command never ran.
    fn settle_not_sent(&mut self, guard: ModelStageGuard) {
        let Some(r) = self.request.as_mut() else {
            return;
        };
        let reason = "model_command_not_sent";
        r.reason = Some(reason);
        r.stage_guard = Some(guard);
        r.stage_write_unsettled = false;
        let mut fact = r.failure_fact(reason);
        fact["stageGuard"] = guard.as_str().into();
        if r.sent_at.is_some() {
            // A prior model step may already have applied before the effort
            // step got blocked. The complete selection is not safe to replay.
            self.unconfirmed = Some(fact);
        } else {
            self.not_sent = Some(fact);
        }
        self.unreported_operator_failure = Some(format_operator_switch_failure(r, guard.as_str()));
        self.pending_fallback = Some(r.not_confirmed_outcome(reason, Some(guard.as_str())));
        self.clear_composer_check();
    }

    pub fn stage_write_unsettled(&self) -> bool {
        self.request
            .as_ref()
            .is_some_and(|r| r.stage_write_unsettled)
    }

    pub fn stage_write_rejected_before_bytes(&mut self) {
        self.staged_draft = None;
        if let Some(r) = &mut self.request {
            r.stage_write_unsettled = false;
        }
    }

    /// Called only by explicit Stop with current native proof checked under the input lane.
    pub fn retire_unwritten_for_stop(&mut self, current_guard: ModelStageGuard) -> bool {
        if !current_guard.is_unproved_native_boundary()
            || self.barrier.is_some()
            || self.check_composer
        {
            return false;
        }
        let Some(r) = self.request.as_mut().filter(|r| {
            r.reason == Some(QUEUED)
                && r.sent_at.is_none()
                && !r.stage_write_unsettled
                && r.stage_guard
                    .is_some_and(ModelStageGuard::is_unproved_native_boundary)
        }) else {
            return false;
        };
        r.reason = Some("model_command_not_sent");
        r.stage_guard = Some(current_guard);
        let mut fact = r.failure_fact("model_command_not_sent");
        fact["stageGuard"] = json!(current_guard.as_str());
        fact["disposition"] = "canceled_for_explicit_stop".into();
        self.not_sent = Some(fact);
        true
    }

    /// Bound every holding `QUEUED` wait to `HOLD_TIMEOUT` (8s):
    /// - Composer/write-fence waits spend `STAGE_WAIT` (8s).
    /// - Unproved native boundaries (`TurnUnknown`, `HookUnobserved`, `HookAdvanced`,
    ///   `TurnAmbiguous`, `AwaitingSubmit`, `InputLaneBusy`) spend `QUEUED_UNPROVED_STAGE_WAIT` (8s).
    /// - `TurnOpen` and `TurnJoined` hold nothing (bus delivery proceeds mid-turn), so a switch
    ///   merely waiting for an active turn to finish may keep waiting until idle.
    pub fn wait_for_stage(&mut self, guard: ModelStageGuard, now: Instant) -> bool {
        let Some(r) = self.request.as_mut().filter(|r| r.reason == Some(QUEUED)) else {
            return false;
        };
        r.stage_guard = Some(guard);
        let timed_out = if guard.waiting_for_composer() {
            r.unproved_wait_started_at = None;
            now.saturating_duration_since(*r.phase_started_at.get_or_insert(now)) >= STAGE_WAIT
        } else if matches!(
            guard,
            ModelStageGuard::TurnOpen | ModelStageGuard::TurnJoined
        ) {
            r.phase_started_at = None;
            r.unproved_wait_started_at = None;
            false
        } else {
            r.phase_started_at = None;
            let unproved_since = *r.unproved_wait_started_at.get_or_insert(now);
            now.saturating_duration_since(unproved_since) >= QUEUED_UNPROVED_STAGE_WAIT
        };
        if !timed_out {
            return true;
        }
        self.settle_not_sent(guard);
        false
    }

    pub fn terminal_surface(&mut self, surface: super::model_catalog::CommandSurface) -> bool {
        self.terminal_surface_at(surface, Instant::now())
    }

    pub fn terminal_surface_at(
        &mut self,
        surface: super::model_catalog::CommandSurface,
        now: Instant,
    ) -> bool {
        use super::model_catalog::CommandSurface::*;
        let previous_reason = self.reason();
        if self.typed_without_enter() && self.expire_holding_state_if_due(now) {
            return self.reason() != previous_reason;
        }
        if surface == EmptyComposer {
            self.clear_composer_check();
        } else {
            self.expire_composer_check_if_due(now);
        }
        let Some(r) = self
            .request
            .as_mut()
            .filter(|r| matches!(r.reason, Some(MANUAL | AWAITING_NATIVE)))
        else {
            return false;
        };
        if matches!(surface, Confirmation | ModelPicker) {
            self.saw_dialog = true;
            r.reason = Some(MANUAL);
        }
        let expired = r
            .phase_started_at
            .is_some_and(|at| now.saturating_duration_since(at) >= NATIVE_RECORD_WAIT);
        let waiting_for_hook = r
            .confirmation_attempted_at
            .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_secs(5));
        let reason = if surface == EmptyComposer && r.picker_cancelled {
            Some("native_model_picker_canceled")
        } else if surface == EmptyComposer && self.saw_dialog && !waiting_for_hook {
            Some("terminal_confirmation_closed_without_native_evidence")
        } else if expired {
            Some(match surface {
                Other => "terminal_surface_unverifiable",
                Confirmation | ModelPicker => "model_switch_confirmation_timeout",
                EmptyComposer => "native_model_record_not_observed",
            })
        } else {
            None
        };
        if let Some(reason) = reason {
            if expired && !(r.picker_cancelled && surface == EmptyComposer) {
                self.late_dialog_watch = Self::arm_late_dialog_watch_from_request(r, now);
            }
            self.saw_dialog = false;
            self.barrier = None;
            r.reason = Some(reason);
            r.stage_write_unsettled = false;
            if r.picker_cancelled && surface == EmptyComposer {
                self.rejected = Some(r.failure_fact(reason));
                self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
            } else {
                self.unconfirmed = Some(r.failure_fact(reason));
                self.unreported_operator_failure = Some(format_operator_switch_failure(r, reason));
                self.pending_fallback = Some(r.not_confirmed_outcome(reason, None));
            }
            self.clear_composer_check();
        }
        self.reason() != previous_reason
    }
    pub fn manual(&mut self) {
        if let Some(r) = &mut self.request {
            r.reason = Some(MANUAL);
            r.stage_guard = None;
            r.stage_write_unsettled = false;
        }
    }
    pub fn staged(&mut self) {
        self.barrier = self.request.as_mut().and_then(|r| {
            r.phase_started_at = Some(Instant::now());
            r.current_command()
        });
        self.saw_dialog = false;
    }
    pub fn observation_floor(&mut self, hook_floor: u64, transcript_floor: Option<u64>) {
        if let Some(r) = &mut self.request {
            r.after_offset = hook_floor;
            r.evidence_after = nexus_common::now();
            r.transcript_floor = transcript_floor;
            if r.step == ActiveStep::Model {
                if let Some((_, model)) =
                    self.last_response.as_ref().filter(|(id, _)| id == &r.root)
                {
                    if r.previous_model.is_none() {
                        r.previous_model = Some(model.clone());
                    }
                }
            }
        }
    }
    pub fn sent_once(&mut self, floor: u64) {
        self.staged_draft = None;
        if let Some(r) = &mut self.request {
            let now = nexus_common::now();
            r.sent_at = Some(now);
            r.step_sent_at = Some(now);
            r.after_offset = floor;
            r.evidence_after = now;
            r.phase_started_at = Some(Instant::now());
            r.reason = Some(AWAITING_NATIVE);
            r.stage_guard = None;
        }
    }
    /// Claude can answer before the terminal reports Enter as written, so its answer counts from
    /// just before Enter was handed over.
    pub fn submitted_at(&mut self, before_enter: i64) {
        if let Some(r) = &mut self.request {
            r.evidence_after = before_enter;
        }
    }
    pub fn record_submission_key_seq(&mut self, key_seq: Option<u64>) {
        if let Some(request) = &mut self.request {
            request.submitted_key_seq = key_seq;
        }
    }

    pub fn confirmation_command(&self, root: &str) -> Option<(String, u64)> {
        let request = self.request.as_ref()?;
        let command = request.current_command()?;
        if request.root != root
            || request.step_sent_at.is_none()
            || !matches!(request.reason, Some(MANUAL | AWAITING_NATIVE))
            || request.confirmation_attempted_at.is_some()
            || self.barrier.as_deref() != Some(command.as_str())
        {
            return None;
        }
        Some((command, request.submitted_key_seq?))
    }

    pub fn confirmation_hints(&self) -> Vec<String> {
        self.request
            .as_ref()
            .map(Request::current_hints)
            .unwrap_or_default()
    }

    /// Claim before attempting the write. A write error is not evidence that
    /// the terminal received zero bytes.
    pub fn claim_confirmation(&mut self) -> bool {
        if !self.check_authority() {
            return false;
        }
        let request = self.request.as_mut().expect("authority checked");
        if request.confirmation_attempted_at.is_some() {
            return false;
        }
        request.confirmation_attempted_at = Some(Instant::now());
        true
    }

    pub fn mark_picker_cancelled(&mut self) {
        if let Some(request) = &mut self.request {
            request.picker_cancelled = true;
        }
    }

    pub fn json(&self) -> Value {
        let r = self.request.as_ref();
        let fact = |r: &Request, at| {
            let mut v = json!({
                "bindingId": r.binding_id,
                "requestId": r.id,
                "modelId": r.model_id,
                "observedAt": at
            });
            if let Some(effort) = &r.effort {
                v["effort"] = json!(effort);
            }
            v
        };
        json!({
            "bindingId": self.binding_id,
            "requested": r.map(|r| fact(r, r.requested_at)),
            "sent": r.and_then(|r| r.sent_at.map(|at| fact(r, at))),
            "confirmed": r.and_then(|r| r.confirmed.as_ref()),
            "rejected": self.rejected,
            "notSent": self.not_sent,
            "unconfirmed": self.unconfirmed,
            "stageGuard": self.stage_guard().map(ModelStageGuard::as_str),
            "reason": match (self.reason(), self.stage_guard()) {
                (Some(QUEUED), Some(guard)) => Some(guard.wait_reason()),
                (reason, _) => reason,
            },
            "globalDefaultRisk": true
        })
    }
}

impl Request {
    fn current_command(&self) -> Option<String> {
        match self.step {
            ActiveStep::Model => Some(format!("/model {}", self.model_id)),
            ActiveStep::Effort => self
                .effort
                .as_ref()
                .map(|effort| format!("/effort {effort}")),
        }
    }

    fn current_hints(&self) -> Vec<String> {
        match self.step {
            ActiveStep::Model => self.confirmation_hints.clone(),
            ActiveStep::Effort => Vec::new(),
        }
    }

    fn matches_observed_model(&self, model: &str) -> bool {
        model == self.model_id
            || self.resolved_model_id.as_deref() == Some(model)
            || model
                .strip_prefix("claude-")
                .and_then(|id| id.strip_prefix(&self.model_id))
                .is_some_and(|tail| tail.starts_with('-') || tail.is_empty())
    }

    fn failure_fact(&self, reason: &str) -> Value {
        let mut fact = json!({
            "bindingId": self.binding_id,
            "requestId": self.id,
            "modelId": self.model_id,
            "observedAt": nexus_common::now(),
            "reason": reason
        });
        if let Some(effort) = &self.effort {
            fact["effort"] = json!(effort);
        }
        fact
    }

    fn not_confirmed_outcome(
        &self,
        reason: &'static str,
        stage_guard: Option<&'static str>,
    ) -> ModelSwitchNotConfirmed {
        ModelSwitchNotConfirmed {
            binding_id: self.binding_id.clone(),
            request_id: self.id,
            native_session_id: self.root.clone(),
            requested_model: self.model_id.clone(),
            resolved_model_id: self.resolved_model_id.clone(),
            confirmed_model: self.confirmed_model.clone(),
            requested_effort: self.effort.clone(),
            reason,
            stage_guard,
        }
    }

    fn confirm(&mut self, model: &str, source: &str, at: i64) {
        let mut fact = json!({
            "bindingId": self.binding_id,
            "requestId": self.id,
            "modelId": model,
            "requestedModelId": self.model_id,
            "source": source,
            "nativeSessionId": self.root,
            "observedAt": at
        });
        if let Some(effort) = &self.effort {
            fact["effort"] = json!(effort);
        }
        self.confirmed = Some(fact);
        self.reason = None;
    }
}

pub(crate) fn parse_effort_command_output(output: &str) -> Option<&str> {
    const PREFIXES: &[&str] = &[
        "set effort level to ",
        "effort level is already ",
        "kept effort level at ",
    ];
    for line in output.lines() {
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        for prefix in PREFIXES {
            if lower.starts_with(prefix) {
                let rest = trimmed.get(prefix.len()..)?.trim_start();
                let token = rest
                    .split_whitespace()
                    .next()?
                    .trim_end_matches(|c: char| matches!(c, '.' | '!' | ',' | ':' | ';'));
                if is_valid_token(token) {
                    return Some(token);
                }
            }
        }
    }
    None
}

fn format_operator_switch_failure(r: &Request, reason: &str) -> String {
    let change = match (r.step, r.effort.as_deref()) {
        (ActiveStep::Effort, Some(effort)) => format!("effort change to {effort}"),
        (_, Some(effort)) => format!("model switch to {} (effort {effort})", r.model_id),
        (_, None) => format!("model switch to {}", r.model_id),
    };
    format!("{change} did not apply ({reason}); the message was not sent")
}

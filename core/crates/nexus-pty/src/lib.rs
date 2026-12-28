//! Daemon-owned native-harness supervision for interactive native-TUI harnesses.
//!
//! Production headed sessions run inside per-agent `nexus mux-host` processes via [`MuxHarness`]
//! (`alacritty_terminal` canonical VT grid + bounded scrollback + soft-wrap reflow + seamless
//! daemon-restart adoption). [`PtySession`] remains available as an in-process PTY primitive for
//! offline unit/integration fixtures.
//!
//! See `docs/adding-a-harness.md` for headed runtime integration guidance.
pub mod bus_paste;
pub mod command;
#[cfg(any(windows, test))]
mod conpty;
pub mod content;
pub mod mux_backend;
pub mod screen_model;
pub mod screen_text;
mod session;
pub mod subagent_view;
pub mod systemd_scope;
mod tmux;
#[cfg(any(windows, test))]
pub use conpty::ConPtyBackend;
pub use mux_backend::MuxHarness;
pub use nexus_contracts::{InputHealth, PromptReadiness};
pub use nexus_harness_claude::native::model_catalog::{
    command_surface, command_surface_with_draft, CommandSurface, SlashCommandStep,
};
#[doc(hidden)]
pub use screen_model::ReaderPauseGate;
pub use screen_model::{
    InputFrame, PreEnterPasteGuard, PreEnterPasteState, RepaintWitness, ScreenModelBackend,
    DEFAULT_UNATTACHED_PTY_COLS, DEFAULT_UNATTACHED_PTY_ROWS,
};
pub use session::{PtyError, PtySession};
pub use subagent_view::{SubagentExitKey, TerminalViewState};
pub use tmux::{
    codex_prompt_rendered, detect_codex_quota_screen, detect_codex_setup_screen,
    detect_opencode_quota_screen, extract_quota_reset_hint, ComposerDraftState, ComposerInk,
    QuotaScreenHit, TuiSubmitStrategy,
};

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, mpsc};

/// Structured outcome returned by [`HarnessInput::stop_active_turn_with_outcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadedStopOutcome {
    /// Harness hooks/transcript confirmed the turn ended.
    Stopped { evidence: String },
    /// Harness was already verified idle; no interrupt key needed.
    AlreadyIdle,
    /// Interrupt key was sent (harnesses without bounded stop proof, or unknown state).
    Sent,
}

/// Structured outcome returned by [`HarnessInput::compact_with_instructions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadedCompactOutcome {
    /// Compaction completed and was confirmed by the harness's own hooks/transcript.
    Compacted { evidence: String },
    /// Compaction started (hook confirmed) or was submitted on a harness without hook proof.
    Started { evidence: String },
    /// Command was written, but no hook/transcript sign arrived within the bounded window.
    Unknown { reason: String },
}

/// Shared notice state for the terminal driver and its attached viewers.
pub struct WaitingDeliveryNotice {
    state: Mutex<WaitingDeliveryNoticeState>,
    events: broadcast::Sender<Option<String>>,
}

#[derive(Default)]
struct WaitingDeliveryNoticeState {
    composer: Option<String>,
    waiting_on_question: bool,
    waiting_for_setup: bool,
}

impl WaitingDeliveryNoticeState {
    fn visible(&self) -> Option<&str> {
        if self.waiting_for_setup {
            Some("bus message waiting: waiting for setup")
        } else if self.waiting_on_question {
            Some("bus message waiting: waiting on a question")
        } else {
            self.composer.as_deref()
        }
    }
}

impl Default for WaitingDeliveryNotice {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            events: broadcast::channel(32).0,
        }
    }
}

impl WaitingDeliveryNotice {
    fn current(&self) -> Option<String> {
        self.state.lock().unwrap().visible().map(str::to_owned)
    }

    fn update(&self, update: impl FnOnce(&mut WaitingDeliveryNoticeState)) {
        let mut state = self.state.lock().unwrap();
        let previous = state.visible().map(str::to_owned);
        update(&mut state);
        if state.visible() != previous.as_deref() {
            let _ = self.events.send(state.visible().map(str::to_owned));
        }
    }

    fn set_composer(&self, notice: Option<String>) {
        self.update(|state| state.composer = notice);
    }

    fn set_waiting_on_question(&self, waiting: bool) {
        self.update(|state| state.waiting_on_question = waiting);
    }

    fn is_waiting_for_setup(&self) -> bool {
        self.state.lock().unwrap().waiting_for_setup
    }

    fn set_waiting_for_setup(&self, waiting: bool) {
        self.update(|state| {
            state.waiting_for_setup = waiting;
            if !waiting
                && state
                    .composer
                    .as_deref()
                    .is_some_and(|m| m.starts_with("operator action required:"))
            {
                state.composer = None;
            }
        });
    }
}

/// Monotonic quiet window required after the last attached human keystroke on a daemon-owned PTY
/// before headed delivery may snapshot, clear, deliver, and restore a readable composer draft.
pub const HUMAN_TYPING_QUIET_WINDOW: Duration = Duration::from_secs(5);

/// Structured error prefix returned ONLY for pre-entry headed holds where NO Enter (`\r`)
/// was transmitted for the bus turn (active human typing `< 5s`, uncertain/unreadable composer,
/// or pre-paste human-keystroke abort). Post-submit errors MUST NEVER use this prefix.
pub const HEADED_PRE_ENTRY_DEFERRED_PREFIX: &str = "headed_pre_entry_deferred:";

/// Format a strictly pre-entry deferred error so transport/dispatch keeps the message pending
/// and retries without settling as a terminal delivery failure.
pub fn headed_pre_entry_deferred_error(reason: impl std::fmt::Display) -> String {
    format!("{HEADED_PRE_ENTRY_DEFERRED_PREFIX} bus message waiting: {reason}")
}

/// Extract the waiting reason if `error` represents a strictly pre-entry headed hold.
pub fn parse_headed_pre_entry_deferred(error: &str) -> Option<&str> {
    error
        .strip_prefix(HEADED_PRE_ENTRY_DEFERRED_PREFIX)
        .map(str::trim)
}

/// Hold reason while the harness UI asks a question or permission (or an interactive `/model`
/// confirmation dialog): nothing is written, and delivery resumes once it settles.
pub const WAITING_ON_A_QUESTION: &str = "waiting on a question";

/// Hold reason while the harness UI shows an interactive onboarding, sign-in, OAuth, or
/// workspace-trust setup screen: nothing is written, and delivery resumes once setup clears.
pub const WAITING_FOR_SETUP: &str = "waiting for setup";

/// Structured error prefix for a delivery whose outcome is unknown after an Enter was sent (or
/// after a write that may have been partial). Never retried automatically and never a permanent
/// lane failure: dispatch settles it as `delivery_outcome_unknown`.
pub const HEADED_DELIVERY_UNCERTAIN_PREFIX: &str = "headed_delivery_uncertain:";

/// Format an uncertain-outcome headed delivery error.
pub fn headed_delivery_uncertain_error(reason: impl std::fmt::Display) -> String {
    format!("{HEADED_DELIVERY_UNCERTAIN_PREFIX} {reason}")
}

/// Extract the reason if `error` is an uncertain-outcome headed delivery.
pub fn parse_headed_delivery_uncertain(error: &str) -> Option<&str> {
    error
        .strip_prefix(HEADED_DELIVERY_UNCERTAIN_PREFIX)
        .map(str::trim)
}

/// Structured error prefix for a delivery that ended with nothing written and must not be
/// retried by itself: the caller gets the reason and decides.
pub const HEADED_NOT_SENT_PREFIX: &str = "headed_not_sent:";

/// Format a final "nothing was sent" headed delivery error.
pub fn headed_not_sent_error(reason: impl std::fmt::Display) -> String {
    format!("{HEADED_NOT_SENT_PREFIX} {reason}")
}

/// Extract the reason if `error` proves that nothing was sent and the delivery is over.
pub fn parse_headed_not_sent(error: &str) -> Option<&str> {
    error.strip_prefix(HEADED_NOT_SENT_PREFIX).map(str::trim)
}

/// Structured error prefix returned ONLY for pre-entry headed holds caused by an interactive
/// operator-action screen (such as harness sign-in / login) where NO bytes were written to the PTY.
pub const HEADED_OPERATOR_ACTION_DEFERRED_PREFIX: &str = "headed_operator_action_deferred:";

/// Format a strictly pre-entry operator-action deferred error so transport/dispatch holds the
/// message for automatic retry while surfacing `"operator action required"` to operator & sender.
pub fn headed_operator_action_deferred_error(reason: impl std::fmt::Display) -> String {
    format!("{HEADED_OPERATOR_ACTION_DEFERRED_PREFIX} operator action required: {reason}")
}

/// Extract the waiting reason if `error` represents a pre-entry operator-action headed hold.
pub fn parse_headed_operator_action_deferred(error: &str) -> Option<&str> {
    error
        .strip_prefix(HEADED_OPERATOR_ACTION_DEFERRED_PREFIX)
        .map(str::trim)
}

/// Snapshot of human keyboard activity observed on a daemon-owned PTY.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HumanInputSnapshot {
    /// Monotonic counter incremented whenever attached human input bytes arrive on the PTY.
    pub seq: u64,
    /// Monotonic timestamp of the most recent attached human input write.
    pub last_input_at: Option<Instant>,
    /// Authoritative `mux-host` viewer-input watermark observed on this PTY.
    pub mux_viewer_seq: u64,
}

#[derive(Default)]
pub(crate) struct HumanInputTrackerState {
    pub(crate) seq: u64,
    last_input_at: Option<Instant>,
    key_seq: u64,
    last_key_input_at: Option<Instant>,
    pub(crate) mux_watermark_seq: u64,
    mux_watermark_key_seq: u64,
}

fn now_for_tracker() -> Instant {
    tokio::runtime::Handle::try_current().map_or_else(
        |_| Instant::now(),
        |_| tokio::time::Instant::now().into_std(),
    )
}

/// Tracks attached human keystrokes entering a daemon-owned PTY (WebUI attach / `nexus attach`).
/// Daemon-injected bus prompts must never call [`record_input`](Self::record_input).
pub struct HumanInputTracker {
    state: Mutex<HumanInputTrackerState>,
    incarnation: u64,
}

impl Default for HumanInputTracker {
    fn default() -> Self {
        static NEXT_INCARNATION: AtomicU64 = AtomicU64::new(1);
        Self {
            state: Mutex::default(),
            incarnation: NEXT_INCARNATION.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl HumanInputTracker {
    /// Record a key-bearing attach frame independently of the `mux-host` viewer watermark.
    pub fn record_key_input(&self) {
        let mut state = self.state.lock().unwrap();
        state.key_seq = state.key_seq.wrapping_add(1);
        state.last_key_input_at = Some(now_for_tracker());
    }

    /// Ensure the key-bearing timestamp reflects an observed key event without regressing `key_seq`.
    pub fn touch_key_input(&self) {
        let mut state = self.state.lock().unwrap();
        state.last_key_input_at = Some(now_for_tracker());
    }

    /// Monotonically advance unified counters and timestamps from an authoritative `mux-host`
    /// `Snapshot` or `ViewerInput` watermark without erasing local generations or inventing extra
    /// input on duplicate snapshots.
    pub fn advance_to_watermark(&self, host_seq: u64, host_key_seq: u64) {
        let mut state = self.state.lock().unwrap();
        let delta_seq = host_seq.saturating_sub(state.mux_watermark_seq);
        let delta_key = host_key_seq.saturating_sub(state.mux_watermark_key_seq);
        if delta_seq == 0 && delta_key == 0 {
            return;
        }
        let now = now_for_tracker();
        if delta_seq > 0 {
            state.mux_watermark_seq = host_seq;
            state.seq = state.seq.saturating_add(delta_seq);
            state.last_input_at = Some(now);
        }
        if delta_key > 0 {
            state.mux_watermark_key_seq = host_key_seq;
            state.key_seq = state.key_seq.saturating_add(delta_key);
            state.last_key_input_at = Some(now);
            state.last_input_at = Some(now);
        }
    }

    /// Read the identity and key timestamp together for native question diagnostics.
    pub fn key_input_snapshot(&self) -> (u64, Option<Instant>) {
        (
            self.incarnation,
            self.state.lock().unwrap().last_key_input_at,
        )
    }

    /// Read the unified key-input sequence counter.
    pub fn key_seq(&self) -> u64 {
        self.state.lock().unwrap().key_seq
    }

    /// Read the independently tracked `(mux_watermark_seq, mux_watermark_key_seq)` pair.
    pub fn mux_watermarks(&self) -> (u64, u64) {
        let state = self.state.lock().unwrap();
        (state.mux_watermark_seq, state.mux_watermark_key_seq)
    }

    #[doc(hidden)]
    pub fn test_set_last_input_at(&self, at: Option<Instant>) {
        self.state.lock().unwrap().last_input_at = at;
    }

    #[doc(hidden)]
    pub fn test_set_last_key_input_at(&self, at: Option<Instant>) {
        self.state.lock().unwrap().last_key_input_at = at;
    }

    /// Record an attached human input event at `Instant::now()`.
    pub fn record_input(&self) -> HumanInputSnapshot {
        self.record_input_at(Instant::now())
    }

    /// Record an attached human input event at an explicit monotonic timestamp.
    pub fn record_input_at(&self, at: Instant) -> HumanInputSnapshot {
        let mut state = self.state.lock().unwrap();
        state.seq = state.seq.wrapping_add(1);
        state.last_input_at = Some(at);
        HumanInputSnapshot {
            seq: state.seq,
            last_input_at: state.last_input_at,
            mux_viewer_seq: state.mux_watermark_seq,
        }
    }

    /// Read the current sequence number and most recent human input timestamp.
    pub fn snapshot(&self) -> HumanInputSnapshot {
        let state = self.state.lock().unwrap();
        HumanInputSnapshot {
            seq: state.seq,
            last_input_at: state.last_input_at,
            mux_viewer_seq: state.mux_watermark_seq,
        }
    }

    /// Whether at least `quiet_window` has elapsed since the most recent human keystroke
    /// (or no human keystrokes have been observed on this PTY).
    pub fn is_quiet(&self, now: Instant, quiet_window: Duration) -> bool {
        let state = self.state.lock().unwrap();
        match state.last_input_at {
            None => true,
            Some(last) => now.saturating_duration_since(last) >= quiet_window,
        }
    }
}

/// Receipt boundary for one programmatic native-harness turn.
///
/// The default input path calls this after [`HarnessInput::send_turn`] succeeds. Structured
/// harnesses may defer it until their native event stream proves the exact input was admitted,
/// allowing callers to publish one canonical accepted event instead of a second synthetic echo.
#[async_trait::async_trait]
pub trait TurnAcceptanceObserver: Send + Sync {
    async fn accepted(&self);

    /// Optional client message ID carried by the canonical accepted event so the native forwarder
    /// can bind the producer turn key to that exact accepted message in either order.
    fn client_message_id(&self) -> Option<String> {
        None
    }

    /// The harness definitively settled this exact native input. A text
    /// projection or an input receipt alone must never call this method.
    async fn native_result(&self, _result: NativeTurnResult) {}

    /// Record a missing receipt without emitting an acceptance event.
    async fn delivery_unknown(&self, _reason: &str) {}

    /// Record an interrupted prompt whose un-replied text was cleared from the composer before
    /// reply.
    async fn input_interrupted(&self, _reason: &str, _delivered: bool) -> Result<(), String> {
        Ok(())
    }

    /// Accepted on a weaker receipt: the native echo matched the submitted text only after the
    /// harness extracted attachment paths from it and normalized what remained. The attachments
    /// themselves are unconfirmed. Defaults to [`accepted`](Self::accepted); observers that
    /// publish acceptance evidence qualify it here.
    async fn accepted_text_only(&self) {
        self.accepted().await
    }
}

/// Terminal evidence reported by a harness for the same input as the receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeTurnResult {
    Completed,
    Cancelled,
    Failed,
    Unknown,
}

/// Interactive TUI harnesses can commit a bracketed paste asynchronously. Submitting in the same
/// PTY write can leave a large payload sitting in the composer as `[Pasted text ...]`; match the
/// proven tmux sequence by giving the paste one UI tick before sending Enter as a separate
/// terminal input event.
const RAW_PASTE_SETTLE: Duration = Duration::from_millis(100);

/// Evidence a native input backend can provide after [`HarnessInput::send_turn`] returns.
///
/// Durable Nexus delivery may settle once the harness reports
/// [`ContextAccepted`](Self::ContextAccepted) or stronger evidence. Raw PTY/tmux input defaults to
/// [`InputAcceptedOnly`](Self::InputAcceptedOnly): writing bytes or seeing a prompt redraw does not
/// prove that the harness admitted the message into its processing context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnCompletionEvidence {
    InputAcceptedOnly,
    ContextAccepted,
    Terminal,
}

/// Deliver one drained `<nexus-batch>` turn into a native harness's input. Implemented by both the
/// raw [`PtySession`] (cat-based tests) and the production [`MuxHarness`] so `PtyTransport`'s
/// `inject_turn` is backend-agnostic — it renders the batch and calls [`send_turn`](HarnessInput::send_turn).
///
/// [`PtyTransport`]: ../nexus/daemon/pty_transport/struct.PtyTransport.html
#[async_trait::async_trait]
pub trait HarnessInput: Send + Sync {
    /// Explicit bus-only entry point. Operator prompt/steer text never creates this context.
    async fn send_bus_turn(
        &self,
        text: &str,
        _context: &bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_turn(text).await
    }

    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        _context: &bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_turn_observed(text, observer).await
    }

    /// Opt in only when this existing native binding supports structured content. No default
    /// text fallback, media fetch, native launch, or claim based on terminal output is allowed.
    fn content_input(&self) -> Option<content::HarnessContentInput> {
        None
    }

    async fn submit_content_observed(
        &self,
        prompt: &nexus_contracts::acp::AcpPromptContent,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> nexus_contracts::AcpPortResult<()> {
        let input = self
            .content_input()
            .ok_or(nexus_contracts::AcpPortError::Unsupported)?;
        input.submit(prompt, observer).await
    }

    fn slash_command_surface(&self) -> CommandSurface {
        CommandSurface::Other
    }

    /// Synchronously validate the screen and `admit` check for a native slash-command step,
    /// enqueuing any resulting terminal write as a strict host-fenced [`PendingAutomatedWrite`].
    ///
    /// Returns `Ok(None)` when the screen does not match `step` or the generation/watermark fence
    /// no longer matches.
    fn begin_checked_slash_command_step(
        &self,
        _command: &str,
        _step: SlashCommandStep,
        _expected_human_seq: Option<u64>,
        _expected_mux_viewer_seq: u64,
        _admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<Option<PendingAutomatedWrite>, String> {
        Ok(None)
    }

    /// Variant of [`begin_checked_slash_command_step`](Self::begin_checked_slash_command_step)
    /// that carries discovered catalog display labels for matching native confirmation dialogs.
    fn begin_checked_slash_command_step_with_hints(
        &self,
        command: &str,
        _hints: &[String],
        step: SlashCommandStep,
        expected_human_seq: Option<u64>,
        expected_mux_viewer_seq: u64,
        admit: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<Option<PendingAutomatedWrite>, String> {
        self.begin_checked_slash_command_step(
            command,
            step,
            expected_human_seq,
            expected_mux_viewer_seq,
            admit,
        )
    }

    /// Write one literal native slash-command step only at the exact expected composer.
    /// A writer must invoke the admission check after reading the screen and immediately
    /// before writing bytes. An unsupported backend leaves the request for the operator.
    async fn checked_slash_command_step(
        &self,
        command: &str,
        step: SlashCommandStep,
        admit: &mut (dyn FnMut() -> Result<(), String> + Send),
    ) -> Result<bool, String> {
        self.checked_slash_command_step_with_hints(command, &[], step, admit)
            .await
    }

    /// Variant of [`checked_slash_command_step`](Self::checked_slash_command_step) that carries
    /// discovered catalog display labels for matching native confirmation dialogs.
    async fn checked_slash_command_step_with_hints(
        &self,
        command: &str,
        hints: &[String],
        step: SlashCommandStep,
        admit: &mut (dyn FnMut() -> Result<(), String> + Send),
    ) -> Result<bool, String> {
        let snapshot = self
            .operator_prompt_screen()
            .map(|screen| screen.human_input_snapshot());
        let Some(pending) = self.begin_checked_slash_command_step_with_hints(
            command,
            hints,
            step,
            snapshot.map(|s| s.seq),
            snapshot.map_or(0, |s| s.mux_viewer_seq),
            &mut || admit(),
        )?
        else {
            return Ok(false);
        };
        pending
            .wait()
            .await
            .map(|()| true)
            .map_err(|err| err.to_string())
    }

    /// Exact implemented configuration subset, independent of content or terminal capability.
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        Default::default()
    }

    /// Configuration reads never launch or discover a native session. Backend implementations
    /// retain native owner fences across awaits; callers capture this input once per operation.
    async fn acp_state(&self) -> nexus_contracts::PortResult<serde_json::Value> {
        Ok(
            serde_json::json!({"backend":"headed","revision":0,"initialize":null,"session":null,"methods":[]}),
        )
    }

    async fn acp_call(
        &self,
        _method: &str,
        _params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        Err(nexus_contracts::ContractError {
            code: nexus_contracts::codes::METHOD_NOT_FOUND,
            message: "headed ACP configuration method is unsupported".into(),
        }
        .into())
    }

    /// Raw ACP is a separate, explicitly supported live attachment. Terminal
    /// input availability does not imply it; default never injects text or starts
    /// a native connection. Dropping an attachment is not turn cancellation.
    /// Pending acquisition is pre-ownership only: return acquired retired scopes revoked Ready
    /// for the caller to close/join, rather than awaiting hidden cleanup inside this future.
    async fn attach_acp(
        &self,
        _target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        Err(nexus_contracts::AcpPortError::Unsupported)
    }

    /// True when this binding is a structured native plugin bridge (e.g. OpenCode) that
    /// dispatches turns over its own HTTP/JSON protocol rather than raw PTY writes, while its
    /// external ACP lane settles only on full turn completion.
    fn uses_native_plugin_bridge(&self) -> bool {
        false
    }

    /// Opt in to the daemon's harness-neutral headed ACP bridge. Only a binding whose operator
    /// prompt path reports acceptance from the harness's own submit record, and whose records
    /// are projected as `agent.update` including a native turn end, may return true.
    fn headed_acp_turns(&self) -> bool {
        false
    }

    /// A per-input terminal receipt, rather than the session's display stream,
    /// owns ACP prompt settlement for this backend.
    fn headed_acp_uses_native_result(&self) -> bool {
        false
    }

    /// The existing native interrupt and send-queued-now ports are meaningful
    /// for this headed ACP backend.
    fn headed_acp_supports_prompt_controls(&self) -> bool {
        true
    }

    /// Deliver `text` as ONE submitted turn to the harness. The implementation owns the submit
    /// nuance (bracketed paste, verified Enter, etc.); callers just pass the rendered turn text.
    async fn send_turn(&self, text: &str) -> Result<(), String>;

    /// The exact text this input writes for `text`, which a receipt correlator must expect back.
    /// Inputs that filter `text` before writing it override this; the default is unchanged.
    fn submitted_text<'a>(&self, text: &'a str) -> Cow<'a, str> {
        Cow::Borrowed(text)
    }

    /// Deliver `text` and report its authoritative acceptance boundary.
    ///
    /// Terminal-only backends retain the historical behavior: successful submission is the only
    /// available boundary. Structured harness adapters override this to correlate their native
    /// input receipt before calling `observer`.
    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.send_turn(text).await?;
        observer.accepted().await;
        Ok(())
    }

    /// What the successful return from [`send_turn`](Self::send_turn) proves.
    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::InputAcceptedOnly
    }

    /// Operator input may use a native queue even while a bus turn is running. This is an
    /// internal scheduling capability, not proof that a terminal write was accepted.
    fn accepts_prompt_while_busy(&self) -> bool {
        self.busy_input_behavior() != nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    }

    /// Whether queued operator `harness.prompt` commands (`mode=queue`) may be admitted while a
    /// native turn is open. Defaults to [`accepts_prompt_while_busy`](Self::accepts_prompt_while_busy).
    fn admits_operator_prompt_while_busy(&self) -> bool {
        self.accepts_prompt_while_busy()
    }

    /// Adapter-specific ordinary input behavior; a native interrupt capability is not evidence
    /// that this harness accepts queued input. Live qualification is recorded per harness.
    fn busy_input_behavior(&self) -> nexus_contracts::BusyInputBehavior {
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    }

    /// Write an operator prompt without requiring the previous native turn to finish.
    /// Backends opt in explicitly; bus `send_turn` retains its existing contract.
    async fn submit_prompt(&self, text: &str) -> Result<(), String> {
        self.send_turn(text).await
    }

    /// Submit through one captured owner. Explicit interrupt and submission must share the
    /// same input exclusion; the observer still runs only at native acceptance.
    async fn submit_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
    ) -> Result<(), String> {
        if interrupt {
            self.interrupt_active_turn().await?;
        }
        self.send_turn_observed(text, observer).await
    }

    /// Bus input while the harness is busy. A harness that queues it natively returns at that
    /// queued receipt with a settlement for its later submit record; it yields the input lane
    /// to operator prompts that have not been written yet.
    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::BusPromptAdmission, String> {
        self.submit_prompt_observed(text, observer, false).await?;
        Ok(nexus_contracts::BusPromptAdmission::Submitted)
    }

    /// Admit a normal operator prompt with native queue evidence when the harness supports it.
    async fn admit_operator_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.submit_prompt_observed(text, observer, false).await?;
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }

    fn operator_prompt_screen(&self) -> Option<&ScreenModelBackend> {
        None
    }

    /// Binding-local native work, including manual input not represented by a daemon call.
    fn has_observed_open_turn(&self) -> bool {
        false
    }

    /// Read native binding evidence; raw terminal acceptance does not prove idle or open.
    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        Default::default()
    }

    /// Observe live TUI native queue tray and send-now state for headed harnesses (T-1095/T-1120).
    fn observe_native_queue(&self, _session_id: &str) -> Option<nexus_contracts::NativeQueueState> {
        None
    }

    /// Wait only for established native work; unknown observation must not wait forever.
    async fn wait_for_observed_turn_completion(&self) {}

    /// Revoke the observation owner when its transport binding is replaced.
    fn invalidate_observation_owner(&self) {}

    /// Wake a bounded native-observer poll after an explicit control action. This supplies no
    /// idle proof and writes no input; event-driven or unsupported backends keep the no-op.
    fn request_fast_turn_observation(&self) {}

    /// Interrupt the active terminal turn before a redirect-now send.
    async fn interrupt_active_turn(&self) -> Result<(), String> {
        Err("this terminal backend does not support active-turn interruption".into())
    }

    /// Explicit Stop may continue positively owned queued work after native terminal proof.
    /// Legacy redirect/steer interruption keeps its existing semantics.
    async fn stop_active_turn(&self) -> Result<(), String> {
        self.interrupt_active_turn().await
    }

    /// Bounded stop through the headed ACP adapter port. Harnesses that can observe native
    /// turn-end proof override this to settle on their own hooks/transcript with a fallback
    /// interrupt key press inside the adapter before failing only if the turn still runs.
    async fn stop_active_turn_with_outcome(
        &self,
        deliver_queued: bool,
    ) -> Result<HeadedStopOutcome, String> {
        if deliver_queued {
            self.stop_active_turn().await?;
        } else {
            self.interrupt_active_turn().await?;
        }
        Ok(HeadedStopOutcome::Sent)
    }

    /// Submit a prompt and report how it was confirmed. `accepted` is the caller's exact receipt
    /// for this input (native submit hook or transcript record). A terminal that can see its
    /// harness's own input queue returns `NativeQueued` when the input was queued natively; the
    /// caller keeps waiting for `accepted` in that case.
    async fn submit_prompt_with_receipt(
        &self,
        text: &str,
        _accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.submit_prompt(text).await?;
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }

    /// [`submit_prompt_with_receipt`](Self::submit_prompt_with_receipt) for bus input: it yields
    /// the composer to an operator prompt that is waiting and has not been written.
    async fn submit_bus_prompt_with_receipt(
        &self,
        text: &str,
        accepted: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.submit_prompt_with_receipt(text, accepted).await
    }

    /// Send the harness's natively queued input now ("send now"). `Ok(false)` when no native
    /// queue entry is visible, so nothing was written.
    async fn send_queued_now(&self) -> Result<bool, String> {
        Err("this terminal backend has no native input queue".into())
    }

    /// True when this backend explicitly supports backgrounding an active foreground task
    /// while a turn is open.
    fn supports_background_active_task(&self) -> bool {
        false
    }

    /// Ask the harness to move its currently active foreground task to the background.
    /// Returns `Ok(true)` when sent while a turn was open, `Ok(false)` when no turn is open,
    /// or `Err(...)` when unsupported or refused.
    async fn background_active_task(&self) -> Result<bool, String> {
        Err("this terminal backend does not support backgrounding active tasks".into())
    }

    /// Run the harness's native context-compaction command.
    ///
    /// Most headed harnesses use `/compact`; runtimes with different command vocabulary override
    /// this method while keeping ordinary prompt delivery unchanged.
    async fn compact(&self) -> Result<(), String> {
        self.send_turn("/compact").await
    }

    /// Bounded compaction through the headed ACP adapter port, optionally carrying a focus note.
    async fn compact_with_instructions(
        &self,
        instructions: Option<&str>,
    ) -> Result<HeadedCompactOutcome, String> {
        if instructions.is_some_and(|s| !s.trim().is_empty()) {
            return Err("compact instructions are not supported on this terminal backend".into());
        }
        self.compact().await?;
        Ok(HeadedCompactOutcome::Started {
            evidence: "command-sent".into(),
        })
    }

    /// Is the harness process/session still alive? The daemon uses this for TRUTHFUL presence (a
    /// dead harness must read offline, not online) and to decide when to respawn before delivering.
    /// `MuxHarness` checks its `mux-host` child liveness; a raw [`PtySession`] checks its child hasn't exited.
    /// Defaults to `true` for backends that don't track liveness (none in production).
    fn is_alive(&self) -> bool {
        true
    }

    /// Probe whether this input backend can currently accept turns.
    ///
    /// Defaults to mapping [`is_alive`](Self::is_alive) into `Healthy` / `Dead`.
    fn check_input_health(&self) -> InputHealth {
        if self.is_alive() {
            InputHealth::Healthy
        } else {
            InputHealth::Dead
        }
    }

    /// Positive prompt/queue readiness check distinct from coarse [`InputHealth`] (T-1864).
    ///
    /// Backends with TUI parsers override this to require positive prompt/busy-tray evidence and
    /// reject blocking dialogs; generic raw PTYs override to return `Unknown` when healthy.
    fn check_prompt_readiness(&self) -> PromptReadiness {
        match self.check_input_health() {
            InputHealth::Healthy => PromptReadiness::Unknown("no_positive_prompt_evidence".into()),
            InputHealth::Dead => PromptReadiness::NotReady("backend_dead".into()),
            InputHealth::Unresponsive(reason) => {
                PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

/// Raw byte stream reader returned by a [`TerminalBackend`] attachment.
pub type ByteReader = broadcast::Receiver<Vec<u8>>;

/// Raw byte stream writer returned by a [`TerminalBackend`] attachment.
pub type ByteWriter = Arc<dyn TerminalWriter>;

/// One active web-terminal attachment to a runtime terminal backend.
pub struct TerminalAttachment {
    /// Raw terminal output bytes. Gateway websocket owners relay these as binary frames.
    pub reader: ByteReader,
    /// Raw terminal input writer. Gateway websocket owners feed binary frames here.
    pub writer: ByteWriter,
}

/// Pending automated fenced write submitted to a [`TerminalBackend`].
///
/// Enqueueing happens synchronously (allowing callers to hold local key/lane fences while
/// ordering the outbound frame behind prior attached input), while awaiting the host's
/// atomic `FencedInputResult` never holds any mutex or blocks the Tokio runtime thread.
pub enum PendingAutomatedWrite {
    /// Already resolved synchronously (in-process backends / immediate fail-closed error).
    Ready(Result<(), PtyError>),
    /// Enqueued onto `mux-host`; await the host's atomic watermark check + physical write.
    Async(std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), PtyError>> + Send>>),
}

impl PendingAutomatedWrite {
    pub async fn wait(self) -> Result<(), PtyError> {
        match self {
            Self::Ready(res) => res,
            Self::Async(fut) => fut.await,
        }
    }
}

/// Write raw terminal bytes into a backend.
pub trait TerminalWriter: Send + Sync {
    /// Write exactly the bytes produced by a terminal client.
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String>;
}

/// A coherent repaint of a terminal's CURRENT screen plus its authoritative size. A fresh viewer
/// feeds `bytes` to an empty engine sized `cols`×`rows` and lands on exactly what the terminal
/// shows now — the attach contract that makes mid-life attach render correctly (a raw byte tap
/// joins mid-escape-sequence and paints garbage).
pub struct TerminalSnapshot {
    pub cols: u16,
    pub rows: u16,
    pub bytes: Vec<u8>,
}

/// Epoch-tagged lossless output chunk delivered to a [`ScreenModelBackend`] consumer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LosslessChunk {
    /// Complete authoritative VT screen seed for `epoch` at `(cols, rows)`.
    Seed {
        epoch: u64,
        cols: u16,
        rows: u16,
        bytes: Vec<u8>,
    },
    /// Incremental byte delta belonging to `epoch`.
    Delta { epoch: u64, bytes: Vec<u8> },
}

/// Per-consumer epoch coherence handle shared between producer and [`ScreenModelBackend`].
///
/// Read authority is bound to the exact stream epoch actually applied by that consumer.
/// A gap, resnapshot request, or sink overflow invalidates read authority synchronously before
/// the consumer's reader observes channel closure or applies the replacement [`LosslessChunk::Seed`].
pub struct LosslessConsumerEpoch {
    required_epoch: AtomicU64,
    applied_epoch: AtomicU64,
    retired: AtomicBool,
}

impl LosslessConsumerEpoch {
    pub fn new(initial_required: u64) -> Self {
        Self {
            required_epoch: AtomicU64::new(initial_required),
            applied_epoch: AtomicU64::new(0),
            retired: AtomicBool::new(false),
        }
    }

    pub fn required_epoch(&self) -> u64 {
        self.required_epoch.load(Ordering::Acquire)
    }

    pub fn is_coherent(&self) -> bool {
        if self.retired.load(Ordering::Acquire) {
            return false;
        }
        let required = self.required_epoch.load(Ordering::Acquire);
        let applied = self.applied_epoch.load(Ordering::Acquire);
        required > 0 && applied == required && !self.retired.load(Ordering::Acquire)
    }

    pub fn require_epoch(&self, epoch: u64) {
        self.required_epoch.fetch_max(epoch, Ordering::AcqRel);
    }

    pub fn mark_applied(&self, epoch: u64) {
        self.applied_epoch.fetch_max(epoch, Ordering::AcqRel);
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
}

/// Epoch-bound lossless stream attachment returned by [`TerminalBackend::attach_lossless_epoch`].
pub struct LosslessEpochAttachment {
    pub rx: mpsc::Receiver<LosslessChunk>,
    pub epoch: Arc<LosslessConsumerEpoch>,
}

/// Web-terminal backend for a launched runtime.
///
/// This sits beside [`HarnessInput`]: `HarnessInput` owns Nexus turn delivery, while
/// `TerminalBackend` owns human terminal bytes. tmux is one implementation, not the abstraction.
pub trait TerminalBackend: Send + Sync {
    /// Attach to the runtime terminal as raw output reader plus raw input writer.
    fn attach(&self) -> TerminalAttachment;

    /// Capture a fresh viewer's screen seed and subscribe to its subsequent output at one
    /// publication boundary. Snapshot-bearing implementations must override this method and
    /// serialize the seed and subscribe under the same lock used to apply/publish output.
    /// Bytes included in the seed must never be replayed by the returned reader, and bytes
    /// after that boundary must never be dropped. Calling `attach()` then `snapshot()` is not
    /// an atomic handoff. The default supports only raw backends with no snapshot authority.
    fn attach_with_snapshot(
        &self,
    ) -> Result<(TerminalAttachment, Option<TerminalSnapshot>), String> {
        if self.requires_initial_snapshot() || self.snapshot().is_some() {
            return Err("terminal backend has no atomic screen attachment".into());
        }
        Ok((self.attach(), None))
    }

    /// Optional lossless in-process output stream for [`ScreenModelBackend`].
    /// External viewers continue using the bounded `broadcast` stream from [`attach`](Self::attach).
    fn attach_lossless(&self) -> Option<tokio::sync::mpsc::Receiver<Vec<u8>>> {
        None
    }

    /// Optional epoch-tracked lossless stream for [`ScreenModelBackend`].
    fn attach_lossless_epoch(&self) -> Option<LosslessEpochAttachment> {
        None
    }

    /// Resize the runtime terminal. Arguments are terminal order: columns, then rows.
    fn resize(&self, cols: u16, rows: u16) -> Result<(), String>;

    /// The terminal's authoritative size (columns, rows), when the backend knows it.
    fn current_size(&self) -> Option<(u16, u16)> {
        None
    }

    /// Serialize the current screen for a fresh attacher. `None` when the backend keeps no
    /// screen state; wrap it in [`ScreenModelBackend`] to get one.
    fn snapshot(&self) -> Option<TerminalSnapshot> {
        None
    }

    /// Read the native viewport for a keyboard ownership check when supported.
    /// An unavailable native viewport is an error, distinct from a raw stream.
    fn native_input_snapshot(&self) -> Result<Option<TerminalSnapshot>, String> {
        Ok(None)
    }

    /// Whether a fresh viewer must receive a coherent screen before streaming output.
    fn requires_initial_snapshot(&self) -> bool {
        false
    }

    /// Subscribe to live winsize changes (cols, rows), so every attached viewer can adopt a
    /// resize made by any one of them. `None` when the backend doesn't track size changes.
    fn subscribe_size(&self) -> Option<broadcast::Receiver<(u16, u16)>> {
        None
    }

    /// Record that attached human input bytes arrived on this daemon-owned terminal.
    ///
    /// Daemon-injected bus turns must never call this.
    fn record_human_input(&self) {}

    /// Record attached key-bearing input for native question diagnostics.
    fn record_key_input(&self) {}

    /// Serializes attached human keystrokes with the daemon's key-fenced writes: a keystroke is
    /// recorded and written while holding it, so a fenced write either sees the keystroke
    /// first or lands before it. `None` when the backend keeps no key fence.
    fn key_write_fence(&self) -> Option<Arc<Mutex<()>>> {
        None
    }

    /// If an unsubmitted daemon paste (`enters == 0`) is in the composer, mark it interrupted
    /// and return its gate so the attached writer can wait briefly for it to clear and release.
    fn intercept_pre_enter_paste(&self) -> Option<Arc<PreEnterPasteState>> {
        None
    }

    /// Revoke any active pre-Enter paste gate so its driver stops touching the composer
    /// before attached human bytes reach the PTY.
    fn revoke_pre_enter_paste(&self) {}

    /// Key-only history for this terminal incarnation, when tracked.
    fn key_input_snapshot(&self) -> Option<(u64, Option<Instant>)> {
        None
    }

    /// Drafts displaced on this terminal binding, for explicit local recovery.
    fn saved_drafts(&self) -> Vec<String> {
        Vec::new()
    }

    /// Snapshot the most recent human keystroke sequence + monotonic timestamp on this terminal.
    fn human_input_snapshot(&self) -> HumanInputSnapshot {
        HumanInputSnapshot::default()
    }

    /// Shared human-input tracker when the backend tracks direct viewer input (e.g. `MuxHarness`).
    fn shared_human_input(&self) -> Option<Arc<HumanInputTracker>> {
        None
    }

    /// Shared notice state, if this backend supplies one to its screen model.
    fn waiting_delivery_notices(&self) -> Option<&Arc<WaitingDeliveryNotice>> {
        None
    }

    /// Current waiting-delivery or draft-restore notice for the attached terminal.
    fn waiting_delivery_notice(&self) -> Option<String> {
        self.waiting_delivery_notices()
            .and_then(|notices| notices.current())
    }

    /// Subscribe to live waiting-delivery / draft-restore notice transitions for attached viewers.
    fn subscribe_waiting_delivery_notice(&self) -> Option<broadcast::Receiver<Option<String>>> {
        self.waiting_delivery_notices()
            .map(|notices| notices.events.subscribe())
    }

    /// Enqueue an automated write fenced against `expected_mux_viewer_seq`.
    ///
    /// Backends without a remote `mux-host` write synchronously via [`TerminalWriter::write_bytes`]
    /// and return [`PendingAutomatedWrite::Ready`].
    fn begin_automated_fenced_write(
        &self,
        bytes: &[u8],
        _expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        let res = self
            .attach()
            .writer
            .write_bytes(bytes)
            .map_err(PtyError::Io);
        PendingAutomatedWrite::Ready(res)
    }

    /// Enqueue an ordinary prompt-delivery write fenced against `expected_mux_viewer_seq`.
    ///
    /// Defaults to [`Self::begin_automated_fenced_write`]. Backends that support adopting legacy
    /// `mux v1` hosts (such as [`MuxHarness`]) may route ordinary daemon-fenced deliveries over
    /// `ClientFrame::Input` after re-checking the local `HumanInputTracker` watermark, while still
    /// keeping [`Self::begin_automated_fenced_write`] fail-closed on `v1`.
    fn begin_automated_delivery_write(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> PendingAutomatedWrite {
        self.begin_automated_fenced_write(bytes, expected_mux_viewer_seq)
    }

    /// Perform an ordinary prompt-delivery write fenced against `expected_mux_viewer_seq`.
    fn write_automated_delivery(
        &self,
        bytes: &[u8],
        expected_mux_viewer_seq: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), PtyError>> + Send>> {
        let pending = self.begin_automated_delivery_write(bytes, expected_mux_viewer_seq);
        Box::pin(pending.wait())
    }

    /// Record or clear a stuck-delivery reason when delivery cannot proceed past a deadline.
    fn set_delivery_stuck(&self, _reason: Option<String>) {}

    /// Active stuck-delivery reason for this terminal, if any.
    fn delivery_stuck_reason(&self) -> Option<String> {
        None
    }

    /// Check whether the underlying terminal process or transport is still alive.
    fn check_input_health(&self) -> InputHealth {
        InputHealth::Healthy
    }
}

/// Raw-PTY delivery: write `text` as a single bracketed-paste block followed by a carriage return.
/// `cat` echoes this back on its output stream, which is exactly what the deterministic cat-based
/// integration tests assert on (`pty_agent_to_agent`, `pty_launch_autobinds`). Kept so those tests
/// stay green; production harness delivery uses [`MuxHarness`].
#[async_trait::async_trait]
impl HarnessInput for PtySession {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.write(&bracketed_paste(text))
            .map_err(|e| e.to_string())?;
        tokio::time::sleep(RAW_PASTE_SETTLE).await;
        self.write(b"\r").map_err(|e| e.to_string())
    }

    fn submitted_text<'a>(&self, text: &'a str) -> Cow<'a, str> {
        bracketed_paste_text(text)
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        // Send Escape (0x1b) rather than raw Ctrl+C (0x03) so interrupting an active turn can
        // never trigger a vendor CLI's single- or double-Ctrl+C exit path (T-219).
        self.write(&[0x1b]).map_err(|e| e.to_string())
    }

    fn is_alive(&self) -> bool {
        self.child_alive()
    }

    fn check_input_health(&self) -> InputHealth {
        PtySession::check_input_health(self)
    }

    fn check_prompt_readiness(&self) -> PromptReadiness {
        match PtySession::check_input_health(self) {
            InputHealth::Healthy => {
                PromptReadiness::Unknown("generic_pty_no_prompt_parser".into())
            }
            InputHealth::Dead => PromptReadiness::NotReady("backend_dead".into()),
            InputHealth::Unresponsive(reason) => {
                PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
        }
    }
}

impl TerminalWriter for PtySession {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.write(bytes).map_err(|e| e.to_string())
    }
}

impl TerminalBackend for PtySession {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.subscribe(),
            writer: Arc::new(self.clone()),
        }
    }

    fn attach_lossless(&self) -> Option<tokio::sync::mpsc::Receiver<Vec<u8>>> {
        Some(self.subscribe_lossless())
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        PtySession::resize(self, rows, cols).map_err(|e| e.to_string())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        self.winsize().map(|size| (size.cols, size.rows))
    }

    fn check_input_health(&self) -> InputHealth {
        PtySession::check_input_health(self)
    }
}

/// Wrap [`bracketed_paste_text`]`(s)` in `ESC[200~ … ESC[201~` so a native-TUI harness treats a
/// multi-line batch as one pasted block (no per-line submit). The caller appends the trailing `\r`
/// to submit exactly one turn.
pub fn bracketed_paste(s: &str) -> Vec<u8> {
    let text = bracketed_paste_text(s);
    let mut v = Vec::with_capacity(text.len() + 12);
    v.extend_from_slice(b"\x1b[200~");
    v.extend_from_slice(text.as_bytes());
    v.extend_from_slice(b"\x1b[201~");
    v
}

/// The text [`bracketed_paste`] writes between its markers: `s` without terminal control
/// characters. Tab and the `\n`/`\r` line breaks stay byte-for-byte; the other C0 controls (ESC
/// included), DEL and the C1 controls U+0080–U+009F are dropped, because an embedded `ESC[201~`
/// (or its C1 CSI form) would end the paste early and turn the rest of `s` into live keystrokes.
/// The tmux payload filter also drops C0 controls, but it maps line breaks to CR and keeps DEL/C1.
pub fn bracketed_paste_text(s: &str) -> Cow<'_, str> {
    let unsafe_in_paste = |ch: char| ch.is_control() && !matches!(ch, '\t' | '\n' | '\r');
    if s.contains(unsafe_in_paste) {
        Cow::Owned(s.chars().filter(|&ch| !unsafe_in_paste(ch)).collect())
    } else {
        Cow::Borrowed(s)
    }
}

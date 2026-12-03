//! One composer driver for every headed terminal input (raw PTY and tmux; Claude and
//! Antigravity): bus turns and operator prompts alike.
//!
//! Paste, then press Enter as soon as the composer shows the paste (inline, or as the TUI's
//! collapsed `[Pasted text #N ...]` placeholder for it). There is no wait for idle, no
//! whole-screen redraw fingerprint and no wait for a paste hint to clear. While our paste is
//! still sitting in the composer and no receipt confirms it, Enter is pressed again every
//! `enter_retry`, at most `max_enter_retries` more times; the text itself is never written twice.
//!
//! The caller's `accepted` probe checks the native submit hook or transcript. Claude can also
//! report queue admission from a fresh row above the composer while the caller waits for delivery.
//! The only holds are a question or permission the harness UI is asking (`waiting on a
//! question`: an open hook-decision request, or a native dialog on screen the broker may not
//! track), real human typing, a composer that cannot be read, and, for bus input, an operator
//! prompt waiting for the lane; before the paste they write nothing and defer. A question that
//! opens after the paste is waited out and the delivery resumes. When the composer proves our
//! text was not taken, our paste is removed and the delivery deferred (retried safely); only an
//! Enter whose effect cannot be seen settles as uncertain, never replayed and never a lane
//! failure.
//!
//! When the operator types into the composer right after our unsubmitted paste (`enters == 0`),
//! attached terminal input interrupts the pre-Enter paste gate before writing to the PTY: the
//! driver waits briefly for the paste to paint, clears only our untouched paste, restores any
//! displaced draft, and releases the gate so the operator's typing lands cleanly in an unmixed
//! composer while the bus paste defers (`headed_pre_entry_deferred`). If human input reached the
//! composer without the gate, Enter is never pressed automatically: the operator owns the
//! composer, and if they do not submit it themselves, the delivery settles as outcome unknown
//! without clearing their text or replaying.
//!
//! A wait after our paste that has no deadline (a question or dialog covering it, the operator
//! typing into it, a composer that cannot be read before the first Enter) is never bounded by a
//! caller's timeout: the driver tells its [`DeliveryScope`] once such a wait begins, so a caller
//! that runs it in the background can return at once with a settlement for its outcome.
//!
//! Ownership comes from what we did, not from a screen fingerprint: the composer was empty
//! before our paste and no real keystroke (key-bearing attached input; focus, mouse and terminal
//! replies are not typing) has arrived since. Attached keystrokes and our keys share one key
//! fence, so none lands between that check and our write.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_pty::{
    bracketed_paste, headed_delivery_uncertain_error, headed_operator_action_deferred_error,
    headed_pre_entry_deferred_error, ComposerDraftState, ComposerInk, HarnessInput,
    PreEnterPasteGuard, ScreenModelBackend, TerminalBackend, TuiSubmitStrategy,
    WAITING_ON_A_QUESTION,
};

/// Bus input yields the composer to an operator prompt that is waiting for the lane.
const OPERATOR_FIRST: &str = "an operator prompt goes first; nothing was written";
/// Shown to the operator while our paste waits, unsent, in a composer the driver cannot read.
pub(super) const UNREADABLE_COMPOSER_NOTICE: &str =
    "Nexus message pasted but the composer cannot be read; press Enter to send it";
/// Continuous non-matching composer window required before concluding the operator removed our
/// paste from the composer they typed into.
const OPERATOR_REMOVED_CONFIRM_WINDOW: Duration = Duration::from_millis(200);
/// Brief post-accept settle window when a receipt confirms our Enter before the screen mirror has
/// ingested the TUI's composer-clear frame. Prevents an immediate back-to-back delivery from
/// reading our just-submitted text as an uncommitted human draft; exits as soon as the composer
/// leaves `Ink` (typically 1-5ms) or after this cap without pressing Enter again.
const POST_ACCEPT_CLEAR_WAIT: Duration = Duration::from_millis(100);
const POST_ACCEPT_CLEAR_POLL: Duration = Duration::from_millis(5);

/// What a caller tells the composer driver about one delivery. The driver runs behind the
/// `HarnessInput` trait, so this rides a task-local around the delivery future.
#[derive(Clone, Default)]
pub(super) struct DeliveryScope {
    /// Waits before the paste end by this instant (an operator prompt's budget), so a prompt
    /// that was never written is reported as deferred before its caller gives up on it.
    pub prewrite_deadline: Option<Instant>,
    /// Set to `true` once the driver begins a wait after its paste that has no deadline.
    pub held: Option<Arc<tokio::sync::watch::Sender<bool>>>,
}

tokio::task_local! {
    static DELIVERY_SCOPE: DeliveryScope;
}

/// Run `future` (a composer delivery) under `scope`.
pub(super) async fn with_delivery_scope<F: std::future::Future>(
    scope: DeliveryScope,
    future: F,
) -> F::Output {
    DELIVERY_SCOPE.scope(scope, future).await
}

/// A wait after the paste with no deadline has begun.
fn signal_held() {
    let _ = DELIVERY_SCOPE.try_with(|scope| {
        if let Some(held) = &scope.held {
            held.send_replace(true);
        }
    });
}

fn prewrite_deadline() -> Option<Instant> {
    DELIVERY_SCOPE
        .try_with(|scope| scope.prewrite_deadline)
        .ok()
        .flatten()
}

use super::HeadedTurnState;

/// How a delivery was confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Delivered {
    /// The caller's receipt probe confirmed this exact input from its native JSON record.
    Accepted,
    /// The harness queued the input natively. Accepted for scheduling, never replayed; the
    /// caller keeps waiting for the in-context receipt.
    Queued,
}

pub(super) struct DeliveryTarget<'a> {
    pub input: &'a dyn HarnessInput,
    pub terminal: &'a ScreenModelBackend,
    pub owner: &'a dyn HeadedTurnState,
    pub strategy: TuiSubmitStrategy,
    pub append_trailing_newline: bool,
    pub label: &'static str,
    /// Bus input: defer, unwritten, while an operator prompt waits for the input lane.
    pub yields_to_operator: bool,
}

pub(super) struct DeliveryEvidence<'a> {
    /// Exact receipt for this input: its native transcript record.
    pub accepted: &'a (dyn Fn() -> bool + Sync),
    /// Count a fresh native queue entry for this text as a queued receipt (Claude).
    pub native_queue: bool,
    /// Trusted submission-origin rule for queue entry matching.
    pub receipt_kind: nexus_common::input_receipt::InputReceiptKind,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct DeliveryTiming {
    pub prompt_ready: Duration,
    pub typing_quiet: Duration,
    pub poll: Duration,
    pub paste_settle: Duration,
    pub paste_visible: Duration,
    pub enter_retry: Duration,
    pub max_enter_retries: usize,
    pub receipt_wait: Duration,
    pub restore_empty: Duration,
    /// Elapsed time in an unreadable-composer hold (`enters == 0`, no genuine dialog/question)
    /// before surfacing a `'delivery stuck'` health alert.
    pub unreadable_alert_after: Duration,
    /// Hard upper bound for an unreadable-composer hold (`enters == 0`, no genuine
    /// dialog/question) before failing closed as `headed_delivery_uncertain_error`.
    pub unreadable_hold: Duration,
}

impl Default for DeliveryTiming {
    fn default() -> Self {
        Self {
            prompt_ready: Duration::from_secs(30),
            typing_quiet: nexus_pty::HUMAN_TYPING_QUIET_WINDOW,
            poll: Duration::from_millis(20),
            paste_settle: Duration::from_millis(50),
            paste_visible: Duration::from_secs(5),
            enter_retry: Duration::from_millis(1500),
            max_enter_retries: 3,
            // Claude can show "running UserPromptSubmit hook" for several seconds.
            receipt_wait: Duration::from_secs(15),
            restore_empty: Duration::from_secs(3),
            unreadable_alert_after: Duration::from_secs(15),
            unreadable_hold: Duration::from_secs(30),
        }
    }
}

/// Monotonic time of the last real (key-bearing) attached keystroke on this terminal.
fn last_key(terminal: &ScreenModelBackend) -> Option<Instant> {
    TerminalBackend::key_input_snapshot(terminal).and_then(|(_, at)| at)
}

fn composer_state(target: &DeliveryTarget<'_>) -> ComposerDraftState {
    let Some((full, non_dim)) = target.terminal.composer_panes_for_input(target.strategy) else {
        return ComposerDraftState::Uncertain("composer input ownership is unavailable".into());
    };
    if target.strategy.inspect_terminal_view(&full, &non_dim)
        != nexus_pty::TerminalViewState::MainConversation
    {
        return ComposerDraftState::Uncertain(
            "terminal is showing a subagent transcript view".into(),
        );
    }
    target.strategy.inspect_composer_draft(&full, &non_dim)
}

/// What the composer shows after our paste of `written`.
fn composer_ink_for_paste(target: &DeliveryTarget<'_>, written: &str) -> ComposerInk {
    let Some((full, non_dim)) = target.terminal.composer_panes_for_input(target.strategy) else {
        return ComposerInk::Hidden;
    };
    target
        .strategy
        .composer_ink_for_paste(&full, &non_dim, written)
}

fn composer_cleared(target: &DeliveryTarget<'_>, owned_paste: Option<&str>) -> bool {
    match owned_paste {
        Some(written) => composer_ink_for_paste(target, written) == ComposerInk::Empty,
        None => composer_state(target) == ComposerDraftState::Empty,
    }
}

/// Capture one coherent screen snapshot per poll iteration for ink, dialog, and queue checks.
fn poll_screen_state(
    target: &DeliveryTarget<'_>,
    written: &str,
) -> (Option<String>, ComposerInk, bool) {
    match target.terminal.composer_panes_for_input(target.strategy) {
        Some((full, non_dim)) => {
            let ink = target
                .strategy
                .composer_ink_for_paste(&full, &non_dim, written);
            let dialog = target.strategy.blocking_dialog(&full).is_some();
            (Some(full), ink, dialog)
        }
        None => (None, ComposerInk::Hidden, dialog_open(target).is_some()),
    }
}

/// A setup / sign-in / onboarding screen that requires operator action before automated input.
fn operator_action_open(target: &DeliveryTarget<'_>) -> Option<&'static str> {
    let (full, _) = target.terminal.draft_panes_for(target.strategy);
    target.strategy.detect_operator_action(&full)
}

/// A native dialog on screen that owns the keyboard, tracked by the broker or not.
fn dialog_open(target: &DeliveryTarget<'_>) -> Option<&'static str> {
    let (full, _) = target.terminal.draft_panes_for(target.strategy);
    target.strategy.blocking_dialog(&full)
}

fn queued_entries(target: &DeliveryTarget<'_>, evidence: &DeliveryEvidence<'_>) -> Vec<String> {
    if !evidence.native_queue {
        return Vec::new();
    }
    target
        .terminal
        .contents_for_input()
        .map_or_else(Vec::new, |screen| {
            nexus_harness_claude::native::input_recovery::native_queue_entries(&screen)
        })
}

fn queue_grew(
    target: &DeliveryTarget<'_>,
    evidence: &DeliveryEvidence<'_>,
    written: &str,
    before: &[String],
) -> bool {
    super::queue_grew_for_input(
        before,
        &queued_entries(target, evidence),
        written,
        String::as_str,
        |entry, written| {
            nexus_harness_claude::native::input_recovery::queue_entry_shows_with_kind(
                entry,
                written,
                &evidence.receipt_kind,
            )
        },
        |prefix| target.owner.has_unique_queue_prefix(written, prefix),
    )
}

enum FencedWriteAction<T> {
    Bytes { bytes: Vec<u8>, value: T },
    Skip(T),
}

enum FencedWriteError {
    Prepare(String),
    Fenced(nexus_pty::PtyError),
}

/// Write under the terminal's raw write lane and key fence while the binding is current, the
/// screen model is coherent, no real keystroke has arrived since `key_mark`, the mux viewer
/// watermark still matches `expected_mux_viewer_seq`, the screen is still the main conversation
/// (never a non-input subagent/details view), neither a native dialog nor an open
/// question (tracked by the broker, painted or not) owns the keyboard, and no interrupt key was
/// written within its gap (so ours is never read in one chunk with it). Enqueues synchronously
/// under the local fences and awaits the atomic `mux-host` fence outside all mutexes.
async fn owned_fenced_write<T>(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    prepare: impl FnOnce() -> Result<FencedWriteAction<T>, String>,
) -> Option<Result<T, FencedWriteError>> {
    let (pending, value) = {
        let _lane = target.owner.raw_write_lane().lock().unwrap();
        let _keys = target.terminal.lock_key_fence();
        if !target.owner.is_current()
            || !target.terminal.composer_has_focus(target.strategy)
            || target.terminal.daemon_keys_quiet_remaining().is_some()
            || last_key(target.terminal) != key_mark
            || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
            || target.owner.question_open()
        {
            return None;
        }
        let (full, non_dim) = target.terminal.draft_panes_for(target.strategy);
        if target.strategy.detect_operator_action(&full).is_some()
            || target.strategy.blocking_dialog(&full).is_some()
            || target.strategy.inspect_terminal_view(&full, &non_dim)
                != nexus_pty::TerminalViewState::MainConversation
        {
            return None;
        }
        match prepare() {
            Ok(FencedWriteAction::Skip(value)) => return Some(Ok(value)),
            Ok(FencedWriteAction::Bytes { bytes, value }) => {
                let pending = target
                    .terminal
                    .begin_automated_delivery_write(&bytes, expected_mux_viewer_seq);
                (pending, value)
            }
            Err(err) => return Some(Err(FencedWriteError::Prepare(err))),
        }
    };
    match pending.wait().await {
        Ok(()) => Some(Ok(value)),
        Err(err) => Some(Err(FencedWriteError::Fenced(err))),
    }
}

/// Deliver `text` through the composer. See the module documentation for the contract.
pub(super) async fn deliver_headed_prompt(
    target: &DeliveryTarget<'_>,
    text: &str,
    evidence: &DeliveryEvidence<'_>,
    timing: DeliveryTiming,
) -> Result<Delivered, String> {
    let payload = if target.append_trailing_newline {
        format!("{text}\n")
    } else {
        text.to_owned()
    };
    let written = nexus_pty::bracketed_paste_text(&payload).into_owned();
    let paste = bracketed_paste(&payload);

    let (key_mark, expected_mux_viewer_seq, draft) = writable_composer(target, timing).await?;
    if let Some(draft) = draft.as_deref() {
        super::wait_daemon_keys_quiet(target.terminal).await;
        let clear = clear_composer_attempt(
            target,
            key_mark,
            expected_mux_viewer_seq,
            timing,
            draft.lines().count(),
            None,
        )
        .await;
        if clear != ClearComposerOutcome::Cleared {
            // A readable mirror can predate a clear that already reached the editor.
            // Only skip recovery when no key was admitted to the write path.
            if clear != ClearComposerOutcome::NotAttempted
                || composer_state(target) != ComposerDraftState::Readable(draft.to_owned())
            {
                restore_draft(target, draft, key_mark, expected_mux_viewer_seq, timing).await;
            }
            return Err(headed_pre_entry_deferred_error(format!(
                "{} could not clear the composer draft; holding delivery without pasting",
                target.label
            )));
        }
    }

    let queued_before = queued_entries(target, evidence);
    // Never directly after an interrupt key (see `owned_fenced_write`).
    super::wait_daemon_keys_quiet(target.terminal).await;
    let mut pre_enter_gate: Option<nexus_pty::PreEnterPasteGuard> = None;
    let mut staged_gate: Option<nexus_pty::PreEnterPasteGuard> = None;
    let pasted = owned_fenced_write(target, key_mark, expected_mux_viewer_seq, || {
        if target.owner.question_open() {
            return Err(headed_pre_entry_deferred_error(WAITING_ON_A_QUESTION));
        }
        if target.yields_to_operator && target.owner.operator_waiting() {
            return Err(headed_pre_entry_deferred_error(OPERATOR_FIRST));
        }
        if composer_state(target) != ComposerDraftState::Empty {
            return Err(headed_pre_entry_deferred_error(
                "composer changed before the paste",
            ));
        }
        let gate = target
            .yields_to_operator
            .then(|| target.terminal.begin_pre_enter_paste());
        // No receipt binds to this input until our own Enter submits it, unless a human key
        // lands after the paste first (the operator may submit it themselves).
        let keys = target.terminal.key_input_probe();
        target
            .owner
            .paste_awaits_enter(&written, Arc::new(move || keys() != key_mark));
        staged_gate = gate;
        Ok(FencedWriteAction::Bytes {
            bytes: paste.clone(),
            value: (),
        })
    })
    .await;
    let pasted = match pasted {
        Some(Ok(())) => {
            crate::daemon::prompt_timing::record_paste_written();
            pre_enter_gate = staged_gate;
            Ok(())
        }
        Some(Err(FencedWriteError::Prepare(error))) => {
            drop(staged_gate);
            Err(error)
        }
        Some(Err(FencedWriteError::Fenced(
            err @ (nexus_pty::PtyError::HumanInputInterrupted { .. }
            | nexus_pty::PtyError::FencedWriteRejected(_)),
        ))) => {
            // Host rejected the paste before writing any bytes to the PTY: strictly pre-entry.
            drop(staged_gate);
            Err(headed_pre_entry_deferred_error(format!(
                "composer ownership changed before the paste ({err})"
            )))
        }
        Some(Err(FencedWriteError::Fenced(error))) => {
            pre_enter_gate = staged_gate;
            Err(headed_delivery_uncertain_error(format!(
                "paste write failed: {error}"
            )))
        }
        None => {
            if let Some(action) = operator_action_open(target) {
                target.terminal.set_waiting_delivery_notice(Some(format!(
                    "operator action required: {action}"
                )));
                Err(headed_operator_action_deferred_error(action))
            } else {
                Err(headed_pre_entry_deferred_error(match dialog_open(target) {
                    Some(dialog) => format!("{WAITING_ON_A_QUESTION}: {dialog}"),
                    None if target.owner.question_open() => WAITING_ON_A_QUESTION.into(),
                    None => "composer ownership changed before the paste".into(),
                }))
            }
        }
    };
    if let Err(error) = pasted {
        if nexus_pty::parse_headed_delivery_uncertain(&error).is_some() {
            if let Some(gate) = pre_enter_gate.take() {
                if gate.is_revoked() {
                    if let Some(draft) = draft.as_deref() {
                        target.terminal.save_draft_for_operator(draft);
                    }
                    drop(gate);
                    return Err(error);
                }
                if gate.is_interrupted() {
                    if !clear_composer_under_gate_inner(
                        target,
                        &gate,
                        expected_mux_viewer_seq,
                        timing,
                        written.lines().count(),
                        Some(&written),
                    )
                    .await
                    {
                        if let Some(draft) = draft.as_deref() {
                            target.terminal.save_draft_for_operator(draft);
                        }
                        drop(gate);
                        return Err(error);
                    }
                    if let Some(draft) = draft.as_deref() {
                        let _ = restore_draft_under_gate(
                            target,
                            &gate,
                            expected_mux_viewer_seq,
                            draft,
                            timing,
                        )
                        .await;
                    }
                    drop(gate);
                    return Err(error);
                }
                drop(gate);
            }
            remove_own_paste(target, key_mark, expected_mux_viewer_seq, timing, &written).await;
        } else {
            drop(pre_enter_gate);
        }
        if let Some(draft) = draft.as_deref() {
            restore_draft(target, draft, key_mark, expected_mux_viewer_seq, timing).await;
        }
        return Err(error);
    }

    let (result, final_mark, final_mux_seq, draft_handled) = submit_paste(
        target,
        evidence,
        timing,
        &written,
        key_mark,
        expected_mux_viewer_seq,
        &queued_before,
        pre_enter_gate,
        draft.as_deref(),
    )
    .await;
    if !draft_handled {
        // A hold notice the driver set (an unreadable composer) ends with the delivery, whether or
        // not a displaced draft can be typed back.
        target.terminal.set_waiting_delivery_notice(None);
        if let Some(draft) = draft.as_deref() {
            // Under the mark the driver finished with (a dialog answered from the keyboard moves it).
            restore_draft(target, draft, final_mark, final_mux_seq, timing).await;
        }
    }
    if result.is_ok() {
        target.terminal.set_delivery_stuck(None);
    }
    result
}

/// How a pre-paste caller tracks human input ownership across a non-input-view exit.
#[derive(Clone, Copy)]
pub(super) enum PrePasteInputFence {
    /// Active `headed_delivery` driver: tracks real key-bearing input (`last_key`) and the
    /// `mux-host` viewer watermark without reacting to non-key focus/mouse replies.
    KeyBearing {
        key_mark: Option<Instant>,
        mux_viewer_seq: u64,
        typing_quiet: Duration,
    },
    /// Legacy raw writer (`send_turn`, `/compact`): tracks the full `HumanInputSnapshot`
    /// sequence and `mux-host` viewer watermark.
    HumanSnapshot {
        before: nexus_pty::HumanInputSnapshot,
        typing_quiet: Duration,
    },
}

impl PrePasteInputFence {
    fn expected_mux_viewer_seq(self) -> u64 {
        match self {
            Self::KeyBearing { mux_viewer_seq, .. } => mux_viewer_seq,
            Self::HumanSnapshot { before, .. } => before.mux_viewer_seq,
        }
    }

    fn input_changed(self, terminal: &ScreenModelBackend) -> bool {
        match self {
            Self::KeyBearing {
                key_mark,
                mux_viewer_seq,
                ..
            } => {
                last_key(terminal) != key_mark
                    || terminal.human_input_snapshot().mux_viewer_seq != mux_viewer_seq
            }
            Self::HumanSnapshot { before, .. } => {
                let current = terminal.human_input_snapshot();
                current.seq != before.seq || current.mux_viewer_seq != before.mux_viewer_seq
            }
        }
    }

    fn input_changed_or_active(self, terminal: &ScreenModelBackend, now: Instant) -> bool {
        match self {
            Self::KeyBearing {
                key_mark,
                mux_viewer_seq,
                typing_quiet,
            } => {
                let current_key = last_key(terminal);
                let current_mux = terminal.human_input_snapshot().mux_viewer_seq;
                current_key != key_mark
                    || current_mux != mux_viewer_seq
                    || current_key
                        .is_some_and(|at| now.saturating_duration_since(at) < typing_quiet)
            }
            Self::HumanSnapshot {
                before,
                typing_quiet,
            } => {
                let current = terminal.human_input_snapshot();
                current.seq != before.seq
                    || current.mux_viewer_seq != before.mux_viewer_seq
                    || !super::is_human_input_quiet(current, now, typing_quiet)
            }
        }
    }
}

/// Parameters for the shared pre-paste non-input-view guard.
pub(super) struct PrePasteViewContext<'a> {
    pub input: &'a dyn HarnessInput,
    pub terminal: &'a ScreenModelBackend,
    pub owner: &'a dyn HeadedTurnState,
    pub strategy: TuiSubmitStrategy,
    pub label: &'static str,
    pub yields_to_operator: bool,
    pub allow_open_turn: bool,
    pub ready_deadline: Instant,
    pub max_verify_timeout: Duration,
    pub poll: Duration,
    pub input_fence: PrePasteInputFence,
}

/// Outcome of the shared pre-paste non-input-view guard.
pub(super) enum PrePasteViewOutcome {
    /// Already in the main conversation; proceed normally with zero extra keys.
    MainConversation,
    /// Emitted one fenced Escape and positively confirmed return to main with a rendered composer.
    ReturnedToMain,
    /// Human input or native screen state changed before Escape was written (or human input
    /// arrived while waiting for main); caller should sleep `poll` and re-evaluate.
    Retry { human_input_seen: bool },
}

/// Shared pre-paste non-input-view guard for both the active `headed_delivery` driver (normal
/// bus and operator delivery) and the legacy raw writer (`send_turn` / `/compact`).
///
/// Guarantees that paste bytes are never written into a non-input view:
/// - Main conversation -> `Ok(MainConversation)` with zero keys written.
/// - Subagent view with an active draft -> pre-entry deferred error with zero keys written.
/// - Running or ambiguous non-input view (`exit_key: None`) -> pre-entry deferred error with
///   zero keys written.
/// - Safe completed non-input view (`exit_key: Some(Escape)`) -> revalidates ownership and live
///   view under `raw_write_lane` + `key_write_fence`, emits at most ONE fenced Escape via
///   `begin_automated_delivery_write` (never falling through to an ordinary write on `v2` host
///   rejection), and waits boundedly for positively confirmed `MainConversation` + rendered
///   composer before returning; otherwise fails closed as pre-entry deferred.
pub(super) async fn ensure_main_conversation_view(
    ctx: &PrePasteViewContext<'_>,
    full_screen: &str,
    non_dim: &str,
    attempted_exit: &mut bool,
) -> Result<PrePasteViewOutcome, String> {
    let nexus_pty::TerminalViewState::SubagentTranscript {
        indicator,
        exit_key,
    } = ctx.strategy.inspect_terminal_view(full_screen, non_dim)
    else {
        return Ok(PrePasteViewOutcome::MainConversation);
    };

    if ctx.input_fence.input_changed(ctx.terminal) {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: pausing while you type".into(),
        ));
        return Ok(PrePasteViewOutcome::Retry {
            human_input_seen: true,
        });
    }

    if ctx.strategy.prompt_rendered(full_screen)
        && ctx.strategy.inspect_composer_draft(full_screen, non_dim) != ComposerDraftState::Empty
    {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: subagent view has an active draft; not switching".into(),
        ));
        return Err(headed_pre_entry_deferred_error(format!(
            "{} is showing a subagent transcript view ({indicator}) with an active draft; \
             holding delivery without switching or losing draft",
            ctx.label
        )));
    }

    let Some(key) = exit_key else {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: waiting for the main conversation".into(),
        ));
        return Err(headed_pre_entry_deferred_error(format!(
            "{} is showing a subagent transcript view ({indicator}); \
             holding delivery without a safe return key",
            ctx.label
        )));
    };

    if *attempted_exit {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: terminal is showing a subagent transcript view".into(),
        ));
        return Err(headed_pre_entry_deferred_error(format!(
            "{} is showing a subagent transcript view ({indicator}) and could not confirm \
             return to main conversation; holding delivery",
            ctx.label
        )));
    }

    if ctx
        .input_fence
        .input_changed_or_active(ctx.terminal, Instant::now())
    {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: pausing while you type".into(),
        ));
        return Ok(PrePasteViewOutcome::Retry {
            human_input_seen: true,
        });
    }

    // Never coalesce our exit Escape with a recent daemon interrupt key.
    super::wait_daemon_keys_quiet(ctx.terminal).await;

    let expected_mux_viewer_seq = ctx.input_fence.expected_mux_viewer_seq();
    enum ExitFenceDecision {
        Write(nexus_pty::PendingAutomatedWrite),
        Defer(String),
        Retry { human_input_seen: bool },
    }
    let decision = {
        let _lane = ctx.owner.raw_write_lane().lock().unwrap();
        let _keys = ctx.terminal.lock_key_fence();
        if !ctx.owner.is_current() {
            ExitFenceDecision::Defer(headed_pre_entry_deferred_error(
                "native binding was replaced before the paste",
            ))
        } else if !ctx.terminal.input_screen_available() {
            ExitFenceDecision::Defer(headed_pre_entry_deferred_error(
                "terminal screen evidence is unavailable",
            ))
        } else if ctx.owner.question_open() {
            ExitFenceDecision::Defer(headed_pre_entry_deferred_error(WAITING_ON_A_QUESTION))
        } else if ctx.yields_to_operator && ctx.owner.operator_waiting() {
            ExitFenceDecision::Defer(headed_pre_entry_deferred_error(OPERATOR_FIRST))
        } else if !ctx.allow_open_turn && ctx.owner.has_open_turn() {
            ExitFenceDecision::Defer("native turn is already open".into())
        } else if ctx.owner.has_open_turn() {
            // Never emit raw Escape while a native turn is open: Claude/agy treat bare Escape
            // during an active turn as turn interruption (cancelling in-flight tool calls and
            // background subagents). Defer cleanly until the turn ends or returns to main.
            ExitFenceDecision::Defer(headed_pre_entry_deferred_error(format!(
                "{} is showing a subagent transcript view ({indicator}) while a turn is open; \
                 holding delivery without sending Escape",
                ctx.label
            )))
        } else if ctx.terminal.daemon_keys_quiet_remaining().is_some() {
            ExitFenceDecision::Retry {
                human_input_seen: false,
            }
        } else if ctx
            .input_fence
            .input_changed_or_active(ctx.terminal, Instant::now())
        {
            ExitFenceDecision::Retry {
                human_input_seen: true,
            }
        } else {
            // Revalidate the live screen under the raw write lane + key fence so a native
            // repaint into a dialog, setup screen, running subagent (`esc to stop`), draft, or
            // main view before admission never receives a stale Escape.
            let (live_full, live_non_dim) = ctx.terminal.draft_panes_for(ctx.strategy);
            if ctx.strategy.detect_operator_action(&live_full).is_some()
                || ctx.strategy.blocking_dialog(&live_full).is_some()
            {
                ExitFenceDecision::Retry {
                    human_input_seen: false,
                }
            } else {
                match ctx.strategy.inspect_terminal_view(&live_full, &live_non_dim) {
                    nexus_pty::TerminalViewState::SubagentTranscript {
                        exit_key: Some(live_key),
                        ..
                    } if live_key == key
                        && !(ctx.strategy.prompt_rendered(&live_full)
                            && ctx
                                .strategy
                                .inspect_composer_draft(&live_full, &live_non_dim)
                                != ComposerDraftState::Empty) =>
                    {
                        ExitFenceDecision::Write(ctx.terminal.begin_automated_delivery_write(
                            key.raw_bytes(),
                            expected_mux_viewer_seq,
                        ))
                    }
                    _ => ExitFenceDecision::Retry {
                        human_input_seen: false,
                    },
                }
            }
        }
    };

    let pending_exit = match decision {
        ExitFenceDecision::Write(pending) => pending,
        ExitFenceDecision::Defer(err) => return Err(err),
        ExitFenceDecision::Retry { human_input_seen } => {
            if human_input_seen {
                ctx.terminal.set_waiting_delivery_notice(Some(
                    "bus message waiting: pausing while you type".into(),
                ));
            }
            return Ok(PrePasteViewOutcome::Retry { human_input_seen });
        }
    };

    match pending_exit.wait().await {
        Ok(()) => {
            *attempted_exit = true;
        }
        Err(
            err @ (nexus_pty::PtyError::HumanInputInterrupted { .. }
            | nexus_pty::PtyError::FencedWriteRejected(_)),
        ) => {
            ctx.terminal.set_waiting_delivery_notice(Some(
                "bus message waiting: pausing while you type".into(),
            ));
            return Err(headed_pre_entry_deferred_error(format!(
                "{} subagent view exit rejected before writing ({err})",
                ctx.label
            )));
        }
        Err(other) => return Err(other.to_string()),
    }

    let verify_deadline = ctx.ready_deadline.min(
        Instant::now()
            + ctx
                .max_verify_timeout
                .min(super::HEADED_RAW_SUBAGENT_EXIT_VERIFY_TIMEOUT),
    );
    loop {
        if !ctx.owner.is_current() {
            return Err(headed_pre_entry_deferred_error(
                "native binding was replaced before the paste",
            ));
        }
        if !ctx.input.is_alive() {
            return Err(format!(
                "{} exited while returning from subagent view",
                ctx.label
            ));
        }
        if ctx.owner.question_open() {
            return Err(headed_pre_entry_deferred_error(WAITING_ON_A_QUESTION));
        }
        if ctx.yields_to_operator && ctx.owner.operator_waiting() {
            return Err(headed_pre_entry_deferred_error(OPERATOR_FIRST));
        }
        if ctx.input_fence.input_changed(ctx.terminal) {
            ctx.terminal.set_waiting_delivery_notice(Some(
                "bus message waiting: pausing while you type".into(),
            ));
            return Ok(PrePasteViewOutcome::Retry {
                human_input_seen: true,
            });
        }
        if ctx.terminal.input_screen_available() {
            let (after_full, after_non_dim) = ctx.terminal.draft_panes_for(ctx.strategy);
            if ctx
                .strategy
                .inspect_terminal_view(&after_full, &after_non_dim)
                == nexus_pty::TerminalViewState::MainConversation
                && ctx.strategy.prompt_rendered(&after_full)
            {
                return Ok(PrePasteViewOutcome::ReturnedToMain);
            }
        }
        let remaining = verify_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        tokio::time::sleep(ctx.poll.min(remaining)).await;
    }

    if ctx.input_fence.input_changed(ctx.terminal) {
        ctx.terminal.set_waiting_delivery_notice(Some(
            "bus message waiting: pausing while you type".into(),
        ));
        return Ok(PrePasteViewOutcome::Retry {
            human_input_seen: true,
        });
    }
    ctx.terminal.set_waiting_delivery_notice(Some(
        "bus message waiting: terminal is showing a subagent transcript view".into(),
    ));
    Err(headed_pre_entry_deferred_error(format!(
        "{} is showing a subagent transcript view ({indicator}) and could not confirm \
         return to main conversation; holding delivery",
        ctx.label
    )))
}

/// Wait until the main composer is writable (exiting a safe completed non-input view via one
/// fenced Escape when needed): returns the keystroke mark and mux viewer watermark it was read
/// under and the readable human draft it holds, if any.
async fn writable_composer(
    target: &DeliveryTarget<'_>,
    timing: DeliveryTiming,
) -> Result<(Option<Instant>, u64, Option<String>), String> {
    let deadline = prewrite_deadline().map_or(Instant::now() + timing.prompt_ready, |limit| {
        limit.min(Instant::now() + timing.prompt_ready)
    });
    let mut waiting: String;
    let mut attempted_view_exit = false;
    loop {
        if !target.owner.is_current() {
            return Err(headed_pre_entry_deferred_error(
                "native binding was replaced before the paste",
            ));
        }
        if !target.input.is_alive() {
            return Err(format!(
                "{} exited before its input prompt rendered",
                target.label
            ));
        }
        if !target.terminal.input_screen_available() {
            return Err(headed_pre_entry_deferred_error(
                "terminal screen evidence is unavailable",
            ));
        }
        if target.owner.question_open() {
            return Err(headed_pre_entry_deferred_error(WAITING_ON_A_QUESTION));
        }
        if target.yields_to_operator && target.owner.operator_waiting() {
            return Err(headed_pre_entry_deferred_error(OPERATOR_FIRST));
        }
        let key_mark = last_key(target.terminal);
        let expected_mux_viewer_seq = target.terminal.human_input_snapshot().mux_viewer_seq;
        if key_mark.is_some_and(|at| at.elapsed() < timing.typing_quiet) {
            waiting = format!(
                "{} held while human typing remained active for {}s",
                target.label,
                timing.prompt_ready.as_secs()
            );
            target.terminal.set_waiting_delivery_notice(Some(
                "bus message waiting: pausing while you type".into(),
            ));
        } else {
            let (full, non_dim) = target.terminal.draft_panes_for(target.strategy);
            if let Some(action) = target.strategy.detect_operator_action(&full) {
                target.terminal.set_waiting_delivery_notice(Some(format!(
                    "operator action required: {action}"
                )));
                return Err(headed_operator_action_deferred_error(action));
            }
            if let Some(dialog) = target.strategy.blocking_dialog(&full) {
                // A question the broker may not track: never key into it, never read its
                // options as a draft.
                target.terminal.set_waiting_delivery_notice(Some(format!(
                    "bus message waiting: {WAITING_ON_A_QUESTION}"
                )));
                return Err(headed_pre_entry_deferred_error(format!(
                    "{WAITING_ON_A_QUESTION}: {dialog}"
                )));
            }
            let view_ctx = PrePasteViewContext {
                input: target.input,
                terminal: target.terminal,
                owner: target.owner,
                strategy: target.strategy,
                label: target.label,
                yields_to_operator: target.yields_to_operator,
                allow_open_turn: true,
                ready_deadline: deadline,
                max_verify_timeout: timing.prompt_ready,
                poll: timing.poll,
                input_fence: PrePasteInputFence::KeyBearing {
                    key_mark,
                    mux_viewer_seq: expected_mux_viewer_seq,
                    typing_quiet: timing.typing_quiet,
                },
            };
            match ensure_main_conversation_view(
                &view_ctx,
                &full,
                &non_dim,
                &mut attempted_view_exit,
            )
            .await?
            {
                PrePasteViewOutcome::MainConversation => {}
                PrePasteViewOutcome::ReturnedToMain => continue,
                PrePasteViewOutcome::Retry { .. } => {
                    if Instant::now() >= deadline {
                        return Err(headed_pre_entry_deferred_error(format!(
                            "{} held while terminal view or human input settled",
                            target.label
                        )));
                    }
                    tokio::time::sleep(timing.poll).await;
                    continue;
                }
            }
            if target.strategy.prompt_rendered(&full) {
                match composer_state(target) {
                    ComposerDraftState::Empty => {
                        return Ok((key_mark, expected_mux_viewer_seq, None));
                    }
                    ComposerDraftState::Readable(draft) => {
                        return Ok((key_mark, expected_mux_viewer_seq, Some(draft)));
                    }
                    ComposerDraftState::Uncertain(reason) => {
                        target.terminal.set_waiting_delivery_notice(Some(format!(
                            "bus message waiting: {reason}"
                        )));
                        waiting = format!(
                            "{} composer draft cannot be read with certainty ({reason}); \
                             holding delivery without clearing or submitting",
                            target.label
                        );
                    }
                }
            } else {
                target.terminal.set_waiting_delivery_notice(Some(
                    "bus message waiting: harness input prompt not ready yet".into(),
                ));
                waiting = format!(
                    "{} input prompt never rendered within {}s",
                    target.label,
                    timing.prompt_ready.as_secs()
                );
            }
        }
        if Instant::now() >= deadline {
            let full = target.terminal.contents();
            let prompt_rendered = target.strategy.prompt_rendered(&full);
            let cursor = target.terminal.cursor_state_for_input();
            tracing::warn!(
                label = target.label,
                waiting = %waiting,
                cursor_row = ?cursor.map(|(row, _, _)| row),
                cursor_col = ?cursor.map(|(_, col, _)| col),
                hide_cursor = ?cursor.map(|(_, _, hidden)| hidden),
                prompt_rendered,
                "headed composer wait timed out before paste"
            );
            return Err(headed_pre_entry_deferred_error(waiting));
        }
        tokio::time::sleep(timing.poll).await;
    }
}

/// Shared bounded-wait state when our unsubmitted paste (`enters == 0`, no genuine
/// dialog/question) sits in an unreadable or unavailable composer. Surfaces the operator notice
/// immediately, arms `'delivery stuck'` at `unreadable_alert_after`, and fails closed as uncertain
/// at `unreadable_hold` instead of hanging forever.
#[derive(Default)]
struct UnreadableHoldState {
    notice_shown: bool,
    stuck_reported: bool,
    alert_at: Option<Instant>,
    hard_deadline: Option<Instant>,
}

impl UnreadableHoldState {
    fn step(
        &mut self,
        target: &DeliveryTarget<'_>,
        timing: DeliveryTiming,
        now: Instant,
    ) -> Result<(), String> {
        if !self.notice_shown {
            self.notice_shown = true;
            tracing::warn!(
                label = target.label,
                "our paste waits in a composer that cannot be read; holding it \
                 boundedly until the composer reads again or the operator presses Enter"
            );
            target
                .terminal
                .set_waiting_delivery_notice(Some(UNREADABLE_COMPOSER_NOTICE.into()));
            self.alert_at = Some(now + timing.unreadable_alert_after);
            self.hard_deadline = Some(now + timing.unreadable_hold);
        }
        signal_held();
        if !self.stuck_reported && self.alert_at.is_some_and(|at| now >= at) {
            self.stuck_reported = true;
            target
                .terminal
                .set_delivery_stuck(Some("delivery stuck: composer unreadable".into()));
        }
        if self.hard_deadline.is_some_and(|at| now >= at) {
            self.stuck_reported = true;
            target.terminal.set_delivery_stuck(Some(
                "delivery stuck: composer unreadable past deadline".into(),
            ));
            return Err(headed_delivery_uncertain_error(
                "composer remained unreadable after paste; delivery stuck past deadline",
            ));
        }
        Ok(())
    }

    fn clear(&mut self, target: &DeliveryTarget<'_>) {
        if self.notice_shown {
            self.notice_shown = false;
            target.terminal.set_waiting_delivery_notice(None);
        }
        if self.stuck_reported {
            self.stuck_reported = false;
            target.terminal.set_delivery_stuck(None);
        }
        self.alert_at = None;
        self.hard_deadline = None;
    }
}

/// Press Enter for our paste until a receipt confirms it. Never writes the text again.
///
/// The composer was empty before our paste and no real keystroke has arrived since, so any ink
/// in it is our paste however the TUI renders it (inline, split placeholders, scrolled). Enter
/// is pressed only while that ink is visible and no question or dialog owns the keyboard. A
/// question or dialog, before or after our Enter, is waited out without a deadline and our
/// paste is never taken back under it (its removal keys would go to the question); Enter is
/// pressed once it settles. Keystrokes while it covers the composer answer it, not the
/// composer: they keep ownership only if the composer then still shows exactly our paste.
///
/// Returns the outcome, the key mark the driver finished under, and whether any displaced draft
/// was already restored or saved under the pre-Enter gate.
#[allow(clippy::too_many_arguments)]
async fn submit_paste(
    target: &DeliveryTarget<'_>,
    evidence: &DeliveryEvidence<'_>,
    timing: DeliveryTiming,
    written: &str,
    key_mark: Option<Instant>,
    mut expected_mux_viewer_seq: u64,
    queued_before: &[String],
    mut pre_enter_gate: Option<nexus_pty::PreEnterPasteGuard>,
    displaced_draft: Option<&str>,
) -> (Result<Delivered, String>, Option<Instant>, u64, bool) {
    let mut key_mark = key_mark;
    let mut enters = 0usize;
    let mut next_enter = Instant::now() + timing.paste_settle;
    // Before the first Enter: until the paste must show. After one: until a receipt is due.
    // Restarted when a hold ends.
    let mut deadline = Instant::now() + timing.paste_visible;
    let mut held = false;
    let mut unreadable_hold = UnreadableHoldState::default();
    let begin_hold = |held: &mut bool| {
        *held = true;
        signal_held();
    };
    loop {
        if !target.owner.is_current() {
            drop(pre_enter_gate);
            return (
                Err(headed_delivery_uncertain_error(
                    "native binding was replaced after the paste; delivery outcome unknown",
                )),
                key_mark,
                expected_mux_viewer_seq,
                false,
            );
        }
        if !target.input.is_alive() {
            drop(pre_enter_gate);
            return (
                Err(headed_delivery_uncertain_error(format!(
                    "{} exited after the paste; delivery outcome unknown",
                    target.label
                ))),
                key_mark,
                expected_mux_viewer_seq,
                false,
            );
        }
        let (full_pane, ink, dialog) = poll_screen_state(target, written);
        let hold = dialog || target.owner.question_open();
        let now = Instant::now();
        if matches!(ink, ComposerInk::Ink | ComposerInk::Empty) {
            unreadable_hold.clear(target);
        }
        if hold || unreadable_hold.notice_shown {
            // Never hold dialog/question keys or block attached typing on an unreadable screen.
            pre_enter_gate = None;
        }
        if pre_enter_gate
            .as_ref()
            .is_some_and(|gate| gate.is_interrupted())
            && enters == 0
            && !hold
        {
            return yield_pre_enter_paste(
                target,
                timing,
                written,
                expected_mux_viewer_seq,
                pre_enter_gate,
                displaced_draft,
            )
            .await;
        }
        if last_key(target.terminal) != key_mark {
            if hold && ink != ComposerInk::Ink {
                // Keystrokes answer the dialog covering the composer, not the composer.
                begin_hold(&mut held);
                tokio::time::sleep(timing.poll).await;
                continue;
            }
            if held && matches!(ink, ComposerInk::Hidden | ComposerInk::Unclear) {
                // The dialog just closed and the composer has not repainted yet: judge the keys
                // on a readable frame.
                tokio::time::sleep(timing.poll).await;
                continue;
            }
            if held
                && ink == ComposerInk::Ink
                && full_pane
                    .as_deref()
                    .is_some_and(|screen| target.strategy.composer_holds_paste(screen, written))
            {
                // Answered from the keyboard; the composer still shows exactly our paste.
                key_mark = last_key(target.terminal);
                expected_mux_viewer_seq = target.terminal.human_input_snapshot().mux_viewer_seq;
                if enters == 0 {
                    // The keys answered the dialog, not our paste: from this mark on, again no
                    // receipt binds before our own Enter (an identical submit under way is still
                    // someone else's).
                    let keys = target.terminal.key_input_probe();
                    let mark = key_mark;
                    target
                        .owner
                        .paste_awaits_enter(written, Arc::new(move || keys() != mark));
                }
            } else {
                // Fallback when human typing bypassed the pre-Enter gate: hand ownership of the
                // composer to the operator and never send Enter on our paste.
                drop(pre_enter_gate);
                let result = submit_with_operator_text(
                    target,
                    evidence,
                    timing,
                    written,
                    enters,
                    unreadable_hold,
                )
                .await;
                return (
                    result,
                    last_key(target.terminal),
                    target.terminal.human_input_snapshot().mux_viewer_seq,
                    false,
                );
            }
        }
        let accepted = (evidence.accepted)();
        match ink {
            ComposerInk::Ink => {
                crate::daemon::prompt_timing::record_composer_verified();
                // A receipt binds to this input only after our first Enter (see
                // `HeadedTurnState::paste_awaits_enter`); one after it is ours even if the screen
                // still paints the text.
                if accepted && enters > 0 {
                    drop(pre_enter_gate);
                    wait_briefly_for_post_accept_clear(target, key_mark, written).await;
                    return (
                        Ok(Delivered::Accepted),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
                if hold {
                    // Never press Enter into a question, and never take our paste back under
                    // one: hold it with no deadline and press Enter once it settles.
                    unreadable_hold.clear(target);
                    begin_hold(&mut held);
                } else {
                    if held {
                        held = false;
                        next_enter = now + timing.paste_settle;
                    }
                    if now >= next_enter {
                        if enters > timing.max_enter_retries {
                            drop(pre_enter_gate);
                            // The composer proves the Enters were not taken.
                            let error = if remove_own_paste(
                                target,
                                key_mark,
                                expected_mux_viewer_seq,
                                timing,
                                written,
                            )
                            .await
                            {
                                headed_pre_entry_deferred_error(format!(
                                    "{} composer kept the paste through {enters} Enter \
                                         presses; it was removed and nothing was submitted",
                                    target.label
                                ))
                            } else {
                                headed_delivery_uncertain_error(format!(
                                    "{enters} Enter presses left the paste in the composer \
                                         and it could not be removed; delivery outcome unknown"
                                ))
                            };
                            return (Err(error), key_mark, expected_mux_viewer_seq, false);
                        }
                        let first = enters == 0;
                        let sent =
                            owned_fenced_write(target, key_mark, expected_mux_viewer_seq, || {
                                if composer_ink_for_paste(target, written) != ComposerInk::Ink
                                    || target.owner.question_open()
                                    || (first
                                        && pre_enter_gate
                                            .as_ref()
                                            .is_some_and(|gate| !gate.is_active_unrevoked()))
                                {
                                    return Ok(FencedWriteAction::Skip(false));
                                }
                                if first {
                                    // From here on a receipt may bind to this input.
                                    target.owner.enter_pressed(written);
                                }
                                Ok(FencedWriteAction::Bytes {
                                    bytes: b"\r".to_vec(),
                                    value: true,
                                })
                            })
                            .await;
                        match sent {
                            Some(Ok(true)) => {
                                if first {
                                    crate::daemon::prompt_timing::record_enter_sent();
                                    pre_enter_gate = None;
                                }
                                enters += 1;
                                next_enter = Instant::now() + timing.enter_retry;
                                deadline = Instant::now() + timing.receipt_wait;
                            }
                            Some(Ok(false)) => {}
                            None => {
                                // If mux viewer watermark changed without updating `last_key` (e.g.
                                // pending non-key ViewerInput or incoherent stream), fail closed
                                // when mux viewer sequence advanced.
                                if target.terminal.human_input_snapshot().mux_viewer_seq
                                    != expected_mux_viewer_seq
                                {
                                    drop(pre_enter_gate);
                                    return (
                                        Err(headed_delivery_uncertain_error(
                                            "Enter write aborted: mux viewer input watermark changed",
                                        )),
                                        key_mark,
                                        expected_mux_viewer_seq,
                                        false,
                                    );
                                }
                            }
                            Some(Err(FencedWriteError::Prepare(error))) => {
                                drop(pre_enter_gate);
                                return (
                                    Err(headed_delivery_uncertain_error(format!(
                                        "Enter write failed: {error}"
                                    ))),
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    false,
                                );
                            }
                            Some(Err(FencedWriteError::Fenced(error))) => {
                                drop(pre_enter_gate);
                                return (
                                    Err(headed_delivery_uncertain_error(format!(
                                        "Enter write failed: {error}"
                                    ))),
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    false,
                                );
                            }
                        }
                    }
                }
            }
            ComposerInk::Empty if enters == 0 => {
                // The paste has not painted yet; never wait here without a deadline.
                if now >= deadline {
                    drop(pre_enter_gate);
                    // No Enter was sent and nothing of ours remains: safe to retry later.
                    return (
                        Err(headed_pre_entry_deferred_error(format!(
                            "{} paste did not appear in the composer; nothing was submitted",
                            target.label
                        ))),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
            }
            ComposerInk::Empty => {
                if queue_grew(target, evidence, written, queued_before) {
                    return (
                        Ok(Delivered::Queued),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
                if accepted {
                    return (
                        Ok(Delivered::Accepted),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
                if hold {
                    // A question or dialog the broker tracks may stay open longer than any
                    // caller's bound: keep waiting for the native JSON receipt.
                    unreadable_hold.clear(target);
                    begin_hold(&mut held);
                    deadline = now + timing.receipt_wait;
                } else if now >= deadline {
                    return (
                        Err(headed_delivery_uncertain_error(format!(
                            "the paste left the composer after Enter but no receipt arrived \
                             within {}s; delivery outcome unknown",
                            timing.receipt_wait.as_secs()
                        ))),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
            }
            ComposerInk::Hidden | ComposerInk::Unclear => {
                if enters > 0 && accepted {
                    // Our Enter was taken (a tool permission may already cover the composer).
                    return (
                        Ok(Delivered::Accepted),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
                if hold {
                    // A genuine question or dialog holds without a deadline; reset unreadability
                    // timers so recovery gets a fresh window once the question closes.
                    unreadable_hold.clear(target);
                    begin_hold(&mut held);
                    deadline = now
                        + if enters == 0 {
                            timing.paste_visible
                        } else {
                            timing.receipt_wait
                        };
                } else if enters == 0 {
                    // No Enter yet and our paste may sit in an unreadable or unavailable composer:
                    // keep `pre_enter_gate` through `paste_visible`, then drop it, show the notice,
                    // surface `'delivery stuck'` at `unreadable_alert_after`, and fail closed at
                    // `unreadable_hold` instead of waiting forever.
                    if now >= deadline {
                        pre_enter_gate = None;
                        if let Err(error) = unreadable_hold.step(target, timing, now) {
                            return (Err(error), key_mark, expected_mux_viewer_seq, false);
                        }
                    }
                } else if now >= deadline {
                    return (
                        Err(headed_delivery_uncertain_error(format!(
                            "{} composer is not readable after Enter and no receipt arrived; \
                             delivery outcome unknown",
                            target.label
                        ))),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
            }
        }
        let sleep_for = if enters == 0 && ink == ComposerInk::Ink && !hold && now < next_enter {
            timing
                .poll
                .min(next_enter.saturating_duration_since(Instant::now()))
        } else {
            timing.poll
        };
        if sleep_for.is_zero() {
            continue;
        }
        if enters > 0 {
            if let Some(notify) = target.owner.submission_notify() {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !(evidence.accepted)() {
                    let _ = tokio::time::timeout(sleep_for, notified).await;
                }
                continue;
            }
        }
        match &pre_enter_gate {
            Some(gate) => {
                tokio::select! {
                    () = tokio::time::sleep(sleep_for) => {}
                    () = gate.wait_interrupted() => {}
                }
            }
            None => tokio::time::sleep(sleep_for).await,
        }
    }
}

/// Wait briefly after an accepted Enter if the screen mirror still shows `ComposerInk::Ink`, so
/// the TUI's clear frame lands before the caller releases the input lane for the next delivery.
async fn wait_briefly_for_post_accept_clear(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    written: &str,
) {
    let deadline = Instant::now() + POST_ACCEPT_CLEAR_WAIT;
    while Instant::now() < deadline {
        if !target.owner.is_current()
            || last_key(target.terminal) != key_mark
            || composer_ink_for_paste(target, written) != ComposerInk::Ink
        {
            return;
        }
        tokio::time::sleep(POST_ACCEPT_CLEAR_POLL).await;
    }
}

/// Attached human keystrokes arrived while our paste was unsubmitted (`enters == 0`) behind
/// `pre_enter_gate`. Wait briefly for the paste to paint if needed, clear ONLY our untouched
/// paste, restore any displaced draft, and release the gate so the operator's typing lands cleanly
/// into a unmixed composer while our bus delivery defers for safe retry.
pub(super) async fn yield_pre_enter_paste(
    target: &DeliveryTarget<'_>,
    timing: DeliveryTiming,
    written: &str,
    expected_mux_viewer_seq: u64,
    pre_enter_gate: Option<PreEnterPasteGuard>,
    displaced_draft: Option<&str>,
) -> (Result<Delivered, String>, Option<Instant>, u64, bool) {
    let save_displaced = || {
        if let Some(draft) = displaced_draft {
            target.terminal.save_draft_for_operator(draft);
        }
    };
    let Some(gate) = pre_enter_gate else {
        save_displaced();
        return (
            Err(headed_delivery_uncertain_error(
                "pre-Enter paste gate missing while clearing interrupted bus paste; delivery outcome unknown",
            )),
            last_key(target.terminal),
            expected_mux_viewer_seq,
            displaced_draft.is_some(),
        );
    };

    let paint_deadline = Instant::now() + timing.paste_settle.max(Duration::from_millis(350));
    let paint_poll = timing.poll.min(Duration::from_millis(20));
    while composer_ink_for_paste(target, written) == ComposerInk::Empty
        && Instant::now() < paint_deadline
    {
        if !gate.is_active_unrevoked()
            || !target.owner.is_current()
            || !target.input.is_alive()
            || dialog_open(target).is_some()
            || target.owner.question_open()
        {
            break;
        }
        tokio::time::sleep(paint_poll).await;
    }

    if !gate.is_active_unrevoked()
        || !target.owner.is_current()
        || !target.input.is_alive()
        || dialog_open(target).is_some()
        || target.owner.question_open()
    {
        save_displaced();
        drop(gate);
        return (
            Err(headed_delivery_uncertain_error(
                "pre-Enter paste gate revoked or composer state changed while clearing interrupted bus paste; delivery outcome unknown",
            )),
            last_key(target.terminal),
            expected_mux_viewer_seq,
            true,
        );
    }

    match composer_ink_for_paste(target, written) {
        ComposerInk::Ink => {
            if !clear_composer_under_gate_inner(
                target,
                &gate,
                expected_mux_viewer_seq,
                timing,
                written.lines().count(),
                Some(written),
            )
            .await
            {
                save_displaced();
                drop(gate);
                return (
                    Err(headed_delivery_uncertain_error(
                        "could not clear interrupted bus paste; delivery outcome unknown",
                    )),
                    last_key(target.terminal),
                    expected_mux_viewer_seq,
                    true,
                );
            }
        }
        ComposerInk::Empty => {}
        ComposerInk::Hidden | ComposerInk::Unclear => {
            save_displaced();
            drop(gate);
            return (
                Err(headed_delivery_uncertain_error(
                    "composer unreadable while clearing interrupted bus paste; delivery outcome unknown",
                )),
                last_key(target.terminal),
                expected_mux_viewer_seq,
                true,
            );
        }
    }

    if !gate.is_active_unrevoked() {
        save_displaced();
        drop(gate);
        return (
            Err(headed_delivery_uncertain_error(
                "pre-Enter paste gate revoked before releasing composer; delivery outcome unknown",
            )),
            last_key(target.terminal),
            expected_mux_viewer_seq,
            true,
        );
    }

    let mut draft_restored = false;
    if let Some(draft) = displaced_draft {
        if !restore_draft_under_gate(target, &gate, expected_mux_viewer_seq, draft, timing).await {
            drop(gate);
            return (
                Err(headed_delivery_uncertain_error(
                    "could not restore displaced draft before gate revocation; delivery outcome unknown",
                )),
                last_key(target.terminal),
                expected_mux_viewer_seq,
                true,
            );
        }
        draft_restored = true;
    }

    if !gate.is_active_unrevoked() {
        if !draft_restored {
            save_displaced();
        }
        drop(gate);
        return (
            Err(headed_delivery_uncertain_error(
                "pre-Enter paste gate revoked before yielding composer; delivery outcome unknown",
            )),
            last_key(target.terminal),
            expected_mux_viewer_seq,
            true,
        );
    }

    drop(gate);
    (
        Err(headed_pre_entry_deferred_error(format!(
            "{} operator typed right after paste; removed bus paste and yielded composer",
            target.label
        ))),
        last_key(target.terminal),
        expected_mux_viewer_seq,
        true,
    )
}

/// Fallback when the operator typed into the composer holding our paste without hitting the
/// pre-Enter gate: the composer is theirs to edit and submit, so we NEVER press Enter, never
/// clear their text, and never write ours again.
///
/// Delivered if the operator submits it themselves (`(evidence.accepted)()`), or if our prior
/// Enter (`enters > 0`) already took it into the queue/turn. If our paste is removed, clears
/// without a receipt, or sits unsent after keys pause for `typing_quiet`, settles as outcome
/// unknown, never replayed.
async fn submit_with_operator_text(
    target: &DeliveryTarget<'_>,
    evidence: &DeliveryEvidence<'_>,
    timing: DeliveryTiming,
    written: &str,
    enters: usize,
    mut unreadable_hold: UnreadableHoldState,
) -> Result<Delivered, String> {
    // The composer is the operator's to edit while they type or a genuine question holds.
    signal_held();
    let queued_before = queued_entries(target, evidence);
    let mut key_mark = last_key(target.terminal);
    let entered_at = Instant::now();
    // Since when our paste has not been visible (composer cleared or unreadable).
    let mut unseen_since: Option<Instant> = None;
    let mut removed_since: Option<Instant> = None;
    loop {
        if !target.owner.is_current() {
            return Err(headed_delivery_uncertain_error(
                "native binding was replaced after the paste; delivery outcome unknown",
            ));
        }
        if !target.input.is_alive() {
            return Err(headed_delivery_uncertain_error(format!(
                "{} exited after the paste; delivery outcome unknown",
                target.label
            )));
        }
        let latest = last_key(target.terminal);
        if latest != key_mark {
            key_mark = latest;
        }
        let now = Instant::now();
        let (full_pane, ink, dialog) = poll_screen_state(target, written);
        if matches!(ink, ComposerInk::Ink | ComposerInk::Empty) {
            unreadable_hold.clear(target);
        }
        let kept = ink == ComposerInk::Ink
            && full_pane
                .as_deref()
                .is_some_and(|screen| target.strategy.composer_keeps_paste(screen, written));
        // A receipt while our untouched-by-Enter paste still shows belongs to another submit
        // of the same text.
        if (evidence.accepted)() && (!kept || enters > 0) {
            if ink == ComposerInk::Ink {
                wait_briefly_for_post_accept_clear(target, key_mark, written).await;
            }
            return Ok(Delivered::Accepted);
        }
        if dialog || target.owner.question_open() {
            // Never key into a question; resume once it settles, no deadline.
            unseen_since = None;
            removed_since = None;
            unreadable_hold.clear(target);
            tokio::time::sleep(timing.poll).await;
            continue;
        }
        match ink {
            ComposerInk::Ink if kept => {
                unseen_since = None;
                removed_since = None;
                let idle_elapsed = key_mark.map_or_else(|| entered_at.elapsed(), |at| at.elapsed());
                let idle_limit = if enters > 0 {
                    timing.receipt_wait
                } else {
                    timing.typing_quiet
                };
                if idle_elapsed >= idle_limit {
                    return Err(headed_delivery_uncertain_error(
                        "the operator typed into the composer holding our paste and paused without \
                         submitting; delivery outcome unknown",
                    ));
                }
            }
            ComposerInk::Ink => {
                // The composer shows text, but not our paste: the operator removed it.
                unseen_since = None;
                let removed_started = *removed_since.get_or_insert(now);
                if now.duration_since(removed_started) >= OPERATOR_REMOVED_CONFIRM_WINDOW {
                    return Err(headed_delivery_uncertain_error(
                        "the operator removed our paste from the composer they typed into; \
                         delivery outcome unknown",
                    ));
                }
            }
            ComposerInk::Empty => {
                removed_since = None;
                if enters > 0 && queue_grew(target, evidence, written, &queued_before) {
                    return Ok(Delivered::Queued);
                }
                let since = *unseen_since.get_or_insert(now);
                if now.duration_since(since) >= timing.receipt_wait {
                    return Err(headed_delivery_uncertain_error(format!(
                        "the composer holding our paste and the operator's text cleared but no \
                         receipt arrived within {}s; delivery outcome unknown",
                        timing.receipt_wait.as_secs()
                    )));
                }
            }
            ComposerInk::Hidden | ComposerInk::Unclear if enters == 0 => {
                // Nothing of ours was submitted and our paste may still sit, unsent, in an
                // unreadable or unavailable composer: show the notice and bound the wait cleanly.
                removed_since = None;
                unseen_since = None;
                unreadable_hold.step(target, timing, now)?;
            }
            ComposerInk::Hidden | ComposerInk::Unclear => {
                removed_since = None;
                let since = *unseen_since.get_or_insert(now);
                if now.duration_since(since) >= timing.receipt_wait {
                    return Err(headed_delivery_uncertain_error(format!(
                        "{} composer the operator typed into is not readable and no receipt \
                         arrived; delivery outcome unknown",
                        target.label
                    )));
                }
            }
        }
        tokio::time::sleep(timing.poll).await;
    }
}

/// Write raw bytes while holding an active, unrevoked pre-Enter gate under `raw_write_lane` +
/// `key_write_fence` and host mux-viewer watermark fencing. Returns `false` if the gate was
/// revoked or ownership/readiness changed.
async fn gate_write(
    target: &DeliveryTarget<'_>,
    gate: &PreEnterPasteGuard,
    expected_mux_viewer_seq: u64,
    bytes: &[u8],
) -> bool {
    let pending = {
        let _lane = target.owner.raw_write_lane().lock().unwrap();
        let _keys = target.terminal.lock_key_fence();
        if !gate.is_active_unrevoked()
            || !target.owner.is_current()
            || !target.terminal.input_screen_available()
            || target.terminal.daemon_keys_quiet_remaining().is_some()
            || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
            || dialog_open(target).is_some()
            || target.owner.question_open()
        {
            return false;
        }
        target
            .terminal
            .begin_automated_delivery_write(bytes, expected_mux_viewer_seq)
    };
    pending.wait().await.is_ok()
}

/// Clear our untouched paste while the pre-Enter gate holds attached human keystrokes out of
/// the PTY. Uses `raw_write_lane` + `key_write_fence` without rejecting on `last_key`, since
/// `record_key_input()` already recorded the arriving keystroke behind the gate. Bails `false`
/// immediately if the gate is revoked.
pub(super) async fn clear_composer_under_gate(
    target: &DeliveryTarget<'_>,
    gate: &PreEnterPasteGuard,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
) -> bool {
    clear_composer_under_gate_inner(target, gate, expected_mux_viewer_seq, timing, lines, None)
        .await
}

async fn clear_composer_under_gate_inner(
    target: &DeliveryTarget<'_>,
    gate: &PreEnterPasteGuard,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
    owned_paste: Option<&str>,
) -> bool {
    let max_steps = (lines.max(1) * 3).max(6);
    let deadline = Instant::now() + Duration::from_secs(2);
    let poll = timing.poll.min(Duration::from_millis(50));
    let settle = timing.paste_settle.min(Duration::from_millis(50));
    for _ in 0..max_steps {
        if !gate.is_active_unrevoked() {
            return false;
        }
        if composer_cleared(target, owned_paste) {
            return true;
        }
        if !gate_write(target, gate, expected_mux_viewer_seq, &[0x01]).await {
            return false;
        }
        tokio::time::sleep(settle).await;
        if !gate_write(target, gate, expected_mux_viewer_seq, &[0x0b]).await {
            return false;
        }
        tokio::time::sleep(poll).await;
        if !gate.is_active_unrevoked() {
            return false;
        }
        if composer_cleared(target, owned_paste) {
            return true;
        }
        if !gate_write(target, gate, expected_mux_viewer_seq, &[0x15]).await
            || !gate_write(target, gate, expected_mux_viewer_seq, &[0x7f]).await
        {
            return false;
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(poll).await;
    }
    gate.is_active_unrevoked() && composer_cleared(target, owned_paste)
}

/// Restore a displaced human draft into the now-empty composer before releasing the pre-Enter
/// gate, so the held human keystrokes append cleanly to their own draft. Saves for local recovery
/// and returns `false` if the gate was revoked or the composer is not empty.
pub(super) async fn restore_draft_under_gate(
    target: &DeliveryTarget<'_>,
    gate: &PreEnterPasteGuard,
    expected_mux_viewer_seq: u64,
    draft: &str,
    timing: DeliveryTiming,
) -> bool {
    let paste = bracketed_paste(draft);
    let pending = {
        let _lane = target.owner.raw_write_lane().lock().unwrap();
        let _keys = target.terminal.lock_key_fence();
        if gate.is_active_unrevoked()
            && target.owner.is_current()
            && target.terminal.input_screen_available()
            && target.terminal.daemon_keys_quiet_remaining().is_none()
            && target.terminal.human_input_snapshot().mux_viewer_seq == expected_mux_viewer_seq
            && dialog_open(target).is_none()
            && !target.owner.question_open()
            && composer_state(target) == ComposerDraftState::Empty
        {
            Some(
                target
                    .terminal
                    .begin_automated_delivery_write(&paste, expected_mux_viewer_seq),
            )
        } else {
            None
        }
    };
    let restored = match pending {
        Some(pending) => pending.wait().await.is_ok(),
        None => false,
    };
    if restored {
        tokio::time::sleep(timing.paste_settle.min(Duration::from_millis(100))).await;
        target.terminal.set_waiting_delivery_notice(None);
        true
    } else {
        target.terminal.save_draft_for_operator(draft);
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClearComposerOutcome {
    Cleared,
    NotAttempted,
    Unconfirmed,
}

impl ClearComposerOutcome {
    fn failed(write_attempted: bool) -> Self {
        if write_attempted {
            Self::Unconfirmed
        } else {
            Self::NotAttempted
        }
    }
}

/// Keep the existing boolean contract for paste removal/recovery callers.
async fn clear_composer(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
    owned_paste: Option<&str>,
) -> bool {
    clear_composer_attempt(
        target,
        key_mark,
        expected_mux_viewer_seq,
        timing,
        lines,
        owned_paste,
    )
    .await
        == ClearComposerOutcome::Cleared
}

/// A failed clear is untouched only if no terminal write callback was entered.
/// Screen coherence/revision alone cannot prove that a post-write repaint has arrived.
async fn clear_composer_attempt(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
    owned_paste: Option<&str>,
) -> ClearComposerOutcome {
    let max_steps = (lines.max(1) * 3).max(6);
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut write_attempted = false;
    let mut key = async |bytes: &'static [u8]| {
        matches!(
            owned_fenced_write(target, key_mark, expected_mux_viewer_seq, || {
                // The local fence has admitted this write. A failed enqueue or
                // acknowledgement cannot prove that the editor stayed intact.
                write_attempted = true;
                Ok(FencedWriteAction::Bytes {
                    bytes: bytes.to_vec(),
                    value: (),
                })
            })
            .await,
            Some(Ok(()))
        )
    };
    for _ in 0..max_steps {
        if composer_cleared(target, owned_paste) {
            return ClearComposerOutcome::Cleared;
        }
        if !key(&[0x01]).await {
            return ClearComposerOutcome::failed(write_attempted);
        }
        tokio::time::sleep(timing.paste_settle).await;
        if !key(&[0x0b]).await {
            return ClearComposerOutcome::failed(write_attempted);
        }
        tokio::time::sleep(timing.poll).await;
        if composer_cleared(target, owned_paste) {
            return ClearComposerOutcome::Cleared;
        }
        if !key(&[0x15]).await || !key(&[0x7f]).await {
            return ClearComposerOutcome::failed(write_attempted);
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(timing.poll).await;
    }
    if composer_cleared(target, owned_paste) {
        ClearComposerOutcome::Cleared
    } else {
        ClearComposerOutcome::failed(write_attempted)
    }
}

/// Remove our own paste: the composer ink, under the same key fence that makes it ours. True
/// when the composer ends empty.
async fn remove_own_paste(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    written: &str,
) -> bool {
    match composer_ink_for_paste(target, written) {
        ComposerInk::Empty => true,
        ComposerInk::Ink if last_key(target.terminal) == key_mark => {
            clear_composer(
                target,
                key_mark,
                expected_mux_viewer_seq,
                timing,
                written.lines().count(),
                Some(written),
            )
            .await
        }
        _ => false,
    }
}

/// Put a displaced human draft back once the composer is empty, or keep it for explicit local
/// recovery. Never types over newer human input.
async fn restore_draft(
    target: &DeliveryTarget<'_>,
    draft: &str,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
) {
    let deadline = Instant::now() + timing.restore_empty;
    while Instant::now() < deadline {
        if !target.owner.is_current()
            || last_key(target.terminal) != key_mark
            || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
        {
            break;
        }
        if let Some(left) = target.terminal.daemon_keys_quiet_remaining() {
            tokio::time::sleep(left).await;
            continue;
        }
        if composer_state(target) == ComposerDraftState::Empty {
            let paste = bracketed_paste(draft);
            if matches!(
                owned_fenced_write(target, key_mark, expected_mux_viewer_seq, || {
                    Ok(FencedWriteAction::Bytes {
                        bytes: paste.clone(),
                        value: (),
                    })
                })
                .await,
                Some(Ok(()))
            ) {
                target.terminal.set_waiting_delivery_notice(None);
                return;
            }
            break;
        }
        tokio::time::sleep(timing.poll).await;
    }
    target.terminal.save_draft_for_operator(draft);
}

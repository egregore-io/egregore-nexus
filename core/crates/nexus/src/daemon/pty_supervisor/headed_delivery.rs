//! One composer driver for every headed terminal input (raw PTY and tmux; Claude and
//! Antigravity): bus turns and operator prompts alike.
//!
//! Paste, then press Enter as soon as the composer shows the paste (inline, or as the TUI's
//! collapsed `[Pasted text #N ...]` placeholder for it). There is no wait for idle, no
//! whole-screen redraw fingerprint and no wait for a paste hint to clear. While our paste is
//! still sitting in the composer and no receipt confirms it, Enter is pressed once more; the
//! text itself is never written twice.
//!
//! A harness can stop reading and painting for many seconds and then work through every key it
//! was sent. A picture from before our last key therefore proves nothing: no second Enter, no
//! clearing key and no conclusion from an empty composer until the harness has painted after
//! that key (`shows_our_last_key`), and never once any sign says that it has the message.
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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{OperatorInterruptPlan, RedeliverBusPlan};
use crate::daemon::interrupted_prompt::{
    DeliveredPromptOrigin, InterruptedMatchTarget, InterruptedPromptMatch,
};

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

/// Atomic admission fence checked before composer clearing and held across the synchronous
/// PTY enqueue (`begin_automated_delivery_write`) for operator prompts.
pub(super) trait OperatorWriteFence: Send + Sync {
    fn check_unlocked(&self) -> Result<(), String>;
    fn with_write_locked(
        &self,
        release_enter_written: Option<&str>,
        before_enqueue: &mut dyn FnMut(),
        enqueue: &mut dyn FnMut(),
    ) -> Result<(), String>;
}

/// What a caller tells the composer driver about one delivery. The driver runs behind the
/// `HarnessInput` trait, so this rides a task-local around the delivery future.
#[derive(Clone, Default)]
pub(super) struct DeliveryScope {
    /// Waits before the paste end by this instant (an operator prompt's budget), so a prompt
    /// that was never written is reported as deferred before its caller gives up on it.
    pub prewrite_deadline: Option<Instant>,
    /// Set to `true` once the driver begins a wait after its paste that has no deadline.
    pub held: Option<Arc<tokio::sync::watch::Sender<bool>>>,
    /// Active priority bus redelivery obligation being driven by this invocation.
    pub active_redelivery_obligation: Option<u64>,
    /// Set to `true` once a redelivery paste reaches (or may have reached) the PTY.
    pub redelivery_paste_written: Option<Arc<AtomicBool>>,
    /// Set to `true` at the exact first Enter write for a redelivery attempt.
    pub redelivery_enter_attempted: Option<Arc<AtomicBool>>,
    /// Atomic operator write fence checked before clearing a human draft and held across paste,
    /// Enter, and destructive draft-clear PTY enqueues.
    pub write_fence: Option<Arc<dyn OperatorWriteFence>>,
    /// Set to `true` once the paste bytes are queued into the PTY after admission checks pass.
    pub paste_written: Option<Arc<tokio::sync::watch::Sender<bool>>>,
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

/// The paste bytes passed pre-paste checks and were queued into the PTY.
fn mark_paste_written() {
    let _ = DELIVERY_SCOPE.try_with(|scope| {
        if let Some(paste_written) = &scope.paste_written {
            paste_written.send_replace(true);
        }
    });
}

fn prewrite_deadline() -> Option<Instant> {
    DELIVERY_SCOPE
        .try_with(|scope| scope.prewrite_deadline)
        .ok()
        .flatten()
}

fn active_redelivery_obligation() -> Option<u64> {
    DELIVERY_SCOPE
        .try_with(|scope| scope.active_redelivery_obligation)
        .ok()
        .flatten()
}

fn mark_redelivery_paste_written() {
    let _ = DELIVERY_SCOPE.try_with(|scope| {
        if let Some(flag) = &scope.redelivery_paste_written {
            flag.store(true, Ordering::SeqCst);
        }
    });
}

fn mark_redelivery_enter_attempted() {
    let _ = DELIVERY_SCOPE.try_with(|scope| {
        if let Some(flag) = &scope.redelivery_enter_attempted {
            flag.store(true, Ordering::SeqCst);
        }
    });
}

fn check_write_fence_unlocked() -> Result<(), String> {
    DELIVERY_SCOPE
        .try_with(|scope| scope.write_fence.clone())
        .ok()
        .flatten()
        .map_or(Ok(()), |fence| fence.check_unlocked())
}

fn with_operator_write_fence(
    target: &DeliveryTarget<'_>,
    enforce_operator_fence: bool,
    release_enter_written: Option<&str>,
    before_enqueue: &mut dyn FnMut(),
    enqueue: &mut dyn FnMut(),
) -> Result<(), String> {
    let fence = if enforce_operator_fence {
        DELIVERY_SCOPE
            .try_with(|scope| scope.write_fence.clone())
            .ok()
            .flatten()
    } else {
        None
    };
    if let Some(fence) = fence {
        fence.with_write_locked(release_enter_written, before_enqueue, enqueue)
    } else {
        if let Some(written) = release_enter_written {
            target.owner.enter_pressed(written);
        }
        before_enqueue();
        enqueue();
        Ok(())
    }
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
    /// How long after our key a repaint counts as the harness's answer to it.
    pub answer_after: Duration,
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
            answer_after: Duration::from_millis(250),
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

/// Whether the screen shows what the harness made of our key written at `written_at`. Asks it to
/// repaint once (`nudged`) when it has nothing to paint by itself. `false` means unknown: it may
/// not have read the key yet.
async fn shows_our_last_key(
    target: &DeliveryTarget<'_>,
    timing: DeliveryTiming,
    written_at: Instant,
    nudged: &mut bool,
) -> bool {
    let answer_from = written_at + timing.answer_after;
    if target.terminal.painted_since(answer_from) {
        return true;
    }
    if Instant::now() < answer_from {
        return false;
    }
    if !std::mem::replace(nudged, true) {
        if let Err(error) = target.terminal.nudge_composer_redraw().await {
            tracing::debug!(label = target.label, %error, "could not ask the terminal to repaint");
        }
    }
    false
}

/// Wait until the harness has painted after the daemon's last write, so the composer on the
/// screen is the composer it has.
async fn composer_is_current(target: &DeliveryTarget<'_>, timing: DeliveryTiming) -> bool {
    let deadline = Instant::now() + timing.paste_visible;
    let mut nudged = false;
    while let Some(written_at) = target.terminal.unpainted_daemon_write() {
        if Instant::now() >= deadline || !target.owner.is_current() || !target.input.is_alive() {
            return false;
        }
        if written_at.elapsed() >= timing.answer_after && !std::mem::replace(&mut nudged, true) {
            let _ = target.terminal.nudge_composer_redraw().await;
        }
        tokio::time::sleep(timing.poll).await;
    }
    true
}

fn log_second_write(target: &DeliveryTarget<'_>, typed: Option<u64>, what: &'static str) {
    tracing::warn!(
        target: "nexus::delivery",
        event = "delivery.typed_again",
        what,
        label = target.label,
        typed_input = ?typed,
        "the harness has read our key and shows our text still unsent"
    );
}

fn queued_entries(target: &DeliveryTarget<'_>, evidence: &DeliveryEvidence<'_>) -> Vec<String> {
    if !evidence.native_queue {
        return Vec::new();
    }
    if target.strategy == TuiSubmitStrategy::Claude {
        if let Some(entries) = target.owner.transcript_native_queue_entries() {
            return entries;
        }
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

/// Whether `submit_paste` has sufficient post-Enter evidence to settle immediately as
/// `Delivered::Queued`: either the composer is empty and the native queue grew, or Claude's
/// authoritative transcript `queue-operation` stream is bound, the composer no longer holds ink,
/// and the transcript queue grew for `written`.
fn can_settle_queued(
    target: &DeliveryTarget<'_>,
    evidence: &DeliveryEvidence<'_>,
    ink: ComposerInk,
    written: &str,
    queued_before: &[String],
) -> bool {
    let transcript_queue_authoritative = target.strategy == TuiSubmitStrategy::Claude
        && target.owner.transcript_native_queue_entries().is_some();
    (ink == ComposerInk::Empty || (transcript_queue_authoritative && ink != ComposerInk::Ink))
        && queue_grew(target, evidence, written, queued_before)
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
    enforce_operator_fence: bool,
    release_enter_written: Option<&str>,
    prepare: impl FnOnce() -> Result<FencedWriteAction<T>, String>,
    before_enqueue: impl FnOnce(),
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
                let mut pending = None;
                let mut before_enqueue = Some(before_enqueue);
                let fenced = with_operator_write_fence(
                    target,
                    enforce_operator_fence,
                    release_enter_written,
                    &mut || {
                        if let Some(f) = before_enqueue.take() {
                            f();
                        }
                    },
                    &mut || {
                        pending = Some(
                            target
                                .terminal
                                .begin_automated_delivery_write(&bytes, expected_mux_viewer_seq),
                        );
                    },
                );
                if let Err(err) = fenced {
                    return Some(Err(FencedWriteError::Prepare(err)));
                }
                (
                    pending.expect("write fence runs callback once on Ok"),
                    value,
                )
            }
            Err(err) => return Some(Err(FencedWriteError::Prepare(err))),
        }
    };
    match pending.wait().await {
        Ok(()) => Some(Ok(value)),
        Err(err) => Some(Err(FencedWriteError::Fenced(err))),
    }
}

fn outer_held_watch() -> Option<Arc<tokio::sync::watch::Sender<bool>>> {
    DELIVERY_SCOPE
        .try_with(|scope| scope.held.clone())
        .ok()
        .flatten()
}

/// Deliver `text` through the composer. See the module documentation for the contract.
pub(super) fn deliver_headed_prompt<'a>(
    target: &'a DeliveryTarget<'a>,
    text: &'a str,
    evidence: &'a DeliveryEvidence<'a>,
    timing: DeliveryTiming,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Delivered, String>> + Send + 'a>> {
    Box::pin(deliver_headed_prompt_inner(target, text, evidence, timing))
}

async fn execute_redeliver_bus_plan(
    target: &DeliveryTarget<'_>,
    mut plan: RedeliverBusPlan<'_>,
    timing: DeliveryTiming,
) -> Result<(), String> {
    let Some(receipt_probe) = plan.arm_attempt() else {
        let err = headed_delivery_uncertain_error(
            "interrupted bus recovery obligation unavailable for redelivery",
        );
        plan.abort(&err);
        return Err(err);
    };
    let redeliver_evidence = DeliveryEvidence {
        accepted: &*receipt_probe,
        native_queue: target.owner.supports_native_queue_evidence(),
        receipt_kind: nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(
            &plan.raw_text,
        ),
    };
    let redeliver_scope = DeliveryScope {
        prewrite_deadline: None,
        held: outer_held_watch(),
        active_redelivery_obligation: Some(plan.obligation_id),
        redelivery_paste_written: Some(plan.paste_written.clone()),
        redelivery_enter_attempted: Some(plan.enter_attempted.clone()),
        write_fence: None,
        paste_written: None,
    };
    let redeliver_result = Box::pin(with_delivery_scope(
        redeliver_scope,
        deliver_headed_prompt(target, &plan.raw_text, &redeliver_evidence, timing),
    ))
    .await;
    match redeliver_result {
        Ok(Delivered::Accepted) => {
            plan.finish_accepted();
            Ok(())
        }
        Ok(Delivered::Queued) => {
            plan.finish_queued();
            Ok(())
        }
        Err(err) => {
            plan.abort(&err);
            Err(err)
        }
    }
}

#[inline(never)]
async fn deliver_headed_prompt_inner(
    target: &DeliveryTarget<'_>,
    text: &str,
    evidence: &DeliveryEvidence<'_>,
    timing: DeliveryTiming,
) -> Result<Delivered, String> {
    if active_redelivery_obligation().is_none() {
        while let Some(plan) = target.owner.claim_next_priority_bus_recovery() {
            execute_redeliver_bus_plan(target, plan, timing).await?;
        }
    }
    check_write_fence_unlocked()?;
    let typed = target.owner.begin_typed(text);
    if let Some(sign) = typed.and_then(|serial| target.owner.typed_seen(serial)) {
        tracing::warn!(
            target: "nexus::delivery",
            event = "delivery.retype.refused",
            sign,
            label = target.label,
            "the harness already has this message; it is not typed again"
        );
        return Ok(Delivered::Accepted);
    }
    let payload = if target.append_trailing_newline {
        format!("{text}\n")
    } else {
        text.to_owned()
    };
    let written = nexus_pty::bracketed_paste_text(&payload).into_owned();
    let paste = bracketed_paste(&payload);

    let mut interrupted_cleanup_passes = 0usize;
    let (key_mark, expected_mux_viewer_seq, draft) = loop {
        let (key_mark, expected_mux_viewer_seq, content) =
            writable_composer(target, timing).await?;
        match content {
            ComposerContent::Empty => break (key_mark, expected_mux_viewer_seq, None),
            ComposerContent::OwnedUnsubmittedPaste {
                written_text,
                lines,
                key_seq,
            } => {
                if interrupted_cleanup_passes >= 8 {
                    return Err(headed_pre_entry_deferred_error(format!(
                        "{} unsubmitted paste cleanup exceeded bounded passes; holding delivery",
                        target.label
                    )));
                }
                interrupted_cleanup_passes += 1;
                check_write_fence_unlocked()?;
                super::wait_daemon_keys_quiet(target.terminal).await;
                let (clear, fence_error) = clear_composer_attempt_fenced(
                    target,
                    key_mark,
                    expected_mux_viewer_seq,
                    timing,
                    lines,
                    Some(&written_text),
                    true,
                    None,
                )
                .await;
                if clear != ClearComposerOutcome::Cleared
                    || composer_state(target) != ComposerDraftState::Empty
                {
                    if let Some(err) = fence_error {
                        return Err(err);
                    }
                    return Err(headed_pre_entry_deferred_error(format!(
                        "{} could not clear leftover unsubmitted paste; holding delivery without pasting",
                        target.label
                    )));
                }
                target
                    .owner
                    .retire_unsubmitted_paste_if_painted_and_matches(&written_text, key_seq);
                continue;
            }
            ComposerContent::HumanDraft { raw, clean } => {
                check_write_fence_unlocked()?;
                super::wait_daemon_keys_quiet(target.terminal).await;
                let (clear, fence_error) = clear_composer_attempt_fenced(
                    target,
                    key_mark,
                    expected_mux_viewer_seq,
                    timing,
                    raw.lines().count(),
                    Some(&raw),
                    true,
                    None,
                )
                .await;
                if clear != ClearComposerOutcome::Cleared {
                    // A readable mirror can predate a clear that already reached the editor.
                    // Only skip recovery when no key was admitted to the write path.
                    if clear != ClearComposerOutcome::NotAttempted
                        || composer_state(target) != ComposerDraftState::Readable(raw.clone())
                    {
                        restore_draft(target, &clean, key_mark, expected_mux_viewer_seq, timing)
                            .await;
                    }
                    if let Some(err) = fence_error {
                        return Err(err);
                    }
                    return Err(headed_pre_entry_deferred_error(format!(
                        "{} could not clear the composer draft; holding delivery without pasting",
                        target.label
                    )));
                }
                break (key_mark, expected_mux_viewer_seq, Some(clean));
            }
            ComposerContent::Interrupted { matched, lines } => {
                if interrupted_cleanup_passes >= 8 {
                    return Err(headed_pre_entry_deferred_error(format!(
                        "{} interrupted prompt cleanup exceeded bounded passes; holding delivery",
                        target.label
                    )));
                }
                interrupted_cleanup_passes += 1;
                if let (InterruptedMatchTarget::BusRecovery(id), Some(active_id)) =
                    (matched.target, active_redelivery_obligation())
                {
                    if id == active_id {
                        super::wait_daemon_keys_quiet(target.terminal).await;
                        let on_destructive = || target.owner.mark_redeliver_clear_attempted(id);
                        let clear = clear_composer_attempt_tracked(
                            target,
                            key_mark,
                            expected_mux_viewer_seq,
                            timing,
                            lines,
                            None,
                            Some(&on_destructive),
                        )
                        .await;
                        if clear != ClearComposerOutcome::Cleared {
                            return Err(headed_pre_entry_deferred_error(format!(
                                "{} could not clear the interrupted prompt; holding delivery without pasting",
                                target.label
                            )));
                        }
                        target.owner.mark_redeliver_composer_cleared(id);
                        continue;
                    }
                }
                match matched.origin {
                    DeliveredPromptOrigin::Operator => {
                        let InterruptedMatchTarget::Tracked(tracked_id) = matched.target else {
                            continue;
                        };
                        let Some(op_plan) = OperatorInterruptPlan::claim(
                            target.owner,
                            tracked_id,
                            "prompt interrupted before reply",
                        ) else {
                            continue;
                        };
                        super::wait_daemon_keys_quiet(target.terminal).await;
                        let on_destructive = || op_plan.mark_write_attempted();
                        let clear = clear_composer_attempt_tracked(
                            target,
                            key_mark,
                            expected_mux_viewer_seq,
                            timing,
                            lines,
                            None,
                            Some(&on_destructive),
                        )
                        .await;
                        if clear != ClearComposerOutcome::Cleared {
                            return Err(headed_pre_entry_deferred_error(format!(
                                "{} could not clear the interrupted prompt; holding delivery without pasting",
                                target.label
                            )));
                        }
                        op_plan.finish().await;
                    }
                    DeliveredPromptOrigin::Bus => {
                        let Some(mut plan) =
                            target.owner.begin_redeliver_interrupted_bus(matched.target)
                        else {
                            continue;
                        };
                        super::wait_daemon_keys_quiet(target.terminal).await;
                        let on_destructive = || plan.mark_clear_attempted();
                        let clear = clear_composer_attempt_tracked(
                            target,
                            key_mark,
                            expected_mux_viewer_seq,
                            timing,
                            lines,
                            None,
                            Some(&on_destructive),
                        )
                        .await;
                        if clear != ClearComposerOutcome::Cleared {
                            let err = headed_pre_entry_deferred_error(format!(
                                "{} could not clear the interrupted prompt; holding delivery without pasting",
                                target.label
                            ));
                            plan.abort(&err);
                            return Err(err);
                        }
                        plan.mark_composer_cleared();
                        execute_redeliver_bus_plan(target, plan, timing).await?;
                    }
                }
            }
        }
    };

    if !composer_is_current(target, timing).await {
        if let Some(draft) = draft.as_deref() {
            target.terminal.save_draft_for_operator(draft);
        }
        return Err(headed_pre_entry_deferred_error(format!(
            "{} has not painted since the last key; its composer is not proven empty, nothing was typed",
            target.label
        )));
    }
    let queued_before = queued_entries(target, evidence);
    // Never directly after an interrupt key (see `owned_fenced_write`).
    super::wait_daemon_keys_quiet(target.terminal).await;
    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
        crate::daemon::delivery_timeline::log_paste_attempted(
            &trace.session_id,
            target.label,
            &trace.message_ids,
        );
    }
    let mut pre_enter_gate: Option<nexus_pty::PreEnterPasteGuard> = None;
    let mut staged_gate: Option<nexus_pty::PreEnterPasteGuard> = None;
    let mut staged_key_seq: Option<u64> = None;
    let pasted = owned_fenced_write(
        target,
        key_mark,
        expected_mux_viewer_seq,
        true,
        None,
        || {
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
            staged_gate = target
                .yields_to_operator
                .then(|| target.terminal.begin_pre_enter_paste());
            Ok(FencedWriteAction::Bytes {
                bytes: paste.clone(),
                value: (),
            })
        },
        || {
            // No receipt binds to this input until our own Enter submits it, unless a human key
            // lands after the paste first (the operator may submit it themselves).
            let keys = target.terminal.key_input_probe();
            target
                .owner
                .paste_awaits_enter(&written, Arc::new(move || keys() != key_mark));
            let paste_key_seq = target.terminal.key_seq();
            target
                .owner
                .record_unsubmitted_paste(&written, paste_key_seq, true);
            staged_key_seq = Some(paste_key_seq);
        },
    )
    .await;
    let pasted = match pasted {
        Some(Ok(())) => {
            crate::daemon::prompt_timing::record_paste_written();
            if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                crate::daemon::delivery_timeline::log_gate_decision(
                    &trace.session_id,
                    target.label,
                    &trace.message_ids,
                    "sent",
                    "composer_ready",
                    None,
                );
            }
            mark_paste_written();
            mark_redelivery_paste_written();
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
            if let Some(seq) = staged_key_seq {
                target
                    .owner
                    .retire_unsubmitted_paste_pre_entry_rejected(&written, seq);
            }
            drop(staged_gate);
            Err(headed_pre_entry_deferred_error(format!(
                "composer ownership changed before the paste ({err})"
            )))
        }
        Some(Err(FencedWriteError::Fenced(error))) => {
            mark_redelivery_paste_written();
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
            remove_own_paste_with_paint_wait(
                target,
                key_mark,
                expected_mux_viewer_seq,
                timing,
                &written,
                true,
            )
            .await;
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
        typed,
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

/// Read-only view admission. Ordinary delivery never navigates with Escape: even a
/// completed subagent view may repaint into an active turn before a navigation write.
pub(super) struct PrePasteViewContext<'a> {
    pub terminal: &'a ScreenModelBackend,
    pub owner: &'a dyn HeadedTurnState,
    pub strategy: TuiSubmitStrategy,
    pub label: &'static str,
    pub input_fence: PrePasteInputFence,
}

pub(super) enum PrePasteViewOutcome {
    MainConversation,
    Retry { human_input_seen: bool },
}

/// A busy main composer is writable; `esc to interrupt` is not an instruction to Nexus.
/// Actual subagent transcript views remain deferred with zero bytes written, including
/// views advertising an Escape navigation key. Draft handling stays in the composer driver.
pub(super) async fn ensure_main_conversation_view(
    ctx: &PrePasteViewContext<'_>,
    full_screen: &str,
    non_dim: &str,
) -> Result<PrePasteViewOutcome, String> {
    if !ctx.owner.is_current() {
        return Err(headed_pre_entry_deferred_error(
            "native binding was replaced before the paste",
        ));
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
    match ctx.strategy.inspect_terminal_view(full_screen, non_dim) {
        nexus_pty::TerminalViewState::MainConversation => Ok(PrePasteViewOutcome::MainConversation),
        nexus_pty::TerminalViewState::SubagentTranscript { indicator, .. } => {
            if ctx.strategy.prompt_rendered(full_screen)
                && ctx.strategy.inspect_composer_draft(full_screen, non_dim)
                    != ComposerDraftState::Empty
            {
                ctx.terminal.set_waiting_delivery_notice(Some(
                    "bus message waiting: subagent view has an active draft; not switching"
                        .into(),
                ));
                return Err(headed_pre_entry_deferred_error(format!(
                    "{} is showing a subagent transcript view ({indicator}) with an active draft; \
                     holding delivery without switching or losing draft",
                    ctx.label
                )));
            }
            ctx.terminal.set_waiting_delivery_notice(Some(
                "bus message waiting: return to the main conversation to deliver".into(),
            ));
            Err(headed_pre_entry_deferred_error(format!(
                "{} is showing a subagent transcript view ({indicator}); \
                 holding delivery without sending Escape",
                ctx.label
            )))
        }
    }
}

enum ComposerContent {
    Empty,
    HumanDraft {
        raw: String,
        clean: String,
    },
    OwnedUnsubmittedPaste {
        written_text: String,
        lines: usize,
        key_seq: u64,
    },
    Interrupted {
        matched: InterruptedPromptMatch,
        lines: usize,
    },
}

/// Attempt to restore composer focus on an idle headed Antigravity TUI after restart or detach
/// (T-1856). Only fires when the screen is coherent, `MainConversation` is visible with an empty
/// rendered composer, no dialog/operator action/open question is active, human input is quiet,
/// and `composer_has_focus` is false. Sends DECSET 1004 FocusIn (`\x1b[I`) under the input
/// fences first, then falls back to a non-destructive 1-column SIGWINCH width nudge if needed.
async fn try_refocus_idle_agy_composer(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    deadline: Instant,
) -> bool {
    if target.strategy != TuiSubmitStrategy::Antigravity
        || target.terminal.composer_has_focus(target.strategy)
        || !target.terminal.input_screen_available()
    {
        return target.terminal.composer_has_focus(target.strategy);
    }

    let eligible_for_refocus = || -> bool {
        if !target.owner.is_current()
            || target.terminal.composer_has_focus(target.strategy)
            || !target.terminal.input_screen_available()
            || target.terminal.daemon_keys_quiet_remaining().is_some()
            || last_key(target.terminal) != key_mark
            || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
            || target.owner.question_open()
        {
            return false;
        }
        let (full, non_dim) = target.terminal.draft_panes_for(target.strategy);
        target.strategy.prompt_rendered(&full)
            && target.strategy.detect_operator_action(&full).is_none()
            && target.strategy.blocking_dialog(&full).is_none()
            && target.strategy.inspect_terminal_view(&full, &non_dim)
                == nexus_pty::TerminalViewState::MainConversation
            && target.strategy.inspect_composer_draft(&full, &non_dim) == ComposerDraftState::Empty
    };

    // Step 1: Fenced DECSET 1004 FocusIn (`\x1b[I`) — zero printable characters.
    let pending_focus_in = {
        let _lane = target.owner.raw_write_lane().lock().unwrap();
        let _keys = target.terminal.lock_key_fence();
        if eligible_for_refocus() {
            Some(
                target
                    .terminal
                    .begin_automated_fenced_write(b"\x1b[I", expected_mux_viewer_seq),
            )
        } else {
            None
        }
    };
    if let Some(pending) = pending_focus_in {
        let _ = pending.wait().await;
        let focus_wait_until = (Instant::now() + Duration::from_millis(250)).min(deadline);
        while Instant::now() < focus_wait_until {
            if target.terminal.composer_has_focus(target.strategy) {
                tracing::info!(
                    label = target.label,
                    "restored idle headed Antigravity composer focus via FocusIn"
                );
                return true;
            }
            if last_key(target.terminal) != key_mark
                || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
            {
                return false;
            }
            tokio::time::sleep(timing.poll).await;
        }
        if target.terminal.composer_has_focus(target.strategy) {
            tracing::info!(
                label = target.label,
                "restored idle headed Antigravity composer focus via FocusIn"
            );
            return true;
        }
    }

    // Step 2: Non-destructive 1-column width nudge (SIGWINCH) so Ink/React repaints its cursor.
    let still_eligible = {
        let _lane = target.owner.raw_write_lane().lock().unwrap();
        let _keys = target.terminal.lock_key_fence();
        eligible_for_refocus()
    };
    if !still_eligible {
        return target.terminal.composer_has_focus(target.strategy);
    }
    if let Err(err) = target.terminal.nudge_composer_redraw().await {
        tracing::debug!(
            label = target.label,
            error = %err,
            "idle headed Antigravity composer redraw nudge failed"
        );
        return target.terminal.composer_has_focus(target.strategy);
    }
    let redraw_wait_until = (Instant::now() + Duration::from_millis(500)).min(deadline);
    while Instant::now() < redraw_wait_until {
        if target.terminal.composer_has_focus(target.strategy) {
            tracing::info!(
                label = target.label,
                "restored idle headed Antigravity composer focus via redraw nudge"
            );
            return true;
        }
        if last_key(target.terminal) != key_mark
            || target.terminal.human_input_snapshot().mux_viewer_seq != expected_mux_viewer_seq
        {
            return false;
        }
        tokio::time::sleep(timing.poll).await;
    }
    target.terminal.composer_has_focus(target.strategy)
}

async fn writable_composer(
    target: &DeliveryTarget<'_>,
    timing: DeliveryTiming,
) -> Result<(Option<Instant>, u64, ComposerContent), String> {
    let deadline = prewrite_deadline().map_or(Instant::now() + timing.prompt_ready, |limit| {
        limit.min(Instant::now() + timing.prompt_ready)
    });
    let mut attempted_agy_refocus = false;
    let mut attempted_quota_dismiss = false;
    let trace = crate::daemon::delivery_timeline::current_delivery_trace();
    let mut last_gate: Option<(String, Option<String>)> = None;
    let mut note_gate = |decision: &str, reason: &str, matched: Option<&str>, pane: Option<&str>| {
        if let Some(ref tr) = trace {
            let key = (reason.to_string(), matched.map(str::to_string));
            if last_gate.as_ref() != Some(&key) {
                crate::daemon::delivery_timeline::log_gate_decision(
                    &tr.session_id,
                    target.label,
                    &tr.message_ids,
                    decision,
                    reason,
                    matched,
                );
                last_gate = Some(key);
            }
            let now = Instant::now();
            if crate::daemon::delivery_timeline::is_snapshot_due(
                &tr.session_id,
                &tr.message_ids,
                now,
                crate::daemon::delivery_timeline::HOLD_SNAPSHOT_THRESHOLD,
            ) {
                let owned_screen;
                let screen = match pane {
                    Some(s) => s,
                    None => {
                        owned_screen = target.terminal.contents();
                        &owned_screen
                    }
                };
                crate::daemon::delivery_timeline::record_held_and_maybe_snapshot(
                    &tr.session_id,
                    &tr.message_ids,
                    reason,
                    matched,
                    screen,
                    target.strategy,
                    now,
                    crate::daemon::delivery_timeline::HOLD_SNAPSHOT_THRESHOLD,
                );
            }
        }
    };
    let mut waiting: String;
    loop {
        if !target.owner.is_current() {
            return Err(headed_pre_entry_deferred_error(
                "native binding was replaced before the paste",
            ));
        }
        if !target.input.is_alive() {
            if target.terminal.input_screen_available() {
                let (full_screen, _) = target.terminal.draft_panes_for(target.strategy);
                if let Some(conflict) =
                    crate::harness_registry::detect_held_conversation_in_output(&full_screen)
                {
                    return Err(format!(
                        "{} Run `{}` to stop the other copy, then retry.",
                        conflict.summary,
                        conflict.stop_command_display()
                    ));
                }
            }
            return Err(format!(
                "{} exited before its input prompt rendered",
                target.label
            ));
        }
        if !target.terminal.input_screen_available() {
            note_gate("deferred", "screen_unavailable", None, None);
            return Err(headed_pre_entry_deferred_error(
                "terminal screen evidence is unavailable",
            ));
        }
        if target.owner.question_open() {
            note_gate("deferred", "question_open", None, None);
            return Err(headed_pre_entry_deferred_error(WAITING_ON_A_QUESTION));
        }
        if target.yields_to_operator && target.owner.operator_waiting() {
            note_gate("deferred", "agent_busy", Some("operator_first"), None);
            return Err(headed_pre_entry_deferred_error(OPERATOR_FIRST));
        }
        let key_mark = last_key(target.terminal);
        let key_seq = target.terminal.key_seq();
        target
            .owner
            .retire_settled_operator_prompts_on_key_advance(key_seq);
        let expected_mux_viewer_seq = target.terminal.human_input_snapshot().mux_viewer_seq;
        if key_mark.is_some_and(|at| at.elapsed() < timing.typing_quiet) {
            note_gate("held", "typing_guard", None, None);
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
                note_gate("held", "operator_action", Some(action), Some(&full));
                target.terminal.set_waiting_delivery_notice(Some(format!(
                    "operator action required: {action}"
                )));
                return Err(headed_operator_action_deferred_error(action));
            }
            if let Some(quota_hit) = target.strategy.detect_quota_exhausted(&full) {
                let expired = trace.as_ref().is_some_and(|tr| {
                    crate::daemon::quota_exhausted::is_expired_reset_screen(
                        &nexus_contracts::SessionId(tr.session_id.clone()),
                        quota_hit.reset_at.as_deref(),
                    )
                });
                if expired && !attempted_quota_dismiss {
                    attempted_quota_dismiss = true;
                    let pending_esc = {
                        let _lane = target.owner.raw_write_lane().lock().unwrap();
                        let _keys = target.terminal.lock_key_fence();
                        target
                            .terminal
                            .begin_automated_fenced_write(b"\x1b", expected_mux_viewer_seq)
                    };
                    let _ = pending_esc.wait().await;
                    tokio::time::sleep(timing.poll).await;
                    continue;
                }
                if !expired {
                    let notice = crate::daemon::quota_exhausted::format_quota_waiting_message(
                        quota_hit.reset_at.as_deref(),
                    );
                    note_gate(
                        "held",
                        "quota_exhausted",
                        quota_hit.reset_at.as_deref(),
                        Some(&full),
                    );
                    target.terminal.set_waiting_delivery_notice(Some(notice.clone()));
                    let has_timer = trace.as_ref().is_some_and(|tr| {
                        crate::daemon::quota_exhausted::has_active_timed_reset(
                            &nexus_contracts::SessionId(tr.session_id.clone()),
                        )
                    });
                    let prefix = if has_timer {
                        "quota_exhausted_timed"
                    } else {
                        "quota_exhausted"
                    };
                    return Err(headed_pre_entry_deferred_error(format!(
                        "{prefix}: {notice}"
                    )));
                }
            }
            if let Some(dialog) = target.strategy.blocking_dialog(&full) {
                // A question the broker may not track: never key into it, never read its
                // options as a draft.
                note_gate("held", "dialog_detected", Some(dialog), Some(&full));
                target.terminal.set_waiting_delivery_notice(Some(format!(
                    "bus message waiting: {WAITING_ON_A_QUESTION}"
                )));
                return Err(headed_pre_entry_deferred_error(format!(
                    "{WAITING_ON_A_QUESTION}: {dialog}"
                )));
            }
            let view_ctx = PrePasteViewContext {
                terminal: target.terminal,
                owner: target.owner,
                strategy: target.strategy,
                label: target.label,
                input_fence: PrePasteInputFence::KeyBearing {
                    key_mark,
                    mux_viewer_seq: expected_mux_viewer_seq,
                    typing_quiet: timing.typing_quiet,
                },
            };
            match ensure_main_conversation_view(&view_ctx, &full, &non_dim).await? {
                PrePasteViewOutcome::MainConversation => {}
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
                        if let Some((owned_written, late_paint_possible)) =
                            target.owner.unsubmitted_paste_at_key_seq(key_seq)
                        {
                            if late_paint_possible {
                                target.terminal.set_waiting_delivery_notice(Some(
                                    "bus message waiting: checking for late paste paint".into(),
                                ));
                                waiting = format!(
                                    "{} held while checking for late paste paint",
                                    target.label
                                );
                            } else {
                                target
                                    .owner
                                    .retire_unsubmitted_paste_if_painted_and_matches(
                                        &owned_written,
                                        key_seq,
                                    );
                                return Ok((
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    ComposerContent::Empty,
                                ));
                            }
                        } else {
                            return Ok((key_mark, expected_mux_viewer_seq, ComposerContent::Empty));
                        }
                    }
                    ComposerDraftState::Readable(draft) => {
                        let active_obligation = active_redelivery_obligation();
                        if let Some(matched) = target.owner.match_interrupted_readable(
                            &draft,
                            key_seq,
                            active_obligation,
                        ) {
                            if target.terminal.key_seq() != key_seq
                                || last_key(target.terminal) != key_mark
                            {
                                tokio::time::sleep(timing.poll).await;
                                continue;
                            }
                            let lines = draft.lines().count().max(1);
                            return Ok((
                                key_mark,
                                expected_mux_viewer_seq,
                                ComposerContent::Interrupted { matched, lines },
                            ));
                        }
                        if let Some(written_text) =
                            target.owner.match_unsubmitted_readable(&draft, key_seq)
                        {
                            if target.terminal.key_seq() != key_seq
                                || last_key(target.terminal) != key_mark
                            {
                                tokio::time::sleep(timing.poll).await;
                                continue;
                            }
                            let lines = draft.lines().count().max(1);
                            return Ok((
                                key_mark,
                                expected_mux_viewer_seq,
                                ComposerContent::OwnedUnsubmittedPaste {
                                    written_text,
                                    lines,
                                    key_seq,
                                },
                            ));
                        }
                        if target.terminal.key_seq() != key_seq {
                            tokio::time::sleep(timing.poll).await;
                            continue;
                        }
                        return Ok((
                            key_mark,
                            expected_mux_viewer_seq,
                            ComposerContent::HumanDraft {
                                clean: clean_human_draft_for_restore(target.strategy, &draft),
                                raw: draft,
                            },
                        ));
                    }
                    ComposerDraftState::Uncertain(reason) => {
                        if target.strategy.is_sole_paste_placeholder(&full, &non_dim) {
                            let active_obligation = active_redelivery_obligation();
                            if let Some(matched) = target
                                .owner
                                .match_interrupted_placeholder(key_seq, active_obligation)
                            {
                                if target.terminal.key_seq() != key_seq
                                    || last_key(target.terminal) != key_mark
                                {
                                    tokio::time::sleep(timing.poll).await;
                                    continue;
                                }
                                return Ok((
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    ComposerContent::Interrupted { matched, lines: 1 },
                                ));
                            }
                        }
                        if let Some((owned_written, _)) =
                            target.owner.unsubmitted_paste_at_key_seq(key_seq)
                        {
                            let is_placeholder =
                                target.strategy.is_sole_paste_placeholder(&full, &non_dim)
                                    || target.strategy.has_collapsed_paste_marker(&full, &non_dim);
                            let holds_paste =
                                target.strategy.composer_holds_paste(&full, &owned_written);
                            if is_placeholder || holds_paste {
                                if target.terminal.key_seq() != key_seq
                                    || last_key(target.terminal) != key_mark
                                {
                                    tokio::time::sleep(timing.poll).await;
                                    continue;
                                }
                                if let Some(written_text) =
                                    target.owner.match_unsubmitted_placeholder(key_seq)
                                {
                                    let lines = if is_placeholder {
                                        1
                                    } else {
                                        written_text.lines().count().max(1)
                                    };
                                    return Ok((
                                        key_mark,
                                        expected_mux_viewer_seq,
                                        ComposerContent::OwnedUnsubmittedPaste {
                                            written_text,
                                            lines,
                                            key_seq,
                                        },
                                    ));
                                }
                            }
                        }
                        if target.strategy == TuiSubmitStrategy::Antigravity
                            && !attempted_agy_refocus
                            && !target.terminal.composer_has_focus(target.strategy)
                            && target.terminal.input_screen_available()
                        {
                            attempted_agy_refocus = true;
                            if try_refocus_idle_agy_composer(
                                target,
                                key_mark,
                                expected_mux_viewer_seq,
                                timing,
                                deadline,
                            )
                            .await
                            {
                                continue;
                            }
                        }
                        note_gate("held", "composer_not_empty", Some(&reason), Some(&full));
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
                note_gate("held", "prompt_not_rendered", None, Some(&full));
                target.terminal.set_waiting_delivery_notice(Some(
                    "bus message waiting: harness input prompt not ready yet".into(),
                ));
                waiting = format!(
                    "{} input prompt never rendered within {}s ({:?}, {})",
                    target.label,
                    timing.prompt_ready.as_secs(),
                    target.strategy,
                    target.strategy.prompt_diagnostic(&full)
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
        full_pane: Option<&str>,
    ) -> Result<(), String> {
        if !self.notice_shown {
            self.notice_shown = true;
            tracing::warn!(
                label = target.label,
                "our paste waits in a composer that cannot be read; holding it \
                 boundedly until the composer reads again or the operator presses Enter"
            );
            if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                crate::daemon::delivery_timeline::log_gate_decision(
                    &trace.session_id,
                    target.label,
                    &trace.message_ids,
                    "hold",
                    "composer_unreadable_after_paste",
                    None,
                );
            }
            target
                .terminal
                .set_waiting_delivery_notice(Some(UNREADABLE_COMPOSER_NOTICE.into()));
            self.alert_at = Some(now + timing.unreadable_alert_after);
            self.hard_deadline = Some(now + timing.unreadable_hold);
        }
        if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
            if let Some(screen) = full_pane {
                crate::daemon::delivery_timeline::record_held_and_maybe_snapshot(
                    &trace.session_id,
                    &trace.message_ids,
                    "composer_unreadable_after_paste",
                    None,
                    screen,
                    target.strategy,
                    now,
                    crate::daemon::delivery_timeline::HOLD_SNAPSHOT_THRESHOLD,
                );
            }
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
            if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                crate::daemon::delivery_timeline::clear_held(
                    &trace.session_id,
                    &trace.message_ids,
                );
            }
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
    typed: Option<u64>,
) -> (Result<Delivered, String>, Option<Instant>, u64, bool) {
    let mut key_mark = key_mark;
    let mut enters = 0usize;
    // Our last Enter, whether we asked for a repaint since, and since when the screen answers it.
    let mut entered_at = Instant::now();
    let mut nudged = false;
    let mut answered = false;
    let mut next_enter = Instant::now() + timing.paste_settle;
    let mut paste_painted = false;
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
                target
                    .owner
                    .record_unsubmitted_paste(written, target.terminal.key_seq(), false);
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
        // The harness's own record of this input, or any sign of the shared confirmation.
        let accepted = (evidence.accepted)()
            || (enters > 0
                && typed.is_some_and(|serial| target.owner.typed_seen(serial).is_some()));
        if enters > 0 && !accepted {
            if can_settle_queued(target, evidence, ink, written, queued_before) {
                if composer_state(target) == ComposerDraftState::Empty {
                    target.owner.retire_unsubmitted_paste_on_accepted(written);
                }
                if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                    crate::daemon::delivery_timeline::log_receipt(
                        &trace.session_id,
                        &trace.message_ids,
                        "queued",
                        "native_queued",
                    );
                    crate::daemon::delivery_timeline::clear_held(
                        &trace.session_id,
                        &trace.message_ids,
                    );
                }
                return (
                    Ok(Delivered::Queued),
                    key_mark,
                    expected_mux_viewer_seq,
                    false,
                );
            }
            if target.owner.is_prompt_interrupted_on_stop(written) {
                drop(pre_enter_gate);
                return (
                    Err(headed_delivery_uncertain_error(
                        "prompt interrupted after Enter before native receipt; delivery outcome unknown",
                    )),
                    key_mark,
                    expected_mux_viewer_seq,
                    false,
                );
            }
        }
        match ink {
            ComposerInk::Ink => {
                crate::daemon::prompt_timing::record_composer_verified();
                if !paste_painted && enters == 0 {
                    paste_painted = true;
                    next_enter = next_enter.max(now + timing.paste_settle);
                }
                if last_key(target.terminal) == key_mark {
                    target
                        .owner
                        .mark_unsubmitted_paste_painted(written, target.terminal.key_seq());
                }
                // A receipt binds to this input only after our first Enter (see
                // `HeadedTurnState::paste_awaits_enter`); one after it is ours even if the screen
                // still paints the text.
                if accepted && enters > 0 {
                    drop(pre_enter_gate);
                    wait_briefly_for_post_accept_clear(target, key_mark, written).await;
                    if composer_state(target) == ComposerDraftState::Empty {
                        target.owner.retire_unsubmitted_paste_on_accepted(written);
                    }
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                        crate::daemon::delivery_timeline::log_receipt(
                            &trace.session_id,
                            &trace.message_ids,
                            "accepted",
                            "native_receipt",
                        );
                        crate::daemon::delivery_timeline::clear_held(
                            &trace.session_id,
                            &trace.message_ids,
                        );
                    }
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
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace() {
                        if let Some(ref screen) = full_pane {
                            let matched = target.strategy.blocking_dialog(screen);
                            crate::daemon::delivery_timeline::record_held_and_maybe_snapshot(
                                &trace.session_id,
                                &trace.message_ids,
                                if matched.is_some() { "dialog_detected" } else { "question_open" },
                                matched,
                                screen,
                                target.strategy,
                                now,
                                crate::daemon::delivery_timeline::HOLD_SNAPSHOT_THRESHOLD,
                            );
                        }
                    }
                    unreadable_hold.clear(target);
                    begin_hold(&mut held);
                } else {
                    if held {
                        held = false;
                        next_enter = now + timing.paste_settle;
                    }
                    if now >= next_enter && enters > 0 && !answered {
                        // The text on the screen may be older than our Enter. Look again once
                        // the harness has painted; until then nothing more is written.
                        if shows_our_last_key(target, timing, entered_at, &mut nudged).await {
                            answered = true;
                        } else if now >= deadline {
                            drop(pre_enter_gate);
                            return (
                                Err(headed_delivery_uncertain_error(format!(
                                    "{} has not answered since Enter; it is not known whether the \
                                     message arrived, and it is not typed again",
                                    target.label
                                ))),
                                key_mark,
                                expected_mux_viewer_seq,
                                false,
                            );
                        }
                    } else if now >= next_enter {
                        if enters > 1 {
                            drop(pre_enter_gate);
                            log_second_write(target, typed, "taken back to be typed later");
                            // The composer proves the Enters were not taken.
                            let error = if remove_own_paste(
                                target,
                                key_mark,
                                expected_mux_viewer_seq,
                                timing,
                                written,
                            )
                            .await
                                && !(evidence.accepted)()
                                && !typed.is_some_and(|serial| {
                                    target.owner.typed_seen(serial).is_some()
                                })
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
                        if !first {
                            log_second_write(target, typed, "enter");
                        }
                        let sent = owned_fenced_write(
                            target,
                            key_mark,
                            expected_mux_viewer_seq,
                            true,
                            first.then_some(written),
                            || {
                                if composer_ink_for_paste(target, written) != ComposerInk::Ink
                                    || target.owner.question_open()
                                    || (first
                                        && pre_enter_gate
                                            .as_ref()
                                            .is_some_and(|gate| !gate.is_active_unrevoked()))
                                {
                                    return Ok(FencedWriteAction::Skip(false));
                                }
                                Ok(FencedWriteAction::Bytes {
                                    bytes: b"\r".to_vec(),
                                    value: true,
                                })
                            },
                            || {
                                if first {
                                    mark_redelivery_enter_attempted();
                                }
                            },
                        )
                        .await;
                        match sent {
                            Some(Ok(true)) => {
                                if first {
                                    crate::daemon::prompt_timing::record_enter_sent();
                                    pre_enter_gate = None;
                                }
                                enters += 1;
                                if let Some(trace) =
                                    crate::daemon::delivery_timeline::current_delivery_trace()
                                {
                                    crate::daemon::delivery_timeline::log_submit_pressed(
                                        &trace.session_id,
                                        target.label,
                                        &trace.message_ids,
                                        enters,
                                    );
                                }
                                entered_at = Instant::now();
                                nudged = false;
                                answered = false;
                                next_enter = entered_at + timing.enter_retry;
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
                                if enters == 0 {
                                    let cleared = remove_own_paste(
                                        target,
                                        key_mark,
                                        expected_mux_viewer_seq,
                                        timing,
                                        written,
                                    )
                                    .await;
                                    let err = if error
                                        == crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
                                    {
                                        crate::daemon::input_priority::post_paste_interrupted_error(
                                            cleared,
                                        )
                                    } else if cleared {
                                        error
                                    } else {
                                        headed_delivery_uncertain_error(format!(
                                            "Enter deferred before write ({error}) and unsubmitted paste could not be removed; delivery outcome unknown"
                                        ))
                                    };
                                    return (Err(err), key_mark, expected_mux_viewer_seq, false);
                                }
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
                    if composer_state(target) == ComposerDraftState::Empty {
                        target.owner.retire_unsubmitted_paste_on_accepted(written);
                    }
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace()
                    {
                        crate::daemon::delivery_timeline::log_receipt(
                            &trace.session_id,
                            &trace.message_ids,
                            "queued",
                            "native_queued_empty",
                        );
                        crate::daemon::delivery_timeline::clear_held(
                            &trace.session_id,
                            &trace.message_ids,
                        );
                    }
                    return (
                        Ok(Delivered::Queued),
                        key_mark,
                        expected_mux_viewer_seq,
                        false,
                    );
                }
                if accepted {
                    if composer_state(target) == ComposerDraftState::Empty {
                        target.owner.retire_unsubmitted_paste_on_accepted(written);
                    }
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace()
                    {
                        crate::daemon::delivery_timeline::log_receipt(
                            &trace.session_id,
                            &trace.message_ids,
                            "accepted",
                            "native_receipt_empty",
                        );
                        crate::daemon::delivery_timeline::clear_held(
                            &trace.session_id,
                            &trace.message_ids,
                        );
                    }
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
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace()
                    {
                        crate::daemon::delivery_timeline::log_receipt(
                            &trace.session_id,
                            &trace.message_ids,
                            "uncertain",
                            "no_receipt_after_enter",
                        );
                        crate::daemon::delivery_timeline::clear_held(
                            &trace.session_id,
                            &trace.message_ids,
                        );
                    }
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
                    if composer_state(target) == ComposerDraftState::Empty {
                        target.owner.retire_unsubmitted_paste_on_accepted(written);
                    } else {
                        target
                            .owner
                            .mark_unsubmitted_paste_painted(written, target.terminal.key_seq());
                    }
                    if let Some(trace) = crate::daemon::delivery_timeline::current_delivery_trace()
                    {
                        crate::daemon::delivery_timeline::log_receipt(
                            &trace.session_id,
                            &trace.message_ids,
                            "accepted",
                            "native_receipt_hidden",
                        );
                        crate::daemon::delivery_timeline::clear_held(
                            &trace.session_id,
                            &trace.message_ids,
                        );
                    }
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
                        if let Err(error) =
                            unreadable_hold.step(target, timing, now, full_pane.as_deref())
                        {
                            // T-1298: No Enter was ever sent (`enters == 0`). When no human
                            // keystroke or dialog intervened, send the composer clear sequence to
                            // remove our own unsent pasted text; if the composer then proves
                            // readable and empty, clear `delivery_stuck` and defer/requeue instead
                            // of leaving unsent text in the composer and failing closed as
                            // uncertain.
                            let cleared = if last_key(target.terminal) == key_mark
                                && dialog_open(target).is_none()
                                && !target.owner.question_open()
                            {
                                let ok = clear_composer(
                                    target,
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    timing,
                                    written.lines().count(),
                                    Some(written),
                                )
                                .await;
                                if ok && composer_state(target) == ComposerDraftState::Empty {
                                    target
                                        .owner
                                        .retire_unsubmitted_paste_if_painted(
                                            target.terminal.key_seq(),
                                        );
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if cleared {
                                unreadable_hold.clear(target);
                                if let Some(trace) =
                                    crate::daemon::delivery_timeline::current_delivery_trace()
                                {
                                    crate::daemon::delivery_timeline::log_receipt(
                                        &trace.session_id,
                                        &trace.message_ids,
                                        "requeued",
                                        "unreadable_hold_timeout_cleared",
                                    );
                                }
                                return (
                                    Err(headed_pre_entry_deferred_error(
                                        "composer remained unreadable after paste; cleared unsent paste and requeued",
                                    )),
                                    key_mark,
                                    expected_mux_viewer_seq,
                                    false,
                                );
                            }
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
                if !(evidence.accepted)()
                    && !can_settle_queued(target, evidence, ink, written, queued_before)
                {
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
                unreadable_hold.step(target, timing, now, full_pane.as_deref())?;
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
    clear_composer_attempt_tracked(
        target,
        key_mark,
        expected_mux_viewer_seq,
        timing,
        lines,
        owned_paste,
        None,
    )
    .await
}

fn composer_progress_metrics(target: &DeliveryTarget<'_>) -> Option<(usize, usize)> {
    let (full, _) = target.terminal.composer_panes_for_input(target.strategy)?;
    target.strategy.composer_content_metrics(&full)
}

fn composer_cleared_and_empty(target: &DeliveryTarget<'_>, owned_paste: Option<&str>) -> bool {
    composer_cleared(target, owned_paste) && composer_state(target) == ComposerDraftState::Empty
}

async fn clear_composer_attempt_tracked(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
    owned_paste: Option<&str>,
    on_destructive_write: Option<&(dyn Fn() + Sync)>,
) -> ClearComposerOutcome {
    clear_composer_attempt_fenced(
        target,
        key_mark,
        expected_mux_viewer_seq,
        timing,
        lines,
        owned_paste,
        false,
        on_destructive_write,
    )
    .await
    .0
}

async fn clear_composer_attempt_fenced(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    lines: usize,
    owned_paste: Option<&str>,
    enforce_operator_fence: bool,
    on_destructive_write: Option<&(dyn Fn() + Sync)>,
) -> (ClearComposerOutcome, Option<String>) {
    let max_steps = (lines.max(1) * 4).max(12);
    let mut stall_deadline = Instant::now() + Duration::from_secs(2);
    let hard_deadline = Instant::now()
        + Duration::from_secs(15)
            .max(Duration::from_millis(
                (lines.max(1) as u64).saturating_mul(500),
            ))
            .min(Duration::from_secs(30));
    let mut best_metrics = composer_progress_metrics(target);
    let mut update_progress = |stall_deadline: &mut Instant| {
        if let Some((cur_lines, cur_chars)) = composer_progress_metrics(target) {
            let shrunk = best_metrics.is_none_or(|(prev_lines, prev_chars)| {
                cur_lines < prev_lines || cur_chars < prev_chars
            });
            if shrunk {
                best_metrics = Some((cur_lines, cur_chars));
                *stall_deadline = Instant::now() + Duration::from_secs(2);
            }
        }
    };
    let mut write_attempted = false;
    let mut fence_error: Option<String> = None;
    let mut key = async |bytes: &'static [u8]| -> bool {
        let retry_deadline =
            hard_deadline.min(Instant::now() + timing.paste_settle.max(Duration::from_millis(500)));
        loop {
            let mut admitted = false;
            let outcome = owned_fenced_write(
                target,
                key_mark,
                expected_mux_viewer_seq,
                enforce_operator_fence,
                None,
                || {
                    Ok(FencedWriteAction::Bytes {
                        bytes: bytes.to_vec(),
                        value: (),
                    })
                },
                || {
                    // The write fence has admitted this write. A failed enqueue or
                    // acknowledgement cannot prove that the editor stayed intact.
                    admitted = true;
                    if bytes != [0x01] {
                        if let Some(cb) = on_destructive_write {
                            cb();
                        }
                    }
                },
            )
            .await;
            write_attempted |= admitted;
            match outcome {
                Some(Ok(())) => return true,
                Some(Err(FencedWriteError::Prepare(err))) => {
                    fence_error = Some(err);
                    return false;
                }
                Some(Err(FencedWriteError::Fenced(_))) => return false,
                None => {
                    if !target.owner.is_current()
                        || last_key(target.terminal) != key_mark
                        || target.terminal.human_input_snapshot().mux_viewer_seq
                            != expected_mux_viewer_seq
                        || target.owner.question_open()
                        || dialog_open(target).is_some()
                        || operator_action_open(target).is_some()
                        || Instant::now() >= retry_deadline
                    {
                        return false;
                    }
                    let wait = target
                        .terminal
                        .daemon_keys_quiet_remaining()
                        .unwrap_or(timing.poll)
                        .min(Duration::from_millis(100));
                    tokio::time::sleep(wait.max(Duration::from_millis(1))).await;
                }
            }
        }
    };
    for step in 0..max_steps {
        // Keys sent to a harness that is not reading pile up and later take apart whatever
        // stands in the composer then. Never more than one step ahead of the screen.
        while let Some(written_at) = target.terminal.unpainted_daemon_write() {
            if Instant::now() >= stall_deadline {
                return (ClearComposerOutcome::failed(write_attempted), fence_error);
            }
            if written_at.elapsed() >= timing.answer_after {
                break;
            }
            tokio::time::sleep(timing.poll).await;
        }
        if target
            .terminal
            .unpainted_daemon_write()
            .is_some_and(|written_at| written_at.elapsed() >= timing.answer_after)
            && !composer_is_current(target, timing).await
        {
            return (ClearComposerOutcome::failed(write_attempted), fence_error);
        }
        if composer_cleared_and_empty(target, owned_paste) {
            return (ClearComposerOutcome::Cleared, None);
        }
        if owned_paste.is_some() {
            target
                .owner
                .mark_unsubmitted_paste_clearing(target.terminal.key_seq());
        }
        // Collapsed paste chips can survive Ctrl+A/K/U + Backspace when the cursor sits
        // at column 0 ahead of the chip. Only send end-of-line + forward-delete on a
        // subsequent pass once the screen has repainted and still shows a collapsed chip,
        // so we never pile up clearing keys ahead of a stale mirror or perturb plain drafts.
        if step > 0 && target.terminal.unpainted_daemon_write().is_none() {
            let (full, non_dim) = target.terminal.draft_panes_for(target.strategy);
            if target.strategy.is_sole_paste_placeholder(&full, &non_dim)
                || target.strategy.has_collapsed_paste_marker(&full, &non_dim)
            {
                if !key(&[0x05]).await || !key(&[0x7f]).await || !key(b"\x1b[3~").await {
                    return (ClearComposerOutcome::failed(write_attempted), fence_error);
                }
                update_progress(&mut stall_deadline);
                let now = Instant::now();
                if now >= stall_deadline || now >= hard_deadline {
                    break;
                }
                tokio::time::sleep(timing.poll).await;
                continue;
            }
        }
        if !key(&[0x01]).await {
            return (ClearComposerOutcome::failed(write_attempted), fence_error);
        }
        tokio::time::sleep(timing.paste_settle).await;
        if !key(&[0x0b]).await {
            return (ClearComposerOutcome::failed(write_attempted), fence_error);
        }
        tokio::time::sleep(timing.poll).await;
        if composer_cleared_and_empty(target, owned_paste) {
            return (ClearComposerOutcome::Cleared, None);
        }
        if !key(&[0x15]).await || !key(&[0x7f]).await {
            return (ClearComposerOutcome::failed(write_attempted), fence_error);
        }
        update_progress(&mut stall_deadline);
        let now = Instant::now();
        if now >= stall_deadline || now >= hard_deadline {
            break;
        }
        tokio::time::sleep(timing.poll).await;
    }
    if composer_cleared_and_empty(target, owned_paste) {
        (ClearComposerOutcome::Cleared, None)
    } else {
        (ClearComposerOutcome::failed(write_attempted), fence_error)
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
    remove_own_paste_with_paint_wait(
        target,
        key_mark,
        expected_mux_viewer_seq,
        timing,
        written,
        false,
    )
    .await
}

async fn remove_own_paste_with_paint_wait(
    target: &DeliveryTarget<'_>,
    key_mark: Option<Instant>,
    expected_mux_viewer_seq: u64,
    timing: DeliveryTiming,
    written: &str,
    wait_for_paint: bool,
) -> bool {
    if wait_for_paint && composer_ink_for_paste(target, written) == ComposerInk::Empty {
        let paint_wait = timing
            .paste_settle
            .max(Duration::from_millis(350))
            .min(Duration::from_millis(500));
        let paint_deadline = Instant::now() + paint_wait;
        while Instant::now() < paint_deadline {
            if !target.owner.is_current()
                || !target.input.is_alive()
                || last_key(target.terminal) != key_mark
                || dialog_open(target).is_some()
                || target.owner.question_open()
                || composer_ink_for_paste(target, written) != ComposerInk::Empty
            {
                break;
            }
            tokio::time::sleep(timing.poll).await;
        }
    }
    match composer_ink_for_paste(target, written) {
        ComposerInk::Empty => {
            let key_seq = target.terminal.key_seq();
            let still_late_paint = target
                .owner
                .unsubmitted_paste_at_key_seq(key_seq)
                .is_some_and(|(_, late)| late);
            if !still_late_paint && composer_state(target) == ComposerDraftState::Empty {
                target.owner.retire_unsubmitted_paste_if_painted(key_seq);
                true
            } else {
                wait_for_paint
            }
        }
        ComposerInk::Ink if last_key(target.terminal) == key_mark => {
            target
                .owner
                .mark_unsubmitted_paste_painted(written, target.terminal.key_seq());
            let cleared = clear_composer(
                target,
                key_mark,
                expected_mux_viewer_seq,
                timing,
                written.lines().count(),
                Some(written),
            )
            .await;
            if cleared && composer_state(target) == ComposerDraftState::Empty {
                target
                    .owner
                    .retire_unsubmitted_paste_if_painted(target.terminal.key_seq());
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Strip Claude's display-only prompt separator (`\u{a0}`) and 2-space continuation indent
/// when saving or re-pasting a displaced human draft so recovery preserves the user's exact text.
fn clean_human_draft_for_restore(strategy: TuiSubmitStrategy, raw: &str) -> String {
    if strategy != TuiSubmitStrategy::Claude {
        return raw.to_string();
    }
    let mut lines = raw.split('\n');
    let first = lines
        .next()
        .map(|line| line.strip_prefix('\u{a0}').unwrap_or(line))
        .unwrap_or("");
    let rest: Vec<&str> = lines.collect();
    if rest.is_empty() {
        return first.to_string();
    }
    let all_prefixed = rest
        .iter()
        .all(|line| line.is_empty() || line.starts_with("  "));
    let mut out = Vec::with_capacity(1 + rest.len());
    out.push(first);
    for line in rest {
        if all_prefixed && !line.is_empty() {
            out.push(line.strip_prefix("  ").unwrap_or(line));
        } else {
            out.push(line);
        }
    }
    out.join("\n")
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
                owned_fenced_write(
                    target,
                    key_mark,
                    expected_mux_viewer_seq,
                    false,
                    None,
                    || {
                        Ok(FencedWriteAction::Bytes {
                            bytes: paste.clone(),
                            value: (),
                        })
                    },
                    || {},
                )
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

/// Clear an interrupted operator prompt from the composer if it is already visibly painted
/// without post-Stop human keystrokes. Strictly honors the pre-write `key_seq` proof.
pub(super) async fn clear_interrupted_operator_if_visible(
    target: &DeliveryTarget<'_>,
    pending_id: u64,
    timing: DeliveryTiming,
) -> bool {
    if !target.owner.is_current()
        || !target.input.is_alive()
        || !target.terminal.input_screen_available()
        || target.owner.question_open()
    {
        return false;
    }
    let key_mark = last_key(target.terminal);
    if key_mark.is_some_and(|at| at.elapsed() < timing.typing_quiet) {
        return false;
    }
    let key_seq = target.terminal.key_seq();
    let expected_mux_viewer_seq = target.terminal.human_input_snapshot().mux_viewer_seq;
    let (full, non_dim) = target.terminal.draft_panes_for(target.strategy);
    if target.strategy.detect_operator_action(&full).is_some()
        || target.strategy.blocking_dialog(&full).is_some()
        || target.strategy.inspect_terminal_view(&full, &non_dim)
            != nexus_pty::TerminalViewState::MainConversation
        || !target.strategy.prompt_rendered(&full)
    {
        return false;
    }
    let (matched, lines) = match composer_state(target) {
        ComposerDraftState::Readable(draft) => (
            target.owner.match_interrupted_readable(&draft, key_seq, None),
            draft.lines().count().max(1),
        ),
        ComposerDraftState::Uncertain(_)
            if target.strategy.is_sole_paste_placeholder(&full, &non_dim) =>
        {
            (target.owner.match_interrupted_placeholder(key_seq, None), 1)
        }
        _ => return false,
    };
    let Some(matched) = matched else {
        return false;
    };
    if matched.pending_id != pending_id || matched.origin != DeliveredPromptOrigin::Operator {
        return false;
    }
    if target.terminal.key_seq() != key_seq || last_key(target.terminal) != key_mark {
        return false;
    }
    super::wait_daemon_keys_quiet(target.terminal).await;
    clear_composer_attempt(
        target,
        key_mark,
        expected_mux_viewer_seq,
        timing,
        lines,
        None,
    )
    .await
        == ClearComposerOutcome::Cleared
}

//! T-539: one composer driver, immediate Enter, receipts from the agent's own records.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{OnceLock, Weak};

use super::super::headed_delivery::{
    deliver_headed_prompt, Delivered, DeliveryEvidence, DeliveryTarget, DeliveryTiming,
};
use nexus_harness_claude::native::input_recovery::{
    is_queue_edit_hint, native_queue_entries, queue_entry_shows, QUEUE_EDIT_HINT,
};
use nexus_harness_claude::native::receipt::{matches_local_command, matches_submitted_prompt};
use nexus_harness_claude::native::transcript::TranscriptUserInput;

fn claude_stop_queue_key(
    terminal: &ScreenModelBackend,
    text: &str,
    queue_row: &str,
) -> Option<&'static [u8]> {
    match claude_stop_queue_view(terminal, text, queue_row) {
        StopQueueView::Ready(key) => Some(key),
        StopQueueView::WaitForRedraw | StopQueueView::Refuse => None,
    }
}

const RULE: &str = "────────────────────────────────────────────────────────────";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum OnEnter {
    /// Submit: the composer clears and the native hook fires.
    Accept,
    /// Busy harness: the input moves to the native queue above the composer.
    Queue,
    /// Enter has no effect; the paste stays in the composer.
    Ignore,
    /// The first Enter has no effect, the second submits.
    AcceptOnSecond,
    /// The composer clears but no receipt arrives (a local command, or a lost hook).
    ClearOnly,
}

#[derive(Default)]
struct FakeState {
    composer: String,
    /// While set, Claude neither reads nor paints; it works through these writes when it wakes.
    frozen: Option<Vec<Vec<u8>>>,
    /// Every prompt Claude took, in order.
    submitted: Vec<String>,
    /// Typed text joins what stands in the composer, and each clearing key takes one line part.
    real_editor: bool,
    /// A native dialog Claude paints in place of its composer.
    dialog: Option<String>,
    queue: Vec<String>,
    queue_first_line_only: bool,
    typed_footer: bool,
    pastes: usize,
    enters: usize,
    send_now: usize,
    other_writes: usize,
    /// Bytes written while a dialog owned the keyboard: must stay zero.
    dialog_keys: usize,
    /// Lone Escape keys written.
    escapes: usize,
    escape_at: Option<Instant>,
    /// How soon the first write after the last Escape followed it.
    gap_after_escape: Option<Duration>,
    /// Escape moves the native queue back into the composer (as some Claude versions do).
    escape_moves_queue_to_composer: bool,
    hide_composer_on_escape: bool,
    /// Render the Claude v2.1.334 `ctrl+x ctrl+s` queued chrome instead of legacy `ctrl+enter`.
    queue_ctrl_x_ctrl_s: bool,
    /// The screen shows no composer at all (an unrecognised frame, neither composer nor dialog).
    hide_composer: bool,
    /// When `Some`, the composer scrolled `❯` above the viewport and paints this overflow top
    /// border (`─── ↑ N more ───`) with only the trailing lines visible.
    overflow_top: Option<String>,
}

/// A Claude-shaped TUI: transcript, native queue rows, activity line, composer and footer.
struct FakeClaude {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    state: Mutex<FakeState>,
    on_enter: Mutex<OnEnter>,
    /// Paint the paste inline, then collapse it to Claude's placeholder.
    collapse: bool,
    accepted: Arc<AtomicBool>,
    on_paste: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    screen: OnceLock<Weak<ScreenModelBackend>>,
}

impl FakeClaude {
    fn paint(&self) {
        let state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return;
        }
        let mut frame = String::from("\x1b[2J\x1b[H● earlier reply\r\n\r\n");
        let mut row = 3;
        for entry in &state.queue {
            let entry = if state.queue_first_line_only {
                entry.lines().next().unwrap_or_default()
            } else {
                entry.as_str()
            };
            let shortcut = if state.queue_ctrl_x_ctrl_s {
                "ctrl+x ctrl+s"
            } else {
                "ctrl+enter"
            };
            frame.push_str(&format!(
                "❯ {entry}\r\n  ⎿  Queued · {shortcut} to send now\r\n"
            ));
            row += 2;
        }
        if !state.queue.is_empty() {
            frame.push_str("\r\n✶ Caramelizing…\r\n");
            row += 2;
        }
        if let Some(dialog) = &state.dialog {
            frame.push_str(&dialog.replace('\n', "\r\n"));
            let _ = self.output.send(frame.into_bytes());
            return;
        }
        if state.hide_composer {
            frame.push_str("● redrawing the transcript\r\n");
            let _ = self.output.send(frame.into_bytes());
            return;
        }
        if let Some(top) = &state.overflow_top {
            frame.push_str(&format!("{top}\r\n"));
            row += 1;
            let prompt_row = row;
            let visible: Vec<&str> = if state.composer.is_empty() {
                vec![]
            } else {
                let all: Vec<&str> = state.composer.split('\n').collect();
                all[all.len().saturating_sub(2)..].to_vec()
            };
            for line in &visible {
                frame.push_str(&format!("  {line}\r\n"));
            }
            frame.push_str(RULE);
            frame.push_str("\r\n");
            frame.push_str("  ⏵⏵ bypass permissions on (shift+tab to cycle)");
            let last = visible.last().copied().unwrap_or("");
            frame.push_str(&format!(
                "\x1b[{};{}H",
                prompt_row + visible.len().saturating_sub(1),
                last.chars().count() + 3
            ));
            let _ = self.output.send(frame.into_bytes());
            return;
        }
        frame.push_str(RULE);
        frame.push_str("\r\n");
        row += 1;
        let prompt_row = row;
        let lines: Vec<&str> = if state.composer.is_empty() {
            vec![]
        } else {
            state.composer.split('\n').collect()
        };
        let (first, rest) = match lines.split_first() {
            Some((first, rest)) => (format!(" {first}"), rest.to_vec()),
            None if !state.queue.is_empty() => (format!("\u{a0}{QUEUE_EDIT_HINT}"), vec![]),
            None => (String::new(), vec![]),
        };
        frame.push_str(&format!("❯{first}\r\n"));
        for line in &rest {
            frame.push_str(&format!("  {line}\r\n"));
        }
        frame.push_str(RULE);
        frame.push_str("\r\n");
        if !state.queue.is_empty() && state.composer.is_empty() && !state.typed_footer {
            frame.push_str(
                "  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt · ← for agents",
            );
        } else {
            frame.push_str("  ⏵⏵ bypass permissions on (shift+tab to cycle)");
        }
        let last = rest.last().copied().unwrap_or(&first);
        frame.push_str(&format!(
            "\x1b[{};{}H",
            prompt_row + rest.len(),
            last.chars().count() + 3
        ));
        let _ = self.output.send(frame.into_bytes());
    }

    fn snapshot<T>(&self, read: impl FnOnce(&FakeState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }

    fn freeze(&self) {
        self.state.lock().unwrap().frozen = Some(Vec::new());
    }

    fn wake(&self) {
        let missed = self.state.lock().unwrap().frozen.take();
        for bytes in missed.into_iter().flatten() {
            nexus_pty::TerminalWriter::write_bytes(self, &bytes).unwrap();
        }
        self.paint();
    }

    /// Repaint after changing what Claude shows.
    fn show(&self, change: impl FnOnce(&mut FakeState)) {
        change(&mut self.state.lock().unwrap());
        self.paint();
    }
}

impl nexus_pty::TerminalWriter for FakeClaude {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(missed) = &mut state.frozen {
                missed.push(bytes.to_vec());
                return Ok(());
            }
            if state.dialog.is_some() {
                state.dialog_keys += 1;
                return Ok(());
            }
            if bytes == b"\x1b" {
                state.escapes += 1;
                state.escape_at = Some(Instant::now());
                state.gap_after_escape = None;
                if state.hide_composer_on_escape {
                    state.hide_composer = true;
                }
                if state.escape_moves_queue_to_composer && !state.queue.is_empty() {
                    let queued = std::mem::take(&mut state.queue);
                    state.composer = queued.join("\n");
                }
            } else if let Some(at) = state.escape_at {
                state.gap_after_escape.get_or_insert(at.elapsed());
            }
        }
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let text = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                .trim_end_matches(['\n', '\r'])
                .replace('\r', "\n");
            {
                let mut state = self.state.lock().unwrap();
                state.pastes += 1;
                if state.real_editor {
                    state.composer.push_str(&text);
                } else {
                    state.composer = text;
                }
            }
            self.paint();
            if self.collapse {
                std::thread::sleep(Duration::from_millis(30));
                self.state.lock().unwrap().composer = "[Pasted text #1 +3 lines]".into();
                self.paint();
            }
            if let Some(hook) = self.on_paste.lock().unwrap().as_ref() {
                hook();
            }
            return Ok(());
        }
        match bytes {
            b"\r" => {
                let mode = *self.on_enter.lock().unwrap();
                let mut state = self.state.lock().unwrap();
                state.enters += 1;
                let submit = match mode {
                    OnEnter::Accept | OnEnter::ClearOnly => true,
                    OnEnter::AcceptOnSecond => state.enters >= 2,
                    OnEnter::Queue => {
                        let entry = std::mem::take(&mut state.composer);
                        state.queue.push(entry);
                        false
                    }
                    OnEnter::Ignore => false,
                };
                if submit {
                    let taken = std::mem::take(&mut state.composer);
                    if !taken.is_empty() {
                        state.submitted.push(taken);
                    }
                    state.overflow_top = None;
                    if mode != OnEnter::ClearOnly {
                        self.accepted.store(true, Ordering::SeqCst);
                    }
                }
            }
            b"\x0b" | b"\x15" | b"\x7f" => {
                let mut state = self.state.lock().unwrap();
                if state.real_editor {
                    // The cursor is at the end: a kill takes the last line, delete its break.
                    if bytes == b"\x7f" {
                        state.composer.pop();
                    } else {
                        let keep = state.composer.rfind('\n').map_or(0, |at| at + 1);
                        state.composer.truncate(keep);
                    }
                } else {
                    state.composer.clear();
                }
                state.overflow_top = None;
                state.other_writes += 1;
            }
            _ if bytes == super::super::CLAUDE_SEND_QUEUED_NOW => {
                let mut state = self.state.lock().unwrap();
                state.send_now += 1;
                state.queue.remove(0);
            }
            _ => self.state.lock().unwrap().other_writes += 1,
        }
        self.paint();
        Ok(())
    }
}

struct FakeTerminal(Arc<FakeClaude>);
impl TerminalBackend for FakeTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.0.output.subscribe(),
            writer: self.0.clone(),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        self.0.paint();
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 38))
    }
}

#[derive(Default)]
struct FixtureOwner {
    /// What the shared delivery confirmation answers about the text being typed.
    seen: Mutex<Option<&'static str>>,
    lane: Mutex<()>,
    retired: AtomicBool,
    question: AtomicBool,
    operator_waiting: AtomicBool,
    open_turn: AtomicBool,
    submission_notify: tokio::sync::Notify,
}
impl HeadedTurnState for FixtureOwner {
    fn begin_typed(&self, _: &str) -> Option<u64> {
        Some(1)
    }
    fn typed_seen(&self, _: u64) -> Option<&'static str> {
        *self.seen.lock().unwrap()
    }
    fn raw_write_lane(&self) -> &Mutex<()> {
        &self.lane
    }
    fn is_current(&self) -> bool {
        !self.retired.load(Ordering::SeqCst)
    }
    fn has_open_turn(&self) -> bool {
        self.open_turn.load(Ordering::SeqCst)
    }
    fn submission_snapshot(&self) -> u64 {
        0
    }
    fn submission_notify(&self) -> Option<&tokio::sync::Notify> {
        Some(&self.submission_notify)
    }
    fn question_open(&self) -> bool {
        self.question.load(Ordering::SeqCst)
    }
    fn operator_waiting(&self) -> bool {
        self.operator_waiting.load(Ordering::SeqCst)
    }
}

struct AliveInput;
#[async_trait]
impl HarnessInput for AliveInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

struct Rig {
    fake: Arc<FakeClaude>,
    screen: Arc<ScreenModelBackend>,
    owner: Arc<FixtureOwner>,
    _keepalive: tokio::sync::broadcast::Receiver<Vec<u8>>,
}

async fn make_rig(on_enter: OnEnter, collapse: bool, queue: &[&str]) -> Rig {
    let (output, keepalive) = tokio::sync::broadcast::channel(256);
    let fake = Arc::new(FakeClaude {
        output,
        state: Mutex::new(FakeState {
            queue: queue.iter().map(|entry| entry.to_string()).collect(),
            ..Default::default()
        }),
        on_enter: Mutex::new(on_enter),
        collapse,
        accepted: Arc::new(AtomicBool::new(false)),
        on_paste: Mutex::new(None),
        screen: OnceLock::new(),
    });
    let screen = ScreenModelBackend::wrap(Arc::new(FakeTerminal(fake.clone())));
    let _ = fake.screen.set(Arc::downgrade(&screen));
    fake.paint();
    for _ in 0..200 {
        if screen.contents().contains(RULE) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Rig {
        fake,
        screen,
        owner: Arc::new(FixtureOwner::default()),
        _keepalive: keepalive,
    }
}

fn fast() -> DeliveryTiming {
    DeliveryTiming {
        prompt_ready: Duration::from_secs(1),
        poll: Duration::from_millis(20),
        paste_visible: Duration::from_millis(800),
        enter_retry: Duration::from_millis(150),
        answer_after: Duration::from_millis(40),
        receipt_wait: Duration::from_millis(600),
        restore_empty: Duration::from_millis(300),
        ..Default::default()
    }
}

async fn deliver(rig: &Rig, text: &str, timing: DeliveryTiming) -> Result<Delivered, String> {
    let accepted = rig.fake.accepted.clone();
    deliver_headed_prompt(
        &DeliveryTarget {
            input: &AliveInput,
            terminal: &rig.screen,
            owner: rig.owner.as_ref(),
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "fixture",
            yields_to_operator: true,
        },
        text,
        &DeliveryEvidence {
            accepted: &move || accepted.load(Ordering::SeqCst),
            native_queue: true,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        },
        timing,
    )
    .await
}

fn composer_state(rig: &Rig) -> nexus_pty::ComposerDraftState {
    let (full, non_dim) = rig.screen.draft_panes_for(TuiSubmitStrategy::Claude);
    TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim)
}

#[tokio::test]
async fn enter_follows_the_paste_immediately() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let started = Instant::now();
    assert_eq!(
        deliver(&rig, "hello from the bus", DeliveryTiming::default()).await,
        Ok(Delivered::Accepted)
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
    assert_eq!(composer_state(&rig), nexus_pty::ComposerDraftState::Empty);
}

#[tokio::test]
async fn collapse_to_placeholder_is_not_a_failure() {
    let rig = make_rig(OnEnter::Accept, true, &[]).await;
    assert_eq!(
        deliver(&rig, "line one\nline two\nline three\nline four", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[tokio::test]
async fn native_queue_row_is_a_queued_receipt() {
    let rig = make_rig(OnEnter::Queue, false, &["an earlier queued prompt"]).await;
    assert_eq!(
        deliver(&rig, "check timings in lens", fast()).await,
        Ok(Delivered::Queued)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
    // Claude's queue hint in the empty composer is an empty box, not a draft.
    assert_eq!(composer_state(&rig), nexus_pty::ComposerDraftState::Empty);
    assert_eq!(
        native_queue_entries(&rig.screen.contents()),
        vec!["an earlier queued prompt", "check timings in lens"]
    );
}

#[tokio::test]
async fn collapsed_paste_in_the_queue_is_a_queued_receipt() {
    let rig = make_rig(OnEnter::Queue, true, &[]).await;
    assert_eq!(
        deliver(&rig, "a\nb\nc\nd", fast()).await,
        Ok(Delivered::Queued)
    );
}

#[tokio::test]
async fn enter_repeats_once_while_the_paste_remains_then_removes_it() {
    let rig = make_rig(OnEnter::Ignore, false, &[]).await;
    let error = deliver(&rig, "stuck paste", fast()).await.unwrap_err();
    // Finding 8: the composer kept our paste through every Enter, so nothing was taken: the
    // delivery is deferred and retried safely, not settled uncertain.
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    // One Enter plus one retry; the text itself is written once and never replayed.
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 2));
    // Never leave our text behind.
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

#[tokio::test]
async fn enter_retry_stops_when_the_receipt_arrives() {
    let rig = make_rig(OnEnter::AcceptOnSecond, false, &[]).await;
    assert_eq!(
        deliver(&rig, "second time lucky", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 2));
}

#[tokio::test]
async fn dropped_enter_retries_without_repasting_then_delivers_next() {
    let rig = make_rig(OnEnter::AcceptOnSecond, false, &[]).await;
    for text in [
        "the canary needs approval for the paid runtime",
        "next message",
    ] {
        rig.fake.accepted.store(false, Ordering::SeqCst);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), deliver(&rig, text, fast()))
                .await
                .expect("stalled after an ignored Enter"),
            Ok(Delivered::Accepted)
        );
    }
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (2, 3));
}

#[tokio::test]
async fn idle_after_stop_reply_prose_is_not_an_open_permission_dialog() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    // A narrow viewport: the prompt and closing rule are still visible but the
    // opening rule has a clipped right cap. Claude's own mode strip remains.
    let idle = format!(
        "\x1b[2J\x1b[H● The permission request was handled.\r\n{RULE} triage ─\r\n❯ \r\n{RULE}\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)"
    );
    rig.fake.output.send(idle.into_bytes()).unwrap();
    wait_for("idle frame", || rig.screen.contents().contains("triage")).await;
    assert_eq!(
        deliver(&rig, "next message", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[test]
fn partial_title_must_not_hide_a_real_dialog() {
    use nexus_harness_claude::native::input_recovery::blocking_dialog;
    let idle = format!("● permission request\n{RULE} triage ─\n❯ \n{RULE}");
    assert!(blocking_dialog(&idle).is_some(), "no mode footer");
    let live = format!("{idle}\n  ? for shortcuts");
    assert!(blocking_dialog(&live).is_none());
    for dialog in [
        format!("{live}\nEnter to select"),
        live.replace("❯ ", "❯ 1. Yes\n  2. No"),
        live.replace("triage", "Permission request"),
        live.replace(&format!("\n{RULE}\n"), "\n"),
    ] {
        assert!(blocking_dialog(&dialog).is_some());
    }
}

#[tokio::test]
async fn pasted_dialog_words_do_not_park_an_owned_submit_after_stop() {
    let rig = make_rig(OnEnter::AcceptOnSecond, false, &[]).await;
    let text = "the canary needs approval for the paid runtime";
    let output = rig.fake.output.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let frame = format!(
            "\x1b[2J\x1b[H{RULE} triage ─\r\n❯ {text}\r\n{RULE}\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)"
        );
        output.send(frame.into_bytes()).unwrap();
    }));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), deliver(&rig, text, fast()))
            .await
            .expect("the pasted words must not swallow Enter"),
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 2));
}

#[tokio::test]
async fn cleared_composer_without_a_receipt_is_uncertain_not_replayed() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    let error = deliver(&rig, "where did it go", fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[tokio::test]
async fn question_hold_writes_nothing_then_delivers_after_it_settles() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.owner.question.store(true, Ordering::SeqCst);
    let error = deliver(&rig, "held", fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error)
            .is_some_and(|reason| reason.contains(nexus_pty::WAITING_ON_A_QUESTION)),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (0, 0, 0)
    );
    rig.owner.question.store(false, Ordering::SeqCst);
    assert_eq!(deliver(&rig, "held", fast()).await, Ok(Delivered::Accepted));
}

// Round 3 P0-2 (and P2-1): a question that opens before our first Enter never takes our paste
// back (its removal keys would go to the question, and a failed removal used to report
// "deferred" with our paste still there): the paste is held with no deadline, no key at all is
// written while the question is open, and Enter follows once it settles.
#[tokio::test]
async fn question_opening_before_enter_holds_our_paste_then_enters_after_it_settles() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let owner = rig.owner.clone();
    let fake = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        owner.question.store(true, Ordering::SeqCst);
        let owner = owner.clone();
        // Outlasts paste_visible and receipt_wait.
        later(&fake, Duration::from_millis(1_500), move |_| {
            owner.question.store(false, Ordering::SeqCst);
        });
    }));
    let started = Instant::now();
    assert_eq!(
        deliver(&rig, "about to be asked", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert!(started.elapsed() >= Duration::from_millis(1_400));
    // Written once, never removed (no clear keys), one Enter after the question settled.
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 1, 0)
    );
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

#[tokio::test]
async fn operator_keystroke_after_the_paste_holds_enter_until_typing_pauses() {
    // Fallback when human input arrived without the pre-Enter gate: Enter is never pressed
    // automatically, and pausing without submitting settles uncertain without clearing.
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let screen = fake
            .upgrade()
            .and_then(|fake| fake.screen.get().and_then(Weak::upgrade));
        if let Some(screen) = screen {
            TerminalBackend::record_key_input(screen.as_ref());
        }
    }));
    let started = Instant::now();
    let error = deliver(&rig, "operator takes over", typing_quiet(300))
        .await
        .unwrap_err();
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    // No Enter pressed, no clearing keys, the text written once.
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn raw_human_input_counter_is_not_ownership() {
    // Focus events and terminal replies bump the raw input generation; only real keys count.
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let screen = Arc::downgrade(&rig.screen);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(screen) = screen.upgrade() {
            screen.record_human_input();
        }
    }));
    assert_eq!(
        deliver(&rig, "focus noise", fast()).await,
        Ok(Delivered::Accepted)
    );
}

#[tokio::test]
async fn readable_draft_is_cleared_and_restored_around_the_delivery() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake.state.lock().unwrap().composer = "half typed".into();
    rig.fake.paint();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        deliver(&rig, "bus text", fast()).await,
        Ok(Delivered::Accepted)
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), "half typed");
}

#[tokio::test]
async fn send_now_writes_ctrl_x_ctrl_s_only_with_a_queue_row() {
    // Claude 2.1.328 binds chat:sendNow to "ctrl+enter" and "ctrl+x ctrl+s"; only the chord works
    // without the kitty keyboard protocol. One write of both bytes.
    assert_eq!(super::super::CLAUDE_SEND_QUEUED_NOW, b"\x18\x13");
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    assert_eq!(
        super::super::claude_send_queued_now(&rig.screen, rig.owner.as_ref()),
        Ok(false)
    );
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 0);

    let queued = make_rig(OnEnter::Accept, false, &["queued while busy"]).await;
    assert_eq!(
        super::super::claude_send_queued_now(&queued.screen, queued.owner.as_ref()),
        Ok(true)
    );
    assert_eq!(queued.fake.snapshot(|s| s.send_now), 1);
}

#[tokio::test]
async fn send_now_writes_ctrl_x_ctrl_s_for_current_queued_chrome() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake.show(|s| {
        s.queue_ctrl_x_ctrl_s = true;
        s.queue = vec!["queued on v2.1.334".into()];
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        super::super::claude_send_queued_now(&rig.screen, rig.owner.as_ref()),
        Ok(true)
    );
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 1);
}

// ---- Native queue view and the queue hint, from captured Claude 2.1.328 screens ----

const CAPTURED_QUEUE_VISIBLE: &str = "\n ▐▛███▛█   Claude Code v2.1.328\n\n❯ T537_WARM\n\n● FIXTURE_OK\n\n✻ Sautéed for 0s · done 1:02 AM\n\n❯ T539_HOLD\n\n❯ T539_QUEUED_0\n  ⎿  Queued · ctrl+enter to send now\n\n\n\n\n\n✶ Caramelizing…\n  ⎿ \u{a0}Tip: Start small, ask Claude for a plan, and check its edits\n\n────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n❯\u{a0}Press up to edit queued messages\n────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt · ← for agents";

const CAPTURED_TYPED_HINT: &str = "\n ▐▛███▛█   Claude Code v2.1.328\n\n❯ T537_WARM\n\n● FIXTURE_OK\n\n✻ Sautéed for 0s · done 1:02 AM\n\n❯ T539_HOLD\n\n❯ T539_QUEUED_0\n  ⎿  Queued · ctrl+enter to send now\n\n\n\n\n\n✽ Caramelizing…\n  ⎿ \u{a0}Tip: Start small, ask Claude for a plan, and check its edits\n\n────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n❯\u{a0}Press up to edit queued messages\n────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)";

const CAPTURED_FOOTER_IN_BORDER: &str = "❯ T537_WARM\n● FIXTURE_OK\n\n✻ Churned for 0s · done 1:00 AM\n\n❯ T539_HOLD\n❯ T539_QUEUED_0\n\n\n\n\n\n  ⎿  Queued · ctrl+enter to send now\n\n✽ Whisking… (running UserPromptSubmit hook · 5s)\n────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n❯\u{a0}Press up to edit queued messages\n──────────────────────────────────────────────────────────────────────────────────⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt · ← for agent✶";

#[test]
fn queue_hint_under_a_queue_row_is_empty_and_typed_words_are_a_draft() {
    use nexus_pty::ComposerDraftState;
    // The captured glyph separator is an NBSP; draft extraction keeps it verbatim.
    let inspect = |screen: &str| TuiSubmitStrategy::Claude.inspect_composer_draft(screen, screen);
    assert_eq!(inspect(CAPTURED_QUEUE_VISIBLE), ComposerDraftState::Empty);
    assert_eq!(
        inspect(CAPTURED_FOOTER_IN_BORDER),
        ComposerDraftState::Empty
    );
    assert_eq!(
        inspect(CAPTURED_TYPED_HINT),
        ComposerDraftState::Readable(format!("\u{a0}{QUEUE_EDIT_HINT}"))
    );
    // The same hint with no native queue entry above the composer is typed text.
    let no_queue = CAPTURED_QUEUE_VISIBLE.replace("  ⎿  Queued · ctrl+enter to send now", "");
    assert_eq!(
        inspect(&no_queue),
        ComposerDraftState::Readable(format!("\u{a0}{QUEUE_EDIT_HINT}"))
    );
    let lines: Vec<&str> = CAPTURED_QUEUE_VISIBLE.lines().collect();
    let prompt = lines
        .iter()
        .position(|l| l.starts_with("❯\u{a0}Press"))
        .unwrap();
    assert!(is_queue_edit_hint(
        CAPTURED_QUEUE_VISIBLE,
        prompt,
        prompt + 1
    ));
    assert!(!is_queue_edit_hint(CAPTURED_TYPED_HINT, prompt, prompt + 1));
}

#[test]
fn native_queue_entries_come_only_from_the_region_above_the_composer() {
    assert_eq!(
        native_queue_entries(CAPTURED_QUEUE_VISIBLE),
        vec!["T539_QUEUED_0"]
    );
    assert_eq!(
        native_queue_entries(CAPTURED_FOOTER_IN_BORDER),
        vec!["T539_QUEUED_0"]
    );
    // The transcript quoting the queue shape is not a queue entry.
    let quoted = format!(
        "● Here is what Claude shows:\n❯ exact text\n  ⎿  Queued · ctrl+enter to send now\n● done\n\n{RULE}\n❯ \n{RULE}\n"
    );
    assert!(native_queue_entries(&quoted).is_empty());
    // A wrapped queue entry keeps its visible rows; matching ignores the soft wrap.
    let wrapped = format!(
        "● reply\n\n❯ first wrapped\n  queued input\n  ⎿  Queued · ctrl+enter to send now\n\n{RULE}\n❯ \n{RULE}\n"
    );
    let entries = native_queue_entries(&wrapped);
    assert_eq!(entries, vec!["first wrapped\nqueued input"]);
    assert!(queue_entry_shows(
        &entries[0],
        "first wrapped queued input\n"
    ));
    assert!(!queue_entry_shows(&entries[0], "first wrapped"));
    assert!(queue_entry_shows(
        "[Pasted text #3 +12 lines]",
        "long\nbus\nmessage"
    ));
    // No composer, no queue.
    assert!(native_queue_entries("❯ a\n  ⎿  Queued · ctrl+enter to send now").is_empty());
}

// ---- Receipts from the agent's own records ----

fn transcript_row(text: &str, after_ms: i64) -> TranscriptUserInput {
    static SYNTHETIC_END_OFFSET: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    TranscriptUserInput {
        session_id: Some("native".into()),
        text: text.into(),
        at_ms: Some(u64::try_from(nexus_common::now() + after_ms).unwrap()),
        end_offset: SYNTHETIC_END_OFFSET.fetch_add(1, Ordering::Relaxed),
    }
}

fn transcript_row_at_offset(text: &str, after_ms: i64, end_offset: u64) -> TranscriptUserInput {
    TranscriptUserInput {
        session_id: Some("native".into()),
        text: text.into(),
        at_ms: Some(u64::try_from(nexus_common::now() + after_ms).unwrap()),
        end_offset,
    }
}

#[tokio::test]
async fn transcript_record_confirms_delivery_when_the_hook_is_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript_path = tmp.path().join("transcript.jsonl");
    std::fs::write(&transcript_path, vec![b'x'; 100]).unwrap();
    let meta = std::fs::symlink_metadata(&transcript_path).unwrap();
    let fid = nexus_harness_claude::native::forwarder::file_identity(&meta);
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.observe_transcript_source(&transcript_path, Some(&fid), meta.len());
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("hello world", observer.clone());
    // A row at or before the pre-registration EOF fence is history, never this input's receipt,
    // regardless of its wall-clock timestamp.
    completion
        .accept_transcript_inputs(&[transcript_row_at_offset("hello world", 10, 50)])
        .await;
    assert!(!pending.was_accepted());
    // A post-fence append confirms delivery regardless of an earlier wall-clock timestamp.
    completion
        .accept_transcript_inputs(&[transcript_row_at_offset("hello world", -5_000, 150)])
        .await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn multiline_quoted_and_tabbed_text_matches_after_line_normalisation() {
    let expected = "first line\r\n\t\"quoted\" and 'single'\r    indented\ttabbed";
    let observed = "first line\n\t\"quoted\" and 'single'\n    indented\ttabbed";
    assert!(matches_submitted_prompt(expected, observed));
    // Claude's pasted-content envelope around the same text also matches.
    let enveloped = format!("<pasted_content id=\"p1\">\n{observed}\n</pasted_content id=\"p1\">");
    assert!(matches_submitted_prompt(expected, &enveloped));
    // The strict matcher still distinguishes the authored whitespace.
    let collapsed = "first line\n    \"quoted\" and 'single'\n    indented tabbed";
    assert!(!matches_submitted_prompt(expected, collapsed));
    assert!(!matches_submitted_prompt(
        expected,
        "first line\n\"quoted\" and 'double'\nindented tabbed"
    ));

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    {
        let pending = completion.register_accepted_input(expected, observer.clone());
        completion
            .accept_transcript_inputs(&[transcript_row(collapsed, 10)])
            .await;
        assert!(pending.was_accepted());
        completion
            .accept_transcript_inputs(&[transcript_row(&enveloped, 20)])
            .await;
        assert!(pending.was_accepted());
    }
    // UserPromptSubmit hook alone absorbs echo display but never settles delivery without `.jsonl`.
    let hooked = completion.register_accepted_input(expected, observer.clone());
    let submit = native_hook("UserPromptSubmit", &enveloped, 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    assert!(!hooked.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    completion
        .accept_transcript_inputs(&[transcript_row(observed, 30)])
        .await;
    assert!(hooked.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn expanded_tabs_respect_enter_hook_and_transcript_fences() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("review\tthis\nconfig", observer.clone());
    let expanded = "review    this\nconfig";
    completion.hold_receipts_until_enter(expanded, Arc::new(|| false));
    completion
        .accept_transcript_inputs(&[transcript_row(expanded, 5)])
        .await;
    assert!(!pending.was_accepted());
    completion.release_receipts_after_enter(expanded);
    let submit = native_hook("UserPromptSubmit", expanded, 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    assert!(!pending.was_accepted());
    completion
        .accept_transcript_inputs(&[
            transcript_row("review this config", 10),
            transcript_row("review that\nconfig", 20),
        ])
        .await;
    assert!(!pending.was_accepted());
    completion
        .accept_transcript_inputs(&[transcript_row(expanded, 30)])
        .await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn image_marker_does_not_identify_the_authored_attachment() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("review /tmp/a.png", observer.clone());
    let rewritten = "[Image #1]review";
    let submit = native_hook("UserPromptSubmit", rewritten, 1);
    completion.observe_hooks(&[submit], Some(1), true);
    assert!(!pending.has_bound_receipt());
    completion
        .accept_transcript_inputs(&[transcript_row(rewritten, 10)])
        .await;
    assert!(!pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exact_receipt_wins_over_a_whitespace_collision() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let tab = completion.register_accepted_input("review\tthis", observer.clone());
    let spaces = completion.register_accepted_input("review    this", observer.clone());
    let submit = native_hook("UserPromptSubmit", "review    this", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(spaces.has_bound_receipt());
    assert!(!tab.has_bound_receipt());
    completion
        .accept_transcript_inputs(&[transcript_row("review    this", 10)])
        .await;
    assert!(spaces.was_accepted());
    assert!(!tab.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unhooked_exact_row_beats_hooked_normalized_candidate() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let tab_observer = Arc::new(CountAcceptance::default());
    let spaces_observer = Arc::new(CountAcceptance::default());
    let tab = completion.register_accepted_input("review\tthis", tab_observer.clone());
    let spaces = completion.register_accepted_input("review    this", spaces_observer.clone());

    let submit = native_hook("UserPromptSubmit", "review\tthis", 1);
    completion.observe_hooks(&[submit], Some(1), true);
    assert!(tab.has_bound_receipt());
    assert!(!spaces.has_bound_receipt());

    // The first row and its replay can credit only the exact registration.
    let row = transcript_row("review    this", 10);
    for _ in 0..2 {
        completion
            .accept_transcript_inputs(std::slice::from_ref(&row))
            .await;
        assert!(spaces.was_accepted());
        assert!(!tab.was_accepted());
        assert_eq!(spaces_observer.count.load(Ordering::SeqCst), 1);
        assert_eq!(tab_observer.count.load(Ordering::SeqCst), 0);
    }

    // A distinct row may still credit the hooked registration by normalization.
    completion
        .accept_transcript_inputs(&[transcript_row("review this", 20)])
        .await;
    assert!(tab.was_accepted());
    assert_eq!(tab_observer.count.load(Ordering::SeqCst), 1);
    assert_eq!(spaces_observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn one_native_submit_never_credits_two_identical_registrations() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let first = completion.register_accepted_input("same text", observer.clone());
    let second = completion.register_accepted_input("same text", observer.clone());
    // The hook and the transcript row of one submit.
    let submit = native_hook("UserPromptSubmit", "same text\n", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    assert!(!first.was_accepted());
    completion
        .accept_transcript_inputs(&[transcript_row("same text", 10)])
        .await;
    assert!(first.was_accepted());
    assert!(!second.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn transcript_first_then_hook_accepts_once_without_a_second_echo() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("queued input", observer.clone());
    completion
        .accept_transcript_inputs(&[transcript_row("queued input", 10)])
        .await;
    assert!(pending.was_accepted());
    let submit = native_hook("UserPromptSubmit", "queued input", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    // Absorbed: the forwarder emits no second user-input event, the observer runs once.
    assert!(completion.accept_native_user_input(&submit).await);
    assert!(!completion.accept_native_user_input(&submit).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[test]
fn local_slash_command_record_matches_only_that_command() {
    let record = "<command-name>/review</command-name>\n            <command-message>review</command-message>\n            <command-args>src/lib.rs  --deep</command-args>";
    assert!(matches_local_command("/review src/lib.rs --deep\n", record));
    assert!(!matches_local_command("/review other.rs", record));
    assert!(!matches_local_command("/reviews src/lib.rs --deep", record));
    assert!(matches_local_command(
        "/clear",
        "<command-name>/clear</command-name>\n<command-message>clear</command-message>\n<command-args></command-args>"
    ));
    // Paths and other text that merely start with `/` are never commands.
    assert!(!matches_local_command(
        "/tmp/foo bar",
        "<command-name>/tmp</command-name>"
    ));
    assert!(!matches_local_command(
        "/LICENSE.md is missing",
        "<command-name>/LICENSE.md</command-name>"
    ));
    assert!(!matches_local_command("review src/lib.rs", record));
    assert!(!matches_local_command(
        "/review src/lib.rs --deep",
        "/review src/lib.rs --deep"
    ));
}

#[tokio::test]
async fn slash_command_is_confirmed_by_its_transcript_command_record() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("/review src/lib.rs\n", observer.clone());
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            // `/clear`-like commands can rotate Claude's session id.
            session_id: Some("rotated".into()),
            text: "<command-name>/review</command-name>\n<command-message>review</command-message>\n<command-args>src/lib.rs</command-args>".into(),
            at_ms: Some(u64::try_from(nexus_common::now() + 10).unwrap()),
            end_offset: 100,
        }])
        .await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn slash_command_through_the_harness_needs_no_hook() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    let writer = completion.clone();
    let record = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        writer
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "<command-name>/review</command-name>\n<command-args></command-args>".into(),
                at_ms: Some(u64::try_from(nexus_common::now()).unwrap()),
                end_offset: 100,
            }])
            .await;
    });
    let observer = Arc::new(CountAcceptance::default());
    let admission = harness
        .admit_operator_prompt("/review", observer.clone())
        .await;
    record.await.unwrap();
    assert_eq!(
        admission,
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn operator_prompt_admitted_at_native_queue_and_delivered_by_its_hook() {
    let rig = make_rig(OnEnter::Queue, false, &[]).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    let observer = Arc::new(CountAcceptance::default());
    assert_eq!(
        harness
            .admit_operator_prompt("check timings", observer.clone())
            .await,
        Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    // Claude takes the queued input later; its transcript row completes the delivery.
    let submit = native_hook("UserPromptSubmit", "check timings\n", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    completion
        .accept_transcript_inputs(&[transcript_row("check timings\n", 10)])
        .await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn natively_queued_bus_input_waits_for_its_hook_without_a_30s_failure() {
    let rig = make_rig(OnEnter::Queue, false, &[]).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    let hook = completion.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(800)).await;
        let submit = native_hook("UserPromptSubmit", "<nexus-batch>queued</nexus-batch>\n", 1);
        hook.observe_hooks(&[submit.clone()], Some(1), true);
        hook.accept_native_user_input(&submit).await;
        hook.accept_transcript_inputs(&[transcript_row("<nexus-batch>queued</nexus-batch>\n", 10)])
            .await;
    });
    let observer = Arc::new(CountAcceptance::default());
    // The dispatch busy path: queued natively, settled only by the hook.
    tokio::time::timeout(
        Duration::from_secs(10),
        harness.submit_prompt_observed(
            "<nexus-batch>queued</nexus-batch>",
            observer.clone(),
            false,
        ),
    )
    .await
    .expect("queued input waits for its hook")
    .unwrap();
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn operator_prompt_takes_the_input_lane_before_unpasted_bus_input() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let order = Arc::new(Mutex::new(Vec::new()));
    let held = completion.lock_input().await;
    let bus = {
        let (completion, order) = (completion.clone(), order.clone());
        tokio::spawn(async move {
            let _lane = completion.lock_bus_input().await;
            order.lock().unwrap().push("bus");
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let operator = {
        let (completion, order) = (completion.clone(), order.clone());
        tokio::spawn(async move {
            let _lane = completion.lock_operator_input().await;
            order.lock().unwrap().push("operator");
            tokio::time::sleep(Duration::from_millis(20)).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(held);
    operator.await.unwrap();
    bus.await.unwrap();
    assert_eq!(*order.lock().unwrap(), vec!["operator", "bus"]);
}

#[tokio::test]
async fn operator_prompt_waits_for_a_question_then_delivers() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let question = Arc::new(AtomicBool::new(true));
    let probe = question.clone();
    completion.set_question_probe(Arc::new(move || probe.load(Ordering::SeqCst)));
    let accepted = rig.fake.accepted.clone();
    let hook = completion.clone();
    // The fake's Enter fires the native hook and writes the `.jsonl` entry for the exact text.
    tokio::spawn(async move {
        while !accepted.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let submit = native_hook("UserPromptSubmit", "after the answer\n", 1);
        hook.observe_hooks(&[submit.clone()], Some(1), true);
        hook.accept_native_user_input(&submit).await;
        hook.accept_transcript_inputs(&[transcript_row("after the answer\n", 10)])
            .await;
    });
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    let settle = question.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        settle.store(false, Ordering::SeqCst);
    });
    let observer = Arc::new(CountAcceptance::default());
    let started = Instant::now();
    assert_eq!(
        harness
            .admit_operator_prompt("after the answer", observer.clone())
            .await,
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    );
    assert!(started.elapsed() >= Duration::from_millis(450));
    assert_eq!(rig.fake.snapshot(|s| s.pastes), 1);
}

#[tokio::test]
async fn retained_queue_receipts_are_bounded_before_any_write() {
    use crate::daemon::claude_native_forwarder::{
        CLAUDE_NATIVE_QUEUE_FULL, MAX_RETAINED_NATIVE_QUEUE_INPUTS,
    };
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    for index in 0..MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        assert!(!completion.native_queue_is_full());
        let pending = completion.register_accepted_input(
            format!("queued {index}"),
            Arc::new(CountAcceptance::default()),
        );
        pending.retain_after_queue_admission().unwrap();
    }
    assert!(completion.native_queue_is_full());

    struct CountingInput(AtomicUsize);
    #[async_trait]
    impl HarnessInput for CountingInput {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let input = Arc::new(CountingInput(AtomicUsize::new(0)));
    let harness = ClaudeNativeHarness {
        input: input.clone(),
        completion: completion.clone(),
    };
    assert_eq!(
        harness
            .admit_operator_prompt("one too many", Arc::new(CountAcceptance::default()))
            .await,
        Err(CLAUDE_NATIVE_QUEUE_FULL.to_string())
    );
    assert_eq!(input.0.load(Ordering::SeqCst), 0);
    // An admitted receipt is never evicted; its `.jsonl` record frees the slot.
    let submit = native_hook("UserPromptSubmit", "queued 0", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    completion
        .accept_transcript_inputs(&[transcript_row("queued 0", 10)])
        .await;
    assert!(!completion.native_queue_is_full());
}

// ---- Independent review of b234add9: findings 1-13 ----

/// Claude 2.x permission dialog: it replaces the composer, and its selection row is `❯ 1. Yes`.
const PERMISSION_DIALOG: &str = "────────────────────────────────────────────────────────────\n Bash command\n\n   rm -rf build\n   Remove the build directory\n\n Do you want to proceed?\n ❯ 1. Yes\n   2. Yes, and don't ask again for rm commands in /repo\n   3. No, and tell Claude what to do differently (esc)";

/// A boxed dialog whose bottom edge closes the `❯` region: read as a draft before the fix.
const BOXED_DIALOG: &str = "╭──────────────────────────────────────────╮\n│ Do you want to proceed?                  │\n│ ❯ 1. Yes                                 │\n│   2. No, and tell Claude what to do (esc)│\n╰──────────────────────────────────────────╯";

/// Run `change` on the fake from a plain thread after `delay` (the TUI repaints on its own).
fn later(
    fake: &Arc<FakeClaude>,
    delay: Duration,
    change: impl FnOnce(&FakeClaude) + Send + 'static,
) {
    let fake = Arc::downgrade(fake);
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        if let Some(fake) = fake.upgrade() {
            change(&fake);
        }
    });
}

/// What Claude shows right after our paste, in place of the inline paste.
fn on_paste_show(rig: &Rig, change: impl Fn(&mut FakeState) + Send + Sync + 'static) {
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            fake.show(&change);
        }
    }));
}

fn is_question_hold(error: &str) -> bool {
    nexus_pty::parse_headed_pre_entry_deferred(error)
        .is_some_and(|reason| reason.contains(nexus_pty::WAITING_ON_A_QUESTION))
}

// Finding 1: a question that hides the composer after the paste is waited out, then Entered.
#[tokio::test]
async fn question_dialog_hiding_the_composer_after_the_paste_is_waited_out_then_entered() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let owner = rig.owner.clone();
    let fake = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let (opens, settles) = (owner.clone(), owner.clone());
        // Opens before the first Enter is due and outlasts every bounded wait.
        later(&fake, Duration::from_millis(5), move |fake| {
            opens.question.store(true, Ordering::SeqCst);
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
        let owner = settles;
        later(&fake, Duration::from_millis(2_000), move |fake| {
            owner.question.store(false, Ordering::SeqCst);
            fake.show(|s| s.dialog = None);
        });
    }));
    let started = Instant::now();
    assert_eq!(
        deliver(&rig, "after the permission", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert!(started.elapsed() >= Duration::from_millis(1_900));
    // Written once, one Enter after the dialog closed, nothing into the dialog.
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

// Findings 1 and 10: a dialog the broker does not track, answered from the keyboard.
#[tokio::test]
async fn untracked_dialog_answered_from_the_keyboard_after_the_paste_still_gets_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = rig.fake.clone();
    let screen = Arc::downgrade(&rig.screen);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let screen = screen.clone();
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
        later(&fake, Duration::from_millis(1_200), move |fake| {
            // The operator presses "1" in the dialog; Claude closes it.
            if let Some(screen) = screen.upgrade() {
                TerminalBackend::record_key_input(screen.as_ref());
            }
            fake.show(|s| s.dialog = None);
        });
    }));
    assert_eq!(
        deliver(&rig, "queued behind a permission", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
}

// Finding 2: split and partial placeholders, and placeholder plus inline text, are our paste.
#[tokio::test]
async fn two_placeholder_chunks_still_get_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    on_paste_show(&rig, |s| {
        s.composer = "[Pasted text #1 +3 lines][Pasted text #2 +4 lines]".into()
    });
    assert_eq!(
        deliver(&rig, "a\nb\nc\nd\ne\nf\ng\nh", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[tokio::test]
async fn placeholder_plus_inline_text_still_gets_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    on_paste_show(&rig, |s| {
        s.composer = "[Pasted text #1 +3 lines] and the closing line".into()
    });
    assert_eq!(
        deliver(&rig, "one\ntwo\nthree\nfour\nand the closing line", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[tokio::test]
async fn partially_rendered_paste_still_gets_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    on_paste_show(&rig, |s| {
        s.composer = s.composer.lines().next().unwrap_or_default().to_owned()
    });
    assert_eq!(
        deliver(&rig, "first line\nsecond line\nthird line", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

/// Antigravity's composer scrolls a tall paste past the bottom of the screen: no bottom border.
struct FakeAgy {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    composer: Mutex<String>,
    scrolled: AtomicBool,
    enters: AtomicUsize,
    accepted: Arc<AtomicBool>,
}

impl FakeAgy {
    fn paint(&self) {
        let composer = self.composer.lock().unwrap().clone();
        let mut frame = format!("\x1b[2J\x1b[H● earlier reply\r\n\r\n{RULE}\r\n");
        if composer.is_empty() {
            frame.push_str(&format!("> \r\n{RULE}\r\n  ? for help\x1b[4;3H"));
        } else {
            let mut lines = composer.lines();
            frame.push_str(&format!("> {}", lines.next().unwrap_or_default()));
            for line in lines {
                frame.push_str(&format!("\r\n  {line}"));
            }
            if !self.scrolled.load(Ordering::SeqCst) {
                let row = 3 + composer.lines().count();
                frame.push_str(&format!("\r\n{RULE}\x1b[{row};3H"));
            }
        }
        let _ = self.output.send(frame.into_bytes());
    }
}

impl nexus_pty::TerminalWriter for FakeAgy {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            *self.composer.lock().unwrap() =
                String::from_utf8_lossy(&bytes[6..bytes.len() - 6]).replace('\r', "\n");
        } else if bytes == b"\r" {
            self.enters.fetch_add(1, Ordering::SeqCst);
            self.composer.lock().unwrap().clear();
            self.accepted.store(true, Ordering::SeqCst);
        }
        self.paint();
        Ok(())
    }
}

struct FakeAgyTerminal(Arc<FakeAgy>);
impl TerminalBackend for FakeAgyTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.0.output.subscribe(),
            writer: self.0.clone(),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 14))
    }
}

#[tokio::test]
async fn agy_scrolled_composer_gets_enter_after_its_bottom_border_returns() {
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let fake = Arc::new(FakeAgy {
        output,
        composer: Mutex::default(),
        scrolled: AtomicBool::new(true),
        enters: AtomicUsize::new(0),
        accepted: Arc::new(AtomicBool::new(false)),
    });
    let screen = ScreenModelBackend::wrap(Arc::new(FakeAgyTerminal(fake.clone())));
    fake.paint();
    for _ in 0..200 {
        if screen.contents().contains("? for help") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let owner = FixtureOwner::default();
    let accepted = fake.accepted.clone();
    let text = (1..=9)
        .map(|n| format!("agy line {n}"))
        .collect::<Vec<_>>()
        .join("\n");
    let drive = async {
        deliver_headed_prompt(
            &DeliveryTarget {
                input: &AliveInput,
                terminal: &screen,
                owner: &owner,
                strategy: TuiSubmitStrategy::Antigravity,
                append_trailing_newline: false,
                label: "fixture",
                yields_to_operator: true,
            },
            &text,
            &DeliveryEvidence {
                accepted: &move || accepted.load(Ordering::SeqCst),
                native_queue: false,
                receipt_kind: nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
            },
            fast(),
        )
        .await
    };
    let restore_border = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !screen.contents().contains("agy line 7") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("paste rendered in the scrolled composer");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(fake.enters.load(Ordering::SeqCst), 0);
        fake.scrolled.store(false, Ordering::SeqCst);
        fake.paint();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(drive, restore_border)
    })
    .await
    .expect("held paste submits once the closing border returns");
    assert_eq!(result, Ok(Delivered::Accepted));
    assert_eq!(fake.enters.load(Ordering::SeqCst), 1);
}

#[test]
fn agy_scrolled_composer_reads_as_ink() {
    let screen = format!("● reply\n{RULE}\n> one\n  two\n  three\n  four");
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&screen, &screen),
        nexus_pty::ComposerInk::Ink
    );
}

// Finding 3: a receipt that arrives while our paste is still in the composer belongs to another
// submit of the same text; keep pressing Enter.
#[tokio::test]
async fn foreign_identical_receipt_before_our_enter_never_strands_the_paste() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let accepted = rig.fake.accepted.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        // A human-queued identical "continue" is dequeued and its hook binds to us.
        accepted.store(true, Ordering::SeqCst);
    }));
    assert_eq!(
        deliver(&rig, "continue", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

// Finding 8: after every Enter the composer still shows our paste: nothing was taken.
#[tokio::test]
async fn retries_exhausted_with_the_paste_visible_defer_and_leave_nothing_behind() {
    let rig = make_rig(OnEnter::Ignore, true, &[]).await;
    let error = deliver(&rig, "a\nb\nc\nd", fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(nexus_pty::parse_headed_delivery_uncertain(&error).is_none());
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 2));
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

// Finding 9: an operator prompt waiting for the lane makes unwritten bus input yield at once,
// even while the bus input waits in the composer check (here: operator typing).
#[tokio::test]
async fn lens_prompt_waiting_while_bus_waits_for_the_composer_makes_bus_yield() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    TerminalBackend::record_key_input(rig.screen.as_ref());
    let owner = rig.owner.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        owner.operator_waiting.store(true, Ordering::SeqCst);
    });
    let started = Instant::now();
    let error = deliver(
        &rig,
        "bus text",
        DeliveryTiming {
            prompt_ready: Duration::from_secs(10),
            ..fast()
        },
    )
    .await
    .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error)
            .is_some_and(|reason| reason.contains("operator prompt goes first")),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (0, 0, 0)
    );
}

// Finding 10: a dialog the broker does not track still holds, and no key goes into it.
#[tokio::test]
async fn untracked_boxed_dialog_holds_without_a_key_or_a_restored_option_draft() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake.show(|s| s.dialog = Some(BOXED_DIALOG.into()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let error = deliver(&rig, "bus text", fast()).await.unwrap_err();
    assert!(is_question_hold(&error), "{error}");
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.pastes, s.enters, s.other_writes, s.dialog_keys)),
        (0, 0, 0, 0)
    );
    assert!(rig.screen.saved_drafts().is_empty());
}

#[test]
fn dialog_detection_is_confined_to_the_dialog_and_never_reads_a_draft_as_one() {
    use nexus_harness_claude::native::input_recovery::blocking_dialog;
    let live = |composer: &str| {
        format!("● Do you want to proceed? I can run it.\n\n{RULE}\n❯ {composer}\n{RULE}\n  ⏵⏵ bypass permissions on (shift+tab to cycle)")
    };
    assert!(blocking_dialog(&format!("● reply\n\n{PERMISSION_DIALOG}")).is_some());
    assert!(blocking_dialog(BOXED_DIALOG).is_some());
    assert!(blocking_dialog(&format!(
        "● reply\n ☐ Pick one\n Which file?\n ❯ 1. src/lib.rs\n   2. src/main.rs\n Enter to select · ↑/↓ to navigate · Esc to cancel"
    ))
    .is_some());
    // Transcript text and a numbered draft in a live composer are not dialogs.
    assert!(blocking_dialog(&live("")).is_none());
    assert!(blocking_dialog(&live("1. first item")).is_none());
    assert!(blocking_dialog(&live("Do you want to proceed?")).is_none());
}

// Finding 11: a todo list under the spinner does not hide the native queue.
#[test]
fn native_queue_entries_are_read_through_a_todo_list_under_the_spinner() {
    let screen = format!(
        "● working\n\n❯ first queued\n  ⎿  Queued · ctrl+enter to send now\n❯ second queued\n  ⎿  Queued · ctrl+enter to send now\n\n✶ Caramelizing… (esc to interrupt · ctrl+t to hide todos)\n  ⎿  ☐ Read the review\n     ☐ Fix finding 11\n     ☒ Write the test\n\n{RULE}\n❯\u{a0}{QUEUE_EDIT_HINT}\n{RULE}\n  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt"
    );
    assert_eq!(
        native_queue_entries(&screen),
        vec!["first queued", "second queued"]
    );
}

// Finding 11: Claude takes several queued inputs at one boundary as one submit.
#[tokio::test]
async fn merged_queued_submit_credits_every_queued_input_it_carries() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let first = completion.register_bus_accepted_input(
        "<nexus id=\"m_first\">first queued</nexus>\n",
        observer.clone(),
    );
    let first_done = first.queued_settlement();
    first.retain_after_queue_admission().unwrap();
    let second = completion.register_bus_accepted_input(
        "<nexus id=\"m_second\">second queued</nexus>\n",
        observer.clone(),
    );
    let second_done = second.queued_settlement();
    second.retain_after_queue_admission().unwrap();
    let submit = native_hook(
        "UserPromptSubmit",
        "<nexus id=\"m_first\">first queued</nexus> and a note\n<nexus id=\"m_second\">second queued</nexus>",
        1,
    );
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    let row = transcript_row(submit.prompt.as_deref().unwrap(), 10);
    completion.accept_transcript_inputs(&[row]).await;
    assert!(completion.accept_native_user_input(&submit).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
    assert_eq!(first_done.await, Ok(()));
    assert_eq!(second_done.await, Ok(()));
}

// Finding 4: natively queued bus input returns at its queued receipt; the next message pastes
// at once; each settles on its own transcript record, however long Claude's queue takes.
#[tokio::test]
async fn queued_bus_messages_return_at_the_queue_and_settle_on_their_hooks() {
    let rig = make_rig(OnEnter::Queue, false, &[]).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    let observer = Arc::new(CountAcceptance::default());
    let mut settlements = Vec::new();
    for text in [
        "<nexus id=\"m_one\">one</nexus>",
        "<nexus id=\"m_two\">two</nexus>",
    ] {
        let admission = tokio::time::timeout(
            Duration::from_secs(5),
            harness.submit_bus_prompt_observed(text, observer.clone()),
        )
        .await
        .expect("queued bus input returns at its queued receipt, not at its hook")
        .unwrap();
        let nexus_contracts::BusPromptAdmission::NativeQueued(settlement) = admission else {
            panic!("expected a native queue admission");
        };
        settlements.push(settlement);
    }
    // Both were written before either hook: message two never waited for message one.
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.queue.len())), (2, 2));
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    let mut settlements = settlements.into_iter();
    let first = settlements.next().unwrap();
    let second = settlements.next().unwrap();
    let pending = tokio::spawn(first);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !pending.is_finished(),
        "no settlement before the transcript record"
    );
    for (index, text) in ["one", "two"].iter().enumerate() {
        let prompt = format!("<nexus id=\"m_{text}\">edited {text}</nexus>\n");
        let submit = native_hook("UserPromptSubmit", &prompt, index as u64 + 1);
        completion.observe_hooks(&[submit.clone()], Some(index as u64 + 1), true);
        assert!(completion.accept_native_user_input(&submit).await);
        completion
            .accept_transcript_inputs(&[transcript_row(&prompt, 10)])
            .await;
    }
    assert_eq!(pending.await.unwrap(), Ok(()));
    assert_eq!(second.await, Ok(()));
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

// Finding 5: a model switch waiting for idle defers the input, never a terminal failure.
#[tokio::test]
async fn model_switch_pending_defers_the_input() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.seed_model_catalog(
        nexus_harness_claude::native::model_catalog::ModelCatalog::parse_initialize_stream(
            &serde_json::json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": "1",
                    "response": {
                        "models": [{
                            "value": "opus",
                            "displayName": "Opus 4.6",
                            "resolvedModel": "claude-opus-4-6",
                            "supportsEffort": true,
                            "supportedEffortLevels": ["low", "medium", "high"]
                        }]
                    }
                }
            })
            .to_string(),
        ),
    );
    let harness = ClaudeNativeHarness {
        input: Arc::new(AliveInput),
        completion: completion.clone(),
    };
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "in progress", 1)],
        Some(1),
        true,
    );
    crate::daemon::services::acp_session::MODEL_SWITCH_CHECK
        .scope(
            Arc::new(|| Ok(())),
            harness.acp_call(
                "_nexus/session/queue_model_switch",
                serde_json::json!({"sessionId":"s","modelId":"opus"}),
            ),
        )
        .await
        .unwrap();
    let operator = harness
        .admit_operator_prompt("after the switch", Arc::new(CountAcceptance::default()))
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&operator)
            .is_some_and(|reason| reason.contains("model switch pending")),
        "{operator}"
    );
    // Bus messages from other agents may pass a waiting (unwritten) switch mid-turn so
    // inter-agent traffic is never wedged, while the operator's own message stays held.
    completion
        .before_model_sensitive_input_for(
            &AliveInput,
            crate::daemon::claude_native_forwarder::ModelSensitiveCaller::Bus,
        )
        .await
        .expect("bus message must pass a waiting model switch mid-turn");
}

// Finding 6: receipts for inputs no longer in Claude's queue expire; the cap counts only while
// a queue row is visible.
#[tokio::test]
async fn retained_receipts_expire_once_the_queue_no_longer_shows_them() {
    use crate::daemon::claude_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    // Claude is known idle (round 3: an unknown turn state never orphans a receipt).
    completion.observe_hooks(
        &[
            native_hook("UserPromptSubmit", "warm up", 1),
            native_hook("Stop", "", 2),
        ],
        Some(2),
        true,
    );
    assert!(!completion.is_unknown() && !completion.has_open_turn());
    let visible = Arc::new(AtomicBool::new(true));
    let probe = visible.clone();
    completion.set_queue_rows_probe(Arc::new(move || {
        Some(if probe.load(Ordering::SeqCst) {
            vec!["queued".into()]
        } else {
            Vec::new()
        })
    }));
    let mut settlements = Vec::new();
    for index in 0..MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        let pending = completion.register_accepted_input(
            format!("edited away {index}"),
            Arc::new(CountAcceptance::default()),
        );
        settlements.push(pending.queued_settlement());
        pending.retain_after_queue_admission().unwrap();
    }
    assert!(completion.native_queue_is_full());
    // The operator edited the queue away (Up, Esc): no queue row, no open turn.
    visible.store(false, Ordering::SeqCst);
    assert!(
        !completion.native_queue_is_full(),
        "the cap counts only visible queues"
    );
    let first = settlements.remove(0);
    let error = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("an orphaned receipt settles")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    // Expired, not evicted to make room: a later queue row finds the slots free.
    visible.store(true, Ordering::SeqCst);
    assert!(!completion.native_queue_is_full());
}

#[tokio::test]
async fn retained_receipts_never_expire_while_their_queue_row_is_visible() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(vec!["queued".into()])));
    let pending =
        completion.register_accepted_input("still queued", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    pending.retain_after_queue_admission().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(800), settlement)
            .await
            .is_err(),
        "a visibly queued input stays pending"
    );
}

// Finding 12: send now checks the question hold, dialogs and the operator's draft.
#[tokio::test]
async fn send_now_refuses_with_a_question_open_or_a_draft_in_the_composer() {
    let rig = make_rig(OnEnter::Accept, false, &["queued while busy"]).await;
    rig.owner.question.store(true, Ordering::SeqCst);
    assert!(super::super::claude_send_queued_now(&rig.screen, rig.owner.as_ref()).is_err());
    rig.owner.question.store(false, Ordering::SeqCst);
    rig.fake.show(|s| s.composer = "my own draft".into());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(super::super::claude_send_queued_now(&rig.screen, rig.owner.as_ref()).is_err());
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 0);
}

// ---- bus_paste_recovery scenarios on the new driver (finding 13) ----

struct ClosedScreen(Arc<Mutex<Vec<Vec<u8>>>>);
struct RecordWrites(Arc<Mutex<Vec<Vec<u8>>>>);
impl nexus_pty::TerminalWriter for RecordWrites {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}
impl TerminalBackend for ClosedScreen {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        let (sender, reader) = tokio::sync::broadcast::channel(8);
        drop(sender);
        nexus_pty::TerminalAttachment {
            reader,
            writer: Arc::new(RecordWrites(self.0.clone())),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
}

// t503: an unavailable screen defers without writing.
#[tokio::test]
async fn port_unavailable_screen_defers_without_writing() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let screen = ScreenModelBackend::wrap(Arc::new(ClosedScreen(writes.clone())));
    tokio::time::timeout(Duration::from_secs(2), async {
        while screen.input_screen_available() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let owner = FixtureOwner::default();
    let error = deliver_headed_prompt(
        &DeliveryTarget {
            input: &AliveInput,
            terminal: &screen,
            owner: &owner,
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "fixture",
            yields_to_operator: true,
        },
        "owned payload for the unavailable terminal",
        &DeliveryEvidence {
            accepted: &|| false,
            native_queue: true,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
        },
        fast(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        nexus_pty::parse_headed_pre_entry_deferred(&error),
        Some("bus message waiting: terminal screen evidence is unavailable")
    );
    assert!(writes.lock().unwrap().is_empty());
}

// t464: activity chrome above the composer and the collapsed paste are no obstacle to one Enter.
#[tokio::test]
async fn port_activity_chrome_with_a_collapsed_paste_gets_one_enter() {
    let rig = make_rig(OnEnter::Accept, true, &["background work"]).await;
    assert_eq!(
        deliver(&rig, "1\n2\n3\n4\n5\n6\n7", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// t464: a modal gap between the paste and Enter never re-arms or rewrites the paste.
#[tokio::test]
async fn port_pre_enter_modal_gap_writes_the_paste_once_and_enters_once() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
        later(&fake, Duration::from_millis(400), |fake| {
            fake.show(|s| s.dialog = None);
        });
    }));
    assert_eq!(
        deliver(&rig, "<nexus-batch>fixture</nexus-batch>", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
}

// t464: the binding retired after the paste: no Enter, outcome unknown, never replayed.
#[tokio::test]
async fn port_binding_retired_after_the_paste_sends_no_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let owner = rig.owner.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        owner.retired.store(true, Ordering::SeqCst);
    }));
    let error = deliver(&rig, "retired", fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
}

// t464: the bus no longer waits for an open turn: a busy Claude queues it natively.
#[tokio::test]
async fn port_bus_input_during_an_open_turn_pastes_at_once() {
    let rig = make_rig(OnEnter::Queue, false, &["already queued"]).await;
    let started = Instant::now();
    assert_eq!(
        deliver(&rig, "arrives mid-turn", fast()).await,
        Ok(Delivered::Queued)
    );
    assert!(started.elapsed() < Duration::from_secs(1));
}

// ---- The operator types into the composer holding our paste (live repro 8a05a324) ----

fn typing_quiet(ms: u64) -> DeliveryTiming {
    DeliveryTiming {
        typing_quiet: Duration::from_millis(ms),
        ..fast()
    }
}

/// The operator types `typed` at the composer's cursor: a real keystroke, then Claude repaints.
fn operator_types(fake: &FakeClaude, typed: &str) {
    if let Some(screen) = fake.screen.get().and_then(Weak::upgrade) {
        TerminalBackend::record_key_input(screen.as_ref());
    }
    let typed = typed.to_owned();
    fake.show(move |s| s.composer.push_str(&typed));
}

/// Right after our paste (collapsed or inline), the operator types `typed` into the composer.
fn operator_types_after_paste(rig: &Rig, typed: &'static str) {
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            operator_types(&fake, typed);
        }
    }));
}

const MULTILINE: &str = "line one\nline two\nline three\nline four";

async fn deliver_as(
    rig: &Rig,
    text: &str,
    timing: DeliveryTiming,
    owner: &dyn HeadedTurnState,
    accepted: &(dyn Fn() -> bool + Sync),
) -> Result<Delivered, String> {
    deliver_headed_prompt(
        &DeliveryTarget {
            input: &AliveInput,
            terminal: &rig.screen,
            owner,
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "fixture",
            yields_to_operator: true,
        },
        text,
        &DeliveryEvidence {
            accepted,
            native_queue: true,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        },
        timing,
    )
    .await
}

// The live repro: attached typing arrives 1ms after our bus paste (`enters == 0`).
// The pre-Enter gate holds the human's bytes out of the PTY while the driver waits for the paste
// to paint, clears ONLY our untouched bus paste, releases the gate so Owner's typing lands in an
// empty composer, and returns `headed_pre_entry_deferred` for safe bus retry.
#[tokio::test]
async fn gated_operator_typing_right_after_bus_paste_clears_paste_and_yields_unmixed_composer()
{
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake_for_paste = Arc::downgrade(&rig.fake);
    let screen_for_paste = Arc::downgrade(&rig.screen);
    let human_landed = Arc::new(AtomicBool::new(false));
    let human_landed_hook = human_landed.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let Some(fake) = fake_for_paste.upgrade() else {
            return;
        };
        let Some(screen) = screen_for_paste.upgrade() else {
            return;
        };
        // Simulate a paste whose TUI paint lands shortly after the PTY write.
        fake.show(|state| state.composer.clear());
        let fake_paint = Arc::downgrade(&fake);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(35));
            if let Some(fake) = fake_paint.upgrade() {
                fake.show(|state| state.composer = "[Pasted text #1 +3 lines]".into());
            }
        });
        let human_landed_task = human_landed_hook.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let gate = {
                let fence = screen.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                TerminalBackend::record_key_input(screen.as_ref());
                screen.intercept_pre_enter_paste()
            }
            .expect("pre-Enter paste gate must be active before Enter");
            gate.wait_released(Duration::from_secs(3)).await;
            let fence = screen.key_write_fence();
            let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
            TerminalBackend::record_key_input(screen.as_ref());
            fake.show(|state| state.composer.push_str(" T537_HAND_AFTER"));
            human_landed_task.store(true, Ordering::SeqCst);
        });
    }));

    let error = deliver(
        &rig,
        "<nexus id=\"m_repro\">T537_BUS_BEFOREHAND</nexus>",
        fast(),
    )
    .await
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "must defer cleanly for retry, got: {error}"
    );
    for _ in 0..50 {
        if human_landed.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(human_landed.load(Ordering::SeqCst));
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    assert_eq!(
        rig.fake.snapshot(|s| s.composer.clone()),
        " T537_HAND_AFTER",
        "Owner's typing must land alone in an empty composer, never mixed with bus paste"
    );

    // Owner submits his own prompt, then the deferred bus retry delivers standalone.
    rig.fake.show(|state| state.composer.clear());
    *rig.fake.on_paste.lock().unwrap() = None;
    assert_eq!(
        deliver(
            &rig,
            "<nexus id=\"m_repro\">T537_BUS_BEFOREHAND</nexus>",
            DeliveryTiming {
                typing_quiet: Duration::from_millis(20),
                ..fast()
            },
        )
        .await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (2, 1));
}

#[tokio::test]
async fn gated_operator_typing_with_displaced_draft_restores_draft_before_releasing_keys() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake
        .show(|state| state.composer = "my earlier draft".into());
    for _ in 0..200 {
        if rig.screen.contents().contains("my earlier draft") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(rig.screen.contents().contains("my earlier draft"));
    let fake_for_paste = Arc::downgrade(&rig.fake);
    let screen_for_paste = Arc::downgrade(&rig.screen);
    let human_landed = Arc::new(AtomicBool::new(false));
    let human_landed_hook = human_landed.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let Some(fake) = fake_for_paste.upgrade() else {
            return;
        };
        let Some(screen) = screen_for_paste.upgrade() else {
            return;
        };
        // Only intercept the bus paste (first paste), not the restored draft paste.
        if fake.snapshot(|s| s.pastes) != 1 {
            return;
        }
        let human_landed_task = human_landed_hook.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let gate = {
                let fence = screen.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                TerminalBackend::record_key_input(screen.as_ref());
                screen.intercept_pre_enter_paste()
            }
            .expect("pre-Enter paste gate active");
            gate.wait_released(Duration::from_secs(3)).await;
            let fence = screen.key_write_fence();
            let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
            TerminalBackend::record_key_input(screen.as_ref());
            fake.show(|state| state.composer.push_str(" continued"));
            human_landed_task.store(true, Ordering::SeqCst);
        });
    }));

    let error = deliver(&rig, "<nexus id=\"m_draft\">bus body</nexus>", fast())
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    for _ in 0..50 {
        if human_landed.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(human_landed.load(Ordering::SeqCst));
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (2, 0));
    assert_eq!(
        rig.fake.snapshot(|s| s.composer.clone()),
        "my earlier draft continued"
    );
}

#[tokio::test]
async fn pre_enter_gate_timeout_revokes_cleanup_and_draft_restore() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake
        .show(|state| state.composer = "my earlier draft".into());
    for _ in 0..200 {
        if rig.screen.contents().contains("my earlier draft") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(rig.screen.contents().contains("my earlier draft"));

    let fake_for_paste = Arc::downgrade(&rig.fake);
    let screen_for_paste = Arc::downgrade(&rig.screen);
    let human_landed = Arc::new(AtomicBool::new(false));
    let human_landed_hook = human_landed.clone();
    let pre_paste_writes = Arc::new(AtomicUsize::new(usize::MAX));
    let pre_paste_writes_hook = pre_paste_writes.clone();
    let writes_at_revoke = Arc::new(AtomicUsize::new(usize::MAX));
    let writes_at_revoke_hook = writes_at_revoke.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let Some(fake) = fake_for_paste.upgrade() else {
            return;
        };
        let Some(screen) = screen_for_paste.upgrade() else {
            return;
        };
        if fake.snapshot(|s| s.pastes) != 1 {
            return;
        }
        let writes_before_cleanup = fake.snapshot(|s| s.other_writes);
        pre_paste_writes_hook.store(writes_before_cleanup, Ordering::SeqCst);
        let human_landed_task = human_landed_hook.clone();
        let writes_at_revoke_task = writes_at_revoke_hook.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let gate = {
                let fence = screen.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                TerminalBackend::record_key_input(screen.as_ref());
                screen.intercept_pre_enter_paste()
            }
            .expect("pre-Enter paste gate active");
            for _ in 0..100 {
                if fake.snapshot(|s| s.other_writes) > writes_before_cleanup {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(
                fake.snapshot(|s| s.other_writes) > writes_before_cleanup,
                "clear_composer_under_gate must have started mid-cleanup before waiter timeout"
            );
            let released = gate.wait_released(Duration::from_millis(20)).await;
            assert!(!released, "wait_released must return false on 20ms timeout");
            {
                let fence = screen.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                TerminalBackend::record_key_input(screen.as_ref());
                gate.revoke();
                screen.revoke_pre_enter_paste();
                writes_at_revoke_task.store(fake.snapshot(|s| s.other_writes), Ordering::SeqCst);
                fake.show(|state| state.composer.push_str(" T549_HUMAN_AFTER_TIMEOUT"));
            }
            human_landed_task.store(true, Ordering::SeqCst);
        });
    }));

    let error = deliver(
        &rig,
        "<nexus id=\"m_timeout\">bus body</nexus>",
        DeliveryTiming {
            paste_settle: Duration::from_millis(50),
            poll: Duration::from_millis(50),
            ..fast()
        },
    )
    .await
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "timed-out gate revocation must settle uncertain, got: {error}"
    );
    for _ in 0..50 {
        if human_landed.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(human_landed.load(Ordering::SeqCst));
    let baseline_writes = pre_paste_writes.load(Ordering::SeqCst);
    let revoked_writes = writes_at_revoke.load(Ordering::SeqCst);
    assert_ne!(baseline_writes, usize::MAX);
    assert_ne!(revoked_writes, usize::MAX);
    assert!(
        revoked_writes > baseline_writes,
        "clear_composer_under_gate must have executed at least one step before revocation"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.other_writes),
        revoked_writes,
        "0 erase keys may be written after gate revocation"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters)),
        (1, 0),
        "0 draft-restore pastes and 0 Enters after gate revocation"
    );
    assert!(
        rig.fake
            .snapshot(|s| s.composer.ends_with(" T549_HUMAN_AFTER_TIMEOUT")),
        "human text must remain untouched in composer, got: {:?}",
        rig.fake.snapshot(|s| s.composer.clone())
    );
    assert_eq!(
        rig.screen.saved_drafts(),
        vec!["my earlier draft".to_string()],
        "displaced draft must be saved for operator recovery instead of pasted over human input"
    );
}

#[tokio::test]
async fn mixed_ctrl_c_frame_revokes_headed_cleanup_and_saves_draft() {
    use super::super::headed_delivery::{
        clear_composer_under_gate, restore_draft_under_gate, yield_pre_enter_paste,
    };
    use crate::daemon::terminal_socket::{
        forward_attached_input, CtrlCInterruptGuard, CtrlCOutcome,
    };

    struct CountingCtrlC(AtomicUsize);

    #[async_trait::async_trait]
    impl CtrlCInterruptGuard for CountingCtrlC {
        async fn handle_ctrl_c(&self, _session: &nexus_contracts::SessionId) -> CtrlCOutcome {
            self.0.fetch_add(1, Ordering::SeqCst);
            CtrlCOutcome::Held {
                notice: "held".into(),
            }
        }
    }

    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake.show(|state| state.composer = "bus paste".into());
    for _ in 0..200 {
        if rig.screen.contents().contains("bus paste") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(rig.screen.contents().contains("bus paste"));

    let gate = rig.screen.begin_pre_enter_paste();
    let backend: Arc<dyn TerminalBackend> = rig.screen.clone();
    let writer = backend.attach().writer;
    let ctrl_c_impl = Arc::new(CountingCtrlC(AtomicUsize::new(0)));
    let ctrl_c_guard: Arc<dyn CtrlCInterruptGuard> = ctrl_c_impl.clone();
    let (_binding_tx, binding_active) = tokio::sync::watch::channel(true);
    let (notice_tx, _notice_rx) = tokio::sync::mpsc::channel(8);
    let session = nexus_contracts::SessionId("s-mixed-ctrlc".into());

    forward_attached_input(
        b"before\x03after".to_vec(),
        &session,
        &backend,
        &writer,
        &ctrl_c_guard,
        &binding_active,
        &notice_tx,
        Duration::from_secs(3),
    )
    .await;

    assert_eq!(ctrl_c_impl.0.load(Ordering::SeqCst), 1);
    assert!(gate.is_revoked());
    assert!(!gate.is_active_unrevoked());

    let baseline = rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes));
    let target = DeliveryTarget {
        input: &AliveInput,
        terminal: &rig.screen,
        owner: rig.owner.as_ref(),
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: true,
        label: "fixture",
        yields_to_operator: true,
    };

    let expected_mux_viewer_seq = rig.screen.human_input_snapshot().mux_viewer_seq;
    assert!(!clear_composer_under_gate(&target, &gate, expected_mux_viewer_seq, fast(), 1).await);
    assert!(
        !restore_draft_under_gate(
            &target,
            &gate,
            expected_mux_viewer_seq,
            "displaced draft",
            fast()
        )
        .await
    );
    let (res, _mark, _mux_seq, draft_handled) = yield_pre_enter_paste(
        &target,
        fast(),
        "bus paste",
        expected_mux_viewer_seq,
        Some(gate),
        Some("second displaced"),
    )
    .await;
    let err = res.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&err).is_some(),
        "yield_pre_enter_paste after Ctrl+C revocation must settle uncertain, got: {err}"
    );
    assert!(draft_handled);
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        baseline,
        "revoked clear/restore/yield helpers must write 0 bytes to the composer"
    );
    assert_eq!(
        rig.screen.saved_drafts(),
        vec![
            "displaced draft".to_string(),
            "second displaced".to_string()
        ]
    );
}

#[tokio::test]
async fn non_gated_operator_typing_never_presses_enter_and_settles_uncertain_after_pause() {
    let rig = make_rig(OnEnter::Accept, true, &[]).await;
    operator_types_after_paste(&rig, " T537_HAND_AFTER");
    let started = Instant::now();
    let error = deliver(&rig, MULTILINE, typing_quiet(150))
        .await
        .unwrap_err();
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn operator_types_into_our_paste_and_submits_it_themselves_is_delivered() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    operator_types_after_paste(&rig, " and my note");
    let accepted = rig.fake.accepted.clone();
    later(&rig.fake, Duration::from_millis(250), |fake| {
        // The operator presses Enter: Claude submits our text and theirs; its hook credits us.
        fake.show(|s| s.composer.clear());
        fake.accepted.store(true, Ordering::SeqCst);
    });
    let started = Instant::now();
    assert_eq!(
        deliver_as(
            &rig,
            "hello from the bus",
            DeliveryTiming::default(),
            rig.owner.as_ref(),
            &move || accepted.load(Ordering::SeqCst),
        )
        .await,
        Ok(Delivered::Accepted)
    );
    assert!(started.elapsed() < Duration::from_secs(3));
    // We pressed nothing: within the default typing pause the operator submitted it.
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn operator_typing_on_holds_enter_and_settles_nothing_until_they_pause() {
    let rig = make_rig(OnEnter::Accept, true, &[]).await;
    operator_types_after_paste(&rig, " T");
    let typist = Arc::downgrade(&rig.fake);
    std::thread::spawn(move || {
        for _ in 0..15 {
            std::thread::sleep(Duration::from_millis(80));
            let Some(fake) = typist.upgrade() else { return };
            operator_types(&fake, "x");
        }
    });
    let watched = rig.fake.clone();
    let delivery = deliver(&rig, MULTILINE, typing_quiet(300));
    tokio::pin!(delivery);
    // Still typing at 1.1 s: no Enter, and the delivery is not settled.
    tokio::select! {
        result = &mut delivery => panic!("settled while the operator was typing: {result:?}"),
        () = tokio::time::sleep(Duration::from_millis(1_100)) => {}
    }
    assert_eq!(watched.snapshot(|s| s.enters), 0);
    let error = delivery.await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn operator_deleting_our_paste_settles_unknown_without_a_replay() {
    // They replaced our paste with their own words: no Enter, nothing cleared, never replayed.
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            operator_types(&fake, "");
            fake.show(|s| s.composer = "my own words instead".into());
        }
    }));
    let error = deliver(&rig, "the bus message", typing_quiet(100))
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.composer.clone()),
        "my own words instead"
    );

    // They cleared the composer and nothing was submitted: unknown after the receipt wait.
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            operator_types(&fake, "");
            fake.show(|s| s.composer.clear());
        }
    }));
    let error = deliver(&rig, "the bus message", typing_quiet(100))
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn question_opening_while_the_operator_text_waits_holds_enter() {
    let rig = make_rig(OnEnter::Accept, true, &[]).await;
    let owner = rig.owner.clone();
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            operator_types(&fake, " T537_HAND_AFTER");
        }
        owner.question.store(true, Ordering::SeqCst);
    }));
    let settles = rig.owner.clone();
    later(&rig.fake, Duration::from_millis(700), move |fake| {
        settles.question.store(false, Ordering::SeqCst);
        fake.paint();
    });
    let watched = rig.fake.clone();
    let delivery = deliver(&rig, MULTILINE, typing_quiet(100));
    tokio::pin!(delivery);
    tokio::select! {
        result = &mut delivery => panic!("settled while a question was open: {result:?}"),
        () = tokio::time::sleep(Duration::from_millis(550)) => {}
    }
    // Typing paused long ago, but a question is open: never settles while question holds, and
    // never presses Enter after it closes.
    assert_eq!(watched.snapshot(|s| s.enters), 0);
    let error = delivery.await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn claude_human_suffix_credits_the_id_in_the_hook_or_transcript() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let ours = "<nexus id=\"m_ours\">hello from the bus</nexus>";
    let pending = completion.register_bus_accepted_input(ours, observer.clone());
    let foreign = native_hook(
        "UserPromptSubmit",
        "<nexus id=\"m_foreign\">hello from the bus</nexus>",
        1,
    );
    completion.observe_hooks(&[foreign.clone()], Some(1), true);
    assert!(!completion.accept_native_user_input(&foreign).await);
    assert!(!pending.was_accepted());

    let combined = "<nexus id=\"m_ours\">edited text</nexus> and my note";
    let submit = native_hook("UserPromptSubmit", combined, 2);
    completion.observe_hooks(&[submit.clone()], Some(2), true);
    assert!(completion.accept_native_user_input(&submit).await);
    // Hook alone absorbs display without confirming delivery; `.jsonl` confirms.
    assert!(!pending.was_accepted());
    completion
        .accept_transcript_inputs(&[transcript_row(combined, 10)])
        .await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);

    let by_row = completion.register_bus_accepted_input(
        "<nexus id=\"m_transcript\">hello from the bus</nexus>",
        observer.clone(),
    );
    completion
        .accept_transcript_inputs(&[transcript_row(
            "<nexus id=\"m_transcript\">edited text</nexus> typed afterward",
            10,
        )])
        .await;
    assert!(by_row.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

// ---- Round 3: re-review of 8a05a324 ----

/// Claude's native harness over the fake Claude TUI, with a broker question flag.
struct NativeRig {
    rig: Rig,
    completion: Arc<ClaudeTurnCompletion>,
    harness: ClaudeNativeHarness,
    question: Arc<AtomicBool>,
}

async fn native_rig(on_enter: OnEnter, queue: &[&str]) -> NativeRig {
    let rig = make_rig(on_enter, false, queue).await;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let question = Arc::new(AtomicBool::new(false));
    let probe = question.clone();
    completion.set_question_probe(Arc::new(move || probe.load(Ordering::SeqCst)));
    let harness = ClaudeNativeHarness {
        input: Arc::new(ClaudeRawPtyInput {
            input: Arc::new(AliveInput),
            terminal: rig.screen.clone(),
            completion: completion.clone(),
        }),
        completion: completion.clone(),
    };
    NativeRig {
        rig,
        completion,
        harness,
        question,
    }
}

async fn wait_for(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..800 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} never happened");
}

/// Claude's hook and `.jsonl` row for a submit of `prompt`, ingested and accepted as the
/// forwarder would.
async fn claude_submits(completion: &ClaudeTurnCompletion, prompt: &str, offset: u64) -> bool {
    let submit = native_hook("UserPromptSubmit", prompt, offset);
    completion.observe_hooks(&[submit.clone()], Some(offset), true);
    let absorbed = completion.accept_native_user_input(&submit).await;
    completion
        .accept_transcript_inputs(&[transcript_row_at_offset(prompt, 10, offset.max(1))])
        .await;
    absorbed
}

// P0-1: a bus paste held behind a question returns at once with a settlement (dispatch never
// bounds the hold, so the 660 s completion timeout cannot dead-letter it); the driver presses
// Enter in the background once the question settles and the settlement resolves on the hook.
#[tokio::test]
async fn held_bus_paste_returns_a_settlement_and_settles_on_its_hook_after_the_question() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    let question = native.question.clone();
    let fake = native.rig.fake.clone();
    *native.rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        question.store(true, Ordering::SeqCst);
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
    }));
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(4),
        native
            .harness
            .submit_bus_prompt_observed("held behind a permission", observer.clone()),
    )
    .await
    .expect("returns while the paste is held, not when the question settles")
    .expect("admitted");
    let nexus_contracts::BusPromptAdmission::NativeQueued(settlement) = admission else {
        panic!("a held paste settles in the background");
    };
    assert_eq!(native.rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    // Nothing else can write while our paste sits there: the lane stays with the delivery.
    {
        use futures::FutureExt;
        assert!(native.completion.lock_input().now_or_never().is_none());
    }

    wait_for("the permission dialog", || {
        native.rig.fake.snapshot(|s| s.dialog.is_some())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        native.rig.fake.snapshot(|s| s.enters),
        0,
        "no Enter under the question"
    );
    native.question.store(false, Ordering::SeqCst);
    native.rig.fake.show(|s| s.dialog = None);
    wait_for("the Enter after the question", || {
        native.rig.fake.snapshot(|s| s.enters) == 1
    })
    .await;
    assert!(claude_submits(&native.completion, "held behind a permission", 1).await);
    tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("settles on the hook")
        .expect("delivered");
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
}

// P0-1: if human input bypassed the pre-Enter gate into our bus paste, bus admission returns a
// settlement at once while the operator holds the composer; we never press Enter automatically,
// and if the operator submits it themselves the receipt still settles it.
#[tokio::test]
async fn typed_into_bus_paste_returns_a_settlement_and_settles_on_the_combined_submit() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    operator_types_after_paste(&native.rig, " T537_HAND_AFTER");
    let observer = Arc::new(CountAcceptance::default());
    let text = "<nexus id=\"m_typed\">bus text first</nexus>";
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        native
            .harness
            .submit_bus_prompt_observed(text, observer.clone()),
    )
    .await
    .expect("returns while the operator holds the composer")
    .expect("admitted");
    let nexus_contracts::BusPromptAdmission::NativeQueued(settlement) = admission else {
        panic!("the typed-into paste settles in the background");
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(native.rig.fake.snapshot(|s| s.enters), 0);
    // The operator presses Enter themselves and Claude submits it.
    native.rig.fake.show(|s| s.composer.clear());
    assert!(
        claude_submits(
            &native.completion,
            "<nexus id=\"m_typed\">bus text first</nexus> T537_HAND_AFTER",
            1
        )
        .await
    );
    tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("settles when operator submits")
        .expect("delivered");
    assert_eq!(native.rig.fake.snapshot(|s| s.enters), 0);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

// P0-4: our own paste quoting a Claude option list is composer text, never a dialog.
#[test]
fn dialog_detection_never_reads_our_paste_quoting_an_option_list() {
    use nexus_harness_claude::native::input_recovery::blocking_dialog;
    let composer = |rows: &[&str]| {
        let mut screen = format!("● earlier reply\n\n{RULE}\n❯ {}\n", rows[0]);
        for row in &rows[1..] {
            screen.push_str(&format!("  {row}\n"));
        }
        screen.push_str(&format!(
            "{RULE}\n  ⏵⏵ bypass permissions on (shift+tab to cycle)"
        ));
        screen
    };
    for rows in [
        &["the TUI showed:", "❯ 1. Yes", "2. No"][..],
        &["the TUI showed ❯ 2. No"][..],
        &[
            "❯ 1. Yes",
            "  2. Yes, and don't ask again",
            "  3. No (esc)",
            "Do you want to proceed?",
        ][..],
    ] {
        let screen = composer(rows);
        assert_eq!(blocking_dialog(&screen), None, "{screen}");
        let (full, non_dim) = (screen.clone(), screen.clone());
        assert_eq!(
            TuiSubmitStrategy::Claude.composer_ink(&full, &non_dim),
            nexus_pty::ComposerInk::Ink,
            "{screen}"
        );
    }
    // Claude's real dialogs (composer hidden) are still dialogs; a lone `❯ 1.` row is not.
    assert!(blocking_dialog(&format!("● reply\n\n{PERMISSION_DIALOG}")).is_some());
    assert!(blocking_dialog(BOXED_DIALOG).is_some());
    assert_eq!(blocking_dialog("● reply\n\n❯ 1. fix the build"), None);
}

#[tokio::test]
async fn paste_quoting_an_option_list_gets_its_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    assert_eq!(
        deliver(&rig, "the TUI showed:\n❯ 1. Yes\n2. No", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
}

// P0-5: bus input never waits for the lane past its bound; it defers unwritten.
#[tokio::test]
async fn bus_input_behind_a_held_lane_defers_unwritten() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    let held = native.completion.lock_input().await;
    let started = Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        native
            .harness
            .submit_bus_prompt_observed("waits for the lane", Arc::new(CountAcceptance::default())),
    )
    .await
    .expect("bounded")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(started.elapsed() >= super::super::BUS_INPUT_LANE_WAIT);
    assert_eq!(native.rig.fake.snapshot(|s| s.pastes), 0);
    drop(held);
}

// P1-1: an identical submit already under way (a human-queued copy being dequeued) never binds
// to our registration before our own Enter, even when its hook is read after that Enter.
#[tokio::test]
async fn a_receipt_recorded_before_our_enter_never_binds_to_our_input() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let ours = completion.register_accepted_input("continue", observer.clone());
    HeadedTurnState::paste_awaits_enter(completion.as_ref(), "continue\n", Arc::new(|| false));
    // The human's queued "continue" is submitted while our paste waits for Enter.
    assert!(!claude_submits(&completion, "continue", 1).await);
    assert!(!ours.was_accepted());
    assert!(!(ours.receipt_probe())());
    // Our Enter: only a submit recorded after it is ours.
    HeadedTurnState::enter_pressed(completion.as_ref(), "continue\n");
    assert!(claude_submits(&completion, "continue", 2).await);
    assert!(ours.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);

    // A human key after our paste: the operator may submit our paste themselves before our
    // Enter, and that submit is ours.
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let ours = completion.register_accepted_input("continue", observer.clone());
    HeadedTurnState::paste_awaits_enter(completion.as_ref(), "continue\n", Arc::new(|| true));
    assert!(claude_submits(&completion, "continue", 1).await);
    assert!(ours.was_accepted());
}

// P1-2: a cleared composer during an open turn without a queue row or JSON receipt NEVER
// confirms delivery from screen clearing alone (standing rule). It returns uncertain, while a
// matching queue row confirms `Delivered::Queued`.
#[tokio::test]
async fn cleared_paste_during_an_open_turn_is_queued_not_unknown() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    rig.owner.open_turn.store(true, Ordering::SeqCst);
    let error = deliver(&rig, "queued where no row shows", fast())
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// P1-3: bus queue receipts have their own capacity; a Lens prompt is never refused for them.
#[tokio::test]
async fn bus_backlog_never_takes_an_operator_prompts_queue_capacity() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(vec!["queued".into()])));
    let observer = Arc::new(CountAcceptance::default());
    for index in 0..crate::daemon::claude_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        let pending = completion.register_accepted_input(format!("bus {index}"), observer.clone());
        pending.retain_bus_after_queue_admission().unwrap();
    }
    assert!(completion.bus_native_queue_is_full());
    assert!(!completion.native_queue_is_full(), "Lens prompts go first");
    for index in 0..crate::daemon::claude_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        let pending = completion.register_accepted_input(format!("lens {index}"), observer.clone());
        pending.retain_after_queue_admission().unwrap();
    }
    assert!(completion.native_queue_is_full());
}

// P1-4 (a): Claude merged the operator's own queued input with ours into one submit.
#[tokio::test]
async fn merged_submit_containing_our_queued_text_credits_it() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let ours_text = "<nexus-batch dms=\"1\"><nexus id=\"m_1\">please rebase</nexus></nexus-batch>";
    let ours = completion.register_bus_accepted_input(ours_text, observer.clone());
    ours.retain_bus_after_queue_admission().unwrap();
    let merged = format!("also check the logs\n{ours_text}");
    assert!(claude_submits(&completion, &merged, 1).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    // Short text inside someone else's prompt is never credited by containment.
    let short = completion.register_accepted_input("yes", observer.clone());
    short.retain_after_queue_admission().unwrap();
    assert!(!claude_submits(&completion, "yes, and also no", 2).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

// P1-4 (b): a queued input Claude took mid-turn is recorded as a `queued_command` attachment
// row, with no submit hook: that row is its receipt. Task notifications are not.
#[tokio::test]
async fn mid_turn_queued_command_attachment_is_a_receipt() {
    use nexus_harness_claude::native::transcript::transcript_user_input;
    let at = rfc3339_ms(nexus_common::now() + 50);
    let ours = "<nexus-batch dms=\"1\">\n  <nexus id=\"m_2\">mid-turn</nexus>\n</nexus-batch>\n";
    let row = serde_json::json!({
        "type": "attachment", "isSidechain": false, "sessionId": "native", "timestamp": at,
        "attachment": {
            "type": "queued_command", "commandMode": "prompt", "timestamp": at,
            "prompt": format!("<pasted_content id=\"7be1\">\n{}\n</pasted_content id=\"7be1\">", ours.trim_end()),
        }
    });
    let notification = serde_json::json!({
        "type": "attachment", "sessionId": "native", "timestamp": at,
        "attachment": {"type": "queued_command", "commandMode": "task-notification", "prompt": "<task-notification>x</task-notification>"}
    });
    assert!(transcript_user_input(&notification).is_none());
    let input = transcript_user_input(&row).expect("a queued prompt is the agent's record");
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_bus_accepted_input(ours, observer.clone());
    pending.retain_bus_after_queue_admission().unwrap();
    completion.accept_transcript_inputs(&[input]).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

// P1-4 (c): while Claude's turn state is unknown (adopted, or hooks unread) a retained queue
// receipt is never swept as an orphan, even with no queue row visible.
#[tokio::test]
async fn retained_receipt_is_not_orphaned_while_the_turn_state_is_unknown() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    assert!(completion.is_unknown());
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("still queued", observer.clone());
    let settlement = pending.queued_settlement();
    pending.retain_bus_after_queue_admission().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(900), settlement)
            .await
            .is_err(),
        "never settled unknown while the turn state is unknown"
    );
}

// P1-7: a Lens prompt's waits before its paste end by its pre-write deadline, so it is reported
// deferred (and retried) before the command budget, not left to time out uncertain.
#[tokio::test]
async fn prewrite_deadline_bounds_the_wait_for_a_writable_composer() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    // The prompt never renders: Claude shows something else where the composer was.
    rig.fake.show(|s| s.dialog = Some("● restarting…".into()));
    for _ in 0..200 {
        if !rig.screen.contents().contains(RULE) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!rig.screen.contents().contains(RULE));
    let timing = DeliveryTiming {
        prompt_ready: Duration::from_secs(5),
        ..fast()
    };
    let started = Instant::now();
    let error = super::super::headed_delivery::with_delivery_scope(
        super::super::headed_delivery::DeliveryScope {
            prewrite_deadline: Some(Instant::now() + Duration::from_millis(300)),
            held: None,
            ..Default::default()
        },
        deliver(&rig, "lens prompt", timing),
    )
    .await
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(rig.fake.snapshot(|s| s.pastes), 0);
}

// P2-2: a human draft displaced for the delivery is restored even when a dialog after the paste
// was answered from the keyboard (the driver finished under a newer key mark).
#[tokio::test]
async fn draft_is_restored_after_a_keyboard_answered_dialog() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    rig.fake.show(|s| s.composer = "half typed".into());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let fake = rig.fake.clone();
    let screen = Arc::downgrade(&rig.screen);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let screen = screen.clone();
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
        later(&fake, Duration::from_millis(400), move |fake| {
            if let Some(screen) = screen.upgrade() {
                TerminalBackend::record_key_input(screen.as_ref());
            }
            fake.show(|s| s.dialog = None);
        });
    }));
    assert_eq!(
        deliver(&rig, "bus text", fast()).await,
        Ok(Delivered::Accepted)
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), "half typed");
    assert!(rig.screen.saved_drafts().is_empty());
}

// P2-3: an unreadable composer before our first Enter never settles unknown with our paste left
// behind: the driver waits (held, no deadline) for a readable frame and delivers.
#[tokio::test]
async fn unreadable_composer_before_enter_is_waited_out_then_delivered() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        // Claude repaints something that is no composer and no dialog, past paste_visible.
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some("● redrawing".into()));
        });
        later(&fake, Duration::from_millis(1_300), |fake| {
            fake.show(|s| s.dialog = None);
        });
    }));
    let (held_tx, held_rx) = tokio::sync::watch::channel(false);
    let result = super::super::headed_delivery::with_delivery_scope(
        super::super::headed_delivery::DeliveryScope {
            prewrite_deadline: None,
            held: Some(Arc::new(held_tx)),
            ..Default::default()
        },
        deliver(&rig, "through a redraw", fast()),
    )
    .await;
    assert_eq!(result, Ok(Delivered::Accepted));
    assert!(
        *held_rx.borrow(),
        "the open-ended wait was reported to the caller"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// ---- Round 4: third review of 53376e73 ----

/// Run `action` on a plain thread once `ready` holds for the fake (polled), as a TUI would.
fn when(
    fake: &Arc<FakeClaude>,
    ready: impl Fn(&FakeState) -> bool + Send + 'static,
    action: impl FnOnce() + Send + 'static,
) {
    let fake = Arc::downgrade(fake);
    std::thread::spawn(move || {
        for _ in 0..2_500 {
            let Some(fake) = fake.upgrade() else {
                return;
            };
            if fake.snapshot(&ready) {
                action();
                return;
            }
            drop(fake);
            std::thread::sleep(Duration::from_millis(2));
        }
    });
}

/// `deliver`, with or without counting Claude's queue rows (agy's evidence does not).
async fn deliver_counting(
    rig: &Rig,
    text: &str,
    timing: DeliveryTiming,
    native_queue: bool,
) -> Result<Delivered, String> {
    let accepted = rig.fake.accepted.clone();
    deliver_headed_prompt(
        &DeliveryTarget {
            input: &AliveInput,
            terminal: &rig.screen,
            owner: rig.owner.as_ref(),
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "fixture",
            yields_to_operator: true,
        },
        text,
        &DeliveryEvidence {
            accepted: &move || accepted.load(Ordering::SeqCst),
            native_queue,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(text),
        },
        timing,
    )
    .await
}

fn held_scope() -> (
    super::super::headed_delivery::DeliveryScope,
    tokio::sync::watch::Receiver<bool>,
) {
    let (held_tx, held_rx) = tokio::sync::watch::channel(false);
    (
        super::super::headed_delivery::DeliveryScope {
            prewrite_deadline: None,
            held: Some(Arc::new(held_tx)),
            ..Default::default()
        },
        held_rx,
    )
}

// N-P0-1: our Enter cleared the composer, then a question the broker tracks (a tool permission
// waiting in Lens) opens without Claude painting it. If a matching native queue row appears it
// returns `Delivered::Queued` without waiting inline; without a queue row, screen clearing alone
// never confirms delivery — it holds until the native JSON receipt arrives.
#[tokio::test]
async fn cleared_paste_under_an_unpainted_question_is_queued_not_waited_inline() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    rig.owner.open_turn.store(true, Ordering::SeqCst);
    let owner = rig.owner.clone();
    let fake = rig.fake.clone();
    when(
        &rig.fake,
        |s| s.enters > 0,
        move || {
            owner.question.store(true, Ordering::SeqCst);
            fake.show(|s| s.queue.push("queued behind a permission".into()));
        },
    );
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        deliver_counting(&rig, "queued behind a permission", fast(), true),
    )
    .await
    .expect("never waits out the question inline");
    assert_eq!(result, Ok(Delivered::Queued));
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// N-P0-1: with the turn state unknown, the same wait is reported held, so a caller that runs it
// in the background returns at once (dispatch's completion timeout never covers it).
#[tokio::test]
async fn cleared_paste_under_a_question_with_no_known_turn_is_held() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    let owner = rig.owner.clone();
    when(
        &rig.fake,
        |s| s.enters > 0,
        move || owner.question.store(true, Ordering::SeqCst),
    );
    let (scope, mut held) = held_scope();
    let delivery = super::super::headed_delivery::with_delivery_scope(
        scope,
        deliver_counting(&rig, "behind a permission", fast(), false),
    );
    tokio::pin!(delivery);
    tokio::select! {
        result = &mut delivery => panic!("finished under the question: {result:?}"),
        held = tokio::time::timeout(Duration::from_secs(2), held.wait_for(|held| *held)) => {
            assert!(held.is_ok(), "the open-ended wait is reported held");
        }
    }
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// N-P1-3: our Enter already took the paste while the agent is busy and the operator starts
// typing. Screen clearing alone never confirms `Delivered::Queued`; without a queue row it waits
// for the native JSON receipt (`Accepted`) or fails closed (`uncertain`) on timeout.
#[tokio::test]
async fn operator_typed_paste_taken_by_our_enter_in_a_busy_turn_is_queued() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    rig.owner.open_turn.store(true, Ordering::SeqCst);
    let fake = Arc::downgrade(&rig.fake);
    let screen = Arc::downgrade(&rig.screen);
    std::thread::spawn(move || {
        for _ in 0..400 {
            let Some(fake) = fake.upgrade() else { return };
            if fake.snapshot(|s| s.enters) > 0 {
                if let Some(screen) = screen.upgrade() {
                    TerminalBackend::record_key_input(screen.as_ref());
                }
                return;
            }
            drop(fake);
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        deliver_counting(&rig, "bus text", typing_quiet(50), true),
    )
    .await
    .expect("bounded");
    let error = result.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

// N-P1-4: our paste waits, unsent, in a composer the driver cannot read: never Entered blind,
// held, and shown to the operator; delivered (notice cleared) once the composer reads again.
#[tokio::test]
async fn unreadable_composer_before_enter_is_shown_to_the_operator() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    on_paste_show(&rig, |s| s.dialog = Some("● redrawing".into()));
    let (scope, held) = held_scope();
    let delivery = super::super::headed_delivery::with_delivery_scope(
        scope,
        deliver(&rig, "through a long redraw", fast()),
    );
    tokio::pin!(delivery);
    assert!(
        tokio::time::timeout(Duration::from_millis(1_300), &mut delivery)
            .await
            .is_err()
    );
    assert!(*held.borrow());
    assert_eq!(
        rig.screen.waiting_delivery_notice().as_deref(),
        Some(super::super::headed_delivery::UNREADABLE_COMPOSER_NOTICE)
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters)),
        (1, 0),
        "never Entered blind"
    );
    rig.fake.show(|s| s.dialog = None);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), delivery)
            .await
            .expect("delivered once readable"),
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.screen.waiting_delivery_notice(), None);
}

// Fallback when human typing bypassed the pre-Enter gate: Enter is never pressed automatically,
// and pausing without submitting settles as outcome unknown.
#[tokio::test]
async fn fallback_operator_typed_paste_never_presses_enter() {
    let rig = make_rig(OnEnter::Ignore, false, &[]).await;
    operator_types_after_paste(&rig, " my note");
    let timing = DeliveryTiming {
        enter_retry: Duration::from_millis(50),
        ..typing_quiet(100)
    };
    let error = tokio::time::timeout(Duration::from_secs(2), deliver(&rig, "bus text", timing))
        .await
        .expect("settles uncertain after typing pause")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
}

/// A fixture owner that records the receipt-guard calls the driver makes.
#[derive(Default)]
struct GuardOwner {
    base: FixtureOwner,
    armed: Mutex<Vec<Arc<dyn Fn() -> bool + Send + Sync>>>,
}
impl HeadedTurnState for GuardOwner {
    fn raw_write_lane(&self) -> &Mutex<()> {
        self.base.raw_write_lane()
    }
    fn is_current(&self) -> bool {
        self.base.is_current()
    }
    fn has_open_turn(&self) -> bool {
        self.base.has_open_turn()
    }
    fn submission_snapshot(&self) -> u64 {
        0
    }
    fn question_open(&self) -> bool {
        self.base.question_open()
    }
    fn paste_awaits_enter(&self, _: &str, keyed: Arc<dyn Fn() -> bool + Send + Sync>) {
        self.armed.lock().unwrap().push(keyed);
    }
}

// N-P2-2: keys that answered a dialog covering our paste re-arm the guard (no receipt binds
// before our own Enter).
#[tokio::test]
async fn receipt_guard_is_restored_after_human_keys() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = rig.fake.clone();
    let screen = Arc::downgrade(&rig.screen);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let screen = screen.clone();
        later(&fake, Duration::from_millis(5), |fake| {
            fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
        });
        later(&fake, Duration::from_millis(300), move |fake| {
            if let Some(screen) = screen.upgrade() {
                TerminalBackend::record_key_input(screen.as_ref());
            }
            fake.show(|s| s.dialog = None);
        });
    }));
    let owner = GuardOwner::default();
    let accepted = rig.fake.accepted.clone();
    assert_eq!(
        deliver_as(&rig, "bus text", fast(), &owner, &move || accepted
            .load(Ordering::SeqCst))
        .await,
        Ok(Delivered::Accepted)
    );
    let armed = owner.armed.lock().unwrap();
    assert_eq!(
        armed.len(),
        2,
        "re-armed after the keyboard-answered dialog"
    );
    assert!(!(armed[1])(), "closed again under the new key mark");
}

// N-P2-7: an inline paste quoting a border row and a dialog is composer text, never a dialog;
// Claude's own option list below the composer still is one.
#[tokio::test]
async fn inline_paste_quoting_a_border_and_a_dialog_gets_its_enter() {
    use nexus_harness_claude::native::input_recovery::blocking_dialog;
    let quoted = format!("the TUI showed:\n{RULE}\nDo you want to proceed?\n❯ 1. Yes\n  2. No");
    let mut screen = format!("● earlier reply\n\n{RULE}\n❯ the TUI showed:\n");
    for row in quoted.lines().skip(1) {
        screen.push_str(&format!("  {row}\n"));
    }
    screen.push_str(&format!(
        "{RULE}\n  ⏵⏵ bypass permissions on (shift+tab to cycle)"
    ));
    assert_eq!(blocking_dialog(&screen), None, "{screen}");
    let below =
        format!("● reply\n\n{RULE}\n❯ \n{RULE}\n Do you want to proceed?\n ❯ 1. Yes\n   2. No");
    assert!(blocking_dialog(&below).is_some());

    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), deliver(&rig, &quoted, fast()))
            .await
            .expect("never held as a dialog"),
        Ok(Delivered::Accepted)
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.dialog_keys)),
        (1, 1, 0)
    );
}

// N-P1-1: Lens Stop, /compact and send_turn never wait out a delivery that keeps the input
// lane: Stop writes Escape without the lane, the others defer for retry.
#[tokio::test]
async fn controls_never_wait_out_a_held_input_lane() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    let held = native.completion.lock_input().await;
    let mut stop = Box::pin(native.harness.interrupt_active_turn());
    assert!(futures::poll!(stop.as_mut()).is_pending());
    assert_eq!(
        native.rig.fake.snapshot(|s| s.other_writes), 1,
        "T937: Escape must be written on the first poll, without the old 100ms test-lane wait",
    );
    tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .expect("only the post-key safety gap remains")
        .expect("interrupted");
    assert_eq!(
        native.rig.fake.snapshot(|s| s.other_writes),
        1,
        "one Escape"
    );
    let error = tokio::time::timeout(Duration::from_secs(2), native.harness.compact())
        .await
        .expect("bounded")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        native
            .harness
            .send_turn_observed("idle turn", Arc::new(CountAcceptance::default())),
    )
    .await
    .expect("bounded")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert_eq!(native.rig.fake.snapshot(|s| s.pastes), 0);
    drop(held);
    // With the lane free, Stop still takes it.
    native.harness.interrupt_active_turn().await.unwrap();
    assert_eq!(native.rig.fake.snapshot(|s| s.other_writes), 2);
}

// N-P1-2: a Lens prompt held behind a question after its paste is reported natively queued at
// once (Lens shows Queued, not Uncertain) and delivered on its own hook once the question
// settles.
#[tokio::test]
async fn held_lens_prompt_reports_native_queued_and_delivers_on_its_hook() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    let question = native.question.clone();
    *native.rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        question.store(true, Ordering::SeqCst);
    }));
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        native
            .harness
            .admit_operator_prompt("lens prompt behind a permission", observer.clone()),
    )
    .await
    .expect("reported while held")
    .expect("admitted");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(native.rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    native.question.store(false, Ordering::SeqCst);
    wait_for("the Enter after the question", || {
        native.rig.fake.snapshot(|s| s.enters) == 1
    })
    .await;
    assert!(claude_submits(&native.completion, "lens prompt behind a permission", 1).await);
    wait_for("the hook delivers it", || {
        observer.count.load(Ordering::SeqCst) == 1
    })
    .await;
}

fn counting_attempt(
    deadline: Instant,
) -> (
    crate::daemon::input_priority::OperatorAttempt,
    Arc<AtomicUsize>,
) {
    let requeued = Arc::new(AtomicUsize::new(0));
    let count = requeued.clone();
    (
        crate::daemon::input_priority::OperatorAttempt {
            deadline,
            requeue: Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Duration::ZERO
            }),
        },
        requeued,
    )
}

// N-P1-2: a Lens prompt reported natively queued whose delivery later ends with its paste taken
// back (nothing submitted) puts its command back to pending, never lost.
#[tokio::test]
async fn held_lens_prompt_that_ends_unsubmitted_requeues_its_command() {
    let native = native_rig(OnEnter::Ignore, &[]).await;
    let question = native.question.clone();
    let fake = native.rig.fake.clone();
    *native.rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        question.store(true, Ordering::SeqCst);
        let question = question.clone();
        later(&fake, Duration::from_millis(300), move |_| {
            question.store(false, Ordering::SeqCst);
        });
    }));
    let (attempt, requeued) = counting_attempt(Instant::now() + Duration::from_secs(40));
    let admission = crate::daemon::input_priority::with_operator_attempt(
        attempt,
        native
            .harness
            .admit_operator_prompt("lens prompt", Arc::new(CountAcceptance::default())),
    )
    .await
    .expect("admitted");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    for _ in 0..1_500 {
        if requeued.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        requeued.load(Ordering::SeqCst),
        1,
        "its command goes back to pending"
    );
    assert_eq!(
        native.rig.fake.snapshot(|s| (s.pastes, s.composer.clone())),
        (1, String::new()),
        "our paste was taken back"
    );
}

// N-P1-2: a Lens prompt's waits before its paste end by its command attempt's own deadline,
// not a fixed budget.
#[tokio::test]
async fn lens_prompt_prewrite_waits_end_by_its_command_deadline() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    native
        .rig
        .fake
        .show(|s| s.dialog = Some("● restarting…".into()));
    let (attempt, _) = counting_attempt(Instant::now() + Duration::from_secs(2));
    let started = Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(4),
        crate::daemon::input_priority::with_operator_attempt(
            attempt,
            native
                .harness
                .admit_operator_prompt("lens prompt", Arc::new(CountAcceptance::default())),
        ),
    )
    .await
    .expect("bounded by the command deadline")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(native.rig.fake.snapshot(|s| s.pastes), 0);
}

// N-P2-3: a held bus input that ends with its paste taken back keeps the input lane until
// dispatch has put its batch back (its settlement dropped); a bus input that waited for the
// lane meanwhile defers unwritten, so the put-back batch keeps its place.
#[tokio::test]
async fn put_back_bus_input_keeps_its_place_ahead_of_a_waiting_one() {
    use futures::FutureExt;
    let native = native_rig(OnEnter::Ignore, &[]).await;
    let question = native.question.clone();
    let fake = native.rig.fake.clone();
    *native.rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        question.store(true, Ordering::SeqCst);
        let question = question.clone();
        later(&fake, Duration::from_millis(200), move |_| {
            question.store(false, Ordering::SeqCst);
        });
    }));
    let admission = native
        .harness
        .submit_bus_prompt_observed("first batch", Arc::new(CountAcceptance::default()))
        .await
        .expect("admitted");
    let nexus_contracts::BusPromptAdmission::NativeQueued(mut settlement) = admission else {
        panic!("held in the background");
    };
    *native.rig.fake.on_paste.lock().unwrap() = None;
    let ended = tokio::time::timeout(Duration::from_secs(15), &mut settlement)
        .await
        .expect("ends")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&ended).is_some(),
        "{ended}"
    );
    assert!(
        native.completion.lock_input().now_or_never().is_none(),
        "the lane stays closed until the batch is put back"
    );
    let second = native
        .harness
        .submit_bus_prompt_observed("second batch", Arc::new(CountAcceptance::default()));
    tokio::pin!(second);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut second)
            .await
            .is_err()
    );
    drop(settlement);
    let error = tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .expect("bounded")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error)
            .is_some_and(|reason| reason.contains("earlier bus input")),
        "{error}"
    );
    assert_eq!(
        native.rig.fake.snapshot(|s| s.pastes),
        1,
        "the second was never written"
    );
    assert!(native.completion.lock_input().now_or_never().is_some());
}

// N-P2-4: while Claude's turn state stays unknown, a retained queue receipt whose input shows in
// no queue row is resolved as outcome unknown after the long grace, never left in limbo.
#[tokio::test]
async fn retained_receipt_resolves_unknown_after_the_unknown_turn_grace() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    assert!(completion.is_unknown());
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    let pending = completion
        .register_accepted_input("gone from the queue", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    pending.retain_bus_after_queue_admission().unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("resolved after the grace")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
}

/// `ms` (Unix milliseconds, UTC) as RFC 3339, the way Claude stamps transcript rows.
fn rfc3339_ms(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1_000 % 60,
        rem % 1_000
    )
}

// ---- Round 5: fourth review of 785233d9 ----

// R4-P0-1: a retained queue receipt behind a long question or permission is never swept: no
// orphan time accrues while the question is open, whatever the queue probe reads.
#[tokio::test]
async fn retained_receipt_is_never_swept_while_a_question_is_open() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    let question = Arc::new(AtomicBool::new(true));
    let probe = question.clone();
    completion.set_question_probe(Arc::new(move || probe.load(Ordering::SeqCst)));
    let pending = completion.register_accepted_input(
        "queued behind a permission",
        Arc::new(CountAcceptance::default()),
    );
    let settlement = pending.queued_settlement();
    pending.retain_bus_after_queue_admission().unwrap();
    tokio::pin!(settlement);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), &mut settlement)
            .await
            .is_err(),
        "still queued behind the question: never settled unknown"
    );
    // Once the question settles and still no queue row shows, the grace starts from zero.
    question.store(false, Ordering::SeqCst);
    let error = tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("resolved after the grace")
        .unwrap_err();
    assert!(nexus_pty::parse_headed_delivery_uncertain(&error).is_some());
}

// R4-P0-1: the queue probe reports "unknown", never "no row", when a dialog stands in place of
// the composer or the composer is not on screen.
#[tokio::test]
async fn queue_probe_is_unknown_without_a_readable_composer() {
    let rig = make_rig(OnEnter::Accept, false, &["queued one"]).await;
    let probe = || super::super::native_queue_rows(&rig.screen, TuiSubmitStrategy::Claude);
    assert_eq!(probe(), Some(vec!["queued one".into()]));
    rig.fake.show(|s| s.dialog = Some(PERMISSION_DIALOG.into()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        probe(),
        None,
        "a permission dialog in place of the composer"
    );
    rig.fake.show(|s| {
        s.dialog = None;
        s.hide_composer = true;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(probe(), None, "no composer on screen");
    rig.fake.show(|s| {
        s.hide_composer = false;
        s.queue.clear();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(probe(), Some(Vec::new()));
}

/// A legacy input that records whether its unfenced interrupt was used.
#[derive(Default)]
struct LegacyUnfencedInput {
    interrupts: AtomicUsize,
}
#[async_trait]
impl HarnessInput for LegacyUnfencedInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

// R4-P1-1: Stop's Escape goes through the terminal's own fenced writer (raw write lane
// and key fence), never an unfenced underlying interrupt.
#[tokio::test]
async fn mux_stop_writes_escape_through_the_fenced_writer() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let legacy = Arc::new(LegacyUnfencedInput::default());
    let completion = Arc::new(ClaudeTurnCompletion::default());
    let input = ClaudeRawPtyInput {
        input: legacy.clone(),
        terminal: rig.screen.clone(),
        completion: completion.clone(),
    };
    {
        // While a delivery's check-and-write holds the raw write lane, the Escape waits for it.
        let lane = completion.raw_write_lane.lock().unwrap();
        let escape = std::thread::spawn({
            let input = Arc::new(input);
            move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(input.interrupt_active_turn())
            }
        });
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            rig.fake.snapshot(|s| s.escapes),
            0,
            "fenced behind the lane"
        );
        drop(lane);
        escape.join().unwrap().expect("interrupted");
    }
    assert_eq!(rig.fake.snapshot(|s| s.escapes), 1);
    assert_eq!(legacy.interrupts.load(Ordering::SeqCst), 0);
}

// R4-P1-1: after the interrupt key no daemon key follows within the gap, so Escape is never
// read together with our next key (Escape + Enter is Meta+Enter).
#[tokio::test]
async fn no_daemon_key_follows_escape_within_the_gap() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    super::super::fenced_interrupt_key(&rig.screen, rig.owner.as_ref()).unwrap();
    assert_eq!(
        deliver(&rig, "right after stop", fast()).await,
        Ok(Delivered::Accepted)
    );
    let gap = rig
        .fake
        .snapshot(|s| s.gap_after_escape)
        .expect("a key followed");
    assert!(
        gap >= super::super::INTERRUPT_KEY_GAP,
        "first key {gap:?} after Escape"
    );
}

// R4-P1-2: the operator types while the composer holding our paste cannot be read: nothing of
// ours was submitted, so it is held (never settled unknown) until the composer reads again; once
// readable, Enter is still never pressed automatically.
#[tokio::test]
async fn operator_typing_into_an_unreadable_composer_holds_until_it_reads() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            if let Some(screen) = fake.screen.get().and_then(Weak::upgrade) {
                TerminalBackend::record_key_input(screen.as_ref());
            }
            fake.show(|s| s.hide_composer = true);
        }
    }));
    let (scope, held) = held_scope();
    let delivery = super::super::headed_delivery::with_delivery_scope(
        scope,
        deliver(&rig, "typed over while unreadable", typing_quiet(50)),
    );
    tokio::pin!(delivery);
    assert!(
        tokio::time::timeout(Duration::from_millis(1_500), &mut delivery)
            .await
            .is_err(),
        "held past receipt_wait, not settled unknown"
    );
    assert!(*held.borrow());
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    assert_eq!(
        rig.screen.waiting_delivery_notice().as_deref(),
        Some(super::super::headed_delivery::UNREADABLE_COMPOSER_NOTICE)
    );
    rig.fake.show(|s| s.hide_composer = false);
    let error = tokio::time::timeout(Duration::from_secs(3), delivery)
        .await
        .expect("settles uncertain once readable without pressing Enter")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| s.enters), 0);
    assert_eq!(rig.screen.waiting_delivery_notice(), None);
}

// R4-P1-3: a retained queue receipt whose text is back in the composer (Esc or Up moved it
// there) is not gone from Claude: never swept while it shows.
#[tokio::test]
async fn retained_receipt_back_in_the_composer_is_never_swept() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    completion.set_composer_probe(Arc::new(|text: &str| text == "moved back by escape"));
    let pending = completion
        .register_accepted_input("moved back by escape", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    pending.retain_bus_after_queue_admission().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), settlement)
            .await
            .is_err(),
        "its text still shows in the composer: never settled unknown"
    );
}

// R5-P1-1 / R5-P1-2: Stop writes its Escape and never presses Enter, even when Escape moves our
// queued input back into the composer: the operator decides (their Stop was deliberate). The
// sweep never settles that input while its text shows there.
#[tokio::test]
async fn stop_that_moves_our_queued_input_into_the_composer_presses_nothing() {
    let native = native_rig(OnEnter::Accept, &["queued before the stop"]).await;
    native
        .rig
        .fake
        .show(|s| s.escape_moves_queue_to_composer = true);
    let screen = native.rig.screen.clone();
    native.completion.set_queue_rows_probe(Arc::new(move || {
        super::super::native_queue_rows(&screen, TuiSubmitStrategy::Claude)
    }));
    let screen = native.rig.screen.clone();
    native
        .completion
        .set_composer_probe(Arc::new(move |text: &str| {
            super::super::composer_shows_queued_text(&screen, text)
        }));
    let observer = Arc::new(CountAcceptance::default());
    let pending = native
        .completion
        .register_accepted_input("queued before the stop", observer.clone());
    let settlement = pending.queued_settlement();
    pending.retain_bus_after_queue_admission().unwrap();
    native.harness.interrupt_active_turn().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), settlement)
            .await
            .is_err(),
        "its text shows in the composer: never swept"
    );
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.escapes, s.enters, s.pastes)),
        (1, 0, 0),
        "Escape only"
    );
    assert_eq!(
        native.rig.fake.snapshot(|s| s.composer.clone()),
        "queued before the stop",
        "left for the operator"
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

// R4-P1-3: Claude 2.1.328's real behaviour: Escape leaves the composer empty and Claude sends
// the queued input itself. Nothing is pressed.
#[tokio::test]
async fn stop_with_an_empty_composer_after_escape_presses_nothing() {
    let native = native_rig(OnEnter::Accept, &[]).await;
    let pending = native.completion.register_accepted_input(
        "sent by claude itself",
        Arc::new(CountAcceptance::default()),
    );
    pending.retain_bus_after_queue_admission().unwrap();
    native.harness.interrupt_active_turn().await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.escapes, s.enters, s.pastes)),
        (1, 0, 0)
    );
}

// T963 is a separate explicit Stop contract. Legacy interrupt controls above stay Escape-only.
async fn stop_rig(return_to_composer: bool) -> (NativeRig, Arc<CountAcceptance>) {
    stop_rig_with_queue(
        "owned queued input",
        "owned queued input",
        return_to_composer,
    )
    .await
}

async fn stop_rig_with_queue(
    text: &str,
    row: &str,
    return_to_composer: bool,
) -> (NativeRig, Arc<CountAcceptance>) {
    let native = native_rig(OnEnter::Accept, &[row]).await;
    prepare_stop_rig(native, text, return_to_composer)
}

fn prepare_stop_rig(
    native: NativeRig,
    text: &str,
    return_to_composer: bool,
) -> (NativeRig, Arc<CountAcceptance>) {
    native.completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "current turn", 1)],
        Some(1),
        true,
    );
    native.rig.fake.show(|state| {
        state.escape_moves_queue_to_composer = return_to_composer;
    });
    let screen = native.rig.screen.clone();
    native.completion.set_queue_rows_probe(Arc::new(move || {
        super::super::native_queue_rows(&screen, TuiSubmitStrategy::Claude)
    }));
    let observer = Arc::new(CountAcceptance::default());
    let pending = native
        .completion
        .register_accepted_input(text, observer.clone());
    let keys = native.rig.screen.key_input_probe();
    let mark = keys();
    native
        .completion
        .hold_receipts_until_enter(text, Arc::new(move || keys() != mark));
    native.completion.release_receipts_after_enter(text);
    pending.retain_after_queue_admission().unwrap();
    (native, observer)
}

/// An in-memory epoch-backed screen lets redraw tests revoke coherent read authority without
/// a process, transport reconnect or timing-dependent broadcast overflow.
pub(super) fn epoch_screen(
    writer: Arc<dyn nexus_pty::TerminalWriter>,
    bytes: Vec<u8>,
) -> (
    Arc<ScreenModelBackend>,
    Arc<nexus_pty::LosslessConsumerEpoch>,
    tokio::sync::mpsc::Sender<nexus_pty::LosslessChunk>,
) {
    struct EpochTerminal {
        writer: Arc<dyn nexus_pty::TerminalWriter>,
        epoch: Arc<nexus_pty::LosslessConsumerEpoch>,
        rx: Mutex<Option<tokio::sync::mpsc::Receiver<nexus_pty::LosslessChunk>>>,
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
    }
    impl TerminalBackend for EpochTerminal {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: self.writer.clone(),
            }
        }
        fn attach_lossless_epoch(&self) -> Option<nexus_pty::LosslessEpochAttachment> {
            Some(nexus_pty::LosslessEpochAttachment {
                rx: self.rx.lock().unwrap().take()?,
                epoch: self.epoch.clone(),
            })
        }
        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((120, 38))
        }
    }
    let epoch = Arc::new(nexus_pty::LosslessConsumerEpoch::new(1));
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    tx.try_send(nexus_pty::LosslessChunk::Seed {
        epoch: 1,
        cols: 120,
        rows: 38,
        bytes,
    })
    .unwrap();
    let (output, _) = tokio::sync::broadcast::channel(8);
    let screen = ScreenModelBackend::wrap(Arc::new(EpochTerminal {
        writer,
        epoch: epoch.clone(),
        rx: Mutex::new(Some(rx)),
        output,
    }));
    (screen, epoch, tx)
}

fn claude_frame(native: &NativeRig) -> Vec<u8> {
    let mut output = native.rig.fake.output.subscribe();
    native.rig.fake.paint();
    output.try_recv().unwrap()
}

fn native_stopped(native: &NativeRig) {
    native
        .completion
        .observe_hooks(&[native_hook("Stop", "", 2)], Some(2), true);
}

#[tokio::test]
async fn claude_stop_waits_across_absent_and_incoherent_redraw_until_exact_composer() {
    for incoherent in [false, true] {
        let mut native = native_rig(OnEnter::Accept, &["owned queued input"]).await;
        let epoch_control = if incoherent {
            let (screen, epoch, tx) =
                epoch_screen(native.rig.fake.clone(), claude_frame(&native));
            wait_for("epoch seed", || screen.input_screen_available()).await;
            native.rig.screen = screen.clone();
            native.harness.input = Arc::new(ClaudeRawPtyInput {
                input: Arc::new(AliveInput),
                terminal: screen,
                completion: native.completion.clone(),
            });
            Some((epoch, tx))
        } else {
            None
        };
        let (native, observer) = prepare_stop_rig(native, "owned queued input", true);
        if !incoherent {
            native.rig.fake.show(|s| s.hide_composer_on_escape = true);
        }
        native.harness.stop_active_turn().await.unwrap();
        if let Some((epoch, _)) = &epoch_control {
            epoch.require_epoch(2);
        }
        wait_for("pending redraw", || {
            super::super::claude_stop_queue_view(
                &native.rig.screen,
                "owned queued input",
                "owned queued input",
            ) == super::super::StopQueueView::WaitForRedraw
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            native
                .rig
                .fake
                .snapshot(|s| (s.enters, s.pastes, s.send_now)),
            (0, 0, 0)
        );
        native_stopped(&native);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            native
                .rig
                .fake
                .snapshot(|s| (s.enters, s.pastes, s.send_now)),
            (0, 0, 0),
            "terminal proof alone grants no key on a missing frame"
        );
        // Keep the epoch transport connected through the continuation assertions.
        if let Some((_, tx)) = &epoch_control {
            tx.send(nexus_pty::LosslessChunk::Seed {
                epoch: 2,
                cols: 120,
                rows: 38,
                bytes: claude_frame(&native),
            })
            .await
            .unwrap();
        } else {
            native.rig.fake.show(|s| s.hide_composer = false);
        }
        wait_for("restored owned composer Enter", || {
            native.rig.fake.snapshot(|s| s.enters) == 1
        })
        .await;
        assert_eq!(native.rig.fake.snapshot(|s| (s.pastes, s.send_now)), (0, 0));
        assert!(claude_submits(&native.completion, "owned queued input", 3).await);
        assert_eq!(observer.count.load(Ordering::SeqCst), 1);
        drop(epoch_control);
    }
}

#[tokio::test]
async fn claude_stop_never_reacquires_text_after_explicit_edit_or_dialog() {
    for dialog in [false, true] {
        let (native, observer) = stop_rig(true).await;
        native.harness.stop_active_turn().await.unwrap();
        native.rig.fake.show(|s| {
            if dialog {
                s.dialog = Some(PERMISSION_DIALOG.into());
            } else {
                s.composer = "changed operator draft".into();
            }
        });
        wait_for("permanent refusal", || {
            super::super::claude_stop_queue_view(
                &native.rig.screen,
                "owned queued input",
                "owned queued input",
            ) == super::super::StopQueueView::Refuse
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        native.rig.fake.show(|s| {
            s.dialog = None;
            s.composer = "owned queued input".into();
        });
        native_stopped(&native);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            native
                .rig
                .fake
                .snapshot(|s| (s.enters, s.pastes, s.send_now)),
            (0, 0, 0)
        );
        assert_eq!(observer.count.load(Ordering::SeqCst), 0);
        native.completion.invalidate();
    }
}

#[tokio::test]
async fn stop_ack_precedes_terminal_then_one_enter_reuses_original_receipt() {
    let (native, observer) = stop_rig(true).await;
    tokio::time::timeout(Duration::from_secs(1), native.harness.stop_active_turn())
        .await
        .expect("Stop acknowledgement must not await native terminal proof")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.escapes, s.enters, s.pastes)),
        (1, 0, 0)
    );
    native_stopped(&native);
    wait_for("one returned-composer Enter", || {
        native.rig.fake.snapshot(|s| s.enters) == 1
    })
    .await;
    assert_eq!(native.rig.fake.snapshot(|s| (s.send_now, s.pastes)), (0, 0));
    assert!(claude_submits(&native.completion, "owned queued input", 3).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    let _ = claude_submits(&native.completion, "owned queued input", 3).await;
    assert_eq!(
        observer.count.load(Ordering::SeqCst),
        1,
        "original observer credited once"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(native.rig.fake.snapshot(|s| (s.enters, s.pastes)), (1, 0));
}

#[tokio::test]
async fn stop_unchanged_literal_native_queue_uses_only_claude_send_now() {
    let (native, _) = stop_rig(false).await;
    native.harness.stop_active_turn().await.unwrap();
    assert_eq!(native.rig.fake.snapshot(|s| s.send_now), 0);
    native_stopped(&native);
    wait_for("captured Claude native queue key", || {
        native.rig.fake.snapshot(|s| s.send_now) == 1
    })
    .await;
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.escapes, s.enters, s.pastes)),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn stop_opaque_paste_queue_uses_native_chord_but_placeholder_composer_never_enter() {
    for returns_placeholder in [false, true] {
        let (native, _) = stop_rig_with_queue(
            "owned multiline input\nsecond line\nthird line",
            "[Pasted text #7 +2 lines]",
            returns_placeholder,
        )
        .await;
        native.harness.stop_active_turn().await.unwrap();
        assert_eq!(native.rig.fake.snapshot(|s| (s.enters, s.send_now)), (0, 0));
        native_stopped(&native);
        if returns_placeholder {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                native
                    .rig
                    .fake
                    .snapshot(|s| (s.enters, s.send_now, s.pastes)),
                (0, 0, 0)
            );
        } else {
            wait_for("owned opaque native queue chord", || {
                native.rig.fake.snapshot(|s| s.send_now) == 1
            })
            .await;
            assert_eq!(native.rig.fake.snapshot(|s| (s.enters, s.pastes)), (0, 0));
        }
        native.completion.invalidate();
    }
}

#[tokio::test]
async fn stop_truncated_multiline_native_admission_preserves_original_paste_and_receipt() {
    let native = native_rig(OnEnter::Queue, &[]).await;
    native.rig.fake.show(|s| s.queue_first_line_only = true);
    let screen = native.rig.screen.clone();
    native.completion.set_queue_rows_probe(Arc::new(move || {
        super::super::native_queue_rows(&screen, TuiSubmitStrategy::Claude)
    }));
    native.completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "current turn", 1)],
        Some(1),
        true,
    );
    let observer = Arc::new(CountAcceptance::default());
    let text =
        "this first line uniquely identifies our owned multiline input\nsecond line\nthird line";
    // Under T-1021 + T-1038, operator prompts are dropped/interrupted on Stop while bus prompts
    // retain NativeComposerQueue admission and resume via send-now after Stop without repasting.
    assert!(matches!(
        native
            .harness
            .submit_bus_prompt_observed(text, observer.clone())
            .await
            .unwrap(),
        nexus_contracts::BusPromptAdmission::NativeQueued(_)
    ));
    assert_eq!(native.rig.fake.snapshot(|s| (s.enters, s.pastes)), (1, 1));
    native.harness.stop_active_turn().await.unwrap();
    assert_eq!(native.rig.fake.snapshot(|s| s.send_now), 0);
    native_stopped(&native);
    wait_for("owned multiline preview queue chord", || {
        native.rig.fake.snapshot(|s| s.send_now) == 1
    })
    .await;
    assert_eq!(
        native.rig.fake.snapshot(|s| (s.enters, s.pastes)),
        (1, 1),
        "Stop never reconstructs or pastes the truncated input"
    );
    assert!(claude_submits(&native.completion, text, 3).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stop_invalidated_continuations_never_write_followup_keys() {
    for scenario in [
        "selfdrain",
        "edit",
        "viewer",
        "placeholder",
        "question",
        "unreadable",
        "replacement",
        "successor",
        "permission",
    ] {
        let (native, observer) = stop_rig(true).await;
        native.harness.stop_active_turn().await.unwrap();
        match scenario {
            "selfdrain" => native.rig.fake.show(|s| {
                s.queue.clear();
                s.composer.clear();
            }),
            "edit" => native
                .rig
                .fake
                .show(|s| s.composer = "operator draft".into()),
            "viewer" => native.rig.screen.record_human_input(),
            "placeholder" => native
                .rig
                .fake
                .show(|s| s.composer = "[Pasted text #1 +3 lines]".into()),
            "question" => native.question.store(true, Ordering::SeqCst),
            "unreadable" => native.rig.fake.show(|s| s.hide_composer = true),
            "replacement" => native.completion.invalidate(),
            "successor" => {
                let next = parse_hook_record(
                    &serde_json::json!({"event":"UserPromptSubmit", "session_id":"native", "prompt_id":"B", "prompt":"new turn"}),
                    2,
                );
                native.completion.observe_hooks(&[next], Some(2), true);
            }
            "permission" => native
                .rig
                .fake
                .show(|s| s.dialog = Some(PERMISSION_DIALOG.into())),
            _ => unreachable!(),
        }
        if matches!(
            scenario,
            "selfdrain" | "edit" | "placeholder" | "unreadable" | "permission"
        ) {
            wait_for("invalidated Stop composer", || {
                claude_stop_queue_key(
                    &native.rig.screen,
                    "owned queued input",
                    "owned queued input",
                )
                .is_none()
            })
            .await;
        }
        if scenario != "replacement" && scenario != "successor" {
            native_stopped(&native);
        } else if scenario == "successor" {
            native
                .completion
                .observe_hooks(&[native_hook("Stop", "", 3)], Some(3), true);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            native
                .rig
                .fake
                .snapshot(|s| (s.enters, s.pastes, s.send_now)),
            (0, 0, 0),
            "{scenario}"
        );
        assert_eq!(observer.count.load(Ordering::SeqCst), 0, "{scenario}");
        native.completion.invalidate();
    }
}

#[tokio::test]
async fn stop_ambiguous_pre_stop_queue_or_draft_never_continues() {
    for scenario in [
        "draft",
        "duplicate",
        "placeholder",
        "multiple",
        "unknown",
        "prior-edit",
    ] {
        let (native, _) = stop_rig(true).await;
        match scenario {
            "draft" => native
                .rig
                .fake
                .show(|s| s.composer = "operator draft".into()),
            "duplicate" => {
                native
                    .completion
                    .register_accepted_input(
                        "owned queued input",
                        Arc::new(CountAcceptance::default()),
                    )
                    .retain_after_queue_admission()
                    .unwrap();
            }
            "placeholder" => native
                .rig
                .fake
                .show(|s| s.queue[0] = "[Pasted text #1 +3 lines]".into()),
            "multiple" => native
                .rig
                .fake
                .show(|s| s.queue.push("foreign input".into())),
            "unknown" => native.completion.observe_hooks(&[], None, false),
            "prior-edit" => native.rig.screen.record_key_input(),
            _ => unreachable!(),
        }
        wait_for("ineligible pre-Stop queue", || {
            super::super::capture_claude_stop_queue(&native.rig.screen, &native.completion)
                .is_none()
        })
        .await;
        native.harness.stop_active_turn().await.unwrap();
        native_stopped(&native);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            native
                .rig
                .fake
                .snapshot(|s| (s.enters, s.pastes, s.send_now)),
            (0, 0, 0),
            "{scenario}"
        );
        native.completion.invalidate();
    }
}

// R4-P2-3: a Stop that was refused (a model switch holds the lane) or failed before its key
// gives back its repeat cooldown, so the operator's next Stop goes through at once.
#[test]
fn refused_stop_gives_back_its_cooldown() {
    let guard = PtySupervisorCtrlCGuard::new(
        PtyTransport::default(),
        CodexAppServerTransport::new(),
        Duration::from_secs(30),
    );
    let session = SessionId::from("s_refund");
    assert!(guard.allow_interrupt_now(&session));
    assert!(!guard.allow_interrupt_now(&session), "within the cooldown");
    guard.refund_interrupt(&session);
    assert!(
        guard.allow_interrupt_now(&session),
        "the refused Stop did not spend it"
    );
}

// ---- Round 6: review of 2de9f197 ----

#[tokio::test]
async fn claude_merged_receipt_credits_distinct_ids_and_ignores_quoted_text() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let quoted = "<nexus id=\"m_quoted\">run the integration suite</nexus>".to_string();
    let a = "<nexus id=\"m_a\">run the integration suite</nexus>".to_string();
    let b = "<nexus id=\"m_b\">run the unit tests</nexus>".to_string();
    let observer = Arc::new(CountAcceptance::default());
    let quoted_input = completion.register_bus_accepted_input(quoted.clone(), observer.clone());
    let a_input = completion.register_bus_accepted_input(a.clone(), observer.clone());
    let b_input = completion.register_bus_accepted_input(b.clone(), observer.clone());
    let merged = format!(
        "Earlier you were asked to run the integration suite.
{a}
{b}
{b}"
    );
    assert!(claude_submits(&completion, &merged, 1).await);
    assert!(a_input.was_accepted());
    assert!(b_input.was_accepted());
    assert!(!quoted_input.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
    assert!(claude_submits(&completion, &quoted, 2).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn claude_reports_a_unique_lens_queue_prefix_and_delivers_by_id() {
    use nexus_contracts::OperatorPromptAdmission;

    let native = native_rig(OnEnter::Queue, &[]).await;
    native.rig.fake.show(|s| s.queue_first_line_only = true);
    let queue_screen = native.rig.screen.clone();
    native.completion.set_queue_rows_probe(Arc::new(move || {
        queue_screen.contents_for_input().map(|screen| {
            nexus_harness_claude::native::input_recovery::native_queue_entries(&screen)
        })
    }));
    let leading = "Review the composer delivery flow and write down the findings.";
    let first = format!("{leading}\nInclude details on the pending registrations and queue state.");
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        native
            .harness
            .admit_operator_prompt(&first, observer.clone()),
    )
    .await
    .expect("the queue preview reports promptly")
    .expect("the input was admitted");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);

    let second = format!("{leading}\nThen propose an alternative.");
    let (attempt, _) = counting_attempt(Instant::now() + Duration::from_secs(2));
    let admission = crate::daemon::input_priority::with_operator_attempt(
        attempt,
        native
            .harness
            .admit_operator_prompt(&second, observer.clone()),
    )
    .await
    .expect("the second input was written");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(native.rig.fake.snapshot(|s| s.queue.len()), 2);

    // Partial leading line alone never satisfies untagged exact text matching.
    assert!(!claude_submits(&native.completion, leading, 1).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    assert!(claude_submits(&native.completion, &first, 2).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn claude_collapsed_queue_placeholder_cannot_confirm_a_tagged_paste() {
    let rig = make_rig(OnEnter::Queue, true, &[]).await;
    let bus = "<nexus id=\"m_hidden\">a queued prompt</nexus>";
    let error = deliver(&rig, bus, fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|state| (state.pastes, state.enters)),
        (1, 1)
    );
}

// R5-P2-1: the legacy writer (`send_turn`, `/compact`) never writes a key within the gap after
// an interrupt key.
#[tokio::test]
async fn legacy_send_turn_waits_out_the_gap_after_escape() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let input = ClaudeRawPtyInput {
        input: Arc::new(AliveInput),
        terminal: rig.screen.clone(),
        completion: Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None)),
    };
    super::super::fenced_interrupt_key(&rig.screen, input.completion.as_ref()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), input.send_turn("/compact")).await;
    let gap = rig
        .fake
        .snapshot(|s| s.gap_after_escape)
        .expect("a key followed");
    assert!(
        gap >= super::super::INTERRUPT_KEY_GAP,
        "first key {gap:?} after Escape"
    );
}

// R5-P2-3: a retried Lens prompt's reserved place survives Stop, send-now and compact taking
// the lane, and a shorter hold never cuts a longer one; a Lens prompt taking the lane ends it.
#[tokio::test]
async fn retry_reservation_survives_other_operator_lane_use() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    completion.reserve_operator_retry(Duration::from_secs(30));
    completion.reserve_operator_retry(Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(completion.operator_waiting(), "the longer hold is kept");
    drop(completion.lock_operator_input().await);
    assert!(
        completion.operator_waiting(),
        "Stop / send now / compact keep the retry's place"
    );
    drop(completion.lock_operator_prompt_input().await);
    assert!(
        !completion.operator_waiting(),
        "the retried Lens prompt has its lane"
    );
}

#[tokio::test]
async fn claude_paired_command_tags_settle_independently_and_on_merged_submit() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let reg_a = completion
        .register_bus_accepted_input("<nexus id=\"m_a\">body A</nexus>", observer.clone());
    let reg_b = completion
        .register_bus_accepted_input("<nexus id=\"m_b\">body B</nexus>", observer.clone());
    let reg_c = completion
        .register_bus_accepted_input("<nexus id=\"m_c\">body C</nexus>", observer.clone());

    let hook_a = native_hook("UserPromptSubmit", "<nexus id=\"m_a\">body A</nexus>", 1);
    completion.observe_hooks(std::slice::from_ref(&hook_a), Some(1), true);
    assert!(completion.accept_native_user_input(&hook_a).await);
    assert!(!reg_a.was_accepted());
    completion
        .accept_transcript_inputs(&[transcript_row("<nexus id=\"m_a\">body A</nexus>", 10)])
        .await;
    assert!(reg_a.was_accepted());
    assert!(!reg_b.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);

    completion
        .accept_transcript_inputs(&[transcript_row("<nexus id=\"m_b\">body B</nexus>", 20)])
        .await;
    assert!(reg_b.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);

    let reg_a2 = completion
        .register_bus_accepted_input("<nexus id=\"m_a2\">body A2</nexus>", observer.clone());
    let reg_b2 = completion
        .register_bus_accepted_input("<nexus id=\"m_b2\">body B2</nexus>", observer.clone());
    let merged = "<nexus id=\"m_a2\">body A2</nexus>\n<nexus id=\"m_b2\">body B2</nexus>";
    let hook_merged = native_hook("UserPromptSubmit", merged, 2);
    completion.observe_hooks(std::slice::from_ref(&hook_merged), Some(2), true);
    completion
        .accept_transcript_inputs(&[transcript_row(merged, 30)])
        .await;
    assert!(completion.accept_native_user_input(&hook_merged).await);
    assert!(reg_a2.was_accepted());
    assert!(reg_b2.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn queued_fallback_requires_composer_anchored_entry_count_increase() {
    let timing = DeliveryTiming {
        receipt_wait: Duration::from_millis(900),
        ..fast()
    };

    // Unmatched truncated preview with `native_queue: false` must NOT confirm `Delivered::Queued`
    // from screen entry counts alone; it waits for the native JSON receipt.
    {
        let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
        rig.owner.open_turn.store(true, Ordering::SeqCst);
        let fake = rig.fake.clone();
        let accepted = rig.fake.accepted.clone();
        let owner = rig.owner.clone();
        when(
            &rig.fake,
            |s| s.enters > 0,
            move || {
                fake.show(|s| s.queue.push("unmatched truncated preview".into()));
                std::thread::sleep(Duration::from_millis(550));
                accepted.store(true, Ordering::SeqCst);
                owner.submission_notify.notify_waiters();
            },
        );
        let result = deliver_counting(&rig, "wrapped payload text", timing, false).await;
        assert_eq!(
            result,
            Ok(Delivered::Accepted),
            "unmatched queue preview must wait for JSON receipt, not confirm Delivered::Queued"
        );
    }

    // Negative 1: a pre-existing queue entry already shows the queue hint on screen before paste,
    // and NO new composer-anchored queue row is added after Enter. Waits until delayed receipt.
    {
        let rig = make_rig(OnEnter::ClearOnly, false, &["already queued item"]).await;
        rig.owner.open_turn.store(true, Ordering::SeqCst);
        let accepted = rig.fake.accepted.clone();
        let owner = rig.owner.clone();
        when(
            &rig.fake,
            |s| s.enters > 0,
            move || {
                std::thread::sleep(Duration::from_millis(550));
                accepted.store(true, Ordering::SeqCst);
                owner.submission_notify.notify_waiters();
            },
        );
        let result = deliver_counting(&rig, "second message", timing, false).await;
        assert_eq!(
            result,
            Ok(Delivered::Accepted),
            "pre-existing queue hint must not falsely settle as Queued when queue count did not increase"
        );
    }

    // Negative 2: assistant transcript streams `▸ ` bullets / quoted send-now hints separated
    // from the composer (not composer-anchored queue rows). Waits for the delayed receipt.
    {
        let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
        rig.owner.open_turn.store(true, Ordering::SeqCst);
        let output = rig.fake.output.clone();
        let accepted = rig.fake.accepted.clone();
        let owner = rig.owner.clone();
        when(
            &rig.fake,
            |s| s.enters > 0,
            move || {
                let transcript_bullets = format!(
                "\x1b[2J\x1b[H▸ assistant bullet\r\n▸ quoted (alt+m to send immediately)\r\n● Still running...\r\n{RULE}\r\n❯ \r\n{RULE}\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\x1b[5;3H"
            );
                let _ = output.send(transcript_bullets.into_bytes());
                std::thread::sleep(Duration::from_millis(550));
                accepted.store(true, Ordering::SeqCst);
                owner.submission_notify.notify_waiters();
            },
        );
        let result = deliver_counting(&rig, "third message", timing, false).await;
        assert_eq!(
            result,
            Ok(Delivered::Accepted),
            "transcript bullets and quoted hints must not falsely confirm Queued"
        );
    }
}

#[tokio::test]
async fn submission_notify_wakes_submit_paste_before_poll_interval() {
    let rig = make_rig(OnEnter::ClearOnly, false, &[]).await;
    let timing = DeliveryTiming {
        poll: Duration::from_secs(2),
        paste_settle: Duration::from_millis(20),
        receipt_wait: Duration::from_secs(5),
        ..fast()
    };
    let enter_at = Arc::new(Mutex::new(None::<Instant>));
    let enter_at_cb = enter_at.clone();
    let accepted = rig.fake.accepted.clone();
    let owner = rig.owner.clone();
    when(
        &rig.fake,
        |s| s.enters > 0,
        move || {
            *enter_at_cb.lock().unwrap() = Some(Instant::now());
            std::thread::sleep(Duration::from_millis(50));
            accepted.store(true, Ordering::SeqCst);
            owner.submission_notify.notify_waiters();
        },
    );
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        deliver(&rig, "wake immediately on notify", timing),
    )
    .await
    .expect("must finish well before timeout");
    assert_eq!(result, Ok(Delivered::Accepted));
    let after_enter = enter_at
        .lock()
        .unwrap()
        .expect("Enter must have been pressed")
        .elapsed();
    assert!(
        after_enter < Duration::from_millis(500),
        "submission_notify must wake submit_paste well before 2s poll interval (took {after_enter:?})"
    );
}

#[tokio::test]
async fn back_to_back_delivery_does_not_misread_just_submitted_text_as_human_draft() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    assert_eq!(
        deliver(&rig, "first prompt", DeliveryTiming::default()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(composer_state(&rig), nexus_pty::ComposerDraftState::Empty);
    rig.fake.accepted.store(false, Ordering::SeqCst);
    assert_eq!(
        deliver(&rig, "second prompt", DeliveryTiming::default()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(composer_state(&rig), nexus_pty::ComposerDraftState::Empty);
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.other_writes)),
        (2, 2, 0),
        "back-to-back delivery must not misclassify the prior paste as a human draft or run clear/restore keys"
    );
}

#[tokio::test]
async fn overflowed_composer_submits_immediately_on_first_enter() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        fake.show(|s| {
            s.overflow_top =
                Some("─── ↑ 3 more ───────────────────────────────────────────────".into());
        });
    }));

    let body = "line 1\nline 2\nline 3\nline 4\nline 5";
    let result = tokio::time::timeout(Duration::from_secs(3), deliver(&rig, body, fast()))
        .await
        .expect("overflowed composer must not hang");
    assert_eq!(result, Ok(Delivered::Accepted));
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
    assert_eq!(rig.screen.delivery_stuck_reason(), None);
}

#[tokio::test]
async fn persistent_unreadable_composer_alerts_and_times_out_boundedly() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    on_paste_show(&rig, |s| s.hide_composer = true);

    let timing = DeliveryTiming {
        paste_visible: Duration::from_millis(60),
        unreadable_alert_after: Duration::from_millis(80),
        unreadable_hold: Duration::from_millis(450),
        ..fast()
    };
    let screen = rig.screen.clone();
    let delivery = deliver(&rig, "never readable after paste", timing);
    tokio::pin!(delivery);

    // Past paste_visible + unreadable_alert_after (before unreadable_hold), notice & stuck alert
    // are both active while waiting.
    tokio::select! {
        res = &mut delivery => panic!("settled early before unreadable_hold: {res:?}"),
        () = tokio::time::sleep(Duration::from_millis(220)) => {}
    }
    assert_eq!(
        screen.waiting_delivery_notice().as_deref(),
        Some(super::super::headed_delivery::UNREADABLE_COMPOSER_NOTICE)
    );
    assert!(
        screen.delivery_stuck_reason().is_some(),
        "delivery_stuck must be raised at unreadable_alert_after"
    );

    let err = tokio::time::timeout(Duration::from_secs(2), delivery)
        .await
        .expect("must terminate boundedly at unreadable_hold")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&err).is_some(),
        "must fail closed as uncertain (never deferred): {err}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    assert!(screen.delivery_stuck_reason().is_some());

    // Resizing the terminal clears the stuck alert cleanly.
    screen
        .resize(
            nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
            nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
        )
        .unwrap();
    assert_eq!(screen.delivery_stuck_reason(), None);
}

#[tokio::test]
async fn operator_typing_into_persistent_unreadable_composer_times_out_boundedly() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        if let Some(fake) = fake.upgrade() {
            if let Some(screen) = fake.screen.get().and_then(Weak::upgrade) {
                TerminalBackend::record_key_input(screen.as_ref());
            }
            fake.show(|s| s.hide_composer = true);
        }
    }));

    let timing = DeliveryTiming {
        unreadable_alert_after: Duration::from_millis(60),
        unreadable_hold: Duration::from_millis(180),
        ..typing_quiet(50)
    };
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        deliver(&rig, "typed over while permanently unreadable", timing),
    )
    .await
    .expect("operator-typed unreadable hold must terminate boundedly")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&err).is_some(),
        "must fail closed as uncertain: {err}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 0));
    assert!(rig.screen.delivery_stuck_reason().is_some());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1b_headed_delivery_mux_fenced_enter_controls_non_saturated_saturated_and_positive() {
    use nexus_mux::{mux_socket_path, ClientRole, MuxClient, MuxHostConfig};
    use nexus_pty::MuxHarness;

    async fn wait_for_cond(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let dl = Instant::now() + timeout;
        while Instant::now() < dl {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        pred()
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Positive,
        HeldNonSaturated,
        HeldSaturated,
    }

    for mode in [Mode::Positive, Mode::HeldNonSaturated, Mode::HeldSaturated] {
        let dir = std::env::temp_dir().join(format!(
            "nexus-r1b-headed-{}-{}",
            std::process::id(),
            match mode {
                Mode::Positive => "pos",
                Mode::HeldNonSaturated => "nonsat",
                Mode::HeldSaturated => "sat",
            }
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let capture = dir.join("pty_capture.txt");
        let pasted_flag = dir.join("pasted.flag");
        let sid = format!(
            "s_r1b_hd_{}_{}",
            std::process::id(),
            match mode {
                Mode::Positive => "pos",
                Mode::HeldNonSaturated => "nonsat",
                Mode::HeldSaturated => "sat",
            }
        );
        let sock = mux_socket_path(&dir, &sid);
        let token = "tok-r1b-headed".to_owned();

        let script = format!(
            "stty -echo\n\
             printf '\\033[2J\\033[H{RULE}\\r\\n❯ \\r\\n{RULE}\\r\\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\\033[2;3H'\n\
             IFS= read -r first\n\
             printf 'FIRST:%s\\n' \"$first\" >> '{cap}'\n\
             : > '{flag}'\n\
             printf '\\033[2J\\033[H{RULE}\\r\\n❯ hello_mux\\r\\n{RULE}\\r\\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\\033[2;12H'\n\
             while IFS= read -r next; do\n\
               printf 'NEXT:%s\\n' \"$next\" >> '{cap}'\n\
               case \"$next\" in\n\
                 *\"DRIVER\"*) ;;\n\
                 *) printf '\\033[2J\\033[H{RULE}\\r\\n❯ \\r\\n{RULE}\\r\\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\\033[2;3H' ;;\n\
               esac\n\
             done\n",
            cap = capture.display(),
            flag = pasted_flag.display(),
        );
        let mut cfg = MuxHostConfig::new(&sid, &dir, &sock, &token, "/bin/sh");
        cfg.args = vec!["-c".into(), script];
        cfg.cols = 80;
        cfg.rows = 24;
        cfg.cwd = Some(dir.clone());

        let (pause_writer_tx, pause_writer_rx) = tokio::sync::watch::channel(false);
        let full_notify = Arc::new(tokio::sync::Notify::new());
        let hooks = match mode {
            Mode::Positive | Mode::HeldNonSaturated => nexus_mux::host::MuxHostTestHooks {
                subscriber_queue_cap: Some(64),
                pause_daemon_writer: None,
                daemon_queue_full_notify: None,
            },
            Mode::HeldSaturated => nexus_mux::host::MuxHostTestHooks {
                subscriber_queue_cap: Some(1),
                pause_daemon_writer: Some(pause_writer_rx),
                daemon_queue_full_notify: Some(full_notify.clone()),
            },
        };
        let (pump_pause_tx, pump_pause_rx) = tokio::sync::watch::channel(false);
        let harness = Arc::new(
            MuxHarness::spawn_in_process_with_pump_pause_for_test(
                cfg,
                hooks,
                if mode == Mode::HeldNonSaturated {
                    Some(pump_pause_rx)
                } else {
                    None
                },
            )
            .await
            .expect("spawn mux host"),
        );
        let screen = ScreenModelBackend::wrap(harness.clone());
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                screen.input_screen_available() && screen.contents().contains(RULE)
            })
            .await,
            "initial composer must render"
        );

        let owner = Arc::new(FixtureOwner::default());
        let timing = DeliveryTiming {
            prompt_ready: Duration::from_secs(3),
            typing_quiet: Duration::from_millis(20),
            poll: Duration::from_millis(20),
            paste_settle: if mode == Mode::Positive {
                Duration::from_millis(40)
            } else {
                Duration::from_millis(400)
            },
            paste_visible: Duration::from_secs(3),
            enter_retry: Duration::from_millis(400),
            answer_after: Duration::from_millis(40),
            receipt_wait: Duration::from_secs(3),
            restore_empty: Duration::from_secs(1),
            unreadable_alert_after: Duration::from_secs(15),
            unreadable_hold: Duration::from_secs(30),
        };

        let harness_in = harness.clone();
        let screen_in = screen.clone();
        let owner_in = owner.clone();
        let capture_for_accepted = capture.clone();
        let deliver_task = tokio::spawn(async move {
            let accepted = || {
                mode == Mode::Positive
                    && std::fs::read_to_string(&capture_for_accepted)
                        .map(|s| s.contains("NEXT:\x1b[201~"))
                        .unwrap_or(false)
            };
            deliver_headed_prompt(
                &DeliveryTarget {
                    input: harness_in.as_ref(),
                    terminal: &screen_in,
                    owner: owner_in.as_ref(),
                    strategy: TuiSubmitStrategy::Claude,
                    append_trailing_newline: true,
                    label: "mux-r1b",
                    yields_to_operator: true,
                },
                "hello_mux",
                &DeliveryEvidence {
                    accepted: &accepted,
                    native_queue: false,
                    receipt_kind: nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(
                        "hello_mux",
                    ),
                },
                timing,
            )
            .await
        });

        match mode {
            Mode::Positive => {
                let res = tokio::time::timeout(Duration::from_secs(5), deliver_task)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(res, Ok(Delivered::Accepted));
                assert!(
                    wait_for_cond(Duration::from_secs(3), || {
                        std::fs::read_to_string(&capture)
                            .map(|s| s.contains("FIRST:") && s.contains("NEXT:\x1b[201~"))
                            .unwrap_or(false)
                    })
                    .await,
                    "positive control must deliver Enter to PTY: {:?}",
                    std::fs::read_to_string(&capture)
                );
            }
            Mode::HeldNonSaturated => {
                assert!(
                    wait_for_cond(Duration::from_secs(3), || pasted_flag.exists()).await,
                    "paste must reach PTY first"
                );
                pump_pause_tx.send_replace(true);
                tokio::task::yield_now().await;
                let (driver, _, _, _ev) = MuxClient::connect(&sock, &token, ClientRole::Driver)
                    .await
                    .unwrap();
                driver.send_input(b"DRIVER_NONSAT\n".to_vec()).await.unwrap();
                assert!(
                    wait_for_cond(Duration::from_secs(3), || {
                        std::fs::read_to_string(&capture)
                            .map(|s| s.contains("DRIVER_NONSAT"))
                            .unwrap_or(false)
                    })
                    .await
                );

                let res = tokio::time::timeout(Duration::from_secs(5), deliver_task)
                    .await
                    .unwrap()
                    .unwrap();
                let err = res.expect_err("held non-saturated Enter must fail closed");
                assert!(
                    nexus_pty::parse_headed_delivery_uncertain(&err).is_some(),
                    "expected headed_delivery_uncertain error, got: {err}"
                );
                tokio::time::sleep(Duration::from_millis(80)).await;
                let captured = std::fs::read_to_string(&capture).unwrap();
                let lines: Vec<&str> = captured.lines().collect();
                assert_eq!(
                    lines.len(),
                    2,
                    "ZERO stale automation Enter bytes may reach PTY after DRIVER_NONSAT; captured={captured:?}"
                );
                pump_pause_tx.send_replace(false);
                drop(driver);
            }
            Mode::HeldSaturated => {
                assert!(
                    wait_for_cond(Duration::from_secs(3), || pasted_flag.exists()).await,
                    "paste must reach PTY first"
                );
                let (driver, _, _, _ev) = MuxClient::connect(&sock, &token, ClientRole::Driver)
                    .await
                    .unwrap();
                pause_writer_tx.send_replace(true);
                let full_notified = full_notify.notified();
                tokio::pin!(full_notified);
                full_notified.as_mut().enable();
                harness.resize(81, 24).unwrap();
                tokio::time::timeout(Duration::from_secs(3), full_notified)
                    .await
                    .unwrap();
                driver.send_input(b"DRIVER_SAT\n".to_vec()).await.unwrap();
                assert!(
                    wait_for_cond(Duration::from_secs(3), || {
                        !harness.is_coherent()
                            && !screen.input_screen_available()
                            && std::fs::read_to_string(&capture)
                                .map(|s| s.contains("DRIVER_SAT"))
                                .unwrap_or(false)
                    })
                    .await
                );
                // Hold past `paste_settle` while saturated: ZERO Enter bytes may leave.
                tokio::time::sleep(Duration::from_millis(450)).await;
                let captured_while_sat = std::fs::read_to_string(&capture).unwrap();
                assert_eq!(
                    captured_while_sat.lines().count(),
                    2,
                    "ZERO Enter bytes may reach PTY while saturated; captured={captured_while_sat:?}"
                );
                // Release writer so reconnect restores watermark and delivery settles fail-closed.
                pause_writer_tx.send_replace(false);

                let res = tokio::time::timeout(Duration::from_secs(5), deliver_task)
                    .await
                    .unwrap()
                    .unwrap();
                let err = res.expect_err("held saturated Enter must fail closed");
                assert!(
                    nexus_pty::parse_headed_delivery_uncertain(&err).is_some(),
                    "expected headed_delivery_uncertain error, got: {err}"
                );
                tokio::time::sleep(Duration::from_millis(80)).await;
                let captured = std::fs::read_to_string(&capture).unwrap();
                let lines: Vec<&str> = captured.lines().collect();
                assert_eq!(
                    lines.len(),
                    2,
                    "ZERO stale automation Enter bytes may reach PTY after DRIVER_SAT; captured={captured:?}"
                );
                drop(driver);
            }
        }

        drop(screen);
        harness.kill().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn claude_declares_native_composer_queue_without_bus_interrupt_authority() {
    let native = native_rig(OnEnter::Queue, &[]).await;
    native.completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "prior main input", 1)],
        Some(1),
        true,
    );
    assert!(native.completion.has_open_turn());
    assert_eq!(
        native.harness.busy_input_behavior(),
        nexus_contracts::BusyInputBehavior::NativeComposerQueue
    );
    let transport = PtyTransport::default();
    let session = SessionId("s_t543_claude_transport".into());
    transport.bind(session.clone(), Arc::new(native.harness));
    assert_eq!(
        transport.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NativeComposerQueue
    );
    assert!(transport.accepts_prompt_while_busy(&session));
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
    assert_eq!(
        transport.observe_turn(&session).steer_capability,
        nexus_contracts::SteerCapability::InterruptAndSend
    );

    let text = "T543_CLAUDE_NATIVE_QUEUE";
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        transport.admit_operator_prompt(
            &session,
            text.into(),
            Arc::new(DiscardClaudeDisplay),
            nexus_contracts::WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: nexus_contracts::AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": text}),
            },
        ),
    )
    .await
    .expect("native queued input does not wait for main-turn Stop")
    .expect("native queue admission succeeds");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(
        native
            .rig
            .fake
            .snapshot(|s| (s.pastes, s.enters, s.escapes)),
        (1, 1, 0)
    );
    assert!(native.completion.has_open_turn());
    assert!(claude_submits(&native.completion, text, 2).await);

    native.completion.invalidate();
    assert_eq!(
        transport.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    );
    assert!(!transport.accepts_prompt_while_busy(&session));
}

async fn setup_bridge(
    session_id: &str,
) -> (
    tempfile::TempDir,
    Arc<nexus_store::Store>,
    SessionId,
    nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths,
    std::path::PathBuf,
) {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(session_id.into());
    let paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(tmp.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript_path, "").unwrap();
    nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(nexus_harness_claude::storage::ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native".into()),
            launch_cwd: tmp.path().to_path_buf(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    (tmp, store, session, paths, transcript_path)
}

#[tokio::test]
async fn transcript_queue_operation_confirms_native_queued_without_screen_queue_row() {
    use nexus_contracts::OperatorPromptAdmission;
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use std::io::Write;

    let native = native_rig(OnEnter::ClearOnly, &[]).await;
    let (_tmp, store, session, paths, transcript_path) =
        setup_bridge("s_t1165_2a_queued").await;

    // Initial forward pass binds the live transcript source to `native.completion`.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(DiscardClaudeDisplay),
        None,
        Some(native.completion.clone()),
    )
    .await
    .unwrap();

    // Mark Claude busy on an active turn so `admit_operator_prompt` takes the native queue path.
    let busy_hook = native_hook("UserPromptSubmit", "earlier turn", 1);
    native.completion.observe_hooks(&[busy_hook], Some(1), true);
    assert!(native.completion.has_open_turn());

    let prompt = "T1165_2A_LONG_PASTED_PROMPT\nwith a second line";
    let observer = Arc::new(CountAcceptance::default());
    let fake = native.rig.fake.clone();
    let completion_bg = native.completion.clone();
    let store_bg = store.clone();
    let session_bg = session.clone();
    let paths_bg = paths.clone();
    let transcript_bg = transcript_path.clone();
    let prompt_owned = prompt.to_string();

    let writer_task = tokio::spawn(async move {
        wait_for("enter written", || fake.snapshot(|s| s.enters) >= 1).await;
        let line = serde_json::json!({
            "type": "queue-operation",
            "operation": "enqueue",
            "timestamp": "2026-12-09T04:50:00.000Z",
            "sessionId": "native",
            "content": format!("<pasted_content id=\"bc14\">\n{prompt_owned}\n</pasted_content id=\"bc14\">"),
        });
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_bg)
            .unwrap();
        writeln!(f, "{line}").unwrap();
        f.flush().unwrap();
        forward_once_with_observations(
            store_bg,
            session_bg,
            paths_bg,
            Arc::new(DiscardClaudeDisplay),
            None,
            Some(completion_bg),
        )
        .await
        .unwrap();
    });

    let admission = tokio::time::timeout(
        Duration::from_secs(6),
        native
            .harness
            .admit_operator_prompt(prompt, observer.clone()),
    )
    .await
    .expect("transcript queue-operation should confirm NativeQueued promptly")
    .expect("admit_operator_prompt should succeed from transcript queue-operation even without a screen queue row");
    writer_task.await.unwrap();
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn transcript_queue_operation_drives_send_now_ready_without_screen_queue_row() {
    use nexus_harness_claude::native::forwarder::forward_once_with_observations;
    use std::io::Write;

    let native = native_rig(OnEnter::ClearOnly, &[]).await;
    let (_tmp, store, session, paths, transcript_path) =
        setup_bridge("s_t1165_2a_send_now").await;

    let append_and_forward = |record: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{record}").unwrap();
        f.flush().unwrap();
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(DiscardClaudeDisplay),
            None,
            Some(native.completion.clone()),
        )
    };

    // Initial pass binds transcript source.
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(DiscardClaudeDisplay),
        None,
        Some(native.completion.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false)
    );

    // Internal <task-notification> enqueues must NOT look like user queued prompts.
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "native",
        "content": "<task-notification>\n<task-id>abc</task-id>\n</task-notification>",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false),
        "task-notification enqueue must not enable send-now"
    );

    // Real user enqueue enables send-now even when the screen shows no queue row.
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "native",
        "content": "queued follow-up prompt",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(true),
        "transcript enqueue must enable send-now without screen scraping"
    );

    // Matching remove clears the queue entry.
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "remove",
        "sessionId": "native",
        "content": "queued follow-up prompt",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false),
        "matching remove must clear transcript queue"
    );

    // Enqueue + dequeue cycle. The earlier internal `<task-notification>` still occupies FIFO
    // slot 0, so the first `dequeue` pops only that internal slot and leaves "second queued prompt"
    // queued (P1-1); the second `dequeue` pops "second queued prompt".
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "native",
        "content": "second queued prompt",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(true)
    );
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "dequeue",
        "sessionId": "native",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(true),
        "first dequeue must pop leading internal <task-notification> without dropping user prompt"
    );
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "dequeue",
        "sessionId": "native",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false)
    );

    // Enqueue + popAll cycle.
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "native",
        "content": "third queued prompt",
    }))
    .await
    .unwrap();
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "popAll",
        "sessionId": "native",
        "content": "third queued prompt",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false)
    );

    // Reconcile when a matching `user` row arrives without a prior remove/dequeue.
    append_and_forward(serde_json::json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "native",
        "content": "reconciled prompt",
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(true)
    );
    append_and_forward(serde_json::json!({
        "type": "user",
        "sessionId": "native",
        "timestamp": "2026-12-09T04:50:10.000Z",
        "message": { "role": "user", "content": "reconciled prompt" },
    }))
    .await
    .unwrap();
    assert_eq!(
        claude_send_queued_now_ready(&native.rig.screen, native.completion.as_ref()),
        Ok(false),
        "matching user row must reconcile stale transcript queue entry"
    );
}

#[tokio::test]
async fn unreadable_hold_timeout_clears_own_paste_clears_stuck_and_requeues() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    // Simulate a paste that overflows/hides the composer while non-empty, then becomes readable
    // and empty again as soon as Ctrl+U (`remove_own_paste`) clears the unsent pasted text.
    on_paste_show(&rig, |s| s.hide_composer = true);
    let fake_watch = rig.fake.clone();
    let watcher = tokio::spawn(async move {
        for _ in 0..400 {
            let cleared = fake_watch.snapshot(|s| s.hide_composer && s.composer.is_empty());
            if cleared {
                fake_watch.show(|s| s.hide_composer = false);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let timing = DeliveryTiming {
        paste_visible: Duration::from_millis(50),
        unreadable_alert_after: Duration::from_millis(60),
        unreadable_hold: Duration::from_millis(250),
        ..fast()
    };
    let screen = rig.screen.clone();
    let err = tokio::time::timeout(
        Duration::from_secs(3),
        deliver(&rig, "overflowing paste that clears on timeout", timing),
    )
    .await
    .expect("must terminate boundedly at unreadable_hold")
    .unwrap_err();
    let _ = watcher.await;

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "once our unsent paste is cleared on unreadable_hold timeout, delivery must requeue (pre-entry deferred), not fail uncertain: {err}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.composer.clone())),
        (1, 0, String::new()),
        "paste must be cleared and Enter never pressed"
    );
    assert_eq!(
        screen.delivery_stuck_reason(),
        None,
        "delivery_stuck must be cleared when our unsent paste is cleaned up and requeued"
    );
    assert_eq!(
        screen.waiting_delivery_notice(),
        None,
        "waiting_delivery_notice must be cleared when our unsent paste is cleaned up and requeued"
    );
}

/// Deliver as the queue does: a delivery that ended with nothing submitted is tried again.
async fn deliver_with_retries(rig: &Rig, text: &str) -> Result<Delivered, String> {
    let mut last = Err(String::new());
    for _ in 0..4 {
        last = deliver(rig, text, fast()).await;
        match &last {
            Err(error) if nexus_pty::parse_headed_pre_entry_deferred(error).is_some() => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => break,
        }
    }
    last
}

fn freeze_after_paste(rig: &Rig, wake_after: Option<Duration>) {
    let fake = Arc::downgrade(&rig.fake);
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        let Some(fake) = fake.upgrade() else { return };
        if fake.snapshot(|s| s.pastes) > 1 {
            return;
        }
        fake.freeze();
        if let Some(wake_after) = wake_after {
            later(&fake, wake_after, |fake| fake.wake());
        }
    }));
}

#[tokio::test]
async fn a_claude_that_wakes_late_gets_the_message_once() {
    // Waking at different moments: before a second Enter, while the text would have been taken
    // back out, and after that.
    for wake_after in [100, 300, 500, 700, 900, 1500, 2500] {
        let rig = make_rig(OnEnter::Accept, false, &[]).await;
        freeze_after_paste(&rig, Some(Duration::from_millis(wake_after)));
        let _ = deliver_with_retries(&rig, "coloring is off too right?").await;
        tokio::time::sleep(Duration::from_millis(wake_after + 600)).await;
        assert_eq!(
            rig.fake.snapshot(|s| s.submitted.clone()),
            ["coloring is off too right?"],
            "woke after {wake_after} ms"
        );
    }
}

#[tokio::test]
async fn a_claude_that_never_answers_is_reported_unknown_and_gets_no_more_keys() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    freeze_after_paste(&rig, None);
    let error = deliver(&rig, "is it there", fast()).await.unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error)
            .is_some_and(|reason| reason.contains("not known whether the message arrived")),
        "{error}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.frozen.clone().unwrap()),
        [b"\r".to_vec()]
    );
}

#[tokio::test]
async fn a_sign_from_elsewhere_ends_the_delivery_without_another_key() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    freeze_after_paste(&rig, None);
    let owner = rig.owner.clone();
    later(&rig.fake, Duration::from_millis(200), move |_| {
        *owner.seen.lock().unwrap() = Some("proxy");
    });
    assert_eq!(
        deliver(&rig, "seen by the proxy", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| s.frozen.as_ref().unwrap().len()), 1);

    // The same message handed in again is not typed at all.
    assert_eq!(
        deliver(&rig, "seen by the proxy", fast()).await,
        Ok(Delivered::Accepted)
    );
    assert_eq!(rig.fake.snapshot(|s| s.frozen.as_ref().unwrap().len()), 1);
}

#[tokio::test]
async fn nothing_is_typed_behind_the_rest_of_a_message_that_was_cleared_halfway() {
    use crate::daemon::unsubmitted_paste::UnsubmittedPasteTracker;
    struct Owner(FixtureOwner, Mutex<UnsubmittedPasteTracker>);
    impl HeadedTurnState for Owner {
        fn raw_write_lane(&self) -> &Mutex<()> {
            &self.0.lane
        }
        fn is_current(&self) -> bool {
            true
        }
        fn has_open_turn(&self) -> bool {
            false
        }
        fn submission_snapshot(&self) -> u64 {
            0
        }
        fn record_unsubmitted_paste(&self, written: &str, key_seq: u64, late: bool) {
            self.1.lock().unwrap().record(written, key_seq, late);
        }
        fn mark_unsubmitted_paste_painted(&self, written: &str, key_seq: u64) {
            self.1.lock().unwrap().mark_painted(written, key_seq);
        }
        fn mark_unsubmitted_paste_clearing(&self, key_seq: u64) {
            self.1.lock().unwrap().mark_clearing(key_seq);
        }
        fn retire_unsubmitted_paste_if_painted(&self, key_seq: u64) {
            self.1.lock().unwrap().retire_if_painted(key_seq);
        }
        fn retire_unsubmitted_paste_if_painted_and_matches(&self, written: &str, key_seq: u64) {
            self.1
                .lock()
                .unwrap()
                .retire_if_painted_and_matches(written, key_seq);
        }
        fn retire_unsubmitted_paste_on_accepted(&self, written: &str) {
            self.1.lock().unwrap().retire_on_accepted(written);
        }
        fn unsubmitted_paste_at_key_seq(&self, key_seq: u64) -> Option<(String, bool)> {
            self.1.lock().unwrap().at_key_seq(key_seq)
        }
        fn match_unsubmitted_readable(&self, text: &str, key_seq: u64) -> Option<String> {
            self.1
                .lock()
                .unwrap()
                .match_readable(text, key_seq, |written, shown| written == shown)
        }
    }
    let long = (1..=9)
        .map(|n| format!("line {n} of a long message from another agent"))
        .collect::<Vec<_>>()
        .join("\n");
    for freeze_after_keys in [1, 3, 5, 8, 12] {
        let rig = make_rig(OnEnter::Ignore, false, &[]).await;
        rig.fake.state.lock().unwrap().real_editor = true;
        let owner = Owner(FixtureOwner::default(), Mutex::default());
        let accepted = rig.fake.accepted.clone();
        let send = async |text: &str| {
            deliver_headed_prompt(
                &DeliveryTarget {
                    input: &AliveInput,
                    terminal: &rig.screen,
                    owner: &owner,
                    strategy: TuiSubmitStrategy::Claude,
                    append_trailing_newline: true,
                    label: "fixture",
                    yields_to_operator: true,
                },
                text,
                &DeliveryEvidence {
                    accepted: &|| accepted.load(Ordering::SeqCst),
                    native_queue: false,
                    receipt_kind: nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
                },
                fast(),
            )
            .await
        };
        // Claude stops reading while its composer is being cleared, and wakes later.
        let fake = rig.fake.clone();
        let watch = tokio::spawn(async move {
            while fake.snapshot(|s| s.other_writes) < freeze_after_keys {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            fake.freeze();
            tokio::time::sleep(Duration::from_millis(2600)).await;
            *fake.on_enter.lock().unwrap() = OnEnter::Accept;
            fake.wake();
        });
        let error = send(&long).await.unwrap_err();
        assert!(!error.is_empty());
        // The next message arrives while the rest still stands there.
        let mut next = send("the next notification").await;
        for _ in 0..12 {
            if next.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            next = send("the next notification").await;
        }
        watch.await.unwrap();
        assert!(next.is_ok(), "{next:?}");
        assert_eq!(
            rig.fake.snapshot(|s| s.submitted.clone()),
            ["the next notification"],
            "froze after {freeze_after_keys} keys"
        );
    }
}

#[tokio::test]
async fn first_enter_waits_paste_settle_after_delayed_paint() {
    let rig = make_rig(OnEnter::Accept, false, &[]).await;
    let painted_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let first_enter_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let painted_clone = painted_at.clone();
    let fake_paste = rig.fake.clone();
    *rig.fake.on_paste.lock().unwrap() = Some(Box::new(move || {
        fake_paste.show(|s| s.composer.clear());
        std::thread::sleep(Duration::from_millis(120));
        fake_paste.show(|s| s.composer = "delayed paste".into());
        *painted_clone.lock().unwrap() = Some(Instant::now());
    }));
    let enter_clone = first_enter_at.clone();
    *rig.fake.on_enter.lock().unwrap() = OnEnter::Accept;
    let timing = DeliveryTiming {
        paste_settle: Duration::from_millis(120),
        paste_visible: Duration::from_secs(2),
        ..fast()
    };
    let screen = rig.screen.clone();
    let watcher = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if enter_clone.lock().unwrap().is_none() && screen.contents().contains("delayed paste")
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let start = Instant::now();
    assert_eq!(
        deliver(&rig, "delayed paste", timing).await,
        Ok(Delivered::Accepted)
    );
    let done = Instant::now();
    watcher.abort();
    // Total elapsed must cover both the 120ms delayed paint AND the 120ms post-paint settle.
    assert!(
        done.duration_since(start) >= Duration::from_millis(200),
        "Enter fired too early after delayed paint: {:?}",
        done.duration_since(start)
    );
    assert!(painted_at.lock().unwrap().is_some());
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
}

#[tokio::test]
async fn clear_composer_sends_ctrl_e_and_delete_for_stubborn_collapsed_chip() {
    #[derive(Default)]
    struct ChipState {
        cleared: bool,
        saw_ctrl_a: bool,
        saw_ctrl_e: bool,
        saw_delete: bool,
    }
    struct ChipFake {
        output: tokio::sync::broadcast::Sender<Vec<u8>>,
        state: Arc<Mutex<ChipState>>,
        accepted: Arc<AtomicBool>,
    }
    impl ChipFake {
        fn paint(&self) {
            let text = if self.state.lock().unwrap().cleared {
                ""
            } else {
                "[Pasted text #1 +12 lines]"
            };
            let body = if text.is_empty() {
                String::new()
            } else {
                format!("\u{a0}{text}")
            };
            let frame = format!(
                "\x1b[2J\x1b[H● ready\r\n\r\n{RULE}\r\n❯{body}\r\n{RULE}\r\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\x1b[4;3H"
            );
            let _ = self.output.send(frame.into_bytes());
        }
    }
    impl nexus_pty::TerminalWriter for ChipFake {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            let mut st = self.state.lock().unwrap();
            match bytes {
                b"\x01" => st.saw_ctrl_a = true,
                b"\x05" => st.saw_ctrl_e = true,
                b"\x1b[3~" => {
                    st.saw_delete = true;
                    if st.saw_ctrl_e {
                        st.cleared = true;
                    }
                }
                b"\r" => self.accepted.store(true, Ordering::SeqCst),
                _ if bytes.starts_with(b"\x1b[200~") => {
                    st.cleared = false;
                }
                _ => {}
            }
            drop(st);
            self.paint();
            Ok(())
        }
    }
    struct ChipBackend(Arc<ChipFake>);
    impl TerminalBackend for ChipBackend {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.0.output.subscribe(),
                writer: self.0.clone(),
            }
        }
        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            self.0.paint();
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((120, 38))
        }
    }
    struct ChipOwner(FixtureOwner, Mutex<crate::daemon::unsubmitted_paste::UnsubmittedPasteTracker>);
    impl HeadedTurnState for ChipOwner {
        fn raw_write_lane(&self) -> &Mutex<()> {
            self.0.raw_write_lane()
        }
        fn is_current(&self) -> bool {
            true
        }
        fn has_open_turn(&self) -> bool {
            false
        }
        fn submission_snapshot(&self) -> u64 {
            0
        }
        fn record_unsubmitted_paste(&self, written: &str, key_seq: u64, late: bool) {
            self.1.lock().unwrap().record(written, key_seq, late);
        }
        fn mark_unsubmitted_paste_painted(&self, written: &str, key_seq: u64) {
            self.1.lock().unwrap().mark_painted(written, key_seq);
        }
        fn mark_unsubmitted_paste_clearing(&self, key_seq: u64) {
            self.1.lock().unwrap().mark_clearing(key_seq);
        }
        fn retire_unsubmitted_paste_if_painted(&self, key_seq: u64) {
            self.1.lock().unwrap().retire_if_painted(key_seq);
        }
        fn retire_unsubmitted_paste_if_painted_and_matches(&self, written: &str, key_seq: u64) {
            self.1
                .lock()
                .unwrap()
                .retire_if_painted_and_matches(written, key_seq);
        }
        fn retire_unsubmitted_paste_on_accepted(&self, written: &str) {
            self.1.lock().unwrap().retire_on_accepted(written);
        }
        fn unsubmitted_paste_at_key_seq(&self, key_seq: u64) -> Option<(String, bool)> {
            self.1.lock().unwrap().at_key_seq(key_seq)
        }
        fn match_unsubmitted_placeholder(&self, key_seq: u64) -> Option<String> {
            self.1.lock().unwrap().match_placeholder(key_seq)
        }
    }

    let (output, _keep) = tokio::sync::broadcast::channel(64);
    let accepted = Arc::new(AtomicBool::new(false));
    let chip_state = Arc::new(Mutex::new(ChipState::default()));
    let fake = Arc::new(ChipFake {
        output,
        state: chip_state.clone(),
        accepted: accepted.clone(),
    });
    let screen = ScreenModelBackend::wrap(Arc::new(ChipBackend(fake.clone())));
    fake.paint();
    for _ in 0..200 {
        if screen.contents().contains("[Pasted text #1 +12 lines]") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let mut tracker = crate::daemon::unsubmitted_paste::UnsubmittedPasteTracker::default();
    tracker.record("original collapsed paste", screen.key_seq(), false);
    let owner = ChipOwner(FixtureOwner::default(), Mutex::new(tracker));
    let accepted_flag = accepted.clone();
    let res = deliver_headed_prompt(
        &DeliveryTarget {
            input: &AliveInput,
            terminal: &screen,
            owner: &owner,
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "chip-fixture",
            yields_to_operator: true,
        },
        "new message",
        &DeliveryEvidence {
            accepted: &|| accepted_flag.load(Ordering::SeqCst),
            native_queue: false,
            receipt_kind: nexus_common::input_receipt::InputReceiptKind::exact_prompt(),
        },
        fast(),
    )
    .await;
    assert_eq!(res, Ok(Delivered::Accepted));
    let st = chip_state.lock().unwrap();
    assert!(st.saw_ctrl_a);
    assert!(st.saw_ctrl_e);
    assert!(st.saw_delete);
}

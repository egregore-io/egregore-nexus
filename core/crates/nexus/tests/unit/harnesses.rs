//! T-539 round 2: agy (raw PTY and tmux) follows the delivery rules. Delivered on agy's own
//! records (`PreInvocation` for the input, any invocation, or its transcript `USER_INPUT`), a busy
//! agy queues natively (queued receipt, never failed), Alt+M sends a queued input now, Lens prompts
//! go first, and an open question holds input unwritten.
use super::*;
use crate::daemon::AppState;

#[path = "../support/delivery.rs"]
mod delivery_case;

#[tokio::test]
async fn agent_bus_headed_agy_pre_invocation_receipt() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &nexus_common::Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let sid = SessionId("s_agy".into());
    delivery_case::seed(&state, "agy", "a_agy", &sid).await;
    let rig = agy_rig(false, &[]).await;
    state
        .pty_supervisor()
        .unwrap()
        .transport()
        .bind(sid.clone(), rig.harness.clone());
    let message = delivery_case::deliver(&state, "a_agy", &sid).await;
    let pastes = rig.fake.snapshot(|s| s.pastes.clone());
    let submitted: Vec<_> = pastes
        .into_iter()
        .map(|p| String::from_utf8(p).unwrap())
        .collect();
    delivery_case::check(&submitted, &message);
    assert!(rig.completion.has_open_turn());
    assert_eq!(rig.fake.snapshot(|s| s.enters), 1);
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::OnceLock;

use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::input_queue::{
    native_queue_entries, native_queue_screen_state, send_now_available, SENDING_TO_AGENT_HINT,
    SEND_NOW_HINT, SEND_NOW_KEY,
};
use nexus_harness_antigravity::native::transcript::parse_hook_record;

fn antigravity_stop_queue_key(
    terminal: &ScreenModelBackend,
    text: &str,
    queue_row: &nexus_harness_antigravity::native::input_queue::QueueEntry,
) -> Option<&'static [u8]> {
    match antigravity_stop_queue_view(terminal, text, queue_row) {
        StopQueueView::Ready(key) => Some(key),
        StopQueueView::WaitForRedraw | StopQueueView::Refuse => None,
    }
}

const RULE: &str = "────────────────────────────────────────────────────────────";
const CONV: &str = "conv-1";
const DIALOG: &str = "Run this command?  Enter to confirm";
const AGY_TEST_COLS: usize = 120;

#[derive(Default)]
struct AgyState {
    composer: String,
    queue: Vec<String>,
    busy: bool,
    collapse: bool,
    pastes: Vec<Vec<u8>>,
    enters: usize,
    send_now: usize,
    other_writes: usize,
    startup_warning: bool,
    dialog_on_paste: bool,
    dialog: bool,
    cursor_away: bool,
    move_cursor_on_paste: bool,
    open_composer: bool,
    omit_border_on_paste: bool,
    scroll_cap_rows: Option<usize>,
    sending: bool,
    /// Let a returned-composer submit echo arrive after the fenced writer returns, as the
    /// external native process does (Stop admission holds the native fact lock during enqueue).
    defer_submit_echo: bool,
    /// Simulate an idle Ink/React `agy` TUI after restart: hides the hardware cursor (`?25l`)
    /// and omits the software inverse-video cursor cell until refocused/redrawn (T-1856).
    hidden_cursor_no_inverse: bool,
    /// When `true`, receiving DECSET 1004 FocusIn (`\x1b[I`) restores the software inverse-video
    /// cursor; when `false`, FocusIn is ignored so only a SIGWINCH resize restores focus.
    refocus_on_focus_in: bool,
    /// When `true`, receiving `resize()` restores the software inverse-video cursor.
    refocus_on_resize: bool,
    focus_in_writes: usize,
    hide_composer: bool,
    hide_composer_on_escape: bool,
}

/// An agy-shaped TUI: transcript, activity line, native queue rows, `>` composer between rules.
struct FakeAgy {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    state: Mutex<AgyState>,
    completion: OnceLock<Arc<AntigravityTurnCompletion>>,
    offset: AtomicU64,
    lag_on_attach: AtomicBool,
    resizes: AtomicUsize,
    size: (u16, u16),
}

fn hook(
    event: serde_json::Value,
    offset: u64,
) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    parse_hook_record(&event, offset)
}

fn pre_invocation(
    text: &str,
    invocation: u64,
    offset: u64,
) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    hook(
        serde_json::json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": CONV,
                "invocationNum": invocation,
                "lastUserInput": text,
            }
        }),
        offset,
    )
}

impl FakeAgy {
    fn next_offset(&self) -> u64 {
        self.offset.fetch_add(100, Ordering::SeqCst) + 100
    }

    fn paint(&self) {
        let _ = self
            .output
            .send(self.frame(usize::from(self.size.0)).into_bytes());
    }

    fn frame(&self, cols: usize) -> String {
        let state = self.state.lock().unwrap();
        let mut frame = String::from("\x1b[2J\x1b[H● earlier reply\r\n\r\n");
        if state.hide_composer {
            return frame;
        }
        let mut row = 3;
        if state.busy {
            frame.push_str(" Running command...\r\n");
            row += 1;
        }
        for (index, entry) in state.queue.iter().enumerate() {
            let mut lines = entry.lines();
            let first = lines.next().unwrap_or_default();
            let more = if lines.next().is_some() { "..." } else { "" };
            let hint = if !state.sending && index + 1 == state.queue.len() {
                format!(" {SEND_NOW_HINT}")
            } else {
                String::new()
            };
            frame.push_str(&format!("▸ {first}{more}{hint}\r\n"));
            row += 1;
        }
        if state.sending && !state.queue.is_empty() {
            frame.push_str(&format!("  ⎿  {SENDING_TO_AGENT_HINT}\r\n"));
            row += 1;
        }
        if state.startup_warning {
            frame.push_str(concat!(
                "\x1b[2m⚠ Warning ⎿ Invalid \"unsandboxed\" permission rules found; they are ignored and grant nothing:\r\n",
                "  ~/.gemini/config/config.json:\r\n",
                "  • unsandboxed(uv) Fix: replace \"unsandboxed\" with \"command\" (e.g. command(git status)), or remove the rule.\r\n",
            ));
            let last = "  Edit the file directly or use /permissions.";
            frame.push_str(last);
            // The warning and rule share one row; the bottom rule shares its
            // row with agy's mode/model footer.
            frame.push_str(&"─".repeat(cols - last.len()));
            frame.push_str("\x1b[0m");
            row += 3;
        } else {
            frame.push_str(RULE);
        }
        frame.push_str("\r\n");
        row += 1;
        let mut cursor_row = row;
        let mut cursor_col = 3;
        let raw_lines: Vec<&str> = state.composer.split('\n').collect();
        let display_lines: Vec<(String, String)> = match state.scroll_cap_rows {
            Some(cap) if cap > 1 && raw_lines.len() > cap => {
                let hidden = raw_lines.len() - (cap - 1);
                let mut rows = Vec::with_capacity(cap);
                rows.push(("> ".to_owned(), format!("↑ {hidden} more lines")));
                for line in &raw_lines[hidden..] {
                    rows.push(("  ".to_owned(), (*line).to_owned()));
                }
                rows
            }
            _ => raw_lines
                .into_iter()
                .enumerate()
                .map(|(index, line)| {
                    let prefix = if index == 0 { "> " } else { "  " };
                    (prefix.to_owned(), line.to_owned())
                })
                .collect(),
        };
        for (index, (prefix, line)) in display_lines.into_iter().enumerate() {
            if !state.hidden_cursor_no_inverse
                && index == 0
                && (state.refocus_on_focus_in || state.refocus_on_resize)
            {
                frame.push_str(&format!("{prefix}{line}\x1b[7m \x1b[27m\r\n"));
            } else {
                frame.push_str(&format!("{prefix}{line}\r\n"));
            }
            let width = line.chars().count() + 2;
            let wrapped = (width - 1) / cols;
            cursor_row = row + wrapped;
            cursor_col = (width - wrapped * cols + 1).min(cols);
            row = cursor_row + 1;
        }
        if !state.open_composer {
            if state.startup_warning {
                let footer = " auto · Gemini 4 Neon · high>";
                frame.push_str(&"─".repeat(cols - footer.chars().count()));
                frame.push_str(footer);
            } else {
                frame.push_str(RULE);
                frame.push_str("\r\n  ? for shortcuts");
            }
        }
        if state.dialog {
            frame.push_str(&format!("\r\n{DIALOG}\r\n   1. Allow\r\n   2. Deny"));
        }
        if state.cursor_away {
            cursor_row = row + 1;
            cursor_col = 1;
        }
        if state.hidden_cursor_no_inverse || state.refocus_on_focus_in || state.refocus_on_resize {
            frame.push_str("\x1b[?25l");
            frame.push_str(&format!("\x1b[{};1H", row + 1));
        } else {
            frame.push_str("\x1b[?25h");
            frame.push_str(&format!("\x1b[{cursor_row};{cursor_col}H"));
        }
        frame
    }

    /// agy submits `text` as a new turn: its `PreInvocation` (invocation 0) and `transcript.jsonl`
    /// `USER_INPUT` record are ingested by the forwarder.
    fn submit_turn(&self, text: String) {
        let Some(completion) = self.completion.get().cloned() else {
            return;
        };
        let record = pre_invocation(&text, 0, self.next_offset());
        if self.state.lock().unwrap().defer_submit_echo {
            tokio::spawn(async move {
                completion.observe_hooks(std::slice::from_ref(&record), None, true);
                completion.credit_transcript_user_inputs(std::slice::from_ref(&text));
                completion.accept_native_user_input(&record).await;
                completion.accept_drained_inputs().await;
            });
            return;
        }
        completion.observe_hooks(std::slice::from_ref(&record), None, true);
        completion.credit_transcript_user_inputs(std::slice::from_ref(&text));
        tokio::runtime::Handle::current().spawn(async move {
            completion.accept_native_user_input(&record).await;
            completion.accept_drained_inputs().await;
        });
    }

    /// agy drains its queue into the running turn: a later invocation and transcript entry name it.
    async fn drain_one(&self, invocation: u64) {
        let text = {
            let mut state = self.state.lock().unwrap();
            if state.queue.is_empty() {
                return;
            }
            state.queue.remove(0)
        };
        self.paint();
        let completion = self.completion.get().unwrap().clone();
        completion.observe_hooks(
            &[pre_invocation(&text, invocation, self.next_offset())],
            None,
            true,
        );
        completion.credit_transcript_user_inputs(std::slice::from_ref(&text));
        completion.accept_drained_inputs().await;
    }

    fn snapshot<T>(&self, read: impl FnOnce(&AgyState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }
}

impl nexus_pty::TerminalWriter for FakeAgy {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let text = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                .trim_end_matches(['\n', '\r'])
                .replace('\r', "\n");
            let collapse = {
                let mut state = self.state.lock().unwrap();
                state.pastes.push(bytes.to_vec());
                state.composer = text;
                state.dialog = state.dialog_on_paste;
                state.cursor_away = state.move_cursor_on_paste;
                state.open_composer = state.omit_border_on_paste;
                state.collapse
            };
            self.paint();
            if collapse {
                std::thread::sleep(Duration::from_millis(30));
                self.state.lock().unwrap().composer = "[Pasted text #1 +3 lines]".into();
                self.paint();
            }
            return Ok(());
        }
        let mut submitted = None;
        match bytes {
            b"\x1b[I" => {
                let mut state = self.state.lock().unwrap();
                state.focus_in_writes += 1;
                if state.refocus_on_focus_in {
                    state.hidden_cursor_no_inverse = false;
                }
            }
            b"\x1b" => {
                let mut state = self.state.lock().unwrap();
                if state.hide_composer_on_escape {
                    state.hide_composer = true;
                } else {
                    state.other_writes += 1;
                }
            }
            b"\r" => {
                let mut state = self.state.lock().unwrap();
                state.enters += 1;
                if state.dialog || state.cursor_away || state.open_composer {
                    return Ok(());
                }
                let entry = std::mem::take(&mut state.composer);
                if state.busy {
                    state.queue.push(entry);
                } else {
                    submitted = Some(entry);
                }
            }
            _ if bytes == SEND_NOW_KEY => {
                let mut state = self.state.lock().unwrap();
                state.send_now += 1;
            }
            b"\x01" | b"\x0b" | b"\x15" | b"\x7f" => {
                let mut state = self.state.lock().unwrap();
                state.composer.clear();
                state.other_writes += 1;
            }
            _ => self.state.lock().unwrap().other_writes += 1,
        }
        self.paint();
        if let Some(text) = submitted {
            self.submit_turn(text);
        }
        Ok(())
    }
}

struct FakeAgyTerminal(Arc<FakeAgy>);
impl TerminalBackend for FakeAgyTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        let reader = self.0.output.subscribe();
        if self.0.lag_on_attach.swap(false, Ordering::SeqCst) {
            // Deterministically overrun the reader before the model thread consumes anything.
            for _ in 0..257 {
                self.0.output.send(b"pre-reset output".to_vec()).unwrap();
            }
        }
        nexus_pty::TerminalAttachment {
            reader,
            writer: self.0.clone(),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        self.0.resizes.fetch_add(1, Ordering::SeqCst);
        let repainted = {
            let mut state = self.0.state.lock().unwrap();
            if state.refocus_on_resize && state.hidden_cursor_no_inverse {
                state.hidden_cursor_no_inverse = false;
                true
            } else {
                false
            }
        };
        if repainted {
            self.0.paint();
        }
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some(self.0.size)
    }
}

struct AgyRig {
    fake: Arc<FakeAgy>,
    screen: Arc<ScreenModelBackend>,
    completion: Arc<AntigravityTurnCompletion>,
    harness: Arc<AntigravityNativeHarness>,
    question: Arc<AtomicBool>,
    _keepalive: tokio::sync::broadcast::Receiver<Vec<u8>>,
}

async fn agy_rig(busy: bool, queue: &[&str]) -> AgyRig {
    agy_rig_with_frame(busy, queue, false, false).await
}

async fn agy_rig_with_frame(
    busy: bool,
    queue: &[&str],
    startup_warning: bool,
    lag_on_attach: bool,
) -> AgyRig {
    agy_rig_sized(
        busy,
        queue,
        startup_warning,
        lag_on_attach,
        (AGY_TEST_COLS as u16, 38),
        None,
    )
    .await
}

async fn agy_rig_sized(
    busy: bool,
    queue: &[&str],
    startup_warning: bool,
    lag_on_attach: bool,
    size: (u16, u16),
    scroll_cap_rows: Option<usize>,
) -> AgyRig {
    let (output, keepalive) = tokio::sync::broadcast::channel(256);
    let fake = Arc::new(FakeAgy {
        output,
        state: Mutex::new(AgyState {
            busy,
            startup_warning,
            queue: queue.iter().map(|entry| entry.to_string()).collect(),
            scroll_cap_rows,
            ..Default::default()
        }),
        completion: OnceLock::new(),
        offset: AtomicU64::new(0),
        lag_on_attach: AtomicBool::new(lag_on_attach),
        resizes: AtomicUsize::new(0),
        size,
    });
    let screen = ScreenModelBackend::wrap_with_witness(
        Arc::new(FakeAgyTerminal(fake.clone())),
        nexus_pty::RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );
    if lag_on_attach {
        wait_until(|| fake.resizes.load(Ordering::SeqCst) >= 1).await;
    } else {
        fake.paint();
        let footer = if startup_warning {
            "Gemini 4 Neon"
        } else {
            "? for shortcuts"
        };
        wait_until(|| screen.contents().contains(footer)).await;
    }
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let _ = fake.completion.set(completion.clone());
    let question = Arc::new(AtomicBool::new(false));
    let probe = question.clone();
    completion.set_question_probe(Arc::new(move || probe.load(Ordering::SeqCst)));
    // As bound in production: agy's queue rows and structured tray state above the composer.
    let queue_screen = screen.clone();
    completion.set_queue_rows_probe(Arc::new(move || {
        let screen = queue_screen.contents_for_input()?;
        Some(
            native_queue_entries(&screen)
                .into_iter()
                .map(|entry| entry.preview)
                .collect(),
        )
    }));
    let tray_screen = screen.clone();
    completion.set_queue_screen_probe(Arc::new(move || {
        let screen = tray_screen.contents_for_input()?;
        Some(native_queue_screen_state(&screen))
    }));
    if busy {
        // A human turn is running in agy.
        completion.observe_hooks(
            &[pre_invocation(
                "an earlier human prompt",
                0,
                fake.next_offset(),
            )],
            None,
            true,
        );
    }
    let input: Arc<dyn HarnessInput> = Arc::new(AntigravityRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: screen.clone(),
        completion: completion.clone(),
    });
    let harness = Arc::new(AntigravityNativeHarness {
        model_choice: Default::default(),
        input,
        completion: completion.clone(),
        terminal: Some(screen.clone()),
    });
    AgyRig {
        fake,
        screen,
        completion,
        harness,
        question,
        _keepalive: keepalive,
    }
}

fn bus_context() -> nexus_pty::bus_paste::BusTurnContext {
    nexus_pty::bus_paste::BusTurnContext::new(
        SessionId("s_agy".into()),
        vec![nexus_contracts::MessageId("m_agy".into())],
        None,
    )
}

async fn wait_until(mut check: impl FnMut() -> bool) {
    for _ in 0..400 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition never held");
}

fn wrapped_batch() -> String {
    format!(
        "<nexus-batch source=\"bus\">\n<nexus id=\"m_t544\">{}\n{}\n</nexus>\n</nexus-batch>",
        "payload ".repeat(21),
        (1..=12)
            .map(|row| format!("message line {row}"))
            .collect::<Vec<_>>()
            .join("\n")
    )
}

#[tokio::test]
async fn antigravity_requires_both_borders_for_wrapped_batch() {
    let rig = agy_rig_with_frame(false, &[], true, false).await;
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.open_composer = true;
        state.omit_border_on_paste = true;
    }
    rig.fake.paint();
    wait_until(|| !rig.screen.contents().contains("Gemini 4 Neon")).await;
    let observer = Arc::new(CountAcceptance::default());
    let send = tokio::spawn({
        let harness = rig.harness.clone();
        let observer = observer.clone();
        async move {
            harness
                .send_bus_turn_observed(&wrapped_batch(), observer, &bus_context())
                .await
        }
    });
    let writes = || {
        rig.fake
            .snapshot(|s| (s.pastes.len(), s.enters, s.other_writes))
    };
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(writes(), (0, 0, 0));
    assert!(!send.is_finished());

    rig.fake.state.lock().unwrap().open_composer = false;
    rig.fake.paint();
    wait_until(|| rig.screen.contents().contains("message line 12")).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(writes(), (1, 0, 0));
    assert!(!send.is_finished());

    rig.fake.state.lock().unwrap().open_composer = false;
    rig.fake.paint();
    tokio::time::timeout(Duration::from_secs(5), send)
        .await
        .unwrap()
        .unwrap()
        .expect("the warning and closed wrapped composer permit submission");
    assert_eq!(writes(), (1, 1, 0));
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn antigravity_warning_with_real_dialog_holds_until_dialog_closes() {
    let rig = agy_rig_with_frame(false, &[], true, false).await;
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.dialog_on_paste = true;
        state.omit_border_on_paste = true;
    }
    let observer = Arc::new(CountAcceptance::default());
    let send = tokio::spawn({
        let harness = rig.harness.clone();
        let observer = observer.clone();
        async move {
            harness
                .send_bus_turn_observed(&wrapped_batch(), observer, &bus_context())
                .await
        }
    });
    wait_until(|| rig.screen.contents().contains(DIALOG)).await;
    assert!(TuiSubmitStrategy::Antigravity
        .blocking_dialog(&rig.screen.contents())
        .is_some());
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 0));
    assert!(!send.is_finished());

    {
        let mut state = rig.fake.state.lock().unwrap();
        state.dialog = false;
        state.open_composer = false;
    }
    rig.fake.paint();
    tokio::time::timeout(Duration::from_secs(5), send)
        .await
        .unwrap()
        .unwrap()
        .expect("deliver the held paste");
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn antigravity_requires_composer_focus_before_paste_and_enter() {
    let rig = agy_rig_with_frame(false, &[], true, false).await;
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.cursor_away = true;
        state.move_cursor_on_paste = true;
    }
    rig.fake.paint();
    wait_until(|| {
        rig.screen
            .paste_view(TuiSubmitStrategy::Antigravity)
            .cursor_col
            == 0
    })
    .await;
    let observer = Arc::new(CountAcceptance::default());
    let send = tokio::spawn({
        let harness = rig.harness.clone();
        async move {
            harness
                .send_bus_turn_observed("cursor returns", observer, &bus_context())
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (0, 0));

    rig.fake.state.lock().unwrap().cursor_away = false;
    rig.fake.paint();
    wait_until(|| rig.fake.snapshot(|s| !s.pastes.is_empty())).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 0));

    rig.fake.state.lock().unwrap().cursor_away = false;
    rig.fake.paint();
    tokio::time::timeout(Duration::from_secs(5), send)
        .await
        .unwrap()
        .unwrap()
        .expect("deliver once the composer owns input again");
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
}

#[tokio::test]
async fn antigravity_waits_for_repaint_after_output_lag() {
    let rig = agy_rig_with_frame(false, &[], true, true).await;
    assert!(rig.screen.snapshot().is_none());
    assert!(!rig.screen.input_screen_available());
    let observer = Arc::new(CountAcceptance::default());
    let held = rig
        .harness
        .send_bus_turn_observed("after repaint", observer.clone(), &bus_context())
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&held).is_some(),
        "{held}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (0, 0));

    let assert_unavailable = || {
        assert!(rig.screen.snapshot().is_none());
        assert!(!rig.screen.input_screen_available());
        assert!(!rig
            .screen
            .composer_has_focus(TuiSubmitStrategy::Antigravity));
        assert!(rig
            .screen
            .draft_panes_for(TuiSubmitStrategy::Antigravity)
            .0
            .is_empty());
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.pastes.len(), s.enters, s.other_writes)),
            (0, 0, 0)
        );
    };
    // Phase 1 has requested only the nudge width (119 cols). A delayed pre-nudge 120-col full
    // synced frame wraps on the 119-col parser and must neither restore trust nor advance Phase 1.
    let stale_same_size = format!(
        "\x1b[2J\x1b[3J\x1b[H\x1b[?2026h{}\x1b[?2026l",
        rig.fake.frame(AGY_TEST_COLS)
    );
    rig.fake.output.send(stale_same_size.into_bytes()).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_unavailable();
    assert_eq!(rig.fake.resizes.load(Ordering::SeqCst), 1);

    // Phase 1 positive: agy responds to SIGWINCH(119) with a 119-col synced frame, advancing to
    // Phase 2 which restores the target 120-col width.
    let nudge_frame = format!(
        "\x1b[?2026h{}\x1b[?2026l",
        rig.fake.frame(AGY_TEST_COLS - 1)
    );
    rig.fake.output.send(nudge_frame.into_bytes()).unwrap();
    wait_until(|| rig.fake.resizes.load(Ordering::SeqCst) >= 2).await;
    assert_unavailable();

    // Phase 2 negatives: a footer-only synced update without full-screen clear, and a
    // differential closed-composer repaint without clear/BSU-ESU, must stay unavailable.
    rig.fake
        .output
        .send(b"\x1b[?2026h\x1b[Jfooter only\x1b[?2026l".to_vec())
        .unwrap();
    let border = "─".repeat(AGY_TEST_COLS);
    rig.fake
        .output
        .send(format!("\x1b[1;1H{border}\r\n> \r\n{border}\x1b[2;3H").into_bytes())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_unavailable();

    // Phase 2 split positive matching real agy 1.5.20: standalone CSI 2 J CSI 3 J CSI H,
    // then BSU ?2026h + split full-screen 120-col repaint + ESU ?2026l.
    let repaint = rig.fake.frame(AGY_TEST_COLS);
    let body = repaint.strip_prefix("\x1b[2J\x1b[H").unwrap();
    let (opening, closing) = body.split_once("> \r\n").unwrap();
    rig.fake
        .output
        .send(b"\x1b[2J\x1b[3J\x1b[H".to_vec())
        .unwrap();
    rig.fake
        .output
        .send(format!("\x1b[?2026h{opening}> \r\n").into_bytes())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_unavailable();
    rig.fake.output.send(closing.as_bytes().to_vec()).unwrap();
    assert_unavailable();
    rig.fake.output.send(b"\x1b[?2026l".to_vec()).unwrap();
    wait_until(|| rig.screen.input_screen_available()).await;
    assert!(rig.screen.contents().contains("Gemini 4 Neon"));
    assert_eq!(
        rig.screen.snapshot().map(|snapshot| snapshot.cols),
        Some(120)
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        rig.harness
            .send_bus_turn_observed("after repaint", observer.clone(), &bus_context()),
    )
    .await
    .unwrap()
    .expect("deliver after the post-reset repaint");
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn antigravity_tall_inline_paste_submits_at_80x24_and_125x64() {
    // 80x24: scrolled inline paste shows `> ↑ 22 more lines` 15 non-empty lines from bottom.
    let rig_80 = agy_rig_sized(false, &[], false, false, (80, 24), Some(13)).await;
    let eighty_batch = format!(
        "<nexus-batch source=\"bus\">\n{}\n</nexus-batch>",
        (1..=32)
            .map(|n| format!("line {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let observer_80 = Arc::new(CountAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(5),
        rig_80
            .harness
            .send_bus_turn_observed(&eighty_batch, observer_80.clone(), &bus_context()),
    )
    .await
    .expect("80x24 scrolled closed composer submits past 12 tail lines")
    .expect("delivered");
    assert_eq!(
        rig_80
            .fake
            .snapshot(|s| (s.pastes.len(), s.enters, s.other_writes)),
        (1, 1, 0)
    );
    assert_eq!(observer_80.count.load(Ordering::SeqCst), 1);

    // 125x64: tall inline paste pushes `>` 22 non-empty lines from bottom inside a closed box.
    let rig_125 = agy_rig_sized(false, &[], false, false, (125, 64), None).await;
    let large_batch = format!(
        "<nexus-batch source=\"bus\">\n{}\n</nexus-batch>",
        (1..=18)
            .map(|n| format!("line {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let observer_125 = Arc::new(CountAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(5),
        rig_125
            .harness
            .send_bus_turn_observed(&large_batch, observer_125.clone(), &bus_context()),
    )
    .await
    .expect("125x64 tall closed composer submits past 12 tail lines")
    .expect("delivered");
    assert_eq!(
        rig_125
            .fake
            .snapshot(|s| (s.pastes.len(), s.enters, s.other_writes)),
        (1, 1, 0)
    );
    assert_eq!(observer_125.count.load(Ordering::SeqCst), 1);
}

#[test]
fn antigravity_unclosed_tall_and_scrollback_prompts_are_not_rendered() {
    // Unclosed tall composer (>12 non-empty lines below `>`, missing closing border) must not
    // pass `prompt_rendered` or read as live composer ink.
    let unclosed_tall = format!(
        "{RULE}\n> ↑ 22 more lines\n{}\nauto · Gemini 4 Neon",
        (1..=13)
            .map(|n| format!("  body line {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(!TuiSubmitStrategy::Antigravity.prompt_rendered(&unclosed_tall));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&unclosed_tall, &unclosed_tall),
        nexus_pty::ComposerInk::Hidden
    );

    // An old unclosed `────\n> ...` buried 15+ non-empty lines up in scrollback (for example
    // above a sign-in screen) must not falsely look like a live prompt.
    let scrollback = format!(
        "{RULE}\n> old prompt\n{}\nPlease sign in at accounts.google.com",
        (1..=15)
            .map(|n| format!("output line {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(!TuiSubmitStrategy::Antigravity.prompt_rendered(&scrollback));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.composer_ink(&scrollback, &scrollback),
        nexus_pty::ComposerInk::Hidden
    );
    assert!(TuiSubmitStrategy::Antigravity
        .detect_operator_action(&scrollback)
        .is_some());
}
#[tokio::test]
async fn agy_idle_bus_settles_at_pre_invocation_not_turn_completion() {
    let rig = agy_rig(false, &[]).await;
    let observer = Arc::new(CountAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(5),
        rig.harness
            .send_bus_turn_observed("hello agy", observer.clone(), &bus_context()),
    )
    .await
    .expect("settles without waiting for Stop(fullyIdle)")
    .expect("delivered");
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    // The turn agy opened for it is still running: no Stop was ever observed.
    assert!(rig.completion.has_open_turn());
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
}

#[tokio::test]
async fn agy_busy_bus_queues_natively_then_settles_on_the_drained_invocation() {
    let rig = agy_rig(true, &[]).await;
        assert!(rig.completion.has_open_turn());
        let observer = Arc::new(CountAcceptance::default());
        let send = tokio::spawn({
            let harness = rig.harness.clone();
            let observer = observer.clone();
            async move {
                harness
                    .send_bus_turn_observed("queued for agy", observer, &bus_context())
                    .await
            }
        });
        // No "native turn is already open" refusal: the paste goes into agy's own queue.
        wait_until(|| rig.fake.snapshot(|s| s.queue.len()) == 1).await;
        assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!send.is_finished(), "queued is not delivered");
        assert_eq!(observer.count.load(Ordering::SeqCst), 0);
        rig.fake.drain_one(3).await;
        tokio::time::timeout(Duration::from_secs(3), send)
            .await
            .unwrap()
            .unwrap()
            .expect("a queued bus message is never failed");
        assert_eq!(observer.count.load(Ordering::SeqCst), 1);
        assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
}

#[tokio::test]
async fn agy_busy_lens_prompt_is_native_queued_then_delivered() {
    let rig = agy_rig(true, &[]).await;
    let observer = Arc::new(CountAcceptance::default());
    let admission = rig
        .harness
        .admit_operator_prompt("lens prompt while busy", observer.clone())
        .await
        .expect("admitted");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    // The retained receipt still settles it when agy drains the queue.
    rig.fake.drain_one(2).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    assert!(!rig.completion.native_queue_is_full());
}

#[tokio::test]
async fn agy_reports_a_unique_lens_queue_prefix_and_delivers_by_id() {
    use nexus_contracts::OperatorPromptAdmission;

    let rig = agy_rig(true, &[]).await;
    let prompt = "Review the composer delivery flow and write down the findings.\n\
                  Include details on the pending registrations and queue state.";
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.admit_operator_prompt(prompt, observer.clone()),
    )
    .await
    .expect("the queue preview reports promptly")
    .expect("the input was admitted");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    let entries = native_queue_entries(&rig.screen.contents());
    assert!(entries[0].truncated);
    assert_eq!(entries[0].preview, prompt.lines().next().unwrap());
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);

    // PreInvocation alone (without transcript.jsonl USER_INPUT) never confirms delivery.
    rig.completion.observe_hooks(
        &[pre_invocation(prompt, 2, rig.fake.next_offset())],
        None,
        true,
    );
    rig.completion.accept_drained_inputs().await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    rig.fake.drain_one(3).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn agy_shared_lens_queue_prefix_stays_written_and_delivers_by_id() {
    use nexus_contracts::OperatorPromptAdmission;

    let rig = agy_rig(true, &[]).await;
    let leading = "Review the composer delivery flow and write down the findings.";
    let first = format!("{leading}\nInclude details on the pending registrations and queue state.");
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.admit_operator_prompt(&first, observer.clone()),
    )
    .await
    .expect("the first queue preview reports promptly")
    .expect("the first input was admitted");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);

    let second = format!("{leading}\nThen propose an alternative.");
    let attempt = crate::daemon::input_priority::OperatorAttempt {
        deadline: Instant::now() + Duration::from_secs(2),
        requeue: Arc::new(|| Duration::ZERO),
    };
    let admission = crate::daemon::input_priority::with_operator_attempt(
        attempt,
        rig.harness.admit_operator_prompt(&second, observer.clone()),
    )
    .await
    .expect("the second input was written");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(rig.fake.snapshot(|s| s.queue.len()), 2);

    rig.completion.observe_hooks(
        &[pre_invocation(&first, 2, rig.fake.next_offset())],
        None,
        true,
    );
    rig.completion.accept_drained_inputs().await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    rig.fake.drain_one(3).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    rig.fake.drain_one(4).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn agy_collapsed_queue_placeholder_cannot_confirm_a_tagged_paste() {
    use super::super::headed_delivery::{
        deliver_headed_prompt, DeliveryEvidence, DeliveryTarget, DeliveryTiming,
    };

    let rig = agy_rig(true, &[]).await;
    rig.fake.state.lock().unwrap().collapse = true;
    let bus = "<nexus id=\"m_agy_hidden\">a queued prompt\nline 2\nline 3\nline 4</nexus>";
    let observer = Arc::new(CountAcceptance::default());
    let accepted = rig
        .completion
        .register_bus_accepted_input(bus, observer.clone());
    let receipt = accepted.receipt_probe();
    let receipt_kind = nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(bus);
    let probe = rig
        .harness
        .delivery_probe(receipt, bus, receipt_kind.clone());
    let error = deliver_headed_prompt(
        &DeliveryTarget {
            input: rig.harness.input.as_ref(),
            terminal: &rig.screen,
            owner: rig.completion.as_ref(),
            strategy: TuiSubmitStrategy::Antigravity,
            append_trailing_newline: false,
            label: "fixture",
            yields_to_operator: true,
        },
        bus,
        &DeliveryEvidence {
            accepted: &|| probe(),
            native_queue: false,
            receipt_kind,
        },
        DeliveryTiming {
            prompt_ready: Duration::from_secs(1),
            poll: Duration::from_millis(20),
            paste_settle: Duration::from_millis(20),
            paste_visible: Duration::from_millis(800),
            enter_retry: Duration::from_millis(150),
            receipt_wait: Duration::from_millis(600),
            restore_empty: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn agy_unchanged_prompt_on_a_later_invocation_is_not_a_receipt() {
    let rig = agy_rig(false, &[]).await;
    let start = rig.fake.next_offset();
    rig.completion
        .observe_hooks(&[pre_invocation("same words", 0, start)], None, true);
    let observer = Arc::new(CountAcceptance::default());
    let registration = rig
        .completion
        .register_accepted_input("same words", observer.clone());
    let probe = registration.receipt_probe();
    // agy's next tool-loop invocation repeats the running turn's prompt: not our input.
    rig.completion.observe_hooks(
        &[pre_invocation("same words", 1, rig.fake.next_offset())],
        None,
        true,
    );
    rig.completion.accept_drained_inputs().await;
    assert!(!probe());
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn agy_transcript_user_input_is_a_receipt_and_absorbs_the_late_hook() {
    let rig = agy_rig(false, &[]).await;
    let observer = Arc::new(CountAcceptance::default());
    let registration = rig
        .completion
        .register_accepted_input("from the transcript", observer.clone());
    let probe = registration.receipt_probe();
    rig.completion
        .observe_transcript_user_inputs(&["from the transcript".to_string()]);
    assert!(probe());
    rig.completion.accept_drained_inputs().await;
    registration
        .wait_accepted(Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
    drop(registration);
    // The same submit's hook arrives later: absorbed (no second echo), never re-accepted.
    let record = pre_invocation("from the transcript", 0, rig.fake.next_offset());
    rig.completion
        .observe_hooks(std::slice::from_ref(&record), None, true);
    assert!(rig.completion.accept_native_user_input(&record).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn agy_send_now_presses_alt_m_only_while_agy_offers_it() {
    let rig = agy_rig(true, &[]).await;
    assert_eq!(rig.harness.send_queued_now().await, Ok(false));
    assert_eq!(rig.fake.snapshot(|s| (s.send_now, s.other_writes)), (0, 0));
    let rig = agy_rig(true, &["first queued", "second queued"]).await;
    let screen = rig.screen.contents();
    assert!(send_now_available(&screen), "{screen}");
    assert_eq!(native_queue_entries(&screen).len(), 2);
    assert_eq!(rig.harness.send_queued_now().await, Ok(true));
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 1);
}

async fn agy_stop_rig() -> (AgyRig, Arc<CountAcceptance>) {
    let rig = agy_rig(true, &["owned queued agy input"]).await;
    prepare_agy_stop_rig(rig)
}

fn prepare_agy_stop_rig(rig: AgyRig) -> (AgyRig, Arc<CountAcceptance>) {
    let screen = rig.screen.clone();
    rig.completion.set_stop_queue_probe(Arc::new(move || {
        super::super::antigravity_stop_queue_row(&screen)
    }));
    let observer = Arc::new(CountAcceptance::default());
    let pending = rig
        .completion
        .register_accepted_input("owned queued agy input", observer.clone());
    let keys = rig.screen.key_input_probe();
    let mark = keys();
    rig.completion
        .hold_receipts_until_enter("owned queued agy input", Arc::new(move || keys() != mark));
    rig.completion
        .release_receipts_after_enter("owned queued agy input");
    assert!(pending.retain_after_queue_admission());
    (rig, observer)
}

#[tokio::test]
async fn agy_stop_waits_across_absent_and_incoherent_redraw_until_exact_composer() {
    for incoherent in [false, true] {
        let mut rig = agy_rig(true, &["owned queued agy input"]).await;
        let epoch_control = if incoherent {
            let (screen, epoch, tx) = super::delivery::epoch_screen(
                rig.fake.clone(),
                rig.fake.frame(AGY_TEST_COLS).into_bytes(),
            );
            wait_until(|| screen.input_screen_available()).await;
            rig.screen = screen.clone();
            rig.harness = Arc::new(AntigravityNativeHarness {
                model_choice: Default::default(),
                input: Arc::new(AntigravityRawPtyInput {
                    input: Arc::new(LivenessProbeInput { alive: true }),
                    terminal: screen.clone(),
                    completion: rig.completion.clone(),
                }),
                completion: rig.completion.clone(),
                terminal: Some(screen),
            });
            Some((epoch, tx))
        } else {
            None
        };
        let (rig, observer) = prepare_agy_stop_rig(rig);
        let offered = super::super::antigravity_stop_queue_row(&rig.screen).unwrap();
        rig.fake.state.lock().unwrap().hide_composer_on_escape = !incoherent;
        rig.harness.stop_active_turn().await.unwrap();
        if let Some((epoch, _)) = &epoch_control {
            epoch.require_epoch(2);
        }
        {
            let mut state = rig.fake.state.lock().unwrap();
            state.queue.clear();
            state.composer = "owned queued agy input".into();
            state.busy = false;
            state.defer_submit_echo = true;
        }
        wait_until(|| {
            super::super::antigravity_stop_queue_view(
                &rig.screen,
                "owned queued agy input",
                &offered,
            ) == super::super::StopQueueView::WaitForRedraw
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.enters, s.pastes.len(), s.send_now)),
            (0, 0, 0)
        );
        rig.completion
            .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.enters, s.pastes.len(), s.send_now)),
            (0, 0, 0),
            "native Stop does not authorize a key on an incoherent or missing composer"
        );
        // Keep the epoch transport connected through the continuation assertions.
        if let Some((_, tx)) = &epoch_control {
            tx.send(nexus_pty::LosslessChunk::Seed {
                epoch: 2,
                cols: 120,
                rows: 38,
                bytes: rig.fake.frame(AGY_TEST_COLS).into_bytes(),
            })
            .await
            .unwrap();
        } else {
            rig.fake.state.lock().unwrap().hide_composer = false;
            rig.fake.paint();
        }
        wait_until(|| observer.count.load(Ordering::SeqCst) == 1).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.enters, s.pastes.len(), s.send_now)),
            (1, 0, 0)
        );
        drop(epoch_control);
    }
}

#[tokio::test]
async fn agy_stop_never_reacquires_text_after_explicit_edit_or_dialog() {
    for dialog in [false, true] {
        let (rig, observer) = agy_stop_rig().await;
        let offered = super::super::antigravity_stop_queue_row(&rig.screen).unwrap();
        rig.harness.stop_active_turn().await.unwrap();
        {
            let mut state = rig.fake.state.lock().unwrap();
            state.queue.clear();
            state.composer = if dialog {
                "owned queued agy input"
            } else {
                "changed operator draft"
            }
            .into();
            state.dialog = dialog;
        }
        rig.fake.paint();
        wait_until(|| {
            super::super::antigravity_stop_queue_view(
                &rig.screen,
                "owned queued agy input",
                &offered,
            ) == super::super::StopQueueView::Refuse
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        {
            let mut state = rig.fake.state.lock().unwrap();
            state.dialog = false;
            state.composer = "owned queued agy input".into();
            state.busy = false;
            state.defer_submit_echo = true;
        }
        rig.fake.paint();
        rig.completion
            .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.enters, s.pastes.len(), s.send_now)),
            (0, 0, 0)
        );
        assert_eq!(observer.count.load(Ordering::SeqCst), 0);
        rig.completion.invalidate();
    }
}

#[tokio::test]
async fn agy_stop_waits_for_native_terminal_then_uses_owned_offered_alt_m_once() {
    let (rig, observer) = agy_stop_rig().await;
    tokio::time::timeout(Duration::from_secs(1), rig.harness.stop_active_turn())
        .await
        .expect("Stop acknowledgement precedes native terminal proof")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.enters, s.send_now, s.pastes.len())),
        (0, 0, 0)
    );
    rig.completion
        .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
    wait_until(|| rig.fake.snapshot(|s| s.send_now) == 1).await;
    assert_eq!(rig.fake.snapshot(|s| (s.enters, s.pastes.len())), (0, 0));
    // The key is not a receipt. agy's own later input fact credits the original observer.
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    rig.fake.drain_one(0).await;
    wait_until(|| observer.count.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.enters, s.send_now, s.pastes.len())),
        (0, 1, 0)
    );
}

#[tokio::test]
async fn agy_stop_truncated_multiline_queue_reuses_native_admission_without_repaste() {
    let rig = agy_rig(true, &[]).await;
    let screen = rig.screen.clone();
    rig.completion.set_stop_queue_probe(Arc::new(move || {
        super::super::antigravity_stop_queue_row(&screen)
    }));
    let observer = Arc::new(CountAcceptance::default());
    let text =
        "this first line uniquely identifies an owned queued agy input\nsecond line\nthird line";
    assert_eq!(
        rig.harness
            .admit_operator_prompt(text, observer.clone())
            .await
            .unwrap(),
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert!(
        super::super::antigravity_stop_queue_row(&rig.screen)
            .unwrap()
            .truncated
    );
    assert_eq!(rig.fake.snapshot(|s| (s.enters, s.pastes.len())), (1, 1));
    rig.harness.stop_active_turn().await.unwrap();
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 0);
    rig.completion
        .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
    wait_until(|| rig.fake.snapshot(|s| s.send_now) == 1).await;
    assert_eq!(rig.fake.snapshot(|s| (s.enters, s.pastes.len())), (1, 1));
    rig.fake.drain_one(0).await;
    wait_until(|| observer.count.load(Ordering::SeqCst) == 1).await;
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 1);
}

#[tokio::test]
async fn agy_stop_exact_returned_composer_waits_for_native_stop_then_submits_once() {
    let (rig, observer) = agy_stop_rig().await;
    let offered = super::super::antigravity_stop_queue_row(&rig.screen).unwrap();
    rig.harness.stop_active_turn().await.unwrap();
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.queue.clear();
        state.composer = "owned queued agy input".into();
        state.busy = false;
        state.defer_submit_echo = true;
    }
    rig.fake.paint();
    wait_until(|| {
        antigravity_stop_queue_key(&rig.screen, "owned queued agy input", &offered)
            == Some(b"\r".as_slice())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.enters, s.send_now, s.pastes.len())),
        (0, 0, 0)
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    rig.completion
        .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
    wait_until(|| observer.count.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.enters, s.send_now, s.pastes.len())),
        (1, 0, 0)
    );
    assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
}

#[tokio::test]
async fn agy_stop_never_guesses_enter_or_releases_changed_queue() {
    for scenario in [
        "selfdrain",
        "draft",
        "placeholder",
        "unreadable",
        "viewer",
        "question",
        "permission",
        "replacement",
        "successor",
        "foreign",
        "truncated",
        "duplicate",
        "prior-edit",
    ] {
        let (rig, observer) = agy_stop_rig().await;
        if scenario == "truncated" {
            rig.fake.state.lock().unwrap().queue[0].push_str("...");
            rig.fake.paint();
            wait_until(|| {
                super::super::antigravity_stop_queue_row(&rig.screen)
                    .is_some_and(|row| row.truncated)
            })
            .await;
        } else if scenario == "duplicate" {
            assert!(rig
                .completion
                .register_accepted_input(
                    "owned queued agy input",
                    Arc::new(CountAcceptance::default()),
                )
                .retain_after_queue_admission());
        } else if scenario == "prior-edit" {
            rig.screen.record_key_input();
        }
        rig.harness.stop_active_turn().await.unwrap();
        match scenario {
            "selfdrain" => {
                rig.fake.state.lock().unwrap().queue.clear();
                rig.fake.paint();
            }
            "draft" => {
                rig.fake.state.lock().unwrap().composer = "operator draft".into();
                rig.fake.paint();
            }
            "placeholder" => {
                let mut state = rig.fake.state.lock().unwrap();
                state.queue.clear();
                state.composer = "[Pasted text #1 +3 lines]".into();
                drop(state);
                rig.fake.paint();
            }
            "unreadable" => {
                let mut state = rig.fake.state.lock().unwrap();
                state.queue.clear();
                state.composer = "owned queued agy input\nhidden tail".into();
                state.open_composer = true;
                drop(state);
                rig.fake.paint();
            }
            "viewer" => rig.screen.record_human_input(),
            "question" => rig.question.store(true, Ordering::SeqCst),
            "permission" => {
                rig.fake.state.lock().unwrap().dialog = true;
                rig.fake.paint();
            }
            "replacement" => rig.completion.invalidate(),
            "successor" => rig.completion.observe_hooks(
                &[pre_invocation("successor", 0, rig.fake.next_offset())],
                None,
                true,
            ),
            "foreign" => {
                let foreign = hook(
                    serde_json::json!({"event":"Stop", "payload":{"hookEventName":"Stop", "conversationId":"other-conversation", "fullyIdle":true}}),
                    rig.fake.next_offset(),
                );
                rig.completion.observe_hooks(&[foreign], None, true);
            }
            _ => {}
        }
        if matches!(
            scenario,
            "selfdrain" | "draft" | "placeholder" | "unreadable" | "permission"
        ) {
            wait_until(|| super::super::antigravity_stop_queue_row(&rig.screen).is_none()).await;
        }
        if scenario != "foreign" {
            rig.completion
                .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| (s.enters, s.send_now, s.pastes.len())),
            (0, 0, 0),
            "{scenario}"
        );
        assert_eq!(observer.count.load(Ordering::SeqCst), 0, "{scenario}");
        rig.completion.invalidate();
    }
}

#[tokio::test]
async fn agy_question_hold_writes_nothing() {
    let rig = agy_rig(false, &[]).await;
    rig.question.store(true, Ordering::SeqCst);
    let error = rig
        .harness
        .send_bus_turn_observed("held", Arc::new(CountAcceptance::default()), &bus_context())
        .await
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error)
            .is_some_and(|reason| reason.contains(nexus_pty::WAITING_ON_A_QUESTION)),
        "{error}"
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (0, 0));
    rig.question.store(false, Ordering::SeqCst);
    rig.harness
        .send_bus_turn_observed("held", Arc::new(CountAcceptance::default()), &bus_context())
        .await
        .expect("delivers after the question settles");
}

#[tokio::test]
async fn agy_lens_prompt_takes_the_lane_before_waiting_bus_input() {
    let completion = Arc::new(AntigravityTurnCompletion::default());
    let order = Arc::new(Mutex::new(Vec::new()));
    let held = completion.lock_input().await;
    let bus = tokio::spawn({
        let (completion, order) = (completion.clone(), order.clone());
        async move {
            let _lane = completion.lock_bus_input().await;
            order.lock().unwrap().push("bus");
        }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let operator = tokio::spawn({
        let (completion, order) = (completion.clone(), order.clone());
        async move {
            let _lane = completion.lock_operator_input().await;
            order.lock().unwrap().push("operator");
        }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(held);
    operator.await.unwrap();
    bus.await.unwrap();
    assert_eq!(*order.lock().unwrap(), vec!["operator", "bus"]);
}

#[tokio::test]
async fn agy_retained_queue_receipts_are_bounded_before_writing() {
    // The cap counts while agy shows its queue.
    let rig = agy_rig(true, &["queued by agy"]).await;
    for index in 0..crate::daemon::antigravity_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        rig.completion
            .register_accepted_input(
                format!("queued {index}"),
                Arc::new(CountAcceptance::default()),
            )
            .retain_after_queue_admission();
    }
    assert!(rig.completion.native_queue_is_full());
    let error = rig
        .harness
        .admit_operator_prompt("one too many", Arc::new(CountAcceptance::default()))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        crate::daemon::antigravity_native_forwarder::ANTIGRAVITY_NATIVE_QUEUE_FULL
    );
    assert_eq!(rig.fake.snapshot(|s| s.pastes.len()), 0);
}

#[tokio::test]
async fn agy_mux_paste_has_no_stray_trailing_newline() {
    let rig = agy_rig(false, &[]).await;
    rig.harness
        .send_bus_turn_observed(
            "no trailing newline",
            Arc::new(CountAcceptance::default()),
            &bus_context(),
        )
        .await
        .expect("delivered");
    let paste = rig.fake.snapshot(|s| s.pastes[0].clone());
    assert_eq!(paste, b"\x1b[200~no trailing newline\x1b[201~".to_vec());
}

#[tokio::test]
async fn input_lane_counter_starts_clear() {
    // Guard against a leaked operator ticket: a bus lane is immediately available.
    let completion = AntigravityTurnCompletion::default();
    let calls = AtomicUsize::new(0);
    tokio::time::timeout(Duration::from_millis(200), async {
        let _lane = completion.lock_bus_input().await;
        calls.fetch_add(1, Ordering::SeqCst);
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// ---- T-539 round 3: agy parity with the Claude review fixes (findings 4 and 6) ----

fn agy_stop(offset: u64) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    hook(
        serde_json::json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": CONV,
                "fullyIdle": true,
                "lastUserInput": "an earlier human prompt",
            }
        }),
        offset,
    )
}

// A tray entry releases the composer immediately, but is not evidence of model input.
#[tokio::test]
async fn agy_busy_bus_returns_at_the_queue_row_and_settles_on_its_later_receipt() {
    let rig = agy_rig(true, &[]).await;
    let observer = Arc::new(CountAcceptance::default());
    for text in [
        "<nexus id=\"m_first\">first queued</nexus>",
        "<nexus id=\"m_second\">second queued</nexus>",
    ] {
        let admission = tokio::time::timeout(
            Duration::from_secs(5),
            rig.harness
                .submit_bus_prompt_observed(text, observer.clone()),
        )
        .await
        .expect("queued bus input returns at agy's queue row, not at its receipt")
        .expect("admitted");
        assert!(
            matches!(
                admission,
                nexus_contracts::BusPromptAdmission::NativeQueued(_)
            ),
            "the tray must not settle the message"
        );
    }
    // Both were written before either receipt: message two never waited for message one.
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes.len(), s.queue.len())),
        (2, 2)
    );
    assert_eq!(
        observer.count.load(Ordering::SeqCst),
        0,
        "transcript user_input acceptance still waits for agy's native PreInvocation receipt"
    );
    let tray_state = rig.completion.observe_native_queue("s_agy_bus");
    assert_eq!(tray_state.tray_count, 2);
    assert_eq!(tray_state.tray_message_count, 2);
    assert_eq!(tray_state.tray[0].message_ids, vec!["m_first".to_string()]);
    assert_eq!(tray_state.tray[1].message_ids, vec!["m_second".to_string()]);
    rig.fake.drain_one(2).await;
    rig.fake.drain_one(3).await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
    assert_eq!(rig.completion.observe_native_queue("s_agy_bus").tray_count, 0);
    assert!(!rig.completion.native_queue_is_full());
}

// Finding 4 (agy), end to end through dispatch: a bus message queued behind a long agy turn is
// never dead-lettered by the completion timeout; it is delivered on agy's later receipt.
#[tokio::test]
async fn agy_queued_bus_message_outlives_the_completion_timeout() {
    use nexus_contracts::{DispatchPort, Kind, Message, MessageId, ProjectId, Provenance, Scope};
    use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
    use nexus_store::{repos::Messages, Store};

    #[derive(Default)]
    struct Events(Mutex<Vec<nexus_contracts::WsEvent>>);
    #[async_trait]
    impl EventSink for Events {
        async fn emit(&self, event: nexus_contracts::WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let rig = agy_rig(true, &[]).await;
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let transport = Arc::new(PtyTransport::default());
    let session = SessionId("s_agy_queue".into());
    transport.bind(session.clone(), rig.harness.clone());
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: "agy-queue".into(),
        drain_limit: 100,
        preview_chars: 100,
    });
    let completion_timeout = Duration::from_millis(400);
    let task = EventLoop::spawn(
        session.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: transport,
            events: Arc::new(Events::default()),
            project: "agy-queue".into(),
            drain_limit: 100,
            preview_chars: 100,
            completion_timeout,
            provider_limit_default_cooldown: Duration::from_secs(60),
        },
    );
    Messages::new(&store)
        .insert(&Message {
            id: MessageId("m_agy".into()),
            project: ProjectId("agy-queue".into()),
            from: "sender".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "hello busy agy".into(),
            summary: None,
            provenance: Provenance {
                from: "sender".into(),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 0,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    service
        .enqueue(&session, &MessageId("m_agy".into()))
        .await
        .unwrap();
    let state = || {
        let store = store.clone();
        async move {
            let mut rows = store
                .conn
                .query(
                    "SELECT state, attempt_count FROM in_flight WHERE message_id='m_agy'",
                    (),
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().unwrap();
            (row.get::<String>(0).unwrap(), row.get::<i64>(1).unwrap())
        }
    };
    wait_until(|| rig.fake.snapshot(|s| s.queue.len()) == 1).await;
    // Long past the completion timeout, agy still has it queued behind its running turn.
    tokio::time::sleep(completion_timeout * 3).await;
    let (queued_state, attempts) = state().await;
    assert_eq!(
        queued_state, "injecting",
        "tray admission alone must not mark a message delivered"
    );
    assert_eq!(attempts, 1, "never replayed");
    rig.fake.drain_one(4).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while state().await.0 != "delivered" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("delivered on agy's later receipt");
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
    task.abort();
}

// Finding 6 (agy): receipts for inputs no longer in agy's queue expire (outcome unknown, never
// replayed); the cap counts only while a queue row is visible.
#[tokio::test]
async fn agy_retained_receipts_expire_once_the_queue_no_longer_shows_them() {
    use crate::daemon::antigravity_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS;
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    // agy is known idle (round 3: an unknown turn state never orphans a receipt).
    completion.observe_hooks(
        &[hook(
            serde_json::json!({
                "event": "SessionStart",
                "payload": {"hookEventName": "SessionStart", "conversationId": CONV}
            }),
            10,
        )],
        None,
        true,
    );
    assert!(completion.bus_idle());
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
            format!("cleared away {index}"),
            Arc::new(CountAcceptance::default()),
        );
        settlements.push(pending.queued_settlement());
        assert!(pending.retain_after_queue_admission());
    }
    assert!(completion.native_queue_is_full());
    // The operator cleared agy's queue: no queue row, no open turn.
    visible.store(false, Ordering::SeqCst);
    assert!(
        !completion.native_queue_is_full(),
        "the cap counts only a visible queue"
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
async fn agy_retained_receipts_stay_while_queued_or_a_turn_is_open() {
    // A visible queue row keeps it pending.
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(vec!["queued".into()])));
    let pending =
        completion.register_accepted_input("still queued", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    assert!(pending.retain_after_queue_admission());
    assert!(
        tokio::time::timeout(Duration::from_millis(800), settlement)
            .await
            .is_err(),
        "a visibly queued input stays pending"
    );
    // An open turn keeps it pending even with no row painted (agy may be mid-redraw).
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    completion.observe_hooks(&[pre_invocation("a running turn", 0, 100)], None, true);
    assert!(completion.has_open_turn());
    let pending =
        completion.register_accepted_input("held by agy", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    assert!(pending.retain_after_queue_admission());
    let mut settlement = tokio::spawn(settlement);
    assert!(
        tokio::time::timeout(Duration::from_millis(800), &mut settlement)
            .await
            .is_err(),
        "an input agy can still drain into its open turn stays pending"
    );
    // The turn ends with the input gone from agy's queue: orphaned after the grace.
    completion.observe_hooks(&[agy_stop_naming("a running turn", 200)], None, true);
    assert!(!completion.has_open_turn());
    let error = tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("orphaned after the turn ends")
        .unwrap()
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
}

// Finding 6 (agy), on the screen: 16 Lens prompts queued in a busy agy, then the operator clears
// agy's queue. The next Lens prompt is admitted instead of refused forever.
#[tokio::test]
async fn agy_cap_frees_once_the_queue_is_cleared() {
    use crate::daemon::antigravity_native_forwarder::{
        ANTIGRAVITY_NATIVE_QUEUE_FULL, MAX_RETAINED_NATIVE_QUEUE_INPUTS,
    };
    let rig = agy_rig(true, &[]).await;
    for index in 0..MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        let admission = rig
            .harness
            .admit_operator_prompt(
                &format!("lens {index}"),
                Arc::new(CountAcceptance::default()),
            )
            .await
            .expect("admitted");
        assert_eq!(
            admission,
            nexus_contracts::OperatorPromptAdmission::NativeQueued
        );
    }
    let refused = rig
        .harness
        .admit_operator_prompt("one too many", Arc::new(CountAcceptance::default()))
        .await
        .unwrap_err();
    assert_eq!(refused, ANTIGRAVITY_NATIVE_QUEUE_FULL);
    // The operator clears agy's queue; agy finishes its turn.
    rig.fake.state.lock().unwrap().queue.clear();
    rig.fake.paint();
    wait_until(|| native_queue_entries(&rig.screen.contents()).is_empty()).await;
    rig.completion
        .observe_hooks(&[agy_stop(rig.fake.next_offset())], None, true);
    rig.fake.state.lock().unwrap().busy = false;
    rig.fake.paint();
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        rig.harness
            .admit_operator_prompt("after the clear", observer.clone()),
    )
    .await
    .unwrap()
    .expect("the cap no longer refuses once agy shows no queue");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::Submitted
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn agy_human_suffix_credits_id_from_hook_or_transcript() {
    let observer = Arc::new(CountAcceptance::default());
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let pending = completion
        .register_bus_accepted_input("<nexus id=\"m_ours\">agy text</nexus>", observer.clone());
    let foreign = pre_invocation(
        "<nexus id=\"m_foreign\">agy text</nexus> and my note",
        0,
        100,
    );
    completion.observe_hooks(std::slice::from_ref(&foreign), None, true);
    assert!(!completion.accept_native_user_input(&foreign).await);
    assert!(!pending.was_accepted());

    let combined = "<nexus id=\"m_ours\">edited agy text</nexus> and my note";
    let submit = pre_invocation(combined, 0, 200);
    completion.observe_hooks(std::slice::from_ref(&submit), None, true);
    assert!(completion.accept_native_user_input(&submit).await);
    // PreInvocation alone absorbs display without confirming delivery; transcript confirms.
    assert!(!pending.was_accepted());
    completion.credit_transcript_user_inputs(&[combined.into()]);
    completion.accept_drained_inputs().await;
    assert!(pending.was_accepted());

    let transcript = completion.register_bus_accepted_input(
        "<nexus id=\"m_transcript\">agy text</nexus>",
        observer.clone(),
    );
    let mut digest_only = pre_invocation("", 0, 300);
    digest_only.truncated = true;
    digest_only.last_user_input_sha256 = Some(
        nexus_harness_antigravity::native::transcript::prompt_trimmed_sha256(
            "<nexus id=\"m_transcript\">agy text</nexus>",
        ),
    );
    completion.observe_hooks(std::slice::from_ref(&digest_only), None, true);
    assert!(!completion.accept_native_user_input(&digest_only).await);
    completion.credit_transcript_user_inputs(&[
        "<nexus id=\"m_transcript\">rewrapped</nexus> more".into(),
    ]);
    completion.accept_drained_inputs().await;
    assert!(transcript.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

// ---- Round 3: re-review of 8a05a324 (agy) ----

// P1-6: an agy Lens prompt never waits for the input lane past its budget: a bus delivery that
// holds the lane makes it defer unwritten (BusyDeferred, retried), never time out uncertain.
#[tokio::test(start_paused = true)]
async fn agy_lens_prompt_behind_a_held_lane_defers_unwritten() {
    let rig = agy_rig(false, &[]).await;
    let held = rig.completion.lock_input().await;
    let error = tokio::time::timeout(
        Duration::from_secs(60),
        rig.harness
            .admit_operator_prompt("from lens", Arc::new(CountAcceptance::default())),
    )
    .await
    .expect("bounded inside the Lens command budget")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(rig.fake.snapshot(|s| s.pastes.is_empty()));
    drop(held);
}

// P1-8: a late PreInvocation hook absorbs echo display without re-accepting, while
// `accept_drained_inputs` confirms the transcript-credited input exactly once.
#[tokio::test]
async fn agy_hook_accepts_a_transcript_credited_input_not_yet_accepted() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("from the transcript", observer.clone());
    completion.credit_transcript_user_inputs(&["from the transcript".into()]);
    // PreInvocation absorbs the echo display without settling acceptance.
    let record = pre_invocation("from the transcript", 0, 100);
    completion.observe_hooks(std::slice::from_ref(&record), None, true);
    assert!(completion.accept_native_user_input(&record).await);
    assert!(!pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    completion.accept_drained_inputs().await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1, "accepted once");
}

// An agy transcript row at or before the pre-registration EOF fence never credits it,
// while a post-fence append confirms delivery regardless of wall-clock timestamp.
#[tokio::test]
async fn agy_transcript_row_written_before_registration_never_credits() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript_path = tmp.path().join("agy-transcript.jsonl");
    std::fs::write(&transcript_path, vec![b'x'; 100]).unwrap();
    let meta = std::fs::symlink_metadata(&transcript_path).unwrap();
    let fid = nexus_harness_antigravity::native::forwarder::file_identity(&meta);
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.observe_transcript_source(&transcript_path, Some(&fid), meta.len());
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("same words", observer.clone());
    let now = u64::try_from(nexus_common::now()).unwrap();
    completion.credit_transcript_user_input_rows_with_offsets(&[(
        "same words".into(),
        Some(now + 10),
        50,
    )]);
    completion.accept_drained_inputs().await;
    assert!(!pending.was_accepted());
    completion.credit_transcript_user_input_rows_with_offsets(&[(
        "same words".into(),
        Some(now - 5_000),
        150,
    )]);
    completion.accept_drained_inputs().await;
    assert!(pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

// P1-3 (agy): bus queue receipts never take an operator prompt's capacity.
#[tokio::test]
async fn agy_bus_backlog_never_takes_an_operator_prompts_queue_capacity() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(vec!["queued".into()])));
    let observer = Arc::new(CountAcceptance::default());
    for index in 0..crate::daemon::antigravity_native_forwarder::MAX_RETAINED_NATIVE_QUEUE_INPUTS {
        let pending = completion.register_accepted_input(format!("bus {index}"), observer.clone());
        assert!(pending.retain_bus_after_queue_admission());
    }
    assert!(completion.bus_native_queue_is_full());
    assert!(!completion.native_queue_is_full(), "Lens prompts go first");
}

// ---- Round 4: third review of 53376e73 (agy) ----

// N-P1-1: Lens Stop, /compact and send_turn never wait out a delivery that keeps agy's input
// lane: Stop writes Escape without the lane, the others defer for retry.
#[tokio::test]
async fn agy_controls_never_wait_out_a_held_input_lane() {
    let rig = agy_rig(true, &[]).await;
    let held = rig.completion.lock_input().await;
    let mut stop = Box::pin(rig.harness.interrupt_active_turn());
    assert!(futures::poll!(stop.as_mut()).is_pending());
    assert_eq!(
        rig.fake.snapshot(|s| s.other_writes), 1,
        "T937: agy Escape must be written on the first poll despite the held input lane",
    );
    tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .expect("only the post-key safety gap remains")
        .expect("interrupted");
    assert_eq!(rig.fake.snapshot(|s| s.other_writes), 1, "one Escape");
    let error = tokio::time::timeout(Duration::from_secs(2), rig.harness.compact())
        .await
        .expect("bounded")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    let error = tokio::time::timeout(Duration::from_secs(3), rig.harness.send_turn("idle turn"))
        .await
        .expect("bounded")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&error).is_some(),
        "{error}"
    );
    assert!(rig.fake.snapshot(|s| s.pastes.is_empty()));
    drop(held);
}

// N-P1-2: an agy Lens prompt held behind a question after its paste is reported natively
// queued at once and delivered on agy's own receipt once the question settles.
#[tokio::test]
async fn agy_held_lens_prompt_reports_native_queued_and_delivers_on_its_receipt() {
    let rig = agy_rig(false, &[]).await;
    let question = rig.question.clone();
    let fake = rig.fake.clone();
    std::thread::spawn(move || {
        for _ in 0..2_500 {
            if fake.snapshot(|s| !s.pastes.is_empty()) {
                question.store(true, Ordering::SeqCst);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    let observer = Arc::new(CountAcceptance::default());
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness
            .admit_operator_prompt("agy lens prompt", observer.clone()),
    )
    .await
    .expect("reported while held")
    .expect("admitted");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(rig.fake.snapshot(|s| s.enters), 0);
    rig.question.store(false, Ordering::SeqCst);
    wait_until(|| observer.count.load(Ordering::SeqCst) == 1).await;
    assert_eq!(rig.fake.snapshot(|s| (s.pastes.len(), s.enters)), (1, 1));
}

// N-P2-4 (agy): an unknown turn state never leaves a retained queue receipt in limbo.
#[tokio::test]
async fn agy_retained_receipt_resolves_unknown_after_the_unknown_turn_grace() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    let pending = completion
        .register_accepted_input("gone from the queue", Arc::new(CountAcceptance::default()));
    let settlement = pending.queued_settlement();
    assert!(pending.retain_bus_after_queue_admission());
    let error = tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .expect("resolved after the grace")
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_delivery_uncertain(&error).is_some(),
        "{error}"
    );
}

// ---- Round 4: agy merges queued inputs (live on agy 1.5.19) ----

/// Two bus envelopes, as dispatch renders them for one agy session.
fn live_envelope(id: &str, tag: &str) -> String {
    format!(
        "<nexus-batch dms=\"1\" thread=\"0\" total=\"1\" receiver=\"s_agy\">\n  <nexus from=\"operator\" \
         kind=\"agent\" scope=\"dm\" id=\"{id}\" target=\"dm:s_agy\" receiver=\"s_agy\">This is an \
         isolated delivery test. Reply only FIXTURE_OK {tag}</nexus>\n</nexus-batch>"
    )
}

fn agy_stop_not_idle(
    text: &str,
    offset: u64,
) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    hook(
        serde_json::json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": CONV,
                "fullyIdle": false,
                "lastUserInput": text,
            }
        }),
        offset,
    )
}

/// The live hook order: a busy human turn ends not fully idle, then agy's next turn starts with
/// both queued bus inputs merged into one prompt.
fn merged_after_busy_turn(
    completion: &AntigravityTurnCompletion,
    merged: &str,
) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    completion.observe_hooks(
        &[pre_invocation("an earlier human prompt", 0, 100)],
        None,
        true,
    );
    completion.observe_hooks(
        &[
            pre_invocation("an earlier human prompt", 1, 200),
            agy_stop_not_idle("an earlier human prompt", 300),
        ],
        None,
        true,
    );
    let record = pre_invocation(merged, 0, 400);
    completion.observe_hooks(std::slice::from_ref(&record), None, true);
    record
}

// Merged hook: one PreInvocation whose prompt is envelope 1 + "\n" + envelope 2 is the record
// of both queued inputs, each delivered exactly once; agy's later fully-idle Stop clears the
// overlap so the agent is known idle again.
#[tokio::test]
async fn agy_merged_queued_inputs_are_each_delivered_by_the_merged_submit() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let (one, two) = (live_envelope("m_1", "ONE"), live_envelope("m_2", "TWO"));
    let observer = Arc::new(CountAcceptance::default());
    let first = completion.register_bus_accepted_input(one.clone(), observer.clone());
    let first_settled = first.queued_settlement();
    assert!(first.retain_bus_after_queue_admission());
    let second = completion.register_bus_accepted_input(two.clone(), observer.clone());
    let second_settled = second.queued_settlement();
    assert!(second.retain_bus_after_queue_admission());
    let merged = format!("{one}\n{two}");
    let record = merged_after_busy_turn(&completion, &merged);
    assert!(completion.accept_native_user_input(&record).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    completion.credit_transcript_user_inputs(&[merged]);
    completion.accept_drained_inputs().await;
    assert_eq!(
        observer.count.load(Ordering::SeqCst),
        2,
        "each exactly once"
    );
    for settled in [first_settled, second_settled] {
        tokio::time::timeout(Duration::from_secs(2), settled)
            .await
            .expect("settles")
            .expect("delivered");
    }
    // The merged turn started while the busy one had not stopped fully idle: an overlap. agy's
    // fully-idle Stop ends it (no turn open, nothing settled by it), so the next turn is tracked
    // cleanly again instead of the session staying ambiguous forever.
    let mut stop = agy_stop(500);
    stop.last_user_input = Some(format!("{one}\n{two}"));
    completion.observe_hooks(std::slice::from_ref(&stop), None, true);
    assert!(
        !completion.has_open_turn(),
        "a fully-idle Stop ends the overlap"
    );
    let next = completion.register_accepted_input("the next prompt", observer.clone());
    let start = pre_invocation("the next prompt", 0, 600);
    completion.observe_hooks(std::slice::from_ref(&start), None, true);
    assert!(completion.accept_native_user_input(&start).await);
    assert!(!next.was_accepted());
    completion.credit_transcript_user_inputs(&["the next prompt".into()]);
    completion.accept_drained_inputs().await;
    completion.observe_hooks(&[agy_stop_naming("the next prompt", 700)], None, true);
    assert!(completion.bus_idle(), "known idle again after a clean turn");
    assert!(next.was_accepted());
}

// Merged transcript row (a truncated or digest-only hook cannot name the texts): the same
// whole-text segment credit, each once.
#[tokio::test]
async fn agy_merged_transcript_row_credits_each_queued_input() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let (one, two) = (live_envelope("m_1", "ONE"), live_envelope("m_2", "TWO"));
    let observer = Arc::new(CountAcceptance::default());
    let first = completion.register_bus_accepted_input(one.clone(), observer.clone());
    assert!(first.retain_bus_after_queue_admission());
    let second = completion.register_bus_accepted_input(two.clone(), observer.clone());
    assert!(second.retain_bus_after_queue_admission());
    completion.credit_transcript_user_inputs(&[format!("{one}\n{two}")]);
    completion.accept_drained_inputs().await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn agy_truncated_or_foreign_id_never_confirms_delivery() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending =
        completion.register_bus_accepted_input(live_envelope("m_ours", "same"), observer.clone());
    let foreign = merged_after_busy_turn(&completion, &live_envelope("m_ours_suffix", "same"));
    assert!(!completion.accept_native_user_input(&foreign).await);
    completion.credit_transcript_user_inputs(&["<nexus id=\"m_our".into()]);
    completion.accept_drained_inputs().await;
    assert!(!pending.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
}

// ---- Round 5: fourth review of 785233d9 ----

/// agy's fully-idle Stop naming the input of the turn it ends.
fn agy_stop_naming(
    text: &str,
    offset: u64,
) -> nexus_harness_antigravity::native::transcript::AntigravityHookRecord {
    hook(
        serde_json::json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": CONV,
                "fullyIdle": true,
                "lastUserInput": text,
            }
        }),
        offset,
    )
}

// R4-P0-1 (agy): a retained queue receipt behind a long question is never swept.
#[tokio::test]
async fn agy_retained_receipt_is_never_swept_while_a_question_is_open() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.set_queue_rows_probe(Arc::new(|| Some(Vec::new())));
    completion.set_question_probe(Arc::new(|| true));
    let pending = completion.register_accepted_input(
        "queued behind a question",
        Arc::new(CountAcceptance::default()),
    );
    let settlement = pending.queued_settlement();
    assert!(pending.retain_bus_after_queue_admission());
    assert!(
        tokio::time::timeout(Duration::from_secs(3), settlement)
            .await
            .is_err(),
        "still queued behind the question: never settled unknown"
    );
}

#[tokio::test]
async fn agy_id_visible_in_native_queue_is_required_for_tagged_input() {
    let written = "<nexus id=\"m_ours\">same body</nexus>";
    let pane = |row: &str| {
        format!("▸ {row} (alt+m to send immediately)\n──────────────────\n> \n──────────────────")
    };
    use nexus_common::input_receipt::InputReceiptKind;
    use nexus_harness_antigravity::native::input_queue::queued_entries_showing_with_kind;
    let bus_kind = InputReceiptKind::bus_from_envelope(written);
    assert_eq!(
        queued_entries_showing_with_kind(&pane("<nexus id=\"m_ours\"..."), written, &bus_kind),
        1
    );
    assert_eq!(
        queued_entries_showing_with_kind(
            &pane("<nexus id=\"m_other\">same body"),
            written,
            &bus_kind
        ),
        0
    );
    assert_eq!(
        queued_entries_showing_with_kind(&pane("same body..."), written, &bus_kind),
        0
    );
}

// R4-P2-4: a fully-idle Stop logged after the next turn's PreInvocation (out of order) names the
// earlier input: the running turn stays open; its own Stop ends it.
#[tokio::test]
async fn agy_out_of_order_idle_stop_keeps_the_running_turn_open() {
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    completion.observe_hooks(&[pre_invocation("turn a", 0, 100)], None, true);
    completion.observe_hooks(&[pre_invocation("turn b", 0, 200)], None, true);
    completion.observe_hooks(&[agy_stop_naming("turn a", 300)], None, true);
    assert!(completion.has_open_turn(), "turn b is still running");
    completion.observe_hooks(&[agy_stop_naming("turn b", 400)], None, true);
    assert!(!completion.has_open_turn());
}

#[tokio::test]
async fn agy_paired_command_tags_settle_independently_and_on_merged_submit() {
    let observer = Arc::new(CountAcceptance::default());
    let completion = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    let reg_a = completion
        .register_bus_accepted_input("<nexus id=\"m_a\">body A</nexus>", observer.clone());
    let reg_b = completion
        .register_bus_accepted_input("<nexus id=\"m_b\">body B</nexus>", observer.clone());
    let reg_c = completion
        .register_bus_accepted_input("<nexus id=\"m_c\">body C</nexus>", observer.clone());

    let hook_a = pre_invocation("<nexus id=\"m_a\">body A</nexus>", 0, 100);
    completion.observe_hooks(std::slice::from_ref(&hook_a), None, true);
    assert!(completion.accept_native_user_input(&hook_a).await);
    // Hook alone only absorbs display; transcript confirms delivery.
    assert!(!reg_a.was_accepted());
    completion.credit_transcript_user_inputs(&["<nexus id=\"m_a\">body A</nexus>".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg_a.was_accepted());
    assert!(!reg_b.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);

    completion.credit_transcript_user_inputs(&["<nexus id=\"m_b\">body B</nexus>".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg_b.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 2);

    let reg_a2 = completion
        .register_bus_accepted_input("<nexus id=\"m_a2\">body A2</nexus>", observer.clone());
    let reg_b2 = completion
        .register_bus_accepted_input("<nexus id=\"m_b2\">body B2</nexus>", observer.clone());
    let merged = "<nexus id=\"m_a2\">body A2</nexus>\n<nexus id=\"m_b2\">body B2</nexus>";
    let hook_merged = pre_invocation(merged, 0, 200);
    completion.observe_hooks(std::slice::from_ref(&hook_merged), None, true);
    completion.credit_transcript_user_inputs(&[merged.into()]);
    assert!(completion.accept_native_user_input(&hook_merged).await);
    completion.accept_drained_inputs().await;
    assert!(reg_a2.was_accepted());
    assert!(reg_b2.was_accepted());
    assert!(!reg_c.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 4);
}

#[test]
fn in_flight_receipt_wait_excludes_pre_enter_holds_and_retained_queue() {
    // AntigravityTurnCompletion lifecycle:
    // idle -> false; registered -> true; pre-Enter hold (awaits_our_enter) -> false;
    // release_receipts_after_enter -> true; retained queue -> false.
    let agy = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    assert!(!agy.has_in_flight_receipt_wait());
    let first = agy.register_accepted_input("hello", Arc::new(CountAcceptance::default()));
    assert!(agy.has_in_flight_receipt_wait());
    agy.hold_receipts_until_enter("hello", Arc::new(|| false));
    assert!(
        !agy.has_in_flight_receipt_wait(),
        "pre-Enter dialog hold must stay on idle poll cadence until Enter"
    );
    agy.release_receipts_after_enter("hello");
    assert!(agy.has_in_flight_receipt_wait());
    assert!(first.retain_after_queue_admission());
    assert!(
        !agy.has_in_flight_receipt_wait(),
        "retained native-queue entry must return forwarder to idle cadence"
    );

    let second = agy.register_accepted_input("typed", Arc::new(CountAcceptance::default()));
    agy.hold_receipts_until_enter("typed", Arc::new(|| false));
    assert!(!agy.has_in_flight_receipt_wait());
    agy.hold_receipts_until_enter("typed", Arc::new(|| true));
    assert!(agy.has_in_flight_receipt_wait());
    drop(second);
    assert!(!agy.has_in_flight_receipt_wait());

    // ClaudeTurnCompletion lifecycle: exact same invariants.
    let claude = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    assert!(!claude.has_in_flight_receipt_wait());
    let first = claude.register_accepted_input("hello", Arc::new(CountAcceptance::default()));
    assert!(claude.has_in_flight_receipt_wait());
    claude.hold_receipts_until_enter("hello", Arc::new(|| false));
    assert!(
        !claude.has_in_flight_receipt_wait(),
        "pre-Enter dialog hold must stay on idle poll cadence until Enter"
    );
    claude.release_receipts_after_enter("hello");
    assert!(claude.has_in_flight_receipt_wait());
    first.retain_after_queue_admission().unwrap();
    assert!(
        !claude.has_in_flight_receipt_wait(),
        "retained native-queue entry must return forwarder to idle cadence"
    );

    let second = claude.register_accepted_input("typed", Arc::new(CountAcceptance::default()));
    claude.hold_receipts_until_enter("typed", Arc::new(|| false));
    assert!(!claude.has_in_flight_receipt_wait());
    claude.hold_receipts_until_enter("typed", Arc::new(|| true));
    assert!(claude.has_in_flight_receipt_wait());
    drop(second);
    assert!(!claude.has_in_flight_receipt_wait());
}

#[tokio::test]
async fn antigravity_enter_boundary_refreshes_transcript_eof_blocking_pre_enter_same_ms_row() {
    use nexus_harness_antigravity::native::forwarder::file_identity;
    use std::io::Write as _;

    let tmp = tempfile::tempdir().unwrap();
    let transcript_path = tmp.path().join("transcript_full.jsonl");
    std::fs::write(&transcript_path, "{\"seed\":1}\n").unwrap();
    let meta0 = std::fs::symlink_metadata(&transcript_path).unwrap();
    let fid = file_identity(&meta0);
    let initial_len = meta0.len();

    let agy = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
    AntigravityHookObservationSink::observe_transcript_source(
        &*agy,
        &transcript_path,
        Some(&fid),
        initial_len,
    );

    let prompt = "antigravity same-ms pre-enter fence";
    let reg = agy.register_accepted_input(prompt, Arc::new(CountAcceptance::default()));
    agy.hold_receipts_until_enter(prompt, Arc::new(|| false));

    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{{\"pre_enter\":\"{prompt}\"}}").unwrap();
        f.flush().unwrap();
    }
    let pre_enter_eof = std::fs::symlink_metadata(&transcript_path).unwrap().len();
    assert!(pre_enter_eof > initial_len);

    agy.release_receipts_after_enter(prompt);
    let enter_ms = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();

    agy.credit_transcript_user_input_rows_with_offsets(&[(
        prompt.to_string(),
        Some(enter_ms),
        pre_enter_eof,
    )]);
    agy.accept_drained_inputs().await;
    assert!(
        !reg.was_accepted(),
        "pre-Enter same-ms Antigravity transcript row must be rejected after Enter EOF refresh"
    );

    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{{\"post_enter\":\"{prompt}\"}}").unwrap();
        f.flush().unwrap();
    }
    let post_enter_eof = std::fs::symlink_metadata(&transcript_path).unwrap().len();
    assert!(post_enter_eof > pre_enter_eof);

    agy.credit_transcript_user_input_rows_with_offsets(&[(
        prompt.to_string(),
        Some(enter_ms),
        post_enter_eof,
    )]);
    agy.accept_drained_inputs().await;
    assert!(
        reg.was_accepted(),
        "post-Enter same-ms Antigravity same-file append must be accepted"
    );
}

#[tokio::test]
async fn antigravity_receipt_attribution_is_invariant_to_timestamps_across_same_file_repeats_and_rotation()
{
    use nexus_harness_antigravity::native::forwarder::file_identity;
    use std::io::Write as _;

    for delta_ms in [-60_000_i64, 0_i64, 60_000_i64] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("transcript_full.jsonl");
        std::fs::write(&path, "{\"seed\":1}\n").unwrap();
        let meta0 = std::fs::symlink_metadata(&path).unwrap();
        let fid1 = file_identity(&meta0);

        let agy = Arc::new(AntigravityTurnCompletion::new(Some(CONV.into()), None));
        AntigravityHookObservationSink::observe_transcript_source(
            &*agy,
            &path,
            Some(&fid1),
            meta0.len(),
        );

        let reg1 = agy.register_accepted_input("ok", Arc::new(CountAcceptance::default()));
        agy.hold_receipts_until_enter("ok", Arc::new(|| false));
        {
            let mut f = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
            writeln!(f, "{{\"pre\":\"ok\"}}").unwrap();
            f.flush().unwrap();
        }
        let pre_eof = std::fs::symlink_metadata(&path).unwrap().len();
        agy.release_receipts_after_enter("ok");

        let reg2 = agy.register_accepted_input("ok", Arc::new(CountAcceptance::default()));
        agy.hold_receipts_until_enter("ok", Arc::new(|| false));
        agy.release_receipts_after_enter("ok");

        let base_ms = nexus_common::now();
        let stamped_ms = u64::try_from((base_ms + delta_ms).max(1)).unwrap();

        agy.credit_transcript_user_input_rows_with_offsets(&[("ok".into(), Some(stamped_ms), pre_eof)]);
        agy.accept_drained_inputs().await;
        assert!(!reg1.was_accepted() && !reg2.was_accepted());

        let post1 = pre_eof + 64;
        agy.credit_transcript_user_input_rows_with_offsets(&[("ok".into(), Some(stamped_ms), post1)]);
        agy.accept_drained_inputs().await;
        assert!(reg1.was_accepted(), "delta={delta_ms}: first post-Enter row credits send 1");
        assert!(!reg2.was_accepted(), "delta={delta_ms}: first post-Enter row must not credit send 2");

        let post2 = post1 + 64;
        agy.credit_transcript_user_input_rows_with_offsets(&[("ok".into(), Some(stamped_ms), post2)]);
        agy.accept_drained_inputs().await;
        assert!(reg2.was_accepted(), "delta={delta_ms}: second post-Enter row credits send 2");

        // Rotation: plain text without continuity stays unknown regardless of timestamp; embedded
        // bus ID is admitted regardless of timestamp and replay is fenced.
        let reg_rot_plain =
            agy.register_accepted_input("copied on rotate", Arc::new(CountAcceptance::default()));
        let bus_text = "<nexus-batch>  <nexus id=\"m_99999999999999999999999999999999\" from=\"sender\" kind=\"agent\" scope=\"dm\" target=\"dm:s_peer\" receiver=\"s_peer\">rotated agy bus</nexus>\n</nexus-batch>\n";
        let reg_rot_bus =
            agy.register_bus_accepted_input(bus_text, Arc::new(CountAcceptance::default()));

        let rot_path = tmp.path().join("transcript_full.rot.jsonl");
        std::fs::write(&rot_path, "{\"rotated\":true}\n").unwrap();
        std::fs::rename(&rot_path, &path).unwrap();
        let meta_rot = std::fs::symlink_metadata(&path).unwrap();
        let fid2 = file_identity(&meta_rot);
        assert_ne!(fid1, fid2);
        AntigravityHookObservationSink::observe_transcript_source(
            &*agy,
            &path,
            Some(&fid2),
            meta_rot.len(),
        );

        agy.credit_transcript_user_input_rows_with_offsets(&[(
            "copied on rotate".into(),
            Some(stamped_ms),
            512,
        )]);
        agy.accept_drained_inputs().await;
        assert!(
            !reg_rot_plain.was_accepted(),
            "delta={delta_ms}: plain-text rotated AGY row must stay unknown"
        );

        agy.credit_transcript_user_input_rows_with_offsets(&[(
            bus_text.into(),
            Some(stamped_ms),
            768,
        )]);
        agy.accept_drained_inputs().await;
        assert!(
            reg_rot_bus.was_accepted(),
            "delta={delta_ms}: embedded bus ID on rotated AGY file must be admitted"
        );

        let reg_rot_bus_dup =
            agy.register_bus_accepted_input(bus_text, Arc::new(CountAcceptance::default()));
        agy.credit_transcript_user_input_rows_with_offsets(&[(
            bus_text.into(),
            Some(stamped_ms),
            768,
        )]);
        agy.accept_drained_inputs().await;
        assert!(
            !reg_rot_bus_dup.was_accepted(),
            "delta={delta_ms}: replayed rotated AGY bus row must remain fenced"
        );
    }
}

#[tokio::test]
async fn agy_declares_its_native_composer_queue_without_bus_interrupt_authority() {
    let rig = agy_rig(true, &[]).await;
    assert!(rig.completion.has_open_turn());
    assert_eq!(
        rig.harness.busy_input_behavior(),
        nexus_contracts::BusyInputBehavior::NativeComposerQueue
    );
    let transport = PtyTransport::default();
    let session = SessionId("s_t543_agy_transport".into());
    transport.bind(session.clone(), rig.harness.clone());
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

    let text = "T543_AGY_NATIVE_QUEUE";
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
    .expect("AGY native queue admission does not wait for main-turn Stop")
    .expect("native queue admission succeeds");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.pastes.len(), s.enters, s.other_writes)),
        (1, 1, 0)
    );
    assert!(rig.completion.has_open_turn());
    rig.fake.drain_one(2).await;

    rig.completion.invalidate();
    assert_eq!(
        transport.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    );
    assert!(!transport.accepts_prompt_while_busy(&session));
}

#[tokio::test]
async fn agy_explicit_send_now_keeps_its_own_alt_m_path_when_bus_steer_is_none() {
    let rig = agy_rig(true, &["queued for explicit action"]).await;
    let transport = PtyTransport::default();
    let session = SessionId("s_t543_agy_send_now".into());
    transport.bind(session.clone(), rig.harness.clone());
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
    assert_eq!(transport.send_queued_now(&session).await.unwrap(), true);
    assert_eq!(rig.fake.snapshot(|s| (s.send_now, s.other_writes)), (1, 0));
}

#[tokio::test]
async fn agy_tray_queued_auto_alt_m_at_10_overflow_past_16_and_queue_state_publishing() {
    use nexus_contracts::{
        CommandQueueEntry, CommandQueueState, Kind, Message, MessageId, NativeQueueItemOrigin,
        NativeQueueSendNowTrigger, ProjectId, Provenance, Scope,
    };
    use nexus_store::{
        repos::{Inbox, Messages},
        Store,
    };

    // Taller terminal so all 16 tray rows stay cleanly visible above the composer.
    let rig = agy_rig_sized(true, &[], false, false, (AGY_TEST_COLS as u16, 48), None).await;
    let transport = PtyTransport::default();
    let session = SessionId("s_t1095_r2".into());
    transport.bind(session.clone(), rig.harness.clone());
    let observer = Arc::new(CountAcceptance::default());

    // 1. Messages #1..#3 land in agy's tray -> pending native receipt, 0 Alt+M.
    for i in 1..=3 {
        let text = format!("<nexus id=\"m_tray_{i:02}\">bus msg {i}</nexus>");
        let admission = tokio::time::timeout(
            Duration::from_secs(3),
            rig.harness
                .submit_bus_prompt_observed(&text, observer.clone()),
        )
        .await
        .expect("tray admission returns quickly")
        .expect("tray admission succeeds");
        assert!(matches!(
            admission,
            nexus_contracts::BusPromptAdmission::NativeQueued(_)
        ));
    }
    assert_eq!(rig.fake.snapshot(|s| (s.queue.len(), s.send_now)), (3, 0));
    let state3 = transport
        .observe_native_queue(&session)
        .expect("headed agy publishes NativeQueueState");
    assert!(state3.tray_observable);
    assert_eq!(state3.tray_count, 3);
    assert_eq!(state3.tray_message_count, 3);
    assert_eq!(state3.tray_capacity, 16);
    assert_eq!(state3.auto_send_now_threshold, 10);
    assert!(state3.send_now_available);
    assert!(!state3.sending);
    assert!(state3.last_send_now.is_none());
    assert_eq!(state3.tray[0].origin, NativeQueueItemOrigin::Bus);
    assert_eq!(state3.tray[0].message_ids, vec!["m_tray_01".to_string()]);
    assert_eq!(state3.tray[2].message_ids, vec!["m_tray_03".to_string()]);
    assert!(state3.tray[2].send_now);

    // 2. Messages #4..#9 stay below threshold (still 0 Alt+M); #10 auto-presses Alt+M once!
    for i in 4..=9 {
        let text = format!("<nexus id=\"m_tray_{i:02}\">bus msg {i}</nexus>");
        let admission = rig
            .harness
            .submit_bus_prompt_observed(&text, observer.clone())
            .await
            .expect("admitted");
        assert!(matches!(
            admission,
            nexus_contracts::BusPromptAdmission::NativeQueued(_)
        ));
    }
    assert_eq!(
        rig.fake.snapshot(|s| (s.queue.len(), s.send_now)),
        (9, 0),
        "must not auto-press Alt+M before 10 waiting messages"
    );

    let tenth = "<nexus id=\"m_tray_10\">bus msg 10 triggers alt+m</nexus>";
    let admission10 = rig
        .harness
        .submit_bus_prompt_observed(tenth, observer.clone())
        .await
        .expect("10th admitted");
    assert!(matches!(
        admission10,
        nexus_contracts::BusPromptAdmission::NativeQueued(_)
    ));
    assert_eq!(
        rig.fake.snapshot(|s| (s.queue.len(), s.send_now)),
        (10, 1),
        "reaching 10 waiting messages in agy's tray must automatically press Alt+M once"
    );
    let state10 = transport
        .observe_native_queue(&session)
        .expect("NativeQueueState after auto Alt+M");
    let auto_ev = state10
        .last_send_now
        .as_ref()
        .expect("auto Alt+M must record last_send_now event");
    assert_eq!(auto_ev.seq, 1);
    assert_eq!(auto_ev.trigger, NativeQueueSendNowTrigger::AutoThreshold);
    assert_eq!(auto_ev.tray_count, 10);
    assert_eq!(auto_ev.message_count, 10);

    // 3. While agy paints `⎿  Sending to agent...`, observe_native_queue reports sending=true,
    //    send_now_available=false, and does not corrupt tray previews.
    {
        rig.fake.state.lock().unwrap().sending = true;
    }
    rig.fake.paint();
    wait_until(|| {
        transport
            .observe_native_queue(&session)
            .is_some_and(|s| s.sending)
    })
    .await;
    let sending_state = transport.observe_native_queue(&session).unwrap();
    assert!(sending_state.sending);
    assert!(!sending_state.send_now_available);
    assert_eq!(sending_state.tray_count, 10);
    assert!(!sending_state.tray[9].preview.contains("Sending to agent"));

    // Clear sending indicator and verify manual send_queued_now records seq=2 (Manual).
    {
        rig.fake.state.lock().unwrap().sending = false;
    }
    rig.fake.paint();
    wait_until(|| {
        transport
            .observe_native_queue(&session)
            .is_some_and(|s| s.send_now_available)
    })
    .await;
    assert_eq!(transport.send_queued_now(&session).await.unwrap(), true);
    let manual_state = transport.observe_native_queue(&session).unwrap();
    let manual_ev = manual_state.last_send_now.as_ref().unwrap();
    assert_eq!(manual_ev.seq, 2);
    assert_eq!(manual_ev.trigger, NativeQueueSendNowTrigger::Manual);

    // 4. Fill remaining bus tray slots #11..#16, then verify #17 is deferred pre-write (overflow)
    //    and enrich_native_queue_state surfaces both FIFO bus overflow and operator correlation.
    for i in 11..=16 {
        let text = format!("<nexus id=\"m_tray_{i:02}\">bus msg {i}</nexus>");
        let admission = rig
            .harness
            .submit_bus_prompt_observed(&text, observer.clone())
            .await
            .expect("slot up to 16 admitted");
        assert!(matches!(
            admission,
            nexus_contracts::BusPromptAdmission::NativeQueued(_)
        ));
    }
    assert_eq!(rig.fake.snapshot(|s| s.queue.len()), 16);
    let overflow_err = rig
        .harness
        .submit_bus_prompt_observed(
            "<nexus id=\"m_ov_17\">overflow 17</nexus>",
            observer.clone(),
        )
        .await
        .expect_err("17th bus entry must defer pre-write into Nexus overflow");
    assert!(
        overflow_err.starts_with("headed_pre_entry_deferred:"),
        "expected pre-entry defer, got: {overflow_err}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.queue.len()),
        16,
        "overflow deferral must never overwrite or evict tray items #1..#16"
    );

    // Also admit one operator prompt (operator has its own tray capacity) and enrich with store.
    let op_admission = rig
        .harness
        .admit_operator_prompt("owner follow up prompt", observer.clone())
        .await
        .expect("operator prompt admitted into tray");
    assert_eq!(
        op_admission,
        nexus_contracts::OperatorPromptAdmission::NativeQueued
    );

    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    for (id, body, ts) in [
        ("m_ov_17", "overflow message 17", 1700),
        ("m_ov_18", "overflow message 18", 1800),
    ] {
        Messages::new(&store)
            .insert(&Message {
                id: MessageId(id.into()),
                project: ProjectId("p_t1095".into()),
                from: "triage".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                summary: None,
                provenance: Provenance {
                    from: "triage".into(),
                    kind: Kind::Agent,
                    locality: Default::default(),
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: ts,
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        Inbox::new(&store)
            .enqueue(&MessageId(id.into()), &session)
            .await
            .unwrap();
    }
    let commands = vec![
        CommandQueueEntry {
            command_id: "cmd_op_tray".into(),
            client_message_id: Some("cm_op_tray".into()),
            session_id: Some(session.0.clone()),
            text: "owner follow up prompt".into(),
            state: CommandQueueState::Completed,
            mode: "queue".into(),
            revision: 2,
            seq: 2,
            created_at: 1650,
            claimed_at: Some(1651),
            started_at: Some(1652),
            completed_at: Some(1653),
            error: None,
            error_code: None,
            error_reason: None,
            correlation_owned: Some(true),
            native_queued: Some(true),
        },
        CommandQueueEntry {
            command_id: "cmd_op_overflow".into(),
            client_message_id: Some("cm_op_overflow".into()),
            session_id: Some(session.0.clone()),
            text: "owner overflow prompt".into(),
            state: CommandQueueState::Queued,
            mode: "queue".into(),
            revision: 3,
            seq: 3,
            created_at: 1750,
            claimed_at: None,
            started_at: None,
            completed_at: None,
            error: None,
            error_code: None,
            error_reason: None,
            correlation_owned: Some(true),
            native_queued: None,
        },
    ];
    let enriched = crate::daemon::antigravity_native_forwarder::enrich_native_queue_state(
        &store,
        &session,
        transport.observe_native_queue(&session).unwrap(),
        Some(&commands),
    )
    .await;
    assert_eq!(enriched.tray_count, 17);
    let op_tray = enriched
        .tray
        .iter()
        .find(|item| item.command_id.as_deref() == Some("cmd_op_tray"))
        .expect("operator tray item correlated with commandId");
    assert_eq!(op_tray.origin, NativeQueueItemOrigin::Operator);
    assert_eq!(op_tray.client_message_id.as_deref(), Some("cm_op_tray"));
    assert_eq!(enriched.overflow_count, 3);
    assert_eq!(
        enriched
            .overflow
            .iter()
            .map(|item| (item.index, item.origin, item.id.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (0, NativeQueueItemOrigin::Bus, "m_ov_17"),
            (1, NativeQueueItemOrigin::Operator, "cmd_op_overflow"),
            (2, NativeQueueItemOrigin::Bus, "m_ov_18"),
        ]
    );
}

#[tokio::test]
async fn mixed_coalesced_batch_and_terminal_rows_count_additively_for_auto_alt_m() {
    let rig = agy_rig_sized(
        true,
        &[
            "terminal prompt one",
            "terminal prompt two",
            "terminal prompt three",
        ],
        false,
        false,
        (AGY_TEST_COLS as u16, 48),
        None,
    )
    .await;
    let transport = PtyTransport::default();
    let session = SessionId("s_t1095_mixed".into());
    transport.bind(session.clone(), rig.harness.clone());
    let observer = Arc::new(CountAcceptance::default());

    let mut batch = String::from("<nexus-batch>");
    for i in 1..=8 {
        batch.push_str(&format!("<nexus id=\"m_mix_{i:02}\">msg {i}</nexus>"));
    }
    batch.push_str("</nexus-batch>");

    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness
            .submit_bus_prompt_observed(&batch, observer.clone()),
    )
    .await
    .expect("mixed batch admission returns quickly")
    .expect("mixed batch admission succeeds");
    assert!(matches!(
        admission,
        nexus_contracts::BusPromptAdmission::NativeQueued(_)
    ));

    let observed = transport
        .observe_native_queue(&session)
        .expect("headed agy publishes NativeQueueState");
    assert_eq!(observed.tray_count, 4);
    assert_eq!(
        observed.tray_message_count, 11,
        "1 tracked 8-message bus batch + 3 terminal rows must count as 11 waiting messages"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.queue.len(), s.send_now)),
        (4, 1),
        "crossing 10 waiting messages via mixed batch + terminal rows must trigger auto-Alt+M once"
    );
}

#[tokio::test]
async fn idle_agy_missing_focus_recovers_via_focus_in_and_delivers() {
    let rig = agy_rig(false, &[]).await;
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.hidden_cursor_no_inverse = true;
        state.refocus_on_focus_in = true;
    }
    rig.fake.paint();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !rig.screen
            .composer_has_focus(TuiSubmitStrategy::Antigravity),
        "idle agy with hidden cursor and no inverse cell must initially fail composer_has_focus"
    );

    let observer = Arc::new(CountAcceptance::default());
    let msg = "<nexus id=\"m_t1856_focus_in\">hello after restart</nexus>";
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        rig.harness
            .submit_bus_prompt_observed(msg, observer.clone()),
    )
    .await
    .expect("delivery should recover focus quickly")
    .expect("delivery should succeed after FocusIn recovery");
    assert!(matches!(
        admission,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(rig.fake.snapshot(|s| s.focus_in_writes), 1);
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_agy_missing_focus_recovers_via_redraw_nudge_when_focus_in_ignored() {
    let rig = agy_rig(false, &[]).await;
    let resizes_before = rig.fake.resizes.load(Ordering::SeqCst);
    {
        let mut state = rig.fake.state.lock().unwrap();
        state.hidden_cursor_no_inverse = true;
        state.refocus_on_focus_in = false;
        state.refocus_on_resize = true;
    }
    rig.fake.paint();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !rig.screen
            .composer_has_focus(TuiSubmitStrategy::Antigravity),
        "idle agy with hidden cursor and no inverse cell must initially fail composer_has_focus"
    );

    let observer = Arc::new(CountAcceptance::default());
    let msg = "<nexus id=\"m_t1856_nudge\">hello after restart via sigwinch</nexus>";
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        rig.harness
            .submit_bus_prompt_observed(msg, observer.clone()),
    )
    .await
    .expect("delivery should recover via redraw nudge")
    .expect("delivery should succeed after SIGWINCH width-nudge recovery");
    assert!(matches!(
        admission,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(rig.fake.snapshot(|s| s.focus_in_writes), 1);
    assert!(
        rig.fake.resizes.load(Ordering::SeqCst) >= resizes_before + 2,
        "width nudge must issue resize(cols-1) + restore(cols)"
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

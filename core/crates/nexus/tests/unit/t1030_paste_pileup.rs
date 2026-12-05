//! T-1030: Persistent unsubmitted-paste ownership, leftover paste cleanup (readable inline and
//! collapsed placeholders), human-keystroke ownership transfer, multiline >2s clear progress, and
//! legacy unaccepted-submit cleanup.

use super::*;
use std::sync::atomic::AtomicUsize;
use std::sync::{OnceLock, Weak};

use super::super::headed_delivery::{
    deliver_headed_prompt, DeliveryEvidence, DeliveryTarget, DeliveryTiming,
};
use nexus_common::input_receipt::InputReceiptKind;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::{
    ClaudeHookRecord, TranscriptUserInput, TranscriptUserInputRow,
};
use nexus_pty::TerminalWriter;

const RULE: &str = "────────────────────────────────────────────────────────────";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum T1030OnEnter {
    Accept,
    Ignore,
}

#[derive(Default)]
struct T1030FakeState {
    composer: String,
    composer_placeholder: Option<String>,
    submitted_log: Vec<String>,
    pasted_log: Vec<String>,
    enters: usize,
    pastes: usize,
    clears: usize,
    saw_collapsed_placeholder_on_screen: bool,
    line_by_line_clear: bool,
    paste_paint_delay: Option<Duration>,
    fail_paste_ack: Option<String>,
    quiet_on_second_clear: Option<(Arc<ScreenModelBackend>, Duration)>,
    composer_painted_notify: Option<Arc<tokio::sync::Notify>>,
}

impl T1030FakeState {
    fn display_composer(&self) -> &str {
        self.composer_placeholder
            .as_deref()
            .unwrap_or(&self.composer)
    }
}

struct T1030FakeClaude {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    state: Arc<Mutex<T1030FakeState>>,
    on_enter: Mutex<T1030OnEnter>,
    collapse_paste: Mutex<bool>,
    completion: OnceLock<Arc<ClaudeTurnCompletion>>,
    screen: OnceLock<Weak<ScreenModelBackend>>,
    next_offset: AtomicUsize,
}

fn build_frame(composer: &str) -> String {
    let mut frame = String::from("\x1b[2J\x1b[H● earlier reply\r\n\r\n");
    let row = 3usize;
    frame.push_str(RULE);
    frame.push_str("\r\n");
    let prompt_row = row + 1;
    let lines: Vec<&str> = if composer.is_empty() {
        vec![]
    } else {
        composer.split('\n').collect()
    };
    let (first, rest) = match lines.split_first() {
        Some((first, rest)) => (format!("\u{a0}{first}"), rest.to_vec()),
        None => (String::new(), vec![]),
    };
    frame.push_str(&format!("❯{first}\r\n"));
    for line in &rest {
        if line.is_empty() {
            frame.push_str("\r\n");
        } else {
            frame.push_str(&format!("  {line}\r\n"));
        }
    }
    frame.push_str(RULE);
    frame.push_str("\r\n");
    frame.push_str("  ⏵⏵ bypass permissions on (shift+tab to cycle)");
    let last = rest.last().copied().unwrap_or(&first);
    frame.push_str(&format!(
        "\x1b[{};{}H",
        prompt_row + rest.len(),
        last.chars().count() + 3
    ));
    frame
}

fn send_frame(
    output: &tokio::sync::broadcast::Sender<Vec<u8>>,
    frame: String,
    notify: Option<Arc<tokio::sync::Notify>>,
) {
    let _ = output.send(frame.into_bytes());
    if let Some(n) = notify {
        n.notify_waiters();
    }
}

impl T1030FakeClaude {
    fn paint(&self) {
        let (frame, notify) = {
            let state = self.state.lock().unwrap();
            (
                build_frame(state.display_composer()),
                state.composer_painted_notify.clone(),
            )
        };
        send_frame(&self.output, frame, notify);
    }

    fn record_placeholder_on_screen(&self, state: &mut T1030FakeState) {
        if let Some(placeholder) = state.composer_placeholder.as_deref() {
            if let Some(screen) = self.screen.get().and_then(Weak::upgrade) {
                if screen.contents().contains(placeholder) {
                    state.saw_collapsed_placeholder_on_screen = true;
                }
            }
        }
    }

    fn snapshot<T>(&self, read: impl FnOnce(&T1030FakeState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }
}

impl TerminalWriter for T1030FakeClaude {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let text = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                .trim_end_matches(['\n', '\r'])
                .replace('\r', "\n");
            let collapse = *self.collapse_paste.lock().unwrap();
            let placeholder = collapse.then(|| "[Pasted text #1 +5 lines]".to_string());
            let paint_delay = {
                let mut state = self.state.lock().unwrap();
                state.pastes += 1;
                state.pasted_log.push(text.clone());
                if state.paste_paint_delay.is_none() {
                    state.composer.push_str(&text);
                    state.composer_placeholder = placeholder.clone();
                }
                state.paste_paint_delay
            };
            if let Some(delay) = paint_delay {
                let output = self.output.clone();
                let shared_state = self.state.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let (frame, notify) = {
                        let mut st = shared_state.lock().unwrap();
                        st.composer.push_str(&text);
                        st.composer_placeholder = placeholder;
                        (
                            build_frame(st.display_composer()),
                            st.composer_painted_notify.clone(),
                        )
                    };
                    send_frame(&output, frame, notify);
                });
            } else {
                self.paint();
            }
            return Ok(());
        }
        match bytes {
            b"\r" => {
                let mode = *self.on_enter.lock().unwrap();
                if mode == T1030OnEnter::Ignore {
                    self.state.lock().unwrap().enters += 1;
                    return Ok(());
                }
                let submitted_entry = {
                    let mut state = self.state.lock().unwrap();
                    self.record_placeholder_on_screen(&mut state);
                    state.enters += 1;
                    let entry = std::mem::take(&mut state.composer);
                    state.composer_placeholder = None;
                    state.submitted_log.push(entry.clone());
                    entry
                };
                self.paint();
                if let Some(completion) = self.completion.get() {
                    let completion = completion.clone();
                    let offset = self.next_offset.fetch_add(100, Ordering::SeqCst) as u64 + 100;
                    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
                    let pid = format!("prompt_{offset}");
                    tokio::spawn(async move {
                        let hook = ClaudeHookRecord {
                            end_offset: offset,
                            hook_at_ms: Some(now_ms),
                            session_id: Some("native_t1030".into()),
                            prompt_id: Some(pid),
                            kind: Some("UserPromptSubmit".into()),
                            valid: true,
                            prompt: Some(submitted_entry.clone()),
                            agent_id: None,
                            agent_type: None,
                            agent_transcript_path: None,
                            model: None,
                            task: None,
                            model_switch: None,
                        };
                        completion.observe_hooks(&[hook], Some(offset), true);
                        let row = TranscriptUserInputRow {
                            input: TranscriptUserInput {
                                end_offset: offset,
                                session_id: Some("native_t1030".into()),
                                text: submitted_entry,
                                at_ms: Some(now_ms),
                            },
                            uuid: Some(format!("uuid_{offset}")),
                            raw_timestamp: None,
                            timestamp: None,
                        };
                        completion.accept_transcript_input_rows(&[row]).await;
                    });
                }
            }
            b"\x0b" => {
                let quiet_hook = {
                    let mut state = self.state.lock().unwrap();
                    self.record_placeholder_on_screen(&mut state);
                    state.clears += 1;
                    if state.line_by_line_clear {
                        if let Some(pos) = state.composer.find('\n') {
                            state.composer = state.composer[pos + 1..].to_string();
                        } else {
                            state.composer.clear();
                            state.composer_placeholder = None;
                        }
                    } else {
                        state.composer.clear();
                        state.composer_placeholder = None;
                    }
                    if state.clears == 2 {
                        state.quiet_on_second_clear.take()
                    } else {
                        None
                    }
                };
                if let Some((screen, dur)) = quiet_hook {
                    screen.quiet_daemon_keys_for(dur);
                }
                self.paint();
            }
            b"\x15" | b"\x7f" => {
                {
                    let mut state = self.state.lock().unwrap();
                    self.record_placeholder_on_screen(&mut state);
                    if !state.line_by_line_clear {
                        state.composer.clear();
                        state.composer_placeholder = None;
                    }
                }
                self.paint();
            }
            b"\x01" => {}
            _ => {}
        }
        Ok(())
    }
}

struct T1030Terminal(Arc<T1030FakeClaude>);
impl TerminalBackend for T1030Terminal {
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
        Some((120, 48))
    }
    fn begin_automated_delivery_write(
        &self,
        bytes: &[u8],
        _expected_mux_viewer_seq: u64,
    ) -> nexus_pty::PendingAutomatedWrite {
        if bytes.starts_with(b"\x1b[200~") {
            let err = self.0.state.lock().unwrap().fail_paste_ack.take();
            if let Some(msg) = err {
                let _ = self.0.write_bytes(bytes);
                return nexus_pty::PendingAutomatedWrite::Ready(Err(nexus_pty::PtyError::Io(msg)));
            }
        }
        let res = self.0.write_bytes(bytes).map_err(nexus_pty::PtyError::Io);
        nexus_pty::PendingAutomatedWrite::Ready(res)
    }
}

struct AliveDummyInput;
#[async_trait]
impl HarnessInput for AliveDummyInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

struct T1030Rig {
    fake: Arc<T1030FakeClaude>,
    screen: Arc<ScreenModelBackend>,
    completion: Arc<ClaudeTurnCompletion>,
    _keepalive: tokio::sync::broadcast::Receiver<Vec<u8>>,
}

async fn make_t1030_rig(collapse: bool) -> T1030Rig {
    let (output, keepalive) = tokio::sync::broadcast::channel(512);
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native_t1030".into()), None));
    let fake = Arc::new(T1030FakeClaude {
        output,
        state: Arc::new(Mutex::new(T1030FakeState::default())),
        on_enter: Mutex::new(T1030OnEnter::Accept),
        collapse_paste: Mutex::new(collapse),
        completion: OnceLock::new(),
        screen: OnceLock::new(),
        next_offset: AtomicUsize::new(0),
    });
    let _ = fake.completion.set(completion.clone());
    let screen = ScreenModelBackend::wrap(Arc::new(T1030Terminal(fake.clone())));
    let _ = fake.screen.set(Arc::downgrade(&screen));
    let screen_for_keys = screen.clone();
    completion.set_key_seq_probe(Arc::new(move || screen_for_keys.key_seq()));

    fake.paint();
    for _ in 0..200 {
        if screen.contents().contains(RULE) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    T1030Rig {
        fake,
        screen,
        completion,
        _keepalive: keepalive,
    }
}

fn fast_t1030_timing() -> DeliveryTiming {
    DeliveryTiming {
        prompt_ready: Duration::from_secs(2),
        typing_quiet: Duration::from_millis(30),
        poll: Duration::from_millis(5),
        paste_settle: Duration::from_millis(10),
        paste_visible: Duration::from_secs(2),
        enter_retry: Duration::from_millis(150),
        max_enter_retries: 2,
        receipt_wait: Duration::from_secs(2),
        restore_empty: Duration::from_secs(1),
        unreadable_alert_after: Duration::from_secs(1),
        unreadable_hold: Duration::from_secs(2),
    }
}

#[derive(Default)]
struct NoopObserver;
#[async_trait]
impl nexus_pty::TurnAcceptanceObserver for NoopObserver {
    async fn accepted(&self) {}
}

async fn wait_for_first_paste(rig: &T1030Rig, painted: &tokio::sync::Notify) {
    loop {
        let notified = painted.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if rig.fake.snapshot(|s| s.pastes) > 0 {
            return;
        }
        notified.await;
    }
}

async fn deliver_t1030(
    rig: &T1030Rig,
    text: &str,
    timing: DeliveryTiming,
) -> Result<super::super::headed_delivery::Delivered, String> {
    let observer = Arc::new(NoopObserver);
    let reg = rig.completion.register_accepted_input(text, observer);
    let input = AliveDummyInput;
    let target = DeliveryTarget {
        input: &input,
        terminal: rig.screen.as_ref(),
        owner: rig.completion.as_ref(),
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: true,
        label: "headed raw PTY",
        yields_to_operator: true,
    };
    let evidence = DeliveryEvidence {
        accepted: &|| reg.was_accepted(),
        native_queue: true,
        receipt_kind: InputReceiptKind::exact_prompt(),
    };
    deliver_headed_prompt(&target, text, &evidence, timing).await
}

#[tokio::test]
async fn t1030_paste_visible_timeout_retry_clears_late_paste_instead_of_piling_or_restoring() {
    for collapse in [false, true] {
        let rig = make_t1030_rig(collapse).await;
        let payload = "payload line 1\npayload line 2";

        // Attempt 1: paste echo paints at 120ms, after 40ms paste_visible expires.
        rig.fake.state.lock().unwrap().paste_paint_delay = Some(Duration::from_millis(120));
        let err = deliver_t1030(
            &rig,
            payload,
            DeliveryTiming {
                paste_visible: Duration::from_millis(40),
                ..fast_t1030_timing()
            },
        )
        .await
        .unwrap_err();
        assert!(
            nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
            "expected pre-entry deferred error on paste_visible timeout (collapse={collapse}): {err}"
        );

        // Retry immediately (late paint arrives during writable_composer's brief wait or right
        // before): must clear late-painted X, never pile X+X, never save/restore X, and submit
        // X exactly once.
        rig.fake.state.lock().unwrap().paste_paint_delay = None;
        let delivered = deliver_t1030(&rig, payload, fast_t1030_timing())
            .await
            .expect("retry after paste_visible timeout must succeed cleanly");
        assert_eq!(
            delivered,
            super::super::headed_delivery::Delivered::Accepted
        );

        let (pastes, clears, submitted, composer, saw_placeholder) = rig.fake.snapshot(|s| {
            (
                s.pastes,
                s.clears,
                s.submitted_log.clone(),
                s.composer.clone(),
                s.saw_collapsed_placeholder_on_screen,
            )
        });
        assert_eq!(
            pastes, 2,
            "initial paste + 1 clean retry (collapse={collapse})"
        );
        assert!(clears >= 1, "must clear late paste before pasting again");
        if collapse {
            assert!(
                saw_placeholder,
                "collapsed placeholder must be painted on screen before clear (collapse={collapse})"
            );
        }
        assert_eq!(submitted, vec![payload.to_string()]);
        assert!(composer.is_empty(), "composer must end empty: {composer:?}");
        assert!(
            rig.screen.saved_drafts().is_empty(),
            "owned unsubmitted paste must NEVER be saved as an operator draft"
        );
    }
}

#[tokio::test]
async fn t1030_aborted_or_uncertain_delivery_leftover_paste_cleared_before_next_message() {
    for collapse in [false, true] {
        // Case A: Delivery task aborted right after pasting X (BackgroundDelivery::drop pattern).
        let rig = make_t1030_rig(collapse).await;
        *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Ignore;
        let painted = Arc::new(tokio::sync::Notify::new());
        rig.fake.state.lock().unwrap().composer_painted_notify = Some(painted.clone());

        let screen = rig.screen.clone();
        let completion = rig.completion.clone();
        let task = tokio::spawn(async move {
            let observer = Arc::new(NoopObserver);
            let reg = completion.register_accepted_input("abandoned X", observer);
            let input = AliveDummyInput;
            let target = DeliveryTarget {
                input: &input,
                terminal: screen.as_ref(),
                owner: completion.as_ref(),
                strategy: TuiSubmitStrategy::Claude,
                append_trailing_newline: true,
                label: "headed raw PTY",
                yields_to_operator: true,
            };
            let evidence = DeliveryEvidence {
                accepted: &|| reg.was_accepted(),
                native_queue: true,
                receipt_kind: InputReceiptKind::exact_prompt(),
            };
            let _ = deliver_headed_prompt(
                &target,
                "abandoned X",
                &evidence,
                DeliveryTiming {
                    paste_settle: Duration::from_secs(5),
                    ..fast_t1030_timing()
                },
            )
            .await;
        });
        wait_for_first_paste(&rig, &painted).await;
        if collapse {
            for _ in 0..100 {
                if rig.screen.contents().contains("[Pasted text #1 +5 lines]") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(
                rig.screen.contents().contains("[Pasted text #1 +5 lines]"),
                "collapsed placeholder must be painted on screen before clear"
            );
        } else {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        task.abort();
        let _ = task.await;

        *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Accept;
        let delivered = deliver_t1030(&rig, "fresh message Y", fast_t1030_timing())
            .await
            .expect("next delivery Y must clear leftover abandoned X and submit Y alone");
        assert_eq!(
            delivered,
            super::super::headed_delivery::Delivered::Accepted
        );
        assert_eq!(
            rig.fake.snapshot(|s| s.submitted_log.clone()),
            vec!["fresh message Y".to_string()]
        );
        assert!(rig.fake.snapshot(|s| s.clears >= 1));
        if collapse {
            assert!(
                rig.fake.snapshot(|s| s.saw_collapsed_placeholder_on_screen),
                "collapsed placeholder must be observed on screen before clear (Case A)"
            );
        }
        assert!(rig.fake.snapshot(|s| s.composer.is_empty()));
        assert!(rig.screen.saved_drafts().is_empty());

        // Case B1: FencedWriteError::Fenced(other) with 50ms delayed paint -> remove_own_paste
        // waits briefly for paint and clears it before returning uncertain.
        let rig_b1 = make_t1030_rig(collapse).await;
        {
            let mut st = rig_b1.fake.state.lock().unwrap();
            st.fail_paste_ack = Some("simulated ack timeout after PTY write".into());
            st.paste_paint_delay = Some(Duration::from_millis(50));
        }
        let err_b1 = deliver_t1030(&rig_b1, "uncertain X1", fast_t1030_timing())
            .await
            .unwrap_err();
        assert!(
            nexus_pty::parse_headed_delivery_uncertain(&err_b1).is_some(),
            "expected uncertain delivery error: {err_b1}"
        );
        assert!(
            rig_b1
                .fake
                .snapshot(|s| s.clears >= 1 && s.composer.is_empty()),
            "remove_own_paste must wait briefly for 50ms delayed paint and clear it"
        );
        if collapse {
            assert!(
                rig_b1
                    .fake
                    .snapshot(|s| s.saw_collapsed_placeholder_on_screen),
                "collapsed placeholder must be painted on screen before clear (Case B1)"
            );
        }

        // Case B2: FencedWriteError::Fenced(other) with 600ms delayed paint (past remove_own_paste's
        // brief wait) -> ownership survives and next delivery Y clears leftover X before pasting Y.
        let rig_b2 = make_t1030_rig(collapse).await;
        {
            let mut st = rig_b2.fake.state.lock().unwrap();
            st.fail_paste_ack = Some("simulated ack timeout after PTY write".into());
            st.paste_paint_delay = Some(Duration::from_millis(600));
        }
        let err_b2 = deliver_t1030(&rig_b2, "uncertain X2", fast_t1030_timing())
            .await
            .unwrap_err();
        assert!(
            nexus_pty::parse_headed_delivery_uncertain(&err_b2).is_some(),
            "expected uncertain delivery error: {err_b2}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
        rig_b2.fake.state.lock().unwrap().paste_paint_delay = None;
        let delivered = deliver_t1030(&rig_b2, "clean Y after uncertain", fast_t1030_timing())
            .await
            .expect("Y must clear leftover uncertain X");
        assert_eq!(
            delivered,
            super::super::headed_delivery::Delivered::Accepted
        );
        assert_eq!(
            rig_b2.fake.snapshot(|s| s.submitted_log.clone()),
            vec!["clean Y after uncertain".to_string()]
        );
        assert!(rig_b2.fake.snapshot(|s| s.clears >= 1));
        if collapse {
            assert!(
                rig_b2
                    .fake
                    .snapshot(|s| s.saw_collapsed_placeholder_on_screen),
                "collapsed placeholder must be painted on screen before clear (Case B2)"
            );
        }
        assert!(rig_b2.fake.snapshot(|s| s.composer.is_empty()));
        assert!(rig_b2.screen.saved_drafts().is_empty());
    }
}

#[tokio::test]
async fn t1030_human_keystroke_after_failed_paste_transfers_ownership_to_human_draft() {
    let rig = make_t1030_rig(false).await;
    *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Ignore;
    let painted = Arc::new(tokio::sync::Notify::new());
    rig.fake.state.lock().unwrap().composer_painted_notify = Some(painted.clone());

    let screen = rig.screen.clone();
    let completion = rig.completion.clone();
    let task = tokio::spawn(async move {
        let observer = Arc::new(NoopObserver);
        let reg = completion.register_accepted_input("abandoned X", observer);
        let input = AliveDummyInput;
        let target = DeliveryTarget {
            input: &input,
            terminal: screen.as_ref(),
            owner: completion.as_ref(),
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "headed raw PTY",
            yields_to_operator: true,
        };
        let evidence = DeliveryEvidence {
            accepted: &|| reg.was_accepted(),
            native_queue: true,
            receipt_kind: InputReceiptKind::exact_prompt(),
        };
        let _ = deliver_headed_prompt(
            &target,
            "abandoned X",
            &evidence,
            DeliveryTiming {
                paste_settle: Duration::from_secs(5),
                ..fast_t1030_timing()
            },
        )
        .await;
    });
    wait_for_first_paste(&rig, &painted).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    task.abort();
    let _ = task.await;

    // Operator types after the abandoned paste -> key_seq advances, transferring ownership.
    TerminalBackend::record_key_input(rig.screen.as_ref());
    {
        let mut st = rig.fake.state.lock().unwrap();
        st.composer = "abandoned X + human edit".into();
        st.composer_placeholder = None;
    }
    rig.fake.paint();
    tokio::time::sleep(Duration::from_millis(60)).await;

    *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Accept;
    let delivered = deliver_t1030(&rig, "bus turn Y", fast_t1030_timing())
        .await
        .expect("bus turn Y must deliver around human-owned draft");
    assert_eq!(
        delivered,
        super::super::headed_delivery::Delivered::Accepted
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec!["bus turn Y".to_string()]
    );
    for _ in 0..100 {
        if rig
            .fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}') == "abandoned X + human edit")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        rig.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        "abandoned X + human edit",
        "human-edited draft must be preserved and restored, never discarded"
    );
}

#[tokio::test]
async fn t1030_multiline_clear_removes_30_line_paste_beyond_2s_cap() {
    let rig = make_t1030_rig(false).await;
    let thirty_lines = (1..=30)
        .map(|i| format!("line {i:02} content"))
        .collect::<Vec<_>>()
        .join("\n");

    // Simulate line-by-line Ctrl+K clear plus a transient daemon_keys_quiet_remaining on the 2nd
    // clear key so clear takes > 2s total while actively shrinking, and hits transient `None`.
    {
        let mut st = rig.fake.state.lock().unwrap();
        st.line_by_line_clear = true;
        st.quiet_on_second_clear = Some((rig.screen.clone(), Duration::from_millis(60)));
    }
    *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Ignore;
    let painted = Arc::new(tokio::sync::Notify::new());
    rig.fake.state.lock().unwrap().composer_painted_notify = Some(painted.clone());

    let screen = rig.screen.clone();
    let completion = rig.completion.clone();
    let thirty_clone = thirty_lines.clone();
    let task = tokio::spawn(async move {
        let observer = Arc::new(NoopObserver);
        let reg = completion.register_accepted_input(&thirty_clone, observer);
        let input = AliveDummyInput;
        let target = DeliveryTarget {
            input: &input,
            terminal: screen.as_ref(),
            owner: completion.as_ref(),
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: true,
            label: "headed raw PTY",
            yields_to_operator: true,
        };
        let evidence = DeliveryEvidence {
            accepted: &|| reg.was_accepted(),
            native_queue: true,
            receipt_kind: InputReceiptKind::exact_prompt(),
        };
        let _ = deliver_headed_prompt(
            &target,
            &thirty_clone,
            &evidence,
            DeliveryTiming {
                paste_settle: Duration::from_secs(5),
                ..fast_t1030_timing()
            },
        )
        .await;
    });
    wait_for_first_paste(&rig, &painted).await;
    while !rig.screen.contents().contains("line 30 content") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    task.abort();
    let _ = task.await;

    *rig.fake.on_enter.lock().unwrap() = T1030OnEnter::Accept;
    let started = Instant::now();
    let delivered = deliver_t1030(
        &rig,
        "after 30 line clear",
        DeliveryTiming {
            paste_settle: Duration::from_millis(85),
            ..fast_t1030_timing()
        },
    )
    .await
    .expect("30-line leftover paste must clear completely beyond 2s cap");
    assert_eq!(
        delivered,
        super::super::headed_delivery::Delivered::Accepted
    );
    assert!(
        started.elapsed() > Duration::from_secs(2),
        "expected 30-line line-by-line clear to exceed old 2s cap; elapsed={:?}",
        started.elapsed()
    );
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.clears, s.submitted_log.clone(), s.composer.clone())),
        (30, vec!["after 30 line clear".to_string()], String::new())
    );
    assert!(rig.screen.saved_drafts().is_empty());
}

//! T-1021: Stop / interrupt before reply returns prompt to Claude's composer; strict
//! recognition, composer clearing (never saved to `manual_drafts`), source-specific handling
//! (Bus -> re-deliver A then B; Operator -> drop & mark interrupted in `command_intents` +
//! `WsEvent::AgentUpdate`), and genuine human draft preservation.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{OnceLock, Weak};

use super::super::headed_delivery::{
    deliver_headed_prompt, DeliveryEvidence, DeliveryTarget, DeliveryTiming,
};
use crate::daemon::claude_native_forwarder::{
    matches_interrupted_claude_composer_text, DeliveredPromptOrigin,
};
use nexus_common::input_receipt::InputReceiptKind;
use nexus_contracts::{AgentId, AgentUpdateKind, CommandQueueState, SessionId, WsEvent};
use nexus_harness_claude::native::forwarder::{ClaudeForwarderStats, ClaudeHookObservationSink};
use nexus_harness_claude::native::transcript::{
    ClaudeHookRecord, TranscriptUserInput, TranscriptUserInputRow,
};
use nexus_pty::{ComposerDraftState, TerminalWriter};
use nexus_store::repos::daemon_state::PendingPromptReceipt;
use nexus_store::repos::{
    AgentRuntimes, Agents, CommandIntents, CommandQueue, NewAgent, NewAgentRuntime,
};
use nexus_store::Store;

const RULE: &str = "────────────────────────────────────────────────────────────";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum T1021OnEnter {
    Accept,
    Queue,
}

#[derive(Default)]
struct T1021FakeState {
    composer: String,
    use_nbsp_prompt: bool,
    queue: Vec<String>,
    submitted_log: Vec<String>,
    pasted_log: Vec<String>,
    escapes: usize,
    enters: usize,
    pastes: usize,
    escape_moves_queue_to_composer: bool,
    collapse_on_escape: Option<String>,
}

struct T1021FakeClaude {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    state: Mutex<T1021FakeState>,
    on_enter: Mutex<T1021OnEnter>,
    collapse_paste: Mutex<bool>,
    completion: OnceLock<Arc<ClaudeTurnCompletion>>,
    native_session: Mutex<String>,
    screen: OnceLock<Weak<ScreenModelBackend>>,
    /// If true, on Enter in `Accept` mode, automatically synthesize a transcript user row
    /// (simulating Claude accepting the prompt into its transcript/hook log).
    auto_accept_in_completion: AtomicBool,
    next_offset: AtomicUsize,
}

impl T1021FakeClaude {
    fn paint(&self) {
        let state = self.state.lock().unwrap();
        let mut frame = String::from("\x1b[2J\x1b[H● earlier reply\r\n\r\n");
        let mut row = 3;
        for entry in &state.queue {
            let first = entry.lines().next().unwrap_or_default();
            frame.push_str(&format!(
                "❯ {first}\r\n  ⎿  Queued · ctrl+enter to send now\r\n"
            ));
            row += 2;
        }
        if !state.queue.is_empty() {
            frame.push_str("\r\n✶ Caramelizing…\r\n");
            row += 2;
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
        let sep = if state.use_nbsp_prompt { "\u{a0}" } else { " " };
        let (first, rest) = match lines.split_first() {
            Some((first, rest)) => (format!("{sep}{first}"), rest.to_vec()),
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
        let _ = self.output.send(frame.into_bytes());
    }

    fn show(&self, change: impl FnOnce(&mut T1021FakeState)) {
        change(&mut self.state.lock().unwrap());
        self.paint();
    }

    fn snapshot<T>(&self, read: impl FnOnce(&T1021FakeState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }
}

impl TerminalWriter for T1021FakeClaude {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes == b"\x1b" {
            let mut state = self.state.lock().unwrap();
            state.escapes += 1;
            if let Some(placeholder) = state.collapse_on_escape.take() {
                state.queue.clear();
                state.composer = placeholder;
            } else if state.escape_moves_queue_to_composer && !state.queue.is_empty() {
                let queued = std::mem::take(&mut state.queue);
                state.composer = queued.join("\n");
            }
            drop(state);
            self.paint();
            return Ok(());
        }
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            let text = String::from_utf8_lossy(&bytes[6..bytes.len() - 6])
                .trim_end_matches(['\n', '\r'])
                .replace('\r', "\n");
            {
                let mut state = self.state.lock().unwrap();
                state.pastes += 1;
                state.pasted_log.push(text.clone());
                state.composer = text;
            }
            self.paint();
            if *self.collapse_paste.lock().unwrap() {
                std::thread::sleep(Duration::from_millis(20));
                self.state.lock().unwrap().composer = "[Pasted text #1 +5 lines]".into();
                self.paint();
            }
            return Ok(());
        }
        match bytes {
            b"\r" => {
                let mode = *self.on_enter.lock().unwrap();
                let mut submitted_entry = None;
                {
                    let mut state = self.state.lock().unwrap();
                    state.enters += 1;
                    let entry = std::mem::take(&mut state.composer);
                    match mode {
                        T1021OnEnter::Accept => {
                            state.submitted_log.push(entry.clone());
                            submitted_entry = Some(entry);
                        }
                        T1021OnEnter::Queue => {
                            state.queue.push(entry);
                        }
                    }
                }
                self.paint();
                if let (Some(text), Some(completion)) = (submitted_entry, self.completion.get()) {
                    if self.auto_accept_in_completion.load(Ordering::SeqCst) {
                        let completion = completion.clone();
                        let sid = self.native_session.lock().unwrap().clone();
                        let offset = self.next_offset.fetch_add(100, Ordering::SeqCst) as u64 + 100;
                        let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
                        let pid = format!("prompt_{offset}");
                        tokio::spawn(async move {
                            let hook = ClaudeHookRecord {
                                end_offset: offset,
                                hook_at_ms: Some(now_ms),
                                session_id: Some(sid.clone()),
                                prompt_id: Some(pid),
                                kind: Some("UserPromptSubmit".into()),
                                valid: true,
                                prompt: Some(text.clone()),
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
                                    session_id: Some(sid),
                                    text,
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
                return Ok(());
            }
            b"\x01" | b"\x0b" | b"\x15" | b"\x7f" => {
                if bytes != b"\x01" {
                    let mut state = self.state.lock().unwrap();
                    state.composer.clear();
                }
                self.paint();
            }
            _ => {}
        }
        Ok(())
    }
}

struct T1021Terminal(Arc<T1021FakeClaude>);
impl TerminalBackend for T1021Terminal {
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
        Some((120, 38))
    }
}

struct AliveDummyInput;
#[async_trait]
impl HarnessInput for AliveDummyInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

struct T1021Rig {
    fake: Arc<T1021FakeClaude>,
    screen: Arc<ScreenModelBackend>,
    completion: Arc<ClaudeTurnCompletion>,
    harness: Arc<ClaudeNativeHarness>,
    raw_input: Arc<ClaudeRawPtyInput>,
    _keepalive: tokio::sync::broadcast::Receiver<Vec<u8>>,
}

async fn make_t1021_rig(on_enter: T1021OnEnter, auto_accept: bool) -> T1021Rig {
    let (output, keepalive) = tokio::sync::broadcast::channel(256);
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native_t1021".into()), None));
    let fake = Arc::new(T1021FakeClaude {
        output,
        state: Mutex::new(T1021FakeState {
            use_nbsp_prompt: true,
            ..Default::default()
        }),
        on_enter: Mutex::new(on_enter),
        collapse_paste: Mutex::new(false),
        completion: OnceLock::new(),
        native_session: Mutex::new("native_t1021".into()),
        screen: OnceLock::new(),
        auto_accept_in_completion: AtomicBool::new(auto_accept),
        next_offset: AtomicUsize::new(0),
    });
    let _ = fake.completion.set(completion.clone());
    let screen = ScreenModelBackend::wrap(Arc::new(T1021Terminal(fake.clone())));
    let _ = fake.screen.set(Arc::downgrade(&screen));
    let screen_for_queue = screen.clone();
    completion.set_queue_rows_probe(Arc::new(move || {
        super::super::native_queue_rows(&screen_for_queue, TuiSubmitStrategy::Claude)
    }));
    let screen_for_composer = screen.clone();
    completion.set_composer_probe(Arc::new(move |text: &str| {
        super::super::composer_shows_queued_text(&screen_for_composer, text)
    }));
    let screen_for_keys = screen.clone();
    completion.set_key_seq_probe(Arc::new(move || screen_for_keys.key_seq()));

    fake.paint();
    for _ in 0..200 {
        if screen.contents().contains(RULE) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let raw_input = Arc::new(ClaudeRawPtyInput {
        input: Arc::new(AliveDummyInput),
        terminal: screen.clone(),
        completion: completion.clone(),
    });
    let harness = Arc::new(ClaudeNativeHarness {
        input: raw_input.clone(),
        completion: completion.clone(),
    });

    T1021Rig {
        fake,
        screen,
        completion,
        harness,
        raw_input,
        _keepalive: keepalive,
    }
}

fn fast_timing() -> DeliveryTiming {
    DeliveryTiming {
        prompt_ready: Duration::from_secs(2),
        typing_quiet: Duration::from_millis(50),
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
struct RecordingAcceptance {
    accepted_count: AtomicUsize,
    interrupted_reasons: Mutex<Vec<String>>,
    unknown_reasons: Mutex<Vec<String>>,
}

#[async_trait]
impl nexus_pty::TurnAcceptanceObserver for RecordingAcceptance {
    async fn accepted(&self) {
        self.accepted_count.fetch_add(1, Ordering::SeqCst);
    }

    async fn delivery_unknown(&self, reason: &str) {
        self.unknown_reasons
            .lock()
            .unwrap()
            .push(reason.to_string());
    }

    async fn input_interrupted(&self, reason: &str) {
        self.interrupted_reasons
            .lock()
            .unwrap()
            .push(reason.to_string());
    }
}

async fn submit_claude_transcript(
    completion: &ClaudeTurnCompletion,
    session_id: &str,
    prompt_id: &str,
    text: &str,
    offset: u64,
) {
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    let hook = ClaudeHookRecord {
        end_offset: offset,
        hook_at_ms: Some(now_ms),
        session_id: Some(session_id.to_string()),
        prompt_id: Some(prompt_id.to_string()),
        kind: Some("UserPromptSubmit".into()),
        valid: true,
        prompt: Some(text.to_string()),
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
            session_id: Some(session_id.to_string()),
            text: text.to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some(format!("uuid_{offset}")),
        raw_timestamp: None,
        timestamp: None,
    };
    completion.accept_transcript_input_rows(&[row]).await;
}

// =========================================================================
// 1. Strict matching & normalization unit tests
// =========================================================================

#[test]
fn t1021_matches_single_line_nbsp_space_and_trailing_newline() {
    assert!(matches_interrupted_claude_composer_text(
        "hello world",
        "\u{a0}hello world"
    ));
    assert!(matches_interrupted_claude_composer_text(
        "hello world\n",
        "\u{a0}hello world\n"
    ));
    assert!(matches_interrupted_claude_composer_text(
        "hello world",
        " hello world"
    ));
    assert!(matches_interrupted_claude_composer_text(
        "hello world",
        "hello world"
    ));
    assert!(matches_interrupted_claude_composer_text(
        " leading space",
        "\u{a0} leading space"
    ));
    assert!(matches_interrupted_claude_composer_text(
        " leading space",
        " leading space"
    ));
}

#[test]
fn t1021_matches_multiline_two_space_continuation_and_blank_lines() {
    let raw =
        "<nexus from=\"trisha\" id=\"m_1\">\nline one\n\n  indented line\nline four\n</nexus>";
    let box_nbsp = "\u{a0}<nexus from=\"trisha\" id=\"m_1\">\n  line one\n\n    indented line\n  line four\n  </nexus>";
    assert!(matches_interrupted_claude_composer_text(raw, box_nbsp));

    // Trailing spaces trimmed by terminal screen on empty rows also match.
    let box_space = "<nexus from=\"trisha\" id=\"m_1\">\n  line one\n\n    indented line\n  line four\n  </nexus>";
    assert!(matches_interrupted_claude_composer_text(raw, box_space));
}

#[test]
fn t1021_matches_soft_wrapped_long_lines_and_preserves_indents() {
    let raw = "first line\n  alpha beta gamma delta epsilon zeta";
    // Claude wraps line 1 at word boundary with `"  "` continuation indent on every visual line.
    let box_wrapped = "\u{a0}first line\n    alpha beta gamma\n  delta epsilon zeta";
    assert!(matches_interrupted_claude_composer_text(raw, box_wrapped));

    // Mid-word wrap also matches.
    let raw_word = "abcdefghijklmnopqrstuvwxyz0123456789";
    let box_mid = "\u{a0}abcdefghijkl\n  mnopqrstuvwx\n  yz0123456789";
    assert!(matches_interrupted_claude_composer_text(raw_word, box_mid));
}

#[test]
fn t1021_rejects_human_edits_and_broken_indents() {
    let raw = "check the build\n  and report back";
    // Appended character/word
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\n  and report back!"
    ));
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\n  and report back please"
    ));
    // Deleted character
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the buil\n  and report back"
    ));
    // Modified line
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the tests\n  and report back"
    ));
    // Missing Claude 2-space continuation indent on line 1
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\nand report back"
    ));
    // Missing original 2-space indent inside line 1 (`  ` instead of `    `)
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\n  and report back"
            .replace("    ", "  ")
            .as_str()
    ));
    // Note: above line 1 had original 2 spaces so Claude renders 4 spaces (`    and report back`):
    assert!(matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\n    and report back"
    ));
    // Inserted extra blank line
    assert!(!matches_interrupted_claude_composer_text(
        raw,
        "\u{a0}check the build\n\n    and report back"
    ));
}

#[test]
fn t1021_is_sole_paste_placeholder_checks_exact_placeholder_only() {
    let sole = format!("{RULE}\n❯\u{a0}[Pasted text #1 +5 lines]\n{RULE}\n");
    assert!(TuiSubmitStrategy::Claude.is_sole_paste_placeholder(&sole, &sole));

    let edited = format!("{RULE}\n❯\u{a0}[Pasted text #1 +5 lines] wait\n{RULE}\n");
    assert!(!TuiSubmitStrategy::Claude.is_sole_paste_placeholder(&edited, &edited));

    let extra_line = format!("{RULE}\n❯\u{a0}[Pasted text #1 +5 lines]\n  draft\n{RULE}\n");
    assert!(!TuiSubmitStrategy::Claude.is_sole_paste_placeholder(&extra_line, &extra_line));
}

#[tokio::test]
async fn t1021_completed_reply_clears_interrupted_eligibility_for_identical_draft() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let observer = Arc::new(RecordingAcceptance::default());
    let reg = rig
        .completion
        .register_accepted_input("identical draft text", observer);
    reg.mark_delivered_to_tui(false);
    submit_claude_transcript(
        &rig.completion,
        "native_t1021",
        "p_done",
        "identical draft text",
        10,
    )
    .await;

    // Assistant reply activity arrives, then Stop completes cleanly.
    rig.completion
        .observe_forwarder_stats(&ClaudeForwarderStats {
            text_events: 1,
            ..Default::default()
        });
    let stop = ClaudeHookRecord {
        end_offset: 20,
        hook_at_ms: Some(100),
        session_id: Some("native_t1021".into()),
        prompt_id: Some("p_done".into()),
        kind: Some("Stop".into()),
        valid: true,
        prompt: None,
        agent_id: None,
        agent_type: None,
        agent_transcript_path: None,
        model: None,
        task: None,
        model_switch: None,
    };
    rig.completion.observe_hooks(&[stop], Some(20), true);

    assert_eq!(
        rig.completion
            .match_interrupted_readable("\u{a0}identical draft text"),
        None,
        "completed reply must permanently clear interrupted eligibility"
    );
}

#[tokio::test]
async fn t1021_collapsed_placeholder_matches_only_with_unchanged_key_seq() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let reg = rig.completion.register_bus_accepted_input(
        "<nexus id=\"m_big\">line1\nline2</nexus>",
        Arc::new(RecordingAcceptance::default()),
    );
    reg.mark_delivered_to_tui(false);
    let key_at_stop = rig.screen.key_seq();
    rig.completion.mark_interrupted_on_stop(Some(key_at_stop));

    let matched = rig
        .completion
        .match_interrupted_placeholder(rig.screen.key_seq())
        .expect("sole paste placeholder matches immediately after Stop");
    assert_eq!(matched.origin, DeliveredPromptOrigin::Bus);

    // Human keystroke after Stop must fail closed!
    TerminalBackend::record_key_input(rig.screen.as_ref());
    assert_eq!(
        rig.completion
            .match_interrupted_placeholder(rig.screen.key_seq()),
        None,
        "key_seq advance after Stop must fail closed"
    );
}

// =========================================================================
// 2. Interrupted Bus deliveries (DM & channel/thread, Case a & b, placeholder)
// =========================================================================

#[tokio::test]
async fn t1021_interrupted_bus_dm_post_submit_clears_and_redelivers_a_then_b() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let msg_a =
        "<nexus from=\"trisha\" kind=\"dm\" id=\"m_dm_a\">run task A\n  with detail</nexus>";
    let msg_b = "<nexus from=\"trisha\" kind=\"dm\" id=\"m_dm_b\">run task B</nexus>";

    let obs_a = Arc::new(RecordingAcceptance::default());
    let res_a = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
    )
    .await
    .expect("A submit timeout")
    .expect("A submitted");
    assert!(matches!(
        res_a,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 1);

    // Clear auto-recorded submissions before Stop simulation so we observe exact order around Stop.
    // Before Claude replies, Stop interrupts A and Claude puts A back in the composer!
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| {
        s.composer = msg_a.to_string();
    });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Next bus delivery B arrives.
    let obs_b = Arc::new(RecordingAcceptance::default());
    let res_b = tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B submit timeout")
    .expect("B submitted");
    assert!(matches!(
        res_b,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        obs_a.accepted_count.load(Ordering::SeqCst),
        1,
        "A accepted event not duplicated"
    );

    // Verify order: A, A (re-delivered), B (never A, B, A!).
    let submitted = rig.fake.snapshot(|s| s.submitted_log.clone());
    assert_eq!(
        submitted,
        vec![msg_a, msg_a, msg_b],
        "order must stay A -> B, never A, B, A"
    );
    assert!(
        rig.screen.saved_drafts().is_empty(),
        "interrupted bus delivery must NEVER be saved to manual_drafts"
    );
    let (full, non_dim) = rig.screen.draft_panes_for(TuiSubmitStrategy::Claude);
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty,
        "composer must end empty"
    );
}

#[tokio::test]
async fn t1021_interrupted_bus_channel_native_queued_releases_and_redelivers_a_then_b() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, true).await;
    let msg_a = "<nexus from=\"trisha\" kind=\"channel\" thread=\"t_1\" id=\"m_ch_a\">first channel msg\nline 2</nexus>";
    let msg_b = "<nexus from=\"trisha\" kind=\"channel\" thread=\"t_1\" id=\"m_ch_b\">second channel msg</nexus>";

    let obs_a = Arc::new(RecordingAcceptance::default());
    let admission_a = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
    )
    .await
    .expect("A queue timeout")
    .expect("A queued");
    let settlement_a = match admission_a {
        nexus_contracts::BusPromptAdmission::NativeQueued(s) => s,
        other => panic!("expected NativeQueued, got {other:?}"),
    };
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 0);

    // Stop pops A back into the composer (Escape only, never presses Enter on Stop).
    rig.fake.show(|s| s.escape_moves_queue_to_composer = true);
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(rig.fake.snapshot(|s| (s.escapes, s.enters)), (1, 1));
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), msg_a);

    // Now Claude is ready to accept the next submits (e.g. turn ended after Stop).
    *rig.fake.on_enter.lock().unwrap() = T1021OnEnter::Accept;

    let obs_b = Arc::new(RecordingAcceptance::default());
    let admission_b = tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B submit timeout")
    .expect("B submitted");
    assert!(matches!(
        admission_b,
        nexus_contracts::BusPromptAdmission::Submitted
    ));

    // A's retained settlement resolves Ok(()) once A is re-delivered and accepted!
    tokio::time::timeout(Duration::from_secs(3), settlement_a)
        .await
        .expect("settlement_a timeout")
        .expect("A settlement must resolve Ok");
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);

    let submitted = rig.fake.snapshot(|s| s.submitted_log.clone());
    assert_eq!(submitted, vec![msg_a, msg_b], "order must be A then B");
    assert!(
        rig.screen.saved_drafts().is_empty(),
        "interrupted queued bus prompt must NOT be saved to manual_drafts"
    );
    let (full, non_dim) = rig.screen.draft_panes_for(TuiSubmitStrategy::Claude);
    assert_eq!(
        TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim),
        ComposerDraftState::Empty
    );
}

#[tokio::test]
async fn t1021_interrupted_bus_collapsed_placeholder_clears_and_redelivers_or_fails_closed_on_key()
{
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let msg_a =
        "<nexus from=\"trisha\" id=\"m_ph_a\">big payload\nline2\nline3\nline4\nline5</nexus>";
    let msg_b = "<nexus from=\"trisha\" id=\"m_ph_b\">follow up B</nexus>";

    let obs_a = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
    )
    .await
    .expect("A timeout")
    .expect("A submitted");

    // Stop occurs and Claude restores A as a collapsed paste placeholder.
    rig.fake
        .show(|s| s.collapse_on_escape = Some("[Pasted text #1 +5 lines]".into()));
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 1. If a human keystroke occurred after Stop, deliver_headed_prompt must fail closed as Uncertain.
    TerminalBackend::record_key_input(rig.screen.as_ref());
    tokio::time::sleep(Duration::from_millis(60)).await;
    let obs_fail = Arc::new(RecordingAcceptance::default());
    let err = tokio::time::timeout(
        Duration::from_secs(3),
        deliver_headed_prompt(
            &DeliveryTarget {
                input: rig.raw_input.as_ref(),
                terminal: rig.screen.as_ref(),
                owner: rig.completion.as_ref(),
                strategy: TuiSubmitStrategy::Claude,
                append_trailing_newline: true,
                label: "t1021",
                yields_to_operator: true,
            },
            msg_b,
            &DeliveryEvidence {
                accepted: &|| false,
                native_queue: true,
                receipt_kind: InputReceiptKind::bus_from_envelope(msg_b),
            },
            DeliveryTiming {
                prompt_ready: Duration::from_millis(120),
                ..fast_timing()
            },
        ),
    )
    .await
    .expect("fail-closed timeout")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err).is_some(),
        "human key after Stop must fail closed as Uncertain: {err}"
    );
    drop(obs_fail);

    // 2. Now reset with a fresh un-keyed interrupt -> placeholder matches, clears, and delivers A then B!
    let rig2 = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let obs_a2 = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(3),
        rig2.harness
            .submit_bus_prompt_observed(msg_a, obs_a2.clone()),
    )
    .await
    .expect("A2 timeout")
    .expect("A2 submitted");
    rig2.fake
        .show(|s| s.collapse_on_escape = Some("[Pasted text #1 +5 lines]".into()));
    tokio::time::timeout(Duration::from_secs(3), rig2.harness.interrupt_active_turn())
        .await
        .expect("stop2 timeout")
        .expect("stop2 ok");
    tokio::time::sleep(Duration::from_millis(40)).await;

    let obs_b2 = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig2.harness
            .submit_bus_prompt_observed(msg_b, obs_b2.clone()),
    )
    .await
    .expect("B2 timeout")
    .expect("B2 submitted");

    let submitted = rig2.fake.snapshot(|s| s.submitted_log.clone());
    assert_eq!(submitted, vec![msg_a, msg_a, msg_b]);
    assert!(rig2.screen.saved_drafts().is_empty());
}

#[tokio::test]
async fn t1021_write_headed_raw_prompt_with_recovery_redelivers_interrupted_bus_first() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let msg_a = "<nexus from=\"trisha\" id=\"m_raw_a\">raw A</nexus>";
    let msg_b = "<nexus from=\"trisha\" id=\"m_raw_b\">raw B</nexus>";

    let reg = rig
        .completion
        .register_bus_accepted_input(msg_a, Arc::new(RecordingAcceptance::default()));
    reg.mark_delivered_to_tui(false);
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| s.composer = msg_a.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    let config = HeadedDeliveryConfig {
        prompt_ready_timeout: Duration::from_secs(2),
        paste_commit_timeout: Duration::from_secs(2),
        submit_verify_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(10),
        submit_retry: Duration::from_millis(150),
        typing_quiet_window: Duration::from_millis(50),
        restore_empty_timeout: Duration::from_secs(1),
    };
    tokio::time::timeout(
        Duration::from_secs(4),
        write_headed_raw_prompt_with_recovery(
            rig.raw_input.as_ref(),
            rig.screen.as_ref(),
            rig.completion.as_ref(),
            ClaudeRawPtyInput::COMPOSER_PROFILE,
            msg_b,
            true,
            config,
            None,
            None,
            BusRecoveryTiming::default(),
        ),
    )
    .await
    .expect("write_headed_raw_prompt_with_recovery timeout")
    .expect("raw recovery ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a, msg_b]
    );
    assert!(rig.screen.saved_drafts().is_empty());
}

// =========================================================================
// 3. Interrupted raw operator prompt -> dropped & marked interrupted
// =========================================================================

async fn setup_operator_prompt_store(
    command_id: &str,
    client_message_id: &str,
    session_id: &str,
    text: &str,
) -> (
    Arc<Store>,
    crate::daemon::app::WsSink,
    broadcast::Receiver<nexus_contracts::Notification>,
    Arc<crate::daemon::routing::PromptDeliveryEvents>,
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_1".into(),
            project: "default".into(),
            name: Some("claude-1".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: "a_1".into(),
            harness: "claude".into(),
            transport: Some("pty".into()),
            cwd: Some("/tmp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let ws = crate::daemon::app::WsSink::new(64, Some(store.clone()));
    let rx = ws.subscribe();
    let repo = CommandIntents::new(&store);
    let intent = nexus_store::repos::NewCommandIntent {
        command_id: command_id.to_string(),
        kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
        project: "default".to_string(),
        caller_name: "operator".to_string(),
        caller_session_id: Some("local-operator".to_string()),
        caller_runtime_id: Some("local-operator".to_string()),
        caller_agent_id: None,
        caller_principal_id: None,
        caller_client_key: None,
        caller_kind: Some("human".to_string()),
        caller_tier: Some("admin".to_string()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "claude-1",
            "agentId": "a_1",
            "expectedSessionId": session_id,
            "sessionId": session_id,
            "text": text,
            "clientMessageId": client_message_id,
        })
        .to_string(),
        created_at: nexus_common::now(),
    };
    repo.insert_pending(intent).await.unwrap();
    let claim = repo
        .claim_next_kind(
            nexus_common::now(),
            60_000,
            nexus_store::command_kinds::harness::PROMPT,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&claim, nexus_common::now())
        .await
        .unwrap());
    let pending = PendingPromptReceipt {
        command_id: claim.command_id.clone(),
        attempt: claim.attempts,
        message_id: client_message_id.to_string(),
        session: session_id.to_string(),
        harness: "claude".to_string(),
    };
    pending.arm(&store).await.unwrap();
    let events = Arc::new(crate::daemon::routing::PromptDeliveryEvents {
        store: store.clone(),
        events: ws.clone(),
        pending,
        arm_pending: true,
        delivered: AtomicBool::new(false),
        timing: None,
    });
    (store, ws, rx, events)
}

#[tokio::test]
async fn t1021_interrupted_operator_prompt_post_submit_drops_and_marks_interrupted() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_op_1");
    transport.bind(session.clone(), rig.harness.clone());

    let op_text = "explain the auth flow\n  and middleware";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_op_1", "cm_op_1", "s_op_1", op_text).await;

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": op_text,
            "clientMessageId": "cm_op_1",
            "name": "operator",
            "kind": "local:human",
        }),
    };
    let adm = tokio::time::timeout(
        Duration::from_secs(3),
        transport.admit_operator_prompt(
            &session,
            op_text.to_string(),
            prompt_events.clone(),
            accepted_event,
        ),
    )
    .await
    .expect("admit timeout")
    .expect("admit ok");
    assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::Submitted);

    // Mark command_intents 'done' as command_worker would after Admission::Submitted.
    let claim = CommandIntents::new(&store)
        .get("cmd_op_1")
        .await
        .unwrap()
        .unwrap();
    assert!(CommandIntents::new(&store)
        .settle_prompt_claim(
            &claim,
            nexus_store::repos::PromptCommandOutcome::Completed(
                &serde_json::json!({"delivered": true, "sessionId": "s_op_1"}).to_string()
            ),
            nexus_common::now(),
        )
        .await
        .unwrap());

    // Stop interrupts before Claude replies; Claude puts op_text back in the box.
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| s.composer = op_text.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Next delivery B arrives (a bus message or new operator message).
    let next_b = "<nexus from=\"trisha\" id=\"m_after_op\">proceed with B</nexus>";
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(next_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B submitted");

    // 1. op_text was cleared, DROPPED (not re-sent), and never saved to manual_drafts.
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_text, next_b],
        "interrupted operator prompt must be dropped, never re-sent"
    );
    assert!(rig.screen.saved_drafts().is_empty());

    // 2. command_intents row is marked status = 'cancelled' with interrupted markers + bumped revision.
    let row = CommandIntents::new(&store)
        .get("cmd_op_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "cancelled");
    assert!(
        row.revision > claim.revision,
        "revision must bump for sessionQueue push"
    );
    let result_json: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result_json["interrupted"], true);
    assert_eq!(result_json["status"], "interrupted");
    assert_eq!(result_json["delivered"], false);
    assert_eq!(result_json["clientMessageId"], "cm_op_1");
    let err_json: serde_json::Value =
        serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_json["reason"], "interrupted");

    // command_intent_events trigger recorded 'cancelled'.
    let mut evt_rows = store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_op_1' ORDER BY seq DESC LIMIT 1",
            (),
        )
        .await
        .unwrap();
    let latest_state: String = evt_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(latest_state, "cancelled");

    // 3. WsEvent::AgentUpdate TurnEnd with status: "interrupted" and clientMessageId emitted!
    let mut saw_interrupted_turn_end = false;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            session_id,
            kind: AgentUpdateKind::TurnEnd,
            data,
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            if session_id == session
                && data.get("status") == Some(&serde_json::json!("interrupted"))
            {
                assert_eq!(data["reason"], "interrupted");
                assert_eq!(data["clientMessageId"], "cm_op_1");
                saw_interrupted_turn_end = true;
            }
        }
    }
    assert!(
        saw_interrupted_turn_end,
        "must emit WsEvent::AgentUpdate TurnEnd with status: interrupted and clientMessageId"
    );
}

#[tokio::test]
async fn t1021_interrupted_operator_prompt_native_queued_drops_without_delivery_unknown() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_op_nq");
    transport.bind(session.clone(), rig.harness.clone());

    let op_text = "queued lens prompt";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_op_nq", "cm_op_nq", "s_op_nq", op_text).await;

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": op_text,
            "clientMessageId": "cm_op_nq",
        }),
    };
    let adm = tokio::time::timeout(
        Duration::from_secs(3),
        transport.admit_operator_prompt(
            &session,
            op_text.to_string(),
            prompt_events.clone(),
            accepted_event,
        ),
    )
    .await
    .expect("admit timeout")
    .expect("admit ok");
    assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::NativeQueued);

    // Settle command_intents as native_queued (just like routing + command_worker).
    let claim = CommandIntents::new(&store)
        .get("cmd_op_nq")
        .await
        .unwrap()
        .unwrap();
    assert!(CommandIntents::new(&store)
        .settle_prompt_claim(
            &claim,
            nexus_store::repos::PromptCommandOutcome::Completed(
                &serde_json::json!({
                    "delivered": false,
                    "accepted": true,
                    "receipt": "native_queued",
                    "sessionId": "s_op_nq",
                    "clientMessageId": "cm_op_nq"
                })
                .to_string()
            ),
            nexus_common::now(),
        )
        .await
        .unwrap());

    // Stop pops queued operator prompt back into composer.
    rig.fake.show(|s| s.escape_moves_queue_to_composer = true);
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), op_text);

    // Switch FakeClaude to Accept and send next prompt B.
    *rig.fake.on_enter.lock().unwrap() = T1021OnEnter::Accept;
    let next_b = "<nexus from=\"trisha\" id=\"m_after_nq\">next B</nexus>";
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(next_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B submitted");

    assert_eq!(rig.fake.snapshot(|s| s.submitted_log.clone()), vec![next_b]);
    assert!(rig.screen.saved_drafts().is_empty());

    let row = CommandIntents::new(&store)
        .get("cmd_op_nq")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "cancelled");
    let queue_snap = CommandQueue::new(&store)
        .snapshot_for_requester(
            Some("claude-1"),
            Some(&AgentId("a_1".into())),
            Some("s_op_nq"),
            &[SessionId("s_op_nq".into())],
            None,
        )
        .await
        .unwrap();
    let entry = queue_snap
        .commands
        .iter()
        .find(|e| e.command_id == "cmd_op_nq")
        .unwrap();
    assert_eq!(entry.state, CommandQueueState::Cancelled);
    assert_eq!(
        entry.native_queued, None,
        "must no longer show native_queued"
    );

    // Allow watch_operator_receipt task a tick to ensure it exited cleanly without recording delivery_unknown!
    tokio::time::sleep(Duration::from_millis(50)).await;
    let unknown_count: i64 = store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM daemon_state WHERE key LIKE 'delivery_unknown:%'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(
        unknown_count, 0,
        "dropped interrupted operator prompt must not record delivery_unknown"
    );

    let mut saw_turn_end = false;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            if data.get("status") == Some(&serde_json::json!("interrupted")) {
                assert_eq!(data["clientMessageId"], "cm_op_nq");
                saw_turn_end = true;
            }
        }
    }
    assert!(saw_turn_end);
}

// =========================================================================
// 4. Genuine human drafts still saved, preserved, and restored around B
// =========================================================================

#[tokio::test]
async fn t1021_genuine_human_draft_after_completed_reply_is_preserved_around_b() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let prompt_a = "identical text";
    let obs_a = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness
            .submit_prompt_observed(prompt_a, obs_a.clone(), false),
    )
    .await
    .expect("A timeout")
    .expect("A submitted");

    // Claude replies and Stop completes normally.
    rig.completion
        .observe_forwarder_stats(&ClaudeForwarderStats {
            text_events: 1,
            ..Default::default()
        });
    rig.completion.observe_hooks(
        &[ClaudeHookRecord {
            end_offset: 999,
            hook_at_ms: Some(100),
            session_id: Some("native_t1021".into()),
            prompt_id: None,
            kind: Some("Stop".into()),
            valid: true,
            prompt: None,
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
        }],
        Some(999),
        true,
    );

    // Human manually types the EXACT SAME text in the composer as a draft!
    rig.fake.show(|s| s.composer = prompt_a.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    let msg_b = "<nexus from=\"trisha\" id=\"m_human_b\">bus B</nexus>";
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B submitted");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![prompt_a, msg_b],
        "genuine human draft must NOT be re-submitted or dropped"
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        prompt_a,
        "genuine human draft must be restored into the composer after B"
    );
    assert!(rig.screen.saved_drafts().is_empty());
}

#[tokio::test]
async fn t1021_human_edited_interrupted_prompt_is_preserved_as_human_draft() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let msg_a = "<nexus from=\"trisha\" id=\"m_edit_a\">draft base</nexus>";
    let obs_a = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
    )
    .await
    .expect("A timeout")
    .expect("A submitted");

    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    // Human edited the restored prompt!
    let edited = format!("{msg_a} plus human edit");
    rig.fake.show(|s| s.composer = edited.clone());
    tokio::time::sleep(Duration::from_millis(40)).await;

    let msg_b = "<nexus from=\"trisha\" id=\"m_edit_b\">bus B</nexus>";
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B submitted");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a, msg_b],
        "human-edited text must NOT be treated as unmodified interrupted prompt"
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        rig.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        edited,
        "human-edited draft must be restored around B"
    );
    assert!(rig.screen.saved_drafts().is_empty());
}

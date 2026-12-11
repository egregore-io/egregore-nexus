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
use crate::daemon::interrupted_prompt::DeliveredPromptOrigin;
use nexus_common::input_receipt::InputReceiptKind;
use nexus_contracts::{AgentId, AgentUpdateKind, CommandQueueState, SessionId, WsEvent};
use nexus_harness_claude::native::forwarder::{ClaudeForwarderStats, ClaudeHookObservationSink};
use nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text;
use nexus_harness_claude::native::transcript::{
    parse_hook_record, ClaudeHookRecord, TranscriptUserInput, TranscriptUserInputRow,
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
    send_now: usize,
    escape_moves_queue_to_composer: bool,
    escape_returns_last_submitted_to_composer: bool,
    footer_busy: bool,
    collapse_on_escape: Option<String>,
    clear_notify: Option<Arc<tokio::sync::Notify>>,
    clear_writes: usize,
    partial_clear_once: Option<String>,
}

type HeldEscapeAckGate = (
    Arc<tokio::sync::Notify>,
    tokio::sync::oneshot::Receiver<Result<(), nexus_pty::PtyError>>,
);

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
    /// If true, on Enter in `Accept` mode when `auto_accept_in_completion` is false, emit ONLY
    /// `UserPromptSubmit` hook (without `.jsonl` transcript row) so the input enters
    /// `wait_operator_accepted`.
    hook_only_on_enter: AtomicBool,
    next_offset: AtomicUsize,
    held_escape_ack: Mutex<Option<HeldEscapeAckGate>>,
    held_paste_ack: Mutex<Option<HeldEscapeAckGate>>,
    held_clear_ack: Mutex<Option<HeldEscapeAckGate>>,
    immediate_hook_on_enter_log: Mutex<Option<std::path::PathBuf>>,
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
        if state.footer_busy {
            frame.push_str("  ⏵⏵ auto mode on (shift+tab to cycle) · esc to interrupt");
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

    fn show(&self, change: impl FnOnce(&mut T1021FakeState)) {
        change(&mut self.state.lock().unwrap());
        self.paint();
    }

    fn snapshot<T>(&self, read: impl FnOnce(&T1021FakeState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }

    fn emit_user_prompt_submit_hook(&self, prompt: &str) {
        let completion = self.completion.get().expect("completion bound").clone();
        let sid = self.native_session.lock().unwrap().clone();
        let offset = self.next_offset.fetch_add(100, Ordering::SeqCst) as u64 + 100;
        let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
        let hook = ClaudeHookRecord {
            end_offset: offset,
            hook_at_ms: Some(now_ms),
            session_id: Some(sid),
            prompt_id: Some(format!("prompt_{offset}")),
            kind: Some("UserPromptSubmit".into()),
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: Some(prompt.to_string()),
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
        };
        completion.observe_hooks(&[hook], Some(offset), true);
    }

    fn emit_stop_hook(&self) {
        let completion = self.completion.get().expect("completion bound").clone();
        let sid = self.native_session.lock().unwrap().clone();
        let offset = self.next_offset.fetch_add(100, Ordering::SeqCst) as u64 + 100;
        let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
        let hook = ClaudeHookRecord {
            end_offset: offset,
            hook_at_ms: Some(now_ms),
            session_id: Some(sid),
            prompt_id: None,
            kind: Some("Stop".into()),
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: None,
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
        };
        completion.observe_hooks(&[hook], Some(offset), true);
    }
}

fn append_hook_log_row(
    path: &std::path::Path,
    value: &serde_json::Value,
) -> (u64, ClaudeHookRecord) {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    let line = format!("{value}\n");
    file.write_all(line.as_bytes()).unwrap();
    file.flush().unwrap();
    let end_offset = file.metadata().unwrap().len();
    let hook = parse_hook_record(value, end_offset);
    (end_offset, hook)
}

impl TerminalWriter for T1021FakeClaude {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes == b"\x1b" {
            let mut state = self.state.lock().unwrap();
            state.escapes += 1;
            if let Some(placeholder) = state.collapse_on_escape.take() {
                state.queue.clear();
                state.composer = placeholder;
            } else if state.escape_returns_last_submitted_to_composer {
                state.footer_busy = false;
                if let Some(last) = state.submitted_log.last().cloned() {
                    state.composer = last;
                }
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
                let immediate_log = self.immediate_hook_on_enter_log.lock().unwrap().clone();
                if let (Some(text), Some(completion)) = (submitted_entry, self.completion.get()) {
                    if let Some(hook_log_path) = immediate_log {
                        let completion = completion.clone();
                        let sid = self.native_session.lock().unwrap().clone();
                        let offset_seq = self.next_offset.fetch_add(100, Ordering::SeqCst) + 100;
                        let pid = format!("genuine_{offset_seq}");
                        let (end_offset, hook) = append_hook_log_row(
                            &hook_log_path,
                            &serde_json::json!({
                                "event": "UserPromptSubmit",
                                "session_id": sid,
                                "prompt_id": pid,
                                "prompt": text,
                            }),
                        );
                        let row_ns = nexus_common::time::now_ns();
                        let at_ms = u64::try_from(row_ns.div_euclid(1_000_000)).ok();
                        let row = TranscriptUserInputRow {
                            input: TranscriptUserInput {
                                end_offset,
                                session_id: Some(sid),
                                text,
                                at_ms,
                            },
                            uuid: Some(format!("uuid_{pid}")),
                            raw_timestamp: Some(nexus_common::time::format_rfc3339_ns(row_ns)),
                            timestamp: Some(
                                nexus_common::input_receipt::RowTimestamp::from_unix_ns(
                                    row_ns, true,
                                ),
                            ),
                        };
                        tokio::spawn(async move {
                            completion.observe_hooks(&[hook], Some(end_offset), true);
                            completion.accept_transcript_input_rows(&[row]).await;
                        });
                        return Ok(());
                    }
                    let auto_accept = self.auto_accept_in_completion.load(Ordering::SeqCst);
                    let hook_only = !auto_accept && self.hook_only_on_enter.load(Ordering::SeqCst);
                    if auto_accept || hook_only {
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
                                source: None,
                                trigger: None,
                                custom_instructions: None,
                                valid: true,
                                prompt: Some(text.clone()),
                                agent_id: None,
                                agent_type: None,
                                agent_transcript_path: None,
                                model: None,
                                task: None,
                                model_switch: None,
                                background_tasks: None,
                            };
                            completion.observe_hooks(&[hook], Some(offset), true);
                            if auto_accept {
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
                            }
                        });
                    }
                }
                return Ok(());
            }
            b"\x18\x13" => {
                let mut submitted_entry = None;
                {
                    let mut state = self.state.lock().unwrap();
                    if !state.queue.is_empty() {
                        state.send_now += 1;
                        let entry = state.queue.remove(0);
                        state.submitted_log.push(entry.clone());
                        submitted_entry = Some(entry);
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
                                source: None,
                                trigger: None,
                                custom_instructions: None,
                                valid: true,
                                prompt: Some(text.clone()),
                                agent_id: None,
                                agent_type: None,
                                agent_transcript_path: None,
                                model: None,
                                task: None,
                                model_switch: None,
                                background_tasks: None,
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
                let mut state = self.state.lock().unwrap();
                state.clear_writes += 1;
                if bytes != b"\x01" {
                    if let Some(remainder) = state.partial_clear_once.take() {
                        state.composer = remainder;
                    } else {
                        state.composer.clear();
                    }
                    if let Some(notify) = state.clear_notify.clone() {
                        notify.notify_waiters();
                    }
                }
                drop(state);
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
    fn begin_automated_delivery_write(
        &self,
        bytes: &[u8],
        _expected_mux_viewer_seq: u64,
    ) -> nexus_pty::PendingAutomatedWrite {
        if bytes == b"\x1b" {
            if let Some((written_notify, rx)) = self.0.held_escape_ack.lock().unwrap().take() {
                let res = self.0.write_bytes(bytes).map_err(nexus_pty::PtyError::Io);
                written_notify.notify_waiters();
                return nexus_pty::PendingAutomatedWrite::Async(Box::pin(async move {
                    match rx.await {
                        Ok(Ok(())) => res,
                        Ok(Err(err)) => Err(err),
                        Err(_) => res,
                    }
                }));
            }
        }
        if bytes.starts_with(b"\x1b[200~") {
            if let Some((written_notify, rx)) = self.0.held_paste_ack.lock().unwrap().take() {
                let res = self.0.write_bytes(bytes).map_err(nexus_pty::PtyError::Io);
                written_notify.notify_waiters();
                return nexus_pty::PendingAutomatedWrite::Async(Box::pin(async move {
                    match rx.await {
                        Ok(Ok(())) => res,
                        Ok(Err(err)) => Err(err),
                        Err(_) => res,
                    }
                }));
            }
        }
        if bytes == b"\x0b" {
            if let Some((written_notify, rx)) = self.0.held_clear_ack.lock().unwrap().take() {
                let res = self.0.write_bytes(bytes).map_err(nexus_pty::PtyError::Io);
                written_notify.notify_waiters();
                return nexus_pty::PendingAutomatedWrite::Async(Box::pin(async move {
                    match rx.await {
                        Ok(Ok(())) => res,
                        Ok(Err(err)) => Err(err),
                        Err(_) => res,
                    }
                }));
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
        hook_only_on_enter: AtomicBool::new(false),
        next_offset: AtomicUsize::new(0),
        held_escape_ack: Mutex::new(None),
        held_paste_ack: Mutex::new(None),
        held_clear_ack: Mutex::new(None),
        immediate_hook_on_enter_log: Mutex::new(None),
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
    interrupted_reasons: Mutex<Vec<(String, bool)>>,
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

    async fn input_interrupted(&self, reason: &str, delivered: bool) -> Result<(), String> {
        self.interrupted_reasons
            .lock()
            .unwrap()
            .push((reason.to_string(), delivered));
        Ok(())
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
        source: None,
        trigger: None,
        custom_instructions: None,
        valid: true,
        prompt: Some(text.to_string()),
        agent_id: None,
        agent_type: None,
        agent_transcript_path: None,
        model: None,
        task: None,
        model_switch: None,
        background_tasks: None,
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
    assert!(matches_interrupted_composer_text(
        "hello world",
        "\u{a0}hello world"
    ));
    assert!(matches_interrupted_composer_text(
        "hello world\n",
        "\u{a0}hello world\n"
    ));
    assert!(matches_interrupted_composer_text(
        "hello world",
        " hello world"
    ));
    assert!(matches_interrupted_composer_text(
        "hello world",
        "hello world"
    ));
    assert!(matches_interrupted_composer_text(
        " leading space",
        "\u{a0} leading space"
    ));
    assert!(matches_interrupted_composer_text(
        " leading space",
        " leading space"
    ));
}

#[test]
fn t1021_matches_multiline_two_space_continuation_and_blank_lines() {
    let raw =
        "<nexus from=\"trisha\" id=\"m_1\">\nline one\n\n  indented line\nline four\n</nexus>";
    let box_nbsp = "\u{a0}<nexus from=\"trisha\" id=\"m_1\">\n  line one\n\n    indented line\n  line four\n  </nexus>";
    assert!(matches_interrupted_composer_text(raw, box_nbsp));

    // Trailing spaces trimmed by terminal screen on empty rows also match.
    let box_space = "<nexus from=\"trisha\" id=\"m_1\">\n  line one\n\n    indented line\n  line four\n  </nexus>";
    assert!(matches_interrupted_composer_text(raw, box_space));
}

#[test]
fn t1021_matches_soft_wrapped_long_lines_and_preserves_indents() {
    let raw = "first line\n  alpha beta gamma delta epsilon zeta";
    // Claude wraps line 1 at word boundary with `"  "` continuation indent on every visual line.
    let box_wrapped = "\u{a0}first line\n    alpha beta gamma\n  delta epsilon zeta";
    assert!(matches_interrupted_composer_text(raw, box_wrapped));

    // Mid-word wrap also matches.
    let raw_word = "abcdefghijklmnopqrstuvwxyz0123456789";
    let box_mid = "\u{a0}abcdefghijkl\n  mnopqrstuvwx\n  yz0123456789";
    assert!(matches_interrupted_composer_text(raw_word, box_mid));
}

#[test]
fn t1021_rejects_human_edits_and_broken_indents() {
    let raw = "check the build\n  and report back";
    // Appended character/word
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the build\n  and report back!"
    ));
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the build\n  and report back please"
    ));
    // Deleted character
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the buil\n  and report back"
    ));
    // Modified line
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the tests\n  and report back"
    ));
    // Missing Claude 2-space continuation indent on line 1
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the build\nand report back"
    ));
    // Missing original 2-space indent inside line 1 (`  ` instead of `    `)
    assert!(!matches_interrupted_composer_text(
        raw,
        "\u{a0}check the build\n  and report back"
            .replace("    ", "  ")
            .as_str()
    ));
    // Note: above line 1 had original 2 spaces so Claude renders 4 spaces (`    and report back`):
    assert!(matches_interrupted_composer_text(
        raw,
        "\u{a0}check the build\n    and report back"
    ));
    // Inserted extra blank line
    assert!(!matches_interrupted_composer_text(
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
        source: None,
        trigger: None,
        custom_instructions: None,
        valid: true,
        prompt: None,
        agent_id: None,
        agent_type: None,
        agent_transcript_path: None,
        model: None,
        task: None,
        model_switch: None,
        background_tasks: None,
    };
    rig.completion.observe_hooks(&[stop], Some(20), true);

    assert_eq!(
        rig.completion.match_interrupted_readable(
            "\u{a0}identical draft text",
            rig.screen.key_seq(),
            None
        ),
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
        .match_interrupted_placeholder(rig.screen.key_seq(), None)
        .expect("sole paste placeholder matches immediately after Stop");
    assert_eq!(matched.origin, DeliveredPromptOrigin::Bus);

    // Human keystroke after Stop must fail closed!
    TerminalBackend::record_key_input(rig.screen.as_ref());
    assert_eq!(
        rig.completion
            .match_interrupted_placeholder(rig.screen.key_seq(), None),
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

async fn add_operator_prompt_to_store(
    store: &Arc<Store>,
    ws: &crate::daemon::app::WsSink,
    command_id: &str,
    client_message_id: &str,
    session_id: &str,
    text: &str,
) -> Arc<crate::daemon::routing::PromptDeliveryEvents> {
    let _ = AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: "a_1".into(),
            harness: "claude".into(),
            transport: Some("pty".into()),
            cwd: Some("/tmp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await;
    let repo = CommandIntents::new(store);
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
    pending.arm(store).await.unwrap();
    Arc::new(crate::daemon::routing::PromptDeliveryEvents {
        store: store.clone(),
        events: ws.clone(),
        pending,
        arm_pending: true,
        delivered: AtomicBool::new(false),
        interrupted: AtomicBool::new(false),
        settlement_lock: tokio::sync::Mutex::new(()),
        timing: None,
    })
}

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
    let ws = crate::daemon::app::WsSink::new(64, Some(store.clone()));
    let rx = ws.subscribe();
    let events =
        add_operator_prompt_to_store(&store, &ws, command_id, client_message_id, session_id, text)
            .await;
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
    assert_eq!(result_json["delivered"], true);
    assert_eq!(result_json["answered"], false);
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
    let result_json: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result_json["interrupted"], true);
    assert_eq!(result_json["delivered"], false);
    assert_eq!(result_json["answered"], false);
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
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: None,
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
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

// =========================================================================
// 5. R1, R2, and R3 deterministic closure controls
// =========================================================================

#[tokio::test]
async fn t1021_r1_cancel_after_clear_and_pre_entry_refusal_preserve_bus_a_before_b_c() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let msg_a = "<nexus from=\"trisha\" id=\"m_r1_a\">priority A</nexus>";
    let msg_b = "<nexus from=\"trisha\" id=\"m_r1_b\">next B</nexus>";
    let msg_c = "<nexus from=\"trisha\" id=\"m_r1_c\">next C</nexus>";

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
    rig.fake.show(|s| s.composer = msg_a.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 1. Start B, wait until clear_composer_attempt clears A, then IMMEDIATELY cancel B!
    let cleared = Arc::new(tokio::sync::Notify::new());
    rig.fake.show(|s| s.clear_notify = Some(cleared.clone()));
    let harness_b = rig.harness.clone();
    let task_b = tokio::spawn(async move {
        let _ = harness_b
            .submit_bus_prompt_observed(msg_b, Arc::new(RecordingAcceptance::default()))
            .await;
    });
    cleared.notified().await;
    task_b.abort();
    let _ = task_b.await;
    rig.fake.show(|s| s.clear_notify = None);
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a],
        "A must not have been submitted yet after immediate cancel"
    );

    // 2. Next attempt of B encounters a pre-entry refusal before A's paste (question open)!
    rig.completion.set_question_probe(Arc::new(|| true));
    let obs_b_refused = Arc::new(RecordingAcceptance::default());
    let err_b = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b_refused),
    )
    .await
    .expect("B refused timeout")
    .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err_b).is_some(),
        "pre-entry refusal must defer cleanly: {err_b}"
    );
    rig.completion.set_question_probe(Arc::new(|| false));

    // 3. Resume with B then C: A MUST precede B and C, delivered exactly once!
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B ok");
    let obs_c = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_c, obs_c.clone()),
    )
    .await
    .expect("C timeout")
    .expect("C ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a, msg_a, msg_b, msg_c],
        "A must remain first across cancel-after-clear and pre-entry refusal"
    );
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(obs_c.accepted_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn t1021_r1_native_queued_cancel_before_enter_retains_bus_a_and_settles_once() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, true).await;
    let msg_a = "<nexus from=\"trisha\" id=\"m_r1_nq_a\">queued A</nexus>";
    let msg_b = "<nexus from=\"trisha\" id=\"m_r1_nq_b\">follow B</nexus>";

    let obs_a = Arc::new(RecordingAcceptance::default());
    let adm_a = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
    )
    .await
    .expect("A queue timeout")
    .expect("A queued");
    let settlement_a = match adm_a {
        nexus_contracts::BusPromptAdmission::NativeQueued(s) => s,
        other => panic!("expected NativeQueued, got {other:?}"),
    };

    rig.fake.show(|s| s.escape_moves_queue_to_composer = true);
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    tokio::time::sleep(Duration::from_millis(40)).await;
    *rig.fake.on_enter.lock().unwrap() = T1021OnEnter::Accept;

    // Cancel B inside a spawned task right after clear before A's Enter.
    let cleared = Arc::new(tokio::sync::Notify::new());
    rig.fake.show(|s| s.clear_notify = Some(cleared.clone()));
    let harness_clone = rig.harness.clone();
    let task_b = tokio::spawn(async move {
        let _ = harness_clone
            .submit_bus_prompt_observed(msg_b, Arc::new(RecordingAcceptance::default()))
            .await;
    });
    cleared.notified().await;
    task_b.abort();
    let _ = task_b.await;
    rig.fake.show(|s| s.clear_notify = None);
    assert!(rig.fake.snapshot(|s| s.submitted_log.is_empty()));

    // Now B resumes -> A is redelivered first, settles once, then B!
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B ok");
    tokio::time::timeout(Duration::from_secs(3), settlement_a)
        .await
        .expect("settlement_a timeout")
        .expect("settlement_a ok");
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a, msg_b]
    );
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn t1021_r1_held_original_acceptance_callback_cannot_satisfy_retry() {
    struct HeldOriginalObserver {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        accepted_count: AtomicUsize,
    }
    #[async_trait]
    impl nexus_pty::TurnAcceptanceObserver for HeldOriginalObserver {
        async fn accepted(&self) {
            self.entered.notify_waiters();
            self.release.notified().await;
            self.accepted_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let msg_a = "<nexus from=\"trisha\" id=\"m_r1_held_a\">original A</nexus>";
    let msg_b = "<nexus from=\"trisha\" id=\"m_r1_held_b\">next B</nexus>";

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let obs_a = Arc::new(HeldOriginalObserver {
        entered: entered.clone(),
        release: release.clone(),
        accepted_count: AtomicUsize::new(0),
    });
    let reg_a = rig
        .completion
        .register_bus_accepted_input(msg_a, obs_a.clone());
    reg_a.mark_delivered_to_tui(false);

    // Bind a transcript receipt to original A whose observer.accepted() blocks on `release`.
    let completion_bg = rig.completion.clone();
    let orig_accept_task = tokio::spawn(async move {
        submit_claude_transcript(&completion_bg, "native_t1021", "p_orig", msg_a, 10).await;
    });
    entered.notified().await;

    // Stop interrupts A before reply and puts A back in the composer.
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| s.composer = msg_a.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Start redelivery via B while auto_accept is OFF.
    let harness_b = rig.harness.clone();
    let obs_b = Arc::new(RecordingAcceptance::default());
    let obs_b_task = obs_b.clone();
    let b_task = tokio::spawn(async move {
        harness_b
            .submit_bus_prompt_observed(msg_b, obs_b_task)
            .await
    });

    // Wait until retry A has been pasted and submitted (`enters == 1`), before any new transcript row.
    for _ in 0..200 {
        if rig.fake.snapshot(|s| s.submitted_log.len()) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.fake.snapshot(|s| s.submitted_log.clone()), vec![msg_a]);

    // Release the HELD original acceptance callback: it MUST NOT satisfy the retry!
    release.notify_waiters();
    orig_accept_task.await.unwrap();
    assert_eq!(obs_a.accepted_count.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !b_task.is_finished(),
        "delayed original acceptance callback must NOT satisfy the retry probe"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a],
        "B must still be waiting on fresh native evidence for retry A"
    );

    // Now deliver fresh native evidence for retry A, and enable auto_accept for B.
    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    submit_claude_transcript(&rig.completion, "native_t1021", "p_retry_a", msg_a, 200).await;

    let res_b = tokio::time::timeout(Duration::from_secs(4), b_task)
        .await
        .expect("B join timeout")
        .expect("B task ok")
        .expect("B submitted");
    assert!(matches!(
        res_b,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![msg_a, msg_b]
    );
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn t1021_r2_trailing_whitespace_and_history_equivalent_human_edits_after_stop_preserve_draft()
{
    for (label, edited_composer) in [
        ("trailing_spaces", "hello world  "),
        ("trailing_newline", "hello world\n"),
        ("history_undo_equivalent", "hello world"),
    ] {
        let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
        let msg_a = "hello world";
        let obs_a = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(3),
            rig.harness
                .submit_prompt_observed(msg_a, obs_a.clone(), false),
        )
        .await
        .expect("A timeout")
        .expect("A ok");

        tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
            .await
            .expect("stop timeout")
            .expect("stop ok");

        // Real key-tracker input after Stop (e.g. typing trailing spaces, newline, or edit+undo/Up-history).
        TerminalBackend::record_key_input(rig.screen.as_ref());
        rig.fake.show(|s| s.composer = edited_composer.to_string());
        tokio::time::sleep(Duration::from_millis(60)).await;

        let msg_b = "<nexus from=\"trisha\" id=\"m_r2_b\">bus B</nexus>";
        let obs_b = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(8),
            rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
        )
        .await
        .expect("B timeout")
        .expect("B ok");

        assert_eq!(
            rig.fake.snapshot(|s| s.submitted_log.clone()),
            vec![msg_a, msg_b],
            "{label}: human-edited draft must NOT be treated as unmodified interrupted prompt"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
            edited_composer.trim_end(),
            "{label}: human draft must survive around B"
        );
        assert!(rig.screen.saved_drafts().is_empty());
    }
}

#[tokio::test]
async fn t1021_r3_cancel_during_settlement_still_commits_durable_mark_and_blocks_late_accept() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_op_r3");
    transport.bind(session.clone(), rig.harness.clone());

    let op_text = "operator prompt cancelled mid-clear";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_op_r3", "cm_op_r3", "s_op_r3", op_text).await;

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": op_text,
            "clientMessageId": "cm_op_r3",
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

    // Stop interrupts op_text before reply; op_text returns to composer.
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| s.composer = op_text.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Cancel incoming delivery B right after clear_composer writes Ctrl-K!
    let cleared = Arc::new(tokio::sync::Notify::new());
    rig.fake.show(|s| s.clear_notify = Some(cleared.clone()));
    let harness_b = rig.harness.clone();
    let task_b = tokio::spawn(async move {
        let _ = harness_b
            .submit_bus_prompt_observed(
                "<nexus from=\"trisha\" id=\"m_r3_b\">B</nexus>",
                Arc::new(RecordingAcceptance::default()),
            )
            .await;
    });
    cleared.notified().await;
    task_b.abort();
    let _ = task_b.await;
    rig.fake.show(|s| s.clear_notify = None);

    // Poll briefly for the detached non-cancellable settlement task to commit.
    let mut settled_row = None;
    for _ in 0..100 {
        let row = CommandIntents::new(&store)
            .get("cmd_op_r3")
            .await
            .unwrap()
            .unwrap();
        if row.status == "cancelled" {
            settled_row = Some(row);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let row =
        settled_row.expect("detached settlement must commit status='cancelled' despite B cancel");
    let result_json: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result_json["delivered"], true);
    assert_eq!(result_json["interrupted"], true);
    assert_eq!(result_json["answered"], false);
    let err_json: serde_json::Value =
        serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_json["reason"], "interrupted");

    // Late EventSink::emit / input_delivery_unknown on PromptDeliveryEvents must be blocked!
    nexus_contracts::EventSink::emit(
        prompt_events.as_ref(),
        WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({"text": "late"}),
        },
    )
    .await;
    nexus_contracts::EventSink::input_delivery_unknown(prompt_events.as_ref(), "late unknown")
        .await;

    let mut turn_ends = 0usize;
    let mut late_user_inputs = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
            notif.params.map(serde_json::from_value::<WsEvent>)
        {
            match kind {
                AgentUpdateKind::TurnEnd
                    if data.get("status") == Some(&serde_json::json!("interrupted")) =>
                {
                    assert_eq!(data["clientMessageId"], "cm_op_r3");
                    turn_ends += 1;
                }
                AgentUpdateKind::UserInput
                    if data.get("text") == Some(&serde_json::json!("late")) =>
                {
                    late_user_inputs += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(turn_ends, 1, "must emit exactly one correlated TurnEnd");
    assert_eq!(
        late_user_inputs, 0,
        "late emit after interrupt must be blocked"
    );
}

#[tokio::test]
async fn t1021_r3_db_failure_retains_settlement_without_false_turn_end_and_stale_attempt_skips() {
    // 1. Stale attempt returns Ok(false) and emits NO TurnEnd.
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_stale", "cm_stale", "s_stale", "stale").await;
    let stale_events = crate::daemon::routing::PromptDeliveryEvents {
        store: store.clone(),
        events: prompt_events.events.clone(),
        pending: PendingPromptReceipt {
            command_id: "cmd_stale".into(),
            attempt: 999,
            message_id: "cm_stale".into(),
            session: "s_stale".into(),
            harness: "claude".into(),
        },
        arm_pending: true,
        delivered: AtomicBool::new(false),
        interrupted: AtomicBool::new(false),
        settlement_lock: tokio::sync::Mutex::new(()),
        timing: None,
    };
    let res = nexus_contracts::EventSink::input_interrupted(
        &stale_events,
        WsEvent::AgentUpdate {
            session_id: SessionId::from("s_stale"),
            kind: AgentUpdateKind::TurnEnd,
            data: serde_json::json!({"status": "interrupted", "clientMessageId": "cm_stale"}),
        },
        "stale",
        true,
    )
    .await;
    assert!(res.is_ok());
    assert!(
        rx.try_recv().is_err(),
        "stale attempt must NOT emit TurnEnd"
    );
    let row = CommandIntents::new(&store)
        .get("cmd_stale")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "claimed");

    // 2. DB failure returns Err without emitting TurnEnd, retains obligation in ClaudeTurnCompletion,
    //    and succeeds cleanly on reconciliation once DB recovers.
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_db_fail");
    transport.bind(session.clone(), rig.harness.clone());
    let (store2, _ws2, mut rx2, events2) =
        setup_operator_prompt_store("cmd_dbf", "cm_dbf", "s_db_fail", "dbf prompt").await;

    let adm = transport
        .admit_operator_prompt(
            &session,
            "dbf prompt".to_string(),
            events2.clone(),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": "dbf prompt", "clientMessageId": "cm_dbf"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::Submitted);

    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();
    rig.fake.show(|s| s.composer = "dbf prompt".to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Force DB failure by renaming `command_intents` temporarily.
    store2
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents RENAME TO command_intents_hidden",
            (),
        )
        .await
        .unwrap();

    let next_b = "<nexus from=\"trisha\" id=\"m_dbf_b\">B</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(next_b, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .unwrap()
    .unwrap();

    // Settlement must have failed durable commit, emitted NO TurnEnd, and remained retained!
    for _ in 0..50 {
        if rig.completion.retained_operator_settlements_count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 1);
    while let Ok(notif) = rx2.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            assert_ne!(
                data.get("status"),
                Some(&serde_json::json!("interrupted")),
                "DB failure must NOT emit false TurnEnd"
            );
        }
    }

    // Restore DB table and reconcile: obligation commits, count drops to 0, TurnEnd emits!
    store2
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents_hidden RENAME TO command_intents",
            (),
        )
        .await
        .unwrap();
    for handle in rig.completion.reconcile_interrupted_operator_settlements() {
        let _ = handle.await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 0);
    let row2 = CommandIntents::new(&store2)
        .get("cmd_dbf")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row2.status, "cancelled");
    let mut saw_turn_end = false;
    while let Ok(notif) = rx2.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            if data.get("status") == Some(&serde_json::json!("interrupted")) {
                assert_eq!(data["clientMessageId"], "cm_dbf");
                saw_turn_end = true;
            }
        }
    }
    assert!(saw_turn_end, "reconciled settlement must emit TurnEnd");
}

async fn pending_prompt_receipts_count(store: &Store) -> i64 {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM daemon_state WHERE key LIKE 'prompt_receipt:%'",
            (),
        )
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
}

async fn assert_cancelled_interrupted_row(store: &Store, command_id: &str) {
    let row = CommandIntents::new(store)
        .get(command_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "cancelled", "{command_id}: expected cancelled");
    let result_json: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result_json["delivered"], true);
    assert_eq!(result_json["interrupted"], true);
    assert_eq!(result_json["answered"], false);
    let err_json: serde_json::Value =
        serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_json["reason"], "interrupted");
}

async fn assert_late_accept_blocked_and_single_turn_end(
    prompt_events: &Arc<crate::daemon::routing::PromptDeliveryEvents>,
    session: &SessionId,
    rx: &mut broadcast::Receiver<nexus_contracts::Notification>,
    expected_client_message_ids: &[&str],
) {
    let late_tag = format!("late_{}", expected_client_message_ids.join("_"));
    nexus_contracts::EventSink::emit(
        prompt_events.as_ref(),
        WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({"text": late_tag}),
        },
    )
    .await;
    nexus_contracts::EventSink::input_delivery_unknown(prompt_events.as_ref(), "late unknown")
        .await;

    let mut counts: std::collections::BTreeMap<String, usize> = expected_client_message_ids
        .iter()
        .map(|id| ((*id).to_string(), 0))
        .collect();
    let mut late_user_inputs = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
            notif.params.map(serde_json::from_value::<WsEvent>)
        {
            match kind {
                AgentUpdateKind::TurnEnd
                    if data.get("status") == Some(&serde_json::json!("interrupted")) =>
                {
                    if let Some(id) = data.get("clientMessageId").and_then(|v| v.as_str()) {
                        if let Some(count) = counts.get_mut(id) {
                            *count += 1;
                        }
                    }
                }
                AgentUpdateKind::UserInput
                    if data.get("text").and_then(|v| v.as_str()) == Some(late_tag.as_str()) =>
                {
                    late_user_inputs += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(
        late_user_inputs, 0,
        "late emit after interrupt must be blocked"
    );
    for id in expected_client_message_ids {
        assert_eq!(
            counts.get(*id).copied().unwrap_or(0),
            1,
            "expected exactly one correlated TurnEnd for {id}"
        );
    }
}

#[tokio::test]
async fn t1021_r2_held_escape_ack_human_input_before_ack_preserves_draft() {
    for (label, edited_composer) in [
        ("trailing_spaces", "hello world  "),
        ("edit_undo_identical", "hello world"),
    ] {
        let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
        let msg_a = "hello world";
        let obs_a = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(3),
            rig.harness
                .submit_prompt_observed(msg_a, obs_a.clone(), false),
        )
        .await
        .expect("A timeout")
        .expect("A ok");

        // Escape reaches the native editor and restores msg_a while its mux ACK is held.
        rig.fake
            .show(|s| s.collapse_on_escape = Some(msg_a.to_string()));
        let pre_write_key_seq = rig.screen.key_seq();
        let written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_escape_ack.lock().unwrap() = Some((written_notify.clone(), ack_rx));

        let harness_stop = rig.harness.clone();
        let stop_task = tokio::spawn(async move { harness_stop.interrupt_active_turn().await });
        tokio::time::timeout(Duration::from_secs(3), written_notify.notified())
            .await
            .expect("escape write must reach editor before ACK");

        // Real human keystroke arrives in the write-to-ACK interval.
        TerminalBackend::record_key_input(rig.screen.as_ref());
        rig.fake.show(|s| s.composer = edited_composer.to_string());
        tokio::time::sleep(Duration::from_millis(40)).await;

        ack_tx.send(Ok(())).unwrap();
        tokio::time::timeout(Duration::from_secs(3), stop_task)
            .await
            .expect("stop join timeout")
            .expect("stop task ok")
            .expect("stop ok");

        assert!(
            rig.screen.key_seq() > pre_write_key_seq,
            "{label}: human key_seq must advance while ACK was held"
        );
        assert!(
            rig.completion
                .match_interrupted_readable(msg_a, rig.screen.key_seq(), None)
                .is_none(),
            "{label}: interrupt_key_mark must retain pre-write key_seq and reject post-write input"
        );

        let msg_b = "<nexus from=\"trisha\" id=\"m_r2_held_neg_b\">bus B</nexus>";
        let obs_b = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(8),
            rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
        )
        .await
        .expect("B timeout")
        .expect("B ok");

        assert_eq!(
            rig.fake.snapshot(|s| s.submitted_log.clone()),
            vec![msg_a, msg_b],
            "{label}: human-edited draft during held ACK must NOT be re-delivered or dropped"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            rig.fake
                .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
            edited_composer.trim_end(),
            "{label}: human draft must survive around B"
        );
        assert!(rig.screen.saved_drafts().is_empty());
    }
}

#[tokio::test]
async fn t1021_r2_held_escape_ack_unchanged_key_clears_bus_and_operator_origins() {
    // 1. Bus origin with held Escape ACK and zero human keystrokes during the wait.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
        let msg_a = "<nexus from=\"trisha\" id=\"m_r2_held_bus_a\">bus A</nexus>";
        let obs_a = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(3),
            rig.harness.submit_bus_prompt_observed(msg_a, obs_a.clone()),
        )
        .await
        .expect("bus A timeout")
        .expect("bus A ok");

        rig.fake
            .show(|s| s.collapse_on_escape = Some(msg_a.to_string()));
        let written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_escape_ack.lock().unwrap() = Some((written_notify.clone(), ack_rx));
        let harness_stop = rig.harness.clone();
        let stop_task = tokio::spawn(async move { harness_stop.interrupt_active_turn().await });
        tokio::time::timeout(Duration::from_secs(3), written_notify.notified())
            .await
            .expect("escape write must reach editor");
        tokio::time::sleep(Duration::from_millis(40)).await;
        ack_tx.send(Ok(())).unwrap();
        tokio::time::timeout(Duration::from_secs(3), stop_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert!(
            rig.completion
                .match_interrupted_readable(msg_a, rig.screen.key_seq(), None)
                .is_some(),
            "unchanged key_seq during held ACK must match interrupted bus prompt"
        );

        let msg_b = "<nexus from=\"trisha\" id=\"m_r2_held_bus_b\">bus B</nexus>";
        let obs_b = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(8),
            rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
        )
        .await
        .expect("bus B timeout")
        .expect("bus B ok");
        assert_eq!(
            rig.fake.snapshot(|s| s.submitted_log.clone()),
            vec![msg_a, msg_a, msg_b]
        );
        assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));
        assert!(rig.screen.saved_drafts().is_empty());
    }

    // 2. Raw operator origin with held Escape ACK and zero human keystrokes during the wait.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
        let transport = PtyTransport::default();
        let session = SessionId::from("s_r2_held_op");
        transport.bind(session.clone(), rig.harness.clone());
        let op_text = "operator prompt held ack";
        let (store, _ws, mut rx, prompt_events) =
            setup_operator_prompt_store("cmd_r2_held_op", "cm_r2_held_op", "s_r2_held_op", op_text)
                .await;
        let adm = transport
            .admit_operator_prompt(
                &session,
                op_text.to_string(),
                prompt_events.clone(),
                WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_text, "clientMessageId": "cm_r2_held_op"}),
                },
            )
            .await
            .unwrap();
        assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::Submitted);

        rig.fake
            .show(|s| s.collapse_on_escape = Some(op_text.to_string()));
        let written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_escape_ack.lock().unwrap() = Some((written_notify.clone(), ack_rx));
        let harness_stop = rig.harness.clone();
        let stop_task = tokio::spawn(async move { harness_stop.interrupt_active_turn().await });
        tokio::time::timeout(Duration::from_secs(3), written_notify.notified())
            .await
            .expect("escape write must reach editor");
        tokio::time::sleep(Duration::from_millis(40)).await;
        ack_tx.send(Ok(())).unwrap();
        tokio::time::timeout(Duration::from_secs(3), stop_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert!(
            rig.completion
                .match_interrupted_readable(op_text, rig.screen.key_seq(), None)
                .is_some(),
            "unchanged key_seq during held ACK must match interrupted operator prompt"
        );

        let msg_b = "<nexus from=\"trisha\" id=\"m_r2_held_op_b\">bus B</nexus>";
        let obs_b = Arc::new(RecordingAcceptance::default());
        tokio::time::timeout(
            Duration::from_secs(4),
            rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
        )
        .await
        .expect("bus B timeout")
        .expect("bus B ok");
        assert_eq!(
            rig.fake.snapshot(|s| s.submitted_log.clone()),
            vec![op_text, msg_b]
        );
        assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));
        assert!(rig.screen.saved_drafts().is_empty());

        for _ in 0..100 {
            if let Ok(Some(row)) = CommandIntents::new(&store).get("cmd_r2_held_op").await {
                if row.status == "cancelled" {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_cancelled_interrupted_row(&store, "cmd_r2_held_op").await;
        assert_eq!(pending_prompt_receipts_count(&store).await, 0);
        assert_late_accept_blocked_and_single_turn_end(
            &prompt_events,
            &session,
            &mut rx,
            &["cm_r2_held_op"],
        )
        .await;
    }
}

#[tokio::test]
async fn t1021_r3_reconcile_cancel_before_commit_completes_detached_settlement() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_r3_pre");
    transport.bind(session.clone(), rig.harness.clone());

    let op_text = "operator prompt retry cancel before commit";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_r3_pre", "cm_r3_pre", "s_r3_pre", op_text).await;
    let adm = transport
        .admit_operator_prompt(
            &session,
            op_text.to_string(),
            prompt_events.clone(),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": op_text, "clientMessageId": "cm_r3_pre"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::Submitted);

    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();
    rig.fake.show(|s| s.composer = op_text.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents RENAME TO command_intents_hidden",
            (),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(
            "<nexus from=\"trisha\" id=\"m_r3_pre_b\">B</nexus>",
            Arc::new(RecordingAcceptance::default()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    for _ in 0..50 {
        if rig.completion.retained_operator_settlements_count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 1);

    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents_hidden RENAME TO command_intents",
            (),
        )
        .await
        .unwrap();

    // Hold settlement_lock BEFORE DB commit while reconciling caller runs and gets aborted.
    let lock_guard = prompt_events.settlement_lock.lock().await;
    let completion = rig.completion.clone();
    let reconciled = Arc::new(tokio::sync::Notify::new());
    let reconciled_wait = reconciled.clone();
    let caller = tokio::spawn(async move {
        completion.reconcile_interrupted_operator_settlements();
        reconciled.notify_one();
        std::future::pending::<()>().await;
    });
    reconciled_wait.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let before_commit = CommandIntents::new(&store)
        .get("cmd_r3_pre")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_commit.status, "claimed");

    caller.abort();
    let _ = caller.await;
    drop(lock_guard);

    for _ in 0..100 {
        if rig.completion.retained_operator_settlements_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 0);
    assert_cancelled_interrupted_row(&store, "cmd_r3_pre").await;
    assert_eq!(pending_prompt_receipts_count(&store).await, 0);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_r3_pre"],
    )
    .await;
}

struct AfterCommitHoldObserver {
    store: Arc<Store>,
    ws: crate::daemon::app::WsSink,
    prompt_events: Arc<crate::daemon::routing::PromptDeliveryEvents>,
    session: SessionId,
    command_id: String,
    attempt: i64,
    client_message_id: String,
    hold_gate: Mutex<Option<(Arc<tokio::sync::Notify>, tokio::sync::oneshot::Receiver<()>)>>,
}

#[async_trait]
impl nexus_pty::TurnAcceptanceObserver for AfterCommitHoldObserver {
    async fn accepted(&self) {}
    async fn input_interrupted(&self, reason: &str, delivered: bool) -> Result<(), String> {
        let _guard = self.prompt_events.settlement_lock.lock().await;
        self.prompt_events.interrupted.store(true, Ordering::SeqCst);
        let result_json = serde_json::json!({
            "accepted": true,
            "delivered": delivered,
            "interrupted": true,
            "answered": false,
            "status": "interrupted",
            "sessionId": self.session.0,
            "clientMessageId": self.client_message_id,
        })
        .to_string();
        let error_json = serde_json::json!({
            "code": -32004,
            "reason": "interrupted",
            "message": reason,
        })
        .to_string();
        let updated = CommandIntents::new(&self.store)
            .mark_prompt_interrupted(
                &self.command_id,
                self.attempt,
                &result_json,
                &error_json,
                nexus_common::now(),
            )
            .await
            .map_err(|e| e.to_string())?;
        if updated {
            let gate = self.hold_gate.lock().unwrap().take();
            if let Some((committed_notify, release_rx)) = gate {
                committed_notify.notify_waiters();
                let _ = release_rx.await;
            }
            nexus_contracts::EventSink::emit(
                &self.ws,
                WsEvent::AgentUpdate {
                    session_id: self.session.clone(),
                    kind: AgentUpdateKind::TurnEnd,
                    data: serde_json::json!({
                        "status": "interrupted",
                        "reason": "interrupted",
                        "clientMessageId": self.client_message_id,
                    }),
                },
            )
            .await;
            let _ = self.prompt_events.pending.clear(&self.store).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn t1021_r3_reconcile_cancel_after_commit_before_event_completes_publication() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let session = SessionId::from("s_r3_post");
    let op_text = "operator prompt retry cancel after commit";
    let (store, ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_r3_post", "cm_r3_post", "s_r3_post", op_text).await;

    let observer = Arc::new(AfterCommitHoldObserver {
        store: store.clone(),
        ws: ws.clone(),
        prompt_events: prompt_events.clone(),
        session: session.clone(),
        command_id: "cmd_r3_post".into(),
        attempt: prompt_events.pending.attempt,
        client_message_id: "cm_r3_post".into(),
        hold_gate: Mutex::new(None),
    });

    tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness
            .submit_prompt_observed(op_text, observer.clone(), false),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();
    rig.fake.show(|s| s.composer = op_text.to_string());
    tokio::time::sleep(Duration::from_millis(40)).await;

    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents RENAME TO command_intents_hidden",
            (),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(
            "<nexus from=\"trisha\" id=\"m_r3_post_b\">B</nexus>",
            Arc::new(RecordingAcceptance::default()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    for _ in 0..50 {
        if rig.completion.retained_operator_settlements_count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 1);

    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents_hidden RENAME TO command_intents",
            (),
        )
        .await
        .unwrap();

    let committed_notify = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *observer.hold_gate.lock().unwrap() = Some((committed_notify.clone(), release_rx));

    let completion = rig.completion.clone();
    let caller = tokio::spawn(async move {
        completion.reconcile_interrupted_operator_settlements();
        std::future::pending::<()>().await;
    });
    tokio::time::timeout(Duration::from_secs(3), committed_notify.notified())
        .await
        .expect("retry must reach post-commit / pre-event gate");

    // DB CAS commit already landed, TurnEnd has NOT yet emitted, obligation still retained.
    assert_cancelled_interrupted_row(&store, "cmd_r3_post").await;
    assert_eq!(rig.completion.retained_operator_settlements_count(), 1);
    assert!(
        rx.try_recv().is_err(),
        "TurnEnd must not have been emitted before gate release"
    );

    // Abort caller AFTER commit and BEFORE TurnEnd publication!
    caller.abort();
    let _ = caller.await;
    release_tx.send(()).unwrap();

    for _ in 0..100 {
        if rig.completion.retained_operator_settlements_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 0);
    assert_cancelled_interrupted_row(&store, "cmd_r3_post").await;
    assert_eq!(pending_prompt_receipts_count(&store).await, 0);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_r3_post"],
    )
    .await;
}

#[tokio::test]
async fn t1021_r3_reconcile_multiple_obligations_cancel_does_not_strand_later_entries() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_r3_multi");
    transport.bind(session.clone(), rig.harness.clone());

    let (store, ws, mut rx, events_1) = setup_operator_prompt_store(
        "cmd_multi_1",
        "cm_multi_1",
        "s_r3_multi",
        "multi prompt one",
    )
    .await;
    let events_2 = add_operator_prompt_to_store(
        &store,
        &ws,
        "cmd_multi_2",
        "cm_multi_2",
        "s_r3_multi",
        "multi prompt two",
    )
    .await;
    let events_3 = add_operator_prompt_to_store(
        &store,
        &ws,
        "cmd_multi_3",
        "cm_multi_3",
        "s_r3_multi",
        "multi prompt three",
    )
    .await;

    // Hide command_intents so all 3 initial settlements fail durable commit and retain obligations.
    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents RENAME TO command_intents_hidden",
            (),
        )
        .await
        .unwrap();

    for (idx, (op_text, cm_id, ev)) in [
        ("multi prompt one", "cm_multi_1", events_1.clone()),
        ("multi prompt two", "cm_multi_2", events_2.clone()),
        ("multi prompt three", "cm_multi_3", events_3.clone()),
    ]
    .into_iter()
    .enumerate()
    {
        let adm = transport
            .admit_operator_prompt(
                &session,
                op_text.to_string(),
                ev,
                WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_text, "clientMessageId": cm_id}),
                },
            )
            .await
            .unwrap();
        assert_eq!(adm, nexus_contracts::OperatorPromptAdmission::Submitted);

        tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
            .await
            .unwrap()
            .unwrap();
        rig.fake.show(|s| s.composer = op_text.to_string());
        tokio::time::sleep(Duration::from_millis(40)).await;

        let bus_next = format!("<nexus from=\"trisha\" id=\"m_multi_b_{idx}\">B{idx}</nexus>");
        tokio::time::timeout(
            Duration::from_secs(4),
            rig.harness
                .submit_bus_prompt_observed(&bus_next, Arc::new(RecordingAcceptance::default())),
        )
        .await
        .unwrap()
        .unwrap();
    }

    for _ in 0..50 {
        if rig.completion.retained_operator_settlements_count() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 3);

    store
        .identity_conn()
        .execute(
            "ALTER TABLE command_intents_hidden RENAME TO command_intents",
            (),
        )
        .await
        .unwrap();

    // Hold obligation #1 before commit while #2 and #3 are unblocked, then abort caller.
    let lock_1 = events_1.settlement_lock.lock().await;
    let completion = rig.completion.clone();
    let reconciled = Arc::new(tokio::sync::Notify::new());
    let reconciled_wait = reconciled.clone();
    let caller = tokio::spawn(async move {
        completion.reconcile_interrupted_operator_settlements();
        reconciled.notify_one();
        std::future::pending::<()>().await;
    });
    reconciled_wait.notified().await;
    caller.abort();
    let _ = caller.await;

    // Even with caller aborted and #1 still held, later entries #2 and #3 settle independently!
    for _ in 0..100 {
        if rig.completion.retained_operator_settlements_count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 1);
    assert_cancelled_interrupted_row(&store, "cmd_multi_2").await;
    assert_cancelled_interrupted_row(&store, "cmd_multi_3").await;
    assert_eq!(
        CommandIntents::new(&store)
            .get("cmd_multi_1")
            .await
            .unwrap()
            .unwrap()
            .status,
        "claimed"
    );

    drop(lock_1);
    for _ in 0..100 {
        if rig.completion.retained_operator_settlements_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.completion.retained_operator_settlements_count(), 0);
    assert_cancelled_interrupted_row(&store, "cmd_multi_1").await;
    assert_eq!(pending_prompt_receipts_count(&store).await, 0);

    // Late emit blocked on all three and exactly one correlated TurnEnd per obligation.
    for ev in [&events_1, &events_2, &events_3] {
        nexus_contracts::EventSink::emit(
            ev.as_ref(),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": "late_multi"}),
            },
        )
        .await;
        nexus_contracts::EventSink::input_delivery_unknown(ev.as_ref(), "late unknown").await;
    }
    let mut counts: std::collections::BTreeMap<String, usize> =
        ["cm_multi_1", "cm_multi_2", "cm_multi_3"]
            .into_iter()
            .map(|id| (id.to_string(), 0))
            .collect();
    let mut late_user_inputs = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
            notif.params.map(serde_json::from_value::<WsEvent>)
        {
            match kind {
                AgentUpdateKind::TurnEnd
                    if data.get("status") == Some(&serde_json::json!("interrupted")) =>
                {
                    if let Some(id) = data.get("clientMessageId").and_then(|v| v.as_str()) {
                        if let Some(count) = counts.get_mut(id) {
                            *count += 1;
                        }
                    }
                }
                AgentUpdateKind::UserInput
                    if data.get("text") == Some(&serde_json::json!("late_multi")) =>
                {
                    late_user_inputs += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(late_user_inputs, 0);
    for id in ["cm_multi_1", "cm_multi_2", "cm_multi_3"] {
        assert_eq!(counts[id], 1, "expected exactly 1 TurnEnd for {id}");
    }
}

// =========================================================================
// T-1029: Stop fast-settles in-flight operator prompt & unblocks B
// =========================================================================

async fn setup_t1029_worker_state(
    rig: &T1021Rig,
    session_id: &str,
) -> (
    crate::daemon::app::AppState,
    nexus_contracts::RegisterResponse,
    tokio::task::JoinHandle<()>,
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let transport = Arc::new(PtyTransport::default());
    transport.bind(SessionId(session_id.into()), rig.harness.clone());
    let state = crate::daemon::AppState::wire_with_turn_exec(
        store.clone(),
        &nexus_common::Config::default(),
        transport,
    )
    .with_prompt_execution_timeout(Duration::from_secs(5));

    let operator = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("operator".into()),
            harness: nexus_contracts::HarnessId::new("other").unwrap(),
            harness_session_id: "hs_t1029".into(),
            project: "default".into(),
            client_key: "ck_t1029".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Admin,
            kind: Some(nexus_contracts::Kind::Human),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1029".into(),
            project: "default".into(),
            name: Some("claude-t1029".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&store)
        .create(nexus_store::repos::NewSession {
            session_id: SessionId(session_id.into()),
            name: Some("claude-t1029".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&store)
        .set_agent_id(&SessionId(session_id.into()), "a_t1029")
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: "a_t1029".into(),
            harness: "claude".into(),
            transport: Some("pty".into()),
            cwd: Some("/tmp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let worker = crate::daemon::command_worker::spawn(state.clone());
    (state, operator, worker)
}

fn t1029_prompt_intent(
    command_id: &str,
    client_message_id: &str,
    operator: &nexus_contracts::RegisterResponse,
    session_id: &str,
    text: &str,
) -> nexus_store::repos::NewCommandIntent {
    nexus_store::repos::NewCommandIntent {
        command_id: command_id.to_string(),
        kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
        project: "default".to_string(),
        caller_name: "operator".to_string(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_principal_id: None,
        caller_client_key: Some("ck_t1029".to_string()),
        caller_kind: Some("human".to_string()),
        caller_tier: Some("admin".to_string()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "claude-t1029",
            "agentId": "a_t1029",
            "expectedSessionId": session_id,
            "sessionId": session_id,
            "text": text,
            "clientMessageId": client_message_id,
        })
        .to_string(),
        created_at: nexus_common::now(),
    }
}

#[tokio::test]
async fn t1029_stop_settles_interrupted_operator_prompt_without_completed_flap_and_delivers_b_promptly(
) {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let session_id = "s_t1029_fast";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let mut rx = state.ws.subscribe();
    let repo = CommandIntents::new(&state.store);

    let prompt_a = "prompt A interrupted by stop";
    let prompt_b = "prompt B must deliver promptly";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1029_a",
        "cm_t1029_a",
        &operator,
        session_id,
        prompt_a,
    ))
    .await
    .unwrap();

    // Wait for UserPromptSubmit hook on A (so A enters wait_operator_accepted).
    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(
            tokio::time::Instant::now() < hook_deadline,
            "timed out waiting for UserPromptSubmit hook on A"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Fire Stop and paint A back in the composer, then enqueue B.
    let stop_at = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");
    rig.fake.show(|s| s.composer = prompt_a.to_string());
    // Real Claude Code emits a Stop hook when Escape aborts the interrupted turn, closing
    // the active turn so B can be claimed and delivered without entering Claude's native queue.
    rig.fake.emit_stop_hook();

    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1029_b",
        "cm_t1029_b",
        &operator,
        session_id,
        prompt_b,
    ))
    .await
    .unwrap();

    // Wait for A = cancelled and B = done, strictly bounded.
    let mut a_cancelled_at = None;
    let mut b_done_at = None;
    let wait_deadline = stop_at + Duration::from_millis(1500);
    while tokio::time::Instant::now() < wait_deadline {
        if a_cancelled_at.is_none() {
            if let Some(row) = repo.get("cmd_t1029_a").await.unwrap() {
                if row.status == "cancelled" {
                    a_cancelled_at = Some(tokio::time::Instant::now());
                }
            }
        }
        if b_done_at.is_none() {
            if let Some(row) = repo.get("cmd_t1029_b").await.unwrap() {
                if row.status == "done" {
                    b_done_at = Some(tokio::time::Instant::now());
                }
            }
        }
        if a_cancelled_at.is_some() && b_done_at.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let a_elapsed = a_cancelled_at
        .expect("A must settle cancelled within 1.5s of Stop")
        .duration_since(stop_at);
    let b_elapsed = b_done_at
        .expect("B must deliver & settle done within 1.5s of Stop")
        .duration_since(stop_at);
    assert!(
        a_elapsed < Duration::from_millis(1500),
        "A took {:?} to settle cancelled",
        a_elapsed
    );
    assert!(
        b_elapsed < Duration::from_millis(1500),
        "B took {:?} to settle done",
        b_elapsed
    );

    let row_a = repo.get("cmd_t1029_a").await.unwrap().unwrap();
    assert_eq!(row_a.status, "cancelled");
    let err_a: serde_json::Value =
        serde_json::from_str(row_a.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_a["reason"], "interrupted");
    let res_a: serde_json::Value =
        serde_json::from_str(row_a.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_a["interrupted"], true);
    assert_eq!(res_a["delivered"], false);

    // Strictly queued -> claimed -> started -> cancelled (ZERO done/completed/nativeQueued flap!).
    let mut evt_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_t1029_a' ORDER BY seq ASC",
            (),
        )
        .await
        .unwrap();
    let mut states = Vec::new();
    while let Some(r) = evt_rows.next().await.unwrap() {
        states.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(
        states,
        vec!["queued", "claimed", "started", "cancelled"],
        "A must transition directly without done/completed flap: {states:?}"
    );

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![prompt_a, prompt_b],
        "A must not be re-submitted after B"
    );
    assert!(rig.screen.saved_drafts().is_empty());
    assert_eq!(pending_prompt_receipts_count(&state.store).await, 0);

    let mut turn_ends_a = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            if data.get("clientMessageId") == Some(&serde_json::json!("cm_t1029_a"))
                && data.get("status") == Some(&serde_json::json!("interrupted"))
            {
                turn_ends_a += 1;
            }
        }
    }
    assert_eq!(turn_ends_a, 1, "expected exactly one TurnEnd for A");
    worker.abort();
}

#[tokio::test]
async fn t1029_late_composer_paint_after_fast_cancel_still_clears_without_double_turn_end() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let transport = PtyTransport::default();
    let session = SessionId::from("s_t1029_late_paint");
    transport.bind(session.clone(), rig.harness.clone());

    let op_a = "late paint interrupted prompt";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_t1029_late", "cm_t1029_late", &session.0, op_a).await;

    let transport_a = transport.clone();
    let session_a = session.clone();
    let events_a = prompt_events.clone();
    let task_a = tokio::spawn(async move {
        transport_a
            .admit_operator_prompt(
                &session_a,
                op_a.to_string(),
                events_a,
                WsEvent::AgentUpdate {
                    session_id: session_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a, "clientMessageId": "cm_t1029_late"}),
                },
            )
            .await
    });

    // Wait for UserPromptSubmit hook, then send Stop while composer stays empty.
    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();

    // A settles cancelled at grace expiry (~450ms) even while composer is empty.
    let res_a = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("A must settle promptly after grace")
        .unwrap();
    assert!(res_a.is_err(), "interrupted A must return Err");

    let row_before = CommandIntents::new(&store)
        .get("cmd_t1029_late")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_before.status, "cancelled");
    assert_eq!(pending_prompt_receipts_count(&store).await, 0);

    // Claude paints A into composer AFTER A already fast-cancelled.
    rig.fake.show(|s| s.composer = op_a.to_string());
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Now B arrives with auto_accept enabled: B must recognize & clear A without saving as
    // HumanDraft and without re-emitting TurnEnd or touching command_intents.
    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b = "<nexus from=\"trisha\" id=\"m_t1029_late_b\">proceed B</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(msg_b, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .expect("B timeout")
    .expect("B ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a, msg_b]
    );
    assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));
    assert!(rig.screen.saved_drafts().is_empty());

    let row_after = CommandIntents::new(&store)
        .get("cmd_t1029_late")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_after.revision, row_before.revision);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_t1029_late"],
    )
    .await;
}

#[tokio::test]
async fn t1029_human_edit_after_fast_cancel_preserves_draft() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let transport = PtyTransport::default();
    let session = SessionId::from("s_t1029_human");
    transport.bind(session.clone(), rig.harness.clone());

    let op_a = "fast cancel then human edits";
    let (store, _ws, _rx, prompt_events) =
        setup_operator_prompt_store("cmd_t1029_human", "cm_t1029_human", &session.0, op_a).await;

    let transport_a = transport.clone();
    let session_a = session.clone();
    let events_a = prompt_events.clone();
    let task_a = tokio::spawn(async move {
        transport_a
            .admit_operator_prompt(
                &session_a,
                op_a.to_string(),
                events_a,
                WsEvent::AgentUpdate {
                    session_id: session_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a, "clientMessageId": "cm_t1029_human"}),
                },
            )
            .await
    });

    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();

    let res_a = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .unwrap()
        .unwrap();
    assert!(res_a.is_err());
    assert_eq!(
        CommandIntents::new(&store)
            .get("cmd_t1029_human")
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );

    // Human edits the composer (bumping key_seq) after A fast-cancelled.
    rig.screen.record_key_input();
    let human_draft = "human edited draft";
    rig.fake.show(|s| s.composer = human_draft.to_string());
    tokio::time::sleep(nexus_pty::HUMAN_TYPING_QUIET_WINDOW + Duration::from_millis(50)).await;

    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b = "<nexus from=\"trisha\" id=\"m_t1029_human_b\">B after human edit</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(msg_b, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .expect("B timeout")
    .expect("B ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a, msg_b]
    );
    assert_eq!(
        rig.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        human_draft
    );
}

#[tokio::test]
async fn t1029_late_jsonl_within_grace_settles_submitted() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let session_id = "s_t1029_jsonl";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);

    let op_a = "late jsonl within stop grace";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1029_jsonl",
        "cm_t1029_jsonl",
        &operator,
        session_id,
        op_a,
    ))
    .await
    .unwrap();

    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();

    // `.jsonl` arrives within the 450ms grace window after Stop.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    let row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 500,
            session_id: Some("native_t1021".into()),
            text: op_a.to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some("uuid_t1029_jsonl".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    rig.completion.accept_transcript_input_rows(&[row]).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let row = repo.get("cmd_t1029_jsonl").await.unwrap().unwrap();
        if row.status == "done" {
            let res: serde_json::Value =
                serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
            assert_eq!(res["delivered"], true);
            break;
        }
        assert_ne!(
            row.status, "cancelled",
            "late .jsonl within grace must settle done, not cancelled"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for cmd_t1029_jsonl to settle done (last status={})",
            row.status
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    worker.abort();
}

#[tokio::test]
async fn t1029_transient_empty_composer_preserves_late_paint_ownership_and_human_edit_preservation()
{
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let transport = PtyTransport::default();
    let session = SessionId::from("s_t1029_r1_empty");
    transport.bind(session.clone(), rig.harness.clone());

    let op_a = "transient empty late paint A";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_t1029_r1_a", "cm_t1029_r1_a", &session.0, op_a).await;

    let transport_a = transport.clone();
    let session_a = session.clone();
    let events_a = prompt_events.clone();
    let task_a = tokio::spawn(async move {
        transport_a
            .admit_operator_prompt(
                &session_a,
                op_a.to_string(),
                events_a,
                WsEvent::AgentUpdate {
                    session_id: session_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a, "clientMessageId": "cm_t1029_r1_a"}),
                },
            )
            .await
    });

    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();

    let res_a = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("A must settle promptly after grace")
        .unwrap();
    assert!(res_a.is_err(), "interrupted A must return Err");
    let row_before = CommandIntents::new(&store)
        .get("cmd_t1029_r1_a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_before.status, "cancelled");

    // Hold B's pre-paste write briefly so B's first writable_composer probe observes Empty and
    // pauses before owned_fenced_write, then Claude paints restored A with zero human input.
    rig.screen.quiet_daemon_keys_for(Duration::from_millis(90));
    let msg_b1 = "<nexus from=\"trisha\" id=\"m_t1029_r1_b1\">probe empty first</nexus>";
    let b1_raw_input = rig.raw_input.clone();
    let b1_screen = rig.screen.clone();
    let b1_completion = rig.completion.clone();
    let b1_task = tokio::spawn(async move {
        deliver_headed_prompt(
            &DeliveryTarget {
                input: b1_raw_input.as_ref(),
                terminal: b1_screen.as_ref(),
                owner: b1_completion.as_ref(),
                strategy: TuiSubmitStrategy::Claude,
                append_trailing_newline: true,
                label: "t1029-r1",
                yields_to_operator: true,
            },
            msg_b1,
            &DeliveryEvidence {
                accepted: &|| false,
                native_queue: true,
                receipt_kind: InputReceiptKind::bus_from_envelope(msg_b1),
            },
            fast_timing(),
        )
        .await
    });

    // Wait until B1 has observed Empty (paste still hasn't occurred), then paint restored A.
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(
        rig.fake.snapshot(|s| s.pastes),
        1,
        "B1 must not have pasted yet while waiting out daemon_keys_quiet"
    );
    rig.fake.show(|s| s.composer = op_a.to_string());

    let b1_err = tokio::time::timeout(Duration::from_secs(2), b1_task)
        .await
        .expect("B1 timeout")
        .unwrap()
        .unwrap_err();
    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&b1_err).is_some(),
        "expected pre-entry deferral when A appeared after Empty probe: {b1_err}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.pastes),
        1,
        "B1 must abort before pasting once restored A appeared"
    );

    // Next delivery B must still recognize & clear restored A as Interrupted (never HumanDraft).
    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b2 = "<nexus from=\"trisha\" id=\"m_t1029_r1_b2\">deliver after late paint</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(msg_b2, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .expect("B2 timeout")
    .expect("B2 ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a, msg_b2]
    );
    assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));
    assert!(rig.screen.saved_drafts().is_empty());

    let row_after = CommandIntents::new(&store)
        .get("cmd_t1029_r1_a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_after.revision, row_before.revision);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_t1029_r1_a"],
    )
    .await;

    // Now verify human edit (key_seq bumped) after transient Empty preserves HumanDraft.
    let rig2 = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig2.fake.hook_only_on_enter.store(true, Ordering::SeqCst);
    let transport2 = PtyTransport::default();
    let session2 = SessionId::from("s_t1029_r1_human");
    transport2.bind(session2.clone(), rig2.harness.clone());
    let op_a2 = "transient empty human edit A";
    let (store2, _ws2, _rx2, prompt_events2) =
        setup_operator_prompt_store("cmd_t1029_r1_h", "cm_t1029_r1_h", &session2.0, op_a2).await;

    let transport2_a = transport2.clone();
    let session2_a = session2.clone();
    let events2_a = prompt_events2.clone();
    let task_a2 = tokio::spawn(async move {
        transport2_a
            .admit_operator_prompt(
                &session2_a,
                op_a2.to_string(),
                events2_a,
                WsEvent::AgentUpdate {
                    session_id: session2_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a2, "clientMessageId": "cm_t1029_r1_h"}),
                },
            )
            .await
    });
    let hook_deadline2 = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig2.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline2);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig2.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), task_a2)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        CommandIntents::new(&store2)
            .get("cmd_t1029_r1_h")
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );

    rig2.screen.record_key_input();
    let human_draft = "human edited after transient empty";
    rig2.fake.show(|s| s.composer = human_draft.to_string());
    tokio::time::sleep(nexus_pty::HUMAN_TYPING_QUIET_WINDOW + Duration::from_millis(50)).await;
    rig2.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b_human = "<nexus from=\"trisha\" id=\"m_t1029_r1_bh\">B preserves human</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig2.harness
            .submit_bus_prompt_observed(msg_b_human, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .expect("B human timeout")
    .expect("B human ok");

    assert_eq!(
        rig2.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a2, msg_b_human]
    );
    assert_eq!(
        rig2.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        human_draft
    );
}

#[tokio::test]
async fn t1029_stop_near_report_deadline_settles_cancelled_without_native_queued_or_done_flap() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let session_id = "s_t1029_r2_deadline";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let mut rx = state.ws.subscribe();
    let repo = CommandIntents::new(&state.store);

    let prompt_a = "prompt A interrupted near report_by";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1029_r2",
        "cm_t1029_r2",
        &operator,
        session_id,
        prompt_a,
    ))
    .await
    .unwrap();

    // Wait for UserPromptSubmit hook on A (so A enters wait_operator_accepted with 5s budget ->
    // report_by ~3.75s).
    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let entered_at = tokio::time::Instant::now();

    // Fire Stop ~70ms before report_by (~3.75s) so 450ms grace outlasts report_by, with NO
    // .jsonl acceptance, NO TurnClosed, and NO early composer paint.
    tokio::time::sleep_until(entered_at + Duration::from_millis(3670)).await;
    let stop_at = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .expect("stop timeout")
        .expect("stop ok");

    let wait_deadline = stop_at + Duration::from_millis(1500);
    let mut settled_row = None;
    while tokio::time::Instant::now() < wait_deadline {
        if let Some(row) = repo.get("cmd_t1029_r2").await.unwrap() {
            assert_ne!(
                row.status, "done",
                "Stop inside grace near report_by must NEVER flap through done/NativeQueued"
            );
            if row.status == "cancelled" {
                settled_row = Some(row);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let row_a = settled_row.expect("A must settle cancelled when report_by expires after Stop");
    let err_a: serde_json::Value =
        serde_json::from_str(row_a.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_a["reason"], "interrupted");
    let res_a: serde_json::Value =
        serde_json::from_str(row_a.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_a["interrupted"], true);
    assert_eq!(res_a["delivered"], false);

    // Strictly queued -> claimed -> started -> cancelled (ZERO done/completed/NativeQueued flap).
    let mut evt_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_t1029_r2' ORDER BY seq ASC",
            (),
        )
        .await
        .unwrap();
    let mut states = Vec::new();
    while let Some(r) = evt_rows.next().await.unwrap() {
        states.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(
        states,
        vec!["queued", "claimed", "started", "cancelled"],
        "A must transition directly without done/completed/NativeQueued flap: {states:?}"
    );
    assert_eq!(pending_prompt_receipts_count(&state.store).await, 0);

    // Late .jsonl arriving after cancellation cannot flip status or emit extra TurnEnd.
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    let late_row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 600,
            session_id: Some("native_t1021".into()),
            text: prompt_a.to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some("uuid_t1029_r2_late".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    rig.completion
        .accept_transcript_input_rows(&[late_row])
        .await;
    let row_after_late = repo.get("cmd_t1029_r2").await.unwrap().unwrap();
    assert_eq!(row_after_late.status, "cancelled");
    assert_eq!(row_after_late.revision, row_a.revision);

    let mut turn_ends = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = notif.params.map(serde_json::from_value::<WsEvent>)
        {
            if data.get("clientMessageId") == Some(&serde_json::json!("cm_t1029_r2"))
                && data.get("status") == Some(&serde_json::json!("interrupted"))
            {
                turn_ends += 1;
            }
        }
    }
    assert_eq!(turn_ends, 1, "expected exactly one TurnEnd for A");
    worker.abort();
}

#[tokio::test]
async fn t1029_wait_operator_accepted_deadline_prefers_accepted_over_interrupted() {
    use crate::daemon::interrupted_prompt::OperatorAcceptance;

    // 1. Observed Stop + deadline inside 450ms grace + !accepted => Interrupted.
    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("native_t1029_race".into()),
        None,
    ));
    let obs = Arc::new(RecordingAcceptance::default());
    let reg = completion.register_accepted_input("race interrupted", obs.clone());
    reg.mark_delivered_to_tui(false);
    completion.mark_interrupted_on_stop(Some(0));
    let outcome = reg
        .wait_operator_accepted(Duration::from_millis(30), Duration::from_millis(450))
        .await
        .expect("observed Stop at deadline must settle Interrupted");
    assert_eq!(outcome, OperatorAcceptance::Interrupted);

    // 2. Simultaneous .jsonl acceptance + Stop at deadline => Accepted wins!
    let reg2 = completion.register_accepted_input("race accepted wins", obs.clone());
    reg2.mark_delivered_to_tui(false);
    completion.mark_interrupted_on_stop(Some(0));
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    let row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 700,
            session_id: Some("native_t1029_race".into()),
            text: "race accepted wins".to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some("uuid_t1029_race_accept".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    completion.accept_transcript_input_rows(&[row]).await;
    let outcome2 = reg2
        .wait_operator_accepted(Duration::ZERO, Duration::from_millis(450))
        .await
        .expect("simultaneous .jsonl at deadline must win");
    assert_eq!(outcome2, OperatorAcceptance::Accepted);

    // 3. Neither Stop nor .jsonl at deadline => Err(timeout).
    let reg3 = completion.register_accepted_input("race timeout", obs);
    reg3.mark_delivered_to_tui(false);
    let outcome3 = reg3
        .wait_operator_accepted(Duration::from_millis(20), Duration::from_millis(450))
        .await;
    assert!(outcome3.is_err());
}

#[tokio::test]
async fn t1029_r3_b_hook_jsonl_reply_before_delayed_a_paint_preserves_interrupted_ownership() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig.fake.hook_only_on_enter.store(true, Ordering::SeqCst);

    let transport = PtyTransport::default();
    let session = SessionId::from("s_t1029_r3_r1");
    transport.bind(session.clone(), rig.harness.clone());

    let op_a = "fast cancelled A before B hook jsonl reply";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_t1029_r3_r1_a", "cm_t1029_r3_r1_a", &session.0, op_a)
            .await;

    let transport_a = transport.clone();
    let session_a = session.clone();
    let events_a = prompt_events.clone();
    let task_a = tokio::spawn(async move {
        transport_a
            .admit_operator_prompt(
                &session_a,
                op_a.to_string(),
                events_a,
                WsEvent::AgentUpdate {
                    session_id: session_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a, "clientMessageId": "cm_t1029_r3_r1_a"}),
                },
            )
            .await
    });

    // Wait for A's UserPromptSubmit hook while composer remains Empty, then fire Stop.
    let hook_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();

    let res_a = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("A must fast-cancel")
        .unwrap();
    assert!(res_a.is_err(), "interrupted A must return Err");
    let row_before = CommandIntents::new(&store)
        .get("cmd_t1029_r3_r1_a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_before.status, "cancelled");
    assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));

    // Before delayed restored A paints into the composer, B arrives and completes its entire
    // cross-stream lifecycle (UserPromptSubmit hook + .jsonl credit + assistant reply + Stop)
    // while the composer is still Empty and zero human keystrokes occurred.
    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b = "<nexus from=\"trisha\" id=\"m_t1029_r3_r1_b\">intervening B</nexus>";
    let obs_b = Arc::new(RecordingAcceptance::default());
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness.submit_bus_prompt_observed(msg_b, obs_b.clone()),
    )
    .await
    .expect("B timeout")
    .expect("B ok");
    assert_eq!(obs_b.accepted_count.load(Ordering::SeqCst), 1);

    // Explicitly synthesize B's UserPromptSubmit hook with prompt_id, assistant reply, and Stop
    // while composer is still Empty.
    rig.completion.observe_hooks(
        &[ClaudeHookRecord {
            end_offset: 900,
            hook_at_ms: Some(100),
            session_id: Some("native_t1021".into()),
            prompt_id: Some("p_t1029_r3_b".into()),
            kind: Some("UserPromptSubmit".into()),
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: Some(msg_b.to_string()),
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
        }],
        Some(900),
        true,
    );
    rig.completion
        .observe_forwarder_stats(&ClaudeForwarderStats {
            text_events: 1,
            ..Default::default()
        });
    rig.completion.observe_hooks(
        &[ClaudeHookRecord {
            end_offset: 910,
            hook_at_ms: Some(120),
            session_id: Some("native_t1021".into()),
            prompt_id: Some("p_t1029_r3_b".into()),
            kind: Some("Stop".into()),
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: None,
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
        }],
        Some(910),
        true,
    );
    assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));

    // Now delayed restored A finally paints into the composer with zero human keystrokes!
    rig.fake.show(|s| s.composer = op_a.to_string());
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Next delivery C must STILL recognize & clear A as Interrupted (no HumanDraft/ghost draft,
    // no duplicate TurnEnd, no command_intents rewrite).
    let msg_c = "<nexus from=\"trisha\" id=\"m_t1029_r3_r1_c\">deliver C after delayed A</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig.harness
            .submit_bus_prompt_observed(msg_c, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .expect("C timeout")
    .expect("C ok");

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a, msg_b, msg_c],
        "settled A tombstone must survive B's hook/.jsonl/reply and be cleared (never re-sent)"
    );
    assert!(rig.fake.snapshot(|s| s.composer.trim().is_empty()));
    assert!(rig.screen.saved_drafts().is_empty());

    let row_after = CommandIntents::new(&store)
        .get("cmd_t1029_r3_r1_a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_after.status, "cancelled");
    assert_eq!(row_after.revision, row_before.revision);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_t1029_r3_r1_a"],
    )
    .await;

    // Human-key-advance positive: after B completes, a genuine human keystroke (key_seq bumped)
    // still prunes settled A and preserves the human draft across C.
    let rig2 = make_t1021_rig(T1021OnEnter::Accept, false).await;
    rig2.fake.hook_only_on_enter.store(true, Ordering::SeqCst);
    let transport2 = PtyTransport::default();
    let session2 = SessionId::from("s_t1029_r3_r1_human");
    transport2.bind(session2.clone(), rig2.harness.clone());
    let op_a2 = "fast cancelled A2 before human key advance";
    let (store2, _ws2, _rx2, prompt_events2) =
        setup_operator_prompt_store("cmd_t1029_r3_r1_h", "cm_t1029_r3_r1_h", &session2.0, op_a2)
            .await;

    let transport2_a = transport2.clone();
    let session2_a = session2.clone();
    let events2_a = prompt_events2.clone();
    let task_a2 = tokio::spawn(async move {
        transport2_a
            .admit_operator_prompt(
                &session2_a,
                op_a2.to_string(),
                events2_a,
                WsEvent::AgentUpdate {
                    session_id: session2_a.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": op_a2, "clientMessageId": "cm_t1029_r3_r1_h"}),
                },
            )
            .await
    });
    let hook_deadline2 = tokio::time::Instant::now() + Duration::from_secs(3);
    while rig2.completion.submission_snapshot() == 0 {
        assert!(tokio::time::Instant::now() < hook_deadline2);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(3), rig2.harness.interrupt_active_turn())
        .await
        .unwrap()
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), task_a2)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        CommandIntents::new(&store2)
            .get("cmd_t1029_r3_r1_h")
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );

    rig2.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    let msg_b2 = "<nexus from=\"trisha\" id=\"m_t1029_r3_r1_b2\">B2</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig2.harness
            .submit_bus_prompt_observed(msg_b2, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .unwrap()
    .unwrap();
    rig2.completion
        .observe_forwarder_stats(&ClaudeForwarderStats {
            text_events: 1,
            ..Default::default()
        });

    rig2.screen.record_key_input();
    let human_draft = "human draft typed after B2 reply";
    rig2.fake.show(|s| s.composer = human_draft.to_string());
    tokio::time::sleep(nexus_pty::HUMAN_TYPING_QUIET_WINDOW + Duration::from_millis(50)).await;

    let msg_c2 = "<nexus from=\"trisha\" id=\"m_t1029_r3_r1_c2\">C2 preserves human</nexus>";
    tokio::time::timeout(
        Duration::from_secs(4),
        rig2.harness
            .submit_bus_prompt_observed(msg_c2, Arc::new(RecordingAcceptance::default())),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(
        rig2.fake.snapshot(|s| s.submitted_log.clone()),
        vec![op_a2, msg_b2, msg_c2]
    );
    assert_eq!(
        rig2.fake
            .snapshot(|s| s.composer.trim_start_matches('\u{a0}').to_string()),
        human_draft
    );
}

#[tokio::test]
async fn t1029_r3_atomic_try_retain_operator_queued_closes_post_deadline_stop_race() {
    use crate::daemon::interrupted_prompt::{try_retain_operator_queued, OperatorQueueRetain};
    use nexus_contracts::EventSink;

    struct TestOperatorPromptObserver {
        events: Arc<crate::daemon::routing::PromptDeliveryEvents>,
        session_id: SessionId,
        client_message_id: String,
        accepted_count: AtomicUsize,
        unknown_count: AtomicUsize,
        block_accept: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }

    #[async_trait]
    impl nexus_pty::TurnAcceptanceObserver for TestOperatorPromptObserver {
        async fn accepted(&self) {
            if let Some((entered, release)) = &self.block_accept {
                entered.notify_waiters();
                release.notified().await;
            }
            self.accepted_count.fetch_add(1, Ordering::SeqCst);
        }

        async fn delivery_unknown(&self, reason: &str) {
            self.unknown_count.fetch_add(1, Ordering::SeqCst);
            self.events.input_delivery_unknown(reason).await;
        }

        async fn input_interrupted(&self, reason: &str, delivered: bool) -> Result<(), String> {
            self.events
                .input_interrupted(
                    WsEvent::AgentUpdate {
                        session_id: self.session_id.clone(),
                        kind: AgentUpdateKind::TurnEnd,
                        data: serde_json::json!({
                            "status": "interrupted",
                            "reason": "interrupted",
                            "clientMessageId": self.client_message_id,
                        }),
                    },
                    reason,
                    delivered,
                )
                .await
        }
    }

    // 1. Stop arrives AFTER wait_operator_accepted exits timeout and RIGHT BEFORE
    // try_retain_operator_queued acquires the lock (no .jsonl, no early composer paint).
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let session = SessionId::from("s_t1029_r3_r2");
    let op_text = "post-deadline stop race prompt";
    let (store, _ws, mut rx, prompt_events) =
        setup_operator_prompt_store("cmd_t1029_r3_r2", "cm_t1029_r3_r2", &session.0, op_text).await;
    let obs = Arc::new(TestOperatorPromptObserver {
        events: prompt_events.clone(),
        session_id: session.clone(),
        client_message_id: "cm_t1029_r3_r2".to_string(),
        accepted_count: AtomicUsize::new(0),
        unknown_count: AtomicUsize::new(0),
        block_accept: None,
    });
    let reg = rig.completion.register_accepted_input(op_text, obs.clone());
    reg.mark_delivered_to_tui(false);

    // wait_operator_accepted exits on timeout BEFORE Stop arrives.
    let wait_res = reg
        .wait_operator_accepted(Duration::from_millis(20), Duration::from_millis(450))
        .await;
    assert!(wait_res.is_err());

    // Stop fires between wait_operator_accepted exit and try_retain_operator_queued lock claim.
    rig.completion.mark_interrupted_on_stop(Some(0));
    let reg = match try_retain_operator_queued(reg, obs.clone()).expect("must not error") {
        OperatorQueueRetain::Interrupted(reg) => reg,
        OperatorQueueRetain::Accepted => panic!("unexpected Accepted without .jsonl"),
        OperatorQueueRetain::Retained => panic!("Stop won claim; must NOT mark NativeQueued"),
    };
    assert_eq!(obs.accepted_count.load(Ordering::SeqCst), 0);
    assert_eq!(obs.unknown_count.load(Ordering::SeqCst), 0);
    assert!(
        rig.completion
            .accepted_inputs
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.id == reg.id && !p.retained_after_queue_admission),
        "registration must remain intact and NOT marked retained_after_queue_admission"
    );

    // Settle via the exact harness path -> claimed/started -> cancelled, ZERO done/NativeQueued flap.
    let settle_res = rig
        .harness
        .settle_interrupted_operator_submission(reg)
        .await;
    assert!(settle_res.is_err());

    let repo = CommandIntents::new(&store);
    let row = repo.get("cmd_t1029_r3_r2").await.unwrap().unwrap();
    assert_eq!(row.status, "cancelled");
    let err_json: serde_json::Value =
        serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_json["reason"], "interrupted");
    let res_json: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_json["interrupted"], true);
    assert_eq!(res_json["delivered"], false);

    let mut evt_rows = store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_t1029_r3_r2' ORDER BY seq ASC",
            (),
        )
        .await
        .unwrap();
    let mut states = Vec::new();
    while let Some(r) = evt_rows.next().await.unwrap() {
        states.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(states, vec!["queued", "claimed", "started", "cancelled"]);
    assert_eq!(pending_prompt_receipts_count(&store).await, 0);

    // Late .jsonl arriving after settlement cannot rewrite status or emit extra TurnEnd.
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    let late_row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 800,
            session_id: Some("native_t1021".into()),
            text: op_text.to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some("uuid_t1029_r3_r2_late".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    rig.completion
        .accept_transcript_input_rows(&[late_row])
        .await;
    let row_after_late = repo.get("cmd_t1029_r3_r2").await.unwrap().unwrap();
    assert_eq!(row_after_late.status, "cancelled");
    assert_eq!(row_after_late.revision, row.revision);
    assert_late_accept_blocked_and_single_turn_end(
        &prompt_events,
        &session,
        &mut rx,
        &["cm_t1029_r3_r2"],
    )
    .await;

    // 2a. Accepted priority over simultaneous Stop inside try_retain_operator_queued.
    let completion2 = Arc::new(ClaudeTurnCompletion::new(
        Some("native_t1029_r3_acc".into()),
        None,
    ));
    let obs_acc = Arc::new(RecordingAcceptance::default());
    let reg_acc = completion2.register_accepted_input("accepted beats stop", obs_acc.clone());
    reg_acc.mark_delivered_to_tui(false);
    let acc_row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 100,
            session_id: Some("native_t1029_r3_acc".into()),
            text: "accepted beats stop".to_string(),
            at_ms: Some(now_ms),
        },
        uuid: Some("uuid_t1029_r3_acc".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    completion2.accept_transcript_input_rows(&[acc_row]).await;
    completion2.mark_interrupted_on_stop(Some(0));
    assert!(matches!(
        try_retain_operator_queued(reg_acc, obs_acc.clone()).unwrap(),
        OperatorQueueRetain::Accepted
    ));
    assert_eq!(obs_acc.accepted_count.load(Ordering::SeqCst), 1);
    assert!(obs_acc.unknown_reasons.lock().unwrap().is_empty());

    // 2b. In-flight transcript credit (transcript_credited && accepting while was_accepted() == false)
    // ALSO beats simultaneous Stop inside try_retain_operator_queued!
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let obs_inf = Arc::new(TestOperatorPromptObserver {
        events: prompt_events.clone(),
        session_id: session.clone(),
        client_message_id: "cm_unused".to_string(),
        accepted_count: AtomicUsize::new(0),
        unknown_count: AtomicUsize::new(0),
        block_accept: Some((entered.clone(), release.clone())),
    });
    let reg_inf = completion2.register_accepted_input("inflight beats stop", obs_inf.clone());
    reg_inf.mark_delivered_to_tui(false);
    let completion_bg = completion2.clone();
    let accept_task = tokio::spawn(async move {
        let row = TranscriptUserInputRow {
            input: TranscriptUserInput {
                end_offset: 200,
                session_id: Some("native_t1029_r3_acc".into()),
                text: "inflight beats stop".to_string(),
                at_ms: Some(now_ms),
            },
            uuid: Some("uuid_t1029_r3_inf".into()),
            raw_timestamp: None,
            timestamp: None,
        };
        completion_bg.accept_transcript_input_rows(&[row]).await;
    });
    entered.notified().await;
    assert!(!reg_inf.was_accepted());
    completion2.mark_interrupted_on_stop(Some(0));
    assert!(matches!(
        try_retain_operator_queued(reg_inf, obs_inf.clone()).unwrap(),
        OperatorQueueRetain::Accepted
    ));
    release.notify_waiters();
    accept_task.await.unwrap();
    assert_eq!(obs_inf.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(obs_inf.unknown_count.load(Ordering::SeqCst), 0);

    // 3. Neither accepted nor interrupted -> Retained with retained_after_queue_admission = true.
    let obs_ret = Arc::new(RecordingAcceptance::default());
    let reg_ret = completion2.register_accepted_input("retained queued", obs_ret.clone());
    let ret_id = reg_ret.id;
    reg_ret.mark_delivered_to_tui(true);
    assert!(matches!(
        try_retain_operator_queued(reg_ret, obs_ret).unwrap(),
        OperatorQueueRetain::Retained
    ));
    assert!(completion2
        .accepted_inputs
        .lock()
        .unwrap()
        .iter()
        .any(|p| p.id == ret_id && p.retained_after_queue_admission));
}

#[tokio::test]
async fn t1038_t963_red_busy_operator_held_out_of_native_queue_and_cancelled_on_stop() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, true).await;
    let session_id = "s_red_t1038_t963";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);

    // 1. Open an active native Claude turn.
    let now_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    rig.completion.observe_hooks(
        &[ClaudeHookRecord {
            end_offset: 100,
            hook_at_ms: Some(now_ms),
            session_id: Some("native_t1021".into()),
            prompt_id: Some("prompt_red_1".into()),
            kind: Some("UserPromptSubmit".into()),
            source: None,
            trigger: None,
            custom_instructions: None,
            valid: true,
            prompt: Some("active turn 1".into()),
            agent_id: None,
            agent_type: None,
            agent_transcript_path: None,
            model: None,
            task: None,
            model_switch: None,
            background_tasks: None,
        }],
        Some(100),
        true,
    );
    assert!(rig.completion.has_open_turn());

    // 2. Enqueue operator prompt A while busy: T-1038 requires holding A in command_intents
    //    (pending) rather than pushing A into Claude's native queue where Escape lets Claude run it.
    let prompt_a = "ALPHA_SHOULD_NOT_RUN";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_red_a",
        "cm_red_a",
        &operator,
        session_id,
        prompt_a,
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let row_before_stop = repo.get("cmd_red_a").await.unwrap().unwrap();
    assert_eq!(
        row_before_stop.status, "pending",
        "T-1038: operator prompt A must stay pending in command_intents while Claude is busy"
    );
    assert!(
        rig.fake.snapshot(|s| s.pasted_log.is_empty()),
        "T-1038: operator prompt A must not be pasted into Claude's native queue while busy"
    );

    // 3. Fire harness.interrupt via daemon routing: Stop must cancel pre-Stop pending A as interrupted.
    let caller = nexus_contracts::Caller {
        agent_id: operator.agent_id.clone(),
        session: operator.session_id.clone(),
        name: "operator".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let resp = crate::daemon::routing::route_request(
        &state,
        Some(caller),
        nexus_contracts::Request {
            jsonrpc: "2.0".into(),
            id: Some(nexus_contracts::RequestId::Num(1)),
            method: "interrupt".into(),
            params: Some(serde_json::json!({
                "name": "claude-t1029",
                "agentId": "a_t1029",
                "expectedSessionId": session_id,
            })),
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "harness.interrupt must succeed: {resp:?}"
    );

    let row_after_stop = repo.get("cmd_red_a").await.unwrap().unwrap();
    assert_eq!(
        row_after_stop.status, "cancelled",
        "T-1038/T-1021: Stop must cancel pre-Stop pending operator prompt A"
    );
    assert!(
        rig.fake.snapshot(|s| s.submitted_log.is_empty()),
        "T-1038: cancelled prompt A must never run"
    );
    worker.abort();
}

#[tokio::test]
async fn t1038_busy_operator_prompt_a_stays_queued_cancelled_by_stop_and_b_delivers_after_stop() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, false).await;
    let session_id = "s_t1038_busy_queue";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);
    let queue = CommandQueue::new(&state.store);

    assert!(
        state
            .agent
            .accepts_prompt_while_busy(&SessionId::from(session_id)),
        "bus dispatch retains NativeComposerQueue admission"
    );
    assert!(
        !state
            .agent
            .admits_operator_prompt_while_busy(&SessionId::from(session_id)),
        "headed Claude must hold operator harness.prompt in command_intents while busy"
    );

    // 1. Open an active native turn (tool running) and put a genuine human draft in the composer.
    rig.fake.emit_user_prompt_submit_hook("prior tool turn");
    assert!(rig.completion.has_open_turn());
    let human_draft = "human work in progress";
    rig.fake.show(|s| s.composer = human_draft.to_string());
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Seed an unrelated session's pending prompt to verify Stop never cancels other sessions.
    let other_session = "s_t1038_other_session";
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_t1038_other".into(),
            project: "default".into(),
            name: Some("claude-t1038-other".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&state.store)
        .create(nexus_store::repos::NewSession {
            session_id: SessionId(other_session.into()),
            name: Some("claude-t1038-other".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&state.store)
        .set_agent_id(&SessionId(other_session.into()), "a_t1038_other")
        .await
        .unwrap();
    // Hold `other_session` in boot-pending state so the background prompt worker leaves
    // `cmd_t1038_other` in `pending` until Stop completes.
    nexus_store::repos::InitialPromptDeliveries::new(&state.store)
        .insert_pending_once(nexus_store::repos::InitialPromptInsert {
            runtime_id: other_session.into(),
            agent_id: "a_t1038_other".into(),
            session_id: other_session.into(),
            harness: "claude".into(),
            template: "boot".into(),
            rendered_prompt: "boot".into(),
            client_message_id: "cm_t1038_other_boot".into(),
            created_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();
    repo.insert_pending(nexus_store::repos::NewCommandIntent {
        command_id: "cmd_t1038_other".into(),
        kind: nexus_store::command_kinds::harness::PROMPT.into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_principal_id: None,
        caller_client_key: Some("ck_t1029".into()),
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "claude-t1038-other",
            "agentId": "a_t1038_other",
            "expectedSessionId": other_session,
            "sessionId": other_session,
            "text": "other session prompt",
            "clientMessageId": "cm_t1038_other",
        })
        .to_string(),
        created_at: nexus_common::now(),
    })
    .await
    .unwrap();

    // 2. Enqueue operator prompt A while headed Claude is Busy: A MUST remain pending/queued in
    //    command_intents and MUST NOT be written into Claude's PTY or native composer queue.
    let prompt_a = "prompt A must wait in nexus queue";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1038_a",
        "cm_t1038_a",
        &operator,
        session_id,
        prompt_a,
    ))
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(350)).await;
    let row_a_waiting = repo.get("cmd_t1038_a").await.unwrap().unwrap();
    assert_eq!(row_a_waiting.status, "pending");
    assert_eq!(row_a_waiting.claimed_at, None);
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.escapes)),
        (0, 0, 0),
        "A must not be pasted into Claude's PTY while Busy"
    );
    assert!(rig.fake.snapshot(|s| s.queue.is_empty()));
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), human_draft);

    let snap_before_stop = queue
        .snapshot_with_active_sessions(
            None,
            Some(&AgentId("a_t1029".into())),
            &[SessionId::from(session_id)],
        )
        .await
        .unwrap();
    let entry_a_before = snap_before_stop
        .commands
        .iter()
        .find(|c| c.command_id == "cmd_t1038_a")
        .unwrap();
    assert_eq!(entry_a_before.state, CommandQueueState::Queued);
    assert_eq!(entry_a_before.native_queued, None);
    let seq_before_stop = snap_before_stop.seq;

    // 3. Fire Stop (`interrupt` RPC): synchronously cancels queued A (`errorReason: "interrupted"`,
    //    `errorCode: -32004`, ZERO completed/done/nativeQueued flap) and sends Escape to abort tool.
    let operator_caller = nexus_contracts::Caller {
        session: SessionId(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    let stop_resp = crate::daemon::routing::route_request(
        &state,
        Some(operator_caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "interrupt".into(),
            params: Some(
                serde_json::to_value(nexus_contracts::InterruptRequest {
                    expected_session_id: Some(SessionId::from(session_id)),
                    agent_id: Some(AgentId("a_t1029".into())),
                    name: "claude-t1029".into(),
                    client_message_id: Some("cm_t1038_stop".into()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert_eq!(stop_resp.result.expect("stop ok")["interrupted"], true);
    assert_eq!(rig.fake.snapshot(|s| s.escapes), 1);

    let row_a_cancelled = repo.get("cmd_t1038_a").await.unwrap().unwrap();
    assert_eq!(row_a_cancelled.status, "cancelled");
    let err_a: serde_json::Value =
        serde_json::from_str(row_a_cancelled.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_a["reason"], "interrupted");
    assert_eq!(err_a["code"], -32004);
    assert_eq!(err_a["message"], "prompt interrupted before reply");
    let res_a: serde_json::Value =
        serde_json::from_str(row_a_cancelled.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_a["accepted"], false);
    assert_eq!(res_a["interrupted"], true);
    assert_eq!(res_a["delivered"], false);

    let snap_after_stop = queue
        .snapshot_with_active_sessions(
            None,
            Some(&AgentId("a_t1029".into())),
            &[SessionId::from(session_id)],
        )
        .await
        .unwrap();
    let entry_a_after = snap_after_stop
        .commands
        .iter()
        .find(|c| c.command_id == "cmd_t1038_a")
        .unwrap();
    assert_eq!(entry_a_after.state, CommandQueueState::Cancelled);
    assert_eq!(entry_a_after.error_reason.as_deref(), Some("interrupted"));
    assert_eq!(entry_a_after.error_code, Some(-32004));
    assert_eq!(
        entry_a_after.error.as_deref(),
        Some("prompt interrupted before reply")
    );
    assert_eq!(entry_a_after.native_queued, None);

    let transitions = queue.events_after(seq_before_stop).await.unwrap().events;
    let a_transitions: Vec<_> = transitions
        .iter()
        .filter(|e| e.command_id == "cmd_t1038_a")
        .collect();
    assert_eq!(a_transitions.len(), 1);
    assert_eq!(a_transitions[0].state, CommandQueueState::Cancelled);
    assert_eq!(
        a_transitions[0].error_reason.as_deref(),
        Some("interrupted")
    );
    assert_eq!(a_transitions[0].native_queued, None);

    let mut evt_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_t1038_a' ORDER BY seq ASC",
            (),
        )
        .await
        .unwrap();
    let mut a_states = Vec::new();
    while let Some(r) = evt_rows.next().await.unwrap() {
        a_states.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(
        a_states,
        vec!["queued", "cancelled"],
        "A must settle directly queued -> cancelled with zero done/completed/nativeQueued flap: {a_states:?}"
    );
    assert_eq!(
        repo.get("cmd_t1038_other").await.unwrap().unwrap().status,
        "pending",
        "Stop on target session must never cancel another session's pending prompt"
    );

    // 4. Enqueue B right after Stop while the turn has not emitted Stop hook yet: B MUST NOT be
    //    cancelled by the earlier Stop and waits for Stop hook before delivering.
    let prompt_b = "prompt B submitted after stop";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1038_b",
        "cm_t1038_b",
        &operator,
        session_id,
        prompt_b,
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        repo.get("cmd_t1038_b").await.unwrap().unwrap().status,
        "pending"
    );

    // 5. Switch fake Claude to Accept (idle composer ready) and emit Stop hook closing the turn:
    //    B must deliver & complete `done`, A must NEVER run, and human_draft must survive!
    *rig.fake.on_enter.lock().unwrap() = T1021OnEnter::Accept;
    rig.fake
        .auto_accept_in_completion
        .store(true, Ordering::SeqCst);
    rig.fake.emit_stop_hook();

    let b_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(row_b) = repo.get("cmd_t1038_b").await.unwrap() {
            if row_b.status == "done" {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < b_deadline,
            "B must deliver and settle done after Stop closes the turn"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![prompt_b],
        "A must NEVER run; only B runs after Stop"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.composer.clone()),
        human_draft,
        "human draft must survive untouched"
    );
    assert!(rig.screen.saved_drafts().is_empty());
    worker.abort();
}

#[tokio::test]
async fn t1038_pre_paste_busy_race_in_submit_observed_defers_without_pty_write() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_t1038_pre_paste_race");
    transport.bind(session.clone(), rig.harness.clone());

    let human_draft = "precious human draft";
    rig.fake.show(|s| s.composer = human_draft.to_string());
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Simulate a concurrent turn becoming open after idle claim and right before operator PTY paste.
    rig.fake.emit_user_prompt_submit_hook("concurrent turn");
    assert!(rig.completion.has_open_turn());

    let attempt = crate::daemon::input_priority::OperatorAttempt {
        deadline: std::time::Instant::now() + Duration::from_secs(5),
        requeue: Arc::new(|| Duration::from_millis(50)),
    };
    let err = crate::daemon::input_priority::with_operator_attempt(
        attempt,
        transport.admit_operator_prompt(
            &session,
            "prompt A hitting busy pre-paste fence".into(),
            Arc::new(DiscardClaudeDisplay),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({
                    "text": "prompt A hitting busy pre-paste fence",
                    "clientMessageId": "cm_t1038_race"
                }),
            },
        ),
    )
    .await
    .expect_err("pre-paste busy fence must defer operator prompt while turn is open");

    assert!(
        nexus_pty::parse_headed_pre_entry_deferred(&err.message).is_some(),
        "must fail with typed pre-entry deferral so command_worker returns row to pending: {err:?}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| (s.pastes, s.enters, s.escapes)),
        (0, 0, 0),
        "zero bytes may reach PTY when pre-paste busy fence trips"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.composer.clone()),
        human_draft,
        "human draft must not be disturbed when pre-paste busy fence aborts delivery"
    );
    assert!(
        !rig.completion.operator_waiting(),
        "busy pre-paste deferral must not reserve operator retry or starve bus mail"
    );
    tokio::time::timeout(Duration::from_millis(100), rig.completion.lock_bus_input())
        .await
        .expect("bus lane must not be starved by OPERATOR_RETRY_RESERVE after busy deferral");
    assert_eq!(
        rig.completion
            .activity
            .lock()
            .unwrap()
            .interrupted
            .prompts
            .len(),
        0,
        "no phantom TrackedDeliveredPrompt may be retained when pre-paste fence defers"
    );
    assert!(
        rig.completion.accepted_inputs.lock().unwrap().is_empty(),
        "no pending accepted input may remain after pre-paste busy deferral"
    );
}

#[tokio::test]
async fn t1038_atomic_write_fence_blocks_concurrent_stop_and_busy_at_paste_boundary() {
    use super::super::headed_delivery::OperatorWriteFence;

    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let session_id = "s_t1038_r2_atomic";
    let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;

    let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
    let fence = Arc::new(ObservedOperatorWriteFence {
        stop_fence: Some(crate::daemon::input_priority::OperatorStopFence::new(
            state.stop_fence().clone(),
            session_id.to_string(),
            idle_epoch,
        )),
        completion: rig.completion.clone(),
        enforce_busy_hold: true,
    });

    // 1. Prove `with_write_locked` holds BOTH `SessionStopFence.sessions` and
    //    `completion.activity` simultaneously across the synchronous enqueue callback.
    let mut ran_enqueue = false;
    fence
        .with_write_locked(None, &mut || {}, &mut || {
            ran_enqueue = true;
            assert!(
                state.stop_fence().sessions.try_lock().is_err(),
                "SessionStopFence.sessions must be held across begin_automated_delivery_write"
            );
            assert!(
                rig.completion.activity.try_lock().is_err(),
                "completion.activity must be held across begin_automated_delivery_write"
            );
        })
        .expect("idle session without Stop must admit enqueue");
    assert!(ran_enqueue);
    assert!(state.stop_fence().sessions.try_lock().is_ok());
    assert!(rig.completion.activity.try_lock().is_ok());

    // 2. Stop arrives after initial unlocked check and before final paste write boundary.
    rig.screen.quiet_daemon_keys_for(Duration::from_millis(80));
    let state_stop = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _guard = state_stop.begin_session_stop(session_id);
    });
    let stop_err = crate::daemon::input_priority::with_operator_attempt(
        crate::daemon::input_priority::OperatorAttempt {
            deadline: std::time::Instant::now() + Duration::from_secs(30),
            requeue: Arc::new(|| Duration::from_millis(50)),
        },
        crate::daemon::input_priority::with_operator_stop_fence(
            crate::daemon::input_priority::OperatorStopFence::new(
                state.stop_fence().clone(),
                session_id.to_string(),
                idle_epoch,
            ),
            rig.harness.admit_operator_prompt(
                "prompt A stopped at paste fence",
                Arc::new(RecordingAcceptance::default()),
            ),
        ),
    )
    .await
    .expect_err("Stop before paste enqueue must refuse paste");
    assert_eq!(
        stop_err,
        crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (0, 0));

    // 3. Busy turn opens after initial unlocked check and before final paste write boundary.
    let post_stop_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
    rig.screen.quiet_daemon_keys_for(Duration::from_millis(80));
    let fake_busy = rig.fake.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        fake_busy.emit_user_prompt_submit_hook("concurrent turn at paste fence");
    });
    let busy_err = crate::daemon::input_priority::with_operator_attempt(
        crate::daemon::input_priority::OperatorAttempt {
            deadline: std::time::Instant::now() + Duration::from_secs(30),
            requeue: Arc::new(|| Duration::from_millis(50)),
        },
        crate::daemon::input_priority::with_operator_stop_fence(
            crate::daemon::input_priority::OperatorStopFence::new(
                state.stop_fence().clone(),
                session_id.to_string(),
                post_stop_epoch,
            ),
            rig.harness.admit_operator_prompt(
                "prompt A deferred at paste fence",
                Arc::new(RecordingAcceptance::default()),
            ),
        ),
    )
    .await
    .expect_err("Busy turn opening before paste enqueue must defer paste");
    assert_eq!(
        busy_err,
        nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
    );
    assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (0, 0));
    worker.abort();
}

#[tokio::test]
async fn t1038_paste_to_enter_stop_and_busy_refuse_enter_and_clean_up_paste() {
    // Case A: Stop arrives between Paste and Enter, with a displaced HumanDraft.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_paste_to_enter_stop";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "human work before stop";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        let paste_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_paste_ack.lock().unwrap() = Some((paste_written_notify.clone(), ack_rx));

        let state_stop = state.clone();
        tokio::spawn(async move {
            paste_written_notify.notified().await;
            let _guard = state_stop.begin_session_stop(session_id);
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let observer = Arc::new(RecordingAcceptance::default());
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness
                    .admit_operator_prompt("prompt A interrupted before enter", observer.clone()),
            ),
        )
        .await
        .expect_err("Stop between paste and Enter must interrupt without submitting");

        assert_eq!(
            err,
            crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
        );
        assert_eq!(rig.fake.snapshot(|s| s.pastes), 2);
        assert_eq!(
            rig.fake.snapshot(|s| s.pasted_log.clone()),
            vec![
                "prompt A interrupted before enter".to_string(),
                human_draft.to_string(),
            ],
            "prompt A is pasted once and displaced human draft is restored once via paste"
        );
        assert_eq!(
            rig.fake.snapshot(|s| s.enters),
            0,
            "Enter must NEVER be written after Stop"
        );
        assert!(rig.fake.snapshot(|s| s.submitted_log.is_empty()));
        assert_eq!(
            rig.fake.snapshot(|s| s.composer.clone()),
            human_draft,
            "displaced human draft must be restored cleanly"
        );
        assert_eq!(
            *observer.interrupted_reasons.lock().unwrap(),
            vec![("prompt interrupted before reply".to_string(), false)]
        );
        assert!(rig
            .completion
            .activity
            .lock()
            .unwrap()
            .interrupted
            .prompts
            .is_empty());
        worker.abort();
    }

    // Case B: Busy turn opens between Paste and Enter, with a displaced HumanDraft.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_paste_to_enter_busy";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "human work before busy";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        let paste_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_paste_ack.lock().unwrap() = Some((paste_written_notify.clone(), ack_rx));

        let fake_busy = rig.fake.clone();
        tokio::spawn(async move {
            paste_written_notify.notified().await;
            fake_busy.emit_user_prompt_submit_hook("turn opened between paste and enter");
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness.admit_operator_prompt(
                    "prompt A deferred before enter",
                    Arc::new(RecordingAcceptance::default()),
                ),
            ),
        )
        .await
        .expect_err("Busy turn between paste and Enter must defer without submitting");

        assert_eq!(
            err,
            nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
        );
        assert_eq!(rig.fake.snapshot(|s| s.pastes), 2);
        assert_eq!(
            rig.fake.snapshot(|s| s.pasted_log.clone()),
            vec![
                "prompt A deferred before enter".to_string(),
                human_draft.to_string(),
            ],
            "prompt A is pasted once and displaced human draft is restored once via paste"
        );
        assert_eq!(
            rig.fake.snapshot(|s| s.enters),
            0,
            "Enter must NEVER be written after Busy opens"
        );
        assert!(rig.fake.snapshot(|s| s.submitted_log.is_empty()));
        assert_eq!(
            rig.fake.snapshot(|s| s.composer.clone()),
            human_draft,
            "displaced human draft must be restored cleanly"
        );
        assert!(!rig.completion.operator_waiting());
        assert!(rig.completion.accepted_inputs.lock().unwrap().is_empty());
        worker.abort();
    }
}

#[tokio::test]
async fn t1038_human_draft_clear_fenced_during_key_quiet_and_mid_clear() {
    // Part 1A: Busy arrives during `wait_daemon_keys_quiet` after initial check at 483 passes.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_quiet_busy";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "precious quiet draft";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        rig.screen.quiet_daemon_keys_for(Duration::from_millis(80));
        let fake_busy = rig.fake.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            fake_busy.emit_user_prompt_submit_hook("turn started during draft key quiet");
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness.admit_operator_prompt(
                    "prompt A must not clear draft when busy",
                    Arc::new(RecordingAcceptance::default()),
                ),
            ),
        )
        .await
        .expect_err("Busy during key quiet must block all draft clear writes");

        assert_eq!(
            err,
            nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
        );
        assert_eq!(
            rig.fake.snapshot(|s| (s.clear_writes, s.pastes, s.enters)),
            (0, 0, 0),
            "zero clear/paste/enter writes allowed after Busy"
        );
        assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), human_draft);
        assert!(rig.screen.saved_drafts().is_empty());
        worker.abort();
    }

    // Part 1B: Stop arrives during `wait_daemon_keys_quiet` after initial check at 483 passes.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_quiet_stop";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "precious quiet draft stop";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        rig.screen.quiet_daemon_keys_for(Duration::from_millis(80));
        let state_stop = state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _guard = state_stop.begin_session_stop(session_id);
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let observer = Arc::new(RecordingAcceptance::default());
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness.admit_operator_prompt(
                    "prompt A must not clear draft when stopped",
                    observer.clone(),
                ),
            ),
        )
        .await
        .expect_err("Stop during key quiet must block all draft clear writes");

        assert_eq!(
            err,
            crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
        );
        assert_eq!(
            rig.fake.snapshot(|s| (s.clear_writes, s.pastes, s.enters)),
            (0, 0, 0),
            "zero clear/paste/enter writes allowed after Stop"
        );
        assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), human_draft);
        assert!(rig.screen.saved_drafts().is_empty());
        assert_eq!(
            *observer.interrupted_reasons.lock().unwrap(),
            vec![("prompt interrupted before reply".to_string(), false)]
        );
        worker.abort();
    }

    // Part 2: Busy arrives mid-clear after the first destructive key (0x0b) partially cleared a
    // multi-line draft; subsequent clear keys (0x15/0x7f) must be blocked, full draft preserved,
    // and zero A paste/submission occurs.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_mid_clear_busy";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "line 1\nline 2";
        rig.fake.show(|s| {
            s.composer = human_draft.to_string();
            s.partial_clear_once = Some("line 2".to_string());
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let clear_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_clear_ack.lock().unwrap() = Some((clear_written_notify.clone(), ack_rx));

        let fake_busy = rig.fake.clone();
        tokio::spawn(async move {
            clear_written_notify.notified().await;
            fake_busy.emit_user_prompt_submit_hook("turn started mid draft clear");
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness.admit_operator_prompt(
                    "prompt A mid-clear busy",
                    Arc::new(RecordingAcceptance::default()),
                ),
            ),
        )
        .await
        .expect_err("Busy mid-clear must abort further destructive clear keys");

        assert_eq!(
            err,
            nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
        );
        assert_eq!(
            rig.fake.snapshot(|s| (s.clear_writes, s.pastes, s.enters)),
            (2, 0, 0),
            "only 0x01 + 0x0b before Busy may run; zero 0x15/0x7f, paste, or Enter after Busy"
        );
        assert_eq!(rig.screen.saved_drafts(), vec![human_draft.to_string()]);
        worker.abort();
    }

    // Part 2B: Stop arrives mid-clear after the first destructive key (0x0b); subsequent clear keys
    // must be blocked, full draft preserved, and zero A paste/submission occurs.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_mid_clear_stop";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "line 1\nline 2";
        rig.fake.show(|s| {
            s.composer = human_draft.to_string();
            s.partial_clear_once = Some("line 2".to_string());
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let clear_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_clear_ack.lock().unwrap() = Some((clear_written_notify.clone(), ack_rx));

        let state_stop = state.clone();
        tokio::spawn(async move {
            clear_written_notify.notified().await;
            let _guard = state_stop.begin_session_stop(session_id);
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let observer = Arc::new(RecordingAcceptance::default());
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness
                    .admit_operator_prompt("prompt A mid-clear stop", observer.clone()),
            ),
        )
        .await
        .expect_err("Stop mid-clear must abort further destructive clear keys");

        assert_eq!(
            err,
            crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
        );
        assert_eq!(
            rig.fake.snapshot(|s| (s.clear_writes, s.pastes, s.enters)),
            (2, 0, 0),
            "only 0x01 + 0x0b before Stop may run; zero 0x15/0x7f, paste, or Enter after Stop"
        );
        assert_eq!(rig.screen.saved_drafts(), vec![human_draft.to_string()]);
        assert_eq!(
            *observer.interrupted_reasons.lock().unwrap(),
            vec![("prompt interrupted before reply".to_string(), false)]
        );
        worker.abort();
    }
}

#[tokio::test]
async fn t1038_enter_publishes_receipt_baseline_before_native_enqueue_accepts_immediate_hook_and_excludes_stale(
) {
    // Part 1: Operator prompt (`enforce = true` with `ObservedOperatorWriteFence`).
    {
        let dir = tempfile::tempdir().unwrap();
        let hook_log_path = dir.path().join("hooks.jsonl");
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        rig.completion.attach_hook_source(hook_log_path.clone());
        *rig.fake.immediate_hook_on_enter_log.lock().unwrap() = Some(hook_log_path.clone());

        let session_id = "s_t1038_r2_immediate_op";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let prompt_text = "operator prompt immediate enter receipt";

        let paste_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_paste_ack.lock().unwrap() = Some((paste_written_notify.clone(), ack_rx));

        let observer = Arc::new(RecordingAcceptance::default());
        let observer_bg = observer.clone();
        let completion_bg = rig.completion.clone();
        let hook_path_bg = hook_log_path.clone();
        tokio::spawn(async move {
            paste_written_notify.notified().await;
            assert!(
                completion_bg
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|p| p.awaiting_enter.is_some()),
                "paste_awaits_enter must be armed before Enter"
            );
            let (stale_end, stale_hook) = append_hook_log_row(
                &hook_path_bg,
                &serde_json::json!({
                    "event": "UserPromptSubmit",
                    "session_id": "native_t1021",
                    "prompt_id": "stale_op",
                    "prompt": prompt_text,
                }),
            );
            completion_bg.observe_hooks(&[stale_hook], Some(stale_end), true);
            assert_eq!(observer_bg.accepted_count.load(Ordering::SeqCst), 0);
            assert!(
                completion_bg
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|p| p.receipt.is_none()
                        && !p.receipt_bound.load(Ordering::SeqCst)
                        && !p.accepted.load(Ordering::SeqCst)),
                "stale pre-Enter hook must never bind while awaiting_enter"
            );
            let (stop_end, stop_hook) = append_hook_log_row(
                &hook_path_bg,
                &serde_json::json!({
                    "event": "Stop",
                    "session_id": "native_t1021",
                    "prompt_id": "stale_op",
                }),
            );
            completion_bg.observe_hooks(&[stop_hook], Some(stop_end), true);
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let res = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness
                    .admit_operator_prompt(prompt_text, observer.clone()),
            ),
        )
        .await;

        assert_eq!(res, Ok(nexus_contracts::OperatorPromptAdmission::Submitted));
        assert_eq!(observer.accepted_count.load(Ordering::SeqCst), 1);
        assert!(rig
            .completion
            .activity
            .lock()
            .unwrap()
            .open
            .as_ref()
            .and_then(|o| o.prompt_id.as_deref())
            .is_some_and(|pid| pid.starts_with("genuine_")));
        assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
        worker.abort();
    }

    // Part 2: Bus prompt (`enforce = false` / unfenced path).
    {
        let dir = tempfile::tempdir().unwrap();
        let hook_log_path = dir.path().join("hooks.jsonl");
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        rig.completion.attach_hook_source(hook_log_path.clone());
        *rig.fake.immediate_hook_on_enter_log.lock().unwrap() = Some(hook_log_path.clone());

        let bus_text = "<nexus from=\"trisha\" id=\"m_t1038_r2_bus\">bus immediate enter</nexus>";
        let paste_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_paste_ack.lock().unwrap() = Some((paste_written_notify.clone(), ack_rx));

        let observer = Arc::new(RecordingAcceptance::default());
        let observer_bg = observer.clone();
        let completion_bg = rig.completion.clone();
        let hook_path_bg = hook_log_path.clone();
        tokio::spawn(async move {
            paste_written_notify.notified().await;
            assert!(
                completion_bg
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|p| p.awaiting_enter.is_some()),
                "paste_awaits_enter must be armed before Enter for bus delivery"
            );
            let (stale_end, stale_hook) = append_hook_log_row(
                &hook_path_bg,
                &serde_json::json!({
                    "event": "UserPromptSubmit",
                    "session_id": "native_t1021",
                    "prompt_id": "stale_bus",
                    "prompt": bus_text,
                }),
            );
            completion_bg.observe_hooks(&[stale_hook], Some(stale_end), true);
            assert_eq!(observer_bg.accepted_count.load(Ordering::SeqCst), 0);
            assert!(
                completion_bg
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|p| p.receipt.is_none()
                        && !p.receipt_bound.load(Ordering::SeqCst)
                        && !p.accepted.load(Ordering::SeqCst)),
                "stale pre-Enter bus hook must never bind while awaiting_enter"
            );
            let (stop_end, stop_hook) = append_hook_log_row(
                &hook_path_bg,
                &serde_json::json!({
                    "event": "Stop",
                    "session_id": "native_t1021",
                    "prompt_id": "stale_bus",
                }),
            );
            completion_bg.observe_hooks(&[stop_hook], Some(stop_end), true);
            let _ = ack_tx.send(Ok(()));
        });

        let bus_res = rig
            .harness
            .submit_bus_prompt_observed(bus_text, observer.clone())
            .await;

        assert!(
            matches!(bus_res, Ok(nexus_contracts::BusPromptAdmission::Submitted)),
            "immediate-at-Enter bus hook/transcript must succeed: {bus_res:?}"
        );
        assert_eq!(observer.accepted_count.load(Ordering::SeqCst), 1);
        assert!(rig
            .completion
            .activity
            .lock()
            .unwrap()
            .open
            .as_ref()
            .and_then(|o| o.prompt_id.as_deref())
            .is_some_and(|pid| pid.starts_with("genuine_")));
        assert_eq!(rig.fake.snapshot(|s| (s.pastes, s.enters)), (1, 1));
    }
}

#[tokio::test]
async fn t1038_after_successful_human_draft_clear_stop_and_busy_restore_full_draft_without_a_paste()
{
    // Part 1: Stop arrives after HumanDraft clear succeeds (composer is Empty, draft returned)
    // and before A paste runs.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_after_clear_stop";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "HUMAN_DRAFT_AFTER_CLEAR";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        let clear_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_clear_ack.lock().unwrap() = Some((clear_written_notify.clone(), ack_rx));

        let state_stop = state.clone();
        let fake_check = rig.fake.clone();
        tokio::spawn(async move {
            clear_written_notify.notified().await;
            assert!(
                fake_check.snapshot(|s| s.composer.is_empty()),
                "clear must have emptied the composer before Stop fires"
            );
            let _guard = state_stop.begin_session_stop(session_id);
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let observer = Arc::new(RecordingAcceptance::default());
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness
                    .admit_operator_prompt("prompt A after clear stop", observer.clone()),
            ),
        )
        .await
        .expect_err("Stop after successful draft clear must abort without pasting A");

        assert_eq!(
            err,
            crate::daemon::input_priority::PRE_WRITE_INTERRUPTED_ERROR
        );
        assert_eq!(rig.fake.snapshot(|s| s.enters), 0);
        assert!(rig.fake.snapshot(|s| s.submitted_log.is_empty()));
        assert!(
            rig.fake
                .snapshot(|s| s.pasted_log.iter().all(|p| !p.contains("prompt A"))),
            "zero A paste may occur after Stop"
        );
        assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), human_draft);
        assert_eq!(
            *observer.interrupted_reasons.lock().unwrap(),
            vec![("prompt interrupted before reply".to_string(), false)]
        );
        worker.abort();
    }

    // Part 2: Busy arrives after HumanDraft clear succeeds (composer is Empty, draft returned)
    // and before A paste runs.
    {
        let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
        let session_id = "s_t1038_r3_after_clear_busy";
        let (state, _operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
        let human_draft = "HUMAN_DRAFT_AFTER_CLEAR";
        rig.fake.show(|s| s.composer = human_draft.to_string());
        tokio::time::sleep(Duration::from_millis(50)).await;

        let clear_written_notify = Arc::new(tokio::sync::Notify::new());
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        *rig.fake.held_clear_ack.lock().unwrap() = Some((clear_written_notify.clone(), ack_rx));

        let fake_busy = rig.fake.clone();
        tokio::spawn(async move {
            clear_written_notify.notified().await;
            assert!(
                fake_busy.snapshot(|s| s.composer.is_empty()),
                "clear must have emptied the composer before Busy fires"
            );
            fake_busy.emit_user_prompt_submit_hook("turn opened right after clear");
            let _ = ack_tx.send(Ok(()));
        });

        let idle_epoch = state.stop_fence().epoch_if_idle(session_id).unwrap();
        let err = crate::daemon::input_priority::with_operator_attempt(
            crate::daemon::input_priority::OperatorAttempt {
                deadline: std::time::Instant::now() + Duration::from_secs(30),
                requeue: Arc::new(|| Duration::from_millis(50)),
            },
            crate::daemon::input_priority::with_operator_stop_fence(
                crate::daemon::input_priority::OperatorStopFence::new(
                    state.stop_fence().clone(),
                    session_id.to_string(),
                    idle_epoch,
                ),
                rig.harness.admit_operator_prompt(
                    "prompt A after clear busy",
                    Arc::new(RecordingAcceptance::default()),
                ),
            ),
        )
        .await
        .expect_err("Busy after successful draft clear must defer without pasting A");

        assert_eq!(
            err,
            nexus_pty::headed_pre_entry_deferred_error(BUSY_OPERATOR_DEFER_REASON)
        );
        assert_eq!(rig.fake.snapshot(|s| s.enters), 0);
        assert!(rig.fake.snapshot(|s| s.submitted_log.is_empty()));
        assert!(
            rig.fake
                .snapshot(|s| s.pasted_log.iter().all(|p| !p.contains("prompt A"))),
            "zero A paste may occur after Busy"
        );
        assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), human_draft);
        assert!(rig.completion.accepted_inputs.lock().unwrap().is_empty());
        worker.abort();
    }
}

#[tokio::test]
async fn t963_t1021_t1038_busy_operator_held_and_cancelled_while_bus_queued_resumes_after_stop() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, true).await;
    let session_id = "s_unified_t963_t1021_t1038";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);
    let queue = CommandQueue::new(&state.store);

    // 1. Open an active native turn.
    rig.fake.emit_user_prompt_submit_hook("active turn 1");
    assert!(rig.completion.has_open_turn());

    // 2. Bus delivery enters Claude's native composer queue while Busy (T-1038 preserves
    //    NativeComposerQueue for bus, and T-963 captures its exact stop_queue_row).
    let bus_msg = "<nexus from=\"trisha\" id=\"m_unified\">bus queued while busy</nexus>";
    let bus_obs = Arc::new(RecordingAcceptance::default());
    let bus_adm = tokio::time::timeout(
        Duration::from_secs(3),
        rig.harness
            .submit_bus_prompt_observed(bus_msg, bus_obs.clone()),
    )
    .await
    .expect("bus queue timeout")
    .expect("bus queue ok");
    let bus_settlement = match bus_adm {
        nexus_contracts::BusPromptAdmission::NativeQueued(s) => s,
        other => panic!("expected NativeQueued for busy bus prompt, got {other:?}"),
    };
    assert_eq!(rig.fake.snapshot(|s| s.queue.clone()), vec![bus_msg]);
    assert_eq!(bus_obs.accepted_count.load(Ordering::SeqCst), 0);

    // 3. Operator prompt A arrives while Busy: T-1038 holds A in command_intents (`pending`),
    //    never pasting or pushing it into Claude's native queue ahead of or behind `bus_msg`.
    let prompt_a = "operator prompt A held by t1038";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_uni_a",
        "cm_uni_a",
        &operator,
        session_id,
        prompt_a,
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    let row_a = repo.get("cmd_uni_a").await.unwrap().unwrap();
    assert_eq!(row_a.status, "pending");
    assert_eq!(row_a.claimed_at, None);
    assert_eq!(
        rig.fake
            .snapshot(|s| (s.pastes, s.enters, s.escapes, s.send_now)),
        (1, 1, 0, 0),
        "only bus_msg may be pasted/entered while Busy; operator A stays in command_intents"
    );
    assert_eq!(rig.fake.snapshot(|s| s.queue.clone()), vec![bus_msg]);

    // 4. Local operator fires Stop:
    //    - T-1038 synchronously cancels A (`cancelled`, `errorReason: "interrupted"`, zero flap).
    //    - T-963 captures `bus_msg` and sends Escape, holding `CLAUDE_SEND_QUEUED_NOW` until the
    //      native Stop hook confirms the interrupted turn closed.
    let operator_caller = nexus_contracts::Caller {
        session: SessionId(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    let stop_resp = crate::daemon::routing::route_request(
        &state,
        Some(operator_caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "interrupt".into(),
            params: Some(
                serde_json::to_value(nexus_contracts::InterruptRequest {
                    expected_session_id: Some(SessionId::from(session_id)),
                    agent_id: Some(AgentId("a_t1029".into())),
                    name: "claude-t1029".into(),
                    client_message_id: Some("cm_uni_stop".into()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert_eq!(stop_resp.result.expect("stop ok")["interrupted"], true);
    assert_eq!(rig.fake.snapshot(|s| s.escapes), 1);

    let row_a_cancelled = repo.get("cmd_uni_a").await.unwrap().unwrap();
    assert_eq!(row_a_cancelled.status, "cancelled");
    let snap_after_stop = queue
        .snapshot_with_active_sessions(
            None,
            Some(&AgentId("a_t1029".into())),
            &[SessionId::from(session_id)],
        )
        .await
        .unwrap();
    let entry_a = snap_after_stop
        .commands
        .iter()
        .find(|c| c.command_id == "cmd_uni_a")
        .unwrap();
    assert_eq!(entry_a.state, CommandQueueState::Cancelled);
    assert_eq!(entry_a.error_reason.as_deref(), Some("interrupted"));
    assert_eq!(entry_a.error_code, Some(-32004));

    // 5. Wait briefly to verify T-963 holds `CLAUDE_SEND_QUEUED_NOW` before Stop hook, then emit
    //    Stop hook closing Turn 1: T-963 resumes `bus_msg` via `\x18\x13`, settling `bus_settlement`
    //    and `bus_obs`.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        rig.fake.snapshot(|s| s.send_now),
        0,
        "T-963 must not send CLAUDE_SEND_QUEUED_NOW before native Stop hook confirms Turn 1 closed"
    );
    rig.fake.emit_stop_hook();
    tokio::time::timeout(Duration::from_secs(3), bus_settlement)
        .await
        .expect("bus settlement timeout")
        .expect("bus settlement ok");
    let obs_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bus_obs.accepted_count.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < obs_deadline,
            "bus observer must be credited once after T-963 send_now"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(rig.fake.snapshot(|s| s.send_now), 1);
    assert_eq!(bus_obs.accepted_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![bus_msg]
    );
    assert!(
        rig.completion.has_open_turn(),
        "bus_msg's resumed turn must be active after T-963 continuation"
    );

    // 6. Enqueue operator prompt B while `bus_msg`'s resumed turn is active: T-1038 holds B in
    //    `command_intents` (`pending`) while Busy, then delivers B cleanly after Turn 2 closes.
    *rig.fake.on_enter.lock().unwrap() = T1021OnEnter::Accept;
    let prompt_b = "operator prompt B after stop";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_uni_b",
        "cm_uni_b",
        &operator,
        session_id,
        prompt_b,
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        repo.get("cmd_uni_b").await.unwrap().unwrap().status,
        "pending",
        "B must stay queued while bus_msg's resumed turn is active"
    );

    // 7. Native Stop hook closes `bus_msg`'s turn: B now delivers cleanly in order after `bus_msg`.
    rig.fake.emit_stop_hook();
    let b_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(row_b) = repo.get("cmd_uni_b").await.unwrap() {
            if row_b.status == "done" {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < b_deadline,
            "B must deliver and settle done after bus_msg's turn completes"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![bus_msg, prompt_b],
        "bus_msg resumes after Stop and B delivers after bus_msg; cancelled A never runs"
    );
    assert!(rig.screen.saved_drafts().is_empty());
    worker.abort();
}

/// Earl 2026-12-09 21:22:25 (Nexus 7.3/7.5, live redirect path): a redirect into busy headed
/// Claude sends its own Esc, so Claude writes a structured interrupted record for the turn it was
/// running. When that record is observed after the redirect's own Enter but before its native
/// receipt, the interruption of the *named earlier* turn must not be pinned on the redirect: the
/// redirect was reported -32011 "delivery outcome unknown" although Claude received it 14 ms later,
/// and Lens showed it unsent plus a second, uncorrelated bubble.
#[tokio::test]
async fn redirect_is_not_marked_interrupted_by_the_earlier_turn_its_own_esc_interrupted() {
    use nexus_harness_claude::native::turn_observation::{
        ClaudeNativeTurnRecord, ClaudeNativeTurnRecordKind,
    };
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let transport = PtyTransport::default();
    let session = SessionId::from("s_redirect");
    transport.bind(session.clone(), rig.harness.clone());
    let text = "NO the box is linked as a peer, not as owner";
    let (_store, _ws, _rx, events) =
        setup_operator_prompt_store("cmd_redirect", "cm_redirect", "s_redirect", text).await;

    // Native facts in Earl's order, driven when the redirect's Enter lands.
    let completion = rig.completion.clone();
    let fake = rig.fake.clone();
    let native = tokio::spawn(async move {
        // Claude writes its interrupted row when it handles the redirect's Esc, before the paste
        // (Earl's transcript: interrupted row 21:22:25.217, redirect row .344).
        for _ in 0..2000 {
            if fake.snapshot(|s| s.escapes) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let at_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
        // The daemon only observes that row later, after the redirect's own Enter.
        for _ in 0..2000 {
            if fake.snapshot(|s| s.enters) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // 1. Claude's interrupted record for the turn the redirect's Esc ended. That turn is not a
        //    Nexus-tracked prompt (a terminal or task-notification turn, or already replied).
        let interrupted = ClaudeNativeTurnRecord {
            native_session_id: "native_t1021".into(),
            record_id: "uuid_interrupted_prev".into(),
            parent_record_id: Some("uuid_partial_assistant".into()),
            at_ms,
            kind: ClaudeNativeTurnRecordKind::Interrupted {
                prompt_id: "p_running_before_redirect".into(),
                message_id: "msg_partial".into(),
            },
        };
        {
            let mut state = completion.activity.lock().unwrap();
            completion.observe_turn_records_and_notify(
                &mut state,
                &[],
                &[(interrupted, 1)],
                Some("native_t1021"),
                None,
            );
        }
        // 2. Claude's own receipt for the redirect, a moment later.
        tokio::time::sleep(Duration::from_millis(30)).await;
        submit_claude_transcript(&completion, "native_t1021", "p_redirect", text, 500).await;
    });

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"text": text, "clientMessageId": "cm_redirect"}),
    };
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        transport.steer_observed(&session, text.to_string(), events.clone(), accepted_event),
    )
    .await
    .expect("redirect timeout");
    native.await.unwrap();
    assert!(
        result.is_ok(),
        "a redirect Claude received must not be reported as an unknown outcome: {result:?}"
    );
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![text.to_string()]
    );
}

/// Theo's residual (b6e4f20f review): the human-Enter (`submit_with_operator_text`) path. Nexus
/// never presses Enter, so no Enter-time stamp exists; the receipt carries no Claude prompt id.
/// Native order: receipt written < interruption written < Nexus observes the receipt (credit)
/// < Nexus observes the interruption. The interruption is for this very prompt and must mark it.
#[tokio::test]
async fn residual_human_enter_omitted_id_interruption_after_receipt_marks_the_prompt() {
    use nexus_harness_claude::native::turn_observation::{
        ClaudeNativeTurnRecord, ClaudeNativeTurnRecordKind,
    };
    let rig = make_t1021_rig(T1021OnEnter::Accept, false).await;
    let text = "operator text submitted by the human's own Enter";
    let observer = Arc::new(RecordingAcceptance::default());
    // Registered exactly as submit_observed registers an operator prompt.
    let accepted = rig
        .completion
        .register_accepted_input(rig.raw_input.submitted_text(text).into_owned(), observer);
    // 1. The human presses Enter; Claude writes its receipt (no prompt id on this hook).
    let receipt_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    // 2. Claude is interrupted right after; its interrupted row is written now.
    let interrupted_ms = u64::try_from(nexus_common::now()).unwrap_or(1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    // 3. Nexus observes the receipt (hook without id, then the transcript row): delivery credit.
    let hook = ClaudeHookRecord {
        end_offset: 100,
        hook_at_ms: Some(receipt_ms),
        session_id: Some("native_t1021".into()),
        prompt_id: None,
        kind: Some("UserPromptSubmit".into()),
        source: None,
        trigger: None,
        custom_instructions: None,
        valid: true,
        prompt: Some(text.to_string()),
        agent_id: None,
        agent_type: None,
        agent_transcript_path: None,
        model: None,
        task: None,
        model_switch: None,
        background_tasks: None,
    };
    rig.completion.observe_hooks(&[hook], Some(100), true);
    let row = TranscriptUserInputRow {
        input: TranscriptUserInput {
            end_offset: 100,
            session_id: Some("native_t1021".into()),
            text: text.to_string(),
            at_ms: Some(receipt_ms),
        },
        uuid: Some("uuid_human_enter".into()),
        raw_timestamp: None,
        timestamp: None,
    };
    rig.completion.accept_transcript_input_rows(&[row]).await;
    // 4. Nexus observes the interrupted row later in the same file.
    let record = ClaudeNativeTurnRecord {
        native_session_id: "native_t1021".into(),
        record_id: "uuid_human_enter_interrupted".into(),
        parent_record_id: Some("uuid_human_enter_partial".into()),
        at_ms: interrupted_ms,
        kind: ClaudeNativeTurnRecordKind::Interrupted {
            prompt_id: "p_human_enter_unbound".into(),
            message_id: "msg_human_enter_partial".into(),
        },
    };
    {
        let mut state = rig.completion.activity.lock().unwrap();
        rig.completion.observe_turn_records_and_notify(
            &mut state,
            &[],
            &[(record, 200)],
            Some("native_t1021"),
            None,
        );
    }
    let state = rig.completion.activity.lock().unwrap();
    let tracked = state
        .interrupted
        .prompts
        .iter()
        .rev()
        .find(|t| t.pending_id == accepted.id)
        .cloned();
    drop(state);
    let tracked = tracked.expect("operator prompt is tracked");
    assert!(
        tracked.delivered_to_tui,
        "the native receipt credited delivery"
    );
    assert!(
        tracked.interrupted,
        "an interruption Claude recorded after this prompt's own receipt must mark it"
    );
}

#[tokio::test]
async fn t1255_headed_claude_compact_succeeds_after_reused_prompt_id_stop() {
    // Reproduces exact PA 8.2 live failure at 01:25:27:
    // Turn 1: UserPromptSubmit(13d6773d) -> Stop(13d6773d)
    // Turn 2 (queued): UserPromptSubmit(13d6773d reused) -> Stop(a17fa1b1 fresh)
    // Then Operator runs Compact (`harness.compact`) -> previously failed immediately with
    // "native turn is already open"; must now succeed and submit `/compact`.
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let sid = rig.fake.native_session.lock().unwrap().clone();
    let submit = |pid: &str, offset: u64, at: u64, prompt: &str| {
        parse_hook_record(
            &serde_json::json!({
                "event": "UserPromptSubmit",
                "at": at,
                "payload": {"session_id": sid, "prompt_id": pid, "prompt": prompt}
            }),
            offset,
        )
    };
    let stop = |pid: &str, offset: u64, at: u64| {
        parse_hook_record(
            &serde_json::json!({
                "event": "Stop",
                "at": at,
                "payload": {"session_id": sid, "prompt_id": pid, "stop_hook_active": false}
            }),
            offset,
        )
    };
    rig.completion
        .observe_hooks(&[submit("13d6773d", 100, 1_000, "first")], Some(100), true);
    rig.completion
        .observe_hooks(&[stop("13d6773d", 200, 2_000)], Some(200), true);
    rig.completion
        .observe_hooks(&[submit("13d6773d", 300, 2_014, "queued")], Some(300), true);
    rig.completion
        .observe_hooks(&[stop("a17fa1b1", 400, 10_000)], Some(400), true);

    rig.harness
        .compact()
        .await
        .expect("T-1255: headed Claude compact must succeed after reused-prompt_id queued turn finishes");
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec!["/compact".to_string()]
    );
}

#[tokio::test]
async fn t1254_pre_assistant_stop_returns_prompt_to_composer_and_next_prompt_delivers() {
    // Reproduces Earl's exact 3-step T-1254 flow on real Claude Code 2.1.334:
    // 1. Type Prompt 1 -> delivered, UserPromptSubmit opens turn, footer shows `esc to interrupt`.
    // 2. Press Stop (`harness.interrupt`) -> pre-assistant Esc fires NO Stop hook and NO
    //    transcript Interrupted row; Claude clears `esc to interrupt` and returns Prompt 1 into
    //    the composer.
    // 3. Type Prompt 2 and press Enter -> must NOT stay stuck queued in `command_intents`;
    //    the turn must close, Prompt 1 must be cleared from composer, and Prompt 2 must deliver.
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    rig.fake.show(|s| {
        s.escape_returns_last_submitted_to_composer = true;
    });
    let session_id = "s_t1254_stop_next";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);

    // 1. Deliver Prompt 1 through command_intents.
    let prompt_1 = "write a long essay about ocean tides";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1254_1",
        "cm_t1254_1",
        &operator,
        session_id,
        prompt_1,
    ))
    .await
    .unwrap();
    let d1 = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if repo.get("cmd_t1254_1").await.unwrap().unwrap().status == "done"
            && rig.completion.has_open_turn()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < d1,
            "Prompt 1 must deliver and open the turn"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.fake.show(|s| s.footer_busy = true);
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 2. Press Stop (`harness.interrupt`) — NO Stop hook or Interrupted transcript row arrives.
    let caller = nexus_contracts::Caller {
        agent_id: operator.agent_id.clone(),
        session: operator.session_id.clone(),
        name: "operator".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let resp = crate::daemon::routing::route_request(
        &state,
        Some(caller),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
            id: Some(nexus_contracts::RequestId::Num(1)),
            method: "interrupt".into(),
            params: Some(serde_json::json!({
                "name": "claude-t1029",
                "agentId": "a_t1029",
                "expectedSessionId": session_id,
            })),
        },
    )
    .await;
    assert!(resp.error.is_none(), "harness.interrupt must succeed: {resp:?}");

    // 3. Immediately enqueue Prompt 2 and verify it is NOT stuck queued.
    let prompt_2 = "reply with just OK";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_t1254_2",
        "cm_t1254_2",
        &operator,
        session_id,
        prompt_2,
    ))
    .await
    .unwrap();
    let d2 = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if repo.get("cmd_t1254_2").await.unwrap().unwrap().status == "done" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < d2,
            "T-1254: Prompt 2 stayed stuck queued after pre-assistant Stop (has_open_turn={})",
            rig.completion.has_open_turn()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rig.fake.snapshot(|s| s.submitted_log.clone()),
        vec![prompt_1, prompt_2],
        "Prompt 2 must deliver cleanly after clearing returned Prompt 1"
    );
    worker.abort();
}

#[tokio::test]
async fn t1254_pre_assistant_stop_does_not_close_turn_while_footer_busy_or_human_typed() {
    // Negative controls:
    // (a) If Claude's footer still shows `esc to interrupt`, returning text must NOT close the turn.
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    rig.fake.emit_user_prompt_submit_hook("active prompt");
    rig.fake.show(|s| {
        s.footer_busy = true;
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    rig.harness.stop_active_turn().await.unwrap();
    // Simulate text appearing in composer while footer is STILL busy.
    rig.fake.show(|s| {
        s.composer = "active prompt".into();
        s.footer_busy = true;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        rig.completion.has_open_turn(),
        "must not close open turn while Claude footer still shows `esc to interrupt`"
    );

    // (b) If a human typed after Stop (advancing key_seq), composer text matching open prompt
    //     must NOT close the turn.
    let rig2 = make_t1021_rig(T1021OnEnter::Accept, true).await;
    rig2.fake.emit_user_prompt_submit_hook("active prompt");
    rig2.fake.show(|s| s.footer_busy = true);
    tokio::time::sleep(Duration::from_millis(30)).await;
    rig2.harness.stop_active_turn().await.unwrap();
    rig2.screen.record_human_input();
    rig2.fake.show(|s| {
        s.composer = "active prompt".into();
        s.footer_busy = false;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        rig2.completion.has_open_turn(),
        "must not close open turn after human input advanced key_seq"
    );
}

#[test]
fn t1254_closed_composer_without_footer_is_not_idle_evidence() {
    let pane = format!("{RULE}\n❯ active prompt\n{RULE}");
    assert_eq!(
        TuiSubmitStrategy::Claude.claude_footer_shows_interrupt_hint(&pane),
        None,
        "a clipped or partially redrawn footer cannot prove the interrupt hint has gone"
    );
}

#[tokio::test]
async fn t1254_wrapped_draft_present_before_stop_is_not_a_return_witness() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let prompt = "cut here report back";
    rig.fake.emit_user_prompt_submit_hook(prompt);
    rig.fake.show(|s| s.composer = "cut here\nreport back".into());
    let strategy = TuiSubmitStrategy::Claude;
    let ready = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        let (full, non_dim) = rig.screen.draft_panes_for(strategy);
        if let nexus_pty::ComposerDraftState::Readable(draft) =
            strategy.inspect_composer_draft(&full, &non_dim)
        {
            if nexus_harness_claude::native::input_recovery::matches_interrupted_composer_text(
                prompt, &draft,
            ) {
                assert!(!nexus_harness_claude::native::receipt::matches_submitted_prompt(
                    prompt, &draft,
                ));
                break;
            }
        }
        assert!(tokio::time::Instant::now() < ready, "wrapped draft never painted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(rig.completion.has_open_turn());
    rig.harness.stop_active_turn().await.unwrap();
    assert_eq!(rig.fake.snapshot(|s| s.escapes), 1);
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), "cut here\nreport back");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        rig.completion.has_open_turn(),
        "the unchanged wrapped composer is not evidence that Escape returned the open prompt"
    );
}

#[test]
fn t1254_clipped_busy_hint_is_not_idle_evidence() {
    let pane = format!(
        "{RULE}\n❯ active prompt\n{RULE}\n  ⏵⏵ auto mode on (shift+tab to cycle) · esc to interru"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.claude_footer_shows_interrupt_hint(&pane),
        None,
        "the visible prefix of the busy hint makes idle unproven"
    );
}

#[tokio::test]
async fn t1254_other_queued_draft_in_composer_does_not_close_the_open_prompt() {
    let rig = make_t1021_rig(T1021OnEnter::Accept, true).await;
    let queued = "the separate native queued prompt";
    rig.fake.emit_user_prompt_submit_hook("the active foreground prompt");
    let reg = rig.completion.register_accepted_input(
        queued,
        Arc::new(RecordingAcceptance::default()),
    );
    reg.mark_delivered_to_tui(true);
    rig.fake.show(|s| {
        s.footer_busy = true;
        s.queue.push(queued.into());
        s.escape_moves_queue_to_composer = true;
    });
    tokio::time::sleep(Duration::from_millis(35)).await;
    rig.harness.interrupt_active_turn().await.unwrap();
    assert_eq!(rig.fake.snapshot(|s| s.composer.clone()), queued);
    rig.fake.show(|s| s.footer_busy = false);
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert!(
        rig.completion.has_open_turn(),
        "the separate queued draft is not a receipt for returning the active foreground prompt"
    );
}

#[tokio::test]
async fn headed_claude_admits_mid_turn_operator_prompt_into_native_queue_immediately() {
    let rig = make_t1021_rig(T1021OnEnter::Queue, false).await;
    let session_id = "s_headed_claude_busy_admit";
    let (state, operator, worker) = setup_t1029_worker_state(&rig, session_id).await;
    let repo = CommandIntents::new(&state.store);

    assert!(
        state
            .agent
            .accepts_prompt_while_busy(&SessionId::from(session_id)),
        "headed Claude accepts NativeComposerQueue"
    );
    assert!(
        state
            .agent
            .admits_operator_prompt_while_busy(&SessionId::from(session_id)),
        "headed Claude must admit operator prompts into its native queue immediately while busy"
    );

    // Open an active native turn (e.g. Claude running a tool).
    rig.fake.emit_user_prompt_submit_hook("active tool turn");
    assert!(rig.completion.has_open_turn());

    // Enqueue a mid-turn operator prompt: Nexus must claim and paste it into Claude's
    // native composer queue immediately instead of holding it pending until the turn ends.
    let followup = "follow up while Claude is working";
    repo.insert_pending(t1029_prompt_intent(
        "cmd_headed_busy_op",
        "cm_headed_busy_op",
        &operator,
        session_id,
        followup,
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(row) = repo.get("cmd_headed_busy_op").await.unwrap() {
            if row.status == "done" {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "mid-turn operator prompt stayed held in command_intents instead of entering Claude's native queue"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let queued = rig.fake.snapshot(|s| s.queue.clone());
    assert!(
        queued.iter().any(|item| item == followup),
        "expected follow-up to land in Claude's native queue, got: {queued:?}"
    );
    worker.abort();
}

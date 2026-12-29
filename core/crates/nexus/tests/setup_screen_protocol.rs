//! T-546: Proactive setup/sign-in screen protocol, hysteresis, hold without 4Hz spin, and
//! Lens-first ordered resume.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::{command_worker, AppState};
use nexus_common::Config;
use nexus_contracts::batch::{BatchCounts, BatchMessage, NexusBatch};
use nexus_contracts::ports::InjectError;
use nexus_contracts::{
    AgentId, AgentUpdateKind, Caller, Kind, Locality, MessageId, Presence, PromptRequest, Scope,
    SendRequest, SendTarget, SessionId, Tier, WsEvent,
};
use nexus_dispatch::AgentState;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::{ClaudeHookRecord, TranscriptUserInput};
use nexus_harness_codex::{
    spawn_codex_forwarder_scoped, AutoApprove, CodexAppServerClient, CodexThreadScope,
};
use nexus_pty::{HarnessInput, TerminalAttachment, TerminalBackend, TerminalWriter};
use nexus_store::command_kinds;
use nexus_store::repos::{
    AgentRuntimes, Agents, CommandIntents, NewAgent, NewAgentRuntime, NewCommandIntent, NewSession,
    Sessions,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

const RULE: &str = "────────────────────────────────────────────────────────────";

#[path = "support/delivery.rs"]
mod delivery_case;

#[tokio::test]
async fn agent_bus_headed_claude_receipt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let sid = SessionId("s_claude".into());
    delivery_case::seed(&state, "claude", "a_claude", &sid).await;
    let terminal = FakeClaudeTerminal::new();
    let (screen, completion) = state
        .pty_supervisor()
        .unwrap()
        .bind_claude_test_terminal(&sid, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();
    terminal.set_completion(completion);
    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("bypass permissions on") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let message = delivery_case::deliver(&state, "a_claude", &sid).await;
    delivery_case::check(&terminal.submitted_order.lock().unwrap(), &message);
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[tokio::test]
async fn agent_bus_headed_codex_app_server_receipt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let sid = SessionId("s_codex".into());
    delivery_case::seed(&state, "codex", "a_codex", &sid).await;
    let supervisor = state.pty_supervisor().unwrap();
    let thread = "thread-codex-bus";
    let peer = FakeCodexAppServerPeer::start(thread).await;
    let transport = supervisor.codex_transport();
    transport.bind(sid.clone(), peer.client.clone(), thread.into());
    let tracker = transport.bound_tracker(&sid).unwrap();
    tracker.set_rollout_source(thread, Some(peer.rollout_root()), None);
    let forwarder = spawn_codex_forwarder_scoped(
        sid.clone(),
        peer.client.clone(),
        Arc::new(state.ws.clone()),
        Arc::new(AutoApprove),
        tracker,
        None,
        CodexThreadScope::bound(thread, Some(peer.rollout_root())),
    );
    let terminal = FakeCodexTerminal::new();
    let _screen = supervisor
        .bind_codex_test_terminal(&sid, terminal.clone())
        .unwrap();
    terminal.paint_screen(CODEX_READY_SCREEN);
    let message = delivery_case::deliver(&state, "a_codex", &sid).await;
    delivery_case::check(&peer.turn_start_texts(), &message);
    assert!(terminal.raw_writes.lock().unwrap().is_empty());
    forwarder.abort();
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

const CLAUDE_THEME_PICKER: &str = "\x1b[2J\x1b[H\
Welcome to Claude Code v2.1.328\r\n\
\r\n\
Let's get started.\r\n\
\r\n\
Choose the text style that looks best with your terminal\r\n\
To change this later, run /theme\r\n\
\r\n\
  Auto (match terminal)\r\n\
❯ ✔ Dark mode\r\n\
  Light mode\r\n\
  Dark mode (colorblind-friendly)\r\n\
\r\n\
──────────────────────────────────────────\r\n\
1  function greet() {\r\n\
2 -  console.log(\"Hello, World!\");\r\n\
2 +  console.log(\"Hello, Claude!\");\r\n\
3  }\r\n\
──────────────────────────────────────────\r\n\
Syntax theme: Monokai Extended (ctrl+t to disable)\r\n";

const CLAUDE_LOGIN_METHOD: &str = "\x1b[2J\x1b[H\
Welcome to Claude Code\r\n\
\r\n\
Select login method:\r\n\
❯ 1. Claude account with subscription\r\n\
  2. Anthropic Console account\r\n";

const CLAUDE_FOLDER_TRUST: &str = "\x1b[2J\x1b[H\
Quick safety check: Is this a project you created or one you trust?\r\n\
\r\n\
Do you trust the files in this folder?\r\n\
❯ 1. Yes, I trust this folder\r\n\
  2. No, exit\r\n";

struct FakeClaudeTerminal {
    output: broadcast::Sender<Vec<u8>>,
    raw_writes: Arc<Mutex<Vec<Vec<u8>>>>,
    submitted_order: Arc<Mutex<Vec<String>>>,
    composer: Arc<Mutex<String>>,
    prompt_ready: Arc<AtomicBool>,
    completion: Arc<Mutex<Option<Arc<ClaudeTurnCompletion>>>>,
    hook_offset: Arc<AtomicU64>,
}

impl FakeClaudeTerminal {
    fn new() -> Arc<Self> {
        let (output, _) = broadcast::channel(64);
        Arc::new(Self {
            output,
            raw_writes: Arc::new(Mutex::new(Vec::new())),
            submitted_order: Arc::new(Mutex::new(Vec::new())),
            composer: Arc::new(Mutex::new(String::new())),
            prompt_ready: Arc::new(AtomicBool::new(false)),
            completion: Arc::new(Mutex::new(None)),
            hook_offset: Arc::new(AtomicU64::new(0)),
        })
    }

    fn set_completion(&self, completion: Arc<ClaudeTurnCompletion>) {
        *self.completion.lock().unwrap() = Some(completion);
    }

    fn paint_screen(&self, frame: &str, ready: bool) {
        self.prompt_ready.store(ready, Ordering::SeqCst);
        let _ = self.output.send(frame.as_bytes().to_vec());
    }

    fn paint_composer(&self, draft: &str) {
        self.prompt_ready.store(true, Ordering::SeqCst);
        let frame = format!(
            "\x1b[2J\x1b[H● ready\r\n{RULE}\r\n❯ {draft}\r\n{RULE}\r\n⏵⏵ bypass permissions on\r\n"
        );
        let _ = self.output.send(frame.into_bytes());
    }
}

struct FakeClaudeWriter(Arc<FakeClaudeTerminal>);

impl TerminalWriter for FakeClaudeWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.raw_writes.lock().unwrap().push(bytes.to_vec());
        if !self.0.prompt_ready.load(Ordering::SeqCst) {
            return Ok(());
        }
        let text = String::from_utf8_lossy(bytes);
        if let Some(body) = text
            .strip_prefix("\x1b[200~")
            .and_then(|rest| rest.strip_suffix("\x1b[201~"))
        {
            let trimmed = body.trim_end_matches('\n').to_string();
            *self.0.composer.lock().unwrap() = trimmed.clone();
            self.0.paint_composer(&trimmed);
            return Ok(());
        }
        if bytes == b"\r" || bytes == b"\n" {
            let submitted = std::mem::take(&mut *self.0.composer.lock().unwrap());
            if !submitted.is_empty() {
                self.0
                    .submitted_order
                    .lock()
                    .unwrap()
                    .push(submitted.clone());
                self.0.paint_composer("");
                if let Some(completion) = self.0.completion.lock().unwrap().clone() {
                    let submit_offset = self.0.hook_offset.fetch_add(100, Ordering::SeqCst) + 100;
                    let stop_offset = self.0.hook_offset.fetch_add(100, Ordering::SeqCst) + 100;
                    let submit_record = ClaudeHookRecord {
                        end_offset: submit_offset,
                        hook_at_ms: None,
                        session_id: Some("native-test".into()),
                        prompt_id: Some(format!("p-{submit_offset}")),
                        kind: Some("UserPromptSubmit".into()),
                        source: None,
                        trigger: None,
                        custom_instructions: None,
                        valid: true,
                        prompt: Some(submitted.clone()),
                        agent_id: None,
                        agent_type: None,
                        agent_transcript_path: None,
                        model: None,
                        task: None,
                        model_switch: None,
                        background_tasks: None,
                    };
                    let stop_record = ClaudeHookRecord {
                        end_offset: stop_offset,
                        hook_at_ms: None,
                        session_id: Some("native-test".into()),
                        prompt_id: Some(format!("p-{submit_offset}")),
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
                    let transcript_input = TranscriptUserInput {
                        session_id: submit_record.session_id.clone(),
                        text: submitted,
                        at_ms: None,
                        end_offset: submit_offset,
                    };
                    completion.observe_hooks(&[submit_record.clone()], Some(submit_offset), true);
                    tokio::spawn(async move {
                        completion.accept_native_user_input(&submit_record).await;
                        completion
                            .accept_transcript_inputs(&[transcript_input])
                            .await;
                        completion.observe_hooks(&[stop_record], Some(stop_offset), true);
                    });
                }
            }
        }
        Ok(())
    }
}

impl TerminalBackend for FakeClaudeTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.output.subscribe(),
            writer: Arc::new(FakeClaudeWriter(Arc::new(Self {
                output: self.output.clone(),
                raw_writes: self.raw_writes.clone(),
                submitted_order: self.submitted_order.clone(),
                composer: self.composer.clone(),
                prompt_ready: self.prompt_ready.clone(),
                completion: self.completion.clone(),
                hook_offset: self.hook_offset.clone(),
            }))),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

struct AliveHarnessInput;

#[async_trait]
impl HarnessInput for AliveHarnessInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        true
    }
}

async fn seed_agent(store: &Store, agent_id: &str, session_id: &str, name: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{session_id}")),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            (agent_id, session_id),
        )
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn proactive_setup_monitor_sets_needs_setup_resists_blank_flicker_and_clears_on_prompt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_claude_setup".into());
    seed_agent(&store, "a_claude_setup", &session.0, "vector-setup").await;

    let terminal = FakeClaudeTerminal::new();
    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let (screen, completion) = supervisor
        .bind_claude_test_terminal(&session, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();
    terminal.set_completion(completion);

    let mut events = state.ws.subscribe();

    // 1. Theme picker appears -> proactive monitor sets needs_setup + waiting_for_setup notice.
    terminal.paint_screen(CLAUDE_THEME_PICKER, false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Choose the text style") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("theme picker rendered");

    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        screen.waiting_delivery_notice().as_deref(),
        Some("bus message waiting: waiting for setup")
    );

    let saw_needs_setup = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let notif = events.recv().await.ok()?;
            if let Ok(WsEvent::AgentStatus {
                session_id,
                presence: Presence::NeedsSetup,
                ..
            }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
            {
                if session_id == session {
                    return Some(());
                }
            }
        }
    })
    .await
    .ok()
    .flatten()
    .is_some();
    assert!(saw_needs_setup, "must emit WsEvent::AgentStatus NeedsSetup");

    // 2. AgentRuntimes::mark_live must preserve needs_setup.
    AgentRuntimes::new(&store)
        .mark_live(&session.0)
        .await
        .unwrap();
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );

    // 3. Hysteresis: blank transition frame between onboarding steps MUST NOT clear needs_setup!
    terminal.paint_screen("\x1b[2J\x1b[H", false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().trim().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("blank transition rendered");
    state.poll_setup_screens_once().await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup"),
        "blank frame between onboarding steps must NOT clear needs_setup"
    );
    assert_eq!(
        screen.waiting_delivery_notice().as_deref(),
        Some("bus message waiting: waiting for setup")
    );

    // 4. Subsequent login method & folder trust screens keep needs_setup continuously.
    for next_screen in [CLAUDE_LOGIN_METHOD, CLAUDE_FOLDER_TRUST] {
        terminal.paint_screen(next_screen, false);
        tokio::time::sleep(Duration::from_millis(40)).await;
        state.poll_setup_screens_once().await;
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&session)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("needs_setup")
        );
    }

    // 5. Genuine normal composer renders -> clears needs_setup -> online + clears notice.
    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("bypass permissions on") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready composer rendered");
    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(screen.waiting_delivery_notice(), None);
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[tokio::test]
async fn setup_hold_blocks_writes_no_spin_and_resumes_lens_prompt_before_bus_dm() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let recipient = SessionId("s_claude_ordered".into());
    let sender = SessionId("s_peer_sender".into());
    seed_agent(&store, "a_claude_ordered", &recipient.0, "vector-ordered").await;
    seed_agent(&store, "a_peer_sender", &sender.0, "kane-sender").await;

    let terminal = FakeClaudeTerminal::new();
    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let (screen, completion) = supervisor
        .bind_claude_test_terminal(&recipient, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();
    terminal.set_completion(completion);

    // Seed a human operator session for Operator Lens prompt.
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_owner_operator".into()),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_operator".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    // Stand up the recipient's event loop and command worker.
    state.ensure_agent_loop("default", "vector-ordered").await;
    let worker = command_worker::spawn(state.clone());

    // Paint Claude's theme picker BEFORE traffic arrives.
    terminal.paint_screen(CLAUDE_THEME_PICKER, false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Choose the text style") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("theme picker rendered");
    state.poll_setup_screens_once().await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );

    // 1. Enqueue BOTH a bus DM from kane-sender AND Operator Lens prompt (`harness.prompt`).
    let peer_caller = Caller {
        agent_id: Some(AgentId("a_peer_sender".into())),
        session: sender.clone(),
        name: "kane-sender".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    state
        .bus
        .send(
            &peer_caller,
            SendRequest {
                to: SendTarget::dm_agent(
                    AgentId("a_claude_ordered".into()),
                    Some("vector-ordered".into()),
                ),
                summary: None,
                body: "BUS_DM_AFTER_LENS".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let prompt_req = PromptRequest {
        expected_session_id: Some(recipient.clone()),
        agent_id: Some(AgentId("a_claude_ordered".into())),
        name: "vector-ordered".into(),
        text: "OWNER_LENS_PROMPT_FIRST".into(),
        client_message_id: Some("cm_lens_first".into()),
    };
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_lens_first".into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "owner".into(),
            caller_session_id: Some("s_owner_operator".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: Some("ck_owner_operator".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("idem_lens_first".into()),
            request_json: serde_json::to_string(&prompt_req).unwrap(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    store.notify_command_intent_inserted();

    // Wait for both paths to hit the setup hold (prompt attempted once + bus DM noticed).
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let cmd = CommandIntents::new(&store)
                .get("cmd_lens_first")
                .await
                .unwrap()
                .unwrap();
            let mut notice_rows = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM messages WHERE body LIKE '%waiting for setup%'",
                    (),
                )
                .await
                .unwrap();
            let notice_count: i64 = notice_rows.next().await.unwrap().unwrap().get(0).unwrap();
            let sender_notified = notice_count > 0;
            if cmd.attempts >= 1 && sender_notified {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("both Lens prompt and bus DM must enter setup hold");

    // Verify ZERO bytes written to PTY and ZERO dead-letter rows while on setup screen.
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "ZERO bytes may be written to PTY during setup screen"
    );
    let mut err_rows = store
        .conn
        .query("SELECT COUNT(*) FROM in_flight WHERE state = 'error'", ())
        .await
        .unwrap();
    let dlq_count: i64 = err_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        dlq_count, 0,
        "ZERO dead-letter rows allowed during setup hold"
    );

    // Verify exponential backoff prevents 4Hz spin on the held Lens prompt.
    let attempts_before = CommandIntents::new(&store)
        .get("cmd_lens_first")
        .await
        .unwrap()
        .unwrap()
        .attempts;
    tokio::time::sleep(Duration::from_millis(750)).await;
    let attempts_after = CommandIntents::new(&store)
        .get("cmd_lens_first")
        .await
        .unwrap()
        .unwrap()
        .attempts;
    assert!(
        attempts_after - attempts_before <= 2,
        "Lens prompt must back off instead of spinning at 4Hz (before={attempts_before}, after={attempts_after})"
    );
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "still ZERO bytes written to PTY after waiting on setup screen"
    );

    // 2. Setup clears -> genuine normal Claude composer renders -> Lens-first ordered resume!
    let clear_started = Instant::now();
    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("bypass permissions on") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready composer rendered");
    state.poll_setup_screens_once().await;

    // Wait for BOTH Operator Lens prompt and the held bus DM to be submitted.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if terminal.submitted_order.lock().unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both held Lens prompt and held bus DM must deliver once setup clears");

    assert!(
        clear_started.elapsed() < Duration::from_secs(5),
        "ordered resume must wake promptly (not wait 10s)"
    );
    let submitted = terminal.submitted_order.lock().unwrap().clone();
    assert!(
        submitted[0].contains("OWNER_LENS_PROMPT_FIRST"),
        "Owner's Lens prompt MUST deliver FIRST ahead of held bus DM, got order: {submitted:?}"
    );
    assert!(
        submitted[1].contains("BUS_DM_AFTER_LENS"),
        "held bus DM MUST deliver right after Owner's Lens prompt, got order: {submitted:?}"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );

    worker.abort();
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

/// Real `nexus launch claude` calls `attach_claude_model_reporting()`, leaving
/// `ClaudeTurnCompletion::model_source_state = Pending` until Claude finishes onboarding and
/// emits `SessionStart`. Traffic arriving on Theme Picker (or right before it finishes painting)
/// must defer immediately with `"waiting for setup"` WITHOUT blocking 30s, WITHOUT poisoning
/// `model_source_state` to `Unavailable`, and must resume in Lens-first order once `SessionStart`
/// resolves `Ready` and the composer renders.
#[tokio::test]
async fn pending_model_source_defers_immediately_on_theme_picker_without_poisoning_and_resumes_lens_first(
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let recipient = SessionId("s_claude_pending_src".into());
    let sender = SessionId("s_peer_pending_src".into());
    seed_agent(
        &store,
        "a_claude_pending_src",
        &recipient.0,
        "vector-pending",
    )
    .await;
    seed_agent(&store, "a_peer_pending_src", &sender.0, "kane-pending").await;

    let terminal = FakeClaudeTerminal::new();
    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let (screen, completion) = supervisor
        .bind_claude_test_terminal(&recipient, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();
    // Match real `nexus launch claude`: model source starts Pending before SessionStart.
    completion.set_model_source_pending_for_test();
    assert!(completion.is_model_source_pending_for_test());
    terminal.set_completion(completion.clone());

    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_owner_pending".into()),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_pending".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    state.ensure_agent_loop("default", "vector-pending").await;
    let worker = command_worker::spawn(state.clone());

    // Enqueue BOTH a Bus DM and Operator Lens prompt while model_source_state is Pending and the
    // screen is still blank, then paint Claude's Theme Picker ~100ms later (proving both the
    // 200ms poll loop while Pending and the immediate pre-guard check defer cleanly).
    let peer_caller = Caller {
        agent_id: Some(AgentId("a_peer_pending_src".into())),
        session: sender.clone(),
        name: "kane-pending".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    state
        .bus
        .send(
            &peer_caller,
            SendRequest {
                to: SendTarget::dm_agent(
                    AgentId("a_claude_pending_src".into()),
                    Some("vector-pending".into()),
                ),
                summary: None,
                body: "BUS_DM_PENDING_SECOND".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let prompt_req = PromptRequest {
        expected_session_id: Some(recipient.clone()),
        agent_id: Some(AgentId("a_claude_pending_src".into())),
        name: "vector-pending".into(),
        text: "OWNER_LENS_PENDING_FIRST".into(),
        client_message_id: Some("cm_lens_pending".into()),
    };
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_lens_pending".into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "owner".into(),
            caller_session_id: Some("s_owner_pending".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: Some("ck_owner_pending".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("idem_lens_pending".into()),
            request_json: serde_json::to_string(&prompt_req).unwrap(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    store.notify_command_intent_inserted();

    tokio::time::sleep(Duration::from_millis(100)).await;
    terminal.paint_screen(CLAUDE_THEME_PICKER, false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Choose the text style") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("theme picker rendered");
    state.poll_setup_screens_once().await;

    // Both paths MUST defer promptly (< 3s, never blocking 30s on wait_for_model_source).
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let cmd = CommandIntents::new(&store)
                .get("cmd_lens_pending")
                .await
                .unwrap()
                .unwrap();
            let mut notice_rows = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM messages WHERE body LIKE '%waiting for setup%'",
                    (),
                )
                .await
                .unwrap();
            let notice_count: i64 = notice_rows.next().await.unwrap().unwrap().get(0).unwrap();
            if cmd.attempts >= 1 && cmd.status == "pending" && notice_count > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("both Lens prompt and bus DM must defer immediately on Pending model source");

    // Critical: model_source_state MUST remain Pending (unpoisoned!), zero bytes written,
    // zero rows stuck injecting, and zero dead-letter rows.
    assert!(
        completion.is_model_source_pending_for_test(),
        "setup deferral MUST NOT poison ModelSourceState::Pending to Unavailable"
    );
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "ZERO bytes may be written to PTY while on setup screen"
    );
    let mut stuck_rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE state IN ('injecting', 'error')",
            (),
        )
        .await
        .unwrap();
    let stuck_count: i64 = stuck_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        stuck_count, 0,
        "no in_flight rows may be stuck injecting or dead-lettered during setup hold"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );

    // Simulate Owner completing onboarding: SessionStart resolves model source -> Ready AND
    // Claude's interactive composer renders.
    completion.resolve_model_source_ready_for_test();
    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("bypass permissions on") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready composer rendered");
    state.poll_setup_screens_once().await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if terminal.submitted_order.lock().unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect(
        "both held Lens prompt and held bus DM must deliver once SessionStart + composer ready",
    );

    let submitted = terminal.submitted_order.lock().unwrap().clone();
    assert!(
        submitted[0].contains("OWNER_LENS_PENDING_FIRST"),
        "Owner's Lens prompt MUST deliver FIRST ahead of held bus DM, got order: {submitted:?}"
    );
    assert!(
        submitted[1].contains("BUS_DM_PENDING_SECOND"),
        "held bus DM MUST deliver right after Owner's Lens prompt, got order: {submitted:?}"
    );

    let mut dlq_rows = store
        .conn
        .query("SELECT COUNT(*) FROM in_flight WHERE state = 'error'", ())
        .await
        .unwrap();
    let dlq_count: i64 = dlq_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(dlq_count, 0, "ZERO dead-letter rows after setup resume");
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );

    worker.abort();
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

const CODEX_SIGNIN_SCREEN: &str = "\x1b[2J\x1b[H\
Welcome to Codex\r\n\
\r\n\
Select a sign-in method:\r\n\
› 1. Sign in with ChatGPT\r\n\
  2. Provide your own API key\r\n";

const CODEX_READY_SCREEN: &str = "\x1b[2J\x1b[H\
OpenAI Codex (v0.1.0)\r\n\
\r\n\
› \r\n\
? for shortcuts   100% context left\r\n";

struct FakeCodexTerminal {
    output: broadcast::Sender<Vec<u8>>,
    raw_writes: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl FakeCodexTerminal {
    fn new() -> Arc<Self> {
        let (output, _) = broadcast::channel(64);
        Arc::new(Self {
            output,
            raw_writes: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn paint_screen(&self, frame: &str) {
        let _ = self.output.send(frame.as_bytes().to_vec());
    }
}

struct FakeCodexWriter(Arc<Mutex<Vec<Vec<u8>>>>);

impl TerminalWriter for FakeCodexWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

impl TerminalBackend for FakeCodexTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.output.subscribe(),
            writer: Arc::new(FakeCodexWriter(self.raw_writes.clone())),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

enum CodexTurnStartAction {
    Accept,
    Unauthorized,
    PausedThenAccept {
        arrived: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
}

struct FakeCodexAppServerPeer {
    client: Arc<CodexAppServerClient>,
    push_tx: mpsc::UnboundedSender<Value>,
    turn_starts: Arc<Mutex<Vec<Value>>>,
    scripted: Arc<Mutex<VecDeque<CodexTurnStartAction>>>,
    rollout_dir: tempfile::TempDir,
    task: tokio::task::JoinHandle<()>,
}

impl FakeCodexAppServerPeer {
    async fn start(thread_id: &str) -> Self {
        let (client_stream, server_stream) = tokio::io::duplex(65_536);
        let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Value>();
        let turn_starts = Arc::new(Mutex::new(Vec::new()));
        let scripted = Arc::new(Mutex::new(VecDeque::new()));
        let rollout_dir = tempfile::tempdir().expect("create codex rollout tempdir");
        let sessions_dir = rollout_dir.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).expect("create codex sessions dir");
        let rollout_path = sessions_dir.join(format!("rollout-{thread_id}.jsonl"));
        {
            use std::io::Write as _;
            let mut file = std::fs::File::create(&rollout_path).expect("create codex rollout");
            let meta = json!({
                "timestamp": "2026-11-29T00:00:00Z",
                "type": "session_meta",
                "payload": { "id": thread_id }
            });
            writeln!(file, "{meta}").expect("write rollout session_meta");
        }
        let turn_starts_task = turn_starts.clone();
        let scripted_task = scripted.clone();
        let thread = thread_id.to_string();

        let task = tokio::spawn(async move {
            let ws = tokio_tungstenite::accept_async(server_stream)
                .await
                .expect("accept fake codex ws");
            let (mut ws_sink, mut ws_stream) = ws.split();
            loop {
                tokio::select! {
                    maybe_note = push_rx.recv() => {
                        let Some(note) = maybe_note else {
                            break;
                        };
                        if ws_sink.send(Message::Text(note.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    maybe_msg = ws_stream.next() => {
                        let Some(Ok(Message::Text(raw))) = maybe_msg else {
                            break;
                        };
                        let req: Value = serde_json::from_str(&raw).unwrap();
                        match req["method"].as_str().unwrap_or_default() {
                            "thread/read" => {
                                let reply = json!({
                                    "id": req["id"],
                                    "result": {"thread": {"id": thread}}
                                });
                                if ws_sink.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }
                            }
                            "turn/start" => {
                                turn_starts_task.lock().unwrap().push(req["params"].clone());
                                let action = scripted_task
                                    .lock()
                                    .unwrap()
                                    .pop_front()
                                    .unwrap_or(CodexTurnStartAction::Accept);
                                match action {
                                    CodexTurnStartAction::Unauthorized => {
                                        let err = json!({
                                            "id": req["id"],
                                            "error": {
                                                "code": -32000,
                                                "message": "unauthorized",
                                                "data": {"codexErrorInfo": "unauthorized"}
                                            }
                                        });
                                        if ws_sink.send(Message::Text(err.to_string().into())).await.is_err() {
                                            break;
                                        }
                                    }
                                    CodexTurnStartAction::PausedThenAccept { arrived, release } => {
                                        let _ = arrived.send(());
                                        let _ = release.await;
                                        let turn_id = format!("turn-{}", req["id"]);
                                        let reply = json!({
                                            "id": req["id"],
                                            "result": {"turn": {"id": turn_id}}
                                        });
                                        if ws_sink.send(Message::Text(reply.to_string().into())).await.is_err() {
                                            break;
                                        }
                                        let done = json!({
                                            "method": "turn/completed",
                                            "params": {
                                                "threadId": thread,
                                                "turn": {"id": turn_id, "status": "completed"}
                                            }
                                        });
                                        if ws_sink.send(Message::Text(done.to_string().into())).await.is_err() {
                                            break;
                                        }
                                    }
                                    CodexTurnStartAction::Accept => {
                                        let turn_id = format!("turn-{}", req["id"]);
                                        let text = req["params"]["input"][0]["text"]
                                            .as_str()
                                            .unwrap_or_default()
                                            .to_string();
                                        {
                                            use std::io::Write as _;
                                            let mut file = std::fs::OpenOptions::new()
                                                .append(true)
                                                .open(&rollout_path)
                                                .expect("open codex rollout for user_message");
                                            let entry = json!({
                                                "timestamp": nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns()),
                                                "type": "event_msg",
                                                "payload": {
                                                    "type": "user_message",
                                                    "message": text
                                                }
                                            });
                                            writeln!(file, "{entry}")
                                                .expect("write rollout user_message");
                                        }
                                        let reply = json!({
                                            "id": req["id"],
                                            "result": {"turn": {"id": turn_id}}
                                        });
                                        if ws_sink.send(Message::Text(reply.to_string().into())).await.is_err() {
                                            break;
                                        }
                                        let echo = json!({
                                            "method": "item/completed",
                                            "params": {
                                                "threadId": thread,
                                                "turnId": turn_id,
                                                "item": {
                                                    "type": "userMessage",
                                                    "content": [{"type": "text", "text": text}]
                                                }
                                            }
                                        });
                                        if ws_sink.send(Message::Text(echo.to_string().into())).await.is_err() {
                                            break;
                                        }
                                        let done = json!({
                                            "method": "turn/completed",
                                            "params": {
                                                "threadId": thread,
                                                "turn": {"id": turn_id, "status": "completed"}
                                            }
                                        });
                                        if ws_sink.send(Message::Text(done.to_string().into())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            _ => {
                                let reply = json!({"id": req["id"], "result": {}});
                                if ws_sink.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        });

        let client = Arc::new(CodexAppServerClient::from_test_stream(client_stream).await);
        Self {
            client,
            push_tx,
            turn_starts,
            scripted,
            rollout_dir,
            task,
        }
    }

    fn rollout_root(&self) -> std::path::PathBuf {
        self.rollout_dir.path().join("sessions")
    }

    fn push_notification(&self, method: &str, params: Value) {
        self.push_tx
            .send(json!({ "method": method, "params": params }))
            .expect("push fake codex notification");
    }

    fn push_turn_start_action(&self, action: CodexTurnStartAction) {
        self.scripted.lock().unwrap().push_back(action);
    }

    fn turn_start_texts(&self) -> Vec<String> {
        self.turn_starts
            .lock()
            .unwrap()
            .iter()
            .map(|params| {
                params["input"][0]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect()
    }
}

impl Drop for FakeCodexAppServerPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn seed_codex_agent(store: &Store, agent_id: &str, session_id: &str, name: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{session_id}")),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            (agent_id, session_id),
        )
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "codex".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

/// R1 / P2 paired control: a root-owned empty or unauthenticated `account/updated` is an
/// account-change invalidation, NOT positive setup-completion proof. While the Codex setup screen
/// remains, durable/tracked `needs_setup`, Lens prompt retry hold, and dispatch `ProviderLimited`
/// hold MUST all remain intact with ZERO native input (`turn/start` or PTY bytes). Pairing with
/// genuine Codex ready-prompt rendering clears and wakes pending Lens + bus work ONCE.
#[tokio::test]
async fn codex_account_updated_does_not_clear_setup_hold_until_genuine_readiness_wakes_once() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let recipient = SessionId("s_codex_setup_r1".into());
    let sender = SessionId("s_codex_sender_r1".into());
    seed_codex_agent(&store, "a_codex_setup_r1", &recipient.0, "codex-setup-r1").await;
    seed_agent(&store, "a_codex_sender_r1", &sender.0, "kane-codex-r1").await;
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_owner_codex_r1".into()),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_codex_r1".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let codex_peer = FakeCodexAppServerPeer::start("thread-codex-r1").await;
    let transport = supervisor.codex_transport();
    transport.bind(
        recipient.clone(),
        codex_peer.client.clone(),
        "thread-codex-r1".into(),
    );
    let tracker = transport
        .bound_tracker(&recipient)
        .expect("bound codex tracker");
    let rollout_root = codex_peer.rollout_root();
    tracker.set_rollout_source("thread-codex-r1", Some(rollout_root.clone()), None);
    let forwarder = spawn_codex_forwarder_scoped(
        recipient.clone(),
        codex_peer.client.clone(),
        Arc::new(state.ws.clone()),
        Arc::new(AutoApprove),
        tracker,
        None,
        CodexThreadScope::bound("thread-codex-r1", Some(rollout_root)),
    );

    let terminal = FakeCodexTerminal::new();
    let screen = supervisor
        .bind_codex_test_terminal(&recipient, terminal.clone())
        .unwrap();

    state.ensure_agent_loop("default", "codex-setup-r1").await;
    let worker = command_worker::spawn(state.clone());

    // 1. Codex setup screen renders -> durable + tracked needs_setup is established.
    terminal.paint_screen(CODEX_SIGNIN_SCREEN);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Sign in with ChatGPT") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("codex setup screen rendered");
    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert!(
        state.is_setup_screen_tracked(&recipient),
        "setup_screen_active must track Codex setup screen"
    );
    assert!(screen.is_waiting_for_setup());

    // 2. Enqueue BOTH pending bus DM and pending Lens prompt while setup screen is open.
    let peer_caller = Caller {
        agent_id: Some(AgentId("a_codex_sender_r1".into())),
        session: sender.clone(),
        name: "kane-codex-r1".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    state
        .bus
        .send(
            &peer_caller,
            SendRequest {
                to: SendTarget::dm_agent(
                    AgentId("a_codex_setup_r1".into()),
                    Some("codex-setup-r1".into()),
                ),
                summary: None,
                body: "BUS_DM_CODEX_R1".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let prompt_req = PromptRequest {
        expected_session_id: Some(recipient.clone()),
        agent_id: Some(AgentId("a_codex_setup_r1".into())),
        name: "codex-setup-r1".into(),
        text: "OWNER_LENS_CODEX_R1".into(),
        client_message_id: Some("cm_codex_r1".into()),
    };
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_codex_r1".into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "owner".into(),
            caller_session_id: Some("s_owner_codex_r1".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: Some("ck_owner_codex_r1".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("idem_codex_r1".into()),
            request_json: serde_json::to_string(&prompt_req).unwrap(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    store.notify_command_intent_inserted();

    // Wait for both paths to enter hold (Lens retry hold + dispatch ProviderLimited).
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let cmd = CommandIntents::new(&store)
                .get("cmd_codex_r1")
                .await
                .unwrap()
                .unwrap();
            let retry_held = state.is_prompt_retry_held(&recipient);
            let dispatch_held =
                state.dispatch_agent_state(&recipient) == Some(AgentState::ProviderLimited);
            if cmd.attempts >= 1 && cmd.status == "pending" && retry_held && dispatch_held {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both Lens prompt retry hold and dispatch ProviderLimited hold must activate");

    assert!(
        codex_peer.turn_start_texts().is_empty(),
        "ZERO Codex turn/start RPCs may be sent during setup screen"
    );
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "ZERO PTY bytes may be written during setup screen"
    );

    // Subscribe BEFORE account/updated so we can assert zero premature online transitions and
    // exactly one online transition once genuine readiness arrives.
    let mut events = state.ws.subscribe();

    // 3. NEGATIVE CONTROL: deliver root-owned empty `{}` and unauthenticated `account/updated`
    // while the Codex setup screen remains open.
    codex_peer.push_notification("account/updated", json!({}));
    codex_peer.push_notification(
        "account/updated",
        json!({ "authMode": null, "account": null }),
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup"),
        "empty/unauthenticated account/updated MUST NOT clear durable needs_setup"
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&recipient.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup"),
        "empty/unauthenticated account/updated MUST NOT clear runtime needs_setup"
    );
    assert!(
        state.is_setup_screen_tracked(&recipient),
        "empty/unauthenticated account/updated MUST NOT clear tracked setup_screen_active"
    );
    assert!(
        screen.is_waiting_for_setup(),
        "empty/unauthenticated account/updated MUST NOT clear screen waiting_for_setup"
    );
    assert!(
        state.is_prompt_retry_held(&recipient),
        "empty/unauthenticated account/updated MUST NOT clear Lens prompt retry hold"
    );
    assert_eq!(
        state.dispatch_agent_state(&recipient),
        Some(AgentState::ProviderLimited),
        "empty/unauthenticated account/updated MUST NOT release dispatch ProviderLimited hold"
    );
    assert!(
        codex_peer.turn_start_texts().is_empty(),
        "ZERO Codex turn/start RPCs allowed after empty/unauthenticated account/updated"
    );
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "ZERO PTY bytes allowed after empty/unauthenticated account/updated"
    );

    // Drain any queued WS events and assert ZERO online status events were emitted.
    while let Ok(notif) = events.try_recv() {
        if let Ok(WsEvent::AgentStatus {
            session_id,
            presence: Presence::Online,
            ..
        }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
        {
            assert_ne!(
                session_id, recipient,
                "empty/unauthenticated account/updated must NOT emit Online presence"
            );
        }
    }

    // 4. POSITIVE CONTROL: genuine ready Codex prompt renders + account/updated kicks readiness
    // inspection immediately -> clears setup and wakes both held deliveries ONCE.
    terminal.paint_screen(CODEX_READY_SCREEN);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("? for shortcuts") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready Codex composer rendered");
    let wake_started = Instant::now();
    codex_peer.push_notification("account/updated", json!({}));

    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if codex_peer.turn_start_texts().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("genuine Codex readiness must clear hold and deliver both held items");

    assert!(
        wake_started.elapsed() < Duration::from_secs(4),
        "readiness wakeup must fire promptly (not wait out 10s hold backoff)"
    );
    let delivered = codex_peer.turn_start_texts();
    assert!(
        delivered.iter().any(|t| t.contains("OWNER_LENS_CODEX_R1")),
        "held Lens prompt must be delivered after genuine readiness: {delivered:?}"
    );
    assert!(
        delivered.iter().any(|t| t.contains("BUS_DM_CODEX_R1")),
        "held bus DM must be delivered after genuine readiness: {delivered:?}"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&recipient.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert!(!state.is_setup_screen_tracked(&recipient));
    assert_eq!(screen.waiting_delivery_notice(), None);
    assert_ne!(
        state.dispatch_agent_state(&recipient),
        Some(AgentState::ProviderLimited)
    );
    assert!(
        terminal.raw_writes.lock().unwrap().is_empty(),
        "Codex delivery uses app-server RPC, never raw PTY bytes"
    );

    // Trigger another account/updated + monitor poll and verify Online wake transition emitted ONCE.
    codex_peer.push_notification("account/updated", json!({}));
    tokio::time::sleep(Duration::from_millis(80)).await;
    state.poll_setup_screens_once().await;

    let mut online_transitions = 0usize;
    while let Ok(notif) = events.try_recv() {
        if let Ok(WsEvent::AgentStatus {
            session_id,
            presence: Presence::Online,
            ..
        }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
        {
            if session_id == recipient {
                online_transitions += 1;
            }
        }
    }
    assert_eq!(
        online_transitions, 1,
        "genuine readiness must clear and emit Online transition strictly ONCE"
    );

    let mut dlq_rows = store
        .conn
        .query("SELECT COUNT(*) FROM in_flight WHERE state = 'error'", ())
        .await
        .unwrap();
    let dlq_count: i64 = dlq_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(dlq_count, 0, "ZERO dead-letter rows allowed");

    worker.abort();
    forwarder.abort();
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

/// R1 / P2 paired control: keep accepted-turn evidence distinct from a generic `account/updated`
/// AND enforce same-current-binding identity. A generic `account/updated` or an accepted turn from
/// a stale/replaced binding MUST NOT clear `needs_setup`; ONLY an accepted turn on the same
/// current binding clears it.
#[tokio::test]
async fn codex_accepted_turn_clears_needs_setup_only_for_same_current_binding_distinct_from_account_update(
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let recipient = SessionId("s_codex_turn_clear".into());
    seed_codex_agent(
        &store,
        "a_codex_turn_clear",
        &recipient.0,
        "codex-turn-clear",
    )
    .await;

    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let transport = supervisor.codex_transport();

    // 1. Bind peer #1 and enter durable + tracked `needs_setup` via OperatorAction RPC rejection.
    let peer_old = FakeCodexAppServerPeer::start("thread-old").await;
    peer_old.push_turn_start_action(CodexTurnStartAction::Unauthorized);
    transport.bind(
        recipient.clone(),
        peer_old.client.clone(),
        "thread-old".into(),
    );

    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId("m_codex_unauth".into()),
            from: "kane".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "ping".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: Vec::new(),
        dm_message_ids: vec![MessageId("m_codex_unauth".into())],
        thread_message_ids: Vec::new(),
        message_ids: vec![MessageId("m_codex_unauth".into())],
    };
    let accepted_event = WsEvent::AgentUpdate {
        session_id: recipient.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "ping" }),
    };
    let err = state
        .agent
        .inject_turn_observed(
            &recipient,
            &batch,
            Arc::new(state.ws.clone()),
            accepted_event,
        )
        .await
        .expect_err("unauthorized Codex RPC must return OperatorAction");
    assert!(
        matches!(err, InjectError::OperatorAction(_)),
        "expected InjectError::OperatorAction, got: {err:?}"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert!(state.is_setup_screen_tracked(&recipient));

    // 2. NEGATIVE CONTROL A: root-owned `account/updated` without an accepted turn MUST NOT clear
    // `needs_setup` (distinct from accepted-turn evidence).
    peer_old.push_notification("account/updated", json!({}));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup"),
        "generic account/updated must NOT clear OperatorAction needs_setup"
    );
    assert!(state.is_setup_screen_tracked(&recipient));

    // 3. NEGATIVE CONTROL B: an in-flight turn from a stale/replaced binding returning `Ok(())`
    // MUST NOT clear `needs_setup` on the replacement binding.
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    peer_old.push_turn_start_action(CodexTurnStartAction::PausedThenAccept {
        arrived: arrived_tx,
        release: release_rx,
    });

    let agent_for_stale = state.agent.clone();
    let recipient_for_stale = recipient.clone();
    let stale_task = tokio::spawn(async move {
        agent_for_stale
            .prompt(&recipient_for_stale, "stale-turn".into())
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), arrived_rx)
        .await
        .expect("peer_old received in-flight turn/start")
        .unwrap();

    // Replace binding with peer_new while peer_old's turn/start is still in-flight.
    let peer_new = FakeCodexAppServerPeer::start("thread-new").await;
    transport.bind(
        recipient.clone(),
        peer_new.client.clone(),
        "thread-new".into(),
    );

    // Now release peer_old's turn/start so the stale call returns Ok(()).
    let _ = release_tx.send(());
    let stale_res = tokio::time::timeout(Duration::from_secs(2), stale_task)
        .await
        .expect("stale prompt completes")
        .unwrap();
    assert!(
        stale_res.is_ok(),
        "stale turn/start returned Ok on old peer: {stale_res:?}"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup"),
        "accepted turn from a stale/replaced binding MUST NOT clear needs_setup"
    );
    assert!(
        state.is_setup_screen_tracked(&recipient),
        "stale binding MUST NOT clear tracked setup_screen_active"
    );

    // 4. POSITIVE CONTROL: a genuine accepted turn on the SAME current binding clears needs_setup!
    state
        .agent
        .prompt(&recipient, "current-binding-probe".into())
        .await
        .expect("current binding accepts turn");
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&recipient)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "accepted turn on the same current binding must clear needs_setup -> online"
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&recipient.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert!(!state.is_setup_screen_tracked(&recipient));

    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[tokio::test]
async fn delivery_stuck_surfaces_not_responding_and_resize_recovers_online() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_claude_stuck".into());
    seed_agent(&store, "a_claude_stuck", &session.0, "vector-stuck").await;

    let terminal = FakeClaudeTerminal::new();
    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let (screen, _completion) = supervisor
        .bind_claude_test_terminal(&session, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();

    let mut events = state.ws.subscribe();

    // 1. Paint a normal ready prompt first.
    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains(RULE) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready composer rendered");
    state.poll_setup_screens_once().await;

    // 2. Surface a `'delivery stuck'` flag on the live screen model -> presence becomes
    // `not_responding` and WsEvent::AgentStatus is emitted, WITHOUT dropping the live PTY binding.
    screen.set_delivery_stuck(Some("delivery stuck: composer unreadable".into()));
    assert_eq!(
        supervisor.delivery_stuck_reason(&session).as_deref(),
        Some("delivery stuck: composer unreadable")
    );
    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("not_responding")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("not_responding")
    );
    assert!(
        supervisor.terminal_screen(&session).is_some(),
        "live PTY screen binding must stay open when delivery is stuck"
    );

    let saw_not_responding = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let notif = events.recv().await.ok()?;
            if let Ok(WsEvent::AgentStatus {
                session_id,
                presence: Presence::NotResponding,
                ..
            }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
            {
                if session_id == session {
                    return Some(());
                }
            }
        }
    })
    .await
    .ok()
    .flatten()
    .is_some();
    assert!(
        saw_not_responding,
        "expected WsEvent::AgentStatus NotResponding"
    );

    // 3. Attaching/resizing clears delivery_stuck; once prompt is confirmed, presence recovers to
    // `online` automatically.
    screen
        .resize(
            nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
            nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
        )
        .unwrap();
    assert_eq!(supervisor.delivery_stuck_reason(&session), None);
    terminal.paint_composer("");
    tokio::time::sleep(Duration::from_millis(30)).await;
    state.poll_setup_screens_once().await;

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );

    let saw_online = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let notif = events.recv().await.ok()?;
            if let Ok(WsEvent::AgentStatus {
                session_id,
                presence: Presence::Online,
                ..
            }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
            {
                if session_id == session {
                    return Some(());
                }
            }
        }
    })
    .await
    .ok()
    .flatten()
    .is_some();
    assert!(saw_online, "expected WsEvent::AgentStatus Online");

    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[tokio::test]
async fn proactive_setup_monitor_surfaces_claude_added_directory_and_bypass_warning_until_answered()
{
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_claude_extra_dir".into());
    seed_agent(&store, "a_claude_extra_dir", &session.0, "worker-startup").await;

    let terminal = FakeClaudeTerminal::new();
    let supervisor = state.pty_supervisor().expect("pty supervisor");
    let (screen, completion) = supervisor
        .bind_claude_test_terminal(&session, terminal.clone(), Arc::new(AliveHarnessInput))
        .unwrap();
    terminal.set_completion(completion);

    let add_dir_screen = "\x1b[2J\x1b[H\
────────────────────────────────────────────────────────────\r\n\
Adding a new directory:\r\n\
\r\n\
/home/operator/.nexus/runtime/shared/claude-bus\r\n\
\r\n\
This session hasn't worked here before. Is this a directory you created or one you trust?\r\n\
\r\n\
❯ No, start without it\r\n\
  Yes, add it\r\n\
\r\n\
enter to confirm · esc to exit\r\n";

    terminal.paint_screen(add_dir_screen, false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Adding a new directory:") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("added-directory screen rendered");

    state.poll_setup_screens_once().await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        screen.waiting_delivery_notice().as_deref(),
        Some("bus message waiting: waiting for setup")
    );

    let bypass_warning_screen = "\x1b[2J\x1b[H\
────────────────────────────────────────────────────────────\r\n\
WARNING: Claude Code running in Bypass Permissions mode\r\n\
\r\n\
By proceeding, you accept all responsibility for actions taken while running in Bypass Permissions mode.\r\n\
\r\n\
❯ No, exit\r\n\
  Yes, I accept\r\n\
\r\n\
enter to confirm · esc to cancel\r\n";

    terminal.paint_screen(bypass_warning_screen, false);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("Bypass Permissions mode") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("bypass warning screen rendered");

    state.poll_setup_screens_once().await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );

    terminal.paint_composer("");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !screen.contents().contains("bypass permissions on") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ready composer rendered");

    state.poll_setup_screens_once().await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(screen.waiting_delivery_notice(), None);

    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

//! Focused native Codex steering tests.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus_contracts::{AgentUpdateKind, EventSink, SessionId, SteerDelivery, WsEvent};
use nexus_harness_codex::app_server::{spawn_codex_forwarder_scoped, CodexThreadScope};
use nexus_harness_codex::{
    AutoApprove, CodexAppServer, CodexAppServerClient, CodexAppServerTransport, SupervisorOpts,
};
use serde_json::json;

fn spawn_steer_forwarder(
    dir: &std::path::Path,
    thread_id: &str,
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    turn_tracker: nexus_harness_codex::CodexTurnTracker,
) -> tokio::task::JoinHandle<()> {
    let sessions = dir.join("codex-home").join("sessions");
    turn_tracker.set_rollout_source(thread_id, Some(sessions.clone()), None);
    spawn_codex_forwarder_scoped(
        session,
        client,
        events,
        Arc::new(AutoApprove),
        turn_tracker,
        None,
        CodexThreadScope::bound(thread_id.to_string(), Some(sessions)),
    )
}

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

#[derive(Default)]
struct RecSink(tokio::sync::Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecSink {
    async fn emit(&self, event: WsEvent) {
        self.0.lock().await.push(event);
    }
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-codex-steer-{}-{}-{tag}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
    ));
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

async fn setup(
    tag: &str,
    mode: Option<&str>,
) -> (
    std::path::PathBuf,
    CodexAppServer,
    CodexAppServerTransport,
    SessionId,
) {
    let dir = tempdir(tag);
    let env = mode
        .map(|mode| vec![("FAKE_CODEX_STEER_MODE".to_string(), mode.to_string())])
        .unwrap_or_default();
    setup_with_env(tag, dir, env).await
}

async fn setup_with_env(
    tag: &str,
    dir: std::path::PathBuf,
    env: Vec<(String, String)>,
) -> (
    std::path::PathBuf,
    CodexAppServer,
    CodexAppServerTransport,
    SessionId,
) {
    let server = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env,
    })
    .await
    .expect("fake app-server starts");
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "nexus")
            .await
            .expect("client connects"),
    );
    let thread_id = client.thread_start().await.expect("thread starts");
    let session = SessionId(format!("s_{tag}"));
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client, thread_id);
    (dir, server, transport, session)
}

fn accepted_event(session: &SessionId, text: &str) -> WsEvent {
    WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"text": text, "source": "steer"}),
    }
}

#[tokio::test]
async fn busy_steer_publishes_only_native_recorded_input_and_later_send_progresses() {
    for (abort_first, staged_gate) in [
        (false, None),
        (true, None),
        (true, Some(b"".as_slice())),
        (true, Some(b"ab".as_slice())),
    ] {
        let dir = tempdir("steer-consumption");
        let gate = dir.join("consume");
        if let Some(bytes) = staged_gate {
            // Hold the create/truncate or partial-write state before the fake
            // reads it; file existence is not publication of a complete command.
            std::fs::write(&gate, bytes).unwrap();
        }
        let (dir, server, transport, session) = setup_with_env(
            "steer-consumption",
            dir,
            vec![(
                "FAKE_CODEX_STEER_CONSUME_GATE".into(),
                gate.to_string_lossy().into_owned(),
            )],
        )
        .await;
        let client = Arc::new(
            CodexAppServerClient::connect(server.socket(), "observer")
                .await
                .unwrap(),
        );
        client.thread_resume("fake-thread").await.unwrap();
        let sink = Arc::new(RecSink::default());
        let forwarder = spawn_steer_forwarder(
            &dir,
            "fake-thread",
            session.clone(),
            client,
            sink.clone(),
            transport.turn_tracker().clone(),
        );
        transport
            .turn_tracker()
            .observe_active_turn("fake-thread", "t1");
        let mut first = {
            let transport = transport.clone();
            let session = session.clone();
            let sink = sink.clone();
            tokio::spawn(async move {
                transport
                    .steer_observed(
                        &session,
                        "first input".into(),
                        sink,
                        accepted_event(&session, "first input"),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if sink.0.lock().await.iter().any(|event| {
                    serde_json::to_string(event)
                        .unwrap()
                        .contains("still working before input")
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("acknowledged steer emitted unrelated native output while consumption is gated");
        assert!(
            !first.is_finished(),
            "RPC queue admission is not native consumption"
        );
        if staged_gate.is_some() {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut first)
                    .await
                    .is_err(),
                "an empty/partial fixture gate must not manufacture a native receipt: {staged_gate:?}"
            );
        }
        assert!(
            !sink.0.lock().await.iter().any(|event| matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            )),
            "neither RPC acknowledgement nor unrelated native output may report input delivered"
        );
        std::fs::write(
            &gate,
            if abort_first {
                b"abort".as_slice()
            } else {
                b"consume".as_slice()
            },
        )
        .unwrap();
        let first_result = tokio::time::timeout(Duration::from_secs(3), first)
            .await
            .expect("a native terminal cannot pin the receipt for 600s")
            .unwrap();
        if abort_first {
            assert!(
                first_result.is_err(),
                "aborted input without a receipt cannot be reported delivered"
            );
            transport
                .turn_tracker()
                .observe_active_turn("fake-thread", "t2");
            std::fs::write(&gate, b"consume").unwrap();
        } else {
            assert!(first_result.unwrap().accepted);
        }
        let second_result = tokio::time::timeout(
            Duration::from_secs(3),
            transport.steer_observed(
                &session,
                "second input".into(),
                sink.clone(),
                accepted_event(&session, "second input"),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(second_result.accepted);
        let inputs: Vec<_> = sink
            .0
            .lock()
            .await
            .iter()
            .filter_map(|event| match event {
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    data,
                    ..
                } => Some(data["text"].clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            inputs,
            if abort_first {
                vec![json!("second input")]
            } else {
                vec![json!("first input"), json!("second input")]
            }
        );
        forwarder.abort();
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn tracked_active_turn_uses_native_turn_steer() {
    let dir = tempdir("steer_active");
    let gate = dir.join("record-input");
    std::fs::write(&gate, b"consume").unwrap();
    let (dir, server, transport, session) = setup_with_env(
        "steer_active",
        dir,
        vec![(
            "FAKE_CODEX_STEER_CONSUME_GATE".into(),
            gate.to_string_lossy().into_owned(),
        )],
    )
    .await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    let sink = Arc::new(RecSink::default());
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "observer")
            .await
            .unwrap(),
    );
    client.thread_resume("fake-thread").await.unwrap();
    let forwarder = spawn_steer_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker().clone(),
    );

    let steering = {
        let transport = transport.clone();
        let session = session.clone();
        let sink = sink.clone();
        tokio::spawn(async move {
            transport
                .steer_observed(
                    &session,
                    "focus tests".into(),
                    sink,
                    accepted_event(&session, "focus tests"),
                )
                .await
        })
    };

    let response = tokio::time::timeout(Duration::from_secs(1), steering)
        .await
        .expect("native input echo settles the steer")
        .expect("steer task joins")
        .expect("steer accepted");

    assert_eq!(response.delivery, SteerDelivery::Steered);
    assert_eq!(response.turn_id.as_deref(), Some("t1"));
    assert_eq!(
        sink.0
            .lock()
            .await
            .iter()
            .filter(|event| matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            ))
            .count(),
        1
    );
    forwarder.abort();
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn oversized_native_user_message_settles_exact_steer_receipt() {
    let text = "oversized native receipt ".repeat(512);
    assert!(text.len() > 8 * 1024);
    let script = json!([{
        "method": "item/completed",
        "params": {
            "threadId": "THREAD_ID",
            "turnId": "t1",
            "item": {
                "id": "user-oversized",
                "type": "userMessage",
                "content": [{"type": "text", "text": text}]
            }
        }
    }]);
    let dir = tempdir("steer_oversized_receipt");
    let (dir, server, transport, session) = setup_with_env(
        "steer_oversized_receipt",
        dir,
        vec![("FAKE_CODEX_SCRIPT".into(), script.to_string())],
    )
    .await;
    let thread_id = "fake-thread".to_string();
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "forwarder")
            .await
            .expect("forwarder client connects"),
    );
    client
        .thread_resume(&thread_id)
        .await
        .expect("forwarder subscribes to the thread");
    let forwarder = spawn_steer_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client.clone(),
        Arc::new(RecSink::default()),
        transport.turn_tracker().clone(),
    );
    transport
        .turn_tracker()
        .observe_active_turn(&thread_id, "t1");

    let mut steering = {
        let transport = transport.clone();
        let session = session.clone();
        let text = text.clone();
        tokio::spawn(async move {
            transport
                .steer_observed(
                    &session,
                    text.clone(),
                    Arc::new(RecSink::default()),
                    accepted_event(&session, &text),
                )
                .await
        })
    };

    tokio::time::sleep(Duration::from_millis(50)).await;
    let driver = CodexAppServerClient::connect(server.socket(), "driver")
        .await
        .expect("driver connects");
    driver
        .thread_resume(&thread_id)
        .await
        .expect("driver resumes the thread");
    driver
        .turn_start(&thread_id, "emit scripted native receipt")
        .await
        .expect("scripted native receipt is emitted");
    let response = tokio::time::timeout(Duration::from_secs(1), &mut steering)
        .await
        .expect("raw native text must settle before projection sanitization")
        .expect("steer task joins")
        .expect("steer is delivered");
    assert_eq!(response.delivery, SteerDelivery::Steered);

    forwarder.abort();
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn stale_active_turn_rejects_without_starting_a_new_turn() {
    let (dir, server, transport, session) = setup("steer_missing", Some("missing")).await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "stale");
    let sink = Arc::new(RecSink::default());

    let error = transport
        .steer_observed(
            &session,
            "continue".into(),
            sink.clone(),
            accepted_event(&session, "continue"),
        )
        .await
        .expect_err("a stale steer must not become turn/start");

    assert!(error.message.contains("no active turn to steer"));
    assert!(sink.0.lock().await.is_empty());
    assert!(
        transport
            .turn_tracker()
            .active_turn_id("fake-thread")
            .is_none(),
        "the stale active-turn marker must be cleared"
    );
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn inactive_turn_rejects_without_emitting_accepted_input() {
    let (dir, server, transport, session) = setup("steer_inactive", None).await;
    let sink = Arc::new(RecSink::default());

    let error = transport
        .steer_observed(
            &session,
            "do not start a new turn".into(),
            sink.clone(),
            accepted_event(&session, "do not start a new turn"),
        )
        .await
        .expect_err("inactive steer must be rejected");

    assert!(error.message.contains("no active turn to steer"));
    assert!(sink.0.lock().await.is_empty());
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn expected_turn_mismatch_refreshes_and_retries_once() {
    let (dir, server, transport, session) = setup("steer_mismatch", Some("mismatch_once")).await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    transport.turn_tracker().observe_accepted_user_input_echo(
        "fake-thread",
        "t2",
        "use the new turn",
    );

    let response = transport
        .steer_observed(
            &session,
            "use the new turn".into(),
            Arc::new(RecSink::default()),
            accepted_event(&session, "use the new turn"),
        )
        .await
        .expect("mismatch retry accepted");

    assert_eq!(response.delivery, SteerDelivery::Steered);
    assert_eq!(response.turn_id.as_deref(), Some("t2"));
    assert_eq!(
        transport
            .turn_tracker()
            .active_turn_id("fake-thread")
            .as_deref(),
        Some("t2")
    );
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn non_steerable_turn_rejects_without_emitting_accepted_input() {
    let (dir, server, transport, session) = setup("steer_review", Some("non_steerable")).await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    let sink = Arc::new(RecSink::default());

    let error = transport
        .steer_observed(
            &session,
            "do not queue this".into(),
            sink.clone(),
            accepted_event(&session, "do not queue this"),
        )
        .await
        .expect_err("review turn rejects steer");

    assert!(error.message.contains("cannot steer a review turn"));
    assert!(sink.0.lock().await.is_empty());
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

/// T-539: a Lens prompt to a busy Codex is not held behind the running turn: it goes through
/// `turn/steer` and settles on Codex's exact userMessage echo. Busy Codex accepts prompts.
#[tokio::test]
async fn lens_prompt_to_busy_codex_steers_and_settles_on_its_echo() {
    use nexus_contracts::ports::AgentTurnExecutionPort;
    let dir = tempdir("t539_lens_steer");
    let gate = dir.join("record-input");
    std::fs::write(&gate, b"consume").unwrap();
    let (dir, server, transport, session) = setup_with_env(
        "t539_lens_steer",
        dir,
        vec![(
            "FAKE_CODEX_STEER_CONSUME_GATE".into(),
            gate.to_string_lossy().into_owned(),
        )],
    )
    .await;
    assert!(AgentTurnExecutionPort::accepts_prompt_while_busy(
        &transport, &session
    ));
    assert_eq!(
        AgentTurnExecutionPort::busy_input_behavior(&transport, &session),
        nexus_contracts::BusyInputBehavior::NativeSteer,
        "Codex app-server uses its own turn/steer protocol, not a TUI composer queue",
    );
    let foreign_session = SessionId("s_t543_unbound_codex".into());
    assert_eq!(
        AgentTurnExecutionPort::busy_input_behavior(&transport, &foreign_session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue,
        "an unbound session cannot inherit another session's native steer admission",
    );
    assert!(!AgentTurnExecutionPort::accepts_prompt_while_busy(
        &transport,
        &foreign_session,
    ));
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    let sink = Arc::new(RecSink::default());
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "observer")
            .await
            .unwrap(),
    );
    client.thread_resume("fake-thread").await.unwrap();
    let forwarder = spawn_steer_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker().clone(),
    );

    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        AgentTurnExecutionPort::admit_operator_prompt(
            &transport,
            &session,
            "lens prompt while busy".into(),
            sink.clone(),
            accepted_event(&session, "lens prompt while busy"),
        ),
    )
    .await
    .expect("never waits for the running turn's boundary")
    .expect("admitted");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::Submitted
    );
    assert_eq!(
        sink.0
            .lock()
            .await
            .iter()
            .filter(|event| matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            ))
            .count(),
        1,
        "published once, at the native echo"
    );
    // The running turn is still the native active turn: no new turn/start replaced it.
    assert_eq!(
        transport
            .turn_tracker()
            .active_turn_id("fake-thread")
            .as_deref(),
        Some("t1")
    );
    forwarder.abort();
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

fn user_inputs(events: &[WsEvent]) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            )
        })
        .count()
}

/// T-539 round 3: a bus message to a busy Codex is steered in at once (never a wait for the
/// running turn's boundary under dispatch's completion timeout). Codex records a steered input at
/// its next tool-call boundary, so when the echo is not prompt the admission returns
/// `NativeQueued` and its settlement resolves at that exact echo; the accepted event publishes
/// once, then. A turn that closes without the echo settles as outcome unknown, never replayed.
#[tokio::test]
async fn bus_to_busy_codex_steers_now_and_settles_at_its_later_echo() {
    use nexus_contracts::ports::AgentTurnExecutionPort;
    use nexus_contracts::BusPromptAdmission;
    for abort in [false, true] {
        let dir = tempdir("t539_bus_steer");
        let gate = dir.join("record-input");
        // Codex holds the steered input: no echo until the gate says so.
        std::fs::write(&gate, b"").unwrap();
        let (dir, server, transport, session) = setup_with_env(
            "t539_bus_steer",
            dir,
            vec![(
                "FAKE_CODEX_STEER_CONSUME_GATE".into(),
                gate.to_string_lossy().into_owned(),
            )],
        )
        .await;
        transport
            .turn_tracker()
            .observe_active_turn("fake-thread", "t1");
        let sink = Arc::new(RecSink::default());
        let client = Arc::new(
            CodexAppServerClient::connect(server.socket(), "observer")
                .await
                .unwrap(),
        );
        client.thread_resume("fake-thread").await.unwrap();
        let forwarder = spawn_steer_forwarder(
            &dir,
            "fake-thread",
            session.clone(),
            client,
            sink.clone(),
            transport.turn_tracker().clone(),
        );

        let admission = tokio::time::timeout(
            Duration::from_secs(6),
            AgentTurnExecutionPort::queue_prompt_observed(
                &transport,
                &session,
                "<nexus id=\"m_busy\">bus while busy</nexus>".into(),
                sink.clone(),
                accepted_event(&session, "bus while busy"),
            ),
        )
        .await
        .expect("returns at the steer, never at the running turn's boundary")
        .expect("admitted");
        let BusPromptAdmission::NativeQueued(settlement) = admission else {
            panic!("an unechoed steer is natively queued, got {admission:?}");
        };
        assert_eq!(
            user_inputs(&sink.0.lock().await),
            0,
            "the steer acknowledgement is not the agent's record"
        );
        assert_eq!(
            transport
                .turn_tracker()
                .active_turn_id("fake-thread")
                .as_deref(),
            Some("t1"),
            "no turn/start replaced the running turn"
        );
        let mut settlement = tokio::spawn(settlement);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut settlement)
                .await
                .is_err(),
            "the settlement waits for the echo"
        );
        std::fs::write(
            &gate,
            if abort {
                b"abort".as_slice()
            } else {
                b"consume".as_slice()
            },
        )
        .unwrap();
        let settled = tokio::time::timeout(Duration::from_secs(3), settlement)
            .await
            .expect("settles at the later echo (or the turn's close)")
            .unwrap();
        if abort {
            let error = settled.expect_err("a turn closed without the echo is not delivered");
            assert!(error.starts_with("headed_delivery_uncertain:"), "{error}");
            assert_eq!(user_inputs(&sink.0.lock().await), 0);
        } else {
            settled.expect("delivered at the exact userMessage echo");
            assert_eq!(user_inputs(&sink.0.lock().await), 1, "published once");
        }
        forwarder.abort();
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// An echo that arrives promptly settles the bus steer inline (`Submitted`).
#[tokio::test]
async fn bus_to_busy_codex_echoed_promptly_is_submitted() {
    use nexus_contracts::ports::AgentTurnExecutionPort;
    let dir = tempdir("t539_bus_steer_prompt");
    let gate = dir.join("record-input");
    std::fs::write(&gate, b"consume").unwrap();
    let (dir, server, transport, session) = setup_with_env(
        "t539_bus_steer_prompt",
        dir,
        vec![(
            "FAKE_CODEX_STEER_CONSUME_GATE".into(),
            gate.to_string_lossy().into_owned(),
        )],
    )
    .await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    let sink = Arc::new(RecSink::default());
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "observer")
            .await
            .unwrap(),
    );
    client.thread_resume("fake-thread").await.unwrap();
    let forwarder = spawn_steer_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker().clone(),
    );
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        AgentTurnExecutionPort::queue_prompt_observed(
            &transport,
            &session,
            "bus echoed".into(),
            sink.clone(),
            accepted_event(&session, "bus echoed"),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        admission,
        nexus_contracts::BusPromptAdmission::Submitted
    ));
    assert_eq!(user_inputs(&sink.0.lock().await), 1);
    forwarder.abort();
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

/// T-1062: busy Codex `turn/steer` writes `event_msg` `item_completed` with `UserMessage`
/// (not `user_message`) to the rollout `.jsonl`. `RolloutTailer` + `poll_and_confirm_rollout`
/// must settle the steered DM receipt from that shape while rejecting non-UserMessage items,
/// empty content, and mismatched `thread_id`/`turn_id`.
#[tokio::test]
async fn busy_steer_bus_dm_settles_from_rollout_item_completed_user_message() {
    use nexus_contracts::ports::AgentTurnExecutionPort;
    use nexus_contracts::BusPromptAdmission;
    use std::io::Write as _;

    let dir = tempdir("t1062_steer_rollout");
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout_path = sessions.join("rollout-fake-thread.jsonl");
    let init_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    std::fs::write(
        &rollout_path,
        format!(
            "{}\n",
            json!({"timestamp": init_ts, "type": "session_meta", "payload": {"id": "fake-thread"}})
        ),
    )
    .unwrap();

    let (dir, server, transport, session) = setup_with_env(
        "t1062_steer_rollout",
        dir,
        vec![("FAKE_CODEX_NO_ROLLOUT".into(), "1".into())],
    )
    .await;
    transport
        .turn_tracker()
        .observe_active_turn("fake-thread", "t1");
    let sink = Arc::new(RecSink::default());
    let client = Arc::new(
        CodexAppServerClient::connect(server.socket(), "observer")
            .await
            .unwrap(),
    );
    client.thread_resume("fake-thread").await.unwrap();
    let forwarder = spawn_steer_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker().clone(),
    );

    let dm_text = "<nexus-batch dms=\"1\" thread=\"0\" total=\"1\" receiver=\"s_t1062_steer_rollout\">\n  <nexus from=\"quartz\" kind=\"agent\" scope=\"dm\" id=\"m_t1062_steer\">check steer receipt</nexus>\n</nexus-batch>".to_string();
    let admission = tokio::time::timeout(
        Duration::from_secs(6),
        AgentTurnExecutionPort::queue_prompt_observed(
            &transport,
            &session,
            dm_text.clone(),
            sink.clone(),
            accepted_event(&session, "check steer receipt"),
        ),
    )
    .await
    .expect("busy steer returns NativeQueued without blocking on turn completion")
    .expect("steer admitted");
    let BusPromptAdmission::NativeQueued(settlement) = admission else {
        panic!("expected NativeQueued while rollout has not recorded UserMessage yet, got {admission:?}");
    };
    assert_eq!(user_inputs(&sink.0.lock().await), 0);

    let mut settlement = tokio::spawn(settlement);
    let append_row = |entry: serde_json::Value| {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&rollout_path)
            .unwrap();
        writeln!(file, "{entry}").unwrap();
        file.flush().unwrap();
    };
    let ts = || nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 50_000);

    // Negative controls: AgentMessage, Reasoning, empty content, wrong turn_id, wrong thread_id.
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {"type": "AgentMessage", "id": "am-neg", "content": [{"type": "text", "text": dm_text}]}
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {"type": "Reasoning", "id": "r-neg", "content": [{"type": "text", "text": dm_text}]}
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {"type": "UserMessage", "id": "um-empty", "content": []}
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-other",
            "item": {"type": "UserMessage", "id": "um-wrong-turn", "content": [{"type": "text", "text": dm_text}]}
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "other-thread",
            "turn_id": "t1",
            "item": {"type": "UserMessage", "id": "um-wrong-thread", "content": [{"type": "text", "text": dm_text}]}
        }
    }));

    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut settlement)
            .await
            .is_err(),
        "negative control rollout entries must not settle the steered DM receipt"
    );
    assert_eq!(user_inputs(&sink.0.lock().await), 0);

    // Matching busy `turn/steer` rollout entry (`event_msg` `item_completed` `UserMessage`).
    append_row(json!({
        "timestamp": ts(),
        "ordinal": 70,
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {
                "type": "UserMessage",
                "id": "01a21885-1034-7622-a5f4-3833ed0c2e74",
                "content": [
                    {
                        "type": "text",
                        "text": dm_text,
                        "text_elements": []
                    }
                ]
            }
        }
    }));

    let settled = tokio::time::timeout(Duration::from_secs(3), settlement)
        .await
        .expect("matching item_completed UserMessage settles steer receipt")
        .unwrap();
    settled.expect("steer delivery confirmed from rollout item_completed UserMessage");
    assert_eq!(user_inputs(&sink.0.lock().await), 1);

    forwarder.abort();
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

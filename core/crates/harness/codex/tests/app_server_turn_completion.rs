//! Integration coverage for headed Codex app-server turn completion.
//!
//! `CodexAppServerTransport::inject_turn` carries Nexus bus batches. A `turn/start` handoff to the
//! persistent app-server is not delivery to the actual Codex agent session; when Codex returns a
//! turn id, bus delivery must wait until the forwarder observes `turn/completed`/`error` so the
//! realtime loop only marks `in_flight.delivered_at` after real receipt.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus_contracts::batch::{BatchCounts, BatchMessage, NexusBatch};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::ports::{AgentTurnExecutionPort, DispatchPort, EventSink, InjectError};
use nexus_contracts::ProviderLimitReason;
use nexus_contracts::{AgentUpdateKind, Kind, Scope};
use nexus_dispatch::{
    AgentRegistry, AgentState, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps,
};
use nexus_harness_codex::app_server::{spawn_codex_forwarder_scoped, CodexThreadScope};
use nexus_harness_codex::{
    AutoApprove, CodexAppServer, CodexAppServerClient, CodexAppServerTransport, CodexTurnTracker,
    SupervisorOpts,
};
use nexus_store::repos::Messages;
use nexus_store::Store;

fn spawn_test_forwarder(
    dir: &std::path::Path,
    thread_id: &str,
    session: SessionId,
    client: Arc<CodexAppServerClient>,
    events: Arc<dyn EventSink>,
    turn_tracker: CodexTurnTracker,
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

struct NullSink;

#[async_trait]
impl EventSink for NullSink {
    async fn emit(&self, _event: WsEvent) {}
}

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
        "nexus-codex-turn-completion-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(&dir).expect("create test tempdir");
    dir
}

fn batch() -> NexusBatch {
    NexusBatch {
        counts: BatchCounts {
            dms: 0,
            thread: 1,
            total: 1,
        },
        dms: vec![],
        threads: vec![BatchMessage {
            id: MessageId("m_codex_wait".into()),
            from: "alex".into(),
            kind: Kind::Human,
            scope: Scope::Thread,
            thread: Some("smoke".into()),
            topic: None,
            body: "hold the realtime loop busy until turn completion".into(),
            truncated: false,
        }],
        dm_message_ids: vec![],
        thread_message_ids: vec![MessageId("m_codex_wait".into())],
        message_ids: vec![MessageId("m_codex_wait".into())],
    }
}

#[tokio::test]
async fn cancelled_native_receipt_waits_unregister_before_late_receipts() {
    let tracker = CodexTurnTracker::default();
    let mut keys = Vec::new();

    for index in 0..32 {
        let thread_id = format!("thread-cancel-{index}");
        let turn_id = format!("turn-cancel-{index}");
        let text = format!("unique cancelled prompt {index}");
        let mut wait = Box::pin(tracker.wait_for_accepted_user_input_echo(
            &thread_id,
            &turn_id,
            &text,
            Duration::from_secs(60),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut wait)
                .await
                .is_err(),
            "receipt wait must be registered and pending before cancellation"
        );
        drop(wait);

        tracker.observe_accepted_user_input_echo(&thread_id, &turn_id, &text);
        keys.push((thread_id, turn_id, text));
    }

    for (thread_id, turn_id, text) in keys {
        tokio::time::timeout(
            Duration::from_millis(100),
            tracker.wait_for_accepted_user_input_echo(
                &thread_id,
                &turn_id,
                &text,
                Duration::from_millis(25),
            ),
        )
        .await
        .expect("late receipt lookup must remain bounded")
        .expect("late receipt must be buffered after the cancelled waiter unregisters");
    }
}

/// The `turn/start` response binds a queued prompt marker to its native turn id while the
/// forwarder can be matching that prompt's native `userMessage` echo on another runtime worker.
/// The marker exists before either side starts, so the forwarder's single lookup must always
/// claim it. A lookup that finds it in neither the pending nor the bound queue leaves the prompt
/// without a context receipt, and the turn's terminal then reports the input as unavailable.
#[test]
fn queued_echo_marker_stays_claimable_while_turn_start_response_binds_it() {
    const ITERATIONS: usize = 20_000;
    const THREAD: &str = "thread-bind-race";
    const TURN: &str = "turn-bind-race";
    const TEXT: &str = "boot prompt";
    let mut missed = 0_usize;
    for _ in 0..ITERATIONS {
        let tracker = CodexTurnTracker::default();
        let queued = tracker.queue_accepted_user_input_echo(THREAD, TEXT.into());
        let start = Arc::new(std::sync::Barrier::new(2));
        let response = {
            let (tracker, start) = (tracker.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                tracker.record_accepted_user_input_echo_for_queued(&queued, TURN)
            })
        };
        start.wait();
        let claimed = tracker.take_accepted_user_input_echo(THREAD, TURN, TEXT);
        let bound = response.join().expect("turn/start response thread");
        let leftover = tracker.take_accepted_user_input_echo(THREAD, TURN, TEXT);
        assert!(
            !(claimed && leftover),
            "one queued marker must be claimed at most once"
        );
        assert!(
            claimed || bound,
            "a queued marker cannot vanish from both queues"
        );
        if !claimed {
            missed += 1;
        }
    }
    assert_eq!(
        missed, 0,
        "native echo lookup missed a queued marker in {missed} of {ITERATIONS} iterations while \
         the turn/start response bound it"
    );
}

fn bus_native_input_notification() -> serde_json::Value {
    serde_json::json!({
        "method": "item/completed",
        "params": {
            "threadId": "THREAD_ID",
            "turnId": "t1",
            "item": {
                "type": "userMessage", "id": "native_bus",
                "content": [{
                    "type": "text",
                    "text": "<nexus id=\"m_codex_wait\">edited bus input</nexus> and my note"
                }]
            }
        }
    })
}

#[tokio::test]
async fn inject_turn_waits_for_forwarded_native_input_id() {
    let dir = tempdir("inject-waits");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
            ("FAKE_CODEX_NOTIFICATION_DELAY_MS".into(), "1000".into()),
            (
                "FAKE_CODEX_SCRIPT".into(),
                serde_json::json!([bus_native_input_notification()]).to_string(),
            ),
        ],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_wait".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client.clone(),
        Arc::new(NullSink),
        transport.turn_tracker(),
    );

    let started = tokio::time::Instant::now();
    transport
        .inject_turn(&session, &batch())
        .await
        .expect("inject_turn should wait for the native input id");

    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "bus inject returned before the delayed userMessage record"
    );

    forwarder.abort();
    drop(client);
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn inject_turn_progress_or_completion_without_the_input_id_is_unknown() {
    let dir = tempdir("inject-progress-receipt");
    let script = serde_json::json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID", "turnId": "t1",
                "item": {"type": "userMessage", "id": "foreign", "content": [{
                    "type": "text", "text": "<nexus id=\"m_foreign\">hold the realtime loop busy until turn completion</nexus>"
                }]}
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {"threadId": "THREAD_ID", "turnId": "t1", "itemId": "am1", "delta": "working"}
        },
        {"method": "turn/completed", "params": {"threadId": "THREAD_ID", "turnId": "t1"}}
    ]).to_string();
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_progress_receipt".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        Arc::new(NullSink),
        transport.turn_tracker(),
    );

    let error = tokio::time::timeout(
        Duration::from_secs(2),
        transport.inject_turn(&session, &batch()),
    )
    .await
    .expect("settles at the terminal boundary")
    .unwrap_err();
    assert_eq!(error.code, nexus_contracts::codes::DELIVERY_UNCERTAIN);

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_inject_emits_user_input_before_codex_stream_that_precedes_response() {
    let dir = tempdir("observed-before-response");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), serde_json::json!([
            bus_native_input_notification(),
            {"method": "item/agentMessage/delta", "params": {"threadId": "THREAD_ID", "turnId": "t1", "itemId": "am1", "delta": "reply"}},
            {"method": "turn/completed", "params": {"threadId": "THREAD_ID", "turnId": "t1"}},
        ]).to_string())],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_observed_order".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "accepted bus input",
            "clientMessageId": "bus:m_codex_wait",
        }),
    };

    transport
        .inject_turn_observed(&session, &batch(), sink.clone(), accepted_event)
        .await
        .expect("observed inject should succeed");

    transport
        .turn_tracker()
        .wait_for_completion("fake-thread", "t1", Duration::from_secs(2))
        .await
        .unwrap();
    let kinds: Vec<AgentUpdateKind> = sink
        .0
        .lock()
        .await
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    assert!(
        kinds.starts_with(&[
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ]),
        "observed bus input must be visible before Codex assistant output and turn_end; got {kinds:?}"
    );
    assert!(
        transport.active_turn_sessions().is_empty(),
        "a turn that completed before its turn/start response must not be resurrected as active"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_inject_suppresses_matching_codex_user_message_echo() {
    let dir = tempdir("observed-user-message-echo");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [
                        {"type": "text", "text": "<nexus id=\"m_codex_wait\">edited accepted bus input</nexus> human note"}
                    ]
                }
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1",
                "delta": "reply"
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_observed_echo".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "accepted bus input",
            "clientMessageId": "bus:m_codex_wait",
        }),
    };

    transport
        .inject_turn_observed(&session, &batch(), sink.clone(), accepted_event)
        .await
        .expect("observed inject should succeed");

    let events = sink.0.lock().await.clone();
    let user_inputs: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => data.get("text").and_then(|text| text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_inputs,
        vec!["accepted bus input"],
        "accepted event and matching Codex userMessage echo must collapse to one visible input"
    );

    let kinds: Vec<AgentUpdateKind> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    assert!(
        kinds.starts_with(&[
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ]),
        "observed bus input must stay before assistant output and turn_end; got {kinds:?}"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_inject_final_usage_limit_returns_provider_limit() {
    let dir = tempdir("observed-provider-limit");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "error",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "willRetry": false,
                "error": {
                    "message": "usage limit",
                    "codexErrorInfo": "usageLimitExceeded",
                    "retry_after_ms": 1000,
                    "provider": "openai",
                    "model": "gpt-5"
                }
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_provider_limit".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"text": "accepted bus input"}),
    };
    let err = transport
        .inject_turn_observed(&session, &batch(), sink.clone(), accepted_event)
        .await
        .expect_err("structured final usage limit must open provider-limit hold");

    match err {
        InjectError::ProviderLimit(limit) => {
            assert_eq!(limit.session, session);
            assert_eq!(limit.reason, ProviderLimitReason::UsageLimit);
            assert_eq!(limit.provider.as_deref(), Some("openai"));
            assert_eq!(limit.model.as_deref(), Some("gpt-5"));
            assert!(limit.reset_hint.is_some());
        }
        other => panic!("expected provider limit, got {other:?}"),
    }

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn accepted_then_final_usage_limit_settles_store_error_without_delivery() {
    let dir = tempdir("store-provider-limit");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "error",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "willRetry": false,
                "error": {
                    "message": "usage limit",
                    "codexErrorInfo": "usageLimitExceeded",
                    "retry_after_ms": 1000,
                    "provider": "openai",
                    "model": "gpt-5"
                }
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_store_provider_limit".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let events = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        events.clone(),
        transport.turn_tracker(),
    );

    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let message_id = MessageId("m_codex_store_limit".into());
    Messages::new(&store)
        .insert(&Message {
            id: message_id.clone(),
            project: ProjectId("codex-store-limit".into()),
            from: "alex".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "accepted first, then terminal usage limit".into(),
            summary: None,
            provenance: Provenance {
                from: "alex".into(),
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 0,
        })
        .await
        .expect("insert message");

    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let realtime = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: "codex-store-limit".into(),
        drain_limit: 50,
        preview_chars: 10_000,
    });
    let event_loop = EventLoop::spawn(
        session.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry: registry.clone(),
            turn_exec: Arc::new(transport),
            events: events.clone(),
            project: "codex-store-limit".into(),
            drain_limit: 50,
            preview_chars: 10_000,
            completion_timeout: Duration::from_secs(5),
            provider_limit_default_cooldown: Duration::from_millis(10),
        },
    );
    realtime
        .enqueue(&session, &message_id)
        .await
        .expect("enqueue message");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut rows = store
            .conn
            .query(
                "SELECT state FROM in_flight WHERE message_id = ?1",
                [message_id.0.as_str()],
            )
            .await
            .expect("query delivery state");
        let state = rows
            .next()
            .await
            .expect("read delivery state")
            .map(|row| row.get::<String>(0).expect("state"));
        if state.as_deref() == Some("error") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "usage-limit delivery did not settle"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code, delivered_at, attempt_count FROM in_flight \
             WHERE message_id = ?1",
            [message_id.0.as_str()],
        )
        .await
        .expect("query settled delivery");
    let row = rows
        .next()
        .await
        .expect("read settled delivery")
        .expect("delivery row");
    assert_eq!(row.get::<String>(0).unwrap(), "error");
    assert_eq!(row.get::<String>(1).unwrap(), "provider_limit");
    assert_eq!(row.get::<Option<i64>>(2).unwrap(), None);
    assert_eq!(row.get::<i64>(3).unwrap(), 1);
    assert_eq!(registry.get(&session), AgentState::ProviderLimited);

    let recorded = events.0.lock().await;
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            ))
            .count(),
        0,
        "terminal failure without a native userMessage record must not emit UserInput"
    );
    assert!(
        recorded
            .iter()
            .all(|event| !matches!(event, WsEvent::MessageDelivered { .. })),
        "terminal usage limit must never emit message.delivered"
    );
    drop(recorded);

    event_loop.abort();
    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_inject_retrying_usage_limit_waits_for_later_terminal_completion() {
    let dir = tempdir("observed-retrying-provider-limit");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "error",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "willRetry": true,
                "error": {
                    "message": "usage limit",
                    "codexErrorInfo": "usageLimitExceeded",
                    "retry_after_ms": 1000
                }
            }
        },
        bus_native_input_notification(),
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1",
                "delta": "eventual reply"
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_retrying_provider_limit".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"text": "accepted bus input"}),
    };
    transport
        .inject_turn_observed(&session, &batch(), sink.clone(), accepted_event)
        .await
        .expect("willRetry:true must not open provider-limit hold");

    transport
        .turn_tracker()
        .wait_for_completion("fake-thread", "t1", Duration::from_secs(2))
        .await
        .unwrap();
    let turn_end_count = sink
        .0
        .lock()
        .await
        .iter()
        .filter(|event| {
            matches!(
                event,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::TurnEnd,
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        turn_end_count, 1,
        "retrying error must not emit an extra terminal turn_end"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_prompt_emits_initial_prompt_before_codex_stream_and_suppresses_echo() {
    let dir = tempdir("observed-prompt-initial");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [
                        {"type": "text", "text": "You are ada."}
                    ]
                }
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1",
                "delta": "boot acknowledged"
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_observed_prompt".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "You are ada.",
            "source": "initial_prompt",
            "clientMessageId": "initial-prompt:r_codex",
            "runtimeId": "r_codex",
            "harness": "codex",
        }),
    };

    transport
        .prompt_observed(
            &session,
            "You are ada.".to_string(),
            sink.clone(),
            accepted_event,
        )
        .await
        .expect("observed prompt should succeed");

    let events = sink.0.lock().await.clone();
    let user_inputs: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_inputs.len(),
        1,
        "accepted initial prompt and matching Codex userMessage echo must collapse to one visible input"
    );
    assert_eq!(user_inputs[0]["source"], "initial_prompt");
    assert_eq!(user_inputs[0]["clientMessageId"], "initial-prompt:r_codex");

    let kinds: Vec<AgentUpdateKind> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    assert!(
        kinds.starts_with(&[
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ]),
        "observed initial prompt must be visible before Codex assistant output and turn_end; got {kinds:?}"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn observed_prompt_requires_native_user_message_receipt_before_success() {
    let dir = tempdir("observed-prompt-native-receipt");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "turn/started",
            "params": {
                "threadId": "THREAD_ID",
                "turn": {"id": "t1"}
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [{"type": "text", "text": "must reach native context"}]
                }
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turn": {"id": "t1"}
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_SCRIPT".into(), script),
            ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
            ("FAKE_CODEX_NOTIFICATION_DELAY_MS".into(), "400".into()),
        ],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_observed_prompt_native_receipt".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "must reach native context",
            "source": "session_prompt",
            "clientMessageId": "cm-native-receipt",
        }),
    };

    let result = tokio::time::timeout(
        Duration::from_millis(250),
        transport.prompt_observed(
            &session,
            "must reach native context".to_string(),
            sink.clone(),
            accepted_event,
        ),
    )
    .await;
    assert!(
        result.is_err(),
        "turn/start acknowledgement without item/completed userMessage must not complete an observed prompt"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        sink.0.lock().await.iter().all(|event| !matches!(
            event,
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                ..
            }
        )),
        "a native receipt arriving after prompt cancellation must not publish stale user input"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn prompt_returns_after_acceptance_and_holds_boundary_until_turn_completion() {
    assert_prompt_acceptance_completion_gate(true).await;
}

#[tokio::test]
async fn prompt_missing_completion_does_not_release_accepted_boundary() {
    assert_prompt_acceptance_completion_gate(false).await;
}

async fn assert_prompt_acceptance_completion_gate(emit_completion: bool) {
    // These are deadlock watchdogs, not acceptance/completion latency requirements.
    // The post-reply rendezvous proves ordering independently of machine load.
    const WATCHDOG: Duration = Duration::from_secs(10);
    let dir = tempdir(if emit_completion {
        "prompt-accepted"
    } else {
        "prompt-missing-completion"
    });
    let entered = dir.join("notifications-entered");
    let release = dir.join("notifications-release");
    let mut script = vec![serde_json::json!({
        "method": "item/agentMessage/delta",
        "params": {
            "delta": "hello", "threadId": "THREAD_ID", "turnId": "t1", "itemId": "i1"
        }
    })];
    if emit_completion {
        script.push(serde_json::json!({
            "method": "turn/completed",
            "params": {"threadId": "THREAD_ID", "turnId": "t1"}
        }));
    }
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
            (
                "FAKE_CODEX_SCRIPT".into(),
                serde_json::to_string(&script).unwrap(),
            ),
            (
                "FAKE_CODEX_NOTIFICATION_ENTERED".into(),
                entered.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CODEX_NOTIFICATION_RELEASE".into(),
                release.to_string_lossy().into_owned(),
            ),
            ("FAKE_CODEX_TRACE_TURN".into(), "1".into()),
        ],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_prompt_wait".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let acceptance = tokio::time::timeout(WATCHDOG, async {
        // Poll both futures: observing the gate must not prevent the prompt from
        // being sent, and returning acceptance must not release notifications.
        let (prompt, ()) = tokio::join!(
            transport.prompt(&session, "direct operator prompt".to_string()),
            async {
                let mut poll = tokio::time::interval(Duration::from_millis(5));
                while !entered.exists() {
                    poll.tick().await;
                }
            }
        );
        prompt
    })
    .await;
    assert!(
        matches!(&acceptance, Ok(Ok(()))),
        "post-reply notification gate must be entered and prompt accepted while held; result={acceptance:?}; entered={}; observation={:?}; fake_trace={}",
        entered.exists(),
        transport.observe_turn(&session),
        std::fs::read_to_string(dir.join("app-server.stderr.log")).unwrap_or_default(),
    );
    assert!(!release.exists(), "notifications must still be held");

    assert_eq!(
        transport.active_turn_sessions(),
        vec![session.clone()],
        "accepted direct prompts must hold later prompt rows at the native turn boundary"
    );
    let accepted = transport.observe_turn(&session);
    assert_eq!(accepted.state, nexus_contracts::TurnState::NativeOpen);
    let accepted_stamp = accepted
        .stamp
        .expect("accepted turn must have an owner stamp");
    assert!(
        sink.0.lock().await.is_empty(),
        "no notifications before release"
    );
    std::fs::write(&release, b"release").expect("release native notifications");

    // Prove the released native stream is flowing even in the missing-terminal
    // control. A blocked reader or entirely absent script must fail here, not
    // pass merely because the accepted boundary stays open.
    let arrival = tokio::time::timeout(WATCHDOG, async {
        let mut poll = tokio::time::interval(Duration::from_millis(5));
        loop {
            if sink.0.lock().await.iter().any(|event| {
                matches!(
                    event,
                    WsEvent::AgentUpdate { session_id, kind: AgentUpdateKind::Text, data }
                        if session_id == &session && data["text"].as_str() == Some("hello")
                )
            }) {
                break;
            }
            poll.tick().await;
        }
    })
    .await;
    assert!(
        arrival.is_ok(),
        "released native Text hello must arrive for the captured session before testing terminal closure; emit_completion={emit_completion}; observation={:?}; forwarder_finished={}; fake_trace={}",
        transport.observe_turn(&session),
        forwarder.is_finished(),
        std::fs::read_to_string(dir.join("app-server.stderr.log")).unwrap_or_default(),
    );

    // Both the positive and missing-terminal control use this exact predicate.
    // A lost binding/disconnect must not masquerade as successful completion.
    let completion = tokio::time::timeout(WATCHDOG, async {
        let mut poll = tokio::time::interval(Duration::from_millis(5));
        loop {
            let observed = transport.observe_turn(&session);
            if observed.state == nexus_contracts::TurnState::VerifiedIdle
                && observed.stamp.as_ref().is_some_and(|stamp| {
                    stamp.owner == accepted_stamp.owner && stamp.revision > accepted_stamp.revision
                })
                && transport.active_turn_sessions().is_empty()
            {
                break;
            }
            poll.tick().await;
        }
    })
    .await;
    assert!(
        completion.is_ok() == emit_completion,
        "only native turn completion should release the durable prompt boundary; emit_completion={emit_completion}; observation={:?}; active={:?}; forwarder_finished={}; fake_trace={}",
        transport.observe_turn(&session),
        transport.active_turn_sessions(),
        forwarder.is_finished(),
        std::fs::read_to_string(dir.join("app-server.stderr.log")).unwrap_or_default(),
    );
    if !emit_completion {
        let observed = transport.observe_turn(&session);
        assert_eq!(observed.state, nexus_contracts::TurnState::NativeOpen);
        assert_eq!(observed.stamp.as_ref(), Some(&accepted_stamp));
        assert_eq!(transport.active_turn_sessions(), vec![session.clone()]);
    }

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn direct_prompt_suppresses_matching_codex_user_message_echo() {
    let dir = tempdir("direct-prompt-user-message-echo");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [
                        {"type": "text", "text": "direct operator prompt"}
                    ]
                }
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1",
                "delta": "reply"
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
        proxy_openai_base_url: None,
    })
    .await
    .expect("fake app-server should start");

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = client
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_direct_prompt_echo".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    // This mirrors dispatch.rs: direct /prompt publishes a session-visible user row before
    // calling the transport prompt hook.
    sink.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "direct operator prompt",
            "clientMessageId": "prompt:direct",
        }),
    })
    .await;

    transport
        .prompt(&session, "direct operator prompt".to_string())
        .await
        .expect("direct prompt should succeed");

    let events = sink.0.lock().await.clone();
    let user_inputs: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => data.get("text").and_then(|text| text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_inputs,
        vec!["direct operator prompt"],
        "dispatch user_input and matching Codex userMessage echo must collapse to one visible input"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn t549_one_user_message_credits_both_ids_once() {
    let tracker = CodexTurnTracker::default();
    let first = "<nexus id=\"m_first\">first prompt</nexus>".to_string();
    let second = "<nexus id=\"m_second\">second prompt</nexus>".to_string();
    let queued = tracker.queue_bus_accepted_user_input_echo("thread", first.clone());
    tracker.record_accepted_user_input_echo_for_queued(&queued, "turn");
    tracker.queue_bus_accepted_user_input_echo("thread", second.clone());
    assert!(tracker
        .take_accepted_user_input_echoes(
            "thread",
            "turn",
            "<nexus id=\"m_foreign\">first prompt</nexus>"
        )
        .is_empty());

    let merged =
        "edited\n<nexus id=\"m_first\">first</nexus> a human note\n<nexus id=\"m_second\">second</nexus> trailing";
    let ids = tracker.take_accepted_user_input_echoes("thread", "turn", merged);
    assert_eq!(ids, vec![first.clone(), second.clone()]);
    for input in &ids {
        let kind = nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(input);
        tracker.observe_accepted_user_input_echo_with_kind("thread", "turn", &kind, input);
    }
    for input in [&first, &second] {
        let kind = nexus_common::input_receipt::InputReceiptKind::bus_from_envelope(input);
        tracker
            .wait_for_accepted_user_input_echo_with_kind(
                "thread",
                "turn",
                &kind,
                input,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
    }
    assert!(tracker
        .take_accepted_user_input_echoes("thread", "turn", merged)
        .is_empty());
}

#[tokio::test]
async fn t549_codex_untagged_lens_prompt_confirms_only_from_post_submission_rollout() {
    let dir = tempdir("t549-rollout-only");
    let script = serde_json::to_string(&serde_json::json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "userMessage",
                    "id": "um1",
                    "content": [{"type": "text", "text": "ping"}]
                }
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .unwrap();
    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_SCRIPT".into(), script),
            ("FAKE_CODEX_NO_ROLLOUT".into(), "1".into()),
        ],
        proxy_openai_base_url: None,
    })
    .await
    .unwrap();

    let client = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .unwrap(),
    );
    let thread = client.thread_start().await.unwrap();
    let session = SessionId("s_codex_no_rollout".into());
    let transport = CodexAppServerTransport::new();
    transport.bind(session.clone(), client.clone(), thread);
    let sink = Arc::new(RecSink::default());
    let forwarder = spawn_test_forwarder(
        &dir,
        "fake-thread",
        session.clone(),
        client,
        sink.clone(),
        transport.turn_tracker(),
    );

    let result = transport
        .prompt_observed(
            &session,
            "ping".to_string(),
            sink.clone(),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": "ping", "source": "lens"}),
            },
        )
        .await;
    let err =
        result.expect_err("item/completed userMessage without rollout entry must not confirm");
    assert!(
        err.message.contains("headed_delivery_uncertain:"),
        "expected uncertain delivery without rollout confirmation, got {err:?}"
    );
    assert!(
        sink.0.lock().await.iter().all(|ev| !matches!(
            ev,
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                ..
            }
        )),
        "app-server userMessage notification alone must not confirm or paint UserInput"
    );

    forwarder.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

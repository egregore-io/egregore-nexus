//! Regression tests for message hooks, paste-recovery fallback alerts, quiet cross-project
//! reminders, and human vs agent away classification.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus::daemon::app::AppState;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::routing::route_request;
use nexus_common::Config;
use nexus_contracts::rpc::Request;
use nexus_contracts::{
    Caller, GatewayHookCapabilities, HookAction, HookBeforeSendResult, HookEvaluationRequest,
    HookEvaluationResponse, HookExecutedBy, SendRequest, SendTarget, SessionId, ThreadId, Tier,
};
use nexus_store::repos::scheduled_jobs::{NewScheduledJob, ScheduledJobs};
use nexus_store::repos::{agent_away_status, AgentAwayStatus, NewSession, Sessions, Threads};
use nexus_store::Store;

struct TrackingHarnessInput {
    alive: AtomicBool,
    received: Mutex<Vec<String>>,
}

#[async_trait]
impl nexus_pty::HarnessInput for TrackingHarnessInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.received.lock().unwrap().push(text.to_string());
        Ok(())
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        observer.accepted().await;
        self.received.lock().unwrap().push(text.to_string());
        Ok(())
    }

    fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
        nexus_pty::TurnCompletionEvidence::Terminal
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        nexus_pty::PromptReadiness::Ready
    }

    fn headed_acp_turns(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn offline_human_is_never_counted_as_away_and_receives_unmentioned_thread_posts() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let human_sid = SessionId("s_human_offline".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: human_sid.clone(),
            name: Some("operator".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_human_offline".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'offline' WHERE session_id = ?1",
            libsql::params![human_sid.0.as_str()],
        )
        .await
        .unwrap();

    assert_eq!(
        agent_away_status(&store, None, &human_sid).await.unwrap(),
        AgentAwayStatus::Live,
        "offline human must never be classified as an away agent"
    );

    let sender_sid = SessionId("s_sender_agent".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: sender_sid.clone(),
            name: Some("sender".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_sender_agent".into()),
            client_key: Some("ck_sender_agent".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let threads = Threads::new(&store);
    let tid = ThreadId("th_human_inbox".into());
    threads
        .create(&tid, "status", "default", "sender")
        .await
        .unwrap();
    threads.add_member(&tid, "sender").await.unwrap();
    threads.add_member(&tid, "operator").await.unwrap();

    let sender_caller = Caller {
        session: sender_sid,
        agent_id: None,
        name: "sender".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let resp = route_request(
        &state,
        Some(sender_caller),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(SendRequest {
                    to: SendTarget::Post {
                        thread: "status".into(),
                    },
                    summary: None,
                    body: "general status update without mention".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(resp.error.is_none(), "post failed: {:?}", resp.error);

    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE recipient_session = ?1",
            libsql::params![human_sid.0.as_str()],
        )
        .await
        .unwrap();
    let count = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert_eq!(
        count, 1,
        "offline human must still receive in_flight rows for unmentioned thread posts"
    );
}

#[tokio::test]
async fn quiet_reminder_in_non_default_project_does_not_wake_away_agent() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let worker_sid = SessionId("s_proj_worker".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: worker_sid.clone(),
            name: Some("proj-worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_proj_worker".into()),
            client_key: Some("ck_proj_worker".into()),
            cwd: None,
            project: "workbench".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    let input = Arc::new(TrackingHarnessInput {
        alive: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .unwrap()
        .transport()
        .bind(worker_sid.clone(), input.clone());
    state.ensure_agent_loop("workbench", "proj-worker").await;
    input.alive.store(false, Ordering::SeqCst);
    state.handle_dead_harness_probe(&worker_sid).await.unwrap();

    let worker_row = Sessions::new(&store)
        .find_by_session_id(&worker_sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        agent_away_status(&store, worker_row.agent_id.as_deref(), &worker_sid)
            .await
            .unwrap(),
        AgentAwayStatus::Away
    );

    let now = nexus_common::now();
    let job = ScheduledJobs::new(&store)
        .create(NewScheduledJob {
            id: "job_quiet_non_default".into(),
            name: "quiet-check".into(),
            target: "proj-worker".into(),
            delivery: "quiet".into(),
            message: "periodic quiet check".into(),
            schedule_kind: "once".into(),
            interval_secs: None,
            clock_hour: None,
            clock_minute: None,
            weekdays: Vec::new(),
            run_at_ms: Some(now - 1000),
            time_zone: "UTC".into(),
            misfire_policy: "run_once".into(),
            owner_actor_id: "operator".into(),
            allowed_actors: Vec::new(),
            enabled: true,
            next_run_at_ms: Some(now - 1000),
            now_ms: now,
        })
        .await
        .unwrap();

    let status = nexus::daemon::jobs::execute_due_job(&state, &job, now, false)
        .await
        .unwrap();
    assert_eq!(status, "ok");

    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE recipient_session = ?1",
            libsql::params![worker_sid.0.as_str()],
        )
        .await
        .unwrap();
    let pending = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert_eq!(
        pending, 0,
        "quiet reminder to away agent in non-default project must not enqueue in_flight"
    );
    assert!(
        input.received.lock().unwrap().is_empty(),
        "quiet reminder must not deliver to away agent"
    );
}

#[tokio::test]
async fn before_send_hook_redaction_controls_thread_mention_and_never_persists_original_text() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let bridge = publisher.hook_bridge();
    let (provider, mut rx) = bridge.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "redact-gen".into(),
        events: vec!["before_send".into()],
        active_events: Some(vec!["before_send".into()]),
        fail_closed_events: Some(Vec::new()),
        event_timeouts_ms: Some(BTreeMap::from([("before_send".into(), 5000)])),
    });

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(publisher));
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let owner_sid = SessionId("s_hook_owner".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: owner_sid.clone(),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_hook_owner".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let peer_sid = SessionId("s_hook_peer".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: peer_sid.clone(),
            name: Some("peer".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_hook_peer".into()),
            client_key: Some("ck_hook_peer".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    let peer_input = Arc::new(TrackingHarnessInput {
        alive: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .unwrap()
        .transport()
        .bind(peer_sid.clone(), peer_input.clone());
    peer_input.alive.store(false, Ordering::SeqCst);
    state.handle_dead_harness_probe(&peer_sid).await.unwrap();

    let threads = Threads::new(&store);
    let tid = ThreadId("th_hook_redact".into());
    threads
        .create(&tid, "audit", "default", "owner")
        .await
        .unwrap();
    threads.add_member(&tid, "owner").await.unwrap();
    threads.add_member(&tid, "peer").await.unwrap();

    // Hook redacts the secret AND strips the @peer mention from the body and mention list.
    let hook_task = tokio::spawn(async move {
        if let Some(eval) = rx.recv().await {
            let (eval_id, mut msg) = match eval.request {
                HookEvaluationRequest::BeforeSend(req) => (req.evaluation_id, req.message),
                _ => panic!("expected before_send"),
            };
            msg.body = "redacted update".into();
            msg.mention.clear();
            provider.complete(
                eval.correlation_id,
                Ok(HookEvaluationResponse::BeforeSend(HookBeforeSendResult {
                    evaluation_id: eval_id,
                    action: HookAction::Continue,
                    message: msg,
                    timing: None,
                    executed_by: vec![HookExecutedBy {
                        hook_id: "secret-redactor".into(),
                        entrypoint: "before_send".into(),
                        runtime: "test".into(),
                        artifact_digest: "sha256:test".into(),
                        invocation_id: "inv_redact".into(),
                        outcome: "modified".into(),
                        attestation: serde_json::json!({}),
                    }],
                })),
            );
        }
        provider
    });

    let owner_caller = Caller {
        session: owner_sid,
        agent_id: None,
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let resp = route_request(
        &state,
        Some(owner_caller),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(SendRequest {
                    to: SendTarget::Post {
                        thread: "audit".into(),
                    },
                    summary: None,
                    body: "secret-password-9999 @peer please check".into(),
                    mention: vec!["peer".into()],
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    let _ = hook_task.await;
    assert!(resp.error.is_none(), "send failed: {:?}", resp.error);
    let mid = resp.result.unwrap()["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    let mut rows = store
        .conn
        .query(
            "SELECT body, metadata_json, mention_json FROM messages WHERE message_id = ?1",
            libsql::params![mid.as_str()],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let body = row.get::<String>(0).unwrap();
    let metadata_json = row.get::<String>(1).unwrap_or_default();
    assert_eq!(body, "redacted update");
    assert!(
        !metadata_json.contains("secret-password-9999"),
        "redacted pre-hook text must never be persisted in metadata_json: {metadata_json}"
    );
    assert!(
        !metadata_json.contains("originalBody"),
        "originalBody must not be stored in metadata_json: {metadata_json}"
    );

    // Because the post-hook message no longer mentions @peer, away peer must have 0 in_flight rows.
    let mut inf = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE recipient_session = ?1",
            libsql::params![peer_sid.0.as_str()],
        )
        .await
        .unwrap();
    let pending = inf.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert_eq!(
        pending, 0,
        "stripped @mention must not enqueue in_flight for away peer"
    );
}

//! Real-daemon end-to-end test for crashed/away agents:
//! - Killing a stand-in agent through the daemon's real dead-harness path marks it away via the
//!   single authoritative `agent_away_status` truth.
//! - Unaddressed thread messages do NOT wake the killed agent and create zero `in_flight` rows;
//!   they are counted for its one-line away summary.
//! - A directly addressed DM does create a pending row, and when the agent returns it receives
//!   that direct DM plus one `"While you were away:"` summary, never the unaddressed chatter.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::app::AppState;
use nexus::daemon::routing::route_request;
use nexus_common::Config;
use nexus_contracts::rpc::Request;
use nexus_contracts::{Caller, SendRequest, SendTarget, SessionId, ThreadId, Tier};
use nexus_store::repos::{agent_away_status, AgentAwayStatus, NewSession, Sessions, Threads};
use nexus_store::Store;

struct StandInAgentInput {
    alive: AtomicBool,
    received: Mutex<Vec<String>>,
}

#[async_trait]
impl nexus_pty::HarnessInput for StandInAgentInput {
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
async fn killed_stand_in_agent_ignores_unaddressed_thread_posts_and_gets_direct_dm_plus_summary() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();

    let state = AppState::wire_pty(store.clone(), &cfg);
    tokio::time::sleep(Duration::from_millis(60)).await;

    let worker_session = SessionId("s_standin_worker".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: worker_session.clone(),
            name: Some("worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_standin_worker".into()),
            client_key: Some("ck_standin_worker".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    let owner_session = SessionId("s_standin_owner".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: owner_session.clone(),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_standin_owner".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let threads = Threads::new(&state.store);
    let tid = ThreadId("th_ops_away".into());
    threads
        .create(&tid, "ops", "default", "owner")
        .await
        .unwrap();
    threads.add_member(&tid, "owner").await.unwrap();
    threads.add_member(&tid, "worker").await.unwrap();

    let first_input = Arc::new(StandInAgentInput {
        alive: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(worker_session.clone(), first_input.clone());
    state.ensure_agent_loop("default", "worker").await;

    // Kill the stand-in agent through the real daemon dead-harness path (no manual session_bindings edit).
    first_input.alive.store(false, Ordering::SeqCst);
    state
        .handle_dead_harness_probe(&worker_session)
        .await
        .unwrap();

    let worker_row = Sessions::new(&state.store)
        .find_by_session_id(&worker_session)
        .await
        .unwrap()
        .expect("worker session row");
    assert_eq!(
        agent_away_status(
            &state.store,
            worker_row.agent_id.as_deref(),
            &worker_session
        )
        .await
        .unwrap(),
        AgentAwayStatus::Away,
        "killed agent must be classified Away by single authoritative helper"
    );

    let owner_caller = Caller {
        session: owner_session.clone(),
        agent_id: None,
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    // Send two unaddressed thread messages while the stand-in agent is killed/away.
    for body in ["chatter one while away", "chatter two while away"] {
        let resp = route_request(
            &state,
            Some(owner_caller.clone()),
            Request {
                jsonrpc: "2.0".into(),
                id: None,
                method: "send".into(),
                params: Some(
                    serde_json::to_value(SendRequest {
                        to: SendTarget::Post {
                            thread: "ops".into(),
                        },
                        summary: None,
                        body: body.into(),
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
        assert!(resp.error.is_none(), "thread post failed: {:?}", resp.error);
    }
    // Also send a quiet DM notification via bus.notify while away: must NOT enqueue in_flight and
    // must count as a notice in the away summary instead of flooding one-by-one.
    state
        .bus
        .notify(
            &owner_caller,
            nexus_contracts::NotifySendRequest {
                target: nexus_contracts::NotifyTarget::Name {
                    name: "worker".into(),
                },
                source: Some("board".into()),
                body: "automated reminder while away".into(),
                idempotency_key: None,
                quiet: true,
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Unaddressed messages and DM notifications must NOT create in_flight rows for the away agent.
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE recipient_session = ?1",
            libsql::params![worker_session.0.as_str()],
        )
        .await
        .unwrap();
    let pending_after_unaddressed = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert_eq!(
        pending_after_unaddressed, 0,
        "unaddressed thread posts must not enqueue in_flight rows for an away agent"
    );

    // Send a directly addressed DM to the away agent.
    let dm_resp = route_request(
        &state,
        Some(owner_caller),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(SendRequest {
                    to: SendTarget::Dm {
                        name: Some("worker".into()),
                        agent_id: None,
                    },
                    summary: None,
                    body: "direct question for worker".into(),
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
    assert!(
        dm_resp.error.is_none(),
        "DM send failed: {:?}",
        dm_resp.error
    );

    // Bring the stand-in agent back live and let the real EventLoop drain its inbox.
    let revived_input = Arc::new(StandInAgentInput {
        alive: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(worker_session.clone(), revived_input.clone());
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'online' WHERE session_id = ?1",
            libsql::params![worker_session.0.as_str()],
        )
        .await
        .unwrap();
    state
        .wake_session_loop_for_test(&worker_session, "default")
        .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while revived_input.received.lock().unwrap().is_empty()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let delivered = revived_input.received.lock().unwrap().join("\n---\n");
    assert!(
        delivered.contains("direct question for worker"),
        "returning agent must receive its directly addressed DM, got: {delivered}"
    );
    assert!(
        delivered.contains("While you were away:"),
        "returning agent must receive the one-line away summary, got: {delivered}"
    );
    assert!(
        delivered.contains("2 others in 1 channel") && delivered.contains("1 notice"),
        "away summary must report the 2 missed channel messages and 1 notice, got: {delivered}"
    );
    assert!(
        !delivered.contains("chatter one while away")
            && !delivered.contains("chatter two while away")
            && !delivered.contains("automated reminder while away"),
        "returning agent must not receive unaddressed channel messages or notices one by one, got: {delivered}"
    );
}

#[tokio::test]
async fn active_binding_to_live_session_is_live_even_when_checked_with_stale_session_id() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let stale_sid = SessionId("s_stale_offline".into());
    let live_sid = SessionId("s_live_revived".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: stale_sid.clone(),
            name: None,
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_stale".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'offline' WHERE session_id = ?1",
            libsql::params![stale_sid.0.as_str()],
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: live_sid.clone(),
            name: Some("revived".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_live".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO session_bindings (agent_id, active_session_id, status, updated_at) \
             VALUES ('a_revived', ?1, 'active', 1)",
            libsql::params![live_sid.0.as_str()],
        )
        .await
        .unwrap();

    assert_eq!(
        agent_away_status(&store, Some("a_revived"), &stale_sid)
            .await
            .unwrap(),
        AgentAwayStatus::Live,
        "Active binding pointing to a live session must classify as Live even when queried with stale session id"
    );
}

#[tokio::test]
async fn away_agent_wakes_for_wake_job_notify_and_delivery_failure_but_counts_quiet_job_and_quiet_notify(
) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);
    tokio::time::sleep(Duration::from_millis(60)).await;

    let owner_session = SessionId("s_owner_delivery".into());
    let worker_session = SessionId("s_worker_delivery".into());
    let worker_agent_id = "a_worker_delivery";
    let sessions = Sessions::new(&state.store);
    sessions
        .create(NewSession {
            session_id: owner_session.clone(),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_delivery".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    sessions
        .create(NewSession {
            session_id: worker_session.clone(),
            name: Some("worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_worker_delivery".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1, presence = 'offline' WHERE session_id = ?2",
            libsql::params![worker_agent_id, worker_session.0.as_str()],
        )
        .await
        .unwrap();
    assert_eq!(
        agent_away_status(&state.store, Some(worker_agent_id), &worker_session)
            .await
            .unwrap(),
        AgentAwayStatus::Away
    );

    let owner_caller = Caller {
        agent_id: None,
        session: owner_session,
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };

    let count_in_flight = || async {
        let mut rows = state
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM in_flight WHERE recipient_session = ?1",
                libsql::params![worker_session.0.as_str()],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };

    // 1. Job with delivery = "quiet": must NOT create an in_flight row and must count in summary.
    let quiet_job_meta = serde_json::json!({ "delivery": "quiet" })
        .as_object()
        .cloned();
    let resp = route_request(
        &state,
        Some(owner_caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(SendRequest {
                    to: SendTarget::Dm {
                        name: Some("worker".into()),
                        agent_id: None,
                    },
                    summary: Some("Reminder: quiet-job".into()),
                    body: "quiet scheduled reminder".into(),
                    mention: Vec::new(),
                    metadata: quiet_job_meta,
                    idempotency_key: None,
                    auto_reply: false,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "quiet job send failed: {:?}",
        resp.error
    );
    assert_eq!(
        count_in_flight().await,
        0,
        "quiet job must not enqueue in_flight for an away agent"
    );

    // 2. Quiet notify (nexus notify --quiet): must NOT create an in_flight row; counts as notice.
    state
        .bus
        .notify(
            &owner_caller,
            nexus_contracts::NotifySendRequest {
                target: nexus_contracts::NotifyTarget::Name {
                    name: "worker".into(),
                },
                source: Some("board".into()),
                body: "quiet ambient notice".into(),
                idempotency_key: None,
                quiet: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        count_in_flight().await,
        0,
        "quiet notify must not enqueue in_flight for an away agent"
    );

    // 3. Job with delivery = "wake": MUST enqueue in_flight and wake the away agent.
    let wake_job_meta = serde_json::json!({ "delivery": "wake" })
        .as_object()
        .cloned();
    let resp = route_request(
        &state,
        Some(owner_caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(SendRequest {
                    to: SendTarget::Dm {
                        name: Some("worker".into()),
                        agent_id: None,
                    },
                    summary: Some("Reminder: wake-job".into()),
                    body: "wake scheduled reminder".into(),
                    mention: Vec::new(),
                    metadata: wake_job_meta,
                    idempotency_key: None,
                    auto_reply: false,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "wake job send failed: {:?}",
        resp.error
    );
    assert_eq!(
        count_in_flight().await,
        1,
        "wake job must enqueue in_flight for an away agent"
    );

    // 4. Explicit notify without --quiet: MUST enqueue in_flight and wake the away agent.
    state
        .bus
        .notify(
            &owner_caller,
            nexus_contracts::NotifySendRequest {
                target: nexus_contracts::NotifyTarget::Name {
                    name: "worker".into(),
                },
                source: Some("ops".into()),
                body: "wake notify message".into(),
                idempotency_key: None,
                quiet: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        count_in_flight().await,
        2,
        "non-quiet notify must enqueue in_flight for an away agent"
    );

    // 5. Failed delivery notice of the agent's own message: MUST enqueue in_flight (not noise).
    state
        .bus
        .notify(
            &owner_caller,
            nexus_contracts::NotifySendRequest {
                target: nexus_contracts::NotifyTarget::Name {
                    name: "worker".into(),
                },
                source: Some(nexus_store::peer_caller::PEER_DELIVERY_FAILURE_SOURCE.into()),
                body: "Delivery failed for your message m_123".into(),
                idempotency_key: None,
                quiet: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        count_in_flight().await,
        3,
        "failed delivery notice must enqueue in_flight for an away agent"
    );

    // Verify the away summary recorded the quiet job + quiet notify, and NOT the 3 direct wakes.
    let summary = nexus_store::repos::DaemonState::new(&state.store)
        .take_away_summary(&worker_session.0, nexus_common::now())
        .await
        .unwrap();
    assert_eq!(
        summary.other_channel_messages, 1,
        "quiet job counted in other_channel_messages"
    );
    assert_eq!(summary.notices, 1, "quiet notify counted in notices");
    assert_eq!(
        summary.direct_items.len(),
        3,
        "wake job + non-quiet notify + delivery failure recorded as direct items"
    );
}

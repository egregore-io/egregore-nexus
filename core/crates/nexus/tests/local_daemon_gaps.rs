//! Integration tests for local daemon IPC gaps replacing Gateway-only endpoints:
//! - `permissions.autoApprove.get` / `permissions.autoApprove.set` (and agent refusal on `metadata.set`)
//! - `agent.activity` (5m / 1h / 4h buckets across thread and DM messages)
//! - `notification.feed` / `notification.mark_read`
//! - delegated `system:full_operator` authority on `owner.profile.get`/`update` and `mcp_hub.*`

use std::sync::Arc;

use nexus::daemon::daemon_ipc;
use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::enums::Scope;
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::{
    AgentId, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, MessageId,
    ProjectId, SessionId, ThreadId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{Agents, Messages, NewAgent, NewSession, Sessions, Threads};
use nexus_store::Store;
use serde_json::{json, Value};

const TEST_TOKEN: &str = "tok-local-gaps";
const TEST_BOOT_ID: &str = "boot-local-gaps";

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn delegated_system_caller(agent_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("lens-system".into()),
        project: "default".into(),
        session_id: Some("s_lens_sys".into()),
        agent_id: Some(agent_id.into()),
        runtime_id: Some("s_lens_sys".into()),
        client_key: None,
        kind: Kind::System,
        locality: Locality::Local,
        access: Some("system:full_operator".into()),
        principal_id: None,
        tier: Tier::System,
        device_authority: None,
    }
}

fn agent_ipc_caller(agent_id: &str, name: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(format!("s_{agent_id}")),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(format!("s_{agent_id}")),
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

async fn call_query(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> nexus_contracts::DaemonIpcResponse {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_TOKEN.into(),
        request_id: format!("req-{method}"),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    daemon_ipc::handle_request(state, TEST_TOKEN, req).await
}

async fn setup_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg).with_nexus_home(dir.path().to_string_lossy());
    (dir, state)
}

async fn seed_agent(store: &Store, agent_id: &str, name: &str) {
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
            session_id: SessionId(format!("s_{agent_id}")),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn auto_approve_get_and_set_enforce_operator_authority() {
    let (_dir, state) = setup_state().await;
    seed_agent(&state.store, "a_worker", "worker").await;

    // Default is true with explicit=null.
    let get_default = call_query(
        &state,
        Some(local_operator_caller()),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_worker" }),
    )
    .await;
    assert!(get_default.error.is_none(), "{:?}", get_default.error);
    let val = get_default.result.unwrap();
    assert_eq!(val["autoApprove"], true);
    assert_eq!(val["enabled"], true);
    assert!(val["explicit"].is_null());
    assert_eq!(val["defaultValue"], true);

    // Agent caller is refused on permissions.autoApprove.get.
    let denied_get = call_query(
        &state,
        Some(agent_ipc_caller("a_worker", "worker")),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_worker" }),
    )
    .await;
    assert!(denied_get.error.is_some());

    // Agent caller cannot self-toggle autoApprovePermissions via metadata.set.
    let agent_core = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let denied_meta = state
        .identity_admin
        .set_entity_metadata(
            &agent_core,
            nexus_contracts::MetadataSetRequest {
                entity: nexus_contracts::MetadataEntityKind::Agent,
                id: "a_worker".into(),
                id_kind: None,
                metadata: json!({ "autoApprovePermissions": false }),
                expected_revision: None,
                replace: Some(false),
            },
        )
        .await;
    assert!(
        denied_meta.is_err(),
        "agent must not modify autoApprovePermissions via metadata.set"
    );

    // Operator (including delegated system caller) can toggle it via local_gaps helper.
    let op_core = Caller {
        agent_id: Some(AgentId("a_lens_sys".into())),
        session: SessionId("s_lens_sys".into()),
        name: "lens-system".into(),
        project: "default".into(),
        tier: Tier::System,
        locality: Locality::Local,
        access: Some("system:full_operator".into()),
        principal_id: None,
    };
    let updated = nexus::daemon::local_gaps::handle_auto_approve_set(
        &state,
        &op_core,
        &json!({ "agentId": "a_worker", "autoApprove": false }),
    )
    .await
    .expect("delegated operator can disable autoApprove");
    assert_eq!(updated["ok"], true);
    assert_eq!(updated["autoApprove"], false);

    // Subsequent read reflects false with explicit=false.
    let get_after = call_query(
        &state,
        Some(delegated_system_caller("a_lens_sys")),
        "permissions.autoApprove.get",
        json!({ "agentId": "worker" }),
    )
    .await;
    assert!(get_after.error.is_none(), "{:?}", get_after.error);
    let val_after = get_after.result.unwrap();
    assert_eq!(val_after["agentId"], "a_worker");
    assert_eq!(val_after["autoApprove"], false);
    assert_eq!(val_after["explicit"], false);

    // Unknown agent returns NOT_FOUND.
    let missing = call_query(
        &state,
        Some(local_operator_caller()),
        "permissions.autoApprove.get",
        json!({ "agentId": "a_missing" }),
    )
    .await;
    assert_eq!(
        missing.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::NOT_FOUND)
    );
}

#[tokio::test]
async fn agent_activity_buckets_sent_thread_and_dm_messages_only() {
    let (_dir, state) = setup_state().await;
    seed_agent(&state.store, "a_alpha", "alpha").await;
    seed_agent(&state.store, "a_beta", "beta").await;
    let thread_id = ThreadId("t_work".into());
    Threads::new(&state.store)
        .create(&thread_id, "work", "default", "alpha")
        .await
        .unwrap();

    let end_ms = 1_700_000_000_000i64;
    let hour = 3_600_000i64;
    let msgs = Messages::new(&state.store);
    // 1 thread message from alpha in the latest bucket
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_thread".into()),
            from: "alpha".into(),
            scope: Scope::Thread,
            thread: Some(thread_id),
            topic: None,
            summary: None,
            body: "thread update".into(),
            provenance: Provenance {
                from: "alpha".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: Some("work".into()),
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - 1_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_alpha"),
        None,
    )
    .await
    .unwrap();
    // 1 DM from alpha in an earlier bucket
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_dm".into()),
            from: "alpha".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            body: "dm hello".into(),
            provenance: Provenance {
                from: "alpha".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - hour - 1_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_alpha"),
        Some("a_beta"),
    )
    .await
    .unwrap();
    // 1 DM RECEIVED by alpha (from beta) — must NOT count for alpha.
    msgs.insert_with_agents(
        &Message {
            id: MessageId("m_act_recv".into()),
            from: "beta".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            body: "incoming".into(),
            provenance: Provenance {
                from: "beta".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: end_ms - 2_000,
            auto_reply: false,
            relay: None,
        },
        Some("a_beta"),
        Some("a_alpha"),
    )
    .await
    .unwrap();

    // Unauthenticated call is rejected.
    let unauth = call_query(
        &state,
        None,
        "agent.activity",
        json!({ "agentId": "a_alpha" }),
    )
    .await;
    assert!(unauth.error.is_some());

    // Invalid bucket rejected.
    let bad = call_query(
        &state,
        Some(local_operator_caller()),
        "agent.activity",
        json!({ "agentId": "a_alpha", "bucket": "7m" }),
    )
    .await;
    assert_eq!(
        bad.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::INVALID_PARAMS)
    );

    let ok = call_query(
        &state,
        Some(local_operator_caller()),
        "agent.activity",
        json!({ "agentId": "alpha", "bucket": "1h", "buckets": 4, "nowMs": end_ms }),
    )
    .await;
    assert!(ok.error.is_none(), "{:?}", ok.error);
    let body = ok.result.unwrap();
    assert_eq!(body["agentId"], "a_alpha");
    assert_eq!(body["bucket"], "1h");
    let points = body["points"].as_array().unwrap();
    assert_eq!(points.len(), 4);
    assert_eq!(points[0]["count"], 0);
    assert_eq!(points[1]["count"], 0);
    assert_eq!(points[2]["count"], 1);
    assert_eq!(points[3]["count"], 1);
}

#[tokio::test]
async fn notification_feed_and_mark_read_match_shape_and_preserve_earliest_read_at() {
    let (_dir, state) = setup_state().await;
    seed_agent(&state.store, "a_target", "target").await;

    // Missing gateway_notifications table returns empty feed cleanly.
    let empty = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({}),
    )
    .await;
    assert!(empty.error.is_none(), "{:?}", empty.error);
    let empty_val = empty.result.unwrap();
    assert_eq!(empty_val["items"], json!([]));
    assert_eq!(empty_val["counts"]["unread"], 0);

    // Seed gateway_notifications and one failed delivery obligation.
    state
        .store
        .conn
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS gateway_notifications (
                notification_id TEXT PRIMARY KEY,
                message_id TEXT,
                source TEXT,
                target_json TEXT,
                summary TEXT,
                body TEXT,
                created_at INTEGER
            );",
        )
        .await
        .unwrap();
    let t0 = now();
    state
        .store
        .conn
        .execute(
            "INSERT INTO gateway_notifications \
             (notification_id, message_id, source, target_json, summary, body, created_at) \
             VALUES ('n_1', 'm_n1', 'build', '{\"agentId\":\"a_target\"}', 'Build done', 'ok', ?1)",
            libsql::params![t0],
        )
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO delivery_obligations \
             (message_id, recipient_agent_id, recipient_runtime_id, payload_json, dedupe_key, state, attempt, created_at, updated_at) \
             VALUES ('m_fail_1', 'a_target', 's_a_target', '{}', 'dk_1', 'error', 1, ?1, ?2)",
            libsql::params![t0 - 500, t0 + 500],
        )
        .await
        .unwrap();

    // Agent caller is refused.
    let denied = call_query(
        &state,
        Some(agent_ipc_caller("a_target", "target")),
        "notification.feed",
        json!({}),
    )
    .await;
    assert!(denied.error.is_some());

    // Unfiltered feed has both items, counts unread=2, needsAttention=2.
    let feed = call_query(
        &state,
        Some(delegated_system_caller("a_lens_sys")),
        "notification.feed",
        json!({ "kind": "notification" }),
    )
    .await;
    assert!(feed.error.is_none(), "{:?}", feed.error);
    let feed_val = feed.result.unwrap();
    assert_eq!(feed_val["items"].as_array().unwrap().len(), 1);
    assert_eq!(feed_val["items"][0]["id"], "n_1");
    assert_eq!(feed_val["items"][0]["agentName"], "target");
    assert_eq!(feed_val["counts"]["unread"], 2);
    assert_eq!(feed_val["counts"]["needsAttention"], 2);
    assert_eq!(feed_val["counts"]["byKind"]["notification"], 1);
    assert_eq!(feed_val["counts"]["byKind"]["delivery_failure"], 1);

    // Mark n_1 read twice; earliest read_at must stay stable.
    let op_core = Caller {
        agent_id: Some(AgentId("a_lens_sys".into())),
        session: SessionId("s_lens_sys".into()),
        name: "lens-system".into(),
        project: "default".into(),
        tier: Tier::System,
        locality: Locality::Local,
        access: Some("system:full_operator".into()),
        principal_id: None,
    };
    let m1 = nexus::daemon::local_gaps::handle_notification_mark_read(
        &state,
        &op_core,
        &json!({ "ids": ["n_1", "n_1", "  "] }),
    )
    .await
    .expect("mark read succeeds");
    assert_eq!(m1["ok"], true);
    assert_eq!(m1["markedIds"], json!(["n_1"]));
    let first_read_at = m1["readAt"].as_i64().unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let _m2 = nexus::daemon::local_gaps::handle_notification_mark_read(
        &state,
        &op_core,
        &json!({ "ids": ["n_1"] }),
    )
    .await
    .expect("repeat mark read succeeds");

    let after = call_query(
        &state,
        Some(local_operator_caller()),
        "notification.feed",
        json!({ "kind": "notification" }),
    )
    .await;
    assert!(after.error.is_none(), "{:?}", after.error);
    let after_val = after.result.unwrap();
    assert_eq!(after_val["items"][0]["seen"], true);
    assert_eq!(after_val["items"][0]["readAt"], first_read_at);
    // Remaining delivery failure stays unread & needsAttention.
    assert_eq!(after_val["counts"]["unread"], 1);
    assert_eq!(after_val["counts"]["needsAttention"], 1);
}

#[tokio::test]
async fn delegated_system_caller_allowed_on_owner_profile_and_agents_refused() {
    let (_dir, state) = setup_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "h_owner".into(),
            project: "default".into(),
            name: Some("Owner".into()),
            default_harness: None,
            role: Some("human".into()),
            tier: Some("admin".into()),
            owner: None,
        })
        .await
        .unwrap();

    let delegated_core = Caller {
        agent_id: Some(AgentId("a_lens_sys".into())),
        session: SessionId("s_lens_sys".into()),
        name: "lens-system".into(),
        project: "default".into(),
        tier: Tier::System,
        locality: Locality::Local,
        access: Some("system:full_operator".into()),
        principal_id: None,
    };
    let agent_core = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    let ok_get = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.get".into(),
            params: Some(json!({})),
        },
        None,
    )
    .await;
    assert!(
        ok_get.error.is_none(),
        "delegated system caller must read owner profile: {:?}",
        ok_get.error
    );
    assert_eq!(ok_get.result.unwrap()["ownerId"], "h_owner");

    let denied_get = nexus::daemon::routing::route_request(
        &state,
        Some(agent_core),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.get".into(),
            params: Some(json!({})),
        },
        None,
    )
    .await;
    assert!(
        denied_get.error.is_some(),
        "agent must not read owner profile"
    );

    let ok_upd = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "owner.profile.update".into(),
            params: Some(json!({ "email": "owner@example.test", "shareEmailWithPeers": false })),
        },
        None,
    )
    .await;
    assert!(
        ok_upd.error.is_none(),
        "delegated system caller must update owner profile: {:?}",
        ok_upd.error
    );

    // Delegated system caller passes mcp_hub.list operator check (reaches plugin dispatch rather than FORBIDDEN);
    // regular agents are rejected with FORBIDDEN.
    let del_mcp = nexus::daemon::routing::route_request(
        &state,
        Some(delegated_core),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "mcp_hub.list".into(),
            params: Some(json!({})),
        },
        None,
    )
    .await;
    assert_ne!(
        del_mcp.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "delegated system caller must pass mcp_hub.list operator check: {:?}",
        del_mcp.error
    );
    let regular_agent = Caller {
        agent_id: Some(AgentId("a_worker".into())),
        session: SessionId("s_a_worker".into()),
        name: "worker".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let denied_mcp = nexus::daemon::routing::route_request(
        &state,
        Some(regular_agent),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "mcp_hub.list".into(),
            params: Some(json!({})),
        },
        None,
    )
    .await;
    assert_eq!(
        denied_mcp.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::FORBIDDEN),
        "regular agent must be refused on mcp_hub.list: {:?}",
        denied_mcp.error
    );
    let _ = TEST_BOOT_ID;
}

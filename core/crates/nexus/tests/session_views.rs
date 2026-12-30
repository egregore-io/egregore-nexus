//! Integration tests for `agents.roster`, `session.history`, and `session.history.block`.

use std::sync::Arc;

use nexus::daemon::agent_session_materializer::{
    abort_open_turns_for_offline_sessions, materialize_agent_update,
};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ids::SessionId;
use nexus_contracts::{AgentUpdateKind, Caller, Request, Tier, JSONRPC_VERSION};
use nexus_store::repos::{
    AgentSessionMessages, NewAgentSessionMessage, StreamEvents,
};
use nexus_store::Store;
use serde_json::{json, Value};

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn migrated() -> Arc<Store> {
    let store = Store::open(":memory:").await.expect("open store");
    store.migrate().await.expect("migrate store");
    Arc::new(store)
}

async fn call_rpc(state: &AppState, method: &str, params: Value) -> Value {
    let resp = route_request(
        state,
        Some(operator_caller()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: method.to_string(),
            params: Some(params),
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "rpc {method} failed: {:?}",
        resp.error
    );
    resp.result.expect("rpc result")
}

#[tokio::test]
async fn agents_roster_includes_online_and_offline_agents_with_live_position() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at, metadata_json, metadata_revision) \
             VALUES ('a_online', 'default', 'alpha', 'claude', 'agent', 1000, '{\"avatar\":\"https://example.invalid/a.png\"}', 1), \
                    ('a_offline', 'default', 'beta', 'codex', 'agent', 900, '{\"defaultMode\":\"headless\"}', 1)",
            (),
        )
        .await
        .unwrap();
    let now_ms = nexus_common::now();
    store
        .conn
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat) \
             VALUES ('s_online', 'a_online', 'claude', 'acp', 'online', 1, ?1, ?1), \
                    ('s_offline', 'a_offline', 'codex', 'acp', 'offline', 0, 800, 950)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, current_work, last_heartbeat, created_at) \
             VALUES ('s_online', 'a_online', 'alpha', 'claude', 'agent', 'acp', 'default', 'online', 'working on tests', ?1, ?1), \
                    ('s_offline', 'a_offline', 'beta', 'codex', 'agent', 'acp', 'default', 'offline', NULL, 950, 800)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();

    // Advance live stream so livePosition.liveSeq > 0 and turnActive = true for alpha.
    state.core_events.publish_live_piece(
        Some("a_online".into()),
        "s_online",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(1_000_000_001),
        Some("st_1".into()),
        Some("turn_live_1".into()),
        Some(1),
        1600,
        json!({ "text": "hello" }),
    );

    let result = call_rpc(&state, "agents.roster", json!({})).await;
    assert_eq!(
        result["livePosition"]["bootId"].as_str(),
        Some(state.core_events.boot_id())
    );
    assert!(result["livePosition"]["liveSeq"].as_u64().unwrap() >= 1);

    let agents = result["agents"].as_array().expect("agents array");
    assert_eq!(agents.len(), 2);

    let alpha = agents
        .iter()
        .find(|a| a["agentId"] == "a_online")
        .expect("online agent");
    assert_eq!(alpha["sessionId"], "s_online", "alpha={alpha}");
    assert_eq!(alpha["mode"], "headless", "alpha={alpha}");
    assert_eq!(alpha["active"], true, "alpha={alpha}");
    assert_eq!(alpha["presence"], "busy", "alpha={alpha}");
    assert_eq!(alpha["turnActive"], true, "alpha={alpha}");
    assert_eq!(alpha["avatar"], "https://example.invalid/a.png");
    assert_eq!(alpha["currentWork"], "working on tests");

    let beta = agents
        .iter()
        .find(|a| a["agentId"] == "a_offline")
        .expect("offline agent");
    assert_eq!(beta["sessionId"], "s_offline");
    assert_eq!(beta["mode"], "headless");
    assert_eq!(beta["presence"], "offline");
    assert_eq!(beta["turnActive"], false);
}

#[tokio::test]
async fn step_seven_saved_before_step_six_keeps_contiguous_finished_below_six() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let sid = SessionId("s_ooo".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_ooo', 'a_ooo', 'ooo', 'claude', 'agent', 'acp', 'default', 1000)",
            (),
        )
        .await
        .unwrap();

    // Turn 1: step 5 finished, plus step 7 saved finished out-of-order.
    let repo = AgentSessionMessages::new(&store);
    repo.begin_or_get_open_turn(&sid, 1, 1000).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_ooo_1".into(),
        session_id: sid.0.clone(),
        turn_id: format!("turn_{}_1", sid.0),
        ordinal: 0,
        role: "assistant".into(),
        author: None,
        content_json: json!({
            "schema": 1,
            "blocks": [
                { "type": "text", "text": "step 5", "stepNumber": 1000000005u64, "stepId": "st_5" },
                { "type": "text", "text": "step 7", "stepNumber": 1000000007u64, "stepId": "st_7" },
                { "type": "text", "text": "helper step", "stepNumber": 1000000001u64, "stepId": "h_st_1", "helperId": "helper_a" }
            ]
        })
        .to_string(),
        status: "finalized".into(),
        first_stream_event_id: 1,
        last_stream_event_id: 2,
        created_at: 1000,
        updated_at: 1100,
        finalized_at: Some(1100),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 2, 1100, "finalized")
        .await
        .unwrap();

    // Step 6 is still running in the live stream (open turn).
    state.core_events.publish_live_piece(
        Some("a_ooo".into()),
        "s_ooo",
        None,
        None,
        Some("claude".into()),
        "tool_call",
        Some(1_000_000_006),
        Some("st_6".into()),
        Some("turn_open_6".into()),
        Some(3),
        1200,
        json!({ "id": "tc_6", "callId": "tc_6", "name": "shell", "status": "running" }),
    );

    let res = call_rpc(&state, "session.history", json!({ "sessionId": "s_ooo" })).await;
    assert_eq!(res["recordingSource"], "sqlite");
    // Step 7 is saved finished, but step 6 is still open -> contiguousFinishedStep MUST be 5, never 7!
    assert_eq!(res["contiguousFinishedStep"].as_u64(), Some(1_000_000_005));
    let blocks = res["turns"][0]["messages"][0]["blocks"].as_array().unwrap();
    assert_eq!(blocks[1]["stepNumber"].as_u64(), Some(1_000_000_007));
    assert_eq!(blocks[1]["stepId"], "st_7");
    assert_eq!(blocks[1]["finished"], true);
    assert_eq!(blocks[2]["helperId"], "helper_a");
    // Open turn carries step 6 so the client keeps it live until finished.
    let open_frames = res["openTurn"]["frames"].as_array().unwrap();
    assert_eq!(open_frames.len(), 1);
    assert_eq!(open_frames[0]["step"].as_u64(), Some(1_000_000_006));
}

#[tokio::test]
async fn reload_mid_tool_call_then_completion_replaces_by_call_and_step_id() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let sid = SessionId("s_tool".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_tool', 'a_tool', 'tooler', 'claude', 'agent', 'acp', 'default', 2000)",
            (),
        )
        .await
        .unwrap();

    let streams = StreamEvents::new(&store);
    let start_payload = json!({
        "callId": "tc_mid",
        "id": "tc_mid",
        "name": "bash",
        "status": "running",
        "stepNumber": 1000000010u64,
        "stepId": "st_tc_mid",
        "turnId": "turn_tc_1"
    });
    let tool_call_event = streams
        .append_at(&sid, "tool_call", &start_payload.to_string(), 2001)
        .await
        .unwrap();
    state.core_events.publish_live_piece(
        Some("a_tool".into()),
        "s_tool",
        None,
        None,
        Some("claude".into()),
        "tool_call",
        Some(1_000_000_010),
        Some("st_tc_mid".into()),
        Some("turn_tc_1".into()),
        Some(tool_call_event),
        2001,
        start_payload,
    );

    // Reload mid-tool-call: saved turns empty, openTurn has the running tool_call.
    let mid = call_rpc(&state, "session.history", json!({ "sessionId": "s_tool" })).await;
    assert_eq!(mid["turns"].as_array().unwrap().len(), 0);
    assert_eq!(mid["openTurn"]["frames"].as_array().unwrap().len(), 1);
    assert_eq!(
        mid["openTurn"]["frames"][0]["data"]["payload"]["callId"],
        "tc_mid",
        "openTurn={}",
        mid["openTurn"]
    );
    assert_eq!(mid["contiguousFinishedStep"], Value::Null);

    // Tool call completes with result, turn ends and materializes.
    let done_payload = json!({
        "callId": "tc_mid",
        "id": "tc_mid",
        "name": "bash",
        "status": "completed",
        "result": "tool-output-ok",
        "stepNumber": 1000000010u64,
        "stepId": "st_tc_mid",
        "turnId": "turn_tc_1"
    });
    streams
        .append_at(&sid, "tool_call", &done_payload.to_string(), 2002)
        .await
        .unwrap();
    let ev_end = streams
        .append_at(
            &sid,
            "turn_end",
            &json!({ "turnId": "turn_tc_1" }).to_string(),
            2003,
        )
        .await
        .unwrap();
    materialize_agent_update(&store, &sid, ev_end, AgentUpdateKind::TurnEnd, &json!({}))
        .await
        .unwrap();
    state.core_events.publish_turn_recorded(
        Some("a_tool".into()),
        "s_tool",
        None,
        Some(1_000_000_010),
        Some("st_tc_mid".into()),
        Some("turn_tc_1".into()),
        None,
        2004,
    );

    // Reload after completion: saved block has matching callId + stepId + finished=true + output!
    let after = call_rpc(&state, "session.history", json!({ "sessionId": "s_tool" })).await;
    assert_eq!(after["openTurn"], Value::Null);
    assert_eq!(after["contiguousFinishedStep"].as_u64(), Some(1_000_000_010));
    let blocks = after["turns"][0]["messages"][0]["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["callId"], "tc_mid");
    assert_eq!(blocks[0]["stepId"], "st_tc_mid");
    assert_eq!(blocks[0]["finished"], true);
    assert_eq!(blocks[0]["output"], "tool-output-ok");
}

#[tokio::test]
async fn daemon_restart_mid_answer_changes_boot_id_and_preserves_saved_history() {
    let store = migrated().await;
    let state1 = AppState::wire(store.clone(), &Config::default());
    let sid = SessionId("s_restart".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, created_at) \
             VALUES ('s_restart', 'a_restart', 'restarter', 'claude', 'agent', 'acp', 'default', 'offline', 3000)",
            (),
        )
        .await
        .unwrap();

    // Boot 1: streaming turn saved in SQLite while live stream is active.
    let repo = AgentSessionMessages::new(&store);
    repo.begin_or_get_open_turn(&sid, 1, 3000).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_restart_1".into(),
        session_id: sid.0.clone(),
        turn_id: format!("turn_{}_1", sid.0),
        ordinal: 0,
        role: "assistant".into(),
        author: None,
        content_json: json!({
            "schema": 1,
            "blocks": [{ "type": "text", "text": "partial answer before restart", "stepNumber": 1000000020u64, "stepId": "st_20" }]
        })
        .to_string(),
        status: "streaming".into(),
        first_stream_event_id: 1,
        last_stream_event_id: 1,
        created_at: 3000,
        updated_at: 3010,
        finalized_at: None,
    })
    .await
    .unwrap();

    let before = call_rpc(&state1, "session.history", json!({ "sessionId": "s_restart" })).await;
    let boot1 = before["livePosition"]["bootId"].as_str().unwrap().to_string();
    assert_eq!(before["turns"][0]["messages"][0]["blocks"][0]["finished"], false);

    // Simulate daemon restart: new AppState (new CoreEventHub bootId) + offline reconcile aborts open turn.
    let _ = abort_open_turns_for_offline_sessions(&store, 3100)
        .await
        .unwrap();
    let state2 = AppState::wire(store.clone(), &Config::default());
    let after = call_rpc(&state2, "session.history", json!({ "sessionId": "s_restart" })).await;
    let boot2 = after["livePosition"]["bootId"].as_str().unwrap().to_string();
    assert_ne!(boot1, boot2);
    assert_eq!(after["turns"][0]["status"], "aborted");
    assert_eq!(after["turns"][0]["messages"][0]["blocks"][0]["finished"], true);
    assert_eq!(
        after["turns"][0]["messages"][0]["blocks"][0]["text"],
        "partial answer before restart"
    );
}

#[tokio::test]
async fn legacy_chats_paginate_with_opaque_cursor_and_truncated_blocks_fetch_whole() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let sid = SessionId("s_legacy".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_legacy', 'a_legacy', 'legacy', 'claude', 'agent', 'acp', 'default', 4000)",
            (),
        )
        .await
        .unwrap();

    let big_text = "x".repeat(20 * 1024);
    let repo = AgentSessionMessages::new(&store);
    // Turn 1 (older, no stepNumber)
    repo.begin_or_get_open_turn(&sid, 1, 4000).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_leg_1".into(),
        session_id: sid.0.clone(),
        turn_id: format!("turn_{}_1", sid.0),
        ordinal: 0,
        role: "assistant".into(),
        author: None,
        content_json: json!({
            "schema": 1,
            "blocks": [{ "type": "text", "text": "older turn without step" }]
        })
        .to_string(),
        status: "finalized".into(),
        first_stream_event_id: 1,
        last_stream_event_id: 1,
        created_at: 4000,
        updated_at: 4010,
        finalized_at: Some(4010),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 1, 4010, "finalized")
        .await
        .unwrap();

    // Turn 2 (newer, oversized block, no stepNumber)
    repo.begin_or_get_open_turn(&sid, 2, 5000).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_leg_2".into(),
        session_id: sid.0.clone(),
        turn_id: format!("turn_{}_2", sid.0),
        ordinal: 0,
        role: "assistant".into(),
        author: None,
        content_json: json!({
            "schema": 1,
            "blocks": [{ "type": "text", "text": big_text }]
        })
        .to_string(),
        status: "finalized".into(),
        first_stream_event_id: 2,
        last_stream_event_id: 2,
        created_at: 5000,
        updated_at: 5010,
        finalized_at: Some(5010),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 2, 5010, "finalized")
        .await
        .unwrap();

    // Page 1 (limitTurns = 1): newest turn first, no invented stepNumber, truncated = true.
    let page1 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "s_legacy", "limitTurns": 1 }),
    )
    .await;
    assert_eq!(page1["hasMore"], true);
    let cursor = page1["nextBefore"].as_str().expect("opaque cursor");
    let block = &page1["turns"][0]["messages"][0]["blocks"][0];
    assert_eq!(block["stepNumber"], Value::Null);
    assert_eq!(block["stepId"], Value::Null);
    assert_eq!(block["truncated"], true);
    assert_eq!(block["fullBytes"].as_u64(), Some((20 * 1024) as u64));
    assert!(block["text"].as_str().unwrap().len() <= 16 * 1024);

    // Fetch whole block by blockId.
    let block_id = block["blockId"].as_str().unwrap();
    let whole = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "s_legacy", "blockId": block_id }),
    )
    .await;
    assert_eq!(whole["block"]["truncated"], false);
    assert_eq!(whole["block"]["text"].as_str().unwrap().len(), 20 * 1024);

    // Page 2 with opaque before cursor returns Turn 1 and hasMore = false.
    let page2 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "s_legacy", "limitTurns": 1, "before": cursor }),
    )
    .await;
    assert_eq!(page2["hasMore"], false);
    assert_eq!(page2["nextBefore"], Value::Null);
    assert_eq!(page2["turns"].as_array().unwrap().len(), 1);
    assert_eq!(
        page2["turns"][0]["messages"][0]["blocks"][0]["text"],
        "older turn without step"
    );
    assert_eq!(
        page2["turns"][0]["messages"][0]["blocks"][0]["stepNumber"],
        Value::Null
    );
}

#[tokio::test]
async fn roster_and_history_enforce_caller_authorization_and_cross_project_listing() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, role, tier, created_at, metadata_json, metadata_revision) \
             VALUES ('a_other', 'custom-proj', 'gamma', 'claude', 'builder', 'agent', 1000, '{\"jobRole\":\"backend\",\"computerName\":\"box-2\"}', 1), \
                    ('h_owner', 'default', 'Owner', NULL, 'owner', 'admin', 900, '{}', 1)",
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, created_at) \
             VALUES ('s_other', 'a_other', 'gamma', 'claude', 'agent', 'acp', 'custom-proj', 1000)",
            (),
        )
        .await
        .unwrap();

    // Operator (omitting project) sees both non-default project agent and human entry with metadata.
    let roster = call_rpc(&state, "agents.roster", json!({})).await;
    let agents = roster["agents"].as_array().unwrap();
    let gamma = agents.iter().find(|a| a["agentId"] == "a_other").expect("non-default agent");
    assert_eq!(gamma["kind"], "agent");
    assert_eq!(gamma["project"], "custom-proj");
    assert_eq!(gamma["role"], "builder");
    assert_eq!(gamma["tier"], "agent");
    assert_eq!(gamma["metadata"]["jobRole"], "backend");
    assert_eq!(gamma["computer"], "linked");
    assert_eq!(gamma["computerName"], "box-2");
    let owner_entry = agents.iter().find(|a| a["agentId"] == "h_owner").expect("human entry");
    assert_eq!(owner_entry["kind"], "human");

    // Non-admin agent caller is refused on agents.roster, another agent's session.history, and session.history.block.
    let agent_caller = Caller {
        agent_id: Some(nexus_contracts::AgentId("a_intruder".into())),
        session: SessionId("s_intruder".into()),
        name: "intruder".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    for (method, params) in [
        ("agents.roster", json!({})),
        ("session.history", json!({ "sessionId": "s_other" })),
        (
            "session.history.block",
            json!({ "sessionId": "s_other", "blockId": "msg_1:0" }),
        ),
    ] {
        let resp = route_request(
            &state,
            Some(agent_caller.clone()),
            Request {
                jsonrpc: JSONRPC_VERSION.to_string(),
                id: None,
                method: method.to_string(),
                params: Some(params),
            },
        )
        .await;
        let err = resp.error.expect("non-admin caller must be refused");
        assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN, "method={method}");
    }
}

#[tokio::test]
async fn daemon_store_split_keeps_materialized_turns_and_serves_session_history_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let transport_db = dir.path().join("transport.db");
    let sid = SessionId("s_split".into());

    {
        let ds = nexus_store::DaemonStore::open_with_transport(
            nexus_db.to_str().unwrap(),
            transport_db.to_str().unwrap(),
        )
        .await
        .expect("open split daemon store");
        let store = Arc::new(ds.compatibility_store());
        let state = AppState::wire(store.clone(), &Config::default());
        state
            .wait_for_runtime_identity_ready()
            .await
            .expect("runtime identity ready");

        let streams = StreamEvents::new(&store);
        streams
            .append_at(
                &sid,
                "text",
                &json!({ "text": "hello from split store", "stepNumber": 1000000001u64, "stepId": "st_split_1" }).to_string(),
                5001,
            )
            .await
            .unwrap();
        let ev_end = streams
            .append_at(&sid, "turn_end", &json!({}).to_string(), 5002)
            .await
            .unwrap();
        materialize_agent_update(&store, &sid, ev_end, AgentUpdateKind::TurnEnd, &json!({}))
            .await
            .expect("materialize into split transport.db");

        let page = call_rpc(&state, "session.history", json!({ "sessionId": "s_split" })).await;
        assert_eq!(page["turns"].as_array().unwrap().len(), 1);
        assert_eq!(
            page["turns"][0]["messages"][0]["blocks"][0]["text"],
            "hello from split store"
        );
    }

    // Reopen the file-backed DaemonStore to prove pruning never drops agent_session_turns.
    let ds2 = nexus_store::DaemonStore::open_with_transport(
        nexus_db.to_str().unwrap(),
        transport_db.to_str().unwrap(),
    )
    .await
    .expect("reopen split daemon store");
    let store2 = Arc::new(ds2.compatibility_store());
    let state2 = AppState::wire(store2, &Config::default());
    let page2 = call_rpc(&state2, "session.history", json!({ "sessionId": "s_split" })).await;
    assert_eq!(page2["turns"].as_array().unwrap().len(), 1);
    assert_eq!(
        page2["turns"][0]["messages"][0]["blocks"][0]["text"],
        "hello from split store"
    );
}

#[tokio::test]
async fn replacement_model_report_without_valid_model_clears_snapshot_and_matches_roster() {
    use nexus::daemon::core_events::{CoreEventFilter, SubscriberDelivery, EVENT_LIVE_AGENT_STATUS};
    use nexus_contracts::{EventSink, Presence, WsEvent};
    use std::collections::HashSet;

    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let now_ms = nexus_common::now();
    let observed_report = json!({
        "backend": "claude",
        "observerActive": true,
        "reportRevision": 1,
        "configured": {
            "status": "observed",
            "capability": "supported",
            "observation": {
                "modelId": "model-alpha",
                "source": "native-config",
                "observedAt": now_ms
            }
        },
        "turnSelected": {
            "status": "unknown",
            "capability": "supported",
            "reason": "awaitingNativeMetadata"
        },
        "responseReported": {
            "status": "observed",
            "capability": "supported",
            "observation": {
                "modelId": "model-alpha",
                "source": "native-response",
                "observedAt": now_ms
            }
        }
    });
    let unknown_invalid_report = json!({
        "backend": "claude",
        "observerActive": true,
        "reportRevision": 2,
        "configured": {
            "status": "unknown",
            "capability": "supported",
            "reason": "observerReplaced"
        },
        "turnSelected": {
            "status": "unknown",
            "capability": "supported",
            "reason": "awaitingNativeMetadata"
        },
        "responseReported": {
            "status": "invalid",
            "capability": "supported",
            "reason": "malformedNativeMetadata"
        }
    });

    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at) \
             VALUES ('a_model', 'default', 'worker', 'claude', 'agent', ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO agent_runtimes \
             (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat, \
              model_observer_token, model_observer_sequence, model_report_revision, model_report_json) \
             VALUES ('s_model', 'a_model', 'claude', 'acp', 'online', 1, ?1, ?1, 'obs_tok_1', 1, 1, ?2)",
            libsql::params![now_ms, observed_report.to_string()],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions \
             (session_id, agent_id, name, agent, kind, transport, project, presence, last_heartbeat, created_at) \
             VALUES ('s_model', 'a_model', 'worker', 'claude', 'agent', 'acp', 'default', 'online', ?1, ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();

    let status_filter = || CoreEventFilter {
        events: HashSet::from([EVENT_LIVE_AGENT_STATUS.to_string()]),
        sessions: None,
        agents: None,
    };

    // Initial projection with observed model-alpha.
    state
        .ws
        .emit(WsEvent::AgentSpawned {
            session_id: SessionId("s_model".into()),
            name: Some("worker".into()),
            agent_id: Some("a_model".into()),
        })
        .await;

    let roster_initial = call_rpc(&state, "agents.roster", json!({})).await;
    let roster_agent_initial = roster_initial["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("roster agent");
    let (_, snap_initial) = state.core_events.subscribe(status_filter());
    let snap_initial_json = snap_initial.to_wire_json();
    let snap_agent_initial = snap_initial_json["data"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("snapshot agent");
    assert_eq!(roster_agent_initial["model"], "model-alpha");
    assert_eq!(roster_agent_initial["runningModel"], "model-alpha");
    assert_eq!(snap_agent_initial["model"], "model-alpha");
    assert_eq!(snap_agent_initial["runningModel"], "model-alpha");
    assert_eq!(
        snap_agent_initial["modelReport"]["reportRevision"],
        roster_agent_initial["modelReport"]["reportRevision"]
    );

    // Presence-only updates (both AgentStatus and runtime presence-only update) MUST keep model-alpha.
    state
        .ws
        .emit(WsEvent::AgentStatus {
            session_id: SessionId("s_model".into()),
            presence: Presence::Busy,
            paused: false,
        })
        .await;
    state.core_events.publish_runtime_update(
        Some("a_model".into()),
        "s_model",
        json!({ "presence": "online", "turnActive": false }),
        now_ms + 1,
    );
    let (_, snap_after_presence) = state.core_events.subscribe(status_filter());
    let snap_after_presence_json = snap_after_presence.to_wire_json();
    let snap_agent_presence = snap_after_presence_json["data"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("snapshot agent after presence update");
    assert_eq!(snap_agent_presence["model"], "model-alpha");
    assert_eq!(snap_agent_presence["runningModel"], "model-alpha");
    assert_eq!(snap_agent_presence["modelReport"]["reportRevision"], 1);

    // Subscribe live before replacing the report with all unknown/invalid slots.
    let (live_sub, _) = state.core_events.subscribe(status_filter());

    store
        .conn
        .execute(
            "UPDATE agent_runtimes SET model_report_revision = 2, model_report_json = ?1 \
             WHERE runtime_id = 's_model'",
            libsql::params![unknown_invalid_report.to_string()],
        )
        .await
        .unwrap();
    state
        .ws
        .emit(WsEvent::AgentSpawned {
            session_id: SessionId("s_model".into()),
            name: Some("worker".into()),
            agent_id: Some("a_model".into()),
        })
        .await;

    let live_frame = match live_sub.next().await {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected live frame, got {other:?}"),
    };
    assert_eq!(live_frame.data["modelReport"]["reportRevision"], 2);
    assert_eq!(
        live_frame.data.get("model"),
        Some(&Value::Null),
        "live replacement update must clear model explicitly: {}",
        live_frame.data
    );
    assert_eq!(
        live_frame.data.get("runningModel"),
        Some(&Value::Null),
        "live replacement update must clear runningModel explicitly: {}",
        live_frame.data
    );

    // Reconnect snapshot and agents.roster MUST agree: no stale model-alpha alongside rev 2 report.
    let roster_after = call_rpc(&state, "agents.roster", json!({})).await;
    let roster_agent_after = roster_after["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("roster agent after replacement");
    let (_, snap_after) = state.core_events.subscribe(status_filter());
    let snap_after_json = snap_after.to_wire_json();
    let snap_agent_after = snap_after_json["data"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("snapshot agent after replacement");

    assert_eq!(roster_agent_after["model"], Value::Null);
    assert_eq!(roster_agent_after["runningModel"], Value::Null);
    assert_eq!(roster_agent_after["effort"], Value::Null);
    assert_eq!(roster_agent_after["runningEffort"], Value::Null);
    assert_eq!(roster_agent_after["modelReport"]["reportRevision"], 2);

    assert_eq!(
        snap_agent_after["model"], roster_agent_after["model"],
        "snapshot must not carry stale model alongside replacement report: snap={snap_agent_after}"
    );
    assert_eq!(
        snap_agent_after["runningModel"], roster_agent_after["runningModel"],
        "snapshot must not carry stale runningModel alongside replacement report: snap={snap_agent_after}"
    );
    assert_eq!(snap_agent_after["effort"], roster_agent_after["effort"]);
    assert_eq!(
        snap_agent_after["runningEffort"],
        roster_agent_after["runningEffort"]
    );
    assert_eq!(
        snap_agent_after["modelReport"],
        roster_agent_after["modelReport"]
    );

    // Subsequent presence-only update must keep model cleared (never resurrect model-alpha).
    state
        .ws
        .emit(WsEvent::AgentStatus {
            session_id: SessionId("s_model".into()),
            presence: Presence::Busy,
            paused: false,
        })
        .await;
    let (_, snap_post_presence) = state.core_events.subscribe(status_filter());
    let snap_post_presence_json = snap_post_presence.to_wire_json();
    let snap_agent_post = snap_post_presence_json["data"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("snapshot agent after post-replacement presence");
    assert_eq!(snap_agent_post["model"], Value::Null);
    assert_eq!(snap_agent_post["runningModel"], Value::Null);
    assert_eq!(snap_agent_post["modelReport"]["reportRevision"], 2);

    // Direct publish_runtime_update with a replacement modelReport (even if model keys are omitted)
    // must also clear any previously cached model.
    state.core_events.publish_runtime_update(
        Some("a_model".into()),
        "s_model",
        json!({
            "modelReport": observed_report,
            "model": "model-alpha",
            "runningModel": "model-alpha",
            "effort": "high",
            "runningEffort": "high"
        }),
        now_ms + 2,
    );
    state.core_events.publish_runtime_update(
        Some("a_model".into()),
        "s_model",
        json!({ "modelReport": unknown_invalid_report }),
        now_ms + 3,
    );
    let (_, snap_direct) = state.core_events.subscribe(status_filter());
    let snap_direct_json = snap_direct.to_wire_json();
    let snap_agent_direct = snap_direct_json["data"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_model")
        .expect("snapshot agent after direct replacement report");
    assert_eq!(snap_agent_direct["model"], Value::Null);
    assert_eq!(snap_agent_direct["runningModel"], Value::Null);
    assert_eq!(snap_agent_direct["effort"], Value::Null);
    assert_eq!(snap_agent_direct["runningEffort"], Value::Null);
    assert_eq!(snap_agent_direct["modelReport"]["reportRevision"], 2);
}

#[tokio::test]
async fn recording_state_reports_not_recording_when_gateway_hook_absent() {
    let store = migrated().await;
    let state = AppState::wire(store.clone(), &Config::default());
    let now_ms = nexus_common::now();

    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at) \
             VALUES ('a_rec_state', 'default', 'worker', 'claude', 'agent', ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO agent_runtimes \
             (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat) \
             VALUES ('s_rec_state', 'a_rec_state', 'claude', 'acp', 'online', 1, ?1, ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions \
             (session_id, agent_id, name, agent, kind, transport, project, presence, last_heartbeat, created_at) \
             VALUES ('s_rec_state', 'a_rec_state', 'worker', 'claude', 'agent', 'acp', 'default', 'online', ?1, ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();

    // Without an attached Gateway agent-hook owner and without direct proxy recording, BOTH
    // agents.roster and session.history truthfully report not recording.
    let roster = call_rpc(&state, "agents.roster", json!({})).await;
    let agent = roster["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["sessionId"] == "s_rec_state")
        .expect("roster agent");
    assert_eq!(agent["recordingState"]["recording"], false);
    assert_eq!(agent["recordingState"]["mode"], "none");
    assert_eq!(
        agent["recordingState"]["message"],
        "This chat is not being recorded"
    );

    let history = call_rpc(&state, "session.history", json!({ "sessionId": "s_rec_state" })).await;
    assert_eq!(history["recordingState"]["recording"], false);
    assert_eq!(history["recordingState"]["mode"], "none");
    assert_eq!(
        history["recordingState"]["message"],
        "This chat is not being recorded"
    );
}

async fn plain_restart(program: &str) {
    use nexus_contracts::{EventSink, WsEvent};
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_str().unwrap();
    let path = dir.path().join("nexus.db");
    let settings = dir.path().join("nexus.toml");
    let sid = SessionId(format!("s_{program}"));
    let update = |kind, data| WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind,
        data,
    };
    let open = || async {
        let db = nexus_store::DaemonStore::open(path.to_str().unwrap())
            .await
            .unwrap();
        AppState::wire(Arc::new(db.compatibility_store()), &Config::default()).with_nexus_home(home)
    };
    let aid = format!("a_{program}");
    let params = json!({"sessionId":sid.0,"agentId":aid});
    let turn;
    {
        let state = open().await;
        use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "default".into(),
                name: Some(format!("plain-{program}")),
                default_harness: Some(program.into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&state.store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: aid.clone(),
                harness: program.into(),
                cwd: None,
                transport: None,
                presence: Some("busy".into()),
                active: true,
            })
            .await
            .unwrap();
        state
            .ws
            .emit(update(
                AgentUpdateKind::UserInput,
                json!({"text":"question","program":program,"clientMessageId":"cm_q"}),
            ))
            .await;
        state
            .ws
            .emit(update(
                AgentUpdateKind::Text,
                json!({"text":"before ","program":program,"itemId":"answer"}),
            ))
            .await;
        let opening = call_rpc(&state, "session.history", params.clone()).await;
        assert_eq!(opening["recordingSourceVersion"], 1);
        assert_eq!(opening["recordingSource"], "sqlite");
        assert_eq!(opening["turns"], json!([]));
        assert!(opening["openTurn"].is_object());
        let mut rows = state
            .store
            .identity_conn()
            .query(
                "SELECT turn_id FROM chat_turn_owners WHERE owner='sqlite'",
                (),
            )
            .await
            .unwrap();
        turn = rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap();
    }
    std::fs::write(&settings, "[recording]\nenabled=true\n").unwrap();
    std::fs::create_dir_all(dir.path().join("runtime/recording-worker/bin")).unwrap();
    let worker = dir.path().join("runtime/recording-worker/bin/python");
    std::fs::write(&worker, "").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    {
        let state = open().await;
        state
            .ws
            .emit(update(
                AgentUpdateKind::Text,
                json!({"text":"after","program":program,"itemId":"answer"}),
            ))
            .await;
        state
            .ws
            .emit(update(
                AgentUpdateKind::TurnEnd,
                json!({"status":"completed","program":program}),
            ))
            .await;
    }
    std::fs::write(&settings, "[recording]\nenabled=false\n").unwrap();
    let state = open().await;
    use nexus::daemon::retention_policy::{reap_operational_tables, OperationalRetentionPolicy};
    reap_operational_tables(
        &state.store,
        OperationalRetentionPolicy {
            retention_ms: 1000,
            materializer_retention_ms: 1000,
            interval_ms: 1000,
            size_threshold_mb: 0,
            delivery_timeout_ttl_ms: 1000,
            prompt_steer_dlq_ttl_ms: 1000,
            delivery_sweep_interval_ms: 1000,
            subscription_next_retention_ms: 1000,
        },
        nexus_common::now() + 72 * 3600 * 1000,
    )
    .await
    .unwrap();
    let result = call_rpc(&state, "session.history", params.clone()).await;
    assert_eq!(result["recordingSourceVersion"], 1);
    assert_eq!(result["recordingSource"], "sqlite");
    assert_eq!(result["turns"][0]["turnId"], turn);
    assert_eq!(result["turns"][0]["complete"], true);
    assert_eq!(
        result["turns"][0]["messages"][0]["blocks"][0]["text"],
        "question"
    );
    assert_eq!(
        result["turns"][0]["messages"][1]["blocks"][0]["text"],
        "before after"
    );
    state
        .ws
        .emit(update(AgentUpdateKind::Text, json!({"text":"disabled"})))
        .await;
    state
        .ws
        .emit(update(
            AgentUpdateKind::TurnEnd,
            json!({"incomplete": true}),
        ))
        .await;
    let latest = call_rpc(
        &state,
        "session.history",
        json!({"sessionId":sid.0,"limitTurns":1}),
    )
    .await;
    assert_eq!(
        latest["turns"][0]["messages"][0]["blocks"][0]["text"],
        "disabled"
    );
    assert_eq!(latest["turns"][0]["complete"], false);
    let older = call_rpc(
        &state,
        "session.history",
        json!({"sessionId":sid.0,"before":latest["nextBefore"]}),
    )
    .await;
    assert_eq!(older["turns"][0]["turnId"], turn);
    assert_eq!(older["recordingSegmentId"], latest["recordingSegmentId"]);
    let block = &older["turns"][0]["messages"][1]["blocks"][0];
    let full = call_rpc(
        &state,
        "session.history.block",
        json!({"sessionId":sid.0,"blockId":block["blockId"]}),
    )
    .await;
    assert_eq!(full["block"]["text"], "before after");
}

#[tokio::test]
async fn claude_plain_history_survives_restart() {
    plain_restart("claude").await;
}
#[tokio::test]
async fn codex_plain_history_survives_restart() {
    plain_restart("codex").await;
}
#[tokio::test]
async fn opencode_plain_history_survives_restart() {
    plain_restart("opencode").await;
}
#[tokio::test]
async fn agy_plain_history_survives_restart() {
    plain_restart("agy").await;
}

#[tokio::test]
async fn restarted_plain_lane_settles_only_the_interrupted_secondary_prompt() {
    use nexus_contracts::{EventSink, WsEvent};
    let home = tempfile::tempdir().unwrap();
    let open = || async {
        let db = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        AppState::wire(Arc::new(db.compatibility_store()), &Config::default())
            .with_nexus_home(home.path().to_string_lossy().into_owned())
    };
    let update = |kind, data| WsEvent::AgentUpdate {
        session_id: SessionId("s_shared".into()),
        kind,
        data,
    };
    {
        let state = open().await;
        for client in ["first", "second"] {
            state
                .ws
                .emit(update(
                    AgentUpdateKind::UserInput,
                    json!({"clientMessageId":client,"text":client}),
                ))
                .await;
        }
    }
    let state = open().await;
    state
        .ws
        .emit(update(
            AgentUpdateKind::TurnEnd,
            json!({"clientMessageId":"second","status":"interrupted","_provenBoundary":true}),
        ))
        .await;
    state
        .ws
        .emit(update(
            AgentUpdateKind::Text,
            json!({"text":"still running"}),
        ))
        .await;
    let mut rows=state.store.identity_conn().query("SELECT client,finished IS NULL,COUNT(*) FROM chat_turn_owners JOIN chat_plain_pieces ON position=turn_position GROUP BY position ORDER BY position",()).await.unwrap();
    for (client, open, count) in [("first", 1, 3), ("second", 0, 1)] {
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), client);
        assert_eq!(row.get::<i64>(1).unwrap(), open);
        assert_eq!(row.get::<i64>(2).unwrap(), count);
    }
    assert!(rows.next().await.unwrap().is_none());
}

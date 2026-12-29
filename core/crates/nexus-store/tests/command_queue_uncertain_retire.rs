//! Item C: Retire stale `DELIVERY_UNCERTAIN` (`-32011`) `harness.prompt` rows from the
//! session queue snapshot once later turns in the same session prove they are stale or past
//! the age bound, while preserving exact `clientMessageId` submission lookups.

use std::time::{SystemTime, UNIX_EPOCH};

use nexus_contracts::{codes, AgentId, CommandQueueState, DaemonIpcCaller};
use nexus_store::command_kinds;
use nexus_store::repos::{CommandIntents, CommandQueue, NewCommandIntent};
use nexus_store::Store;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn requester() -> DaemonIpcCaller {
    serde_json::from_value(serde_json::json!({
        "project": "default",
        "sessionId": "local-operator",
        "runtimeId": "local-operator",
        "kind": "human",
        "tier": "admin"
    }))
    .unwrap()
}

async fn setup_store() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, project, created_at) \
             VALUES ('s_triage', 'a_triage', 'triage', 'claude', 'agent', 'default', 1)",
            (),
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute_batch(
            "INSERT INTO agents (agent_id, project, name, tier, created_at) \
             VALUES ('a_triage', 'default', 'triage', 'agent', 1);
             INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) \
             VALUES ('s_triage', 'a_triage', 'claude', 1, 1);",
        )
        .await
        .unwrap();
    store
}

async fn insert_prompt(
    store: &Store,
    command_id: &str,
    client_msg_id: &str,
    status: &str,
    created_at: i64,
    completed_at: Option<i64>,
    error_code: Option<i32>,
) {
    let intents = CommandIntents::new(store);
    intents
        .insert_pending(NewCommandIntent {
            command_id: command_id.into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Owner".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some(client_msg_id.into()),
            request_json: serde_json::json!({
                "agentId": "a_triage",
                "expectedSessionId": "s_triage",
                "name": "triage",
                "text": format!("prompt {command_id}"),
                "clientMessageId": client_msg_id,
            })
            .to_string(),
            created_at,
        })
        .await
        .unwrap();

    let err_json = error_code.map(|code| {
        serde_json::json!({
            "code": code,
            "message": "Delivery outcome is unknown; the agent may have received this message.",
        })
        .to_string()
    });
    store
        .identity_conn()
        .execute(
            "UPDATE command_intents SET status = ?2, started_at = ?3, completed_at = ?4, error_json = ?5 \
             WHERE command_id = ?1",
            libsql::params![
                command_id,
                status,
                Some(created_at + 10),
                completed_at,
                err_json
            ],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn retires_stale_uncertain_prompts_after_later_turn_or_age_but_keeps_exact_lookup() {
    let store = setup_store().await;
    let now = now_ms();
    let queue = CommandQueue::new(&store);
    let req = requester();

    // 1. Recent DELIVERY_UNCERTAIN prompt with NO later turn -> MUST still surface.
    let recent_ts = now - 60_000;
    insert_prompt(
        &store,
        "cmd_recent_uncertain",
        "cm_recent",
        "error",
        recent_ts,
        Some(recent_ts + 1_000),
        Some(codes::DELIVERY_UNCERTAIN),
    )
    .await;

    // 2. Old (>24h) DELIVERY_UNCERTAIN prompt with no later turn -> MUST be retired by age bound.
    let old_ts = now - 48 * 60 * 60 * 1000;
    insert_prompt(
        &store,
        "cmd_old_uncertain",
        "cm_old",
        "error",
        old_ts,
        Some(old_ts + 1_000),
        Some(codes::DELIVERY_UNCERTAIN),
    )
    .await;

    let snap1 = queue
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_triage".into())),
            Some("s_triage"),
            &[],
            Some(&req),
        )
        .await
        .unwrap();
    let ids1: Vec<&str> = snap1
        .commands
        .iter()
        .map(|c| c.command_id.as_str())
        .collect();
    assert!(
        ids1.contains(&"cmd_recent_uncertain"),
        "fresh DELIVERY_UNCERTAIN prompt with no later turn must stay visible: {ids1:?}"
    );
    assert!(
        !ids1.contains(&"cmd_old_uncertain"),
        "48h-old DELIVERY_UNCERTAIN prompt must be retired from queue snapshot: {ids1:?}"
    );

    // 3. A later completed turn in the same session proves `cmd_recent_uncertain` is stale -> retired!
    let later_ts = now - 10_000;
    insert_prompt(
        &store,
        "cmd_later_done",
        "cm_later",
        "done",
        later_ts,
        Some(later_ts + 500),
        None,
    )
    .await;

    let snap2 = queue
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_triage".into())),
            Some("s_triage"),
            &[],
            Some(&req),
        )
        .await
        .unwrap();
    let ids2: Vec<&str> = snap2
        .commands
        .iter()
        .map(|c| c.command_id.as_str())
        .collect();
    assert!(
        !ids2.contains(&"cmd_recent_uncertain"),
        "DELIVERY_UNCERTAIN prompt superseded by a later completed turn must be retired: {ids2:?}"
    );
    assert!(
        ids2.contains(&"cmd_later_done"),
        "later completed turn remains visible: {ids2:?}"
    );

    // 4. Exact clientMessageId submission lookup MUST still return retired rows for idempotency.
    let lookup_old = queue
        .snapshot_for_submission(&AgentId("a_triage".into()), "s_triage", "cm_old", &req)
        .await
        .unwrap();
    assert_eq!(lookup_old.commands.len(), 1);
    assert_eq!(lookup_old.commands[0].command_id, "cmd_old_uncertain");
    assert_eq!(lookup_old.commands[0].state, CommandQueueState::Failed);
    assert_eq!(
        lookup_old.commands[0].error_code,
        Some(codes::DELIVERY_UNCERTAIN)
    );
}

#[tokio::test]
async fn retires_uncertain_prompt_when_later_agent_session_turn_exists() {
    let store = setup_store().await;
    let now = now_ms();
    let queue = CommandQueue::new(&store);
    let req = requester();

    let uncertain_ts = now - 120_000;
    insert_prompt(
        &store,
        "cmd_uncertain_before_turn",
        "cm_before_turn",
        "error",
        uncertain_ts,
        Some(uncertain_ts + 1_000),
        Some(codes::DELIVERY_UNCERTAIN),
    )
    .await;

    // Record a later finalized turn in agent_session_turns (real status = 'final', started after
    // uncertain_ts).
    let turn_started = now - 10_000;
    let turn_finalized = now - 5_000;
    store
        .conn
        .execute(
            "INSERT INTO agent_session_turns \
             (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at) \
             VALUES ('turn_later', 's_triage', 'final', 1, 2, ?1, ?2, ?2)",
            libsql::params![turn_started, turn_finalized],
        )
        .await
        .unwrap();

    let snap = queue
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_triage".into())),
            Some("s_triage"),
            &[],
            Some(&req),
        )
        .await
        .unwrap();
    let ids: Vec<&str> = snap
        .commands
        .iter()
        .map(|c| c.command_id.as_str())
        .collect();
    assert!(
        !ids.contains(&"cmd_uncertain_before_turn"),
        "DELIVERY_UNCERTAIN prompt older than a later finalized agent_session_turns row must be retired: {ids:?}"
    );
}

#[tokio::test]
async fn streaming_aborted_or_preexisting_turns_never_hide_fresh_uncertain_prompt() {
    let store = setup_store().await;
    let now = now_ms();
    let queue = CommandQueue::new(&store);
    let req = requester();

    let uncertain_ts = now - 10_000;
    insert_prompt(
        &store,
        "cmd_fresh_uncertain",
        "cm_fresh_uncertain",
        "error",
        uncertain_ts,
        Some(uncertain_ts + 500),
        Some(codes::DELIVERY_UNCERTAIN),
    )
    .await;

    // 1. A 'streaming' turn updated after uncertain_ts must NOT hide the fresh uncertain prompt.
    store
        .conn
        .execute(
            "INSERT INTO agent_session_turns \
             (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at) \
             VALUES ('turn_streaming', 's_triage', 'streaming', 1, 2, ?1, ?2, NULL)",
            libsql::params![now - 2_000, now - 1_000],
        )
        .await
        .unwrap();

    // 2. An 'aborted' turn finalized after uncertain_ts (e.g. abort_open_turns_for_offline_sessions)
    //    must NOT hide the fresh uncertain prompt.
    store
        .conn
        .execute(
            "INSERT INTO agent_session_turns \
             (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at) \
             VALUES ('turn_aborted', 's_triage', 'aborted', 3, 4, ?1, ?2, ?2)",
            libsql::params![now - 3_000, now - 500],
        )
        .await
        .unwrap();

    // 3. A 'final' turn that started BEFORE uncertain_ts (even though finalized after) must NOT
    //    hide the fresh uncertain prompt.
    store
        .conn
        .execute(
            "INSERT INTO agent_session_turns \
             (id, session_id, status, first_stream_event_id, last_stream_event_id, started_at, updated_at, finalized_at) \
             VALUES ('turn_preexisting', 's_triage', 'final', 5, 6, ?1, ?2, ?2)",
            libsql::params![uncertain_ts - 5_000, now - 200],
        )
        .await
        .unwrap();

    let snap = queue
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_triage".into())),
            Some("s_triage"),
            &[],
            Some(&req),
        )
        .await
        .unwrap();
    let ids: Vec<&str> = snap
        .commands
        .iter()
        .map(|c| c.command_id.as_str())
        .collect();
    assert!(
        ids.contains(&"cmd_fresh_uncertain"),
        "streaming, aborted, and pre-existing turns must never hide a fresh DELIVERY_UNCERTAIN prompt: {ids:?}"
    );
}

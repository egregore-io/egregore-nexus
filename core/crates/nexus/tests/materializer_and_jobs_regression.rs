//! Regression tests for stream materializer restart/truncation/split-store replay
//! and legacy name-only job grants.

use std::sync::Arc;

use nexus::daemon::agent_session_materializer::materialize_agent_update;
use nexus::daemon::app::AppState;
use nexus::daemon::jobs::{rpc_jobs_create, rpc_jobs_get, rpc_jobs_list, rpc_jobs_update};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{AgentId, AgentUpdateKind, Caller, Locality, SessionId, Tier};
use nexus_store::repos::scheduled_jobs::{NewScheduledJob, ScheduledJobs};
use nexus_store::repos::{AgentSessionMessages, StreamEvents};
use nexus_store::{DaemonStore, Store};
use serde_json::json;

#[tokio::test]
async fn restarted_mem_stream_ids_do_not_drop_resumed_turn_or_collide_turn_ids() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate");

    let sid = SessionId("s_resumed".into());
    let ts = now();

    // Simulate a previous daemon boot that persisted a finalized turn at event_id=1 and
    // left agent_session_stream_cursors at 100 in durable transport.db.
    store
        .conn
        .execute(
            "INSERT INTO agent_session_turns (id, session_id, status, first_stream_event_id, \
             last_stream_event_id, started_at, updated_at, finalized_at) \
             VALUES ('turn_s_resumed_1', 's_resumed', 'final', 1, 100, ?1, ?1, ?1)",
            libsql::params![ts - 60_000],
        )
        .await
        .expect("seed old turn");
    store
        .conn
        .execute(
            "INSERT INTO agent_session_messages (id, session_id, turn_id, ordinal, role, author, \
             content_json, status, first_stream_event_id, last_stream_event_id, created_at, \
             updated_at, finalized_at) VALUES ('msg_old_1', 's_resumed', 'turn_s_resumed_1', 0, \
             'assistant', 'assistant', '{\"blocks\":[{\"type\":\"text\",\"text\":\"boot one answer\"}]}', \
             'final', 1, 100, ?1, ?1, ?1)",
            libsql::params![ts - 60_000],
        )
        .await
        .expect("seed old message");
    AgentSessionMessages::new(&store)
        .set_cursor(&sid, 100)
        .await
        .expect("seed old cursor");

    // New daemon boot: in-memory stream_events restarts at AUTOINCREMENT id = 1.
    let streams = StreamEvents::new(&store);
    let id1 = streams
        .append(
            &sid,
            "user_input",
            &json!({ "text": "hello after restart" }).to_string(),
        )
        .await
        .expect("append user");
    assert_eq!(id1, 1);
    let _id2 = streams
        .append(
            &sid,
            "text",
            &json!({ "text": "boot two answer" }).to_string(),
        )
        .await
        .expect("append assistant");
    let end_id = streams
        .append(
            &sid,
            "turn_end",
            &json!({ "outcome": "completed" }).to_string(),
        )
        .await
        .expect("append turn_end");
    assert!(
        end_id < 100,
        "new boot stream_event_id must be < old cursor"
    );

    materialize_agent_update(
        &store,
        &sid,
        end_id,
        AgentUpdateKind::TurnEnd,
        &json!({ "outcome": "completed" }),
    )
    .await
    .expect("materialize resumed turn");

    let repo = AgentSessionMessages::new(&store);
    let (turns, _) = repo
        .turns_page_for_session(&sid, None, 10)
        .await
        .expect("list turns");
    assert_eq!(
        turns.len(),
        2,
        "both boot-1 turn and resumed boot-2 turn must be saved without dropping or colliding"
    );
    let turn_ids: Vec<String> = turns.iter().map(|t| t.id.clone()).collect();
    let msgs = repo
        .messages_for_turns(&turn_ids)
        .await
        .expect("list messages");
    let combined: String = msgs.iter().map(|m| m.content_json.as_str()).collect();
    assert!(
        combined.contains("boot one answer"),
        "boot-1 message must not be overwritten: {combined}"
    );
    assert!(
        combined.contains("boot two answer"),
        "resumed boot-2 answer must be saved: {combined}"
    );
}

#[tokio::test]
async fn turn_exceeding_2000_rows_still_materializes_and_does_not_wedge_subsequent_turns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let transport_db = dir.path().join("transport.db");
    let daemon_store = DaemonStore::open_with_transport(
        nexus_db.to_str().expect("nexus_db str"),
        transport_db.to_str().expect("transport_db str"),
    )
    .await
    .expect("open split DaemonStore");
    let store = Arc::new(daemon_store.compatibility_store());

    let sid = SessionId("s_long_turn".into());
    let streams = StreamEvents::new(&store);

    // Emit 2,015 chunks on a split-authority store (default cap 2,000 rows) so earliest rows evict before TurnEnd.
    for i in 0..2015 {
        streams
            .append(
                &sid,
                "text",
                &json!({ "text": format!("chunk-{i} ") }).to_string(),
            )
            .await
            .expect("append chunk");
    }
    let end1 = streams
        .append(
            &sid,
            "turn_end",
            &json!({ "outcome": "completed" }).to_string(),
        )
        .await
        .expect("append turn 1 end");

    materialize_agent_update(
        &store,
        &sid,
        end1,
        AgentUpdateKind::TurnEnd,
        &json!({ "outcome": "completed" }),
    )
    .await
    .expect("turn over 2000 rows must still materialize cleanly");

    // Subsequent turn must also materialize cleanly without staying wedged.
    streams
        .append(
            &sid,
            "text",
            &json!({ "text": "second turn ok" }).to_string(),
        )
        .await
        .expect("append turn 2 chunk");
    let end2 = streams
        .append(
            &sid,
            "turn_end",
            &json!({ "outcome": "completed" }).to_string(),
        )
        .await
        .expect("append turn 2 end");

    materialize_agent_update(
        &store,
        &sid,
        end2,
        AgentUpdateKind::TurnEnd,
        &json!({ "outcome": "completed" }),
    )
    .await
    .expect("subsequent turn after truncated turn must materialize cleanly");

    let repo = AgentSessionMessages::new(&store);
    let (turns, _) = repo
        .turns_page_for_session(&sid, None, 10)
        .await
        .expect("list turns");
    assert_eq!(
        turns.len(),
        2,
        "both the >2000-row turn and the next turn must be saved"
    );
    let turn_ids: Vec<String> = turns.iter().map(|t| t.id.clone()).collect();
    let msgs = repo
        .messages_for_turns(&turn_ids)
        .await
        .expect("list messages");
    let combined: String = msgs.iter().map(|m| m.content_json.as_str()).collect();
    assert!(
        combined.contains("chunk-2014"),
        "tail of long turn must survive"
    );
    assert!(
        combined.contains("second turn ok"),
        "subsequent turn must be saved"
    );
}

#[tokio::test]
async fn split_store_materializer_preserves_raw_stream_events_for_gateway_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let transport_db = dir.path().join("transport.db");
    let daemon_store = DaemonStore::open_with_transport(
        nexus_db.to_str().expect("nexus_db str"),
        transport_db.to_str().expect("transport_db str"),
    )
    .await
    .expect("open split DaemonStore");
    let store = Arc::new(daemon_store.compatibility_store());
    assert!(
        store.has_split_authority(),
        "test must run against a split-authority DaemonStore"
    );

    let sid = SessionId("s_split_replay".into());
    let streams = StreamEvents::new(&store);
    streams
        .append(
            &sid,
            "text",
            &json!({ "text": "hello gateway replay" }).to_string(),
        )
        .await
        .expect("append chunk");
    let end_id = streams
        .append(
            &sid,
            "turn_end",
            &json!({ "outcome": "completed" }).to_string(),
        )
        .await
        .expect("append turn_end");

    materialize_agent_update(
        &store,
        &sid,
        end_id,
        AgentUpdateKind::TurnEnd,
        &json!({ "outcome": "completed" }),
    )
    .await
    .expect("materialize on split store");

    // Materialized turn exists for direct bridge history...
    let (turns, _) = AgentSessionMessages::new(&store)
        .turns_page_for_session(&sid, None, 10)
        .await
        .expect("list turns");
    assert_eq!(turns.len(), 1, "turn must be materialized in transport.db");

    // ...AND raw mem.stream_events rows remain intact for Gateway reconnect replay at after_id=0.
    let (raw_rows, evicted) = streams
        .since_with_eviction(&sid, 0)
        .await
        .expect("query raw stream_events");
    assert!(
        evicted.is_none(),
        "split-store materializer must not evict mem.stream_events (evicted={evicted:?})"
    );
    assert_eq!(
        raw_rows.len(),
        2,
        "Gateway reconnecting at after_id=0 must still receive all raw rows"
    );
}

#[tokio::test]
async fn existing_name_only_job_grants_remain_visible_and_manageable() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate");
    let state = AppState::wire(store.clone(), &Config::default());

    let now_ms = now();
    ScheduledJobs::new(&store)
        .create(NewScheduledJob {
            id: "job_legacy_grant".into(),
            name: "Legacy granted job".into(),
            target: "ops".into(),
            delivery: "wake".into(),
            message: "check status".into(),
            schedule_kind: "interval".into(),
            interval_secs: Some(3600),
            clock_hour: None,
            clock_minute: None,
            weekdays: vec![],
            run_at_ms: None,
            time_zone: "UTC".into(),
            misfire_policy: "skip".into(),
            owner_actor_id: "operator:owner".into(),
            allowed_actors: vec!["helper-agent".into()],
            enabled: true,
            next_run_at_ms: Some(now_ms + 3_600_000),
            now_ms,
        })
        .await
        .expect("create legacy granted job");

    let caller = Caller {
        agent_id: Some(AgentId("a_helper_1".into())),
        session: SessionId("s_helper_1".into()),
        name: "helper-agent".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    let listed = rpc_jobs_list(&state, &caller).await.expect("rpc_jobs_list");
    let jobs = listed["jobs"].as_array().expect("jobs array");
    assert_eq!(
        jobs.len(),
        1,
        "existing name-only allowed_actors grant must remain visible to the named caller"
    );

    let got = rpc_jobs_get(&state, &caller, &json!({ "id": "job_legacy_grant" }))
        .await
        .expect("existing name-only allowed_actors grant must remain manageable");
    assert_eq!(got["job"]["id"], "job_legacy_grant");
}

#[tokio::test]
async fn non_human_gateway_caller_can_schedule_and_update_cross_target_job() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate");
    let state = AppState::wire(store.clone(), &Config::default());

    let caller = Caller {
        agent_id: Some(AgentId("a_scheduler_1".into())),
        session: SessionId("s_scheduler_1".into()),
        name: "scheduler-agent".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    let created = rpc_jobs_create(
        &state,
        &caller,
        &json!({
            "name": "Cross-target check",
            "target": "ops",
            "message": "ping ops",
            "scheduleKind": "interval",
            "intervalSecs": 300,
        }),
    )
    .await
    .expect("existing RPC jobs.create must allow non-human callers to target other recipients");
    let job_id = created["job"]["id"]
        .as_str()
        .expect("created job id")
        .to_string();
    assert_eq!(created["job"]["target"], "ops");

    let updated = rpc_jobs_update(
        &state,
        &caller,
        &json!({
            "id": job_id,
            "target": "thread:ops-room",
        }),
    )
    .await
    .expect("existing RPC jobs.update must allow non-human callers to retarget other recipients");
    assert_eq!(updated["job"]["target"], "thread:ops-room");
}

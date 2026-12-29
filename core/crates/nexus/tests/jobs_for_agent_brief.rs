//! Integration tests for per-agent job listing, muting, stats, recent messages,
//! silence expiry, and `jobs.updated` live events in the session brief.

use std::collections::HashSet;
use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus::daemon::core_events::{CoreEventFilter, SubscriberDelivery, EVENT_LIVE_JOBS};
use nexus::daemon::jobs::now_ms;
use nexus::daemon::routing;
use nexus_common::Config;
use nexus_contracts::{AgentId, Caller, Locality, Request, RequestId, SessionId, Tier};
use nexus_store::repos::agents::{Agents, NewAgent};
use nexus_store::repos::job_receiver_prefs::{
    JobReceiverPrefs, RecordJobDelivery, RecordJobFailure, JOB_SILENCE_EXPIRY_MS,
};
use nexus_store::repos::scheduled_jobs::ScheduledJobs;
use nexus_store::repos::sessions::{NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};

fn rpc(id: i64, method: &str, params: Value) -> Request {
    Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::Num(id)),
        method: method.into(),
        params: Some(params),
    }
}

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn agent_caller(agent_id: &str, name: &str) -> Caller {
    Caller {
        agent_id: Some(AgentId(agent_id.into())),
        session: SessionId(format!("s_{name}")),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn register_agent(store: &Store, agent_id: &str, name: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: None,
            role: None,
            tier: Some("member".into()),
            owner: None,
        })
        .await
        .unwrap();
    let sid = SessionId(format!("s_{name}"));
    Sessions::new(store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some(name.into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, sid.0.as_str()],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn brief_lists_jobs_survives_rename_and_enforces_operator_only_mute() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    register_agent(&store, "a_alpha", "alpha").await;
    register_agent(&store, "a_beta", "beta").await;
    let state = AppState::wire(store.clone(), &Config::default());

    let filter = CoreEventFilter {
        events: HashSet::from([EVENT_LIVE_JOBS.to_string()]),
        sessions: None,
        agents: None,
    };
    let (sub, _snapshot) = state.core_events.subscribe(filter);

    // Create a Nexus reminder job targeting alpha.
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Review reminder",
                "target": "agent:a_alpha",
                "message": "Check waiting reviews.",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Rename the job: `source` must stay immutable (the job id).
    let updated = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.update",
            json!({ "id": job_id, "name": "Renamed review reminder" }),
        ),
    )
    .await;
    assert!(updated.error.is_none(), "{:?}", updated.error);

    let listed = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(3, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert!(listed.error.is_none(), "{:?}", listed.error);
    let items = listed.result.unwrap()["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item["source"], job_id);
    assert_eq!(item["kind"], "nexus_job");
    assert_eq!(item["fromOutside"], false);
    assert_eq!(item["title"], "Renamed review reminder");
    assert_eq!(item["schedule"], json!({ "every": 300 }));
    assert_eq!(item["paused"], false);
    assert_eq!(item["enabled"], true);
    assert_eq!(item["provenSender"], true);

    // An agent must NEVER be able to mute a job.
    let denied = routing::route_request(
        &state,
        Some(agent_caller("a_alpha", "alpha")),
        rpc(
            4,
            "jobs.set_muted",
            json!({ "source": job_id, "agentId": "a_alpha", "enabled": false }),
        ),
    )
    .await;
    assert!(denied.error.is_some());
    assert_eq!(
        denied.error.unwrap().code,
        nexus_contracts::codes::FORBIDDEN
    );

    // Operator mutes the job for alpha only.
    let muted = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            5,
            "jobs.set_muted",
            json!({ "source": job_id, "agentId": "a_alpha", "enabled": false }),
        ),
    )
    .await;
    assert!(muted.error.is_none(), "{:?}", muted.error);
    let muted_val = muted.result.unwrap();
    assert_eq!(muted_val["enabled"], false);
    assert_eq!(muted_val["mutedBy"], "operator");
    assert!(muted_val["mutedAt"].as_i64().is_some());

    // Live events emitted without polling: create ("source_changed"), rename ("source_changed"), then mute ("muted_changed").
    let ev0 = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected create source_changed event");
    let frame0 = match ev0 {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame0.event, EVENT_LIVE_JOBS);
    assert_eq!(frame0.data["type"], "jobs.updated");
    assert_eq!(frame0.data["reason"], "source_changed");
    assert_eq!(frame0.data["source"], job_id);
    assert_eq!(frame0.data["agentId"], "a_alpha");

    let ev1 = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected rename source_changed event");
    let frame1 = match ev1 {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame1.event, EVENT_LIVE_JOBS);
    assert_eq!(frame1.data["type"], "jobs.updated");
    assert_eq!(frame1.data["reason"], "source_changed");
    assert_eq!(frame1.data["source"], job_id);

    let delivery = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected jobs.updated muted_changed event");
    let frame = match delivery {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame.event, EVENT_LIVE_JOBS);
    assert_eq!(frame.data["type"], "jobs.updated");
    assert_eq!(frame.data["reason"], "muted_changed");
    assert_eq!(frame.data["source"], job_id);
    assert_eq!(frame.data["agentId"], "a_alpha");

    // Reopen the DB to verify persistence across restart.
    drop(state);
    drop(store);
    let reopened = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    reopened.migrate().await.unwrap();
    let state2 = AppState::wire(reopened.clone(), &Config::default());

    let after = routing::route_request(
        &state2,
        Some(operator_caller()),
        rpc(6, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert_eq!(after.result.unwrap()["items"][0]["enabled"], false);
}

#[tokio::test]
async fn failures_reset_on_delivery_and_silent_sources_expire_preserving_mute() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    register_agent(&store, "a_one", "one").await;
    let state = AppState::wire(store.clone(), &Config::default());
    let prefs = JobReceiverPrefs::new(&store);
    let base = now_ms();

    // Two consecutive failures on an external unproven source.
    prefs
        .record_failure(RecordJobFailure {
            source: "external.ci_watch",
            agent_id: "a_one",
            kind: "notify_source",
            from_outside: true,
            title: Some("CI watch"),
            summary: Some("Reports broken builds."),
            proven_sender: false,
            text: "build #1 failed",
            reason: "Could not reach agent: session stopped.",
            now_ms: base - 10_000,
        })
        .await
        .unwrap();
    prefs
        .record_failure(RecordJobFailure {
            source: "external.ci_watch",
            agent_id: "a_one",
            kind: "notify_source",
            from_outside: true,
            title: None,
            summary: None,
            proven_sender: false,
            text: "build #2 failed",
            reason: "Could not reach agent: still stopped.",
            now_ms: base - 5_000,
        })
        .await
        .unwrap();

    // Add 22 other receivers to verify the 20-agent cap in otherReceivers.
    for i in 0..22 {
        let aid = format!("a_other_{i:02}");
        prefs
            .set_enabled("external.ci_watch", &aid, i % 3 != 0, "operator", base)
            .await
            .unwrap();
    }

    let listed = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(1, "jobs.for_agent", json!({ "agentId": "a_one" })),
    )
    .await;
    let ci = listed.result.unwrap()["items"][0].clone();
    assert_eq!(ci["fromOutside"], true);
    assert_eq!(ci["provenSender"], false);
    assert_eq!(ci["failure"]["since"], base - 10_000);
    assert_eq!(ci["failure"]["consecutiveCount"], 2);
    assert_eq!(
        ci["failure"]["lastReason"],
        "Could not reach agent: still stopped."
    );
    assert_eq!(ci["otherReceivers"]["total"], 22);
    assert_eq!(ci["otherReceivers"]["mutedCount"], 8);
    assert_eq!(ci["otherReceivers"]["agents"].as_array().unwrap().len(), 20);

    // Next successful delivery resets failure state and increments deliveredToday.
    prefs
        .record_delivery(RecordJobDelivery {
            source: "external.ci_watch",
            agent_id: "a_one",
            kind: "notify_source",
            from_outside: true,
            title: None,
            summary: None,
            proven_sender: true,
            message_id: Some("m_recovered"),
            text: "build #3 green",
            now_ms: base,
        })
        .await
        .unwrap();

    let listed2 = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.for_agent", json!({ "agentId": "a_one" })),
    )
    .await;
    let ci2 = listed2.result.unwrap()["items"][0].clone();
    assert!(ci2["failure"].is_null());
    assert_eq!(ci2["deliveredToday"], 1);
    assert_eq!(ci2["lastDeliveredAt"], base);

    let recent = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            3,
            "jobs.recent_messages",
            json!({ "source": "external.ci_watch", "agentId": "a_one", "limit": 10 }),
        ),
    )
    .await;
    let msgs = recent.result.unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0]["id"], "m_recovered");
    assert_eq!(msgs[0]["status"], "delivered");
    assert_eq!(msgs[1]["status"], "failed");

    // Silent source (>30d) leaves the list, while its mute switch remains stored.
    let old_ts = base - JOB_SILENCE_EXPIRY_MS - 1_000;
    prefs
        .set_enabled("old.silent_source", "a_one", false, "operator", old_ts)
        .await
        .unwrap();
    prefs
        .record_delivery(RecordJobDelivery {
            source: "old.silent_source",
            agent_id: "a_one",
            kind: "notify_source",
            from_outside: true,
            title: Some("Old source"),
            summary: None,
            proven_sender: true,
            message_id: Some("m_old"),
            text: "long ago",
            now_ms: old_ts,
        })
        .await
        .unwrap();

    let listed3 = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(4, "jobs.for_agent", json!({ "agentId": "a_one" })),
    )
    .await;
    let listed3_val = listed3.result.unwrap();
    let sources: Vec<&str> = listed3_val["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["source"].as_str())
        .collect();
    assert!(sources.contains(&"external.ci_watch"));
    assert!(!sources.contains(&"old.silent_source"));
    assert!(prefs.is_muted("old.silent_source", "a_one").await.unwrap());
}

#[tokio::test]
async fn brief_enforces_caller_visibility_retarget_events_and_idempotent_create() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    register_agent(&store, "a_alpha", "alpha").await;
    register_agent(&store, "a_beta", "beta").await;
    let state = AppState::wire(store.clone(), &Config::default());

    let filter = CoreEventFilter {
        events: HashSet::from([EVENT_LIVE_JOBS.to_string()]),
        sessions: None,
        agents: None,
    };
    let (sub, _snapshot) = state.core_events.subscribe(filter);

    // Create idempotently and confirm jobs.updated fires for the target.
    let outcome = nexus::daemon::jobs::rpc_jobs_create_idempotent(
        &state,
        &operator_caller(),
        &json!({
            "name": "Idempotent brief job",
            "target": "agent:a_alpha",
            "message": "Check status.",
            "scheduleKind": "interval",
            "intervalSecs": 600
        }),
        "brief-idem-call-1",
        "brief-idem-digest-1",
    )
    .await
    .unwrap();
    let job_id = match outcome {
        nexus::daemon::jobs::JobsCreateIdempotentOutcome::Created(job) => job.id,
        nexus::daemon::jobs::JobsCreateIdempotentOutcome::Existing(_) => {
            panic!("expected Created, got Existing")
        }
        nexus::daemon::jobs::JobsCreateIdempotentOutcome::TargetDigestMismatch => {
            panic!("expected Created, got TargetDigestMismatch")
        }
    };
    let ev_create = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected idempotent create jobs.updated event");
    let frame_create = match ev_create {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame_create.data["source"], job_id);
    assert_eq!(frame_create.data["agentId"], "a_alpha");
    assert_eq!(frame_create.data["reason"], "source_changed");

    // Seed a message row so recent_messages has content to guard.
    JobReceiverPrefs::new(&store)
        .record_delivery(RecordJobDelivery {
            source: &job_id,
            agent_id: "a_alpha",
            kind: "nexus_job",
            from_outside: false,
            title: Some("Idempotent brief job"),
            summary: Some("Alpha historical summary"),
            proven_sender: true,
            message_id: Some("m_secret"),
            text: "private alpha reminder",
            now_ms: now_ms(),
        })
        .await
        .unwrap();

    // Another agent cannot read alpha's jobs or recent messages.
    let denied_list = routing::route_request(
        &state,
        Some(agent_caller("a_beta", "beta")),
        rpc(1, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert_eq!(
        denied_list.error.expect("expected forbidden").code,
        nexus_contracts::codes::FORBIDDEN
    );
    let denied_msgs = routing::route_request(
        &state,
        Some(agent_caller("a_beta", "beta")),
        rpc(
            2,
            "jobs.recent_messages",
            json!({ "source": job_id, "agentId": "a_alpha" }),
        ),
    )
    .await;
    assert_eq!(
        denied_msgs.error.expect("expected forbidden").code,
        nexus_contracts::codes::FORBIDDEN
    );

    // Alpha can read its own jobs and recent messages.
    let own_list = routing::route_request(
        &state,
        Some(agent_caller("a_alpha", "alpha")),
        rpc(3, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert!(own_list.error.is_none(), "{:?}", own_list.error);
    assert_eq!(
        own_list.result.unwrap()["items"].as_array().unwrap().len(),
        1
    );
    let own_msgs = routing::route_request(
        &state,
        Some(agent_caller("a_alpha", "alpha")),
        rpc(
            4,
            "jobs.recent_messages",
            json!({ "source": job_id, "agentId": "a_alpha" }),
        ),
    )
    .await;
    assert!(own_msgs.error.is_none(), "{:?}", own_msgs.error);
    assert_eq!(
        own_msgs.result.unwrap()["messages"][0]["text"],
        "private alpha reminder"
    );

    // Retargeting emits jobs.updated for BOTH the old target and the new target, and updating the
    // job's message/title for beta must never leak into alpha's historical brief entry.
    let retarget = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            5,
            "jobs.update",
            json!({
                "id": job_id,
                "target": "agent:a_beta",
                "name": "Beta secret title",
                "message": "SECRET BETA MESSAGE"
            }),
        ),
    )
    .await;
    assert!(retarget.error.is_none(), "{:?}", retarget.error);
    let mut updated_agents = HashSet::new();
    for _ in 0..2 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
            .await
            .expect("expected retarget jobs.updated event");
        let frame = match ev {
            SubscriberDelivery::Frame { frame, .. } => frame,
            other => panic!("expected frame, got {other:?}"),
        };
        assert_eq!(frame.data["source"], job_id);
        assert_eq!(frame.data["reason"], "source_changed");
        if let Some(aid) = frame.data["agentId"].as_str() {
            updated_agents.insert(aid.to_string());
        }
    }
    assert!(updated_agents.contains("a_alpha"));
    assert!(updated_agents.contains("a_beta"));

    let alpha_after = routing::route_request(
        &state,
        Some(agent_caller("a_alpha", "alpha")),
        rpc(6, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert!(alpha_after.error.is_none(), "{:?}", alpha_after.error);
    let alpha_items = alpha_after.result.unwrap()["items"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(alpha_items.len(), 1);
    let alpha_item = &alpha_items[0];
    assert_eq!(alpha_item["title"], "Idempotent brief job");
    assert_eq!(alpha_item["summary"], "Alpha historical summary");
    assert!(alpha_item["schedule"].is_null());
    assert!(alpha_item["nextRunAt"].is_null());
    assert_eq!(alpha_item["otherReceivers"]["total"], 0);
}

#[tokio::test]
async fn durable_agent_without_session_resolves_by_name_for_brief_and_events() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    // Create durable agent row with NO session row.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_durable_only".into(),
            project: "default".into(),
            name: Some("Sentinel".into()),
            default_harness: None,
            role: None,
            tier: Some("member".into()),
            owner: None,
        })
        .await
        .unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let filter = CoreEventFilter {
        events: HashSet::from([EVENT_LIVE_JOBS.to_string()]),
        sessions: None,
        agents: None,
    };
    let (sub, _snapshot) = state.core_events.subscribe(filter);

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Durable name job",
                "target": "sentinel",
                "message": "Ping durable agent.",
                "scheduleKind": "interval",
                "intervalSecs": 600
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
        .await
        .expect("expected jobs.updated event for durable agent without session");
    let frame = match ev {
        SubscriberDelivery::Frame { frame, .. } => frame,
        other => panic!("expected frame, got {other:?}"),
    };
    assert_eq!(frame.data["agentId"], "a_durable_only");
    assert_eq!(frame.data["source"], job_id);

    let listed = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.for_agent", json!({ "agentId": "a_durable_only" })),
    )
    .await;
    assert!(listed.error.is_none(), "{:?}", listed.error);
    let items = listed.result.unwrap()["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["source"], job_id);
    assert_eq!(items[0]["title"], "Durable name job");
}

#[tokio::test]
async fn muted_reminder_reports_muted_status_and_mute_read_error_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    register_agent(&store, "a_alpha", "alpha").await;
    let state = AppState::wire(store.clone(), &Config::default());

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Mute status job",
                "target": "agent:a_alpha",
                "message": "Ping.",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let job = nexus_store::repos::scheduled_jobs::ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();

    // Mute for alpha and run: status must be muted_for_agent, not ok.
    JobReceiverPrefs::new(&store)
        .set_enabled(&job_id, "a_alpha", false, "operator", now_ms())
        .await
        .unwrap();
    let status = nexus::daemon::jobs::execute_due_job(&state, &job, now_ms(), true)
        .await
        .unwrap();
    assert_eq!(status, "muted_for_agent");

    // Break the mute table: execution must fail closed instead of treating it as unmuted.
    store
        .conn
        .execute("DROP TABLE job_receiver_mutes", ())
        .await
        .unwrap();
    let err_status = nexus::daemon::jobs::execute_due_job(&state, &job, now_ms(), true)
        .await
        .unwrap();
    assert_eq!(err_status, "failed");
}

#[tokio::test]
async fn silent_enabled_nexus_job_expires_from_brief_after_thirty_days() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    register_agent(&store, "a_alpha", "alpha").await;
    let state = AppState::wire(store.clone(), &Config::default());

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Stale enabled job",
                "target": "agent:a_alpha",
                "message": "Old reminder.",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let old_ts = now_ms() - JOB_SILENCE_EXPIRY_MS - 1_000;
    store
        .conn
        .execute(
            "UPDATE scheduled_jobs SET updated_at_ms = ?1 WHERE id = ?2",
            libsql::params![old_ts, job_id.as_str()],
        )
        .await
        .unwrap();

    let listed = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(2, "jobs.for_agent", json!({ "agentId": "a_alpha" })),
    )
    .await;
    assert!(listed.error.is_none(), "{:?}", listed.error);
    let items = listed.result.unwrap()["items"].as_array().unwrap().clone();
    assert!(
        items.is_empty(),
        "expected enabled Nexus job silent > 30d to leave brief, got {items:?}"
    );
}

#[tokio::test]
async fn durable_agent_targeted_case_insensitively_without_session_executes_and_mutes() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    register_agent(&store, "a_sentinel", "Sentinel").await;
    let state = AppState::wire(store.clone(), &Config::default());

    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Case-insensitive check",
                "target": "sentinel",
                "message": "Ping.",
                "scheduleKind": "interval",
                "intervalSecs": 300
            }),
        ),
    )
    .await;
    assert!(created.error.is_none(), "{:?}", created.error);
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let job = ScheduledJobs::new(&store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    let delivered_status = nexus::daemon::jobs::execute_due_job(&state, &job, now_ms(), true)
        .await
        .unwrap();
    assert_ne!(
        delivered_status, "failed",
        "expected case-insensitive durable target without session to execute without reporting missing"
    );

    let muted = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.set_muted",
            json!({
                "source": job_id,
                "agentId": "a_sentinel",
                "enabled": false
            }),
        ),
    )
    .await;
    assert!(muted.error.is_none(), "{:?}", muted.error);

    let muted_status = nexus::daemon::jobs::execute_due_job(&state, &job, now_ms(), true)
        .await
        .unwrap();
    assert_eq!(muted_status, "muted_for_agent");
}

#[test]
fn notification_send_outcome_parses_muted_without_message_id() {
    use nexus::cli::store_client::NotificationSendOutcome;

    let muted_json = json!({
        "delivered": false,
        "status": "muted_for_agent",
        "source": "ext-source",
        "agentId": "a_sentinel"
    });
    let parsed: NotificationSendOutcome = serde_json::from_value(muted_json).unwrap();
    assert_eq!(
        parsed,
        NotificationSendOutcome::Muted {
            delivered: false,
            status: "muted_for_agent".into(),
            source: "ext-source".into(),
            agent_id: "a_sentinel".into(),
        }
    );

    let delivered_json = json!({
        "messageId": "m_123456"
    });
    let parsed_ack: NotificationSendOutcome = serde_json::from_value(delivered_json).unwrap();
    assert!(matches!(parsed_ack, NotificationSendOutcome::Delivered(_)));
}

#[tokio::test]
async fn exact_name_wins_over_case_insensitive_and_ambiguous_casing_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    // Durable agents Sam (proj-a) and sam (proj-b) with NO sessions.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_sam_upper".into(),
            name: Some("Sam".into()),
            project: "proj-a".into(),
            role: None,
            tier: Some("agent".into()),
            default_harness: Some("codex".into()),
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_sam_lower".into(),
            name: Some("sam".into()),
            project: "proj-b".into(),
            role: None,
            tier: Some("agent".into()),
            default_harness: Some("codex".into()),
            owner: None,
        })
        .await
        .unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    // Exact names resolve deterministically across global and cross-project lookups.
    assert_eq!(
        nexus::daemon::jobs_brief::resolve_durable_target_agent(&state, None, "Sam")
            .await
            .map(|a| a.agent_id)
            .as_deref(),
        Some("a_sam_upper")
    );
    assert_eq!(
        nexus::daemon::jobs_brief::resolve_durable_target_agent(&state, Some("proj-b"), "Sam")
            .await
            .map(|a| a.agent_id)
            .as_deref(),
        Some("a_sam_upper")
    );
    assert_eq!(
        nexus::daemon::jobs_brief::resolve_durable_target_agent(&state, None, "sam")
            .await
            .map(|a| a.agent_id)
            .as_deref(),
        Some("a_sam_lower")
    );
    // Ambiguous casing "SAM" must return None everywhere (project-specific callers cannot each claim one).
    for proj in [None, Some("proj-a"), Some("proj-b")] {
        assert!(
            nexus::daemon::jobs_brief::resolve_durable_target_agent(&state, proj, "SAM")
                .await
                .is_none(),
            "expected ambiguous SAM to return None for project={proj:?}"
        );
    }
}

#[tokio::test]
async fn notify_auto_prefers_thread_over_different_case_muted_agent_and_reports_exact_collision() {
    use nexus_contracts::{
        HarnessId, Kind, NotifySendRequest, NotifyTarget, RegisterRequest, ThreadId,
    };
    use nexus_store::command_kinds;
    use nexus_store::repos::{CommandIntents, NewCommandIntent, Threads};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());
    let sender = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("sender".into()),
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "hs_sender_auto".into(),
            project: "default".into(),
            client_key: "ck_sender_auto".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Admin,
            kind: Some(Kind::Human),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    register_agent(&store, "a_sam_upper", "Sam").await;
    let sender_id = sender
        .agent_id
        .as_ref()
        .map(|id| id.0.as_str())
        .unwrap_or(&sender.session_id.0);
    Threads::new(&store)
        .create(&ThreadId("th_sam".into()), "sam", "default", sender_id)
        .await
        .unwrap();
    JobReceiverPrefs::new(&store)
        .set_enabled("ext-auto", "a_sam_upper", false, "operator", now_ms())
        .await
        .unwrap();

    let req1 = NotifySendRequest {
        target: NotifyTarget::Auto {
            value: "sam".into(),
        },
        body: "thread notice".into(),
        source: Some("ext-auto".into()),
        idempotency_key: Some("idem-auto-thread".into()),
        quiet: false,
    };
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_auto_thread".into(),
            kind: command_kinds::notification::SEND.into(),
            project: "default".into(),
            caller_name: "sender".into(),
            caller_session_id: Some(sender.session_id.0.clone()),
            caller_agent_id: sender.agent_id.as_ref().map(|id| id.0.clone()),
            caller_runtime_id: Some(sender.session_id.0.clone()),
            caller_client_key: Some("ck_sender_auto".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: req1.idempotency_key.clone(),
            request_json: serde_json::to_string(&req1).unwrap(),
            created_at: 1,
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(&state)
        .await
        .unwrap());
    let row1 = CommandIntents::new(&state.store)
        .get("cmd_auto_thread")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row1.status, "done",
        "expected thread notify to succeed, err={:?}",
        row1.error_json
    );
    let res1: Value = serde_json::from_str(row1.result_json.as_deref().unwrap()).unwrap();
    assert!(
        res1.get("messageId").is_some(),
        "expected thread delivery, got {res1}"
    );
    assert_ne!(
        res1.get("status").and_then(Value::as_str),
        Some("muted_for_agent")
    );
    assert!(JobReceiverPrefs::new(&store)
        .list_stats_for_agent("a_sam_upper")
        .await
        .unwrap()
        .is_empty());

    // Exact same-spelling collision (muted agent "sam" + thread "sam") must fail ambiguous.
    register_agent(&store, "a_sam_lower", "sam").await;
    JobReceiverPrefs::new(&store)
        .set_enabled("ext-auto", "a_sam_lower", false, "operator", now_ms())
        .await
        .unwrap();
    let req2 = NotifySendRequest {
        target: NotifyTarget::Auto {
            value: "sam".into(),
        },
        body: "ambiguous notice".into(),
        source: Some("ext-auto".into()),
        idempotency_key: Some("idem-auto-ambiguous".into()),
        quiet: false,
    };
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_auto_ambiguous".into(),
            kind: command_kinds::notification::SEND.into(),
            project: "default".into(),
            caller_name: "sender".into(),
            caller_session_id: Some(sender.session_id.0.clone()),
            caller_agent_id: sender.agent_id.as_ref().map(|id| id.0.clone()),
            caller_runtime_id: Some(sender.session_id.0.clone()),
            caller_client_key: Some("ck_sender_auto".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: req2.idempotency_key.clone(),
            request_json: serde_json::to_string(&req2).unwrap(),
            created_at: 2,
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(&state)
        .await
        .unwrap());
    let row2 = CommandIntents::new(&state.store)
        .get("cmd_auto_ambiguous")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row2.status, "failed",
        "expected ambiguity failure, got {row2:?}"
    );
    let err2 = row2.error_json.unwrap_or_default().to_ascii_lowercase();
    assert!(
        err2.contains("ambiguous"),
        "expected ambiguity error, got {err2}"
    );
    assert!(JobReceiverPrefs::new(&store)
        .list_stats_for_agent("a_sam_lower")
        .await
        .unwrap()
        .is_empty());
}

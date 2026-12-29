use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus::daemon::jobs::{execute_due_job, now_ms};
use nexus::daemon::routing;
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, Request, RequestId, SessionId, Tier};
use nexus_store::repos::scheduled_jobs::ScheduledJobs;
use nexus_store::Store;
use serde_json::json;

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

fn rpc(id: i64, method: &str, params: serde_json::Value) -> Request {
    Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::Num(id)),
        method: method.into(),
        params: Some(params),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_reminder_persists_across_reopen_and_enforces_misfire_and_auth() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    // 1. Reject inline secret
    let bad = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            1,
            "jobs.create",
            json!({
                "name": "Bad job",
                "target": "coordinator",
                "message": "Bearer supersecrettoken123456",
                "scheduleKind": "interval",
                "intervalSecs": 60
            }),
        ),
    )
    .await;
    assert!(bad.error.is_some(), "inline secret must be rejected");

    // 2. Create a valid interval reminder in Asia/Singapore
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Hourly review",
                "target": "coordinator",
                "delivery": "wake",
                "message": "Review open tickets",
                "scheduleKind": "interval",
                "intervalSecs": 3600,
                "timeZone": "Asia/Singapore",
                "misfirePolicy": "skip"
            }),
        ),
    )
    .await;
    assert!(
        created.error.is_none(),
        "jobs.create failed: {:?}",
        created.error
    );
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Reopen the SQLite store to verify durability across restart
    drop(state);
    drop(store);
    let reopened_store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    reopened_store.migrate().await.unwrap();
    let reopened_state = AppState::wire(reopened_store.clone(), &Config::default());
    let listed = routing::route_request(
        &reopened_state,
        Some(operator_caller()),
        rpc(3, "jobs.list", json!({})),
    )
    .await;
    assert!(listed.error.is_none());
    let jobs = listed.result.unwrap()["jobs"].as_array().unwrap().clone();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["id"].as_str().unwrap(), job_id);

    // 4. Misfire with policy 'skip' skips missed run and advances next_run_at_ms
    let mut job = ScheduledJobs::new(&reopened_store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    let now = now_ms();
    job.next_run_at_ms = Some(now - 300_000); // 5 min in the past
    ScheduledJobs::new(&reopened_store)
        .update(&job)
        .await
        .unwrap();
    let status = execute_due_job(&reopened_state, &job, now, false)
        .await
        .unwrap();
    assert_eq!(status, "skipped");
    let after = ScheduledJobs::new(&reopened_store)
        .get(&job_id)
        .await
        .unwrap()
        .unwrap();
    assert!(after.next_run_at_ms.unwrap() > now);
    let runs = ScheduledJobs::new(&reopened_store)
        .list_runs(&job_id, 10)
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, "skipped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn due_reminder_reaches_the_thread_as_a_message() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());
    let made = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(1, "thread.new", json!({ "name": "reminders" })),
    )
    .await;
    assert!(made.error.is_none(), "thread.new failed: {:?}", made.error);
    let created = routing::route_request(
        &state,
        Some(operator_caller()),
        rpc(
            2,
            "jobs.create",
            json!({
                "name": "Stand-up",
                "target": "thread:reminders",
                "message": "Time for the stand-up",
                "scheduleKind": "once",
                "runAtMs": now_ms() + 60_000
            }),
        ),
    )
    .await;
    assert!(
        created.error.is_none(),
        "jobs.create failed: {:?}",
        created.error
    );
    let job_id = created.result.unwrap()["job"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let jobs = ScheduledJobs::new(&store);
    let job = jobs.get(&job_id).await.unwrap().unwrap();
    let due = job.next_run_at_ms.unwrap();

    let status = execute_due_job(&state, &job, due, false).await.unwrap();

    let runs = jobs.list_runs(&job_id, 10).await.unwrap();
    assert_eq!(
        status, "ok",
        "the reminder was not sent: {:?}",
        runs[0].error
    );
    assert_eq!(runs.len(), 1);
    assert!(runs[0].message_id.is_some());
}

use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::routing::{
    route_request, wait_for_detached_restart_barrier,
    wait_for_detached_restart_barrier_with_timeouts,
};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentId, Caller, HarnessId, Kind, Locality, Presence, RegisterRequest, Request,
    RequestId, RestartRequest, SessionId, Tier,
};
use nexus_store::command_kinds;
use nexus_store::repos::{CommandIntents, NewCommandIntent, Sessions};
use nexus_store::Store;
use serde_json::json;

async fn wire_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn register_req(name: &str, key: &str, tier: Tier) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: HarnessId::new("claude").expect("valid harness id"),
        harness_session_id: format!("hs_{key}"),
        project: "default".into(),
        client_key: key.into(),
        runtime_credential: None,
        tier,
        kind: Some(Kind::Agent),
        locality: Locality::Local,
        access: None,
        role: None,
        cwd: Some("/work/test".into()),
    }
}

fn rpc_request(id: &str, method: &str, params: serde_json::Value) -> Request {
    Request {
        jsonrpc: "2.0".into(),
        id: Some(RequestId::Str(id.into())),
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

fn new_prompt_intent(id: &str, session_id: &SessionId, text: &str, created_at: i64) -> NewCommandIntent {
    NewCommandIntent {
        command_id: id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some("local-operator".into()),
        caller_agent_id: None,
        caller_runtime_id: None,
        caller_client_key: None,
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: json!({
            "expectedSessionId": session_id.0,
            "prompt": text,
            "clientMessageId": format!("msg_{id}"),
        })
        .to_string(),
        created_at,
    }
}

#[test]
fn restart_request_wire_compat_preserves_now_and_detached_defaults() {
    let legacy: RestartRequest = serde_json::from_value(json!({
        "sessionId": "s_legacy"
    }))
    .unwrap();
    assert_eq!(legacy.session_id.0, "s_legacy");
    assert!(!legacy.now);
    assert!(!legacy.detached);
    assert_eq!(legacy.caller_pid, None);

    let encoded = serde_json::to_value(&legacy).unwrap();
    assert_eq!(encoded.get("callerPid"), None);
    assert_eq!(encoded.get("detached"), None);
    assert_eq!(encoded.get("now"), None);

    let self_req = RestartRequest {
        session_id: SessionId("s_self".into()),
        launch_config: None,
        now: true,
        detached: true,
        caller_pid: Some(4242),
    };
    let roundtrip: RestartRequest =
        serde_json::from_value(serde_json::to_value(&self_req).unwrap()).unwrap();
    assert!(roundtrip.now);
    assert!(roundtrip.detached);
    assert_eq!(roundtrip.caller_pid, Some(4242));
}

#[tokio::test]
async fn detached_self_restart_waits_for_command_done_and_caller_exit_before_teardown() {
    let state = wire_state().await;
    let target = state
        .identity
        .register(register_req("self-agent", "ck_self", Tier::Agent))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    let now_ms = nexus_common::time::now();
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_self_restart".into(),
        kind: "harness.restart".into(),
        project: "default".into(),
        caller_name: "self-agent".into(),
        caller_session_id: Some(target.session_id.0.clone()),
        caller_agent_id: target.agent_id.as_ref().map(|a| a.0.clone()),
        caller_runtime_id: Some(target.session_id.0.clone()),
        caller_client_key: Some("ck_self".into()),
        caller_principal_id: None,
        caller_kind: Some("agent".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: json!({
            "sessionId": target.session_id.0,
            "now": true,
            "detached": true
        })
        .to_string(),
        created_at: now_ms,
    })
    .await
    .unwrap();
    // Claim the command so it starts non-terminal.
    let claimed = repo
        .claim_next_kind(now_ms, 60_000, "harness.restart")
        .await
        .unwrap()
        .expect("claimed restart command");
    assert_eq!(claimed.command_id, "cmd_self_restart");

    // Spawn a real short-lived process standing in for the invoking CLI.
    let mut child = std::process::Command::new("sleep")
        .arg("0.35")
        .spawn()
        .expect("spawn sleep");
    let child_pid = child.id();

    let state_clone = state.clone();
    let target_sid = target.session_id.clone();
    let barrier = tokio::spawn(async move {
        wait_for_detached_restart_barrier(
            &state_clone,
            "cmd_self_restart",
            &target_sid,
            Some(child_pid),
        )
        .await
    });

    // While the command is still non-terminal, barrier must remain blocked.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !barrier.is_finished(),
        "barrier released before command intent reached terminal state"
    );

    // Complete the command row; barrier must STILL wait for the live CLI child to exit.
    repo.mark_done("cmd_self_restart", "{\"scheduled\":true}", now_ms + 80)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !barrier.is_finished(),
        "barrier released while invoking CLI PID was still alive"
    );

    let start_wait = Instant::now();
    let status = child.wait().expect("wait sleep");
    assert!(status.success());
    let ready = tokio::time::timeout(Duration::from_secs(2), barrier)
        .await
        .expect("barrier timed out after CLI exit")
        .expect("barrier panicked");
    assert!(ready, "barrier must return true once command is done and CLI exited");
    assert!(
        start_wait.elapsed() < Duration::from_secs(2),
        "barrier waited too long after CLI exit"
    );

    // Slow/still-alive CLI past exit deadline MUST return false (never kill caller).
    let mut slow_child = std::process::Command::new("sleep")
        .arg("10")
        .spawn()
        .expect("spawn slow sleep");
    let slow_ready = wait_for_detached_restart_barrier_with_timeouts(
        &state,
        "cmd_self_restart",
        &target.session_id,
        Some(slow_child.id()),
        Duration::from_millis(200),
        Duration::from_millis(120),
    )
    .await;
    let _ = slow_child.kill();
    let _ = slow_child.wait();
    assert!(!slow_ready, "barrier must abort teardown while CLI is still alive");

    // Errored command intent (`status = 'error'`) MUST return false (never tear down after failure).
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE command_intents SET status = 'error' WHERE command_id = 'cmd_self_restart'",
            (),
        )
        .await
        .unwrap();
    let failed_ready = wait_for_detached_restart_barrier_with_timeouts(
        &state,
        "cmd_self_restart",
        &target.session_id,
        None,
        Duration::from_millis(200),
        Duration::from_millis(120),
    )
    .await;
    assert!(!failed_ready, "barrier must abort teardown when command errored");

    // Missing expected command intent MUST return false (never treat absent row as done).
    let missing_ready = wait_for_detached_restart_barrier_with_timeouts(
        &state,
        "cmd_does_not_exist",
        &target.session_id,
        None,
        Duration::from_millis(200),
        Duration::from_millis(120),
    )
    .await;
    assert!(!missing_ready, "barrier must abort teardown when expected intent is missing");

    // Empty command_id MUST return false (never skip the intent check).
    let empty_ready = wait_for_detached_restart_barrier_with_timeouts(
        &state,
        "",
        &target.session_id,
        None,
        Duration::from_millis(200),
        Duration::from_millis(120),
    )
    .await;
    assert!(!empty_ready, "barrier must abort teardown when command_id is empty");

    // `route_request` MUST reject detached restart without a durable request id.
    let no_id_resp = route_request(
        &state,
        Some(operator_caller()),
        Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "restart".into(),
            params: Some(json!({
                "sessionId": target.session_id.0,
                "now": true,
                "detached": true
            })),
        },
    )
    .await;
    assert_eq!(
        no_id_resp.error.as_ref().map(|e| e.code),
        Some(codes::INVALID_PARAMS),
        "detached restart with missing id must be rejected: {no_id_resp:?}"
    );

    // Real worker dispatch (`command_worker::process_next`) MUST pass `row.command_id` through
    // to `route_restart` so detached restarts do not fail with missing id or skip the barrier.
    let mut dead_cli = std::process::Command::new("true").spawn().unwrap();
    let _ = dead_cli.wait().unwrap();
    let dead_pid = dead_cli.id();
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_worker_detached".into(),
        kind: "harness.restart".into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some("local-operator".into()),
        caller_agent_id: None,
        caller_runtime_id: None,
        caller_client_key: None,
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: json!({
            "sessionId": target.session_id.0,
            "now": true,
            "detached": true,
            "callerPid": dead_pid
        })
        .to_string(),
        created_at: now_ms + 100,
    })
    .await
    .unwrap();
    let processed = nexus::daemon::command_worker::process_next(&state)
        .await
        .expect("worker process_next");
    assert!(processed, "worker must claim and execute harness.restart");
    let worker_row = repo
        .get("cmd_worker_detached")
        .await
        .unwrap()
        .expect("worker row present");
    assert_eq!(
        worker_row.status, "done",
        "worker must succeed with durable command_id passed to detached restart: {worker_row:?}"
    );
    let worker_result: serde_json::Value =
        serde_json::from_str(worker_row.result_json.as_deref().unwrap_or("{}")).unwrap();
    assert_eq!(worker_result["scheduled"], json!(true));
}

#[tokio::test]
async fn forced_restart_fence_blocks_claims_defers_delivery_and_stop_wins() {
    let state = wire_state().await;
    let target = state
        .identity
        .register(register_req("worker-agent", "ck_worker", Tier::Agent))
        .await
        .unwrap();
    let sid = target.session_id.clone();
    let repo = CommandIntents::new(&state.store);
    let now_ms = nexus_common::time::now();

    // Enqueue one prompt and claim it BEFORE restart begins (in-flight delivery).
    repo.insert_pending(new_prompt_intent("p_inflight", &sid, "first", now_ms))
        .await
        .unwrap();
    let epoch0 = state.stop_fence_epoch_for_test(&sid.0);
    let claimed_inflight = repo
        .claim_next_ready_harness_prompt(now_ms, 60_000, &[])
        .await
        .unwrap()
        .expect("in-flight prompt claimed");
    assert_eq!(claimed_inflight.command_id, "p_inflight");

    // Acquire the non-destructive restart fence (same guard switch_runtime_mode_inner holds
    // across teardown and respawn when force_now == true).
    let restart_guard = state.begin_session_restart_fence_for_test(&sid.0);
    let (idle_epoch, in_flight, tripped, defer_for_restart) =
        state.stop_fence_snapshot_for_test(&sid.0, epoch0);
    assert_eq!(idle_epoch, None, "restart fence must block new session claims");
    assert!(in_flight, "restart fence must exclude session from global claims");
    assert!(
        tripped,
        "restart fence must block in-flight deliveries before writing to dying runtime"
    );
    assert!(
        defer_for_restart,
        "restart fence must defer (not drop/interrupt) in-flight deliveries"
    );

    // Enqueue a second message during teardown; global claim using in_flight_sessions skips it.
    repo.insert_pending(new_prompt_intent("p_queued", &sid, "second", now_ms + 1))
        .await
        .unwrap();
    let busy = state.stop_fence_in_flight_sessions_for_test();
    assert!(
        repo.claim_next_ready_harness_prompt(now_ms + 2, 60_000, &busy)
            .await
            .unwrap()
            .is_none(),
        "queued mail must stay pending while restart fence is held"
    );

    // Release the already-claimed in-flight prompt via shutdown-retry path, preserving it.
    assert!(repo
        .release_claim_for_shutdown_retry(
            &claimed_inflight.command_id,
            claimed_inflight.claimed_at.unwrap()
        )
        .await
        .unwrap());

    // Dropping the restart fence releases exclusion without bumping the Stop epoch, so BOTH
    // messages remain queued and become immediately claimable in order.
    drop(restart_guard);
    let (idle_after, in_flight_after, tripped_after, defer_after) =
        state.stop_fence_snapshot_for_test(&sid.0, epoch0);
    assert_eq!(idle_after, Some(epoch0));
    assert!(!in_flight_after);
    assert!(!tripped_after);
    assert!(!defer_after);

    let first_again = repo
        .claim_next_ready_harness_prompt(now_ms + 3, 60_000, &[])
        .await
        .unwrap()
        .expect("first prompt preserved");
    assert_eq!(first_again.command_id, "p_inflight");
    // Per-session ordering allows only one claimed prompt per session at a time.
    repo.mark_done(&first_again.command_id, "{}", now_ms + 3)
        .await
        .unwrap();
    let second = repo
        .claim_next_ready_harness_prompt(now_ms + 4, 60_000, &[])
        .await
        .unwrap()
        .expect("second prompt preserved");
    assert_eq!(second.command_id, "p_queued");

    // Overlapping operator Stop MUST take precedence over restart defer.
    let restart_guard2 = state.begin_session_restart_fence_for_test(&sid.0);
    let stop_guard = state.begin_session_stop_for_test(&sid.0);
    let (_, _, tripped_overlap, defer_overlap) =
        state.stop_fence_snapshot_for_test(&sid.0, epoch0);
    assert!(tripped_overlap);
    assert!(
        !defer_overlap,
        "operator Stop must override restart defer when both overlap"
    );
    drop(stop_guard);
    let (_, _, tripped_after_stop, defer_after_stop) =
        state.stop_fence_snapshot_for_test(&sid.0, epoch0);
    assert!(tripped_after_stop);
    assert!(
        !defer_after_stop,
        "bumped Stop epoch must stay non-deferred even after Stop guard drops"
    );
    drop(restart_guard2);
}

#[tokio::test]
async fn route_restart_enforces_caller_tiers_with_gateway_off() {
    let state = wire_state().await;
    let target = state
        .identity
        .register(register_req("target-agent", "ck_target", Tier::Agent))
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_presence(&target.session_id, Presence::Offline)
        .await
        .unwrap();

    let admin_agent = state
        .identity
        .register(register_req("admin-agent", "ck_admin_agent", Tier::Admin))
        .await
        .unwrap();
    let ordinary_agent = state
        .identity
        .register(register_req("plain-agent", "ck_plain_agent", Tier::Agent))
        .await
        .unwrap();

    let params = json!({
        "sessionId": target.session_id.0,
        "now": false,
        "detached": true
    });

    // Ordinary agent refused.
    let resp = route_request(
        &state,
        Some(Caller {
            agent_id: ordinary_agent.agent_id.clone(),
            session: ordinary_agent.session_id.clone(),
            name: "plain-agent".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        rpc_request("r_agent", "restart", params.clone()),
    )
    .await;
    assert_eq!(resp.error.unwrap().code, codes::UNAUTHORIZED);

    // Tier::System refused (messaging reach only).
    let resp = route_request(
        &state,
        Some(Caller {
            agent_id: None,
            session: SessionId("sys-svc".into()),
            name: "sys-svc".into(),
            project: "default".into(),
            tier: Tier::System,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        rpc_request("r_system", "restart", params.clone()),
    )
    .await;
    assert_eq!(resp.error.unwrap().code, codes::UNAUTHORIZED);

    // Unverified Tier::Admin caller with agent session but no agent_id refused.
    let resp = route_request(
        &state,
        Some(Caller {
            agent_id: None,
            session: ordinary_agent.session_id.clone(),
            name: "spoofed".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        rpc_request("r_unverified", "restart", params.clone()),
    )
    .await;
    assert_eq!(resp.error.unwrap().code, codes::UNAUTHORIZED);

    // Local human operator allowed (Gateway completely off).
    let resp = route_request(
        &state,
        Some(operator_caller()),
        rpc_request("r_operator", "restart", params.clone()),
    )
    .await;
    assert!(resp.error.is_none(), "operator rejected: {:?}", resp.error);
    let val = resp.result.unwrap();
    assert_eq!(val["scheduled"], true);
    assert_eq!(val["sessionId"], target.session_id.0);
    assert_eq!(val["now"], false);

    // DB-verified local Tier::Admin agent allowed with --now detached.
    let now_params = json!({
        "sessionId": target.session_id.0,
        "now": true,
        "detached": true
    });
    let resp = route_request(
        &state,
        Some(Caller {
            agent_id: admin_agent.agent_id.as_ref().map(|a| AgentId(a.0.clone())),
            session: admin_agent.session_id.clone(),
            name: "admin-agent".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        rpc_request("r_admin_agent", "restart", now_params),
    )
    .await;
    assert!(
        resp.error.is_none(),
        "admin agent rejected: {:?}",
        resp.error
    );
    let val = resp.result.unwrap();
    assert_eq!(val["scheduled"], true);
    assert_eq!(val["now"], true);

    // Synchronous restart of a missing session returns NotFound directly with no Gateway.
    let resp = route_request(
        &state,
        Some(operator_caller()),
        rpc_request(
            "r_missing",
            "restart",
            json!({
                "sessionId": "s_does_not_exist",
                "now": true,
                "detached": false
            }),
        ),
    )
    .await;
    assert_eq!(resp.error.unwrap().code, codes::NOT_FOUND);
}

#[tokio::test]
async fn restart_fence_prevents_dlq_during_transient_runtime_stop() {
    let state = wire_state().await;
    let target = state
        .identity
        .register(register_req("dlq-agent", "ck_dlq", Tier::Agent))
        .await
        .unwrap();
    let sid = target.session_id.clone();
    let repo = CommandIntents::new(&state.store);
    let now_ms = nexus_common::time::now();
    repo.insert_pending(new_prompt_intent("p_during_restart", &sid, "hello", now_ms))
        .await
        .unwrap();

    // Simulate the transient teardown window of `harness.restart` where `agent_runtimes.active = 0`
    // while the non-destructive restart fence is held.
    state
        .store
        .conn
        .execute(
            "UPDATE agent_runtimes SET active = 0 WHERE runtime_id = ?1",
            [sid.0.as_str()],
        )
        .await
        .unwrap();
    let restart_guard = state.begin_session_restart_fence_for_test(&sid.0);
    let restarting = state.stop_fence_restarting_sessions_for_test();
    assert_eq!(restarting, vec![sid.0.clone()]);

    let dlq_during = repo
        .dead_letter_undeliverable_prompt_steers_excluding(
            now_ms + 100,
            CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS,
            &restarting,
        )
        .await
        .unwrap();
    assert!(
        dlq_during.is_empty(),
        "queued mail must NOT be dead-lettered during restart teardown: {dlq_during:?}"
    );
    let still_pending = repo.get("p_during_restart").await.unwrap().unwrap();
    assert_eq!(still_pending.status, "pending");

    // Mid-scan race: first check (during scan) sees false so SQL observes active=0; second check
    // (revalidated under split-identity write lock before UPDATE) sees true -> MUST NOT DLQ.
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let dlq_mid_scan = repo
        .dead_letter_undeliverable_prompt_steers_if(
            now_ms + 150,
            CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS,
            |s| {
                if s != sid.0 {
                    return false;
                }
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 1
            },
        )
        .await
        .unwrap();
    assert!(
        dlq_mid_scan.is_empty(),
        "restart acquired mid-scan must prevent DLQ commit: {dlq_mid_scan:?}"
    );
    assert!(
        calls.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "DLQ sweep must revalidate is_restarting under the write lock"
    );
    assert_eq!(repo.get("p_during_restart").await.unwrap().unwrap().status, "pending");

    // Deterministic interleaving: hold `lock_identity_write()` while `dead_letter_..._if` scans
    // `active = 0` with `is_restarting == false`, then flip `active = 1` under that same lock
    // before releasing it -> the atomic `EXISTS (... active = 0)` predicate MUST affect 0 rows
    // and leave `p_during_restart` pending.
    let lock_guard = state.store.lock_identity_write().await;
    let store_for_sweep = state.store.clone();
    let sweep_task = tokio::spawn(async move {
        CommandIntents::new(&store_for_sweep)
            .dead_letter_undeliverable_prompt_steers_if(
                now_ms + 195,
                CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS,
                |_| false,
            )
            .await
            .unwrap()
    });
    // Give the sweep task time to read `active = 0` and block on `lock_identity_write()`.
    tokio::time::sleep(Duration::from_millis(80)).await;
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active = 1 WHERE runtime_id = ?1",
            [sid.0.as_str()],
        )
        .await
        .unwrap();
    drop(lock_guard);
    let dlq_interleaved = sweep_task.await.unwrap();
    assert!(
        dlq_interleaved.is_empty(),
        "restart completing (active=1) before DLQ commit must NOT dead-letter mail: {dlq_interleaved:?}"
    );
    assert_eq!(
        repo.get("p_during_restart").await.unwrap().unwrap().status,
        "pending"
    );

    // Restore active=0 for the final real-stop check below.
    state
        .store
        .conn
        .execute(
            "UPDATE agent_runtimes SET active = 0 WHERE runtime_id = ?1",
            [sid.0.as_str()],
        )
        .await
        .unwrap();

    // Once the restart fence drops with the runtime still inactive (real stop), DLQ applies.
    drop(restart_guard);
    assert!(state.stop_fence_restarting_sessions_for_test().is_empty());
    let dlq_after = repo
        .dead_letter_undeliverable_prompt_steers_excluding(
            now_ms + 200,
            CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS,
            &[],
        )
        .await
        .unwrap();
    assert_eq!(dlq_after.len(), 1);
    assert_eq!(dlq_after[0].command_id, "p_during_restart");
}

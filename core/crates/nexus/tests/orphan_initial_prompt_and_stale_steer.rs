//! End-to-end regression tests for:
//! 1. Orphaned `initial_prompt_deliveries` from dead runtimes never blocking live runtimes and
//!    moving into the existing DLQ (`runtime_stopped`).
//! 2. Undelivered session chat prompts/steers moving to the existing DLQ after 1h (`undeliverable`)
//!    or immediately when the target runtime is dead (`runtime_stopped`), with Replay (`requeue`)
//!    and Dismiss (`purge` / Lens X) through the existing DLQ.
//! 3. Configurable retention defaults: 1h for prompt/steer DLQ, 24h for bus message DLQ.
//! 4. `agents_doctor` queue state parity with Lens (`command_intents`).

use std::sync::Arc;

use nexus::daemon::app::agents_doctor::AgentsDoctorRequest;
use nexus::daemon::app::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{Presence, SessionId};
use nexus_store::command_kinds;
use nexus_store::repos::inbox::{
    DeadLetterFilter, DeadLetterSelector, Inbox, DELIVERY_TIMEOUT_TTL_MS, PROMPT_STEER_DLQ_TTL_MS,
};
use nexus_store::repos::{
    AgentRuntimes, CommandIntents, InitialPromptDeliveries, InitialPromptInsert, NewAgentRuntime,
    NewCommandIntent, NewSession, Sessions,
};
use nexus_store::Store;
use serde_json::json;

async fn test_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(
        Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .expect("open store"),
    );
    store.migrate().await.expect("migrate");
    let state = AppState::wire(store, &Config::default());
    (dir, state)
}

async fn seed_runtime_and_session(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    name: &str,
    active: bool,
    presence: &str,
) {
    let sid = SessionId(session_id.into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some("agy".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{session_id}")),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .expect("create session");
    Sessions::new(&state.store)
        .set_agent_id(&sid, agent_id)
        .await
        .expect("set agent_id");
    let presence_enum = if presence == "online" {
        Presence::Online
    } else {
        Presence::Offline
    };
    Sessions::new(&state.store)
        .set_presence(&sid, presence_enum)
        .await
        .expect("set presence");
    AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "agy".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some(presence.into()),
            active,
        })
        .await
        .expect("create runtime");
}

async fn insert_turn_intent(
    state: &AppState,
    command_id: &str,
    kind: &str,
    agent_id: &str,
    target_session_id: &str,
    text: &str,
    created_at: i64,
) {
    let req = json!({
        "name": "runner",
        "agentId": agent_id,
        "expectedSessionId": target_session_id,
        "text": text,
        "clientMessageId": format!("lens:nexus:runner:{command_id}"),
    });
    CommandIntents::new(&state.store)
        .insert_pending_or_resume(NewCommandIntent {
            command_id: command_id.into(),
            kind: kind.into(),
            project: "default".into(),
            caller_name: "Operator User".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_kind: Some("local.human".into()),
            caller_tier: Some("admin".into()),
            caller_principal_id: None,
            idempotency_key: Some(format!("lens:nexus:runner:{command_id}")),
            request_json: req.to_string(),
            created_at,
        })
        .await
        .expect("insert turn intent");
}

#[tokio::test]
async fn retention_defaults_enforce_1h_prompt_steer_and_24h_bus_dlq_windows() {
    assert_eq!(PROMPT_STEER_DLQ_TTL_MS, 60 * 60 * 1_000);
    assert_eq!(DELIVERY_TIMEOUT_TTL_MS, 24 * 60 * 60 * 1_000);
}

#[tokio::test]
async fn dead_runtime_orphan_never_blocks_live_runtime_steer_and_active_initial_prompt_still_blocks() {
    let (_dir, state) = test_state().await;
    let ts = now();
    let agent_id = "a_runner";
    let dead_sid = "s_runner_dead";
    let live_sid = "s_runner_live";

    seed_runtime_and_session(&state, agent_id, dead_sid, "runner-old", false, "offline").await;
    seed_runtime_and_session(&state, agent_id, live_sid, "runner", true, "online").await;

    // Seed an orphaned `pending` initial prompt on the DEAD runtime (175h old).
    InitialPromptDeliveries::new(&state.store)
        .insert_pending_once(InitialPromptInsert {
            runtime_id: dead_sid.into(),
            agent_id: agent_id.into(),
            session_id: dead_sid.into(),
            harness: "agy".into(),
            template: "bootstrap".into(),
            rendered_prompt: "bootstrap".into(),
            client_message_id: format!("initial-prompt:{dead_sid}"),
            created_at_ms: ts - 175 * 3_600_000,
        })
        .await
        .expect("insert dead orphan initial prompt");

    // A fresh steer for the LIVE runtime must be claimed immediately despite the dead orphan.
    insert_turn_intent(
        &state,
        "cmd_live_1",
        command_kinds::harness::STEER,
        agent_id,
        live_sid,
        "ping live",
        ts,
    )
    .await;
    let claimed = CommandIntents::new(&state.store)
        .claim_next_ready_harness_command(ts, 30_000, command_kinds::harness::STEER)
        .await
        .expect("claim steer");
    assert_eq!(
        claimed.as_ref().map(|r| r.command_id.as_str()),
        Some("cmd_live_1"),
        "dead runtime orphan must never block a live runtime's next steer"
    );

    // Conversely, a pending initial prompt on the LIVE runtime itself MUST hold back steers
    // until accepted or stopped.
    InitialPromptDeliveries::new(&state.store)
        .insert_pending_once(InitialPromptInsert {
            runtime_id: live_sid.into(),
            agent_id: agent_id.into(),
            session_id: live_sid.into(),
            harness: "agy".into(),
            template: "bootstrap-live".into(),
            rendered_prompt: "bootstrap-live".into(),
            client_message_id: format!("initial-prompt:{live_sid}"),
            created_at_ms: ts,
        })
        .await
        .expect("insert live initial prompt");
    insert_turn_intent(
        &state,
        "cmd_live_2",
        command_kinds::harness::STEER,
        agent_id,
        live_sid,
        "wait for init",
        ts + 10,
    )
    .await;
    let held = CommandIntents::new(&state.store)
        .claim_next_ready_harness_command(ts + 10, 30_000, command_kinds::harness::STEER)
        .await
        .expect("claim while active initial prompt pending");
    assert!(
        held.is_none(),
        "active runtime's own pending initial prompt must still serialize subsequent steers"
    );

    // Stopping the runtime atomically marks its pending initial prompt failed (`runtime_stopped`)
    // AND surfaces it in the existing DLQ (`dlq_init_<runtime_id>`).
    AgentRuntimes::new(&state.store)
        .stop(live_sid)
        .await
        .expect("stop live runtime");
    let row = InitialPromptDeliveries::new(&state.store)
        .get(live_sid)
        .await
        .expect("get live initial prompt")
        .expect("row exists");
    assert_eq!(row.status, "failed");
    assert_eq!(row.error.as_deref(), Some("runtime_stopped"));
    let stop_dlq = Inbox::new(&state.store)
        .dead_letters(DeadLetterFilter {
            target: Some(agent_id.into()),
            since: None,
            limit: 10,
        })
        .await
        .expect("list dlq after clean stop");
    assert!(
        stop_dlq
            .iter()
            .any(|e| e.in_flight_id == format!("dlq_init_{live_sid}")),
        "clean runtime stop must surface pending initial prompt in DLQ: {:?}",
        stop_dlq.iter().map(|e| &e.in_flight_id).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn undeliverable_prompts_steers_and_orphans_move_to_existing_dlq_with_retry_dismiss_and_doctor_parity() {
    let (_dir, state) = test_state().await;
    let ts = now();
    let agent_id = "a_runner_dlq";
    let dead_sid = "s_runner_dlq_dead";
    let live_sid = "s_runner_dlq_live";

    seed_runtime_and_session(&state, agent_id, dead_sid, "runner-dlq-old", false, "offline").await;
    seed_runtime_and_session(&state, agent_id, live_sid, "runner-dlq", true, "online").await;

    // 1. Seed orphaned dead-runtime initial prompt + 2 stale (>1h) steers + 1 prompt targeting
    //    dead runtime (immediately undeliverable even at age 5s!) + 1 fresh live steer (10s).
    InitialPromptDeliveries::new(&state.store)
        .insert_pending_once(InitialPromptInsert {
            runtime_id: dead_sid.into(),
            agent_id: agent_id.into(),
            session_id: dead_sid.into(),
            harness: "agy".into(),
            template: "boot".into(),
            rendered_prompt: "boot".into(),
            client_message_id: format!("initial-prompt:{dead_sid}"),
            created_at_ms: ts - 175 * 3_600_000,
        })
        .await
        .expect("insert orphan");

    insert_turn_intent(
        &state,
        "cmd_stale_99h",
        command_kinds::harness::STEER,
        agent_id,
        live_sid,
        "you there?",
        ts - 99 * 3_600_000,
    )
    .await;
    insert_turn_intent(
        &state,
        "cmd_stale_2h",
        command_kinds::harness::PROMPT,
        agent_id,
        live_sid,
        "still waiting?",
        ts - 2 * 3_600_000,
    )
    .await;
    insert_turn_intent(
        &state,
        "cmd_dead_target_5s",
        command_kinds::harness::STEER,
        agent_id,
        dead_sid,
        "to dead runtime",
        ts - 5_000,
    )
    .await;
    insert_turn_intent(
        &state,
        "cmd_fresh_10s",
        command_kinds::harness::STEER,
        agent_id,
        live_sid,
        "fresh nudge",
        ts - 10_000,
    )
    .await;

    // Doctor must report the exact same queued command count & orphan discrepancy as Lens.
    let doc_before = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("runner-dlq".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor before reconciliation");
    assert_eq!(doc_before.agents.len(), 1);
    let entry = &doc_before.agents[0];
    assert_eq!(entry.queued_commands, 4);
    assert_eq!(entry.pending_deliveries, 4);
    assert_eq!(entry.orphaned_initial_prompts, 1);
    assert!(entry.oldest_queued_command_age_ms.unwrap_or(0) >= 98 * 3_600_000);
    assert!(entry.discrepancies.iter().any(|d| d == "orphaned_initial_prompts:1"));
    assert!(entry.discrepancies.iter().any(|d| d == "stale_queued_commands:4"));

    // 2. Reconcile into existing DLQ: stale (>1h) + dead-target intents first, then dead orphans.
    let moved = CommandIntents::new(&state.store)
        .dead_letter_undeliverable_prompt_steers(ts, CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS)
        .await
        .expect("dead-letter undeliverable prompt/steers");
    assert_eq!(moved.len(), 3, "2 stale (>1h) + 1 dead-target (5s) must move to DLQ");
    for row in &moved {
        assert_eq!(row.status, "error");
        let err: serde_json::Value =
            serde_json::from_str(row.error_json.as_deref().unwrap_or("{}")).expect("err json");
        assert_eq!(err["code"], -32004);
        assert_eq!(err["dlqInFlightId"], format!("dlq_{}", row.command_id));
        if row.command_id == "cmd_dead_target_5s" {
            assert_eq!(err["reason"], "runtime_stopped");
        } else {
            assert_eq!(err["reason"], "undeliverable");
        }
    }

    let orphans = InitialPromptDeliveries::new(&state.store)
        .fail_orphaned_for_stopped_runtimes(ts)
        .await
        .expect("dead-letter orphaned initial prompt");
    assert_eq!(orphans, 1);

    // 3. Existing DLQ (`Inbox::dead_letters`) now holds all 4 entries (3 prompts/steers + 1 orphan).
    let dlq = Inbox::new(&state.store)
        .dead_letters(DeadLetterFilter {
            target: Some(agent_id.into()),
            since: None,
            limit: 20,
        })
        .await
        .expect("list dlq");
    assert_eq!(dlq.len(), 4, "all 4 undeliverable items must live in the existing DLQ");

    // 4. Synthetic DLQ message rows must use `kind = 'notification'` and valid JSON Provenance
    //    (never leaking into DM queries or breaking Provenance decoding).
    let mut msg_rows = state
        .store
        .conn
        .query(
            "SELECT kind, provenance FROM messages WHERE message_id = 'dlq_msg_cmd_stale_99h'",
            (),
        )
        .await
        .expect("query synthetic dlq message");
    let msg_row = msg_rows
        .next()
        .await
        .expect("next row")
        .expect("synthetic message exists");
    let msg_kind: String = msg_row.get(0).expect("kind");
    let msg_prov: String = msg_row.get(1).expect("provenance");
    assert_eq!(msg_kind, "notification");
    let parsed_prov: nexus_contracts::Provenance =
        serde_json::from_str(&msg_prov).expect("valid JSON Provenance");
    assert_eq!(parsed_prov.kind, nexus_contracts::Kind::Notification);

    // Retrying an `initial_prompt` DLQ row must fail cleanly rather than falling through to bus DM.
    let init_retry_err = Inbox::new(&state.store)
        .requeue_dead_letters(DeadLetterSelector::InFlightId(format!(
            "dlq_init_{dead_sid}"
        )))
        .await
        .expect_err("initial_prompt DLQ entry must not retry into bus DM");
    assert!(
        init_retry_err.to_string().contains("initial_prompt"),
        "unexpected error: {init_retry_err}"
    );

    // Dismiss (`X` -> `purge_dead_letters`) removes `dlq_cmd_stale_99h` cleanly from DLQ.
    let dismissed = Inbox::new(&state.store)
        .purge_dead_letters(DeadLetterSelector::InFlightId("dlq_cmd_stale_99h".into()))
        .await
        .expect("dismiss dlq entry");
    assert_eq!(dismissed.count, 1);

    // 5. Retry (`requeue_dead_letters`) on `dlq_cmd_dead_target_5s` strips stale
    //    `expectedSessionId` so it doesn't immediately bounce back into DLQ on the next sweep!
    let retried_dead = Inbox::new(&state.store)
        .requeue_dead_letters(DeadLetterSelector::InFlightId(
            "dlq_cmd_dead_target_5s".into(),
        ))
        .await
        .expect("retry dead-target dlq entry");
    assert_eq!(retried_dead.count, 1);
    let requeued_dead_cmd = CommandIntents::new(&state.store)
        .get("cmd_dead_target_5s")
        .await
        .expect("get requeued dead-target cmd")
        .expect("cmd exists");
    let requeued_dead_req: serde_json::Value =
        serde_json::from_str(&requeued_dead_cmd.request_json).expect("request_json");
    assert!(
        requeued_dead_req.get("expectedSessionId").is_none(),
        "retrying a runtime_stopped command_intent must strip dead expectedSessionId: {requeued_dead_req}"
    );

    // Retry (`requeue_dead_letters`) on `dlq_cmd_stale_2h` resets the command_intent to
    // `pending` with a fresh clock and removes the DLQ row (never double-sending as bus DM).
    let retried = Inbox::new(&state.store)
        .requeue_dead_letters(DeadLetterSelector::InFlightId("dlq_cmd_stale_2h".into()))
        .await
        .expect("retry dlq entry");
    assert_eq!(retried.count, 1);
    let requeued_cmd = CommandIntents::new(&state.store)
        .get("cmd_stale_2h")
        .await
        .expect("get requeued cmd")
        .expect("cmd exists");
    assert_eq!(requeued_cmd.status, "pending");
    assert_eq!(requeued_cmd.attempts, 0);
    assert!(requeued_cmd.error_json.is_none());

    // 6. Only the fresh steer is claimed on the steer lane; the dismissed 99h steer never fires.
    let next = CommandIntents::new(&state.store)
        .claim_next_ready_harness_command(ts, 30_000, command_kinds::harness::STEER)
        .await
        .expect("claim next steer");
    assert_eq!(
        next.as_ref().map(|r| r.command_id.as_str()),
        Some("cmd_fresh_10s")
    );

    // 7. Doctor reflects 0 orphans and zero stale discrepancies.
    let doc_after = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("runner-dlq".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor after reconciliation");
    let after_entry = &doc_after.agents[0];
    assert_eq!(after_entry.orphaned_initial_prompts, 0);
    assert!(
        !after_entry
            .discrepancies
            .iter()
            .any(|d| d.starts_with("orphaned_initial_prompts:") || d.starts_with("stale_queued_commands:")),
        "discrepancies should clear after DLQ reconciliation: {:?}",
        after_entry.discrepancies
    );
}

use nexus_store::repos::{
    DaemonState, PromptCommandOutcome, StartupReviveCandidate,
    StartupReviveCandidateState as Recovery, StartupReviveState,
};

async fn recovery(state: &AppState, phase: Recovery) {
    let daemon = DaemonState::new(&state.store);
    daemon.set_boot_epoch("boot_test", now()).await.unwrap();
    daemon
        .update_startup_revive_state("recover", now(), |plan| {
            *plan = Some(StartupReviveState {
                boot_epoch: "boot_test".into(),
                candidates: vec![StartupReviveCandidate {
                    runtime_id: "s_runner".into(),
                    session_id: "s_runner".into(),
                    agent_id: "a_runner".into(),
                    harness: "agy".into(),
                    transport: "acp".into(),
                    state: phase,
                    attempts: 0,
                    notice_status: Default::default(),
                    reason_code: None,
                    supervision: None,
                }],
            });
        })
        .await
        .unwrap();
}

async fn reopen(dir: &tempfile::TempDir) -> AppState {
    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    AppState::wire(Arc::new(store), &Config::default())
}

async fn accept_once(dir: &tempfile::TempDir, state: AppState) {
    let repo = CommandIntents::new(&state.store);
    let claim = repo
        .claim_next_ready_harness_prompt(now(), 30000, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.command_id, "cmd_recover");
    assert!(repo
        .mark_prompt_started_for_claim(&claim, now())
        .await
        .unwrap());
    assert!(repo
        .settle_prompt_claim(
            &claim,
            PromptCommandOutcome::AcceptedByTransport("{}"),
            now()
        )
        .await
        .unwrap());
    drop(state);
    let restarted = reopen(dir).await;
    assert!(CommandIntents::new(&restarted.store)
        .claim_next_ready_harness_prompt(now() + 60000, 30000, &[])
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn startup_recovery_preserves_prompt_until_runtime_returns_once() {
    let (dir, state) = test_state().await;
    seed_runtime_and_session(&state, "a_runner", "s_runner", "runner", false, "offline").await;
    recovery(&state, Recovery::Pending).await;
    insert_turn_intent(
        &state,
        "cmd_recover",
        command_kinds::harness::PROMPT,
        "a_runner",
        "s_runner",
        "hello",
        now(),
    )
    .await;
    drop(state);
    let state = reopen(&dir).await;
    let repo = CommandIntents::new(&state.store);
    for phase in [Recovery::Pending, Recovery::InProgress] {
        recovery(&state, phase).await;
        assert!(repo
            .dead_letter_undeliverable_prompt_steers(now(), PROMPT_STEER_DLQ_TTL_MS)
            .await
            .unwrap()
            .is_empty());
        assert!(repo
            .claim_next_ready_harness_prompt(now(), 30000, &[])
            .await
            .unwrap()
            .is_none());
        assert!(repo.claim_next(now(), 30000).await.unwrap().is_none());
        assert!(repo
            .dead_letter_undeliverable_prompt_steers(
                now() + PROMPT_STEER_DLQ_TTL_MS + 1,
                PROMPT_STEER_DLQ_TTL_MS
            )
            .await
            .unwrap()
            .is_empty());
    }
    AgentRuntimes::new(&state.store)
        .set_active("s_runner", true)
        .await
        .unwrap();
    recovery(&state, Recovery::Respawned).await;
    accept_once(&dir, state).await;
}

#[tokio::test]
async fn failed_recovery_keeps_retry_visible_until_a_live_target_exists() {
    let (dir, state) = test_state().await;
    seed_runtime_and_session(&state, "a_runner", "s_runner", "runner", false, "offline").await;
    recovery(&state, Recovery::Failed).await;
    insert_turn_intent(
        &state,
        "cmd_recover",
        command_kinds::harness::PROMPT,
        "a_runner",
        "s_runner",
        "hello",
        now(),
    )
    .await;
    let moved = CommandIntents::new(&state.store)
        .dead_letter_undeliverable_prompt_steers(now(), PROMPT_STEER_DLQ_TTL_MS)
        .await
        .unwrap();
    assert_eq!(moved.len(), 1);
    assert!(moved[0]
        .error_json
        .as_deref()
        .unwrap()
        .contains("runtime_stopped"));
    let selector = || DeadLetterSelector::InFlightId("dlq_cmd_recover".into());
    assert!(Inbox::new(&state.store)
        .requeue_dead_letters(selector())
        .await
        .is_err());
    drop(state);
    let state = reopen(&dir).await;
    AgentRuntimes::new(&state.store)
        .set_active("s_runner", true)
        .await
        .unwrap();
    recovery(&state, Recovery::Respawned).await;
    let inbox = Inbox::new(&state.store);
    assert_eq!(
        inbox.requeue_dead_letters(selector()).await.unwrap().count,
        1
    );
    assert_eq!(
        inbox.requeue_dead_letters(selector()).await.unwrap().count,
        0
    );
    drop(state);
    accept_once(&dir, reopen(&dir).await).await;
}

//! T-1147 integration tests: shared 4-step activity-based liveness & evidence-backed wedge check.

use std::sync::Arc;

use nexus::daemon::activity_liveness::{
    evaluate_activity_liveness, ActivitySnapshot, ActivityStatus,
};
use nexus::daemon::wedge_check::{
    evaluate_wedge_check, WedgeCheckOutcome, WedgeEvidence, DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    Presence, RuntimeSubagentKind, RuntimeSubagentSummary, SessionId,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;

async fn seed_agent(
    store: &Store,
    agent_id: &str,
    name: &str,
    sid: &SessionId,
    harness: &str,
    presence: Presence,
) {
    let presence_str = match presence {
        Presence::Online => "online",
        Presence::Busy => "busy",
        Presence::NeedsSetup => "needs_setup",
        Presence::Offline => "offline",
        Presence::NotResponding => "not_responding",
    };
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
            role: Some("dev".into()),
            tier: Some("standard".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: Some("dev".into()),
            tier: "standard".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{name}")),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(sid, agent_id)
        .await
        .unwrap();
    Sessions::new(store)
        .set_presence(sid, presence)
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some(presence_str.into()),
            active: true,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn four_step_activity_reconcile_across_proxy_bg_subagent_and_idle() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let sid = SessionId("s_t1147_claude".into());
    seed_agent(&store, "a_t1147_claude", "claude-worker", &sid, "claude", Presence::Online).await;

    let now = nexus_common::now();

    // Step 1: proxy request active -> busy
    state.activity_liveness.record_proxy_request_seen(&sid.0, now);
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy")
    );

    // Step 1 ends, Step 2: background task running -> stays busy
    state.activity_liveness.record_proxy_response_completed(&sid.0, now + 1000);
    state.subagents.upsert(
        &sid.0,
        Some("a_t1147_claude"),
        RuntimeSubagentSummary {
            id: "bg_1".into(),
            who: "shell".into(),
            kind: RuntimeSubagentKind::BackgroundProcess,
            task: Some("cargo test".into()),
            started_at: now,
            model: None,
            live: true,
        },
    );
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy")
    );

    // Step 2 ends, Step 3: subagent running -> stays busy
    state.subagents.clear_runtime(&sid.0);
    state.subagents.upsert(
        &sid.0,
        Some("a_t1147_claude"),
        RuntimeSubagentSummary {
            id: "sub_1".into(),
            who: "researcher".into(),
            kind: RuntimeSubagentKind::ClaudeSubagent,
            task: Some("audit".into()),
            started_at: now,
            model: None,
            live: true,
        },
    );
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy")
    );

    // Step 4: subagent finishes -> flips cleanly to online (idle)
    state.subagents.clear_runtime(&sid.0);
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("online")
    );
}

#[tokio::test]
async fn preserves_needs_setup_and_offline_and_supports_direct_non_proxy_sessions() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let sid_setup = SessionId("s_t1147_setup".into());
    let sid_offline = SessionId("s_t1147_offline".into());
    let sid_direct = SessionId("s_t1147_codex_direct".into());
    seed_agent(&store, "a_t1147_setup", "agy-setup", &sid_setup, "antigravity", Presence::NeedsSetup).await;
    seed_agent(&store, "a_t1147_offline", "claude-off", &sid_offline, "claude", Presence::Offline).await;
    seed_agent(&store, "a_t1147_direct", "codex-timber", &sid_direct, "codex", Presence::Online).await;

    let now = nexus_common::now();
    // Direct non-proxy Codex transcript/hook activity -> busy
    state.activity_liveness.record_transcript_or_hook_activity(&sid_direct.0, now);
    state.reconcile_activity_liveness_once().await;

    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid_setup).await.unwrap().unwrap().presence.as_deref(),
        Some("needs_setup"),
        "needs_setup must never be overwritten by activity check"
    );
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid_offline).await.unwrap().unwrap().presence.as_deref(),
        Some("offline"),
        "offline must never be overwritten by activity check"
    );
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid_direct).await.unwrap().unwrap().presence.as_deref(),
        Some("busy"),
        "direct non-proxy Codex session must show busy on recent transcript/hook activity"
    );

    // Explicit turn end clears direct activity -> online
    state.activity_liveness.record_turn_ended(&sid_direct.0, now + 500);
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid_direct).await.unwrap().unwrap().presence.as_deref(),
        Some("online")
    );
}

#[test]
fn wedge_check_requires_confirming_evidence_and_reports_plain_fact_otherwise() {
    assert_eq!(
        evaluate_activity_liveness(&ActivitySnapshot {
            proxy_request_active: false,
            tool_call_active: false,
            direct_transcript_or_hook_active: false,
            live_background_tasks: 0,
            live_subagents: 0,
        }),
        ActivityStatus::Idle
    );

    // Threshold alone with live process & healthy input -> plain fact, NO wedged diagnosis
    let unconfirmed = evaluate_wedge_check(WedgeEvidence {
        no_activity_secs: 720,
        threshold_secs: DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
        process_alive: true,
        accepting_input: Some(true),
        transcript_or_proxy_progressing: false,
        background_task_running: false,
        subagent_running: false,
    });
    match unconfirmed {
        WedgeCheckOutcome::NoActivityObserved { summary, .. } => {
            assert_eq!(summary, "no activity for 12 min");
        }
        other => panic!("expected NoActivityObserved, got {other:?}"),
    }

    // Confirmed dead input with no progress/bg/subagent -> ConfirmedWedged with evidence
    let confirmed = evaluate_wedge_check(WedgeEvidence {
        no_activity_secs: 720,
        threshold_secs: DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
        process_alive: true,
        accepting_input: Some(false),
        transcript_or_proxy_progressing: false,
        background_task_running: false,
        subagent_running: false,
    });
    match confirmed {
        WedgeCheckOutcome::ConfirmedWedged { summary, evidence, .. } => {
            assert!(summary.contains("wedged"));
            assert!(summary.contains("no activity for 12 min"));
            assert_eq!(evidence.accepting_input, Some(false));
        }
        other => panic!("expected ConfirmedWedged, got {other:?}"),
    }
}

#[tokio::test]
async fn parallel_tools_hooks_offline_clear_and_hung_proxy_wedge_reachability() {
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::WsEvent;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let sid = SessionId("s_t1147_r2".into());
    seed_agent(&store, "a_t1147_r2", "claude-r2", &sid, "claude", Presence::Online).await;

    // 1. Parallel PreToolUse hooks via subagents registry: 2 tools start, 1 finishes -> still busy
    state.subagents.record_hook_event(&sid.0, "PreToolUse", Some("t1"));
    state.subagents.record_hook_event(&sid.0, "PreToolUse", Some("t2"));
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy")
    );
    state.subagents.record_hook_event(&sid.0, "PostToolUse", Some("t1"));
    state.reconcile_activity_liveness_once().await;
    assert_eq!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().unwrap().presence.as_deref(),
        Some("busy"),
        "parallel sibling tool t2 still running must keep agent busy"
    );

    // 2. Offline AgentStatus clears activity_liveness state cleanly
    state
        .ws
        .emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
    assert!(
        state.activity_liveness.last_activity_ms(&sid.0).is_none(),
        "Presence::Offline must clear tracked activity_liveness state"
    );

    // 3. Hung proxy request at 350s (> 300s wedge threshold, < 900s proxy expiry) stays busy
    //    AND reports has_recent_progress == false so wedge check is reachable.
    let now = nexus_common::now();
    state.activity_liveness.record_proxy_request_seen(&sid.0, now - 350_000);
    let snap = state.activity_liveness.snapshot_for_session(&sid.0, now, false, true, 0, 0);
    assert_eq!(evaluate_activity_liveness(&snap), ActivityStatus::BusyModelOrTool);
    assert!(
        !state.activity_liveness.has_recent_progress(&sid.0, now),
        "hung open turn at 350s must NOT report recent progress"
    );
}

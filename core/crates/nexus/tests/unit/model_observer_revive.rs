//! Regression and control suite for R4: post-revive model observer re-attachment (`observerActive`).
//!
//! Covers all 5 diagnosed seams:
//! - Seam 1: Boot PTY adoption must activate runtime presence before attaching native model reporting.
//! - Seam 2: Headed Claude `--resume` must accept a single unambiguous rotated `SessionStart` after
//!   the pre-respawn offset (and tolerate historical corrupt hook bytes before that offset), while
//!   still failing closed on conflicting new `SessionStart` IDs.
//! - Seam 3: Transient SQLite/store errors in the Claude native forwarder loop must not permanently
//!   revoke live model reporting, while true session ambiguity still closes it fail-closed.
//! - Seam 4: Already-live headed revive short-circuits (Claude PTY, OpenCode plugin) and activity
//!   online restoration must re-attach a revoked model observer so `observerActive`, model, usage,
//!   and context all come back.
//! - Seam 5: Hermes gateway resume must succeed when the prior `model_report` had no `Observed`
//!   configured slot yet, while still failing closed on a conflicting backend.

use super::*;
use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::repos::AgentRuntimes;

struct KillAllGuard(crate::daemon::AppState);

impl Drop for KillAllGuard {
    fn drop(&mut self) {
        if let Some(supervisor) = self.0.pty_supervisor() {
            supervisor.kill_all();
        }
    }
}

fn assistant_row(session_id: &str, msg_id: &str, model: &str, input_tokens: u64) -> String {
    serde_json::json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": session_id,
        "message": {
            "type": "message",
            "role": "assistant",
            "id": msg_id,
            "model": model,
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": 30,
                "cache_read_input_tokens": 80,
                "cache_creation_input_tokens": 20,
                "output_tokens_details": { "thinking_tokens": 12 }
            },
            "content": []
        }
    })
    .to_string()
}

/// Seam 1: `adopt_active_pty_runtimes` previously spawned Claude/Antigravity native forwarders
/// BEFORE `mark_transport_present`, so `attach_claude_model_reporting` ran while the durable
/// runtime was still offline/unactivated and swallowed the failure, leaving `observerActive: false`.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam1_boot_adoption_materializes_online_before_claude_model_reporting_attaches() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("claude-adopt-order");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("adopted-native.jsonl");
    std::fs::write(&transcript, "").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "native-adopted",
            "transcript_path": transcript,
        })
        .to_string(),
    )
    .unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native-adopted".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(transcript.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    // Seed a passive bound PTY backend so `adopt_pty_backend` takes the existing-backend fast path
    // without spawning tmux, while `claude_completions` has an adoption owner ready.
    let supervisor = state.pty_supervisor().unwrap();
    supervisor
        .launch(
            &session,
            "cat",
            &format!("a_{}", session.0),
            Some("claude-adopt-order"),
            "default",
            "claude-adopt-order",
            "nexus",
            dir.path().to_str().unwrap(),
            portable_pty::PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();
    let owner = Arc::new(ClaudeTurnCompletion::for_adoption(Some(
        paths.hook_log_path.clone(),
    )));
    supervisor
        .claude_completions
        .lock()
        .unwrap()
        .insert(session.clone(), owner.clone());

    // Simulate boot state where runtime is still marked active=1, stopped_at=NULL, transport='pty',
    // but presence is 'offline' prior to `mark_transport_present`.
    store
        .conn
        .execute(
            "UPDATE sessions SET transport='pty', presence='offline' WHERE session_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET transport='pty', presence='offline', active=1, stopped_at=NULL WHERE runtime_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();

    // Enforce ordering: claiming a model observer MUST NOT happen before `mark_transport_present`
    // has materialized `agent_runtimes.presence = 'online'`.
    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER require_online_before_model_claim \
             BEFORE UPDATE OF model_observer_token ON agent_runtimes \
             WHEN NEW.model_observer_token IS NOT NULL AND OLD.presence != 'online' \
             BEGIN SELECT RAISE(ABORT, 'model observer claimed before runtime materialized online'); END;",
        )
        .await
        .unwrap();

    state.adopt_active_pty_runtimes().await;

    let claimed = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        claimed.model_observer_token.is_some(),
        "boot adoption must materialize runtime online BEFORE attaching Claude model reporting"
    );

    std::fs::write(
        &transcript,
        format!(
            "{}\n",
            assistant_row("native-adopted", "adopt-msg-1", "claude-adopted-model", 150)
        ),
    )
    .unwrap();
    let payload = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-adopted-model"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 150
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("adopted Claude runtime must report observerActive=true, model, and usage");
    assert_eq!(payload["modelReport"]["observerActive"], true);
    owner.invalidate();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

/// Seam 2: Headed Claude `--resume <old_id>` respawn must accept a single unambiguous rotated
/// `SessionStart` after the pre-respawn hook offset (and tolerate a historical malformed line
/// written before that offset), while still failing closed when two different new `SessionStart`
/// IDs appear after the offset.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam2_claude_resume_accepts_single_rotated_session_start_and_historical_corrupt_hook() {
    let dir = tempfile::tempdir().unwrap();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[("HOME", dir.path().to_str())]);
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("claude-rotated-resume");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    // Historical hooks.jsonl from prior run includes old SessionStart PLUS a truncated corrupt
    // line left behind when the previous process died.
    let old_transcript = paths.bridge_dir.join("old-root.jsonl");
    std::fs::write(&old_transcript, "").unwrap();
    let historical = format!(
        "{}\n{{\"event\":\"Stop\",\"truncated\":\n",
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "old-root",
            "transcript_path": old_transcript,
        })
    );
    std::fs::write(&paths.hook_log_path, &historical).unwrap();

    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("old-root".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(old_transcript.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .set_cursors(&session, Some(historical.len() as i64), None, None)
        .await
        .unwrap();

    // Capture the respawn binding BEFORE the new Claude process emits its fresh SessionStart.
    let supervisor = state.pty_supervisor().unwrap();
    let owner = supervisor
        .capture_claude_binding(
            &session,
            HeadedRuntimeKind::ClaudeNative,
            &["--resume".into(), "old-root".into()],
        )
        .expect("Claude resume capture must produce an owner");

    // Claude starts with `--resume old-root`, rotates to `rotated-root`, and writes a single
    // unambiguous fresh SessionStart after the pre-respawn offset.
    let rotated_transcript = paths.bridge_dir.join("rotated-root.jsonl");
    std::fs::write(&rotated_transcript, "").unwrap();
    let rotated_start = format!(
        "{}\n",
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "rotated-root",
            "transcript_path": rotated_transcript,
        })
    );
    std::fs::write(&paths.hook_log_path, format!("{historical}{rotated_start}")).unwrap();

    state
        .spawn_claude_native_forwarder_if_needed(&session)
        .await;

    let claimed = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        claimed.model_observer_token.is_some(),
        "single rotated SessionStart on Claude --resume must claim model reporting"
    );

    std::fs::write(
        &rotated_transcript,
        format!(
            "{}\n",
            assistant_row("rotated-root", "rot-msg-1", "claude-rotated-model", 240)
        ),
    )
    .unwrap();
    let payload = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-rotated-model"
                    && event.payload["modelReport"]["responseReported"]["observation"]
                        ["nativeSessionId"]
                        == "rotated-root"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 240
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("rotated Claude --resume must activate observerActive=true and report model + usage");
    assert_eq!(payload["modelReport"]["observerActive"], true);

    // Negative controls: two DIFFERENT fresh SessionStart IDs after pre-respawn offset must STILL
    // fail closed as ambiguous under BOTH strict `new()` and relaxed `for_resume()`.
    let conflict_hook = paths.bridge_dir.join("conflict-hooks.jsonl");
    std::fs::write(&conflict_hook, &historical).unwrap();
    let conflict_owner =
        ClaudeTurnCompletion::new(Some("old-root".into()), Some(conflict_hook.clone()));
    let resume_conflict_owner =
        ClaudeTurnCompletion::for_resume(Some("old-root".into()), Some(conflict_hook.clone()));
    let conflict_append = format!(
        "{historical}{}\n{}\n",
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "rotated-a",
            "transcript_path": paths.bridge_dir.join("a.jsonl"),
        }),
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "rotated-b",
            "transcript_path": paths.bridge_dir.join("b.jsonl"),
        })
    );
    std::fs::write(&conflict_hook, conflict_append).unwrap();
    let mut conflict_paths = paths.clone();
    conflict_paths.hook_log_path = conflict_hook;
    assert!(
        conflict_owner
            .capture_model_source(&conflict_paths, None)
            .is_err(),
        "two conflicting fresh SessionStart IDs must still fail closed as ambiguous under strict new()"
    );
    assert!(
        resume_conflict_owner
            .capture_model_source(&conflict_paths, None)
            .is_err(),
        "two conflicting fresh SessionStart IDs must still fail closed as ambiguous under for_resume()"
    );

    owner.invalidate();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

/// Seam 2B (R1): A delayed fresh rotated `SessionStart` arriving AFTER `spawn_claude_native_forwarder_if_needed`
/// must NOT have its unconfirmed `--resume old-root` seed eagerly pinned to `old-root`.
/// Tests both arrival-order mirrors (`fresh_after_attach = false` and `true`), preserves the
/// transcript byte-floor so pre-admission historical rows are never replayed, and verifies that
/// a delayed same-root confirmation also works while preserving its byte floor.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam2_claude_resume_delayed_post_attach_session_start_stays_pending_and_rotates() {
    for fresh_after_attach in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let _env = crate::cli::ambient::TestEnvGuard::new(&[("HOME", dir.path().to_str())]);
        let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
            store.clone(),
            &nexus_common::Config::default(),
            Some(GatewayStreamPublisher::new(128)),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let _cleanup = KillAllGuard(state.clone());

        let mut request = shared_activation_request("claude-delayed-rotation");
        request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
        let session = state.identity.register(request).await.unwrap().session_id;
        let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();

        let old = paths.bridge_dir.join("old.jsonl");
        let new = paths.bridge_dir.join("rotated.jsonl");
        let old_history_row = format!(
            "{}\n",
            assistant_row("old-root", "old-hist-msg", "stale-old-model", 11)
        );
        let new_history_row = format!(
            "{}\n",
            assistant_row("rotated-root", "rot-hist-msg", "stale-rotated-model", 22)
        );
        std::fs::write(&old, &old_history_row).unwrap();
        std::fs::write(&new, &new_history_row).unwrap();

        let history = format!(
            "{}\n",
            serde_json::json!({
                "event": "SessionStart",
                "session_id": "old-root",
                "transcript_path": old,
            })
        );
        let fresh = format!(
            "{}\n",
            serde_json::json!({
                "event": "SessionStart",
                "session_id": "rotated-root",
                "transcript_path": new,
            })
        );
        std::fs::write(&paths.hook_log_path, &history).unwrap();

        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some("old-root".into()),
                launch_cwd: dir.path().into(),
                transcript_path: Some(old.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
        ClaudeRuntimeStateRepo::new(&store)
            .set_cursors(&session, Some(history.len() as i64), None, None)
            .await
            .unwrap();

        let supervisor = state.pty_supervisor().unwrap();
        let owner = supervisor
            .capture_claude_binding(
                &session,
                HeadedRuntimeKind::ClaudeNative,
                &["--resume".into(), "old-root".into()],
            )
            .expect("Claude resume capture must produce an owner");

        if !fresh_after_attach {
            std::fs::write(&paths.hook_log_path, format!("{history}{fresh}")).unwrap();
        }
        state
            .spawn_claude_native_forwarder_if_needed(&session)
            .await;
        assert!(
            owner.has_live_model_reporting(),
            "fresh_after_attach={fresh_after_attach}: attachment must start with a live observer"
        );

        if fresh_after_attach {
            let mut ready = Box::pin(owner.wait_for_model_source(Duration::from_secs(2)));
            assert!(
                futures::poll!(&mut ready).is_pending(),
                "unconfirmed --resume seed must stay Pending until a fresh post-offset SessionStart arrives"
            );
            std::fs::write(&paths.hook_log_path, format!("{history}{fresh}")).unwrap();
            ready
                .await
                .expect("delayed rotated SessionStart must resolve pending model source");
        } else {
            owner
                .wait_for_model_source(Duration::from_secs(2))
                .await
                .expect("pre-attach rotated SessionStart must already be ready");
        }

        // Pre-admission historical rows in `rotated.jsonl` must NOT have been replayed.
        let before_new_row = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !before_new_row.model_report.unwrap().observer_active,
            "fresh_after_attach={fresh_after_attach}: pre-admission historical row must not activate observer"
        );

        std::fs::write(
            &new,
            format!(
                "{new_history_row}{}\n",
                assistant_row(
                    "rotated-root",
                    "rot-msg-post",
                    "claude-rotated-delayed",
                    321
                )
            ),
        )
        .unwrap();

        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut reported = false;
        while tokio::time::Instant::now() < until {
            let row = AgentRuntimes::new(&store)
                .find_by_runtime_id(&session.0)
                .await
                .unwrap()
                .unwrap();
            let report = serde_json::to_value(row.model_report).unwrap();
            if report["responseReported"]["observation"]["modelId"] == "claude-rotated-delayed"
                && report["responseReported"]["observation"]["nativeSessionId"] == "rotated-root"
                && report["telemetry"]["usage"]["observation"]["inputTokens"] == 321
                && report["observerActive"] == true
            {
                reported = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let live = owner.has_live_model_reporting();
        owner.invalidate();
        state.teardown_owned_transports_for_shutdown().await;
        state
            .drain_model_reporting_for_shutdown(Duration::from_secs(2))
            .await
            .unwrap();
        assert!(
            live,
            "fresh_after_attach={fresh_after_attach}: live model reporting must remain attached"
        );
        assert!(
            reported,
            "fresh_after_attach={fresh_after_attach}: single fresh rotated SessionStart must report model, usage, and observerActive=true"
        );
    }

    // Delayed same-root confirmation mirror: fresh SessionStart confirming `old-root` after attach
    // resolves `Pending -> Ready` while preserving `old.jsonl`'s historical byte floor.
    let dir = tempfile::tempdir().unwrap();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[("HOME", dir.path().to_str())]);
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &nexus_common::Config::default(),
        Some(GatewayStreamPublisher::new(128)),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("claude-delayed-same-root");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(&default_nexus_state_dir(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let old = paths.bridge_dir.join("old.jsonl");
    let old_history_row = format!(
        "{}\n",
        assistant_row("old-root", "old-hist-only", "stale-history-model", 15)
    );
    std::fs::write(&old, &old_history_row).unwrap();
    let history = format!(
        "{}\n",
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "old-root",
            "transcript_path": old,
        })
    );
    std::fs::write(&paths.hook_log_path, &history).unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("old-root".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(old.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .set_cursors(&session, Some(history.len() as i64), None, None)
        .await
        .unwrap();

    let supervisor = state.pty_supervisor().unwrap();
    let owner = supervisor
        .capture_claude_binding(
            &session,
            HeadedRuntimeKind::ClaudeNative,
            &["--resume".into(), "old-root".into()],
        )
        .expect("Claude resume capture must produce an owner");

    state
        .spawn_claude_native_forwarder_if_needed(&session)
        .await;
    let mut ready = Box::pin(owner.wait_for_model_source(Duration::from_secs(2)));
    assert!(
        futures::poll!(&mut ready).is_pending(),
        "same-root resume must also stay Pending until fresh SessionStart confirms old-root"
    );
    // Append fresh SessionStart confirming old-root after attach.
    std::fs::write(&paths.hook_log_path, format!("{history}{history}")).unwrap();
    ready
        .await
        .expect("delayed same-root SessionStart must resolve pending source");

    // Append new assistant row after byte floor; historical row must NOT be replayed.
    std::fs::write(
        &old,
        format!(
            "{old_history_row}{}\n",
            assistant_row("old-root", "old-fresh-msg", "claude-confirmed-old", 412)
        ),
    )
    .unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut reported = false;
    while tokio::time::Instant::now() < until {
        let row = AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap();
        let report = serde_json::to_value(row.model_report).unwrap();
        assert_ne!(
            report["responseReported"]["observation"]["modelId"], "stale-history-model",
            "historical row before byte floor must never be replayed"
        );
        if report["responseReported"]["observation"]["modelId"] == "claude-confirmed-old"
            && report["telemetry"]["usage"]["observation"]["inputTokens"] == 412
            && report["observerActive"] == true
        {
            reported = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let live = owner.has_live_model_reporting();
    owner.invalidate();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    assert!(live, "same-root confirmation must retain live observer");
    assert!(
        reported,
        "delayed same-root SessionStart must report new model and observerActive=true"
    );
}

/// Seam 3: A single transient SQLite/store failure in `spawn_claude_native_forwarder_with_tool_events`
/// must NOT permanently revoke live model reporting (`observerActive: false`).
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam3_claude_forwarder_transient_store_error_preserves_live_model_observer() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("claude-transient-store");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("transient.jsonl");
    std::fs::write(&transcript, "").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "native-transient",
            "transcript_path": transcript,
        })
        .to_string(),
    )
    .unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("native-transient".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(transcript.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    let owner = Arc::new(ClaudeTurnCompletion::new(
        Some("native-transient".into()),
        None,
    ));
    state
        .pty_supervisor()
        .unwrap()
        .claude_completions
        .lock()
        .unwrap()
        .insert(session.clone(), owner.clone());

    state
        .spawn_claude_native_forwarder_if_needed(&session)
        .await;

    let first_line = format!(
        "{}\n",
        assistant_row("native-transient", "msg-before", "claude-before-busy", 101)
    );
    std::fs::write(&transcript, &first_line).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-before-busy"
                {
                    break;
                }
            }
        }
    })
    .await
    .expect("initial Claude response activates observer");

    // Inject a transient store failure on cursor updates (simulating SQLITE_BUSY during a pass)
    // and append a new delta line so `set_cursors` actually executes UPDATE and hits the trigger.
    store
        .conn
        .execute_batch(
            "CREATE TRIGGER transient_cursor_busy \
             BEFORE UPDATE ON claude_runtime_state \
             BEGIN SELECT RAISE(ABORT, 'database is locked'); END;",
        )
        .await
        .unwrap();
    std::fs::write(
        &paths.message_delta_log_path,
        "{\"event\":\"MessageDisplay\",\"payload\":{\"hook_event_name\":\"MessageDisplay\",\"delta\":\"tick\"}}\n",
    )
    .unwrap();
    // Wait long enough for at least one forwarder pass (250ms cadence) to hit the transient error,
    // and verify the trigger actually caused a `NexusError::Store` failure (cursor did not advance).
    tokio::time::sleep(Duration::from_millis(600)).await;
    let during_busy = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("claude runtime state exists");
    assert_eq!(
        during_busy.message_delta_cursor, 0,
        "trigger must have failed set_cursors on the background forwarder pass"
    );
    assert!(
        owner.has_live_model_reporting(),
        "transient store error must keep Claude model reporting attached"
    );
    store
        .conn
        .execute_batch("DROP TRIGGER transient_cursor_busy;")
        .await
        .unwrap();

    // Append response #2 after the transient error clears.
    let second_line = format!(
        "{first_line}{}\n",
        assistant_row("native-transient", "msg-after", "claude-after-busy", 333)
    );
    std::fs::write(&transcript, &second_line).unwrap();

    let after = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-after-busy"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 333
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("transient store error must NOT permanently kill Claude model reporting");
    assert_eq!(after["modelReport"]["observerActive"], true);

    // Negative control: true session ambiguity (`NexusError::Ambiguous`) in the forwarder loop
    // MUST still close live model reporting fail-closed (`observerActive: false`).
    let mut ambig_req = shared_activation_request("claude-ambiguous-fail-closed");
    ambig_req.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let ambig_session = state.identity.register(ambig_req).await.unwrap().session_id;
    let ambig_paths = ClaudeNativeBridgePaths::new(dir.path(), &ambig_session);
    std::fs::create_dir_all(&ambig_paths.bridge_dir).unwrap();
    let ambig_transcript = ambig_paths.bridge_dir.join("ambig.jsonl");
    std::fs::write(&ambig_transcript, "").unwrap();
    // Seed a state row with no stored `claude_session_id` and two conflicting session IDs without
    // a `SessionStart` in `hooks.jsonl` so `resolve_transcript_tail` returns `NexusError::Ambiguous`.
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: ambig_session.clone(),
            bridge_dir: ambig_paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: dir.path().into(),
            transcript_path: Some(ambig_transcript.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    let ambig_owner = Arc::new(ClaudeTurnCompletion::new(
        None,
        Some(ambig_paths.hook_log_path.clone()),
    ));
    state
        .pty_supervisor()
        .unwrap()
        .claude_completions
        .lock()
        .unwrap()
        .insert(ambig_session.clone(), ambig_owner.clone());
    // Attach model reporting first (valid single-session start is not present; write mixed IDs next).
    state
        .spawn_claude_native_forwarder_if_needed(&ambig_session)
        .await;
    assert!(
        ambig_owner.has_live_model_reporting(),
        "ambiguous control starts with a live model observer"
    );
    std::fs::write(
        &ambig_paths.hook_log_path,
        format!(
            "{}\n{}\n",
            serde_json::json!({"event": "Stop", "session_id": "ambig-a"}),
            serde_json::json!({"event": "Stop", "session_id": "ambig-b"}),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if !ambig_owner.has_live_model_reporting() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("NexusError::Ambiguous must still close Claude model reporting fail-closed");
    ambig_owner.invalidate();

    owner.invalidate();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

/// Seam 4A: When a live headed Claude runtime's model observer is revoked (e.g. by stale-presence
/// offline reconciliation while the PTY remains alive), `ensure_harness_live` must NOT silently
/// short-circuit with `observerActive: false`; it must restore liveness and re-attach a fresh
/// model observer so subsequent model and usage observations come back.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam4_headed_claude_live_revive_reattaches_revoked_model_observer() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("beacon-claude");
    request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join("beacon.jsonl");
    std::fs::write(&transcript, "").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        serde_json::json!({
            "event": "SessionStart",
            "session_id": "beacon-native",
            "transcript_path": transcript,
        })
        .to_string(),
    )
    .unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some("beacon-native".into()),
            launch_cwd: dir.path().into(),
            transcript_path: Some(transcript.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    // Bind a live PTY + Claude owner so `is_harness_alive(&session) == Some(true)`.
    let supervisor = state.pty_supervisor().unwrap();
    supervisor
        .launch(
            &session,
            "cat",
            &format!("a_{}", session.0),
            Some("beacon-claude"),
            "default",
            "beacon-claude",
            "nexus",
            dir.path().to_str().unwrap(),
            portable_pty::PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await
        .unwrap();
    let owner = Arc::new(ClaudeTurnCompletion::new(
        Some("beacon-native".into()),
        None,
    ));
    supervisor
        .claude_completions
        .lock()
        .unwrap()
        .insert(session.clone(), owner.clone());
    // Bind a prompt-ready HarnessInput (raw `cat` has no Claude prompt parser, so same-mode
    // live revive fails closed with `generic_mux_no_prompt_parser`).
    struct ReadyLiveHarnessInput;
    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for ReadyLiveHarnessInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            nexus_pty::PromptReadiness::Ready
        }
    }
    supervisor
        .transport
        .bind(session.clone(), Arc::new(ReadyLiveHarnessInput));
    store
        .conn
        .execute(
            "UPDATE sessions SET transport='pty' WHERE session_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET transport='pty' WHERE runtime_id=?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();

    state
        .spawn_claude_native_forwarder_if_needed(&session)
        .await;

    let first_line = format!(
        "{}\n",
        assistant_row("beacon-native", "beacon-1", "claude-before-offline", 111)
    );
    std::fs::write(&transcript, &first_line).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-before-offline"
                {
                    break;
                }
            }
        }
    })
    .await
    .expect("initial BEACON response activates observer");

    let before_offline = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(before_offline.model_observer_token.is_some());

    // Simulate stale-presence offline transition revoking the model observer while PTY stays live.
    state.presence.materialize_offline(&session).await.unwrap();
    let while_offline = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(while_offline.model_observer_token.is_none());
    assert!(!while_offline.model_report.unwrap().observer_active);
    assert_eq!(state.agent.is_harness_alive(&session), Some(true));

    // Revive while transport is still live: must re-materialize online AND re-attach observer.
    state
        .ensure_harness_live("beacon-claude", "default")
        .await
        .unwrap();

    let after_revive = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(after_revive.active);
    assert_eq!(after_revive.stopped_at, None);
    assert!(
        after_revive.model_observer_token.is_some(),
        "live revive must re-claim a fresh model observer after prior revocation"
    );
    assert_ne!(
        after_revive.model_observer_token,
        before_offline.model_observer_token
    );

    let second_line = format!(
        "{first_line}{}\n",
        assistant_row("beacon-native", "beacon-2", "claude-after-revive", 222)
    );
    std::fs::write(&transcript, &second_line).unwrap();
    let payload = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["responseReported"]["observation"]["modelId"]
                        == "claude-after-revive"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 222
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("revived BEACON Claude session must restore observerActive=true, model, and usage");
    assert_eq!(payload["modelReport"]["observerActive"], true);

    owner.invalidate();
    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

/// Seam 4B: Reviving a headed OpenCode session (both warm revive after stale-offline revocation
/// while the plugin bridge stayed alive AND cold revive after kill+offline) restores
/// `observerActive: true` along with reported model, usage, AND context occupancy.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam4_headed_opencode_revive_restores_observer_model_usage_and_context() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let fake = dir.path().join("native-viewer");
    std::fs::write(
        &fake,
        r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time, urllib.request

home = pathlib.Path(os.environ['HOME'])
root = 'ses_revive_exact'
ready_path = os.environ.get('NEXUS_OPENCODE_READY_PATH')
if not ready_path:
    # Foreground TUI viewer invocation: stay alive quietly.
    while True:
        time.sleep(1)

pathlib.Path(ready_path).write_text(json.dumps({
    'sessionId': root,
    'pid': os.getpid(),
    'readyOwner': os.environ['NEXUS_NATIVE_READY_OWNER'],
}))

bridge_url = os.environ['NEXUS_OPENCODE_BRIDGE_URL'].rstrip('/') + '/model'
bridge_token = os.environ['NEXUS_OPENCODE_BRIDGE_TOKEN']

def post_model(payload):
    req = urllib.request.Request(
        bridge_url,
        data=json.dumps(payload).encode('utf-8'),
        headers={
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {bridge_token}',
        },
        method='POST',
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read()

def wait_flag(name):
    p = home / name
    while not p.exists():
        time.sleep(0.01)

seq = 0
def emit_phase(flag, msg_id, model_id, input_tokens):
    global seq
    wait_flag(flag)
    post_model({
        'sessionID': root,
        'id': msg_id,
        'role': 'assistant',
        'modelID': model_id,
        'providerID': 'native-provider',
        'time': {'created': 123},
    })
    seq += 1
    post_model({
        'telemetry': {'sequence': seq, 'contextCapacity': 200000},
        'info': {
            'sessionID': root,
            'id': msg_id,
            'role': 'assistant',
            'modelID': model_id,
            'providerID': 'native-provider',
            'finish': 'stop',
            'tokens': {
                'input': input_tokens,
                'output': 1000,
                'reasoning': 100,
                'cache': {'read': 800, 'write': 100},
            },
        },
    })

if (home / 'cold-phase').exists():
    emit_phase('emit-cold', 'msg-cold', 'model-v3', 60000)
else:
    emit_phase('emit-1', 'msg-1', 'model-v1', 40000)
    emit_phase('emit-2', 'msg-2', 'model-v2', 50000)

while True:
    time.sleep(1)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("HOME", dir.path().to_str()),
        ("NEXUS_NODE_BIN", fake.to_str()),
        ("NEXUS_OPENCODE_BIN", fake.to_str()),
    ]);

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let req: nexus_contracts::SpawnRequest = serde_json::from_value(serde_json::json!({
        "kind": "opencode",
        "name": "revive-oc",
        "backend": "pty",
        "headless": false,
        "cwd": dir.path().to_str().unwrap(),
    }))
    .unwrap();
    let spawned = state.launch_agent(req, "default", None).await.unwrap();
    let session = spawned.session_id;

    // Phase 1: Initial live launch reports model-v1, usage (40000), and context (42000).
    std::fs::write(dir.path().join("emit-1"), b"").unwrap();
    let first_frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["turnSelected"]["observation"]["modelId"]
                        == "model-v1"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 40000
                    && event.payload["modelReport"]["telemetry"]["context"]["observation"]
                        ["usedTokens"]["value"]
                        == 42000
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("initial OpenCode launch must report observerActive, model, usage, and context");
    let first_token = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap()
        .model_observer_token;
    assert!(first_token.is_some());

    // Phase 2 (WARM REVIVE): Offline transition revokes observer while bridge stays live.
    state.presence.materialize_offline(&session).await.unwrap();
    let offline_row = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(offline_row.model_observer_token.is_none());
    assert!(!offline_row.model_report.unwrap().observer_active);
    assert!(state
        .pty_supervisor()
        .unwrap()
        .has_opencode_plugin(&session));

    state
        .ensure_opencode_plugin_live("revive-oc", "default")
        .await
        .unwrap();
    let warm_revived = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        warm_revived.model_observer_token.is_some(),
        "warm OpenCode revive must re-claim model observer after prior revocation"
    );
    assert_ne!(warm_revived.model_observer_token, first_token);

    std::fs::write(dir.path().join("emit-2"), b"").unwrap();
    let warm_frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["turnSelected"]["observation"]["modelId"]
                        == "model-v2"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 50000
                    && event.payload["modelReport"]["telemetry"]["context"]["observation"]
                        ["usedTokens"]["value"]
                        == 52000
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("warm revived OpenCode must restore observerActive=true, model, usage, and context");
    assert!(
        warm_frame["modelReport"]["reportRevision"]
            .as_u64()
            .unwrap()
            > first_frame["modelReport"]["reportRevision"]
                .as_u64()
                .unwrap()
    );

    // Phase 3 (COLD REVIVE): Kill bridge + materialize offline, then revive cold and verify
    // observerActive, model, usage, and context all come back again.
    state
        .pty_supervisor()
        .unwrap()
        .kill_and_wait(&session)
        .await;
    state.presence.materialize_offline(&session).await.unwrap();
    std::fs::write(dir.path().join("cold-phase"), b"").unwrap();
    state
        .ensure_opencode_plugin_live("revive-oc", "default")
        .await
        .unwrap();
    std::fs::write(dir.path().join("emit-cold"), b"").unwrap();
    let cold_frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["turnSelected"]["observation"]["modelId"]
                        == "model-v3"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 60000
                    && event.payload["modelReport"]["telemetry"]["context"]["observation"]
                        ["usedTokens"]["value"]
                        == 62000
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("cold revived OpenCode must restore observerActive=true, model, usage, and context");
    assert_eq!(cold_frame["modelReport"]["observerActive"], true);
    assert_eq!(
        cold_frame["modelReport"]["telemetry"]["context"]["observation"]["remainingTokens"]
            ["value"],
        138000
    );

    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

/// Seam 5: `ensure_harness_live` for Hermes must revive cleanly when the prior `model_report`
/// had `backend = "hermes.gateway"` with `configured = Unknown` (e.g. stopped before its first
/// turn ever observed a native root), while still failing closed on a foreign non-Hermes backend.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn seam5_hermes_gateway_resume_succeeds_without_prior_observed_configured_model() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::Builder::new()
        .prefix("nxh-")
        .tempdir_in("/tmp")
        .unwrap();
    let source = dir.path().join("source");
    std::fs::create_dir(&source).unwrap();
    let fake = dir.path().join("hermes");
    std::fs::write(
        &fake,
        r#"#!/usr/bin/env python3
import asyncio, importlib.util, json, os, pathlib, socket, sqlite3, time
home = pathlib.Path(os.environ['HERMES_HOME'])
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(os.environ['NEXUS_HERMES_BRIDGE_SOCKET'])
s.sendall((json.dumps({'t': 'subscribe', 'token': os.environ['NEXUS_HERMES_BRIDGE_TOKEN']}) + '\n').encode())
db = sqlite3.connect(home / 'state.db')
db.execute('CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, model TEXT, model_config TEXT, parent_session_id TEXT, ended_at REAL, input_tokens INTEGER, output_tokens INTEGER, cache_read_tokens INTEGER, cache_write_tokens INTEGER, reasoning_tokens INTEGER, api_call_count INTEGER)')
db.execute('INSERT OR REPLACE INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?)', ('hermes-revive-root', 'hermes-resumed-model', '{}', None, None, 120, 30, 80, 20, 12, 3))
db.commit()
db.close()
spec = importlib.util.spec_from_file_location('model_hook', home / 'hooks/nexus-model/handler.py')
hook = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hook)
asyncio.run(hook.handle('agent:start', {'platform': 'nexus', 'user_id': 'nexus', 'chat_id': 'nexus', 'chat_type': 'dm', 'thread_id': '', 'session_id': 'hermes-revive-root'}))
while True:
    time.sleep(1)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:/usr/bin:/bin", dir.path().display());
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("HOME", dir.path().to_str()),
        ("HERMES_HOME", source.to_str()),
        ("TMPDIR", dir.path().to_str()),
        ("PATH", Some(&path)),
    ]);

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(128);
    let mut frames = publisher.subscribe();
    let mut config = nexus_common::Config::default();
    config.revive_on_startup = false;
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &config,
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _cleanup = KillAllGuard(state.clone());

    let mut request = shared_activation_request("hermes-s5");
    request.harness = nexus_contracts::HarnessId::new("hermes").unwrap();
    let session = state.identity.register(request).await.unwrap().session_id;
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET transport='pty', cwd=?2 WHERE session_id=?1",
            libsql::params![session.0.clone(), dir.path().to_string_lossy().into_owned()],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET transport='pty', cwd=?2 WHERE runtime_id=?1",
            libsql::params![session.0.clone(), dir.path().to_string_lossy().into_owned()],
        )
        .await
        .unwrap();
    HermesRuntimeStateRepo::new(&store)
        .upsert_launch(HermesRuntimeLaunch {
            runtime_id: session.clone(),
            hermes_db_path: dir.path().join("state.db"),
            hermes_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            acp_child_pid: None,
            viewer_backend: "pty".into(),
        })
        .await
        .unwrap();

    // Seed an unobserved Hermes model_report (backend=hermes.gateway, configured=Unknown), then
    // take the runtime offline before any native root was ever observed.
    let initial = nexus_contracts::RuntimeModelReport {
        backend: nexus_contracts::ModelReportBackend::new("hermes.gateway").unwrap(),
        observer_active: false,
        report_revision: 1,
        configured: nexus_contracts::ModelEvidenceSlot::Unknown {
            capability: nexus_contracts::ModelEvidenceCapability::Supported,
            reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
        },
        turn_selected: nexus_contracts::ModelEvidenceSlot::Unknown {
            capability: nexus_contracts::ModelEvidenceCapability::Unverified,
            reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
        },
        response_reported: nexus_contracts::ModelEvidenceSlot::Unknown {
            capability: nexus_contracts::ModelEvidenceCapability::Unverified,
            reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
        },
        telemetry: None,
    };
    AgentRuntimes::new(&store)
        .claim_model_observer(
            &session.0,
            &runtime.agent_id,
            None,
            "tok-unobserved",
            &initial,
        )
        .await
        .unwrap();
    state.presence.materialize_offline(&session).await.unwrap();

    state
        .ensure_harness_live("hermes-s5", "default")
        .await
        .expect("Hermes resume without a prior Observed configured slot must succeed cleanly");

    let payload = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::Projection { event } = frames.recv().await.unwrap() {
                if event.payload["runtimeId"] == session.0
                    && event.payload["modelReport"]["observerActive"] == true
                    && event.payload["modelReport"]["configured"]["observation"]["modelId"]
                        == "hermes-resumed-model"
                    && event.payload["modelReport"]["telemetry"]["usage"]["observation"]
                        ["inputTokens"]
                        == 120
                {
                    break event.payload;
                }
            }
        }
    })
    .await
    .expect("resumed Hermes must activate observerActive=true and report configured model + usage");
    assert_eq!(payload["modelReport"]["observerActive"], true);

    // Negative control: a conflicting foreign backend must still fail closed.
    state
        .pty_supervisor()
        .unwrap()
        .kill_and_wait(&session)
        .await;
    state.presence.materialize_offline(&session).await.unwrap();
    let foreign = nexus_contracts::RuntimeModelReport {
        backend: nexus_contracts::ModelReportBackend::new("claude.transcript").unwrap(),
        ..initial
    };
    AgentRuntimes::new(&store)
        .claim_model_observer(&session.0, &runtime.agent_id, None, "tok-foreign", &foreign)
        .await
        .unwrap();
    state.presence.materialize_offline(&session).await.unwrap();

    let err = state
        .ensure_harness_live("hermes-s5", "default")
        .await
        .expect_err("Hermes resume with a foreign backend must still fail closed");
    assert!(
        err.message.contains("native model source"),
        "unexpected error: {err:?}"
    );

    state.teardown_owned_transports_for_shutdown().await;
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
}

#[cfg(unix)]
struct InitialSourceFailureFixture {
    _dir: tempfile::TempDir,
    _cleanup: KillAllGuard,
    state: crate::daemon::AppState,
    session: SessionId,
    transcript: PathBuf,
    owner: Arc<ClaudeTurnCompletion>,
}

#[cfg(unix)]
impl InitialSourceFailureFixture {
    async fn new(non_regular_source: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = crate::daemon::AppState::wire_pty_with_gateway_stream(
            store.clone(),
            &nexus_common::Config::default(),
            Some(GatewayStreamPublisher::new(128)),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let mut request = shared_activation_request("native-source-recovery");
        request.harness = nexus_contracts::HarnessId::new("claude").unwrap();
        let session = state.identity.register(request).await.unwrap().session_id;
        let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript = paths.bridge_dir.join("native.jsonl");
        if non_regular_source {
            std::fs::create_dir(&transcript).unwrap();
        } else {
            std::fs::write(&transcript, "").unwrap();
        }
        std::fs::write(
            &paths.hook_log_path,
            serde_json::json!({
                "event": "SessionStart", "session_id": "recovery-native",
                "transcript_path": transcript,
            })
            .to_string(),
        )
        .unwrap();
        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some("recovery-native".into()),
                launch_cwd: dir.path().into(),
                transcript_path: Some(transcript.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
        let supervisor = state.pty_supervisor().unwrap();
        supervisor
            .launch(
                &session,
                "cat",
                &format!("a_{}", session.0),
                Some("native-source-recovery"),
                "default",
                "native-source-recovery",
                "nexus",
                dir.path().to_str().unwrap(),
                portable_pty::PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await
            .unwrap();
        let owner = Arc::new(ClaudeTurnCompletion::new(
            Some("recovery-native".into()),
            None,
        ));
        supervisor
            .claude_completions
            .lock()
            .unwrap()
            .insert(session.clone(), owner.clone());
        store
            .conn
            .execute(
                "UPDATE sessions SET transport='pty' WHERE session_id=?1",
                libsql::params![session.0.clone()],
            )
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET transport='pty' WHERE runtime_id=?1",
                libsql::params![session.0.clone()],
            )
            .await
            .unwrap();
        state
            .spawn_claude_native_forwarder_if_needed(&session)
            .await;
        Self {
            _dir: dir,
            _cleanup: KillAllGuard(state.clone()),
            state,
            session,
            transcript,
            owner,
        }
    }

    async fn runtime(&self) -> nexus_store::types::AgentRuntimeRow {
        AgentRuntimes::new(&self.state.store)
            .find_by_runtime_id(&self.session.0)
            .await
            .unwrap()
            .unwrap()
    }

    fn repair_source(&self, historical: &str) {
        std::fs::remove_dir(&self.transcript).unwrap();
        std::fs::write(&self.transcript, historical).unwrap();
    }
}

/// Initial source capture can fail before a claim exists while the independently owned native
/// forwarder stays alive. Source readiness must recover without a prompt, revive or stale replay.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn periodic_reconcile_recovers_initial_native_model_source_failure() {
    let fixture = InitialSourceFailureFixture::new(true).await;
    assert!(fixture.runtime().await.model_observer_token.is_none());
    assert_eq!(
        fixture.state.agent.is_harness_alive(&fixture.session),
        Some(true)
    );
    let historical = format!(
        "{}\n",
        assistant_row("recovery-native", "historical", "old-model", 1)
    );
    fixture.repair_source(&historical);
    fixture.state.reconcile_stale_presence_once().await.unwrap();
    assert!(fixture.runtime().await.model_observer_token.is_some(),
        "a recovered source on the same live native owner must acquire an observer during reconciliation");
    tokio::time::sleep(Duration::from_millis(150)).await;
    let report = serde_json::to_value(fixture.runtime().await.model_report).unwrap();
    assert_ne!(
        report["observerActive"], true,
        "historical response cannot activate a fresh observer"
    );
    assert_ne!(
        report["responseReported"]["observation"]["modelId"],
        "old-model"
    );
    std::fs::write(
        &fixture.transcript,
        format!(
            "{historical}{}\n",
            assistant_row("recovery-native", "fresh", "fresh-model", 2)
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let report = serde_json::to_value(fixture.runtime().await.model_report).unwrap();
            if report["observerActive"] == true
                && report["responseReported"]["observation"]["modelId"] == "fresh-model"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("only the fresh native response should restore observed model evidence");
    fixture.owner.invalidate();
    fixture.state.teardown_owned_transports_for_shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn periodic_reconcile_preserves_an_existing_pending_native_model_claim() {
    let fixture = InitialSourceFailureFixture::new(false).await;
    let before = fixture.runtime().await;
    assert!(before.model_observer_token.is_some());
    assert!(!before.model_report.unwrap().observer_active);
    fixture.state.reconcile_stale_presence_once().await.unwrap();
    assert_eq!(
        fixture.runtime().await.model_observer_token,
        before.model_observer_token,
        "a claimed observer awaiting its first fresh response is healthy and must not be replaced"
    );
    fixture.owner.invalidate();
    fixture.state.teardown_owned_transports_for_shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn periodic_reconcile_does_not_attach_for_invalid_or_stopped_native_owner() {
    for stopped in [false, true] {
        let fixture = InitialSourceFailureFixture::new(true).await;
        fixture.repair_source("");
        if stopped {
            let runtime = fixture.runtime().await;
            fixture
                .state
                .record_operator_stop_under_lease(None, &fixture.session.0, Some(&runtime.agent_id))
                .await
                .unwrap();
        } else {
            fixture.owner.invalidate();
        }
        fixture.state.reconcile_stale_presence_once().await.unwrap();
        assert!(fixture.runtime().await.model_observer_token.is_none());
        fixture.owner.invalidate();
        fixture.state.teardown_owned_transports_for_shutdown().await;
    }
}
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn review_session_owner_must_match_durable_observer_owner() {
    let f = InitialSourceFailureFixture::new(true).await;
    f.repair_source("");
    f.state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id=?1 WHERE session_id=?2",
            libsql::params!["a_unrelated_compat_owner", f.session.0.clone()],
        )
        .await
        .unwrap();
    f.state.reconcile_stale_presence_once().await.unwrap();
    assert!(f.runtime().await.model_observer_token.is_none());
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn review_busy_observer_candidate_does_not_block_maintenance() {
    let f = InitialSourceFailureFixture::new(true).await;
    f.repair_source("");
    let row = nexus_store::repos::Sessions::new(&f.state.store)
        .find_by_session_id(&f.session)
        .await
        .unwrap()
        .unwrap();
    let lease = f.state.acquire_revive_gate(&row).await;
    tokio::time::timeout(
        Duration::from_secs(2),
        f.state.reconcile_stale_presence_once(),
    )
    .await
    .expect("maintenance must skip the busy candidate")
    .unwrap();
    assert!(f.runtime().await.model_observer_token.is_none());
    drop(lease);
    f.state.reconcile_stale_presence_once().await.unwrap();
    assert!(f.runtime().await.model_observer_token.is_some());
}

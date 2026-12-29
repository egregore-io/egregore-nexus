use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::daemon_state::{
    OperatorStoppedEntry, StartupReviveCandidate, StartupReviveCandidateState,
    StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::repos::DaemonState;
use nexus_store::Store;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn unique_split_path(label: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-daemon-state-{label}-{}-{nonce}.db",
        std::process::id()
    ))
}

fn candidate(id: &str, agent_id: &str) -> StartupReviveCandidate {
    StartupReviveCandidate {
        runtime_id: id.to_string(),
        agent_id: agent_id.to_string(),
        session_id: id.to_string(),
        harness: "generic".to_string(),
        transport: "acp".to_string(),
        state: StartupReviveCandidateState::Pending,
        attempts: 0,
        notice_status: StartupReviveNoticeStatus::None,
        reason_code: None,
        supervision: None,
    }
}

#[tokio::test]
async fn boot_epoch_round_trips_and_replaces_previous_epoch() {
    let store = migrated().await;
    let repo = DaemonState::new(&store);

    assert_eq!(repo.boot_epoch().await.unwrap(), None);

    repo.set_boot_epoch("boot_first", 100).await.unwrap();
    assert_eq!(
        repo.boot_epoch().await.unwrap().as_deref(),
        Some("boot_first")
    );

    repo.set_boot_epoch("boot_second", 200).await.unwrap();
    assert_eq!(
        repo.boot_epoch().await.unwrap().as_deref(),
        Some("boot_second")
    );
}

#[tokio::test]
async fn startup_revive_state_and_operator_stopped_round_trip_on_split_store_reopen() {
    let path = unique_split_path("roundtrip");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split daemon store");
        let store = daemon.compatibility_store();
        let repo = DaemonState::new(&store);
        repo.update_startup_revive_state("seed_plan", 100, |state| {
            *state = Some(StartupReviveState {
                boot_epoch: "boot_1".to_string(),
                candidates: vec![candidate("s_r1", "a_1"), candidate("s_r2", "a_2")],
            });
        })
        .await
        .expect("persist startup revive state");

        let stopped = repo
            .record_startup_revive_operator_stop("s_r2", Some("a_2"), 150)
            .await
            .expect("atomic cross-key stop");
        assert!(stopped);
    }

    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split daemon store");
    let reopened_store = reopened.compatibility_store();
    let repo = DaemonState::new(&reopened_store);
    let state = repo
        .startup_revive_state()
        .await
        .expect("read state")
        .expect("state survives split-store reopen");
    assert_eq!(state.boot_epoch, "boot_1");
    let c1 = state
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_r1")
        .expect("c1 retained");
    assert_eq!(c1.state, StartupReviveCandidateState::Pending);
    let c2 = state
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_r2")
        .expect("c2 marked skipped");
    assert_eq!(c2.state, StartupReviveCandidateState::Skipped);
    assert_eq!(c2.reason_code.as_deref(), Some("operator_stopped"));
    assert_eq!(c2.notice_status, StartupReviveNoticeStatus::None);

    let stopped = repo
        .startup_revive_operator_stopped()
        .await
        .expect("read operator stopped");
    assert!(stopped.contains("s_r2", "a_2"));
    assert!(!stopped.contains("s_r1", "a_1"));
    assert_eq!(
        stopped.entries,
        vec![OperatorStoppedEntry {
            runtime_id: "s_r2".to_string(),
            agent_id: "a_2".to_string(),
        }]
    );

    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn concurrent_startup_revive_rmw_and_cross_key_operator_stop_lose_no_updates() {
    let path = unique_split_path("concurrent-rmw");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());

    let mut initial = Vec::new();
    for idx in 0..12 {
        initial.push(candidate(&format!("s_c{idx}"), &format!("a_c{idx}")));
    }
    DaemonState::new(&store)
        .update_startup_revive_state("seed_concurrent", 100, |state| {
            *state = Some(StartupReviveState {
                boot_epoch: "boot_conc".to_string(),
                candidates: initial,
            });
        })
        .await
        .expect("seed concurrent plan");

    let mut tasks = Vec::new();
    for idx in 0..12 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            let repo = DaemonState::new(&store);
            if idx % 3 == 0 {
                repo.record_startup_revive_operator_stop(
                    &format!("s_c{idx}"),
                    Some(&format!("a_c{idx}")),
                    200 + idx as i64,
                )
                .await
                .expect("concurrent operator stop");
            } else {
                repo.update_startup_revive_state("concurrent_delta", 200 + idx as i64, |state| {
                    let plan = state.as_mut().expect("plan exists");
                    let entry = plan
                        .candidates
                        .iter_mut()
                        .find(|c| c.runtime_id == format!("s_c{idx}"))
                        .expect("candidate exists");
                    entry.attempts += 1;
                    entry.state = StartupReviveCandidateState::Respawned;
                    entry.notice_status = StartupReviveNoticeStatus::Sent;
                })
                .await
                .expect("concurrent candidate update");
            }
        }));
    }
    for task in tasks {
        task.await.expect("task join");
    }

    let repo = DaemonState::new(&store);
    let plan = repo
        .startup_revive_state()
        .await
        .expect("read final plan")
        .expect("plan present");
    let stopped = repo
        .startup_revive_operator_stopped()
        .await
        .expect("read final stopped");

    for idx in 0..12 {
        let rid = format!("s_c{idx}");
        let aid = format!("a_c{idx}");
        let entry = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == rid)
            .expect("candidate present");
        if idx % 3 == 0 {
            assert_eq!(entry.state, StartupReviveCandidateState::Skipped);
            assert_eq!(entry.reason_code.as_deref(), Some("operator_stopped"));
            assert_eq!(entry.notice_status, StartupReviveNoticeStatus::None);
            assert!(stopped.contains(&rid, &aid));
        } else {
            assert_eq!(entry.attempts, 1, "no lost attempt increment for {rid}");
            assert_eq!(entry.state, StartupReviveCandidateState::Respawned);
            assert_eq!(entry.notice_status, StartupReviveNoticeStatus::Sent);
            assert!(!stopped.contains(&rid, &aid));
        }
    }

    drop(store);
    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn legacy_candidate_remains_unsupervised_until_a_durable_transition() {
    let mut legacy = candidate("runtime", "agent");
    legacy.attempts = 3;
    let value = serde_json::to_value(&legacy).unwrap();
    assert!(value.get("supervision").is_none());
    let mut decoded: StartupReviveCandidate = serde_json::from_value(value).unwrap();
    assert_eq!(decoded.supervision, None);
    let report = decoded
        .supervision_transition(
            nexus_contracts::agents::RuntimeSupervisionState::Backoff,
            Some(nexus_contracts::agents::RuntimeSupervisionReason::ReviveFailed),
            4,
            100,
            Some(200),
        )
        .unwrap();
    assert_eq!(report.revision, 1);
    assert_eq!(report.restart_attempts, 3);
    assert_eq!(report.next_retry_at_ms, Some(200));
    let supervision = decoded.supervision.unwrap();
    assert_eq!(supervision.generation, 1);
    assert_eq!(
        supervision.desired,
        nexus_store::repos::HarnessDesiredState::Running
    );
}

#[test]
fn supervision_wire_has_closed_reasons_and_positive_js_safe_revisions() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReason, RuntimeSupervisionReport, RuntimeSupervisionState,
        MAX_RUNTIME_SUPERVISION_REVISION,
    };
    let mut entry = candidate("runtime", "agent");
    let mut report = entry
        .supervision_transition(
            RuntimeSupervisionState::Backoff,
            Some(RuntimeSupervisionReason::UnexpectedExit),
            5,
            100,
            Some(200),
        )
        .unwrap();
    let wire = serde_json::to_value(&report).unwrap();
    assert_eq!(
        wire,
        serde_json::json!({
            "revision": 1, "state": "backoff", "restartAttempts": 0, "attemptLimit": 5,
            "updatedAtMs": 100, "nextRetryAtMs": 200, "reason": "unexpected_exit",
        })
    );
    assert_eq!(
        serde_json::from_value::<RuntimeSupervisionReport>(wire.clone()).unwrap(),
        report
    );
    for invalid in [0, MAX_RUNTIME_SUPERVISION_REVISION + 1, u64::MAX] {
        let mut value = wire.clone();
        value["revision"] = serde_json::json!(invalid);
        assert!(serde_json::from_value::<RuntimeSupervisionReport>(value).is_err());
        report.revision = invalid;
        assert!(serde_json::to_string(&report).is_err());
    }
    report.revision = MAX_RUNTIME_SUPERVISION_REVISION;
    assert!(serde_json::to_string(&report).is_ok());
    let mut unsafe_reason = wire;
    unsafe_reason["reason"] = serde_json::json!("credential123");
    assert!(serde_json::from_value::<RuntimeSupervisionReport>(unsafe_reason).is_err());
}

#[test]
fn ordinary_supervision_transitions_preserve_intent_generation_and_attempt_budget() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReason as Reason, RuntimeSupervisionState as State,
    };
    use nexus_store::repos::HarnessDesiredState;
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 2;
    entry
        .supervision_transition(State::Restarting, Some(Reason::Crash), 3, 100, None)
        .unwrap();
    entry.supervision.as_mut().unwrap().generation = 7;
    entry.supervision.as_mut().unwrap().desired = HarnessDesiredState::OperatorStopped;
    entry.attempts = 3;
    let report = entry
        .supervision_transition(State::Capped, Some(Reason::RetryLimit), 3, 200, None)
        .unwrap();
    assert_eq!(entry.attempts, 3);
    assert_eq!(report.restart_attempts, 3);
    assert_eq!(report.revision, 2);
    assert_eq!(entry.supervision.as_ref().unwrap().generation, 7);
    assert_eq!(
        entry.supervision.as_ref().unwrap().desired,
        HarnessDesiredState::OperatorStopped
    );
}

#[test]
fn explicit_reset_is_the_only_budget_reset_and_fences_the_previous_generation() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReason as Reason, RuntimeSupervisionState as State,
    };
    use nexus_store::repos::HarnessDesiredState;
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 5;
    entry
        .supervision_transition(State::Capped, Some(Reason::RetryLimit), 5, 100, None)
        .unwrap();
    entry.supervision.as_mut().unwrap().generation = 11;
    entry.supervision.as_mut().unwrap().desired = HarnessDesiredState::OperatorStopped;
    let report = entry.explicit_supervision_reset(8, 200).unwrap();
    assert_eq!(entry.attempts, 0);
    assert_eq!(report.restart_attempts, 0);
    assert_eq!(report.revision, 2);
    assert_eq!(report.attempt_limit, 8);
    assert_eq!(report.state, State::Watching);
    assert_eq!(report.reason, None);
    assert_eq!(report.next_retry_at_ms, None);
    let supervision = entry.supervision.unwrap();
    assert_eq!(supervision.generation, 12);
    assert_eq!(supervision.desired, HarnessDesiredState::Running);
}

#[test]
fn exhausted_revision_and_generation_fail_without_mutating_the_candidate() {
    use nexus_contracts::agents::{
        RuntimeSupervisionState as State, MAX_RUNTIME_SUPERVISION_REVISION,
    };
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 3;
    entry
        .supervision_transition(State::Watching, None, 5, 100, None)
        .unwrap();
    entry.supervision.as_mut().unwrap().report.revision = MAX_RUNTIME_SUPERVISION_REVISION;
    let before = entry.clone();
    assert!(entry
        .supervision_transition(State::Restarting, None, 5, 200, None)
        .is_err());
    assert_eq!(entry, before);
    assert!(entry.explicit_supervision_reset(5, 200).is_err());
    assert_eq!(entry, before);
    entry.supervision.as_mut().unwrap().report.revision = 1;
    entry.supervision.as_mut().unwrap().generation = u64::MAX;
    let before = entry.clone();
    assert!(entry.explicit_supervision_reset(5, 200).is_err());
    assert_eq!(entry, before);
}

#[tokio::test]
async fn failed_checked_mutation_rolls_back_both_keys_instead_of_committing_an_error_value() {
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    repo.update_startup_revive_state("checked_seed", 100, |state| {
        *state = Some(StartupReviveState {
            boot_epoch: "boot".into(),
            candidates: vec![candidate("runtime", "agent")],
        });
    })
    .await
    .unwrap();
    let before = repo.startup_revive_state().await.unwrap();
    let result: Result<(), nexus_common::NexusError> = repo
        .mutate_startup_revive_checked_tx("checked_refusal", 200, |state, stopped| {
            state.as_mut().unwrap().candidates[0].attempts = 99;
            stopped.insert("runtime", "agent");
            Err(nexus_common::NexusError::Store(
                "deliberate mutation refusal".into(),
            ))
        })
        .await;
    assert!(result.is_err());
    assert_eq!(repo.startup_revive_state().await.unwrap(), before);
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .entries
        .is_empty());
    repo.mutate_startup_revive_checked_tx("checked_success", 300, |state, stopped| {
        state.as_mut().unwrap().candidates[0].attempts += 1;
        stopped.insert("runtime", "agent");
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        repo.startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates[0]
            .attempts,
        1
    );
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains("runtime", "agent"));
}

#[tokio::test]
async fn operator_stop_fences_supervision_and_generic_clear_never_resets_the_budget() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReason as Reason, RuntimeSupervisionState as State,
    };
    use nexus_store::repos::HarnessDesiredState;
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 3;
    entry
        .supervision_transition(
            State::Backoff,
            Some(Reason::ReviveFailed),
            5,
            100,
            Some(500),
        )
        .unwrap();
    let original = entry.supervision.clone().unwrap();
    repo.update_startup_revive_state("stop_supervision_seed", 100, |state| {
        *state = Some(StartupReviveState {
            boot_epoch: "boot".into(),
            candidates: vec![entry],
        });
    })
    .await
    .unwrap();
    repo.record_startup_revive_operator_stop("runtime", Some("agent"), 200)
        .await
        .unwrap();
    let stopped_candidate = repo
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .remove(0);
    let stopped = stopped_candidate.supervision.as_ref().unwrap();
    assert_eq!(stopped_candidate.attempts, 3);
    assert_eq!(stopped.generation, original.generation + 1);
    assert_eq!(stopped.desired, HarnessDesiredState::OperatorStopped);
    assert_eq!(stopped.report.revision, original.report.revision + 1);
    assert_eq!(stopped.report.state, State::Disabled);
    assert_eq!(stopped.report.reason, Some(Reason::OperatorStop));
    assert_eq!(stopped.report.next_retry_at_ms, None);
    assert_eq!(stopped.report.restart_attempts, 3);
    repo.record_startup_revive_operator_stop("runtime", Some("agent"), 250)
        .await
        .unwrap();
    assert_eq!(
        repo.startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates[0],
        stopped_candidate
    );
    repo.clear_startup_revive_operator_stop("runtime", Some("agent"), 300)
        .await
        .unwrap();
    repo.clear_startup_revive_operator_stop("runtime", Some("agent"), 350)
        .await
        .unwrap();
    let cleared = repo
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .remove(0);
    assert_eq!(cleared.attempts, 3);
    assert_eq!(cleared.supervision, stopped_candidate.supervision);
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .entries
        .is_empty());
    repo.mutate_startup_revive_checked_tx("explicit_operator_admission", 400, |state, _| {
        state.as_mut().unwrap().candidates[0].explicit_supervision_reset(5, 400)
    })
    .await
    .unwrap();
    let reset = repo
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .remove(0);
    assert_eq!(reset.attempts, 0);
    let supervision = reset.supervision.unwrap();
    assert_eq!(supervision.generation, original.generation + 2);
    assert_eq!(supervision.desired, HarnessDesiredState::Running);
    assert_eq!(supervision.report.state, State::Watching);
}

#[tokio::test]
async fn overflowed_operator_stop_rolls_back_prior_candidate_changes_and_tombstone() {
    use nexus_contracts::agents::RuntimeSupervisionState as State;
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    let mut first = candidate("runtime-old", "agent");
    first
        .supervision_transition(State::Watching, None, 5, 100, None)
        .unwrap();
    let mut second = candidate("runtime-new", "agent");
    second
        .supervision_transition(State::Watching, None, 5, 100, None)
        .unwrap();
    second.supervision.as_mut().unwrap().generation = u64::MAX;
    repo.update_startup_revive_state("overflow_stop_seed", 100, |state| {
        *state = Some(StartupReviveState {
            boot_epoch: "boot".into(),
            candidates: vec![first, second],
        });
    })
    .await
    .unwrap();
    let before = repo.startup_revive_state().await.unwrap();
    assert!(repo
        .record_startup_revive_operator_stop("runtime-new", Some("agent"), 200)
        .await
        .is_err());
    assert_eq!(repo.startup_revive_state().await.unwrap(), before);
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .entries
        .is_empty());
}

#[tokio::test]
async fn backoff_report_and_attempt_budget_survive_split_store_reopen() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReason as Reason, RuntimeSupervisionState as State,
    };
    let path = unique_split_path("supervision-roundtrip");
    let expected;
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let store = daemon.compatibility_store();
        let mut entry = candidate("runtime", "agent");
        entry.attempts = 4;
        entry
            .supervision_transition(
                State::Backoff,
                Some(Reason::DaemonRestart),
                7,
                100,
                Some(500),
            )
            .unwrap();
        entry.supervision.as_mut().unwrap().generation = 12;
        expected = entry.clone();
        DaemonState::new(&store)
            .update_startup_revive_state("supervision_reopen_seed", 100, |state| {
                *state = Some(StartupReviveState {
                    boot_epoch: "old-boot".into(),
                    candidates: vec![entry],
                });
            })
            .await
            .unwrap();
    }
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let store = daemon.compatibility_store();
        assert_eq!(
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .unwrap()
                .candidates[0],
            expected
        );
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn generic_clear_keeps_replacement_invalidation_without_resetting_older_supervision() {
    use nexus_contracts::agents::RuntimeSupervisionState as State;
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    let mut old = candidate("old-runtime", "agent");
    old.state = StartupReviveCandidateState::InProgress;
    old.notice_status = StartupReviveNoticeStatus::Pending;
    old.attempts = 4;
    old.supervision_transition(State::Restarting, None, 5, 100, None)
        .unwrap();
    let old_supervision = old.supervision.clone();
    repo.mutate_startup_revive_tx("replace_seed", 100, |state, stopped| {
        *state = Some(StartupReviveState {
            boot_epoch: "boot".into(),
            candidates: vec![old],
        });
        stopped.insert("old-runtime", "agent");
    })
    .await
    .unwrap();
    repo.clear_startup_revive_operator_stop("new-runtime", Some("agent"), 200)
        .await
        .unwrap();
    let old = repo
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .remove(0);
    assert_eq!(old.state, StartupReviveCandidateState::Skipped);
    assert_eq!(old.reason_code.as_deref(), Some("replaced"));
    assert_eq!(old.notice_status, StartupReviveNoticeStatus::None);
    assert_eq!(old.attempts, 4);
    assert_eq!(old.supervision, old_supervision);
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .entries
        .is_empty());
}

#[tokio::test]
async fn invalid_report_encoding_rolls_back_state_and_tombstone_together() {
    use nexus_contracts::agents::RuntimeSupervisionState as State;
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    let mut entry = candidate("runtime", "agent");
    entry
        .supervision_transition(State::Watching, None, 5, 100, None)
        .unwrap();
    repo.update_startup_revive_state("encoding_seed", 100, |state| {
        *state = Some(StartupReviveState {
            boot_epoch: "boot".into(),
            candidates: vec![entry],
        });
    })
    .await
    .unwrap();
    let before = repo.startup_revive_state().await.unwrap();
    let result = repo
        .mutate_startup_revive_checked_tx("encoding_refusal", 200, |state, stopped| {
            state.as_mut().unwrap().candidates[0]
                .supervision
                .as_mut()
                .unwrap()
                .report
                .revision = 0;
            stopped.insert("runtime", "agent");
            Ok(())
        })
        .await;
    assert!(result.is_err());
    assert_eq!(repo.startup_revive_state().await.unwrap(), before);
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .entries
        .is_empty());
}

#[test]
fn deliberate_first_reset_creates_one_running_episode_and_does_not_inherit_legacy_attempts() {
    use nexus_contracts::agents::RuntimeSupervisionState as State;
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 7;
    let report = entry.explicit_supervision_reset(4, 100).unwrap();
    assert_eq!(entry.attempts, 0);
    assert_eq!(report.restart_attempts, 0);
    assert_eq!(report.revision, 1);
    assert_eq!(report.state, State::Watching);
    assert_eq!(entry.supervision.unwrap().generation, 1);
}

#[test]
fn supervision_report_rejects_unknown_fields_zero_limits_and_unsafe_or_incompatible_times() {
    use nexus_contracts::agents::{
        RuntimeSupervisionReport, RuntimeSupervisionState as State,
        MAX_RUNTIME_SUPERVISION_REVISION,
    };
    let mut entry = candidate("runtime", "agent");
    let report = entry
        .supervision_transition(State::Backoff, None, 5, 100, Some(200))
        .unwrap();
    let wire = serde_json::to_value(&report).unwrap();
    for patch in [
        serde_json::json!({ "unknown": true }),
        serde_json::json!({ "attemptLimit": 0 }),
        serde_json::json!({ "updatedAtMs": -1 }),
        serde_json::json!({ "updatedAtMs": MAX_RUNTIME_SUPERVISION_REVISION + 1 }),
        serde_json::json!({ "nextRetryAtMs": -1 }),
        serde_json::json!({ "nextRetryAtMs": MAX_RUNTIME_SUPERVISION_REVISION + 1 }),
        serde_json::json!({ "state": "watching" }),
    ] {
        let mut value = wire.clone();
        for (key, field) in patch.as_object().unwrap() {
            value[key] = field.clone();
        }
        assert!(
            serde_json::from_value::<RuntimeSupervisionReport>(value).is_err(),
            "accepted invalid report patch {patch}"
        );
    }
    let mut compatible = report.clone();
    compatible.next_retry_at_ms = None;
    assert!(compatible.validate().is_ok());
    assert!(serde_json::to_string(&compatible).is_ok());
    compatible.updated_at_ms = MAX_RUNTIME_SUPERVISION_REVISION as i64;
    assert!(serde_json::to_string(&compatible).is_ok());
    for invalid in [
        RuntimeSupervisionReport {
            attempt_limit: 0,
            ..report.clone()
        },
        RuntimeSupervisionReport {
            updated_at_ms: -1,
            ..report.clone()
        },
        RuntimeSupervisionReport {
            updated_at_ms: MAX_RUNTIME_SUPERVISION_REVISION as i64 + 1,
            ..report.clone()
        },
        RuntimeSupervisionReport {
            next_retry_at_ms: Some(-1),
            ..report.clone()
        },
        RuntimeSupervisionReport {
            next_retry_at_ms: Some(MAX_RUNTIME_SUPERVISION_REVISION as i64 + 1),
            ..report.clone()
        },
        RuntimeSupervisionReport {
            state: State::Capped,
            ..report.clone()
        },
    ] {
        assert!(invalid.validate().is_err());
        assert!(serde_json::to_string(&invalid).is_err());
    }
}

#[test]
fn invalid_supervision_construction_never_mutates_candidate_or_resets_budget() {
    use nexus_contracts::agents::{
        RuntimeSupervisionState as State, MAX_RUNTIME_SUPERVISION_REVISION,
    };
    let mut entry = candidate("runtime", "agent");
    entry.attempts = 4;
    let before = entry.clone();
    assert!(entry
        .supervision_transition(State::Watching, None, 0, 100, None)
        .is_err());
    assert_eq!(entry, before);
    assert!(entry.explicit_supervision_reset(0, 100).is_err());
    assert_eq!(entry, before);
    entry
        .supervision_transition(State::Watching, None, 5, 100, None)
        .unwrap();
    let before = entry.clone();
    for (state, limit, now, next) in [
        (State::Watching, 5, 100, Some(200)),
        (State::Backoff, 5, -1, Some(200)),
        (State::Backoff, 5, 100, Some(-1)),
        (State::Backoff, 0, 100, Some(200)),
        (
            State::Backoff,
            5,
            MAX_RUNTIME_SUPERVISION_REVISION as i64 + 1,
            Some(200),
        ),
    ] {
        assert!(entry
            .supervision_transition(state, None, limit, now, next)
            .is_err());
        assert_eq!(entry, before);
    }
    assert!(entry.explicit_supervision_reset(5, -1).is_err());
    assert_eq!(entry, before);
}

#[tokio::test]
async fn recovery_claim_is_single_use_and_does_not_reset_boot_budget() {
    let store = Arc::new(migrated().await);
    let repo = DaemonState::new(&store);
    repo.update_startup_revive_state("seed_budget", 1, |plan| {
        let mut retained = candidate("s_recovery", "a_recovery");
        retained.attempts = 7;
        *plan = Some(StartupReviveState {
            boot_epoch: "boot_recovery".into(),
            candidates: vec![retained],
        });
    })
    .await
    .unwrap();
    repo.enroll_runtime_recovery_intent("s_recovery", "a_recovery", 2)
        .await
        .unwrap();
    let revision = repo
        .runtime_recovery_intent("s_recovery")
        .await
        .unwrap()
        .unwrap()
        .revision;
    let (left, right) = tokio::join!(
        repo.claim_runtime_recovery("s_recovery", "a_recovery", revision, 3),
        repo.claim_runtime_recovery("s_recovery", "a_recovery", revision, 3)
    );
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    assert_eq!(
        repo.runtime_recovery_intent("s_recovery")
            .await
            .unwrap()
            .unwrap()
            .revision,
        revision + 1
    );
    assert_eq!(
        repo.startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates[0]
            .attempts,
        7
    );
}

#[tokio::test]
async fn recovery_stop_and_explicit_resume_never_reuse_an_earlier_revision() {
    use nexus_store::repos::HarnessDesiredState;
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    repo.enroll_runtime_recovery_intent("s", "a", 1)
        .await
        .unwrap();
    let running = repo.runtime_recovery_intent("s").await.unwrap().unwrap();
    repo.record_startup_revive_operator_stop("s", Some("a"), 2)
        .await
        .unwrap();
    let stopped = repo.runtime_recovery_intent("s").await.unwrap().unwrap();
    assert!(stopped.revision > running.revision);
    assert_eq!(stopped.desired, HarnessDesiredState::OperatorStopped);
    assert!(repo
        .claim_runtime_recovery("s", "a", running.revision, 3)
        .await
        .is_err());
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains("s", "a"));
    repo.clear_startup_revive_operator_stop("s", Some("a"), 4)
        .await
        .unwrap();
    let resumed = repo.runtime_recovery_intent("s").await.unwrap().unwrap();
    assert!(resumed.revision > stopped.revision);
    assert_eq!(resumed.desired, HarnessDesiredState::Running);
    assert!(repo
        .claim_runtime_recovery("s", "a", running.revision, 5)
        .await
        .is_err());
    assert!(repo
        .claim_runtime_recovery("s", "foreign", resumed.revision, 5)
        .await
        .is_err());
}

#[tokio::test]
async fn recovery_corrupt_or_exhausted_counter_never_vetoes_stop_resume_or_boot() {
    use nexus_store::repos::daemon_state::runtime_recovery_intent_key;
    for raw in [
        "{malformed".to_string(),
        serde_json::json!({"agent_id":"a","revision":9007199254740991_u64,"desired":"running"})
            .to_string(),
    ] {
        let store = migrated().await;
        let repo = DaemonState::new(&store);
        store
            .identity_conn()
            .execute(
                "INSERT INTO daemon_state (key,value,updated_at) VALUES (?1,?2,1)",
                libsql::params![runtime_recovery_intent_key("s"), raw],
            )
            .await
            .unwrap();
        assert!(repo.runtime_recovery_intent("s").await.is_err());
        assert!(repo.claim_runtime_recovery("s", "a", 1, 2).await.is_err());
        repo.record_startup_revive_operator_stop("s", Some("a"), 3)
            .await
            .unwrap();
        assert!(repo
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s", "a"));
        repo.clear_startup_revive_operator_stop("s", Some("a"), 4)
            .await
            .unwrap();
        assert!(!repo
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s", "a"));
        repo.set_boot_epoch("boot_after_bad_counter", 5)
            .await
            .unwrap();
        repo.enroll_runtime_recovery_intent("s", "a", 5)
            .await
            .unwrap();
        assert_eq!(
            repo.boot_epoch().await.unwrap().as_deref(),
            Some("boot_after_bad_counter")
        );
        assert!(
            repo.runtime_recovery_intent("s").await.is_err(),
            "never wrap or recycle an invalid revision"
        );
    }
}

#[tokio::test]
async fn recovery_confirmed_absence_is_fenced_consumed_and_never_crosses_stop() {
    let store = migrated().await;
    let repo = DaemonState::new(&store);
    repo.enroll_runtime_recovery_intent("s", "a", 1)
        .await
        .unwrap();
    let revision = repo
        .runtime_recovery_intent("s")
        .await
        .unwrap()
        .unwrap()
        .revision;
    assert!(!repo
        .attest_runtime_native_absence("s", "a", revision, "foreign", 2)
        .await
        .unwrap());
    assert!(repo
        .attest_runtime_native_absence("s", "a", revision, "0", 2)
        .await
        .unwrap());
    let confirmed = repo.runtime_recovery_intent("s").await.unwrap().unwrap();
    assert_eq!(
        confirmed.native_absence.as_ref().unwrap().intent_revision,
        revision
    );
    assert_eq!(
        confirmed.native_absence.as_ref().unwrap().binding_epoch,
        "0"
    );
    let claimed = repo
        .claim_runtime_recovery("s", "a", revision, 3)
        .await
        .unwrap();
    assert!(repo
        .runtime_recovery_intent("s")
        .await
        .unwrap()
        .unwrap()
        .native_absence
        .is_none());
    assert!(!repo
        .attest_runtime_native_absence("s", "a", revision, "0", 4)
        .await
        .unwrap());
    assert!(repo
        .attest_runtime_native_absence("s", "a", claimed, "0", 4)
        .await
        .unwrap());
    repo.record_startup_revive_operator_stop("s", Some("a"), 5)
        .await
        .unwrap();
    assert!(repo
        .runtime_recovery_intent("s")
        .await
        .unwrap()
        .unwrap()
        .native_absence
        .is_none());
    assert!(!repo
        .attest_runtime_native_absence("s", "a", claimed, "0", 6)
        .await
        .unwrap());
    assert!(repo
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains("s", "a"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_quota_exhausted_upserts_and_removals_lose_no_resets_across_reopen() {
    use nexus_store::repos::PersistedQuotaExhausted;
    use std::collections::BTreeSet;

    let path = unique_split_path("concurrent-quota-resets");
    let make_record = |sid: &str, reset_ms: i64| PersistedQuotaExhausted {
        session_id: sid.to_string(),
        agent_id: Some(format!("ag_{sid}")),
        agent_name: Some(format!("worker-{sid}")),
        harness: "claude".to_string(),
        provider: Some("anthropic".to_string()),
        account_ref: Some("acc_shared".to_string()),
        model: Some("claude-sonnet".to_string()),
        reset_at: Some("5:09 AM".to_string()),
        retry_after_ms: Some(60_000),
        reset_at_ms: Some(reset_ms),
        source: "proxy_error".to_string(),
        reason: "quota_exhausted".to_string(),
        turn_interrupted: false,
        external_recovery: false,
        detected_at_ms: reset_ms - 60_000,
    };

    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split daemon store");
        let store = Arc::new(daemon.compatibility_store());

        // First: 12 concurrent quota reset upserts across distinct sessions must lose none.
        let barrier = Arc::new(tokio::sync::Barrier::new(12));
        let mut tasks = Vec::new();
        for idx in 0..12 {
            let store = store.clone();
            let barrier = barrier.clone();
            let rec = make_record(&format!("s_q_{idx}"), 100_000 + idx as i64 * 1_000);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                DaemonState::new(&store)
                    .upsert_quota_exhausted(&rec, 50_000 + idx as i64)
                    .await
                    .expect("concurrent quota upsert");
            }));
        }
        for task in tasks {
            task.await.expect("upsert join");
        }
    }

    // Reopen across simulated restart: all 12 sessions MUST be present.
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split daemon store after concurrent upserts");
        let store = Arc::new(daemon.compatibility_store());
        let rows = DaemonState::new(&store)
            .list_quota_exhausted()
            .await
            .expect("list quota exhausted after reopen");
        let ids: BTreeSet<String> = rows.into_iter().map(|r| r.session_id).collect();
        let expected: BTreeSet<String> = (0..12).map(|idx| format!("s_q_{idx}")).collect();
        assert_eq!(
            ids, expected,
            "simultaneous quota upserts must preserve every session across restart"
        );

        // Next: simultaneously remove even sessions (0,2,4,6,8,10) while upserting 6 new
        // sessions (12..18); no removal may be resurrected and no new upsert may be dropped.
        let barrier = Arc::new(tokio::sync::Barrier::new(12));
        let mut tasks = Vec::new();
        for idx in 0..6 {
            let store1 = store.clone();
            let barrier1 = barrier.clone();
            let remove_sid = format!("s_q_{}", idx * 2);
            tasks.push(tokio::spawn(async move {
                barrier1.wait().await;
                let removed = DaemonState::new(&store1)
                    .remove_quota_exhausted(&remove_sid, 60_000 + idx as i64)
                    .await
                    .expect("concurrent quota remove");
                assert!(removed, "expected {remove_sid} to be removed");
            }));

            let store2 = store.clone();
            let barrier2 = barrier.clone();
            let new_rec = make_record(&format!("s_q_{}", 12 + idx), 200_000 + idx as i64 * 1_000);
            tasks.push(tokio::spawn(async move {
                barrier2.wait().await;
                DaemonState::new(&store2)
                    .upsert_quota_exhausted(&new_rec, 60_100 + idx as i64)
                    .await
                    .expect("concurrent quota upsert alongside remove");
            }));
        }
        for task in tasks {
            task.await.expect("mixed join");
        }
    }

    // Reopen again: odd sessions (1,3,5,7,9,11) + new sessions (12..18) MUST match exactly.
    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split daemon store after mixed remove+upsert");
    let reopened_store = reopened.compatibility_store();
    let final_rows = DaemonState::new(&reopened_store)
        .list_quota_exhausted()
        .await
        .expect("list final quota exhausted");
    let final_ids: BTreeSet<String> = final_rows.into_iter().map(|r| r.session_id).collect();
    let expected_final: BTreeSet<String> = [1, 3, 5, 7, 9, 11, 12, 13, 14, 15, 16, 17]
        .into_iter()
        .map(|idx| format!("s_q_{idx}"))
        .collect();
    assert_eq!(
        final_ids, expected_final,
        "simultaneous quota removals and upserts must neither drop nor resurrect any session across restart"
    );

    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

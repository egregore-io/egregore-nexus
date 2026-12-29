//! Integration tests for T-114 Checkpoint 1: shutdown capture, pre-ingress boot capture,
//! crash-safe attempt preservation, and operator-stop tombstone precedence on real split stores.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nexus::daemon::app::AppState;
use nexus_agent::{Adapter, AdapterRegistry, MockAdapter};
use nexus_common::{now, Config};
use nexus_contracts::{
    AgentId, Caller, HarnessId, RuntimeSupervisionReason, RuntimeSupervisionReport,
    RuntimeSupervisionState, SessionId, SpawnRequest, Tier,
};
use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::daemon_state::{
    StartupReviveCandidate, StartupReviveCandidateState, StartupReviveNoticeStatus,
    StartupReviveState,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, HarnessDesiredState, HarnessSupervision, IdentitySessions,
    Inbox, NewAgent, NewAgentRuntime, NewIdentitySession, NewSession, Sessions,
};

fn unique_split_path(label: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-t114-cp1-{label}-{}-{nonce}.db",
        std::process::id()
    ))
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

fn admin_caller(project: &str) -> Caller {
    Caller {
        session: SessionId("s_human_admin".into()),
        agent_id: None,
        name: "operator".into(),
        tier: Tier::Admin,
        project: project.into(),
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn test_config(revive_on_startup: bool) -> Config {
    Config {
        revive_on_startup,
        ..Config::default()
    }
}

fn mock_registry() -> AdapterRegistry {
    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("other").expect("valid harness id"),
        Arc::new(|_| Arc::new(MockAdapter::new()) as Arc<dyn Adapter>),
    );
    registry
}

async fn seed_live_runtime(
    store: &nexus_store::Store,
    agent_id: &str,
    name: &str,
    runtime_id: &str,
    harness: &str,
    transport: &str,
    presence: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: "proj".to_string(),
            name: Some(name.to_string()),
            default_harness: Some(harness.to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .expect("create agent");

    seed_additional_runtime(
        store, agent_id, name, runtime_id, harness, transport, presence,
    )
    .await;
}

async fn seed_additional_runtime(
    store: &nexus_store::Store,
    agent_id: &str,
    name: &str,
    runtime_id: &str,
    harness: &str,
    transport: &str,
    presence: &str,
) {
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: runtime_id.to_string(),
            agent_id: agent_id.to_string(),
            harness: harness.to_string(),
            cwd: Some("/tmp".to_string()),
            transport: Some(transport.to_string()),
            presence: Some(presence.to_string()),
            active: true,
        })
        .await
        .expect("create active runtime");

    let mode = if transport == "acp" {
        "headless"
    } else {
        "headed"
    };
    IdentitySessions::new(store)
        .upsert(NewIdentitySession {
            runtime_id: runtime_id.to_string(),
            agent_id: agent_id.to_string(),
            project: "proj".to_string(),
            harness: harness.to_string(),
            mode: mode.to_string(),
            backend: Some("pty".to_string()),
            cwd: Some("/tmp".to_string()),
            native_resume_key: Some(format!("native_{runtime_id}")),
            client_key: Some(format!("ck_{runtime_id}")),
        })
        .await
        .expect("upsert capsule");

    let session = SessionId(runtime_id.to_string());
    Sessions::new(store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some(name.to_string()),
            agent: Some(harness.to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: Some(format!("native_{runtime_id}")),
            client_key: Some(format!("ck_{runtime_id}")),
            cwd: Some("/tmp".to_string()),
            project: "proj".to_string(),
            transport: Some(transport.to_string()),
        })
        .await
        .expect("create compatibility session");
    Sessions::new(store)
        .set_agent_id(&session, agent_id)
        .await
        .expect("stamp session agent_id");
}

#[tokio::test]
async fn shutdown_capture_snapshots_live_runtimes_preserves_unfinished_attempts_and_drops_stopped()
{
    let path = unique_split_path("shutdown-capture");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = Arc::new(daemon.compatibility_store());
        DaemonState::new(&store)
            .set_boot_epoch("boot_shutdown_1", now())
            .await
            .expect("set boot epoch");

        seed_live_runtime(
            &store,
            "a_live_online",
            "alpha",
            "s_live_online",
            "other",
            "acp",
            "online",
        )
        .await;
        seed_live_runtime(
            &store,
            "a_live_busy",
            "beta",
            "s_live_busy",
            "other",
            "pty",
            "busy",
        )
        .await;
        seed_live_runtime(
            &store,
            "a_stopped",
            "gamma",
            "s_stopped",
            "other",
            "acp",
            "online",
        )
        .await;

        // Pre-seed an unfinished candidate from this boot (attempts = 2) and an operator-stopped entry.
        DaemonState::new(&store)
            .mutate_startup_revive_tx("seed_unfinished", now(), |plan, stopped| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_shutdown_1".to_string(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: "s_unfinished".to_string(),
                        agent_id: "a_unfinished".to_string(),
                        session_id: "s_unfinished".to_string(),
                        harness: "other".to_string(),
                        transport: "acp".to_string(),
                        state: StartupReviveCandidateState::InProgress,
                        attempts: 2,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: None,
                    }],
                });
                stopped.insert("s_stopped", "a_stopped");
            })
            .await
            .expect("seed state");

        // Ensure a_unfinished exists as a valid active agent.
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_unfinished".to_string(),
                project: "proj".to_string(),
                name: Some("delta".to_string()),
                default_harness: Some("other".to_string()),
                role: None,
                tier: Some("agent".to_string()),
                owner: None,
            })
            .await
            .expect("create unfinished agent");

        let state = AppState::wire_with_registry(
            store.clone(),
            &test_config(true),
            AdapterRegistry::with_builtins(),
        );
        state
            .wait_for_runtime_identity_ready()
            .await
            .expect("boot ready");

        // Re-ensure runtime rows are live and an unfinished candidate is in progress right before
        // graceful shutdown (boot presume-dead / startup coordinator ran during boot above).
        DaemonState::new(&store)
            .mutate_startup_revive_tx("reseed_unfinished", now(), |plan, _| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_shutdown_1".to_string(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: "s_unfinished".to_string(),
                        agent_id: "a_unfinished".to_string(),
                        session_id: "s_unfinished".to_string(),
                        harness: "other".to_string(),
                        transport: "acp".to_string(),
                        state: StartupReviveCandidateState::InProgress,
                        attempts: 2,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: None,
                    }],
                });
            })
            .await
            .expect("reseed unfinished");
        for (rid, pres) in [
            ("s_live_online", "online"),
            ("s_live_busy", "busy"),
            ("s_stopped", "online"),
        ] {
            store
                .identity_conn()
                .execute(
                    "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = ?2 WHERE runtime_id = ?1",
                    libsql::params![rid, pres],
                )
                .await
                .expect("mark runtime live");
        }

        // Graceful shutdown must snapshot BEFORE mark_transport_offline / AgentRuntimes::stop!
        let torn_down = state.teardown_owned_transports_for_shutdown().await;
        assert!(torn_down >= 2);

        // Verify agent_runtimes were indeed stopped by teardown AFTER capture.
        let rt = AgentRuntimes::new(&store)
            .find_by_runtime_id("s_live_online")
            .await
            .expect("find runtime")
            .expect("runtime exists");
        assert!(!rt.active, "teardown must stop runtime rows after snapshot");
    }

    // Reopen persistent identity DB to prove shutdown snapshot survived process restart.
    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split store");
    let reopened_store = reopened.compatibility_store();
    let plan = DaemonState::new(&reopened_store)
        .startup_revive_state()
        .await
        .expect("read snapshot")
        .expect("shutdown snapshot must exist");

    let live_online = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_live_online")
        .expect("live online runtime captured before teardown");
    assert_eq!(live_online.attempts, 0);
    assert_eq!(live_online.state, StartupReviveCandidateState::Pending);

    let live_busy = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_live_busy")
        .expect("live busy runtime captured before teardown");
    assert_eq!(live_busy.attempts, 0);

    let unfinished = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_unfinished")
        .expect("unfinished candidate preserved across shutdown");
    assert_eq!(
        unfinished.attempts, 2,
        "unfinished candidate attempts must never reset"
    );

    assert!(
        plan.candidates.iter().all(|c| c.runtime_id != "s_stopped"),
        "operator-stopped runtime must be excluded from shutdown snapshot"
    );

    drop(reopened);
    cleanup_db(&path);
}

#[tokio::test]
async fn boot_capture_on_sigkill_split_store_reopen_recovers_active_and_preserves_attempts() {
    let path = unique_split_path("sigkill-reopen");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        let store = &store;

        // Simulate SIGKILL: active online runtime never went through graceful shutdown,
        // PLUS an interrupted 3rd InProgress attempt already persisted in daemon_state.
        seed_live_runtime(
            store,
            "a_sigkill",
            "sigkill-agent",
            "s_sigkill",
            "other",
            "acp",
            "online",
        )
        .await;
        Agents::new(store)
            .create(NewAgent {
                agent_id: "a_interrupted".to_string(),
                project: "proj".to_string(),
                name: Some("interrupted-agent".to_string()),
                default_harness: Some("other".to_string()),
                role: None,
                tier: Some("agent".to_string()),
                owner: None,
            })
            .await
            .expect("create interrupted agent");
        DaemonState::new(store)
            .update_startup_revive_state("seed_crash", now(), |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "boot_crashed".to_string(),
                    candidates: vec![StartupReviveCandidate {
                        runtime_id: "s_interrupted".to_string(),
                        agent_id: "a_interrupted".to_string(),
                        session_id: "s_interrupted".to_string(),
                        harness: "other".to_string(),
                        transport: "acp".to_string(),
                        state: StartupReviveCandidateState::InProgress,
                        attempts: 3,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: None,
                    }],
                });
            })
            .await
            .expect("persist interrupted 3rd attempt");
    }

    // Boot 2: open split store, run real AppState::wire_with_registry boot sequence.
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store for boot 2");
        let store = Arc::new(daemon.compatibility_store());
        DaemonState::new(&store)
            .set_boot_epoch("boot_2", now())
            .await
            .expect("set boot 2 epoch");

        let state = AppState::wire_with_registry(
            store.clone(),
            &test_config(true),
            AdapterRegistry::with_builtins(),
        );
        // Simulate crash right after pre-ingress boot capture (before coordinator consumes entries).
        state.shutdown_startup_revive_coordinator().await;
        state
            .wait_for_runtime_identity_ready()
            .await
            .expect("boot 2 ingress ready");

        let plan = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .expect("read boot 2 plan")
            .expect("boot 2 plan persisted pre-ingress");
        assert_eq!(plan.boot_epoch, "boot_2");

        let sigkill = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_sigkill")
            .expect("SIGKILL active runtime captured before presume-dead");
        assert_eq!(sigkill.state, StartupReviveCandidateState::Pending);
        assert_eq!(sigkill.attempts, 0);

        let interrupted = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_interrupted")
            .expect("interrupted 3rd attempt retained");
        assert_eq!(
            interrupted.state,
            StartupReviveCandidateState::Pending,
            "in_progress must reset to pending on reboot"
        );
        assert_eq!(
            interrupted.attempts, 3,
            "attempts=3 must survive crash without reset so admission refuses a 4th spawn"
        );
    }

    // Boot 3: simulate crash AFTER reconcile_boot_presume_dead already flipped active=1 to 0.
    // Because unfinished candidates are NEVER deleted at freeze, Boot 3 must still see them!
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store for boot 3");
        let store = Arc::new(daemon.compatibility_store());
        AgentRuntimes::new(&store)
            .stop("s_sigkill")
            .await
            .expect("simulate presume-dead setting active=0");
        DaemonState::new(&store)
            .set_boot_epoch("boot_3", now())
            .await
            .expect("set boot 3 epoch");

        let state = AppState::wire_with_registry(
            store.clone(),
            &test_config(true),
            AdapterRegistry::with_builtins(),
        );
        state.shutdown_startup_revive_coordinator().await;
        state
            .wait_for_runtime_identity_ready()
            .await
            .expect("boot 3 ingress ready");

        let plan = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .expect("read boot 3 plan")
            .expect("boot 3 plan exists");
        assert_eq!(plan.boot_epoch, "boot_3");
        assert!(
            plan.candidates.iter().any(|c| c.runtime_id == "s_sigkill"),
            "candidate must survive crash after presume-dead flipped active=0"
        );
        let interrupted = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_interrupted")
            .expect("interrupted candidate still preserved");
        assert_eq!(interrupted.attempts, 3);
    }

    cleanup_db(&path);
}

#[tokio::test]
async fn boot_capture_filters_disabled_dead_stopped_and_honors_disabled_by_config() {
    let path = unique_split_path("filters-and-config");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        let store = &store;

        seed_live_runtime(store, "a_ok", "ok-agent", "s_ok", "other", "acp", "online").await;
        seed_live_runtime(
            store,
            "a_disabled",
            "dis-agent",
            "s_disabled",
            "other",
            "acp",
            "online",
        )
        .await;
        seed_live_runtime(
            store,
            "a_dead",
            "dead-agent",
            "s_dead",
            "other",
            "acp",
            "online",
        )
        .await;
        seed_live_runtime(
            store,
            "a_op_stopped",
            "stop-agent",
            "s_op_stopped",
            "other",
            "acp",
            "online",
        )
        .await;

        Agents::new(store)
            .disable("a_disabled")
            .await
            .expect("disable agent");
        Agents::new(store)
            .mark_dead("a_dead", "test_dead")
            .await
            .expect("mark dead");
        DaemonState::new(store)
            .record_startup_revive_operator_stop("s_op_stopped", Some("a_op_stopped"), now())
            .await
            .expect("record operator stop");
    }

    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split store");
    let store = Arc::new(daemon.compatibility_store());
    DaemonState::new(&store)
        .set_boot_epoch("boot_disabled_cfg", now())
        .await
        .expect("set boot epoch");

    let state = AppState::wire_with_registry(
        store.clone(),
        &test_config(false),
        AdapterRegistry::with_builtins(),
    );
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("boot ready");

    let plan = DaemonState::new(&store)
        .startup_revive_state()
        .await
        .expect("read plan")
        .expect("plan persisted");
    assert_eq!(plan.candidates.len(), 1, "only eligible agent remains");
    let only = &plan.candidates[0];
    assert_eq!(only.runtime_id, "s_ok");
    assert_eq!(only.state, StartupReviveCandidateState::Skipped);
    assert_eq!(only.reason_code.as_deref(), Some("disabled_by_config"));

    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn remove_and_delete_record_operator_stop_and_explicit_launch_clears_it() {
    let path = unique_split_path("operator-stop-and-clear");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split store");
    let store = Arc::new(daemon.compatibility_store());
    DaemonState::new(&store)
        .set_boot_epoch("boot_ops", now())
        .await
        .expect("set boot epoch");

    seed_live_runtime(&store, "a_rm", "rm-agent", "s_rm", "other", "acp", "online").await;
    seed_live_runtime(
        &store,
        "a_del",
        "del-agent",
        "s_del",
        "other",
        "acp",
        "online",
    )
    .await;

    let state = AppState::wire_with_registry(store.clone(), &test_config(true), mock_registry());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("boot ready");

    // Remove agent via admin.remove -> atomic operator stop + skipped in startup_revive_state.
    let rm_resp = state
        .remove_agent(
            &admin_caller("proj"),
            Some(&AgentId("a_rm".into())),
            "rm-agent",
            true,
        )
        .await
        .expect("remove_agent succeeds");
    assert_eq!(rm_resp.status, "removed");

    let stopped = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped");
    assert!(stopped.contains("s_rm", "a_rm"));

    let plan = DaemonState::new(&store)
        .startup_revive_state()
        .await
        .expect("read plan")
        .expect("plan exists");
    let rm_cand = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_rm")
        .expect("rm candidate present as skipped");
    assert_eq!(rm_cand.state, StartupReviveCandidateState::Skipped);
    assert_eq!(rm_cand.reason_code.as_deref(), Some("operator_stopped"));

    // Delete agent via admin.delete -> also records operator stop without lock-order deadlock.
    let del_resp = state
        .delete_agent(
            &admin_caller("proj"),
            Some(&AgentId("a_del".into())),
            "del-agent",
        )
        .await
        .expect("delete_agent succeeds");
    assert_eq!(del_resp.status, "deleted");

    let stopped_after_del = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped after delete");
    assert!(stopped_after_del.contains("s_del", "a_del"));

    // Explicit operator launch for a_rm (fresh/replacement via AppState::launch_agent)
    // must clear the operator_stopped tombstone.
    let launch_req = SpawnRequest {
        kind: HarnessId::new("other").expect("valid harness id"),
        name: Some("rm-agent".into()),
        identity_policy: None,
        cwd: Some("/tmp".into()),
        project: Some("proj".into()),
        role: None,
        initial_prompt: None,
        resume: None,
        harness_args: Vec::new(),
        headless: true,
        backend: None,
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
    };
    let spawned = state
        .launch_agent(launch_req, "proj", Some(&admin_caller("proj")))
        .await
        .expect("explicit launch succeeds");
    assert!(!spawned.session_id.0.is_empty());

    let stopped_after_launch = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped after explicit launch");
    assert!(
        !stopped_after_launch.contains("s_rm", "a_rm"),
        "explicit operator launch must clear operator_stopped tombstone for that agent"
    );
    assert!(
        stopped_after_launch.contains("s_del", "a_del"),
        "clearing a_rm must not clear unrelated operator stops"
    );

    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn operator_stop_tombstone_write_failure_fails_remove_and_delete_closed() {
    let path = unique_split_path("stop-fail-closed");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split store");
    let store = Arc::new(daemon.compatibility_store());
    seed_live_runtime(
        &store, "a_rm_fc", "rm-fc", "s_rm_fc", "other", "acp", "online",
    )
    .await;
    seed_live_runtime(
        &store, "a_del_fc", "del-fc", "s_del_fc", "other", "acp", "online",
    )
    .await;

    let state = AppState::wire_with_registry(store.clone(), &test_config(true), mock_registry());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("boot ready");

    // Reject writes to `startup_revive_operator_stopped`.
    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER reject_operator_stop_insert
             BEFORE INSERT ON daemon_state
             WHEN NEW.key = 'startup_revive_operator_stopped'
             BEGIN SELECT RAISE(ABORT, 'injected operator stop failure'); END;
             CREATE TRIGGER reject_operator_stop_update
             BEFORE UPDATE ON daemon_state
             WHEN NEW.key = 'startup_revive_operator_stopped'
             BEGIN SELECT RAISE(ABORT, 'injected operator stop failure'); END;",
        )
        .await
        .expect("create reject triggers");

    let rm_err = state
        .remove_agent(
            &admin_caller("proj"),
            Some(&AgentId("a_rm_fc".into())),
            "rm-fc",
            false,
        )
        .await
        .expect_err("remove_agent must fail closed when operator_stopped write fails");
    assert!(
        rm_err.message.contains("injected operator stop failure"),
        "got: {rm_err:?}"
    );

    let del_err = state
        .delete_agent(
            &admin_caller("proj"),
            Some(&AgentId("a_del_fc".into())),
            "del-fc",
        )
        .await
        .expect_err("delete_agent must fail closed when operator_stopped write fails");
    assert!(
        del_err.message.contains("injected operator stop failure"),
        "got: {del_err:?}"
    );

    // R1 symmetry: after a real remove writes the tombstone, rejecting UPDATE on
    // `startup_revive_operator_stopped` must fail `launch_agent` closed (never Ok with stopped=true).
    store
        .identity_conn()
        .execute("DROP TRIGGER reject_operator_stop_insert", ())
        .await
        .expect("drop insert trigger");
    store
        .identity_conn()
        .execute("DROP TRIGGER reject_operator_stop_update", ())
        .await
        .expect("drop update trigger");
    state
        .remove_agent(
            &admin_caller("proj"),
            Some(&AgentId("a_rm_fc".into())),
            "rm-fc",
            false,
        )
        .await
        .expect("remove_agent succeeds without trigger");
    assert!(DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped")
        .contains("s_rm_fc", "a_rm_fc"));

    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER reject_operator_stop_clear_update
             BEFORE UPDATE ON daemon_state
             WHEN NEW.key = 'startup_revive_operator_stopped'
             BEGIN SELECT RAISE(ABORT, 'injected operator clear failure'); END;",
        )
        .await
        .expect("create clear-reject trigger");
    let launch_req = SpawnRequest {
        kind: HarnessId::new("other").expect("valid harness id"),
        name: Some("rm-fc".into()),
        identity_policy: None,
        cwd: Some("/tmp".into()),
        project: Some("proj".into()),
        role: None,
        initial_prompt: None,
        resume: None,
        harness_args: Vec::new(),
        headless: true,
        backend: None,
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
    };
    let launch_err = state
        .launch_agent(launch_req.clone(), "proj", Some(&admin_caller("proj")))
        .await
        .expect_err("launch_agent must fail closed when clearing operator_stopped fails");
    assert!(
        launch_err
            .message
            .contains("injected operator clear failure"),
        "got: {launch_err:?}"
    );
    assert!(DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped")
        .contains("s_rm_fc", "a_rm_fc"));

    // No-trigger mirror succeeds and clears the tombstone.
    store
        .identity_conn()
        .execute_batch("DROP TRIGGER reject_operator_stop_clear_update;")
        .await
        .expect("drop clear trigger");
    state
        .launch_agent(launch_req, "proj", Some(&admin_caller("proj")))
        .await
        .expect("launch_agent succeeds once clear succeeds");
    assert!(!DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .expect("read stopped")
        .contains("s_rm_fc", "a_rm_fc"));

    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn shutdown_snapshot_write_failure_preserves_active_witness() {
    let path = unique_split_path("shutdown-fail-witness");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split store");
    let store = Arc::new(daemon.compatibility_store());
    seed_live_runtime(
        &store, "a_sd_fc", "sd-fc", "s_sd_fc", "other", "acp", "online",
    )
    .await;

    let state = AppState::wire_with_registry(store.clone(), &test_config(true), mock_registry());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("boot ready");

    // Seed a newly live runtime after boot so shutdown actually needs to write `startup_revive_state`,
    // then inject a SQLite failure on `startup_revive_state` writes.
    seed_live_runtime(
        &store, "a_sd_new", "sd-new", "s_sd_new", "other", "acp", "online",
    )
    .await;
    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER reject_revive_state_insert
             BEFORE INSERT ON daemon_state
             WHEN NEW.key = 'startup_revive_state'
             BEGIN SELECT RAISE(ABORT, 'injected revive state failure'); END;
             CREATE TRIGGER reject_revive_state_update
             BEFORE UPDATE ON daemon_state
             WHEN NEW.key = 'startup_revive_state'
             BEGIN SELECT RAISE(ABORT, 'injected revive state failure'); END;",
        )
        .await
        .expect("create reject triggers");

    state.teardown_owned_transports_for_shutdown().await;

    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_sd_new")
        .await
        .expect("find runtime")
        .expect("runtime row");
    assert!(rt.active, "shutdown must preserve active=1 witness");
    assert!(
        rt.stopped_at.is_none(),
        "shutdown must preserve stopped_at=NULL witness"
    );
    assert_eq!(
        rt.presence.as_deref(),
        Some("online"),
        "shutdown must preserve online presence witness"
    );

    // Drop the reject triggers and confirm the next boot discovers and retains the candidate.
    store
        .identity_conn()
        .execute("DROP TRIGGER reject_revive_state_insert", ())
        .await
        .expect("drop insert trigger");
    store
        .identity_conn()
        .execute("DROP TRIGGER reject_revive_state_update", ())
        .await
        .expect("drop update trigger");
    drop(state);
    drop(daemon);
    let daemon2 = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split store");
    let store2 = Arc::new(daemon2.compatibility_store());
    let state2 = AppState::wire_with_registry(store2.clone(), &test_config(true), mock_registry());
    state2
        .wait_for_runtime_identity_ready()
        .await
        .expect("second boot ready");
    let plan = DaemonState::new(&store2)
        .startup_revive_state()
        .await
        .expect("read recovered plan")
        .expect("plan persisted on next boot");
    assert!(
        plan.candidates.iter().any(|c| c.runtime_id == "s_sd_new"),
        "next boot must recover candidate from preserved active=1 witness"
    );

    drop(daemon2);
    cleanup_db(&path);
}

#[tokio::test]
async fn boot_snapshot_write_failure_starts_degraded_and_preserves_active_witness() {
    let path = unique_split_path("boot-fail-witness");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split store");
    let store = Arc::new(daemon.compatibility_store());
    seed_live_runtime(
        &store, "a_bt_fc", "bt-fc", "s_bt_fc", "other", "acp", "online",
    )
    .await;
    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER reject_boot_revive_insert
             BEFORE INSERT ON daemon_state
             WHEN NEW.key = 'startup_revive_state'
             BEGIN SELECT RAISE(ABORT, 'injected boot revive state failure'); END;
             CREATE TRIGGER reject_boot_revive_update
             BEFORE UPDATE ON daemon_state
             WHEN NEW.key = 'startup_revive_state'
             BEGIN SELECT RAISE(ABORT, 'injected boot revive state failure'); END;",
        )
        .await
        .expect("create reject triggers");

    let state = AppState::wire_with_registry(store.clone(), &test_config(true), mock_registry());
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        state.wait_for_runtime_identity_ready(),
    )
    .await
    .expect("boot settles")
    .expect("plan-capture-only failure starts narrowly degraded rather than aborting ingress");
    assert!(
        state.is_startup_revive_degraded(),
        "daemon must enter narrow degraded mode when plan capture alone fails"
    );
    let status = state
        .startup_revive_status()
        .await
        .expect("degraded status reported");
    assert_eq!(
        status.degraded_reason.as_deref(),
        Some(nexus::daemon::app::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED)
    );
    assert_eq!(status.respawned, 0);
    assert!(status.candidates.is_empty());

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_bt_fc")
        .await
        .expect("find runtime")
        .expect("runtime row");
    assert!(
        rt.active && rt.stopped_at.is_none() && rt.presence.as_deref() == Some("online"),
        "degraded boot must preserve active=1, stopped_at=NULL, presence=online witness"
    );

    drop(state);
    drop(daemon);
    cleanup_db(&path);
}

fn supervised_candidate(
    runtime_id: &str,
    agent_id: &str,
    state: StartupReviveCandidateState,
    capped: bool,
) -> StartupReviveCandidate {
    StartupReviveCandidate {
        runtime_id: runtime_id.into(),
        agent_id: agent_id.into(),
        session_id: runtime_id.into(),
        harness: "other".into(),
        transport: "acp".into(),
        state,
        attempts: if capped { 3 } else { 2 },
        notice_status: StartupReviveNoticeStatus::None,
        reason_code: capped.then(|| "max_attempts_exceeded".into()),
        supervision: Some(HarnessSupervision {
            desired: HarnessDesiredState::Running,
            generation: 7,
            report: RuntimeSupervisionReport {
                revision: 11,
                state: if capped {
                    RuntimeSupervisionState::Capped
                } else {
                    RuntimeSupervisionState::Watching
                },
                restart_attempts: if capped { 3 } else { 2 },
                attempt_limit: 3,
                updated_at_ms: 1_000,
                next_retry_at_ms: None,
                reason: capped.then_some(RuntimeSupervisionReason::RetryLimit),
            },
        }),
    }
}

async fn capture_boot_without_launches(
    store: Arc<nexus_store::Store>,
    enabled: bool,
    epoch: &str,
) -> StartupReviveState {
    DaemonState::new(&store)
        .set_boot_epoch(epoch, now())
        .await
        .expect("set capture boot epoch");
    let state = AppState::wire_with_registry(store.clone(), &test_config(enabled), mock_registry());
    // Preserve the production pre-ingress capture path, but cancel coordinator
    // admission before it can open any adapters or consume a retained budget.
    state.shutdown_startup_revive_coordinator().await;
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("capture boot ready");
    let plan = DaemonState::new(&store)
        .startup_revive_state()
        .await
        .expect("read captured plan")
        .expect("boot capture persisted");
    assert_eq!(plan.boot_epoch, epoch);
    plan
}

#[tokio::test]
async fn failed_cap_survives_disabled_then_enabled_boot_without_a_live_witness() {
    let path = unique_split_path("t636-cap-config-toggle");
    let original = supervised_candidate(
        "s_capped",
        "a_capped",
        StartupReviveCandidateState::Failed,
        true,
    );
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        seed_live_runtime(
            &store,
            "a_capped",
            "capped-agent",
            "s_capped",
            "other",
            "acp",
            "online",
        )
        .await;
        AgentRuntimes::new(&store)
            .stop("s_capped")
            .await
            .expect("retire failed witness");
        DaemonState::new(&store)
            .update_startup_revive_state("t636_seed_cap", now(), |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "before_toggle".into(),
                    candidates: vec![original.clone()],
                });
            })
            .await
            .expect("persist legacy capped episode");
    }
    let mut migrated = None;
    for (enabled, epoch) in [
        (false, "disabled_boot"),
        (true, "enabled_boot"),
        (false, "disabled_boot_again"),
        (true, "enabled_boot_again"),
    ] {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store");
        let store = Arc::new(daemon.compatibility_store());
        // This helper fences coordinator admission before boot capture: configuration
        // changes may migrate evidence, but must not launch an adapter in this control.
        let plan = capture_boot_without_launches(store.clone(), enabled, epoch).await;
        assert_eq!(plan.candidates.len(), 1);
        let candidate = &plan.candidates[0];
        let supervision = candidate
            .supervision
            .as_ref()
            .expect("failed episode retains supervision");
        assert_eq!(candidate.state, StartupReviveCandidateState::Failed);
        assert_eq!(candidate.attempts, original.attempts);
        assert_eq!(
            supervision.generation,
            original.supervision.as_ref().unwrap().generation
        );
        assert_eq!(supervision.desired, HarnessDesiredState::Running);
        assert_eq!(supervision.report.state, RuntimeSupervisionState::Backoff);
        assert_eq!(supervision.report.restart_attempts, original.attempts);
        assert_eq!(
            supervision.report.reason,
            Some(RuntimeSupervisionReason::RetryLimit)
        );
        let deadline = supervision
            .report
            .next_retry_at_ms
            .expect("transient failed cap gets a durable retry deadline");
        if let Some(expected) = &migrated {
            assert_eq!(candidate, expected,
                "subsequent disabled/enabled boots must retain the exact migrated report and deadline without renewing the budget");
        } else {
            let previous = &original.supervision.as_ref().unwrap().report;
            assert_eq!(
                supervision.report.revision,
                previous.revision + 1,
                "legacy Capped evidence migrates once"
            );
            assert_eq!(supervision.report.attempt_limit, previous.attempt_limit);
            assert!(supervision.report.updated_at_ms > previous.updated_at_ms);
            assert!(deadline > supervision.report.updated_at_ms);
            assert!(
                deadline > now(),
                "initial cap migration must schedule a future retry"
            );
            let mut expected = original.clone();
            expected.supervision.as_mut().unwrap().report = supervision.report.clone();
            assert_eq!(candidate, &expected,
                "the first migration changes only the report, retaining failed state, intent, generation and attempts");
            migrated = Some(expected);
        }
        let runtime = AgentRuntimes::new(&store)
            .find_by_runtime_id("s_capped")
            .await
            .expect("read retained runtime")
            .expect("retained runtime descriptor");
        assert!(
            !runtime.active && runtime.stopped_at.is_some(),
            "boot evidence migration must not reactivate an adapter/runtime witness"
        );
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .expect("read stops")
            .entries
            .is_empty());
    }
    cleanup_db(&path);
}

#[tokio::test]
async fn enrolled_operator_stop_retains_exact_disabled_episode_across_boots() {
    let path = unique_split_path("t636-stop-retention");
    let expected;
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        seed_live_runtime(
            &store,
            "a_stopped_enrolled",
            "stopped-enrolled",
            "s_stopped_enrolled",
            "other",
            "acp",
            "online",
        )
        .await;
        let enrolled = supervised_candidate(
            "s_stopped_enrolled",
            "a_stopped_enrolled",
            StartupReviveCandidateState::Adopted,
            false,
        );
        DaemonState::new(&store)
            .update_startup_revive_state("t636_seed_enrolled", now(), |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "before_stop".into(),
                    candidates: vec![enrolled],
                });
            })
            .await
            .expect("persist enrolled episode");
        DaemonState::new(&store)
            .record_startup_revive_operator_stop(
                "s_stopped_enrolled",
                Some("a_stopped_enrolled"),
                2_000,
            )
            .await
            .expect("record authoritative stop");
        AgentRuntimes::new(&store)
            .stop("s_stopped_enrolled")
            .await
            .expect("stop witness");
        expected = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .expect("read stopped plan")
            .unwrap()
            .candidates
            .remove(0);
        let supervision = expected
            .supervision
            .as_ref()
            .expect("enrolled stop retained report");
        assert_eq!(supervision.desired, HarnessDesiredState::OperatorStopped);
        assert_eq!(supervision.report.state, RuntimeSupervisionState::Disabled);
        assert_eq!(
            supervision.report.reason,
            Some(RuntimeSupervisionReason::OperatorStop)
        );
    }
    for (enabled, epoch) in [
        (false, "stopped_disabled_boot"),
        (true, "stopped_enabled_boot"),
    ] {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store");
        let store = Arc::new(daemon.compatibility_store());
        let plan = capture_boot_without_launches(store.clone(), enabled, epoch).await;
        assert_eq!(
            plan.candidates,
            vec![expected.clone()],
            "already-enrolled stopped health must not disappear or reset"
        );
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .expect("read stops")
            .contains("s_stopped_enrolled", "a_stopped_enrolled"));
    }
    cleanup_db(&path);
}

#[tokio::test]
async fn newer_runtime_owns_revival_without_inheriting_historical_cap_on_next_boot() {
    let path = unique_split_path("t636-replacement-cap");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        seed_live_runtime(
            &store,
            "a_replaced",
            "old-instance",
            "s_old_capped",
            "other",
            "acp",
            "online",
        )
        .await;
        let old = supervised_candidate(
            "s_old_capped",
            "a_replaced",
            StartupReviveCandidateState::Failed,
            true,
        );
        DaemonState::new(&store)
            .update_startup_revive_state("t636_seed_replaced_cap", now(), |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "before_replacement".into(),
                    candidates: vec![old],
                });
            })
            .await
            .expect("persist old cap");
        seed_additional_runtime(
            &store,
            "a_replaced",
            "new-instance",
            "s_new_replacement",
            "other",
            "acp",
            "online",
        )
        .await;
    }
    for epoch in ["replacement_boot", "replacement_second_boot"] {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store");
        let store = Arc::new(daemon.compatibility_store());
        let plan = capture_boot_without_launches(store.clone(), true, epoch).await;
        let old = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_old_capped")
            .expect("historical cap retained");
        assert_eq!(old.state, StartupReviveCandidateState::Skipped);
        assert_eq!(old.reason_code.as_deref(), Some("replaced"));
        assert_eq!(
            old.attempts, 3,
            "replacement does not erase the old audit budget"
        );
        let current = plan.candidates.iter().find(|c| c.runtime_id == "s_new_replacement")
            .expect("new runtime must retain the agent's revival slot even after live inventory disappears");
        assert_eq!(current.agent_id, "a_replaced");
        assert_eq!(current.state, StartupReviveCandidateState::Pending);
        assert_eq!(
            current.attempts, 0,
            "new runtime must not inherit its predecessor's exhausted attempts"
        );
        let fresh = current
            .supervision
            .as_ref()
            .expect("replacement has its own health episode");
        assert_eq!(
            fresh.generation, 1,
            "capture must not copy old runtime generation"
        );
        assert_eq!(fresh.report.restart_attempts, 0);
        assert!(
            fresh.report.revision < old.supervision.as_ref().unwrap().report.revision,
            "revision is per exact runtime, not inherited from the predecessor"
        );
        // A crash after pre-ingress presume-dead leaves no active witness for
        // either runtime. The next merge must still choose the newer candidate.
        AgentRuntimes::new(&store)
            .stop("s_new_replacement")
            .await
            .expect("simulate post-capture presume-dead");
    }
    cleanup_db(&path);
}

#[tokio::test]
async fn first_enabled_boot_discovers_offline_exact_runtime_without_mail_but_respects_operator_stop(
) {
    let path = unique_split_path("t636-offline-first-discovery");
    let offline = SessionId("s_offline_discovery_exact".into());
    let stopped = SessionId("s_offline_operator_stop".into());
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        seed_live_runtime(
            &store,
            "a_offline_discovery",
            "offline-managed-agent",
            &offline.0,
            "other",
            "acp",
            "online",
        )
        .await;
        seed_live_runtime(
            &store,
            "a_offline_stopped",
            "offline-stopped-agent",
            &stopped.0,
            "other",
            "acp",
            "online",
        )
        .await;
        for session in [&offline, &stopped] {
            AgentRuntimes::new(&store)
                .stop(&session.0)
                .await
                .expect("retire prior active runtime");
            Sessions::new(&store)
                .set_presence(session, nexus_contracts::Presence::Offline)
                .await
                .expect("materialize offline session");
            assert!(Inbox::new(&store)
                .pending_for(session, "proj", 1)
                .await
                .expect("read empty inbox")
                .is_empty());
        }
        DaemonState::new(&store)
            .record_startup_revive_operator_stop(&stopped.0, Some("a_offline_stopped"), now())
            .await
            .expect("record counterpart operator stop");
        assert!(DaemonState::new(&store)
            .startup_revive_state()
            .await
            .expect("read absent prior plan")
            .is_none());
        let tombstones = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .expect("read tombstones");
        assert!(!tombstones.contains(&offline.0, "a_offline_discovery"));
        assert!(tombstones.contains(&stopped.0, "a_offline_stopped"));
    }
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store");
        let store = Arc::new(daemon.compatibility_store());
        let plan =
            capture_boot_without_launches(store.clone(), true, "offline_discovery_boot").await;
        assert_eq!(
            plan.candidates.len(),
            1,
            "empty mail is no barrier to first discovery, but an operator stop is"
        );
        let current = &plan.candidates[0];
        assert_eq!(current.runtime_id, offline.0);
        assert_eq!(current.session_id, offline.0);
        assert_eq!(current.agent_id, "a_offline_discovery");
        assert_eq!(current.transport, "acp");
        assert_eq!(current.state, StartupReviveCandidateState::Pending);
        assert_eq!(
            current.attempts, 0,
            "discovery must not charge an unopened attempt"
        );
        let supervision = current
            .supervision
            .as_ref()
            .expect("new exact-runtime supervision episode");
        assert_eq!(supervision.desired, HarnessDesiredState::Running);
        assert_eq!(supervision.generation, 1);
        assert_eq!(
            supervision.report.state,
            RuntimeSupervisionState::Restarting
        );
        assert_eq!(supervision.report.restart_attempts, 0);
        assert!(plan
            .candidates
            .iter()
            .all(|candidate| candidate.runtime_id != stopped.0));
        let stopped_runtime = AgentRuntimes::new(&store)
            .find_by_runtime_id(&stopped.0)
            .await
            .expect("read stopped counterpart")
            .expect("retained stopped runtime");
        assert_eq!(stopped_runtime.agent_id, "a_offline_stopped");
        assert!(!stopped_runtime.active);
        assert!(stopped_runtime.stopped_at.is_some());
        assert_eq!(stopped_runtime.presence.as_deref(), Some("offline"));
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .expect("read retained stop")
            .contains(&stopped.0, "a_offline_stopped"));
        for session in [&offline, &stopped] {
            assert!(Inbox::new(&store)
                .pending_for(session, "proj", 1)
                .await
                .expect("inbox remains empty")
                .is_empty());
        }
    }
    cleanup_db(&path);
}

#[tokio::test]
async fn short_adoption_keeps_failed_attempts_across_repeated_boot_and_config_changes() {
    let path = unique_split_path("t636-short-adoption-budget");
    let mut adopted = supervised_candidate(
        "s_short_adoption",
        "a_short_adoption",
        StartupReviveCandidateState::Adopted,
        false,
    );
    // Native adoption has just been observed; no supervisor stability interval
    // has certified a new budget before this process exits/reboots.
    adopted.supervision.as_mut().unwrap().report.updated_at_ms = now();
    let stable = supervised_candidate(
        "s_certified_stable",
        "a_certified_stable",
        StartupReviveCandidateState::Respawned,
        false,
    );
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split store");
        let store = daemon.compatibility_store();
        for (aid, name, sid) in [
            ("a_short_adoption", "short-adoption", "s_short_adoption"),
            (
                "a_certified_stable",
                "certified-stable",
                "s_certified_stable",
            ),
        ] {
            seed_live_runtime(&store, aid, name, sid, "other", "acp", "online").await;
            AgentRuntimes::new(&store)
                .stop(sid)
                .await
                .expect("retire departed runtime witness");
        }
        DaemonState::new(&store)
            .update_startup_revive_state("t636_seed_short_adoption", now(), |plan| {
                *plan = Some(StartupReviveState {
                    boot_epoch: "before_short_adoption_reboot".into(),
                    candidates: vec![adopted.clone(), stable.clone()],
                });
            })
            .await
            .expect("persist adoption and certified-stability counterparts");
    }
    for (enabled, epoch) in [
        (true, "adopted_enabled_boot"),
        (true, "adopted_repeated_enabled_boot"),
        (false, "adopted_disabled_boot"),
        (true, "adopted_reenabled_boot"),
        (true, "adopted_final_enabled_boot"),
    ] {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("reopen split store");
        let store = Arc::new(daemon.compatibility_store());
        // Coordinator admission is canceled before capture: neither budget
        // preservation nor a config toggle is permission to launch an adapter.
        let plan = capture_boot_without_launches(store.clone(), enabled, epoch).await;
        assert_eq!(plan.candidates.len(), 2);
        for (expected, expected_attempts) in [(&adopted, adopted.attempts), (&stable, 0)] {
            let current = plan
                .candidates
                .iter()
                .find(|candidate| candidate.runtime_id == expected.runtime_id)
                .expect("exact retained candidate");
            assert_eq!(current.agent_id, expected.agent_id);
            assert_eq!(current.session_id, expected.session_id);
            assert_eq!(current.harness, expected.harness);
            assert_eq!(current.transport, expected.transport);
            assert_eq!(
                current.attempts, expected_attempts,
                "epoch={epoch}: only certified Respawned may renew the crash-loop budget"
            );
            assert_eq!(
                current.state,
                if enabled {
                    StartupReviveCandidateState::Pending
                } else {
                    StartupReviveCandidateState::Skipped
                }
            );
            assert_eq!(current.notice_status, StartupReviveNoticeStatus::None);
            let supervision = current
                .supervision
                .as_ref()
                .expect("typed episode retained");
            let original_supervision = expected.supervision.as_ref().unwrap();
            assert_eq!(
                supervision.generation, original_supervision.generation,
                "boot/config capture must not create another supervision episode"
            );
            assert_eq!(supervision.desired, original_supervision.desired);
            assert_eq!(
                supervision.report.restart_attempts, expected_attempts,
                "the report must preserve the same native-attempt accounting"
            );
            let runtime = AgentRuntimes::new(&store)
                .find_by_runtime_id(&expected.runtime_id)
                .await
                .expect("read retained runtime")
                .expect("runtime descriptor retained");
            assert!(
                !runtime.active && runtime.stopped_at.is_some(),
                "boot capture must not launch or reactivate a native runtime"
            );
            assert!(Inbox::new(&store)
                .pending_for(&SessionId(expected.session_id.clone()), "proj", 1)
                .await
                .expect("read empty mailbox")
                .is_empty());
        }
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .expect("read operator stops")
            .entries
            .is_empty());
    }
    cleanup_db(&path);
}

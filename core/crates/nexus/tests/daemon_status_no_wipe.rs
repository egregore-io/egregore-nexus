use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::daemon_ipc::{handle_request, spawn_daemon_ipc};
use nexus::daemon::process_guard::DaemonSingleton;
use nexus::daemon::AppState;
use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, Locality, RegisterRequest,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{IdentitySessions, Sessions};
use nexus_store::DaemonStore;

async fn seed_live_store(
    home: &std::path::Path,
) -> (DaemonSingleton, Arc<AppState>, String, String, String) {
    let db_path = home.join("nexus.db");
    let singleton = DaemonSingleton::acquire(home.to_str().unwrap()).expect("acquire daemon lock");
    let daemon = DaemonStore::open_for_daemon_boot(db_path.to_str().unwrap())
        .await
        .expect("open daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_with_registry(store.clone(), &cfg, AdapterRegistry::new());
    tokio::time::timeout(
        Duration::from_secs(2),
        state.wait_for_runtime_identity_ready(),
    )
    .await
    .expect("runtime identity ready timeout")
    .expect("runtime identity ready");

    let client_key = "ck_live_agent_status_guard_key".to_string();
    let reg = state
        .identity
        .register(RegisterRequest {
            name: Some("live-worker".into()),
            agent_id: None,
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "live-worker-h1".into(),
            project: "default".into(),
            client_key: client_key.clone(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            cwd: None,
            access: None,
            role: None,
        })
        .await
        .expect("register live agent");
    let agent_id = reg.agent_id.expect("registered agent_id").0;
    state
        .store
        .conn
        .execute(
            "INSERT OR REPLACE INTO live_sessions (runtime_id, presence, connection_id, boot_epoch, updated_at) VALUES (?1, 'online', NULL, 'boot_status_guard', 1)",
            libsql::params![reg.session_id.0.clone()],
        )
        .await
        .expect("seed live_sessions row");

    (
        singleton,
        Arc::new(state),
        reg.session_id.0,
        agent_id,
        client_key,
    )
}

async fn count_rows(store: &nexus_store::Store, table: &str) -> i64 {
    let mut rows = store
        .conn
        .query(&format!("SELECT COUNT(*) FROM {table}"), ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get(0).unwrap()
}

#[tokio::test]
async fn daemon_store_refuses_boot_open_while_locked_and_read_only_never_mutates() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let db_path = home.join("nexus.db");
    let (_singleton, state, sid, _aid, _ck) = seed_live_store(home).await;

    assert_eq!(count_rows(&state.store, "sessions").await, 1);
    assert_eq!(count_rows(&state.store, "live_sessions").await, 1);

    // A second caller opening DaemonStore without holding daemon.lock must be refused
    // before migrations or transport_boot_reconcile can touch either DB.
    let err = match DaemonStore::open(db_path.to_str().unwrap()).await {
        Ok(_) => panic!("DaemonStore::open must refuse while daemon.lock is held"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("daemon.lock"),
        "expected daemon.lock guard error, got: {err}"
    );
    assert_eq!(count_rows(&state.store, "sessions").await, 1);
    assert_eq!(count_rows(&state.store, "live_sessions").await, 1);

    // Read-only identity open succeeds while locked, refuses writes, and leaves both DBs intact.
    let ro = DaemonStore::open_identity_read_only(db_path.to_str().unwrap())
        .await
        .expect("read-only identity open");
    assert!(
        ro.identity_conn()
            .execute("DELETE FROM identity_sessions", ())
            .await
            .is_err(),
        "read-only open must reject writes"
    );
    let _ = nexus::daemon::account_launch::find_unlinked_agents_from_identity(&ro, home)
        .await
        .expect("read-only unlinked scan");
    assert_eq!(count_rows(&state.store, "sessions").await, 1);
    assert_eq!(count_rows(&state.store, "live_sessions").await, 1);
    let mut id_rows = ro
        .identity_conn()
        .query("SELECT COUNT(*) FROM identity_sessions", ())
        .await
        .unwrap();
    assert_eq!(
        id_rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap(),
        1
    );
    assert_eq!(
        sid,
        Sessions::new(&state.store).list_all().await.unwrap()[0]
            .session_id
            .0
    );
}

#[tokio::test]
async fn status_and_doctor_against_running_daemon_change_nothing_as_operator_or_agent() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let (_singleton, state, sid, _aid, client_key) = seed_live_store(home).await;
    let ipc = spawn_daemon_ipc((*state).clone(), "boot_status_guard".into(), home)
        .expect("spawn daemon ipc");
    let token = ipc.endpoint().token.clone();

    let nexus_bin = env!("CARGO_BIN_EXE_nexus");

    // 1. Agent scope (NEXUS_CLIENT_KEY / NEXUS_SESSION_ID / NEXUS_NAME set) -> refusal must NOT
    //    be treated as offline and must NOT open or modify either database.
    for sub in ["status", "doctor"] {
        let out = Command::new(nexus_bin)
            .args(["daemon", sub])
            .env("NEXUS_HOME", home)
            .env("NEXUS_CLIENT_KEY", &client_key)
            .env("NEXUS_SESSION_ID", &sid)
            .env("NEXUS_NAME", "live-worker")
            .env("NEXUS_IPC_TOKEN", &token)
            .output()
            .expect("run nexus daemon subcommand as agent");
        let _ = out.status;
        assert_eq!(
            count_rows(&state.store, "sessions").await,
            1,
            "agent `daemon {sub}` must not wipe sessions"
        );
        assert_eq!(
            count_rows(&state.store, "live_sessions").await,
            1,
            "agent `daemon {sub}` must not wipe live_sessions"
        );
    }

    // 2. Operator scope without daemon.pid (simulating stale/missing pidfile while daemon.lock
    //    is still held) must still detect the live daemon and leave both DBs untouched.
    let _ = std::fs::remove_file(home.join("daemon.pid"));
    for sub in ["status", "doctor"] {
        let out = Command::new(nexus_bin)
            .args(["daemon", sub])
            .env("NEXUS_HOME", home)
            .env_remove("NEXUS_CLIENT_KEY")
            .env_remove("NEXUS_SESSION_ID")
            .env_remove("NEXUS_NAME")
            .output()
            .expect("run nexus daemon subcommand as operator");
        let _ = out.status;
        assert_eq!(
            count_rows(&state.store, "sessions").await,
            1,
            "operator `daemon {sub}` must not wipe sessions"
        );
        assert_eq!(
            count_rows(&state.store, "live_sessions").await,
            1,
            "operator `daemon {sub}` must not wipe live_sessions"
        );
    }

    ipc.shutdown().await;
}

#[tokio::test]
async fn resolve_client_key_self_heals_missing_session_from_identity_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let (_singleton, state, sid, aid, client_key) = seed_live_store(home).await;
    assert!(IdentitySessions::new(&state.store)
        .find_by_client_key(&client_key)
        .await
        .unwrap()
        .is_some());

    // Simulate the running daemon losing its boot-scoped `sessions` entry.
    state
        .store
        .conn
        .execute(
            "DELETE FROM sessions WHERE session_id = ?1",
            libsql::params![sid.clone()],
        )
        .await
        .unwrap();
    assert_eq!(count_rows(&state.store, "sessions").await, 0);

    let test_token = "tok_status_guard_test";
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: "self-heal-whoami".into(),
        token: test_token.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("live-worker".into()),
            project: "default".into(),
            session_id: Some(sid.clone()),
            agent_id: Some(aid.clone()),
            runtime_id: Some(sid.clone()),
            client_key: Some(client_key.clone()),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::json!({}),
        },
    };
    let resp = handle_request(&state, test_token, req).await;
    assert!(
        resp.error.is_none(),
        "daemon must self-heal missing session row from identity_sessions instead of refusing: {:?}",
        resp.error
    );
    assert_eq!(count_rows(&state.store, "sessions").await, 1);

    // An unknown client key must still be refused.
    let bad_req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: "unknown-key-whoami".into(),
        token: test_token.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("unknown".into()),
            project: "default".into(),
            session_id: None,
            agent_id: None,
            runtime_id: None,
            client_key: Some("ck_never_registered".into()),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::json!({}),
        },
    };
    let bad_resp = handle_request(&state, test_token, bad_req).await;
    assert!(
        bad_resp.error.is_some(),
        "unknown client key must still be refused"
    );
}

#[tokio::test]
async fn self_heal_fails_atomically_without_partial_row_and_recovers_on_concurrent_lookups() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let (_singleton, state, sid, aid, client_key) = seed_live_store(home).await;

    state
        .store
        .conn
        .execute(
            "DELETE FROM sessions WHERE session_id = ?1",
            libsql::params![sid.clone()],
        )
        .await
        .unwrap();
    state
        .store
        .conn
        .execute_batch(
            "CREATE TRIGGER fail_session_insert
             BEFORE INSERT ON sessions
             BEGIN
               SELECT RAISE(FAIL, 'simulated atomic insert failure');
             END;",
        )
        .await
        .unwrap();

    let test_token = "tok_bind_fail_test";
    let make_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: id.into(),
        token: test_token.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("live-worker".into()),
            project: "default".into(),
            session_id: Some(sid.clone()),
            agent_id: Some(aid.clone()),
            runtime_id: Some(sid.clone()),
            client_key: Some(client_key.clone()),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::json!({}),
        },
    };

    let mut started_rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM developer_events", ())
        .await
        .unwrap();
    let started_before_fail: i64 = started_rows.next().await.unwrap().unwrap().get(0).unwrap();

    let failed = handle_request(&state, test_token, make_req("bind-fail-1")).await;
    assert!(
        failed.error.is_some(),
        "atomic insert failure must fail the request"
    );
    assert_eq!(
        count_rows(&state.store, "sessions").await,
        0,
        "failed self-heal must leave zero partial session rows"
    );
    let mut started_mid_rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM developer_events", ())
        .await
        .unwrap();
    let started_after_fail: i64 = started_mid_rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(
        started_after_fail, started_before_fail,
        "failed self-heal must publish no lifecycle started event"
    );

    // Concurrent authenticated lookups after clearing the fault must all resolve to the single
    // bound row with agent_id already populated (never observing an unbound row).
    state
        .store
        .conn
        .execute_batch("DROP TRIGGER fail_session_insert;")
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    for i in 0..8 {
        let st = state.clone();
        let req = make_req(&format!("concurrent-self-heal-{i}"));
        set.spawn(async move { handle_request(&st, test_token, req).await });
    }
    while let Some(joined) = set.join_next().await {
        let resp = joined.expect("join concurrent self-heal task");
        assert!(
            resp.error.is_none(),
            "concurrent self-heal request must succeed: {:?}",
            resp.error
        );
        let result = resp.result.expect("whoami result payload");
        assert_eq!(result["agentId"].as_str(), Some(aid.as_str()));
    }
    let rows = Sessions::new(&state.store).list_all().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].agent_id.as_deref(), Some(aid.as_str()));
    let mut started_after_rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM developer_events", ())
        .await
        .unwrap();
    let started_after_retry: i64 = started_after_rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert!(
        started_after_retry > started_before_fail,
        "lifecycle started event must be published once the atomic bound insert succeeds"
    );
}

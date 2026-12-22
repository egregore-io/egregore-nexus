use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::hook_decisions::HookDecisionBroker;
use nexus::daemon::AppState;
use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::HarnessId;
use nexus_store::DaemonStore;

#[tokio::test]
async fn daemon_acp_host_capture_does_not_deadlock_on_agy_claude_or_codex() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let state = AppState::wire_with_registry(
        store.clone(),
        &Config::default(),
        AdapterRegistry::new(),
    )
    .with_hook_decisions(broker);
    state.wait_for_runtime_identity_ready().await.unwrap();

    for harness_name in ["agy", "claude", "codex"] {
        let registered = state
            .identity
            .register(nexus_contracts::RegisterRequest {
                agent_id: None,
                name: Some(format!("capture-no-deadlock-{harness_name}")),
                harness: HarnessId::new(harness_name).unwrap(),
                harness_session_id: String::new(),
                project: "default".into(),
                client_key: format!("capture-key-{harness_name}"),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();

        let captured = tokio::time::timeout(
            Duration::from_secs(10),
            state.capture_acp_host_for_test(&registered.session_id),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("DaemonAcpHost::capture deadlocked for harness={harness_name}")
        })
        .unwrap_or_else(|err| {
            panic!("DaemonAcpHost::capture failed for harness={harness_name}: {err:?}")
        })
        .expect("captured ACP host");
        assert_eq!(captured.hooks.runtime_id, registered.session_id);
    }

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn daemon_acp_host_capture_does_not_starve_concurrent_identity_write() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let state = AppState::wire_with_registry(
        store.clone(),
        &Config::default(),
        AdapterRegistry::new(),
    )
    .with_hook_decisions(broker);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let registered = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("capture-concurrent-write-agy".into()),
            harness: HarnessId::new("agy").unwrap(),
            harness_session_id: String::new(),
            project: "default".into(),
            client_key: "capture-concurrent-write-key".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Agent,
            kind: None,
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some(dir.path().to_string_lossy().into_owned()),
        })
        .await
        .unwrap();

    let sid = registered.session_id.clone();
    let state_capture = state.clone();
    let capture_task =
        tokio::spawn(async move { state_capture.capture_acp_host_for_test(&sid).await });

    // Concurrently execute identity-authority write transactions while capture() is running
    // (analogous to live daemon IPC writes). Because _identity_fence is dropped immediately after
    // reading the paired identity rows, writes must never starve behind capture().
    let store_writer = store.clone();
    let write_task = tokio::spawn(async move {
        for i in 0..5 {
            let txn = tokio::time::timeout(
                Duration::from_secs(2),
                store_writer.begin_identity_write_txn("test-concurrent-ipc-write"),
            )
            .await
            .unwrap_or_else(|_| panic!("concurrent identity write #{i} starved behind capture()"))
            .unwrap();
            txn.commit().await.unwrap();
            tokio::task::yield_now().await;
        }
    });

    let (capture_res, write_res) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(10), capture_task),
        tokio::time::timeout(Duration::from_secs(10), write_task),
    );
    write_res
        .expect("concurrent identity write task timed out")
        .expect("concurrent identity write task panicked");
    let captured = capture_res
        .expect("capture() timed out")
        .expect("capture() task panicked")
        .expect("capture() failed")
        .expect("captured ACP host");
    assert_eq!(captured.hooks.runtime_id, registered.session_id);

    state.teardown_owned_transports_for_shutdown().await;
}

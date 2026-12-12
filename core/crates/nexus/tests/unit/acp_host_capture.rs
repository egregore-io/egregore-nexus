#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;

use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::HarnessId;
use nexus_store::{repos::Sessions, DaemonStore};

use super::{super::AppState, HookDecisionBroker};

#[tokio::test]
async fn daemon_acp_host_capture_serializes_behind_split_identity_writer_fence() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    assert!(
        store.has_split_authority(),
        "DaemonStore::compatibility_store must exercise split identity authority"
    );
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
            name: Some("split-fence-agent".into()),
            harness: HarnessId::new("opencode").unwrap(),
            harness_session_id: String::new(),
            project: "default".into(),
            client_key: "split-fence-key".into(),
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

    // Hold the split identity authority's write transaction (which acquires the identity
    // authority's `write_lock`, distinct from the transport store's `write_lock`).
    let txn = store
        .begin_identity_write_txn("test-split-rebind")
        .await
        .unwrap();
    assert!(
        store.write_lock().try_lock().is_ok(),
        "transport write_lock must be distinct from the held split identity write fence"
    );

    let agent_concrete = state
        .agent_concrete
        .clone()
        .expect("concrete agent service");
    let sid = registered.session_id.clone();
    let mut capture_task =
        tokio::spawn(async move { agent_concrete.capture_acp_host_for_test(&sid).await });

    // Capture must serialize behind the held split identity write fence rather than reading
    // uncommitted/mid-rebind rows under the transport mutex.
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut capture_task)
            .await
            .is_err(),
        "DaemonAcpHost::capture must wait for the split identity authority write fence"
    );

    // Disable the agent inside the held split identity write transaction and commit.
    let agent_id = Sessions::new(&store)
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap()
        .agent_id
        .expect("registered agent_id");
    txn.execute(
        "UPDATE agents SET disabled_at = 1 WHERE agent_id = ?1",
        [agent_id.as_str()],
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Once the split identity write commits, capture unblocks and observes the post-commit
    // disabled identity atomically.
    let outcome = tokio::time::timeout(Duration::from_secs(2), capture_task)
        .await
        .expect("capture must unblock once split identity write txn commits")
        .unwrap();
    let err =
        outcome.expect_err("capture must refuse an agent disabled by the preceding identity txn");
    assert!(
        err.message.contains("disabled"),
        "expected disabled agent refusal after split identity commit, got: {err:?}"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[test]
fn headless_acp_bus_mcp_allowlist_excludes_destructive_bus_management() {
    let registry_names: Vec<&str> = crate::cli::commands::mcp::tools::registry()
        .into_iter()
        .map(|def| def.name)
        // The general bus tool includes force-expire and discard, never auto-approve it.
        .filter(|name| *name != "bus")
        .collect();
    assert_eq!(
        crate::daemon::hook_decisions::NEXUS_BUS_MCP_AUTO_ALLOW_TOOLS,
        registry_names.as_slice(),
        "Only the established conversation tools are auto-allowed"
    );
}

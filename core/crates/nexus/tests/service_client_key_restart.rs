use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::{HarnessId, Kind, Locality, RegisterRequest, Tier};
use nexus_store::repos::{IdentitySessions, Sessions};
use nexus_store::DaemonStore;

#[tokio::test]
async fn service_agent_client_key_survives_daemon_restart_and_respects_clear() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("t1656_service_restart.db");
    let client_key = "id_service_box_outbox_stable_key";
    let registered_session_id;
    let registered_agent_id;

    // Boot 1: register an external service agent (`--agent other`, `kind=agent`, no daemon transport).
    {
        let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
            .await
            .expect("boot 1 daemon store");
        let store = Arc::new(daemon.compatibility_store());
        let state =
            AppState::wire_with_registry(store.clone(), &Config::default(), AdapterRegistry::new());
        tokio::time::timeout(
            Duration::from_secs(2),
            state.wait_for_runtime_identity_ready(),
        )
        .await
        .expect("boot 1 ready timeout")
        .expect("boot 1 ready");

        let resp = state
            .identity
            .register(RegisterRequest {
                name: Some("box-outbox".into()),
                agent_id: None,
                harness: HarnessId::new("other").expect("other harness"),
                harness_session_id: "box-outbox-harness-1".into(),
                project: "default".into(),
                client_key: client_key.into(),
                runtime_credential: None,
                tier: Tier::Agent,
                kind: Some(Kind::Agent),
                locality: Locality::Local,
                access: None,
                role: None,
                cwd: Some("/tmp".into()),
            })
            .await
            .expect("register service agent");

        registered_session_id = resp.session_id.clone();
        registered_agent_id = resp.agent_id.expect("durable agent id assigned").0;

        // Verify durable continuity capsule was persisted in identity_sessions.
        let capsule = IdentitySessions::new(&store)
            .find(&registered_session_id.0)
            .await
            .expect("find capsule")
            .expect("external service agent must persist identity_sessions capsule");
        assert_eq!(capsule.agent_id, registered_agent_id);
        assert_eq!(capsule.harness, "other");
        assert_eq!(capsule.mode, "external");
        assert_eq!(capsule.backend, None);
        assert!(capsule.client_key.is_some());

        drop(state);
        drop(store);
        drop(daemon);
    }

    // Boot 2: fresh DaemonStore wipes the boot-scoped sessions table; boot restoration must
    // rehydrate the service agent's client_key with transport=None (externally drained).
    {
        let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
            .await
            .expect("boot 2 daemon store");
        let store = Arc::new(daemon.compatibility_store());
        let state =
            AppState::wire_with_registry(store.clone(), &Config::default(), AdapterRegistry::new());
        tokio::time::timeout(
            Duration::from_secs(2),
            state.wait_for_runtime_identity_ready(),
        )
        .await
        .expect("boot 2 ready timeout")
        .expect("boot 2 ready");

        let restored = Sessions::new(&store)
            .find_by_client_key_any_project(client_key)
            .await
            .expect("lookup by client_key")
            .expect("service agent client_key must resolve immediately after daemon restart");
        assert_eq!(restored.session_id, registered_session_id);
        assert_eq!(
            restored.agent_id.as_deref(),
            Some(registered_agent_id.as_str())
        );
        assert_eq!(restored.name.as_deref(), Some("box-outbox"));
        assert_eq!(restored.agent.as_deref(), Some("other"));
        assert_eq!(restored.transport, None);

        // Explicitly clearing the client_key must not fabricate a random replacement on boot 3.
        Sessions::new(&store)
            .clear_client_key(&registered_session_id)
            .await
            .expect("clear client key");

        drop(state);
        drop(store);
        drop(daemon);
    }

    // Boot 3: cleared external capsule is not rehydrated with a fabricated key.
    {
        let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
            .await
            .expect("boot 3 daemon store");
        let store = Arc::new(daemon.compatibility_store());
        let state =
            AppState::wire_with_registry(store.clone(), &Config::default(), AdapterRegistry::new());
        tokio::time::timeout(
            Duration::from_secs(2),
            state.wait_for_runtime_identity_ready(),
        )
        .await
        .expect("boot 3 ready timeout")
        .expect("boot 3 ready");

        assert!(
            Sessions::new(&store)
                .find_by_session_id(&registered_session_id)
                .await
                .expect("lookup cleared session")
                .is_none(),
            "cleared external service agent capsule must not be rehydrated with a fabricated key"
        );

        drop(state);
        drop(store);
        drop(daemon);
    }
}

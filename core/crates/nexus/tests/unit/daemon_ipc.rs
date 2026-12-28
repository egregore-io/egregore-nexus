#![cfg(test)]

use std::path::{Path, PathBuf};

use super::*;

#[test]
fn daemon_ipc_paths_are_pinned_for_unix_and_windows() {
    assert_eq!(
        endpoint_path_for_platform(Path::new("/tmp/nexus"), false),
        PathBuf::from("/tmp/nexus/daemon-ipc.sock")
    );
    assert_eq!(
        endpoint_path_for_platform(Path::new(r"C:\Users\Example\.nexus"), true),
        PathBuf::from(r"\\.\pipe\nexus-daemon-ipc-8fcd70d133e61d67")
    );
    assert_eq!(
        endpoint_path_for_platform(Path::new(r"\\?\C:\Users\Example\.nexus"), true),
        PathBuf::from(r"\\.\pipe\nexus-daemon-ipc-8fcd70d133e61d67")
    );
    assert_eq!(
        endpoint_path_for_platform(Path::new("c:/users/example/.nexus/"), true),
        PathBuf::from(r"\\.\pipe\nexus-daemon-ipc-8fcd70d133e61d67")
    );
}

#[test]
fn peer_ingress_requires_a_bound_non_admin_caller_and_supported_command() {
    use nexus_store::command_kinds;

    let legacy_peer = DaemonIpcCaller {
        name: Some("mailbox@other-node".into()),
        project: "default".into(),
        session_id: Some("peer:other-node:session".into()),
        runtime_id: Some("peer:other-node:session".into()),
        principal_id: Some("peer:other-node:mailbox".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let uuid_peer = DaemonIpcCaller {
        name: Some("operator@milan".into()),
        project: "default".into(),
        session_id: Some("peer:lnk_550e8400-e29b-41d4-a716-446655440000:operator".into()),
        runtime_id: Some("peer:lnk_550e8400-e29b-41d4-a716-446655440000:operator".into()),
        principal_id: Some("peer:lnk_550e8400-e29b-41d4-a716-446655440000:operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let renamed_legacy_peer = DaemonIpcCaller {
        name: Some("mailbox@other-node-laptop".into()),
        ..legacy_peer.clone()
    };
    let renamed_uuid_peer = DaemonIpcCaller {
        name: Some("operator@milan-laptop".into()),
        ..uuid_peer.clone()
    };

    let send = command_kinds::message_post::SEND;
    assert!(is_gateway_delegated_peer_principal(send, &legacy_peer));
    assert!(is_gateway_delegated_peer_principal(send, &uuid_peer));
    assert!(is_gateway_delegated_peer_principal(
        send,
        &renamed_legacy_peer
    ));
    assert!(is_gateway_delegated_peer_principal(
        send,
        &renamed_uuid_peer
    ));
    // T-1084 Gateway boundary rule: daemon validates structural delegated-peer identity shape
    // and never duplicates outside peer command allowlists (enforced strictly in Gateway).
    assert!(is_gateway_delegated_peer_principal(
        command_kinds::harness::SWITCH_MODE,
        &DaemonIpcCaller {
            access: Some("peer:owner".into()),
            ..uuid_peer.clone()
        }
    ));

    for refused in [
        DaemonIpcCaller {
            tier: Tier::Admin,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            locality: Locality::External,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            locality: Locality::Local,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            agent_id: Some("local-agent".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            client_key: Some("ck_spoof".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            access: None,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            project: "other".into(),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            runtime_id: Some("local-runtime".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            runtime_id: None,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            principal_id: Some("peer:wrong-node:operator".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            principal_id: Some("peer:wrong-node:mailbox".into()),
            ..legacy_peer.clone()
        },
        DaemonIpcCaller {
            session_id: Some("peer::operator".into()),
            runtime_id: Some("peer::operator".into()),
            principal_id: Some("peer::operator".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            session_id: Some("peer:bad ns:operator".into()),
            runtime_id: Some("peer:bad ns:operator".into()),
            principal_id: Some("peer:bad ns:operator".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            session_id: Some("peer:only_ns".into()),
            runtime_id: Some("peer:only_ns".into()),
            principal_id: Some("peer:only_ns".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            session_id: Some("peer:.bad:operator".into()),
            runtime_id: Some("peer:.bad:operator".into()),
            principal_id: Some("peer:.bad:operator".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            kind: Kind::Notification,
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            name: Some("operator".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            name: Some("@milan".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            name: Some("operator@".into()),
            ..uuid_peer.clone()
        },
        DaemonIpcCaller {
            name: Some("operator@bad label".into()),
            ..uuid_peer
        },
    ] {
        assert!(
            !is_gateway_delegated_peer_principal(send, &refused),
            "expected delegated peer caller to be refused: {refused:?}"
        );
    }
}

#[tokio::test]
async fn daemon_ipc_initializes_node_id_and_exposes_it_in_endpoint_and_store_status() {
    #[cfg(unix)]
    let base = std::path::PathBuf::from("/tmp");
    #[cfg(not(unix))]
    let base = std::env::temp_dir();
    let dir = base.join(format!(
        "nx-nid-{}-{}",
        std::process::id(),
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = nexus_common::Config::default();
    let state = crate::daemon::AppState::wire_pty_with_gateway_stream(store, &config, None)
        .with_nexus_home(dir.to_string_lossy().to_string());
    let handle = spawn_daemon_ipc(state.clone(), "boot_node_id_test".into(), &dir).unwrap();

    let expected_node_id = nexus_common::derive_node_id().ok();
    assert!(
        !dir.join("node.json").exists(),
        "node.json must not be created; node_id is always derived from the machine"
    );
    assert_eq!(handle.endpoint().node_id, expected_node_id);
    let persisted_endpoint = read_daemon_ipc_endpoint(&dir).unwrap();
    assert_eq!(persisted_endpoint.node_id, expected_node_id);

    let status_res = handle_request(
        &state,
        &handle.endpoint().token,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: handle.endpoint().token.clone(),
            request_id: "req-node-id-status".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("operator".into()),
                project: "default".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
                runtime_id: Some("local-operator".into()),
                client_key: None,
                kind: Kind::Human,
                locality: Locality::Local,
                access: None,
                principal_id: None,
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "local.daemon.storeStatus".into(),
                params: serde_json::Value::Null,
            },
        },
    )
    .await;
    assert!(status_res.error.is_none(), "{:?}", status_res.error);
    let snapshot: DaemonStoreStatusSnapshot =
        serde_json::from_value(status_res.result.unwrap()).unwrap();
    assert_eq!(snapshot.node_id, expected_node_id);

    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

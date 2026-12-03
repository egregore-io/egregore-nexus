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
        PathBuf::from(r"\\.\pipe\nexus-daemon-ipc-301b7079ca4e6087")
    );
}

#[test]
fn peer_ingress_requires_a_bound_non_admin_caller_and_supported_command() {
    use nexus_store::command_kinds;

    let peer = DaemonIpcCaller {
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
    };
    let send = command_kinds::message_post::SEND;
    assert!(is_gateway_delegated_peer_principal(send, &peer));
    assert!(!is_gateway_delegated_peer_principal(command_kinds::thread::DELETE, &peer));
    for refused in [
        DaemonIpcCaller {
            tier: Tier::Admin,
            ..peer.clone()
        },
        DaemonIpcCaller {
            locality: Locality::External,
            ..peer.clone()
        },
        DaemonIpcCaller {
            agent_id: Some("local-agent".into()),
            ..peer.clone()
        },
        DaemonIpcCaller {
            access: None,
            ..peer.clone()
        },
        DaemonIpcCaller {
            runtime_id: Some("local-runtime".into()),
            ..peer.clone()
        },
        DaemonIpcCaller {
            principal_id: Some("peer:wrong-node:mailbox".into()),
            ..peer.clone()
        },
        DaemonIpcCaller {
            name: Some("mailbox@wrong-node".into()),
            ..peer
        },
    ] {
        assert!(!is_gateway_delegated_peer_principal(send, &refused));
    }
}

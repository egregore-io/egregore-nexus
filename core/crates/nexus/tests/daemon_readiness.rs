//! Disposable native IPC readiness; no supervisor, Gateway or external daemon.
#![cfg(unix)]
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::ambient::TestEnvGuard;
use nexus::daemon::daemon_ipc::{self, DaemonIpcEndpoint};
use nexus::daemon::lifecycle::wait_for_daemon_ready;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{DaemonIpcCall, DaemonIpcResponse, Kind, DAEMON_IPC_PROTOCOL_VERSION};
use nexus_store::Store;

#[tokio::test]
async fn delayed_pid_and_native_ipc_both_precede_ready() {
    let home = tempfile::tempdir().unwrap();
    let home_text = home.path().to_str().unwrap();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home_text))]);
    let readiness = wait_for_daemon_ready(Duration::from_secs(3));
    tokio::pin!(readiness);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut readiness)
            .await
            .is_err()
    );
    std::fs::write(
        home.path().join("daemon.pid"),
        std::process::id().to_string(),
    )
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut readiness)
            .await
            .is_err()
    );

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(home.path(), state, "readiness-boot".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), readiness)
        .await
        .unwrap()
        .unwrap();
    ipc.shutdown().await;
}

#[tokio::test]
async fn live_pid_with_unresponsive_or_replaced_ipc_never_certifies_readiness() {
    for replace_pid in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let home_text = home.path().to_str().unwrap();
        let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home_text))]);
        let pid_path = home.path().join("daemon.pid");
        std::fs::write(&pid_path, std::process::id().to_string()).unwrap();
        let endpoint = DaemonIpcEndpoint {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            path: home.path().join("ready.sock"),
            token: "readiness-boot-token".into(),
            daemon_boot_id: "readiness-boot".into(),
            created_at: 1,
            node_id: None,
        };
        let socket = tokio::net::UnixListener::bind(&endpoint.path).unwrap();
        std::fs::write(
            home.path().join("daemon-ipc-endpoint.json"),
            serde_json::to_vec(&endpoint).unwrap(),
        )
        .unwrap();
        let (observed, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = socket.accept().await.unwrap();
            let request = daemon_ipc::read_request_frame(&mut stream).await.unwrap();
            assert_eq!(request.token, "readiness-boot-token");
            assert_eq!(request.caller.as_ref().unwrap().kind, Kind::Human);
            assert!(
                matches!(request.call, DaemonIpcCall::Query { ref method, .. } if method == "local.daemon.storeStatus")
            );
            observed.send(()).unwrap();
            if replace_pid {
                std::fs::write(pid_path, "0").unwrap();
                daemon_ipc::write_response_frame(
                    &mut stream,
                    &DaemonIpcResponse::success(
                        request.request_id,
                        serde_json::json!({
                            "laneDepths":[], "wedgedIntents":0, "deadLetterCount":0,
                            "deadLetterOldestCreatedAt":null, "transportPairs":[]
                        }),
                    ),
                )
                .await
                .unwrap();
            } else {
                std::future::pending::<()>().await;
            }
        });
        let started = std::time::Instant::now();
        assert!(wait_for_daemon_ready(Duration::from_millis(350))
            .await
            .is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
        received.await.unwrap();
        if replace_pid {
            server.await.unwrap();
        } else {
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
        }
    }
}

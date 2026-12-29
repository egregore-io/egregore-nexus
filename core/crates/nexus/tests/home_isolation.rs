//! T-1943 regression tests:
//! 1. Copied-DB cross-NEXUS_HOME startup guard (reproducing the bench pattern where a copied
//!    `nexus.db` carries foreign proxy grants, active runtimes/PIDs, and live terminal sockets).
//! 2. Per-`NEXUS_HOME` terminal socket scoping (short `tsock/` and deep hashed fallback).
//! 3. Auto-mode proxy control-auth / `proxy_epoch_stale` failure classification.

use std::path::Path;

use nexus::daemon::home_isolation::{
    enforce_daemon_home_isolation, grant_belongs_to_nexus_home, path_is_within_home,
};
use nexus::daemon::proxy_control::client::{ControlClientError, ControlClientErrorKind};
use nexus::daemon::proxy_control::route_recovery::{
    classify_proxy_route_failure, is_control_auth_or_epoch_error,
};
use nexus::daemon::terminal_socket::{terminal_socket_home_hash, terminal_socket_path_for_home};
use nexus_common::{now, RuntimeProcessIds};
use nexus_contracts::{
    PluginInterfaceVersion, ProxyCapability, ProxyControlRefusalCode, ProxyProtocol, SessionId,
};
use nexus_store::repos::agent_runtimes::NewAgentRuntime;
use nexus_store::repos::proxy_state::{
    ProxyArtifactFile, ProxyGrantRecord, ProxyGrantStatus, ProxyInstallation, ProxyState,
};
use nexus_store::repos::{AgentRuntimes, DaemonState};
use nexus_store::Store;

fn sample_grant(home: &Path, grant_id: &str) -> ProxyGrantRecord {
    ProxyGrantRecord {
        grant_id: grant_id.to_string(),
        plugin_id: "egregore.proxy".to_string(),
        manifest_digest: "a".repeat(64),
        interface_version: PluginInterfaceVersion::V1,
        control_endpoint: "http://127.0.0.1:37925".to_string(),
        model_listener: "http://127.0.0.1:35887".to_string(),
        capabilities: vec![ProxyCapability::Health, ProxyCapability::ModelProxy],
        protocols: vec![
            ProxyProtocol::AnthropicMessages,
            ProxyProtocol::GoogleCloudcode,
            ProxyProtocol::OpenaiResponses,
        ],
        control_secret_path: home
            .join("plugins/egregore.proxy/grants")
            .join(grant_id)
            .join("control.key")
            .to_string_lossy()
            .into_owned(),
        installation: Some(ProxyInstallation {
            package_root: home
                .join("runtime/proxy-package")
                .to_string_lossy()
                .into_owned(),
            manifest_path: home
                .join("runtime/proxy-supervisor/manifest.json")
                .to_string_lossy()
                .into_owned(),
            package_version: "0.0.0-dev.1".to_string(),
            files: vec![ProxyArtifactFile {
                path: "package.json".to_string(),
                sha256: "b".repeat(64),
            }],
        }),
        status: ProxyGrantStatus::Active {},
        created_at_ms: now(),
        updated_at_ms: now(),
    }
}

#[tokio::test]
async fn copied_db_with_foreign_grant_runtime_and_socket_refuses_boot_until_scrubbed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let live_home = tmp.path().join("live-home");
    let bench_home = tmp.path().join("bench-home");
    std::fs::create_dir_all(&live_home).unwrap();
    std::fs::create_dir_all(&bench_home).unwrap();

    // 1. Seed a realistic live home DB with core_epoch, an active proxy grant, an active runtime
    //    with an OS PID, and a live terminal socket manifest.
    let live_db = live_home.join("nexus.db");
    let live_store = Store::open(live_db.to_str().unwrap())
        .await
        .expect("open live store");
    live_store.migrate().await.expect("migrate live store");
    DaemonState::new(&live_store)
        .set_boot_epoch("boot_live_1", now())
        .await
        .expect("set live boot_epoch");
    let live_epoch_before = DaemonState::new(&live_store)
        .current_core_epoch()
        .await
        .expect("read live core_epoch");
    assert_eq!(live_epoch_before, 1);

    let live_grant = sample_grant(&live_home, "dcf151f338594fceb82dbdcf00742e53");
    assert!(grant_belongs_to_nexus_home(&live_grant, &live_home));
    assert!(!grant_belongs_to_nexus_home(&live_grant, &bench_home));

    let tx = live_store
        .begin_identity_write_txn("test_upsert_live_grant")
        .await
        .expect("begin live grant txn");
    ProxyState::new(&live_store)
        .upsert_managed_grant_in_txn(&tx, None, live_grant.clone())
        .await
        .expect("upsert live grant");
    tx.commit().await.expect("commit live grant");

    let sid = SessionId("s_44444444444444444444444444444444".to_string());
    AgentRuntimes::new(&live_store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_s_44444444444444444444444444444444".to_string(),
            harness: "agy".to_string(),
            cwd: Some(tmp.path().to_string_lossy().into_owned()),
            transport: Some("pty".to_string()),
            presence: Some("online".to_string()),
            active: true,
        })
        .await
        .expect("create runtime");
    AgentRuntimes::new(&live_store)
        .set_process_ids(
            &sid.0,
            RuntimeProcessIds {
                os_pid: std::process::id(),
                os_pgid: std::process::id(),
            },
        )
        .await
        .expect("set process ids");

    // Clean boot on live_home succeeds and persists nexus_home_owner = live_home.
    enforce_daemon_home_isolation(&live_store, &live_home)
        .await
        .expect("live_home boot must pass");

    // Create a live terminal socket file in live_home's scoped path.
    let live_sock = terminal_socket_path_for_home(&live_home, &sid);
    if let Some(parent) = live_sock.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&live_sock, b"").expect("create live socket sentinel");

    drop(live_store);

    // 2. Reproduce @runner's exact bench pattern: copy live nexus.db and terminal-endpoints into
    //    bench_home without scrubbing.
    let bench_db = bench_home.join("nexus.db");
    std::fs::copy(&live_db, &bench_db).expect("copy live nexus.db to bench_home");
    let bench_ep_dir = bench_home.join("terminal-endpoints");
    std::fs::create_dir_all(&bench_ep_dir).unwrap();
    std::fs::write(
        bench_ep_dir.join(format!("{}.json", sid.0)),
        serde_json::json!({
            "session_id": sid.0,
            "path": live_sock.to_string_lossy(),
            "token": "tok"
        })
        .to_string(),
    )
    .unwrap();

    let bench_store = Store::open(bench_db.to_str().unwrap())
        .await
        .expect("open bench store");
    bench_store.migrate().await.expect("migrate bench store");
    let err = enforce_daemon_home_isolation(&bench_store, &bench_home)
        .await
        .expect_err("second daemon on un-scrubbed copied DB MUST refuse startup");
    assert!(
        err.contains("active proxy grant 'dcf151f338594fceb82dbdcf00742e53'"),
        "expected foreign grant violation, got: {err}"
    );
    assert!(
        err.contains("un-scrubbed active/PID runtime"),
        "expected foreign active runtime violation, got: {err}"
    );
    assert!(
        err.contains("live foreign socket"),
        "expected foreign terminal socket violation, got: {err}"
    );

    // Live DB epoch and live terminal socket remain completely untouched.
    let live_store_check = Store::open(live_db.to_str().unwrap())
        .await
        .expect("reopen live store");
    assert_eq!(
        DaemonState::new(&live_store_check)
            .current_core_epoch()
            .await
            .expect("re-read live core_epoch"),
        live_epoch_before
    );
    assert!(
        live_sock.exists(),
        "live terminal socket must remain untouched"
    );

    // 3. Scrub foreign state in bench_home -> startup guard now allows bench_home to boot cleanly.
    bench_store
        .identity_conn()
        .execute(
            "DELETE FROM daemon_state WHERE key = 'proxy_grants_state'",
            (),
        )
        .await
        .expect("scrub foreign proxy grants");
    AgentRuntimes::new(&bench_store)
        .stop(&sid.0)
        .await
        .expect("stop foreign runtime");
    AgentRuntimes::new(&bench_store)
        .clear_process_ids(&sid.0)
        .await
        .expect("clear foreign pids");
    std::fs::remove_dir_all(&bench_ep_dir).expect("remove foreign terminal-endpoints");

    enforce_daemon_home_isolation(&bench_store, &bench_home)
        .await
        .expect("scrubbed bench_home must pass home isolation check");
}

#[test]
fn terminal_sockets_are_isolated_per_nexus_home_and_bounded_for_unix_sun_len() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home_a = tmp.path().join("a");
    let home_b = tmp.path().join("b");
    std::fs::create_dir_all(&home_a).unwrap();
    std::fs::create_dir_all(&home_b).unwrap();

    let sid = SessionId("s_44444444444444444444444444444444".to_string());
    let sock_a = terminal_socket_path_for_home(&home_a, &sid);
    let sock_b = terminal_socket_path_for_home(&home_b, &sid);
    assert_ne!(sock_a, sock_b);
    assert_ne!(
        terminal_socket_home_hash(&home_a),
        terminal_socket_home_hash(&home_b)
    );
    #[cfg(unix)]
    {
        assert!(sock_a.as_os_str().len() <= 96);
        assert!(sock_b.as_os_str().len() <= 96);
    }

    // Also verify deep home paths (> 96 bytes) fall back to home-hashed /tmp sockets that still
    // never collide across homes and fit under SUN_LEN.
    let deep_a = tmp
        .path()
        .join("very-deep-nested-directory-for-sun-len-testing-alpha/sub/home");
    let deep_b = tmp
        .path()
        .join("very-deep-nested-directory-for-sun-len-testing-bravo/sub/home");
    std::fs::create_dir_all(&deep_a).unwrap();
    std::fs::create_dir_all(&deep_b).unwrap();
    let deep_sock_a = terminal_socket_path_for_home(&deep_a, &sid);
    let deep_sock_b = terminal_socket_path_for_home(&deep_b, &sid);
    assert_ne!(deep_sock_a, deep_sock_b);
    #[cfg(unix)]
    {
        assert!(deep_sock_a.as_os_str().len() <= 96);
        assert!(deep_sock_b.as_os_str().len() <= 96);
    }
    assert!(path_is_within_home(&home_a.join("tsock/x.sock"), &home_a));
    assert!(!path_is_within_home(&home_b.join("tsock/x.sock"), &home_a));
}

#[test]
fn route_recovery_classifies_epoch_stale_and_control_auth_failures() {
    assert_eq!(
        classify_proxy_route_failure(
            Some(503),
            None,
            Some(r#"request failed (code 503): {"error":{"code":"proxy_epoch_stale"}}"#),
        ),
        Some("proxy_epoch_stale")
    );
    assert_eq!(
        classify_proxy_route_failure(
            None,
            Some("proxy_auth_failed"),
            Some("Codec(ProxyAuthFailed): missing x-nexus-control-proof header"),
        ),
        Some("proxy_control_auth_failed")
    );
    assert!(is_control_auth_or_epoch_error(&ControlClientError::new(
        ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyAuthFailed),
        "missing x-nexus-control-proof header",
    )));
    assert!(is_control_auth_or_epoch_error(&ControlClientError::new(
        ControlClientErrorKind::Refusal {
            status: 409,
            code: ProxyControlRefusalCode::ProxyEpochStale,
        },
        "proxy_epoch_stale",
    )));
    assert!(!is_control_auth_or_epoch_error(&ControlClientError::new(
        ControlClientErrorKind::TransportUnavailable,
        "connection refused",
    )));
}

#[tokio::test]
async fn second_nexus_daemon_run_on_copied_db_exits_nonzero_and_leaves_live_proxy_and_socket_untouched(
) {
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let tmp = tempfile::tempdir().expect("tempdir");
    let live_home = tmp.path().join("live-home");
    let bench_home = tmp.path().join("bench-home");
    std::fs::create_dir_all(&live_home).unwrap();
    std::fs::create_dir_all(&bench_home).unwrap();

    // 1. Stand up a real loopback listener standing in for the live proxy's control endpoint and
    //    count every TCP connection/request that touches it (must remain 0).
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock live proxy control endpoint");
    let proxy_port = proxy_listener.local_addr().unwrap().port();
    let control_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&control_hits);
    let proxy_task = tokio::spawn(async move {
        while let Ok((_sock, _)) = proxy_listener.accept().await {
            hits_clone.fetch_add(1, Ordering::SeqCst);
        }
    });

    // 2. Seed live_home DB with core_epoch=1, active proxy grant pointing to the live loopback
    //    control endpoint + live_home control.key, active runtime with OS PID, and a live bound
    //    terminal socket.
    let live_db = live_home.join("nexus.db");
    let live_store = Store::open(live_db.to_str().unwrap())
        .await
        .expect("open live store");
    live_store.migrate().await.expect("migrate live store");
    DaemonState::new(&live_store)
        .set_boot_epoch("boot_live_subprocess_1", now())
        .await
        .expect("set live boot_epoch");
    let live_epoch_before = DaemonState::new(&live_store)
        .current_core_epoch()
        .await
        .expect("read live core_epoch");
    assert_eq!(live_epoch_before, 1);

    let mut live_grant = sample_grant(&live_home, "dcf151f338594fceb82dbdcf00742e53");
    live_grant.control_endpoint = format!("http://127.0.0.1:{proxy_port}");
    let key_path = std::path::PathBuf::from(&live_grant.control_secret_path);
    std::fs::create_dir_all(key_path.parent().unwrap()).unwrap();
    std::fs::write(&key_path, [0x42u8; 32]).unwrap();
    let tx = live_store
        .begin_identity_write_txn("test_subprocess_grant")
        .await
        .expect("begin grant txn");
    ProxyState::new(&live_store)
        .upsert_managed_grant_in_txn(&tx, None, live_grant)
        .await
        .expect("upsert live grant");
    tx.commit().await.expect("commit live grant");

    let sid = SessionId("s_44444444444444444444444444444444".to_string());
    AgentRuntimes::new(&live_store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_s_44444444444444444444444444444444".to_string(),
            harness: "agy".to_string(),
            cwd: Some(tmp.path().to_string_lossy().into_owned()),
            transport: Some("pty".to_string()),
            presence: Some("online".to_string()),
            active: true,
        })
        .await
        .expect("create runtime");
    AgentRuntimes::new(&live_store)
        .set_process_ids(
            &sid.0,
            RuntimeProcessIds {
                os_pid: std::process::id(),
                os_pgid: std::process::id(),
            },
        )
        .await
        .expect("set pids");
    enforce_daemon_home_isolation(&live_store, &live_home)
        .await
        .expect("live_home boot must pass");
    drop(live_store);

    let live_sock_path = terminal_socket_path_for_home(&live_home, &sid);
    if let Some(parent) = live_sock_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    #[cfg(unix)]
    let _live_unix_listener = {
        let _ = std::fs::remove_file(&live_sock_path);
        tokio::net::UnixListener::bind(&live_sock_path).expect("bind live terminal socket")
    };

    // 3. Copy live nexus.db + terminal-endpoints into bench_home (exact bench pattern).
    let bench_db = bench_home.join("nexus.db");
    std::fs::copy(&live_db, &bench_db).expect("copy live nexus.db");
    let bench_ep_dir = bench_home.join("terminal-endpoints");
    std::fs::create_dir_all(&bench_ep_dir).unwrap();
    std::fs::write(
        bench_ep_dir.join(format!("{}.json", sid.0)),
        serde_json::json!({
            "session_id": sid.0,
            "path": live_sock_path.to_string_lossy(),
            "token": "tok"
        })
        .to_string(),
    )
    .unwrap();

    // 4. Spawn a REAL second `nexus daemon run` subprocess pointing at bench_home.
    let bin = env!("CARGO_BIN_EXE_nexus");
    let output = tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .args(["daemon", "run"])
            .env("NEXUS_HOME", &bench_home)
            .env("NEXUS_DB_PATH", &bench_db)
            .output()
    })
    .await
    .expect("join subprocess")
    .expect("spawn nexus daemon run");

    assert!(
        !output.status.success(),
        "second `nexus daemon run` on un-scrubbed copied DB MUST exit non-zero (stdout={}, stderr={})",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("Refusing to start nexus daemon for NEXUS_HOME"),
        "expected home-isolation refusal message, got: {combined}"
    );

    // 5. Prove live proxy control endpoint received ZERO requests, live core_epoch is untouched,
    //    and live terminal socket is still bound and connectable.
    assert_eq!(
        control_hits.load(Ordering::SeqCst),
        0,
        "second daemon must NEVER contact the live proxy control endpoint"
    );
    let live_store_after = Store::open(live_db.to_str().unwrap())
        .await
        .expect("reopen live store");
    assert_eq!(
        DaemonState::new(&live_store_after)
            .current_core_epoch()
            .await
            .expect("read live core_epoch after"),
        live_epoch_before
    );
    #[cfg(unix)]
    {
        tokio::net::UnixStream::connect(&live_sock_path)
            .await
            .expect("live terminal socket must remain bound and connectable");
    }

    proxy_task.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn legacy_tmp_terminal_socket_allows_stale_same_home_upgrade_but_refuses_live_listener() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path().join("upgrade-home");
    std::fs::create_dir_all(&home).unwrap();
    let db_path = home.join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap())
        .await
        .expect("open store");
    store.migrate().await.expect("migrate store");

    let sid = format!("s_legacy_upgrade_{}", std::process::id());
    let legacy_sock = std::path::PathBuf::from(format!("/tmp/nexus-terminal-{sid}.sock"));
    let _ = std::fs::remove_file(&legacy_sock);
    let ep_dir = home.join("terminal-endpoints");
    std::fs::create_dir_all(&ep_dir).unwrap();
    std::fs::write(
        ep_dir.join(format!("{sid}.json")),
        serde_json::json!({
            "session_id": sid,
            "path": legacy_sock.to_string_lossy(),
            "token": "tok"
        })
        .to_string(),
    )
    .unwrap();

    // 1. Bind a LIVE listener on legacy `/tmp/nexus-terminal-<sid>.sock` -> MUST refuse boot.
    let live_listener =
        std::os::unix::net::UnixListener::bind(&legacy_sock).expect("bind live legacy sock");
    let err = enforce_daemon_home_isolation(&store, &home)
        .await
        .expect_err("live legacy socket listener must refuse boot");
    assert!(
        err.contains("live foreign socket"),
        "expected live foreign socket error, got: {err}"
    );

    // 2. Drop the listener while leaving the stale socket file on disk (simulating SIGKILL'd
    //    8.3.71.2 daemon before 8.3.71.3 upgrade) -> same-home upgrade MUST succeed!
    drop(live_listener);
    assert!(legacy_sock.exists(), "stale socket file remains on disk");
    enforce_daemon_home_isolation(&store, &home)
        .await
        .expect("stale dead legacy socket on same-home upgrade must NOT block boot");

    let _ = std::fs::remove_file(&legacy_sock);
}

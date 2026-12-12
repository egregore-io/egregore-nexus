//! T-1298: Detached & viewer PTY geometry invariants in `nexus-mux`.
//! - Default detached geometry is 200x50 (configurable via NEXUS_DETACHED_PTY_COLS/ROWS).
//! - Read-only (`Observer`) viewers must never resize the agent PTY.
//! - A narrow phone/rail `Driver` (e.g. 61x25) must never shrink the PTY below safe minimum.
//! - When the last `Driver` detaches, `mux-host` restores the sane detached geometry (200x50).
#![cfg(unix)]

use std::time::Duration;

use nexus_mux::{
    detached_pty_size, run_mux_host, ClientRole, MuxClient, MuxHostConfig, MuxStreamEvent,
    DEFAULT_COLS, DEFAULT_ROWS, MIN_DRIVER_COLS, MIN_DRIVER_ROWS,
};

#[tokio::test]
async fn t1298_viewers_never_shrink_pty_below_safe_floor_and_detach_restores_200x50() {
    assert_eq!(DEFAULT_COLS, 200);
    assert_eq!(DEFAULT_ROWS, 50);
    assert_eq!(detached_pty_size(), (200, 50));

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("mux.sock");
    let manifest = dir.path().join("mux.json");

    let cfg = MuxHostConfig {
        session_id: "s_t1298_geom".into(),
        command: "/bin/sh".into(),
        args: vec!["-c".into(), "stty -echo; sleep 30".into()],
        cwd: dir.path().to_path_buf(),
        env: vec![("TERM".into(), "xterm-256color".into())],
        cols: DEFAULT_COLS,
        rows: DEFAULT_ROWS,
        scrollback_lines: 2000,
        socket_path: sock.clone(),
        manifest_path: manifest.clone(),
        token: "tok-t1298-geom".into(),
        scope_unit: None,
    };

    let host_handle = tokio::spawn(async move { run_mux_host(cfg).await });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !sock.exists() {
        assert!(tokio::time::Instant::now() < deadline, "mux socket timed out");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (observer, _, _, mut obs_rx) =
        MuxClient::connect(&sock, "tok-t1298-geom", ClientRole::Observer)
            .await
            .unwrap();
    let st0 = observer.query_screen().await.unwrap();
    assert_eq!((st0.cols, st0.rows), (200, 50));

    // 1. Read-only Observer sending 61x25 (phone width) must be ignored completely.
    observer.resize(61, 25).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let st1 = observer.query_screen().await.unwrap();
    assert_eq!(
        (st1.cols, st1.rows),
        (200, 50),
        "read-only observer must never resize the agent PTY"
    );

    // 2. Driver sending phone-sized 61x25 must be clamped to at least (MIN_DRIVER_COLS, MIN_DRIVER_ROWS).
    let (driver, _, _, _drv_rx) =
        MuxClient::connect(&sock, "tok-t1298-geom", ClientRole::Driver)
            .await
            .unwrap();
    driver.resize(61, 25).await.unwrap();
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Ok(Some(MuxStreamEvent::Resize { cols, rows })) =
            tokio::time::timeout(Duration::from_millis(200), obs_rx.recv()).await
        {
            assert!(
                cols >= MIN_DRIVER_COLS && rows >= MIN_DRIVER_ROWS,
                "Driver resize 61x25 must never shrink PTY below {MIN_DRIVER_COLS}x{MIN_DRIVER_ROWS}, got {cols}x{rows}"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "timed out waiting for clamped Resize broadcast"
        );
    }

    // 3. When the last Driver detaches, mux-host must restore detached geometry (200x50).
    drop(driver);
    let restore_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let st = observer.query_screen().await.unwrap();
        if (st.cols, st.rows) == (200, 50) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < restore_deadline,
            "detaching last Driver must restore 200x50 detached geometry, still stuck at {}x{}",
            st.cols,
            st.rows
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (daemon, _, _, _) =
        MuxClient::connect(&sock, "tok-t1298-geom", ClientRole::Daemon)
            .await
            .unwrap();
    let _ = daemon.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), host_handle).await;
}

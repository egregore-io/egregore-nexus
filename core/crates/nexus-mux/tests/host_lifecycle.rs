#[cfg(unix)]
mod unix_host_tests {
    use std::time::{Duration, Instant};

    use nexus_mux::transport::{MuxListener, MuxStream};
    use nexus_mux::{
        mux_socket_path, read_client_frame, read_host_frame, read_manifest, run_mux_host,
        write_client_frame, write_host_frame, write_legacy_host_frame, ClientFrame, ClientRole,
        HostFrame, MuxClient, MuxError, MuxHostConfig, MuxStreamEvent, LEGACY_PROTOCOL_VERSION,
        PROTOCOL_VERSION,
    };
    use tempfile::TempDir;

    async fn wait_for_manifest(home: &std::path::Path, session_id: &str) -> nexus_mux::MuxManifest {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(m)) = read_manifest(home, session_id) {
                return m;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for manifest for {session_id}");
    }

    #[tokio::test]
    async fn host_survives_client_disconnect_preserves_pid_enforces_size_policy_and_cleans_up() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_mux_test_{}", std::process::id());
        let sock = mux_socket_path(tmp.path(), &sid);
        let token = "tok-host-lifecycle-test".to_owned();

        let mut cfg = MuxHostConfig::new(&sid, tmp.path(), &sock, &token, "/bin/sh");
        cfg.cols = 120;
        cfg.rows = 40;
        cfg.cwd = Some(tmp.path().to_path_buf());

        let host_task = tokio::spawn(run_mux_host(cfg));
        let manifest = wait_for_manifest(tmp.path(), &sid).await;
        assert_eq!(manifest.session_id, sid);
        assert_eq!(manifest.cols, 120);
        assert_eq!(manifest.rows, 40);

        // Unauthorized token must be rejected.
        let bad =
            MuxClient::connect(&manifest.socket_path, "wrong-token", ClientRole::Observer).await;
        assert!(matches!(bad, Err(MuxError::Unauthorized(_))));

        // Connect as Daemon, send input, verify output + QueryScreen.
        let (daemon, hello1, snap1, mut daemon_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        assert!(hello1.child_alive);
        let original_pid = hello1.child_pid.expect("child_pid should be present");
        assert_eq!((snap1.cols, snap1.rows), (120, 40));

        daemon
            .send_input(b"printf 'MUX_MARKER_ALPHA\\n'\r".to_vec())
            .await
            .unwrap();

        let mut last_seq = snap1.seq;
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_marker = false;
        while Instant::now() < deadline {
            if let Ok(Some(MuxStreamEvent::Output { seq, bytes })) =
                tokio::time::timeout(Duration::from_millis(200), daemon_ev.recv()).await
            {
                assert!(seq > last_seq, "output seq must be strictly monotonic");
                last_seq = seq;
                if String::from_utf8_lossy(&bytes).contains("MUX_MARKER_ALPHA") {
                    saw_marker = true;
                    break;
                }
            }
        }
        assert!(saw_marker, "daemon must receive live marker output");

        let st = daemon.query_screen().await.unwrap();
        assert!(st.full.contains("MUX_MARKER_ALPHA"), "screen={:?}", st.full);
        assert_eq!(st.child_pid, Some(original_pid));
        assert!(st.child_alive);

        // Simulate daemon restart: disconnect daemon client completely.
        drop(daemon);
        drop(daemon_ev);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            read_manifest(tmp.path(), &sid).unwrap().is_some(),
            "manifest must persist after daemon disconnect while mux-host is alive"
        );

        // Re-adopt via manifest as Driver + connect an Observer: child PID must be IDENTICAL
        // and snapshot must already contain MUX_MARKER_ALPHA!
        let (_m2, driver, hello2, snap2, mut driver_ev) =
            MuxClient::adopt(tmp.path(), &sid, ClientRole::Driver)
                .await
                .unwrap();
        assert_eq!(hello2.child_pid, Some(original_pid));
        assert!(hello2.child_alive);
        assert!(
            String::from_utf8_lossy(&snap2.bytes).contains("MUX_MARKER_ALPHA"),
            "snapshot after adopt must contain prior screen content"
        );

        let (observer, _, _, mut observer_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Observer)
                .await
                .unwrap();

        // Observer resize must be ignored.
        observer.resize(60, 15).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        let st_after_obs = observer.query_screen().await.unwrap();
        assert_eq!((st_after_obs.cols, st_after_obs.rows), (120, 40));

        // Active Driver resize must update PTY and broadcast Resize to both Driver & Observer.
        driver.resize(120, 36).await.unwrap();

        async fn wait_resize(rx: &mut tokio::sync::mpsc::Receiver<MuxStreamEvent>) -> (u16, u16) {
            let dl = Instant::now() + Duration::from_secs(3);
            while Instant::now() < dl {
                if let Ok(Some(MuxStreamEvent::Resize { cols, rows })) =
                    tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
                {
                    return (cols, rows);
                }
            }
            panic!("timed out waiting for Resize broadcast");
        }
        assert_eq!(wait_resize(&mut driver_ev).await, (120, 36));
        assert_eq!(wait_resize(&mut observer_ev).await, (120, 36));

        // Concurrent QueryScreen + Ping calls must all resolve without stranding or misordering.
        let (q1, q2, p1) = tokio::join!(
            observer.query_screen(),
            driver.query_screen(),
            observer.ping(Duration::from_secs(2)),
        );
        assert_eq!((q1.unwrap().cols, q2.unwrap().cols), (120, 120));
        p1.unwrap();

        // Quiet detach: dropping the last Driver restores sane detached geometry (200x50),
        // never leaving a narrow client size behind, and immediately closes Driver's event stream.
        drop(driver);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), driver_ev.recv())
                .await
                .unwrap()
                .is_none(),
            "dropping final MuxClient clone must close event stream promptly even on a quiet PTY"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
        let st_after_detach = observer.query_screen().await.unwrap();
        assert_eq!(
            (st_after_detach.cols, st_after_detach.rows),
            nexus_mux::detached_pty_size()
        );

        // Reconnect as Daemon and kill cleanly.
        let (daemon2, _, _, _) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        daemon2.kill().await.unwrap();

        let host_res = tokio::time::timeout(Duration::from_secs(5), host_task)
            .await
            .expect("mux-host should exit promptly after Kill")
            .unwrap();
        assert!(host_res.is_ok(), "host exit err: {host_res:?}");
        assert!(
            read_manifest(tmp.path(), &sid).unwrap().is_none(),
            "manifest must be removed on exit"
        );
        assert!(
            !std::path::Path::new(&sock).exists(),
            "unix socket must be unlinked on exit"
        );
    }

    #[tokio::test]
    async fn listener_refuses_to_clobber_active_socket_and_drop_checks_inode() {
        let tmp = TempDir::new().unwrap();
        let sock = tmp.path().join("owned.sock");
        let sock_str = sock.to_string_lossy().into_owned();

        let listener = MuxListener::bind(&sock_str).unwrap();
        // Second bind against a live listener must fail with AddrInUse and leave socket intact.
        let err = MuxListener::bind(&sock_str)
            .err()
            .expect("second bind must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert!(sock.exists());

        // Simulate path replacement by another file/inode; dropping the old listener must NOT
        // unlink the replacement inode.
        std::fs::remove_file(&sock).unwrap();
        std::fs::write(&sock, b"replacement").unwrap();
        drop(listener);
        assert!(sock.exists(), "Drop must not unlink a replaced inode");
        assert_eq!(std::fs::read(&sock).unwrap(), b"replacement");

        // Non-socket file at path must also be refused on bind.
        let err = MuxListener::bind(&sock_str)
            .err()
            .expect("non-socket must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    }

    #[tokio::test]
    async fn client_detects_seq_gap_and_fails_closed() {
        let tmp = TempDir::new().unwrap();
        let sock = tmp.path().join("gap.sock");
        let sock_str = sock.to_string_lossy().into_owned();
        let mut listener = MuxListener::bind(&sock_str).unwrap();

        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let _ = read_client_frame(&mut r).await.unwrap();
            write_host_frame(
                &mut w,
                &HostFrame::Hello {
                    session_id: "s_gap".into(),
                    protocol_version: PROTOCOL_VERSION,
                    cols: 80,
                    rows: 24,
                    child_pid: Some(123),
                    child_alive: true,
                },
            )
            .await
            .unwrap();
            write_host_frame(
                &mut w,
                &HostFrame::Snapshot {
                    seq: 10,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 80,
                    rows: 24,
                    bytes: b"snap".to_vec(),
                },
            )
            .await
            .unwrap();
            // Skip seq 11 intentionally to simulate a gapped stream.
            write_host_frame(
                &mut w,
                &HostFrame::Output {
                    seq: 12,
                    bytes: b"after-gap".to_vec(),
                },
            )
            .await
            .unwrap();
        });

        let (_client, _hello, snap, mut ev_rx) =
            MuxClient::connect(&sock_str, "tok", ClientRole::Daemon)
                .await
                .unwrap();
        assert_eq!(snap.seq, 10);

        let ev = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
            .await
            .unwrap()
            .expect("expected Lagged event");
        assert_eq!(
            ev,
            MuxStreamEvent::Lagged {
                expected: 11,
                got: 12,
            }
        );
        // Stream must close fail-closed after emitting Lagged.
        assert!(ev_rx.recv().await.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn reaper_thread_spawn_failure_kills_and_reaps_child_without_publishing_manifest() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_reaper_fail_{}", std::process::id());
        let sock = mux_socket_path(tmp.path(), &sid);
        let token = "tok-reaper-spawn-fail".to_owned();

        let mut cfg = MuxHostConfig::new(&sid, tmp.path(), &sock, &token, "/bin/sh");
        cfg.args = vec!["-c".into(), "sleep 60".into()];
        cfg.cwd = Some(tmp.path().to_path_buf());

        let mut observed_pid = None;
        let res = nexus_mux::host::run_mux_host_with_reaper_spawner_for_test(
            cfg,
            |_task| Err(std::io::Error::other("injected thread spawn failure")),
            |pid| observed_pid = pid,
        )
        .await;

        assert!(
            matches!(res, Err(MuxError::Spawn(_))),
            "injected reaper spawn failure must fail setup: {res:?}"
        );
        let child_pid = observed_pid.expect("child process should have been spawned before reaper");
        let kill_rc = unsafe { libc::kill(child_pid as libc::pid_t, 0) };
        assert_ne!(
            kill_rc, 0,
            "child pid {child_pid} must be killed and reaped on reaper thread spawn failure"
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH),
            "child pid {child_pid} must not linger as an orphan or zombie"
        );
        assert!(
            read_manifest(tmp.path(), &sid).unwrap().is_none(),
            "discovery manifest must never be published when reaper thread spawn fails"
        );
        assert!(
            !std::path::Path::new(&sock).exists(),
            "mux socket must be cleaned up when setup fails"
        );
    }

    #[tokio::test]
    async fn driver_input_emits_viewer_input_to_daemon_while_daemon_input_does_not() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_viewer_input_{}", std::process::id());
        let sock = mux_socket_path(tmp.path(), &sid);
        let token = "tok-viewer-input".to_owned();

        let mut cfg = MuxHostConfig::new(&sid, tmp.path(), &sock, &token, "/bin/sh");
        cfg.cols = 80;
        cfg.rows = 24;
        cfg.cwd = Some(tmp.path().to_path_buf());

        let host_task = tokio::spawn(run_mux_host(cfg));
        let manifest = wait_for_manifest(tmp.path(), &sid).await;

        let (daemon, _hello, _snap, mut daemon_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        let (driver, _, _, _driver_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Driver)
                .await
                .unwrap();

        // Daemon input must NEVER emit ViewerInput.
        daemon
            .send_input(b"printf 'DAEMON_IN_OK\\n'\r".to_vec())
            .await
            .unwrap();
        let mut saw_daemon_marker = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(150), daemon_ev.recv()).await {
                Ok(Some(MuxStreamEvent::ViewerInput { .. })) => {
                    panic!("ClientRole::Daemon input must not emit ViewerInput");
                }
                Ok(Some(MuxStreamEvent::Output { bytes, .. })) => {
                    if String::from_utf8_lossy(&bytes).contains("DAEMON_IN_OK") {
                        saw_daemon_marker = true;
                        break;
                    }
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        assert!(saw_daemon_marker);
        // Drain briefly to confirm no trailing ViewerInput arrived after Output.
        while let Ok(Some(ev)) =
            tokio::time::timeout(Duration::from_millis(50), daemon_ev.recv()).await
        {
            assert!(
                !matches!(ev, MuxStreamEvent::ViewerInput { .. }),
                "unexpected ViewerInput after daemon input: {ev:?}"
            );
        }

        // Terminal-generated report from Driver emits ViewerInput { seq: 1, key_seq: 0, key_bearing: false }.
        driver.send_input(b"\x1b[I".to_vec()).await.unwrap();
        let mut seen_viewer = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && seen_viewer.is_empty() {
            if let Ok(Some(MuxStreamEvent::ViewerInput {
                seq,
                key_seq,
                key_bearing,
            })) = tokio::time::timeout(Duration::from_millis(150), daemon_ev.recv()).await
            {
                seen_viewer.push((seq, key_seq, key_bearing));
            }
        }
        assert_eq!(seen_viewer, vec![(1, 0, false)]);

        // Key-bearing input from Driver emits ViewerInput { seq: 2, key_seq: 1, key_bearing: true }.
        driver.send_input(b"k".to_vec()).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && seen_viewer.len() < 2 {
            if let Ok(Some(MuxStreamEvent::ViewerInput {
                seq,
                key_seq,
                key_bearing,
            })) = tokio::time::timeout(Duration::from_millis(150), daemon_ev.recv()).await
            {
                seen_viewer.push((seq, key_seq, key_bearing));
            }
        }
        assert_eq!(seen_viewer, vec![(1, 0, false), (2, 1, true)]);

        // Observer key-bearing input also advances watermarks and emits ViewerInput.
        let (observer, _, _, _obs_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Observer)
                .await
                .unwrap();
        observer.send_input(b"o".to_vec()).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && seen_viewer.len() < 3 {
            if let Ok(Some(MuxStreamEvent::ViewerInput {
                seq,
                key_seq,
                key_bearing,
            })) = tokio::time::timeout(Duration::from_millis(150), daemon_ev.recv()).await
            {
                seen_viewer.push((seq, key_seq, key_bearing));
            }
        }
        assert_eq!(seen_viewer, vec![(1, 0, false), (2, 1, true), (3, 2, true)]);

        // Reconnecting as Daemon receives an atomic Snapshot carrying the advanced watermarks.
        let (_daemon2, _h2, snap2, _ev2) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        assert_eq!(snap2.viewer_input_seq, 3);
        assert_eq!(snap2.viewer_key_seq, 2);

        daemon.kill().await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), host_task).await;
    }

    #[tokio::test]
    async fn current_client_against_mock_legacy_host_decodes_full_seed_and_fails_closed_fenced_input(
    ) {
        let tmp = TempDir::new().unwrap();
        let sock = tmp.path().join("v1host.sock");
        let sock_str = sock.to_string_lossy().into_owned();
        let mut listener = MuxListener::bind(&sock_str).unwrap();

        let vt_seed = b"\x1b[2J\x1b[HLEGACY_V1_SEED_OVER_28_BYTES_EXACT_DECODE".to_vec();
        assert!(vt_seed.len() > 28);
        let expected_seed = vt_seed.clone();
        let (saw_fenced_tx, mut saw_fenced_rx) = tokio::sync::mpsc::channel::<ClientFrame>(4);

        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let auth = read_client_frame(&mut r).await.unwrap();
            assert!(matches!(
                auth,
                ClientFrame::Auth {
                    protocol_version: PROTOCOL_VERSION,
                    ..
                }
            ));
            write_legacy_host_frame(
                &mut w,
                &HostFrame::Hello {
                    session_id: "s_v1_host".into(),
                    protocol_version: LEGACY_PROTOCOL_VERSION,
                    cols: 100,
                    rows: 30,
                    child_pid: Some(777),
                    child_alive: true,
                },
            )
            .await
            .unwrap();
            write_legacy_host_frame(
                &mut w,
                &HostFrame::Snapshot {
                    seq: 5,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 100,
                    rows: 30,
                    bytes: vt_seed,
                },
            )
            .await
            .unwrap();
            write_legacy_host_frame(
                &mut w,
                &HostFrame::ViewerInput {
                    seq: 0,
                    key_seq: 0,
                    key_bearing: true,
                },
            )
            .await
            .unwrap();
            write_legacy_host_frame(
                &mut w,
                &HostFrame::Output {
                    seq: 6,
                    bytes: b"V1_OUT".to_vec(),
                },
            )
            .await
            .unwrap();

            while let Ok(frame) = read_client_frame(&mut r).await {
                let _ = saw_fenced_tx.send(frame).await;
            }
        });

        let (client, hello, snap, mut ev_rx) =
            MuxClient::connect(&sock_str, "tok", ClientRole::Daemon)
                .await
                .unwrap();
        assert_eq!(hello.protocol_version, LEGACY_PROTOCOL_VERSION);
        assert_eq!(client.protocol_version(), LEGACY_PROTOCOL_VERSION);
        assert!(!client.supports_fenced_input());
        assert_eq!(snap.seq, 5);
        assert_eq!((snap.cols, snap.rows), (100, 30));
        assert_eq!(snap.bytes, expected_seed);

        let err = client
            .send_fenced_input(0, b"STALE_AUTO".to_vec())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                MuxError::UnsupportedProtocolVersion {
                    expected: PROTOCOL_VERSION,
                    actual: LEGACY_PROTOCOL_VERSION,
                }
            ),
            "expected UnsupportedProtocolVersion, got {err:?}"
        );

        let first_event = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first_event,
            MuxStreamEvent::ViewerInput {
                seq: 1,
                key_seq: 1,
                key_bearing: true,
            }
        );
        let second_event = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second_event,
            MuxStreamEvent::Output {
                seq: 6,
                bytes: b"V1_OUT".to_vec(),
            }
        );

        // Ordinary attached input continues working safely on v1 host.
        client.send_input(b"HUMAN_OK".to_vec()).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), saw_fenced_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, ClientFrame::Input(b"HUMAN_OK".to_vec()));

        drop(client);
        let _ = server.await;
    }

    #[tokio::test]
    async fn legacy_and_unknown_clients_rejected_by_current_host_before_snapshot_preserving_child()
    {
        use tokio::io::AsyncWriteExt;

        let tmp = TempDir::new().unwrap();
        let sid = format!("s_r3_v2_host_{}", std::process::id());
        let sock = mux_socket_path(tmp.path(), &sid);
        let token = "tok-r3-v2-host".to_owned();

        let mut cfg = MuxHostConfig::new(&sid, tmp.path(), &sock, &token, "/bin/sh");
        cfg.cols = 80;
        cfg.rows = 24;
        cfg.cwd = Some(tmp.path().to_path_buf());

        let host_task = tokio::spawn(run_mux_host(cfg));
        let manifest = wait_for_manifest(tmp.path(), &sid).await;

        // 1. Simulate legacy v1 client sending JSON Auth omitting `protocol_version`.
        {
            let stream = MuxStream::connect(&manifest.socket_path).await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let legacy_auth = format!(r#"{{"token":"{token}","role":"daemon"}}"#);
            let mut hdr = [0u8; 5];
            hdr[0] = 0x01;
            hdr[1..5].copy_from_slice(&(legacy_auth.len() as u32).to_be_bytes());
            w.write_all(&hdr).await.unwrap();
            w.write_all(legacy_auth.as_bytes()).await.unwrap();
            w.flush().await.unwrap();

            let resp = read_host_frame(&mut r).await.unwrap();
            match resp {
                HostFrame::Error(msg) => {
                    assert!(
                        msg.contains("unsupported protocol version 1"),
                        "unexpected error message: {msg}"
                    );
                }
                other => panic!("expected HostFrame::Error before Snapshot, got {other:?}"),
            }
            assert!(
                matches!(read_host_frame(&mut r).await, Err(MuxError::Closed)),
                "v2 host must close rejected v1 connection without sending Snapshot"
            );
        }

        // 2. Simulate unknown v99 client.
        {
            let stream = MuxStream::connect(&manifest.socket_path).await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            write_client_frame(
                &mut w,
                &ClientFrame::Auth {
                    token: token.clone(),
                    role: ClientRole::Daemon,
                    protocol_version: 99,
                },
            )
            .await
            .unwrap();

            let resp = read_host_frame(&mut r).await.unwrap();
            match resp {
                HostFrame::Error(msg) => {
                    assert!(
                        msg.contains("unsupported protocol version 99"),
                        "unexpected error message: {msg}"
                    );
                }
                other => panic!("expected HostFrame::Error before Snapshot, got {other:?}"),
            }
            assert!(
                matches!(read_host_frame(&mut r).await, Err(MuxError::Closed)),
                "v2 host must close rejected v99 connection without sending Snapshot"
            );
        }

        // 3. Verify child process remained alive and valid v2 client connects and works cleanly.
        let (daemon, hello, _snap, mut daemon_ev) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        assert_eq!(hello.protocol_version, PROTOCOL_VERSION);
        assert!(hello.child_alive);
        daemon
            .send_input(b"printf 'CHILD_ALIVE_AFTER_REFUSAL\\n'\r".to_vec())
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut saw_marker = false;
        while Instant::now() < deadline {
            if let Ok(Some(MuxStreamEvent::Output { bytes, .. })) =
                tokio::time::timeout(Duration::from_millis(200), daemon_ev.recv()).await
            {
                if String::from_utf8_lossy(&bytes).contains("CHILD_ALIVE_AFTER_REFUSAL") {
                    saw_marker = true;
                    break;
                }
            }
        }
        assert!(
            saw_marker,
            "child must remain alive after protocol refusals"
        );

        daemon.kill().await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), host_task).await;
    }

    #[tokio::test]
    async fn current_client_rejects_unknown_host_protocol_before_snapshot() {
        let tmp = TempDir::new().unwrap();
        let sock = tmp.path().join("v99host.sock");
        let sock_str = sock.to_string_lossy().into_owned();
        let mut listener = MuxListener::bind(&sock_str).unwrap();

        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let (mut r, mut w) = tokio::io::split(stream);
            let _ = read_client_frame(&mut r).await.unwrap();
            write_host_frame(
                &mut w,
                &HostFrame::Hello {
                    session_id: "s_v99".into(),
                    protocol_version: 99,
                    cols: 80,
                    rows: 24,
                    child_pid: Some(999),
                    child_alive: true,
                },
            )
            .await
            .unwrap();
            // Even if a Snapshot follows, the client must reject Hello(99) BEFORE reading it.
            let _ = write_host_frame(
                &mut w,
                &HostFrame::Snapshot {
                    seq: 1,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 80,
                    rows: 24,
                    bytes: b"SHOULD_NOT_BE_READ".to_vec(),
                },
            )
            .await;
        });

        let err = MuxClient::connect(&sock_str, "tok", ClientRole::Daemon)
            .await
            .err()
            .expect("v2 client must refuse v99 Hello before Snapshot");
        assert!(
            matches!(
                err,
                MuxError::UnsupportedProtocolVersion {
                    expected: PROTOCOL_VERSION,
                    actual: 99,
                }
            ),
            "expected UnsupportedProtocolVersion(99), got {err:?}"
        );
        let _ = server.await;
    }
}

mod portable_reaper_tests {
    use std::sync::{Arc, Condvar, Mutex};

    struct PinnedHandle {
        reap_guard: Arc<Mutex<bool>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Drop for PinnedHandle {
        fn drop(&mut self) {
            let reaped = *self.reap_guard.lock().unwrap();
            assert!(reaped, "reap_guard must be marked true before handle drops");
            self.events.lock().unwrap().push("reaped_true");
            self.events.lock().unwrap().push("handle_dropped");
        }
    }

    #[test]
    fn pinned_handle_reap_allows_kill_while_waiting_and_revokes_signalling_before_drop() {
        let reap_guard = Arc::new(Mutex::new(false));
        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let wait_entered = Arc::new((Mutex::new(false), Condvar::new()));
        let release_wait = Arc::new((Mutex::new(false), Condvar::new()));

        let reap_guard_t = reap_guard.clone();
        let events_t = events.clone();
        let wait_entered_t = wait_entered.clone();
        let release_wait_t = release_wait.clone();

        let reaper = std::thread::spawn(move || {
            let handle = PinnedHandle {
                reap_guard: reap_guard_t.clone(),
                events: events_t.clone(),
            };
            nexus_mux::host::reap_with_pinned_handle(
                move |_h| {
                    {
                        let (lock, cv) = &*wait_entered_t;
                        *lock.lock().unwrap() = true;
                        cv.notify_all();
                    }
                    {
                        let (lock, cv) = &*release_wait_t;
                        let mut ready = lock.lock().unwrap();
                        while !*ready {
                            ready = cv.wait(ready).unwrap();
                        }
                    }
                    events_t.lock().unwrap().push("wait_done");
                    Some(42)
                },
                &reap_guard_t,
                handle,
            )
        });

        // Wait until the reaper thread is blocked inside wait_fn.
        {
            let (lock, cv) = &*wait_entered;
            let mut entered = lock.lock().unwrap();
            while !*entered {
                entered = cv.wait(entered).unwrap();
            }
        }

        // Concurrent signalling/kill must acquire reap_guard freely while wait blocks and see *reaped == false.
        {
            let reaped = reap_guard.lock().unwrap();
            assert!(
                !*reaped,
                "live child handle must allow kill signalling while wait blocks"
            );
            events.lock().unwrap().push("kill_unblocked");
        }

        // Let wait_fn finish and verify *reaped flips true before handle drops.
        {
            let (lock, cv) = &*release_wait;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }

        assert_eq!(reaper.join().unwrap(), Some(42));
        assert!(
            *reap_guard.lock().unwrap(),
            "signalling after handle drop must see *reaped == true"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "kill_unblocked",
                "wait_done",
                "reaped_true",
                "handle_dropped"
            ]
        );
    }
}

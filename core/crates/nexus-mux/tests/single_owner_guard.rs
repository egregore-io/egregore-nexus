#[cfg(unix)]
mod unix_single_owner_guard_tests {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use nexus_mux::transport::{probe_socket_owner, MuxListener, SocketOwnerProbe};
    use nexus_mux::{
        manifest_path, mux_socket_path, probe_canonical_owner, read_client_frame, read_manifest,
        spawn_detached_mux_host, write_legacy_host_frame, write_manifest, ClientFrame, HostFrame,
        MuxError, MuxManifest, MuxOwnerProbe, SpawnMuxRequest, DEFAULT_COLS, DEFAULT_ROWS,
        LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION,
    };
    use tempfile::TempDir;

    fn sample_manifest(
        session_id: &str,
        socket_path: &str,
        token: &str,
        protocol_version: u32,
    ) -> MuxManifest {
        MuxManifest {
            session_id: session_id.to_owned(),
            pid: std::process::id(),
            child_pid: Some(4242),
            scope_unit: Some("nexus-mux-test.scope".to_owned()),
            socket_path: socket_path.to_owned(),
            token: token.to_owned(),
            protocol_version,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        }
    }

    async fn spawn_legacy_listener(
        socket_path: &str,
        expected_session_id: String,
        expected_token: String,
        stop_rx: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let mut listener = MuxListener::bind(socket_path).expect("bind canonical socket");
        tokio::spawn(async move {
            let mut stop_rx = stop_rx;
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok(stream) = accepted else {
                            break;
                        };
                        let sid = expected_session_id.clone();
                        let tok = expected_token.clone();
                        tokio::spawn(async move {
                            let (mut r, mut w) = tokio::io::split(stream);
                            match read_client_frame(&mut r).await {
                                Ok(ClientFrame::Auth { token, .. }) => {
                                    if token != tok {
                                        let _ = write_legacy_host_frame(
                                            &mut w,
                                            &HostFrame::Error("unauthorized".into()),
                                        )
                                        .await;
                                        return;
                                    }
                                    let _ = write_legacy_host_frame(
                                        &mut w,
                                        &HostFrame::Hello {
                                            session_id: sid,
                                            protocol_version: LEGACY_PROTOCOL_VERSION,
                                            cols: DEFAULT_COLS,
                                            rows: DEFAULT_ROWS,
                                            child_pid: Some(4242),
                                            child_alive: true,
                                        },
                                    )
                                    .await;
                                    let _ = write_legacy_host_frame(
                                        &mut w,
                                        &HostFrame::Snapshot {
                                            seq: 1,
                                            viewer_input_seq: 0,
                                            viewer_key_seq: 0,
                                            cols: DEFAULT_COLS,
                                            rows: DEFAULT_ROWS,
                                            bytes: b"V1_OK\r\n".to_vec(),
                                        },
                                    )
                                    .await;
                                    while read_client_frame(&mut r).await.is_ok() {}
                                }
                                _ => {}
                            }
                        });
                    }
                }
            }
        })
    }

    #[tokio::test]
    async fn spawn_detached_mux_host_rejects_live_canonical_socket_without_fork_or_manifest_edit() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_single_owner_spawn_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let listener = MuxListener::bind(&canonical_sock).expect("bind live listener");

        let existing = sample_manifest(
            &sid,
            &canonical_sock,
            "tok-existing-owner",
            PROTOCOL_VERSION,
        );
        let mpath = write_manifest(tmp.path(), &existing).unwrap();
        let before_bytes = std::fs::read(&mpath).unwrap();

        let fork_marker = tmp.path().join("forked.marker");
        let fake_nexus = tmp.path().join("fake-nexus");
        std::fs::write(
            &fake_nexus,
            format!("#!/bin/sh\ntouch '{}'\nexit 1\n", fork_marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&fake_nexus, std::fs::Permissions::from_mode(0o755)).unwrap();

        let req = SpawnMuxRequest::new(&fake_nexus, &sid, tmp.path(), "/bin/sh");
        let err = match spawn_detached_mux_host(req).await {
            Ok(_) => panic!("spawn_detached_mux_host must refuse live canonical socket"),
            Err(err) => err,
        };
        assert!(
            matches!(
                err,
                MuxError::HostAlreadyRunning {
                    ref session_id,
                    ref socket_path,
                } if session_id == &sid && socket_path == &canonical_sock
            ),
            "expected MuxError::HostAlreadyRunning, got {err:?}"
        );
        assert!(
            !fork_marker.exists(),
            "spawn_detached_mux_host must fail BEFORE forking any child"
        );
        let launch_specs: Vec<_> = std::fs::read_dir(tmp.path().join("mux"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with(".launch-"))
            })
            .collect();
        assert!(
            launch_specs.is_empty(),
            "spawn_detached_mux_host must not write .launch-*.json when canonical socket is live"
        );
        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            before_bytes,
            "existing manifest must remain untouched"
        );
        drop(listener);
    }

    #[tokio::test]
    async fn probe_canonical_owner_distinguishes_no_owner_live_verified_legacy_and_live_unverified()
    {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_probe_owner_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let mpath = manifest_path(tmp.path(), &sid);

        // 1. NoOwner { stale_manifest: false } when neither socket nor manifest exists.
        assert_eq!(
            probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(1)).await,
            MuxOwnerProbe::NoOwner {
                stale_manifest: false
            }
        );

        // 2. NoOwner { stale_manifest: true } when dead manifest exists; probe NEVER deletes it.
        let dead_manifest =
            sample_manifest(&sid, &canonical_sock, "tok-dead", LEGACY_PROTOCOL_VERSION);
        write_manifest(tmp.path(), &dead_manifest).unwrap();
        assert_eq!(
            probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(1)).await,
            MuxOwnerProbe::NoOwner {
                stale_manifest: true
            }
        );
        assert!(
            mpath.exists(),
            "probe_canonical_owner must never delete even a stale manifest"
        );

        // 3. LiveVerified including legacy protocol_version: 1.
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let server_task = spawn_legacy_listener(
            &canonical_sock,
            sid.clone(),
            "tok-v1-live".to_owned(),
            stop_rx,
        )
        .await;
        let legacy_manifest = sample_manifest(
            &sid,
            &canonical_sock,
            "tok-v1-live",
            LEGACY_PROTOCOL_VERSION,
        );
        write_manifest(tmp.path(), &legacy_manifest).unwrap();

        let probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(2)).await;
        match probe {
            MuxOwnerProbe::LiveVerified { manifest, hello } => {
                assert_eq!(manifest, legacy_manifest);
                assert_eq!(hello.session_id, sid);
                assert_eq!(hello.protocol_version, LEGACY_PROTOCOL_VERSION);
                assert!(hello.child_alive);
            }
            other => panic!("expected LiveVerified for v1 host, got {other:?}"),
        }

        // 4. LiveUnverified on auth token mismatch while preserving manifest on disk.
        let bad_tok_manifest =
            sample_manifest(&sid, &canonical_sock, "tok-wrong", LEGACY_PROTOCOL_VERSION);
        write_manifest(tmp.path(), &bad_tok_manifest).unwrap();
        let bad_tok_probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(2)).await;
        assert!(
            matches!(
                bad_tok_probe,
                MuxOwnerProbe::LiveUnverified {
                    manifest: Some(ref m),
                    ..
                } if m == &bad_tok_manifest
            ),
            "expected LiveUnverified on bad token, got {bad_tok_probe:?}"
        );
        assert_eq!(
            read_manifest(tmp.path(), &sid).unwrap(),
            Some(bad_tok_manifest),
            "manifest must be preserved on LiveUnverified auth failure"
        );

        // 5. LiveUnverified on corrupt manifest while live listener exists, preserving corrupt file.
        std::fs::write(&mpath, b"{corrupt-json").unwrap();
        let corrupt_probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(2)).await;
        assert!(
            matches!(
                corrupt_probe,
                MuxOwnerProbe::LiveUnverified { manifest: None, .. }
            ),
            "expected LiveUnverified on corrupt manifest, got {corrupt_probe:?}"
        );
        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            b"{corrupt-json",
            "corrupt manifest must NEVER be deleted while a live listener exists"
        );

        // 6. LiveUnverified when manifest is absent while live listener exists.
        std::fs::remove_file(&mpath).unwrap();
        let missing_probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_secs(2)).await;
        assert!(
            matches!(
                missing_probe,
                MuxOwnerProbe::LiveUnverified { manifest: None, .. }
            ),
            "expected LiveUnverified on missing manifest with live listener, got {missing_probe:?}"
        );

        let _ = stop_tx.send(true);
        let _ = server_task.await;
    }

    #[tokio::test]
    async fn probe_canonical_owner_marks_child_dead_hello_as_live_unverified() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_probe_dead_child_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let mut listener = MuxListener::bind(&canonical_sock).unwrap();
        let manifest = sample_manifest(&sid, &canonical_sock, "tok-dead-child", PROTOCOL_VERSION);
        write_manifest(tmp.path(), &manifest).unwrap();

        let accepted_once = Arc::new(AtomicBool::new(false));
        let accepted_flag = accepted_once.clone();
        let server = tokio::spawn(async move {
            if let Ok(stream) = listener.accept().await {
                accepted_flag.store(true, Ordering::SeqCst);
                let (mut r, mut w) = tokio::io::split(stream);
                let _ = read_client_frame(&mut r).await;
                let _ = nexus_mux::write_host_frame(
                    &mut w,
                    &HostFrame::Hello {
                        session_id: sid,
                        protocol_version: PROTOCOL_VERSION,
                        cols: DEFAULT_COLS,
                        rows: DEFAULT_ROWS,
                        child_pid: None,
                        child_alive: false,
                    },
                )
                .await;
                let _ = nexus_mux::write_host_frame(
                    &mut w,
                    &HostFrame::Snapshot {
                        seq: 1,
                        viewer_input_seq: 0,
                        viewer_key_seq: 0,
                        cols: DEFAULT_COLS,
                        rows: DEFAULT_ROWS,
                        bytes: Vec::new(),
                    },
                )
                .await;
            }
        });

        let probe = probe_canonical_owner(
            tmp.path(),
            &format!("s_probe_dead_child_{}", std::process::id()),
            Duration::from_secs(2),
        )
        .await;
        assert!(accepted_once.load(Ordering::SeqCst));
        assert!(
            matches!(probe, MuxOwnerProbe::LiveUnverified { .. }),
            "child_alive=false must report LiveUnverified, got {probe:?}"
        );
        assert!(
            manifest_path(
                tmp.path(),
                &format!("s_probe_dead_child_{}", std::process::id())
            )
            .exists(),
            "manifest must be preserved on LiveUnverified"
        );
        let _ = server.await;
    }

    struct RawFd(libc::c_int);

    impl Drop for RawFd {
        fn drop(&mut self) {
            unsafe {
                libc::close(self.0);
            }
        }
    }

    struct RawBacklogFullUnixListener {
        socket_path: PathBuf,
        _listen_fd: RawFd,
        _backlog_clients: Vec<RawFd>,
    }

    impl Drop for RawBacklogFullUnixListener {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.socket_path);
        }
    }

    impl RawBacklogFullUnixListener {
        fn bind_and_fill_backlog(socket_path: &str) -> Self {
            let path = PathBuf::from(socket_path);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            let _ = std::fs::remove_file(&path);

            let bytes = path.as_os_str().as_bytes();
            let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
            assert!(
                !bytes.is_empty() && bytes.len() < addr.sun_path.len(),
                "socket path too long for sockaddr_un"
            );
            addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
            for (dst, &src) in addr.sun_path.iter_mut().zip(bytes.iter()) {
                *dst = src as libc::c_char;
            }
            let sun_path_offset =
                (std::ptr::addr_of!(addr.sun_path) as usize) - (std::ptr::addr_of!(addr) as usize);
            let addr_len = (sun_path_offset + bytes.len() + 1) as libc::socklen_t;

            let listen_fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
            assert!(listen_fd >= 0, "create unix listener fd");
            let listen_fd = RawFd(listen_fd);
            assert_eq!(
                unsafe {
                    libc::bind(
                        listen_fd.0,
                        std::ptr::addr_of!(addr).cast::<libc::sockaddr>(),
                        addr_len,
                    )
                },
                0,
                "bind raw unix listener: {}",
                std::io::Error::last_os_error()
            );
            assert_eq!(
                unsafe { libc::listen(listen_fd.0, 1) },
                0,
                "listen(backlog=1): {}",
                std::io::Error::last_os_error()
            );

            let mut backlog_clients = Vec::new();
            let mut hit_would_block = false;
            for _ in 0..256 {
                let cfd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
                assert!(cfd >= 0);
                let cfd = RawFd(cfd);
                let flags = unsafe { libc::fcntl(cfd.0, libc::F_GETFL, 0) };
                assert!(flags >= 0);
                assert_eq!(
                    unsafe { libc::fcntl(cfd.0, libc::F_SETFL, flags | libc::O_NONBLOCK) },
                    0
                );
                let rc = unsafe {
                    libc::connect(
                        cfd.0,
                        std::ptr::addr_of!(addr).cast::<libc::sockaddr>(),
                        addr_len,
                    )
                };
                if rc == 0 {
                    backlog_clients.push(cfd);
                    continue;
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EINPROGRESS)
                {
                    hit_would_block = true;
                    break;
                }
                panic!("unexpected connect error while filling backlog: {err}");
            }
            assert!(
                hit_would_block,
                "expected non-blocking connect to hit EAGAIN/EINPROGRESS once accept backlog filled"
            );

            Self {
                socket_path: path,
                _listen_fd: listen_fd,
                _backlog_clients: backlog_clients,
            }
        }
    }

    #[tokio::test]
    async fn full_backlog_unix_listener_never_hangs_probes_or_bind_and_preserves_manifest() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_full_backlog_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let _listener = RawBacklogFullUnixListener::bind_and_fill_backlog(&canonical_sock);

        let existing = sample_manifest(&sid, &canonical_sock, "tok-full-backlog", PROTOCOL_VERSION);
        let mpath = write_manifest(tmp.path(), &existing).unwrap();
        let before_bytes = std::fs::read(&mpath).unwrap();

        let fork_marker = tmp.path().join("forked-backlog.marker");
        let fake_nexus = tmp.path().join("fake-nexus");
        std::fs::write(
            &fake_nexus,
            format!("#!/bin/sh\ntouch '{}'\nexit 1\n", fork_marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&fake_nexus, std::fs::Permissions::from_mode(0o755)).unwrap();

        let t0 = Instant::now();
        let sock_probe = probe_socket_owner(&canonical_sock);
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "probe_socket_owner blocked for {:?}",
            t0.elapsed()
        );
        assert!(
            matches!(sock_probe, SocketOwnerProbe::Indeterminate(_)),
            "expected Indeterminate on full-backlog listener, got {sock_probe:?}"
        );

        let t1 = Instant::now();
        let owner_probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_millis(250)).await;
        assert!(
            t1.elapsed() < Duration::from_millis(500),
            "probe_canonical_owner blocked for {:?}",
            t1.elapsed()
        );
        assert!(
            matches!(owner_probe, MuxOwnerProbe::LiveUnverified { .. }),
            "expected LiveUnverified on full-backlog listener, got {owner_probe:?}"
        );
        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            before_bytes,
            "manifest must be preserved on full-backlog LiveUnverified"
        );

        let t2 = Instant::now();
        let bind_err = match MuxListener::bind(&canonical_sock) {
            Ok(_) => panic!("MuxListener::bind must fail with AddrInUse on full-backlog listener"),
            Err(err) => err,
        };
        assert!(
            t2.elapsed() < Duration::from_millis(200),
            "MuxListener::bind blocked for {:?}",
            t2.elapsed()
        );
        assert_eq!(bind_err.kind(), std::io::ErrorKind::AddrInUse);
        assert!(
            std::fs::symlink_metadata(&canonical_sock).is_ok(),
            "MuxListener::bind must NEVER unlink a full-backlog socket"
        );

        let t3 = Instant::now();
        let req = SpawnMuxRequest::new(&fake_nexus, &sid, tmp.path(), "/bin/sh");
        let spawn_err = match spawn_detached_mux_host(req).await {
            Ok(_) => panic!("spawn_detached_mux_host must refuse full-backlog socket"),
            Err(err) => err,
        };
        assert!(
            t3.elapsed() < Duration::from_millis(500),
            "spawn_detached_mux_host blocked for {:?}",
            t3.elapsed()
        );
        assert!(matches!(spawn_err, MuxError::HostAlreadyRunning { .. }));
        assert!(!fork_marker.exists(), "must never fork child");
        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            before_bytes,
            "manifest must remain untouched"
        );
    }

    #[test]
    fn probe_canonical_owner_preserves_single_thread_executor_progress_and_cancels_promptly() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let tmp = TempDir::new().unwrap();

            // 1. Full-backlog probe on a single-threaded runtime must not stall sibling ticks.
            let sid_backlog = format!("s_single_thread_backlog_{}", std::process::id());
            let backlog_sock = mux_socket_path(tmp.path(), &sid_backlog);
            let _backlog = RawBacklogFullUnixListener::bind_and_fill_backlog(&backlog_sock);
            write_manifest(
                tmp.path(),
                &sample_manifest(&sid_backlog, &backlog_sock, "tok-backlog", PROTOCOL_VERSION),
            )
            .unwrap();

            let ticks = Arc::new(AtomicUsize::new(0));
            let ticks_bg = ticks.clone();
            let t0 = Instant::now();
            let (probe_res, ()) = tokio::join!(
                probe_canonical_owner(tmp.path(), &sid_backlog, Duration::from_millis(250)),
                async move {
                    for _ in 0..3 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        ticks_bg.fetch_add(1, Ordering::SeqCst);
                    }
                }
            );
            assert!(t0.elapsed() < Duration::from_millis(400));
            assert_eq!(ticks.load(Ordering::SeqCst), 3);
            assert!(matches!(probe_res, MuxOwnerProbe::LiveUnverified { .. }));

            // 2. Stalled handshake listener: single-threaded runtime stays responsive and cancels
            //    probe_canonical_owner promptly via tokio::select!, and outer timeout bounds it.
            let sid_stalled = format!("s_single_thread_stalled_{}", std::process::id());
            let stalled_sock = mux_socket_path(tmp.path(), &sid_stalled);
            let mut stalled_listener = MuxListener::bind(&stalled_sock).unwrap();
            write_manifest(
                tmp.path(),
                &sample_manifest(&sid_stalled, &stalled_sock, "tok-stalled", PROTOCOL_VERSION),
            )
            .unwrap();

            let _acceptor = tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok(stream) = stalled_listener.accept().await {
                    // Accept connection and never respond with Hello.
                    held.push(stream);
                }
            });

            let select_ticks = Arc::new(AtomicUsize::new(0));
            let select_ticks_bg = select_ticks.clone();
            let t1 = Instant::now();
            let cancelled = tokio::select! {
                _ = probe_canonical_owner(tmp.path(), &sid_stalled, Duration::from_secs(5)) => false,
                _ = async move {
                    for _ in 0..3 {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        select_ticks_bg.fetch_add(1, Ordering::SeqCst);
                    }
                } => true,
            };
            assert!(cancelled, "sibling ticking task must cancel stalled probe promptly");
            assert!(t1.elapsed() < Duration::from_millis(300));
            assert_eq!(select_ticks.load(Ordering::SeqCst), 3);

            let t2 = Instant::now();
            let timed_out =
                probe_canonical_owner(tmp.path(), &sid_stalled, Duration::from_millis(100)).await;
            assert!(t2.elapsed() < Duration::from_millis(400));
            match timed_out {
                MuxOwnerProbe::LiveUnresponsive {
                    manifest,
                    peer_pid,
                    reason,
                    ..
                } => {
                    assert_eq!(manifest.session_id, sid_stalled);
                    assert_eq!(manifest.pid, std::process::id());
                    assert_eq!(peer_pid, Some(std::process::id()));
                    assert!(
                        reason.contains("timed out"),
                        "expected outer timeout reason, got {reason}"
                    );
                }
                other => {
                    panic!("expected LiveUnresponsive on stalled same-PID probe timeout, got {other:?}")
                }
            }
        });
    }

    #[tokio::test]
    async fn hung_same_owner_timeout_preserves_manifest_without_forgetting_owner_identity() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_t1155_hung_owner_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let mut stalled_listener = MuxListener::bind(&canonical_sock).expect("bind canonical sock");

        let expected = MuxManifest {
            session_id: sid.clone(),
            pid: std::process::id(),
            child_pid: Some(4242),
            scope_unit: Some("nexus-mux-t1155-repro.scope".to_owned()),
            socket_path: canonical_sock.clone(),
            token: "tok-t1155-hung".to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        let mpath = write_manifest(tmp.path(), &expected).unwrap();
        let before_bytes = std::fs::read(&mpath).unwrap();

        let _acceptor = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok(stream) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        let probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_millis(120)).await;
        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            before_bytes,
            "probe must never mutate or delete the manifest on timeout"
        );
        assert_eq!(probe.state_name(), "live_unresponsive");
        assert_eq!(probe.manifest(), Some(&expected));
        match probe {
            MuxOwnerProbe::LiveUnresponsive {
                socket_path,
                manifest,
                peer_pid,
                reason,
            } => {
                assert_eq!(socket_path, canonical_sock);
                assert_eq!(manifest, expected);
                assert_eq!(peer_pid, Some(std::process::id()));
                assert!(
                    reason.contains("timed out"),
                    "expected timeout reason, got {reason}"
                );
            }
            other => panic!("expected LiveUnresponsive for hung same-PID owner, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn foreign_stalled_listener_fails_closed_as_live_unverified() {
        let tmp = TempDir::new().unwrap();
        let sid = format!("s_t1155_foreign_owner_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);
        let mut stalled_listener = MuxListener::bind(&canonical_sock).expect("bind canonical sock");
        let _acceptor = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok(stream) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        // Case 1: manifest claims a different live PID (parent PID) while current process owns socket.
        let other_live_pid = unsafe { libc::getppid() as u32 };
        assert_ne!(other_live_pid, std::process::id());
        let foreign_live_manifest = MuxManifest {
            session_id: sid.clone(),
            pid: other_live_pid,
            child_pid: Some(4242),
            scope_unit: Some("nexus-mux-foreign-live.scope".to_owned()),
            socket_path: canonical_sock.clone(),
            token: "tok-foreign".to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        let mpath = write_manifest(tmp.path(), &foreign_live_manifest).unwrap();
        let probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_millis(120)).await;
        assert_eq!(probe.state_name(), "live_unverified");
        match probe {
            MuxOwnerProbe::LiveUnverified {
                manifest, reason, ..
            } => {
                assert_eq!(manifest.as_ref(), Some(&foreign_live_manifest));
                assert!(
                    reason.contains("foreign listener"),
                    "expected foreign listener witness, got: {reason}"
                );
            }
            other => panic!("foreign live PID must stay LiveUnverified, got {other:?}"),
        }

        // Case 2: manifest claims a dead/reaped PID while current process owns socket.
        let mut dead_child = std::process::Command::new("/bin/true").spawn().unwrap();
        let dead_pid = dead_child.id();
        let _ = dead_child.wait();
        let dead_manifest = MuxManifest {
            pid: dead_pid,
            ..foreign_live_manifest
        };
        write_manifest(tmp.path(), &dead_manifest).unwrap();
        let before_bytes = std::fs::read(&mpath).unwrap();
        let probe_dead = probe_canonical_owner(tmp.path(), &sid, Duration::from_millis(120)).await;
        assert_eq!(probe_dead.state_name(), "live_unverified");
        assert_eq!(std::fs::read(&mpath).unwrap(), before_bytes);
        match probe_dead {
            MuxOwnerProbe::LiveUnverified { manifest, .. } => {
                assert_eq!(manifest.as_ref(), Some(&dead_manifest));
            }
            other => panic!("dead manifest PID must stay LiveUnverified, got {other:?}"),
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn sigstopped_child_listener_reports_live_unresponsive_with_peer_pid() {
        use std::io::{BufRead as _, BufReader};
        use std::process::{Command, Stdio};

        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let pid = self.0.id() as libc::pid_t;
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
                let _ = self.0.wait();
            }
        }

        let tmp = TempDir::new().unwrap();
        let sid = format!("s_t1155_sigstop_{}", std::process::id());
        let canonical_sock = mux_socket_path(tmp.path(), &sid);

        // Spawn a real child process that binds+listens on canonical_sock without calling accept(),
        // then freeze it with SIGSTOP to simulate a 100% PSI-stalled mux-host under MemoryHigh.
        let py_script = "import socket, sys, time\ns = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\ns.bind(sys.argv[1])\ns.listen(16)\nprint('READY', flush=True)\ntime.sleep(60)\n";
        let mut child = Command::new("python3")
            .args(["-c", py_script, &canonical_sock])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn python3 Unix listener helper");
        let child_pid = child.id();
        let stdout = child.stdout.take().unwrap();
        let _guard = ChildGuard(child);

        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "READY", "listener child failed to bind");

        // Freeze the listener process with SIGSTOP so it cannot accept() or reply to Auth.
        let rc = unsafe { libc::kill(child_pid as libc::pid_t, libc::SIGSTOP) };
        assert_eq!(rc, 0, "SIGSTOP listener child");

        let expected = MuxManifest {
            session_id: sid.clone(),
            pid: child_pid,
            child_pid: Some(9001),
            scope_unit: Some("nexus-mux-sigstop-test.scope".to_owned()),
            socket_path: canonical_sock.clone(),
            token: "tok-sigstop".to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        let mpath = write_manifest(tmp.path(), &expected).unwrap();
        let before_bytes = std::fs::read(&mpath).unwrap();

        let probe = probe_canonical_owner(tmp.path(), &sid, Duration::from_millis(150)).await;
        assert_eq!(std::fs::read(&mpath).unwrap(), before_bytes);
        match probe {
            MuxOwnerProbe::LiveUnresponsive {
                socket_path,
                manifest,
                peer_pid,
                reason,
            } => {
                assert_eq!(socket_path, canonical_sock);
                assert_eq!(manifest, expected);
                assert_eq!(peer_pid, Some(child_pid));
                assert!(
                    reason.contains("timed out"),
                    "expected timeout reason, got {reason}"
                );
            }
            other => panic!("expected LiveUnresponsive for SIGSTOPped owner, got {other:?}"),
        }
    }
}

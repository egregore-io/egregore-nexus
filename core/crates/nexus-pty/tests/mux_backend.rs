use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_mux::transport::MuxListener;
use nexus_mux::{
    mux_socket_path, read_client_frame, write_host_frame, write_legacy_host_frame, write_manifest,
    ClientFrame, HostFrame, MuxClient, MuxHello, MuxInitialSnapshot, MuxManifest, MuxScreen,
    MuxStreamEvent, LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION,
};
use nexus_pty::{
    HumanInputTracker, InputHealth, MuxHarness, PtyError, ReaderPauseGate, RepaintWitness,
    ScreenModelBackend, TerminalBackend, TuiSubmitStrategy,
};
use tokio::sync::mpsc;

struct TempMuxDir {
    path: PathBuf,
}

impl TempMuxDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nexus-pty-mux-backend-{label}-{}-{seq}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp mux test dir");
        Self { path }
    }
}

impl Drop for TempMuxDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn sample_manifest(
    tmp: &TempMuxDir,
    sid: &str,
    token: &str,
    pid: u32,
    child_pid: u32,
) -> MuxManifest {
    MuxManifest {
        session_id: sid.to_owned(),
        pid,
        child_pid: Some(child_pid),
        scope_unit: None,
        socket_path: mux_socket_path(&tmp.path, sid),
        token: token.to_owned(),
        protocol_version: PROTOCOL_VERSION,
        cols: 80,
        rows: 24,
        created_at_ms: 1,
        host_exe: None,
        host_version: None,
    }
}

fn sample_hello(sid: &str, child_pid: Option<u32>) -> MuxHello {
    MuxHello {
        session_id: sid.to_owned(),
        protocol_version: PROTOCOL_VERSION,
        cols: 80,
        rows: 24,
        child_pid,
        child_alive: true,
    }
}

async fn wait_until_async(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    pred()
}

#[tokio::test]
async fn retains_pre_attach_deltas_after_handshake_without_missing_or_duplicate_bytes() {
    let tmp = TempMuxDir::new("r1-retain");
    let manifest = sample_manifest(&tmp, "s_r1_retain", "tok", 1001, 2001);
    let (client, _drain_tx, _frame_rx) = MuxClient::from_test_channel(8);
    let (ev_tx, ev_rx) = mpsc::channel::<MuxStreamEvent>(32);

    let harness = MuxHarness::from_connected_for_test(
        tmp.path.clone(),
        manifest.clone(),
        client,
        sample_hello(&manifest.session_id, Some(2001)),
        MuxInitialSnapshot {
            seq: 1,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            cols: 80,
            rows: 24,
            bytes: b"INIT\r\n".to_vec(),
        },
        ev_rx,
    );

    let mut broadcast_rx = harness.output();

    // Emit deltas BEFORE attach_lossless() is called.
    ev_tx
        .send(MuxStreamEvent::Output {
            seq: 2,
            bytes: b"PRE_1\r\n".to_vec(),
        })
        .await
        .unwrap();
    ev_tx
        .send(MuxStreamEvent::Output {
            seq: 3,
            bytes: b"PRE_2\r\n".to_vec(),
        })
        .await
        .unwrap();

    // Wait until the pump has consumed both pre-attach deltas.
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Ok(Ok(chunk)) =
            tokio::time::timeout(Duration::from_millis(100), broadcast_rx.recv()).await
        {
            seen.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&seen).contains("PRE_2") {
                break;
            }
        }
    }
    assert!(String::from_utf8_lossy(&seen).contains("PRE_2"));

    // Attach lossless mirror now and also interleave post-attach delta.
    let mut lossless_rx = harness.attach_lossless().expect("lossless sink");
    ev_tx
        .send(MuxStreamEvent::Output {
            seq: 4,
            bytes: b"POST_3\r\n".to_vec(),
        })
        .await
        .unwrap();

    let mut collected = String::new();
    let dl = Instant::now() + Duration::from_secs(2);
    while Instant::now() < dl && !collected.contains("POST_3") {
        if let Ok(Some(chunk)) =
            tokio::time::timeout(Duration::from_millis(100), lossless_rx.recv()).await
        {
            collected.push_str(&String::from_utf8_lossy(&chunk));
        }
    }

    let mut screen = MuxScreen::new(80, 24, 100);
    screen.feed(collected.as_bytes());
    let text = screen.full_text();
    assert_eq!(text.matches("INIT").count(), 1, "text={text:?}");
    assert_eq!(text.matches("PRE_1").count(), 1, "text={text:?}");
    assert_eq!(text.matches("PRE_2").count(), 1, "text={text:?}");
    assert_eq!(text.matches("POST_3").count(), 1, "text={text:?}");

    drop(ev_tx);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_spawn_interleaved_output_between_handshake_and_mirror_registration() {
    use nexus_pty::ScreenModelBackend;

    let tmp = TempMuxDir::new("r1-live-interleave");
    let sid = format!("s_r1_live_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-r1-live".to_owned();

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let host_task = tokio::spawn(nexus_mux::run_mux_host(cfg));
    assert!(
        wait_until_async(Duration::from_secs(5), || {
            nexus_mux::read_manifest(&tmp.path, &sid)
                .ok()
                .flatten()
                .is_some()
        })
        .await,
        "timed out waiting for mux-host manifest"
    );

    let harness = MuxHarness::adopt(&tmp.path, &sid)
        .await
        .expect("adopt mux host");
    let mut bcast = harness.output();

    // Send first batch BEFORE ScreenModelBackend::wrap calls attach_lossless().
    harness
        .write(b"i=0; while [ $i -lt 9 ]; do printf 'M-%02d\\n' $i; i=$((i+1)); done\r")
        .unwrap();

    let mut saw_pre = String::new();
    let dl = Instant::now() + Duration::from_secs(5);
    while Instant::now() < dl && !saw_pre.contains("M-08") {
        if let Ok(Ok(chunk)) = tokio::time::timeout(Duration::from_millis(100), bcast.recv()).await
        {
            saw_pre.push_str(&String::from_utf8_lossy(&chunk));
        }
    }
    assert!(saw_pre.contains("M-08"), "saw_pre={saw_pre:?}");

    // Now wrap with ScreenModelBackend while concurrently emitting a second batch.
    // Keep total emitted lines (18) within the 24-row visible viewport so M-00..M-17 stay visible.
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    harness
        .write(b"i=9; while [ $i -lt 18 ]; do printf 'M-%02d\\n' $i; i=$((i+1)); done\r")
        .unwrap();

    assert!(
        wait_until_async(Duration::from_secs(5), || {
            let text = model.contents();
            text.contains("M-00") && text.contains("M-17")
        })
        .await,
        "model missing interleaved output: {:?}",
        model.contents()
    );

    // Verify every single marker M-00..M-17 is present exactly once (no missing or duplicate delta).
    let text = model.contents();
    for i in 0..18 {
        let marker = format!("M-{i:02}");
        assert_eq!(
            text.matches(&marker).count(),
            1,
            "expected {marker} exactly once in {text:?}"
        );
    }

    drop(model);
    harness.kill().unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), host_task).await;
}

#[tokio::test]
async fn pre_attach_backlog_overflow_fails_closed_until_resnapshot() {
    let tmp = TempMuxDir::new("r1-overflow");
    let sid = "s_r1_overflow";
    let token = "tok-r1-overflow";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4444);
    write_manifest(&tmp.path, &manifest).unwrap();

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        // Connection 1: sends > 4 MiB of deltas before attach_lossless().
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4444),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"STALE_INIT".to_vec(),
            },
        )
        .await
        .unwrap();

        let big_chunk = vec![b'A'; 64 * 1024];
        for seq in 2..=67u64 {
            write_host_frame(
                &mut w1,
                &HostFrame::Output {
                    seq,
                    bytes: big_chunk.clone(),
                },
            )
            .await
            .unwrap();
        }

        // Connection 2: resnapshot triggered by attach_lossless() after overflow.
        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4444),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 100,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"FRESH_AFTER_OVERFLOW".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();

    // Wait for > 4 MiB backlog to overflow and fail closed.
    assert!(
        wait_until_async(Duration::from_secs(5), || !harness.is_coherent()).await,
        "overflow must mark harness incoherent"
    );
    assert!(harness.native_input_snapshot().is_err());

    // First attach_lossless() must fail closed (closed receiver, zero stale/partial bytes)
    // and trigger resnapshot.
    let mut rx1 = harness.attach_lossless().unwrap();
    assert!(
        rx1.recv().await.is_none(),
        "overflowed mirror must fail closed without leaking stale bytes"
    );

    assert!(
        wait_until_async(Duration::from_secs(5), || harness.is_coherent()).await,
        "harness must recover coherence after resnapshot"
    );
    let mut rx2 = harness.attach_lossless().unwrap();
    let fresh = tokio::time::timeout(Duration::from_secs(2), rx2.recv())
        .await
        .unwrap()
        .expect("fresh snapshot after overflow recovery");
    assert_eq!(fresh, b"FRESH_AFTER_OVERFLOW");

    harness.detach();
    let _ = server.await;
}

#[tokio::test]
async fn sequence_discontinuity_fails_closed_and_resnapshots() {
    // Part A: direct Output seq discontinuity in run_event_pump closes lossless sink immediately.
    let tmp = TempMuxDir::new("r1-seq-gap");
    let manifest = sample_manifest(&tmp, "s_r1_gap_direct", "tok", 1001, 2001);
    let (client, _drain_tx, _frame_rx) = MuxClient::from_test_channel(8);
    let (ev_tx, ev_rx) = mpsc::channel::<MuxStreamEvent>(16);

    let harness = MuxHarness::from_connected_for_test(
        tmp.path.clone(),
        manifest.clone(),
        client,
        sample_hello(&manifest.session_id, Some(2001)),
        MuxInitialSnapshot {
            seq: 1,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            cols: 80,
            rows: 24,
            bytes: b"S1".to_vec(),
        },
        ev_rx,
    );
    let mut rx = harness.attach_lossless().unwrap();
    assert_eq!(rx.recv().await.unwrap(), b"S1");

    // Send seq 4 (skipping 2 and 3): pump must fail closed and drop sink without delivering "GAP".
    ev_tx
        .send(MuxStreamEvent::Output {
            seq: 4,
            bytes: b"GAP".to_vec(),
        })
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .is_none(),
        "lossless sink must close on sequence gap without receiving post-gap bytes"
    );
    assert!(!harness.is_coherent());
    harness.detach();
    drop(ev_tx);

    // Part B: end-to-end Lagged -> reconnect -> fresh atomic Snapshot.
    let sid = "s_r1_gap_e2e";
    let token = "tok-gap-e2e";
    let manifest2 = sample_manifest(&tmp, sid, token, std::process::id(), 4455);
    write_manifest(&tmp.path, &manifest2).unwrap();

    let mut listener = MuxListener::bind(&manifest2.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4455),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"S1".to_vec(),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 2,
                bytes: b"_D2".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Skip seq 3 -> MuxClient emits Lagged.
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 4,
                bytes: b"_GAP".to_vec(),
            },
        )
        .await
        .unwrap();

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4455),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 10,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"S10".to_vec(),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Output {
                seq: 11,
                bytes: b"_D11".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let harness2 = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let mut rx1 = harness2.attach_lossless().unwrap();
    let mut before_gap = Vec::new();
    while let Ok(Some(chunk)) = tokio::time::timeout(Duration::from_secs(2), rx1.recv()).await {
        before_gap.extend_from_slice(&chunk);
    }
    assert_eq!(before_gap, b"S1_D2");

    assert!(
        wait_until_async(Duration::from_secs(3), || harness2.is_coherent()).await,
        "harness must recover coherence on resnapshot"
    );
    let mut rx2 = harness2.attach_lossless().unwrap();
    let mut after_gap = Vec::new();
    let dl = Instant::now() + Duration::from_secs(2);
    while Instant::now() < dl && !String::from_utf8_lossy(&after_gap).contains("_D11") {
        if let Ok(Some(chunk)) = tokio::time::timeout(Duration::from_millis(100), rx2.recv()).await
        {
            after_gap.extend_from_slice(&chunk);
        }
    }
    assert_eq!(after_gap, b"S10_D11");

    harness2.detach();
    let _ = server.await;
}

#[tokio::test]
async fn resubscription_after_deltas_triggers_fresh_snapshot_not_stale_seed() {
    let tmp = TempMuxDir::new("r1-resub");
    let sid = "s_r1_resub";
    let token = "tok-r1-resub";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4466);
    write_manifest(&tmp.path, &manifest).unwrap();

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4466),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"SNAP_1 ".to_vec(),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 2,
                bytes: b"DELTA_2 ".to_vec(),
            },
        )
        .await
        .unwrap();

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4466),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 2,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"SNAP_2_FRESH ".to_vec(),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Output {
                seq: 3,
                bytes: b"DELTA_3".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let mut rx1 = harness.attach_lossless().unwrap();
    let mut initial = Vec::new();
    let dl = Instant::now() + Duration::from_secs(2);
    while Instant::now() < dl && !String::from_utf8_lossy(&initial).contains("DELTA_2") {
        if let Ok(Some(chunk)) = tokio::time::timeout(Duration::from_millis(100), rx1.recv()).await
        {
            initial.extend_from_slice(&chunk);
        }
    }
    assert_eq!(initial, b"SNAP_1 DELTA_2 ");

    // Second mirror attaches after DELTA_2 advanced last_seq past snapshot_seq: must NOT receive
    // stale SNAP_1 without DELTA_2; instead triggers resnapshot and receives SNAP_2_FRESH + DELTA_3.
    let mut rx2 = harness.attach_lossless().unwrap();
    let mut second = Vec::new();
    let dl2 = Instant::now() + Duration::from_secs(2);
    while Instant::now() < dl2 && !String::from_utf8_lossy(&second).contains("DELTA_3") {
        if let Ok(Some(chunk)) = tokio::time::timeout(Duration::from_millis(100), rx2.recv()).await
        {
            second.extend_from_slice(&chunk);
        }
    }
    let second_str = String::from_utf8_lossy(&second);
    assert!(
        !second_str.contains("SNAP_1"),
        "resubscribed mirror must never receive stale snapshot: {second_str:?}"
    );
    assert_eq!(second, b"SNAP_2_FRESH DELTA_3");

    harness.detach();
    let _ = server.await;
}

#[tokio::test]
async fn stale_handle_retires_and_never_touches_same_session_successor() {
    let tmp = TempMuxDir::new("r2-replace");
    let sid = "s_r2_shared";

    let manifest_a = MuxManifest {
        session_id: sid.to_owned(),
        pid: 11_111,
        child_pid: Some(22_222),
        scope_unit: None,
        socket_path: mux_socket_path(&tmp.path, "host_a"),
        token: "tok-host-a".to_owned(),
        protocol_version: PROTOCOL_VERSION,
        cols: 80,
        rows: 24,
        created_at_ms: 1,
        host_exe: None,
        host_version: None,
    };
    write_manifest(&tmp.path, &manifest_a).unwrap();

    let mut listener_a = MuxListener::bind(&manifest_a.socket_path).unwrap();
    let (trigger_drop_tx, trigger_drop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_a = tokio::spawn(async move {
        let s = listener_a.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(s);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(22_222),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"HOST_A".to_vec(),
            },
        )
        .await
        .unwrap();
        let _ = trigger_drop_rx.await;
        // Close stream without HostFrame::Exit so harness_a tries to reconnect.
    });

    let harness_a = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    assert!(harness_a.is_alive());

    // Start successor Host B with the EXACT same session_id, new token/pid/socket/child_pid.
    let manifest_b = MuxManifest {
        session_id: sid.to_owned(),
        pid: 33_333,
        child_pid: Some(44_444),
        scope_unit: None,
        socket_path: mux_socket_path(&tmp.path, "host_b"),
        token: "tok-host-b".to_owned(),
        protocol_version: PROTOCOL_VERSION,
        cols: 100,
        rows: 30,
        created_at_ms: 2,
        host_exe: None,
        host_version: None,
    };
    let mut listener_b = MuxListener::bind(&manifest_b.socket_path).unwrap();
    let successor_touched = Arc::new(AtomicBool::new(false));
    let successor_touched_srv = successor_touched.clone();
    let server_b = tokio::spawn(async move {
        tokio::select! {
            _ = listener_b.accept() => {
                successor_touched_srv.store(true, Ordering::SeqCst);
            }
            _ = tokio::time::sleep(Duration::from_millis(600)) => {}
        }
    });
    write_manifest(&tmp.path, &manifest_b).unwrap();

    // Now drop Host A's connection; harness_a must inspect pinned identity and retire immediately.
    let _ = trigger_drop_tx.send(());
    assert!(
        wait_until_async(Duration::from_secs(3), || !harness_a.is_alive()).await,
        "stale handle must retire when manifest identity belongs to a successor"
    );
    assert!(!harness_a.is_coherent());
    assert_eq!(harness_a.check_input_health(), InputHealth::Dead);
    assert!(harness_a.native_input_snapshot().is_err());

    // Stale handle must fail closed on write, resize, and kill and never touch successor Host B.
    assert!(harness_a.write(b"stale-input").is_err());
    assert!(harness_a.resize(55, 15).is_err());
    assert!(harness_a.kill().is_err());

    let _ = server_a.await;
    let _ = server_b.await;
    assert!(
        !successor_touched.load(Ordering::SeqCst),
        "stale handle must never connect to or send frames to successor host"
    );
}

#[tokio::test]
async fn same_host_pinned_identity_reconnects_cleanly() {
    let tmp = TempMuxDir::new("r2-same-host");
    let sid = "s_r2_same";
    let token = "tok-r2-same";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 55_555);
    write_manifest(&tmp.path, &manifest).unwrap();

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let (saw_post_reconnect_input_tx, saw_post_reconnect_input_rx) =
        tokio::sync::oneshot::channel::<Vec<u8>>();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(55_555),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"INIT".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Force Lagged reconnect on the exact same host.
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 3,
                bytes: b"GAP".to_vec(),
            },
        )
        .await
        .unwrap();

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(55_555),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 5,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"RECOVERED".to_vec(),
            },
        )
        .await
        .unwrap();

        let mut tx = Some(saw_post_reconnect_input_tx);
        while let Ok(frame) = read_client_frame(&mut r2).await {
            if let ClientFrame::Input(bytes) = frame {
                if let Some(sender) = tx.take() {
                    let _ = sender.send(bytes);
                }
                break;
            }
        }
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            harness.is_alive() && harness.is_coherent()
        })
        .await,
        "pinned same-host reconnect must stay alive and recover coherence"
    );

    // Wait briefly so reconnect handshake settles before writing.
    tokio::time::sleep(Duration::from_millis(120)).await;
    harness.write(b"after-reconnect").unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), saw_post_reconnect_input_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, b"after-reconnect");

    harness.detach();
    let _ = server.await;
}

#[tokio::test]
async fn kill_propagates_full_and_closed_queue_errors_without_false_death_and_allows_retry() {
    let tmp = TempMuxDir::new("r5-kill-errors");

    // 1. Full outbound queue: kill() returns Err, preserves alive/healthy/not-killed, and allows retry.
    let manifest_full = sample_manifest(&tmp, "s_r5_full", "tok", 1001, 2001);
    let (client_full, drain_tx, mut frame_rx) = MuxClient::from_test_channel(1);
    let (ev_tx, ev_rx) = mpsc::channel::<MuxStreamEvent>(8);
    let harness_full = MuxHarness::from_connected_for_test(
        tmp.path.clone(),
        manifest_full.clone(),
        client_full,
        sample_hello(&manifest_full.session_id, Some(2001)),
        MuxInitialSnapshot {
            seq: 1,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            cols: 80,
            rows: 24,
            bytes: Vec::new(),
        },
        ev_rx,
    );

    // Fill the 1-slot outbound queue while draining is paused.
    harness_full.write(b"fill").unwrap();
    let err = harness_full
        .kill()
        .expect_err("full outbound queue must return Err on kill()");
    assert!(
        err.contains("failed to dispatch mux kill request"),
        "unexpected error: {err}"
    );
    assert!(harness_full.is_alive());
    assert!(harness_full.is_coherent());
    assert!(!harness_full.is_killed());
    assert_eq!(harness_full.check_input_health(), InputHealth::Healthy);

    // Drain the queued input, then retry kill().
    let _ = drain_tx.send(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
            .await
            .unwrap(),
        Some(ClientFrame::Input(b"fill".to_vec()))
    );

    harness_full.kill().expect("retry kill after queue drains");
    assert!(harness_full.is_killed());
    assert!(!harness_full.is_coherent());
    // Dispatching Kill does NOT fabricate observed death until Exit/disconnect is observed.
    assert!(harness_full.is_alive());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
            .await
            .unwrap(),
        Some(ClientFrame::Kill)
    );

    ev_tx
        .send(MuxStreamEvent::Exit { exit_code: Some(0) })
        .await
        .unwrap();
    assert!(
        wait_until_async(Duration::from_secs(2), || !harness_full.is_alive()).await,
        "is_alive() must transition to false when Exit event is observed"
    );

    // 2. Closed outbound queue: kill() returns Err and does not mark killed/dead.
    let manifest_closed = sample_manifest(&tmp, "s_r5_closed", "tok", 1002, 2002);
    let client_closed = MuxClient::from_closed_test_channel();
    let (_ev_tx2, ev_rx2) = mpsc::channel::<MuxStreamEvent>(8);
    let harness_closed = MuxHarness::from_connected_for_test(
        tmp.path.clone(),
        manifest_closed.clone(),
        client_closed,
        sample_hello(&manifest_closed.session_id, Some(2002)),
        MuxInitialSnapshot {
            seq: 1,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            cols: 80,
            rows: 24,
            bytes: Vec::new(),
        },
        ev_rx2,
    );

    assert!(harness_closed.kill().is_err());
    assert!(!harness_closed.is_killed());
    assert!(harness_closed.is_alive());
    assert!(harness_closed.is_coherent());
    harness_closed.detach();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_kill_dispatches_and_observes_exit() {
    let tmp = TempMuxDir::new("r5-live-kill");
    let sid = format!("s_r5_live_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-r5-live".to_owned();

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.args = vec!["-c".into(), "sleep 30".into()];
    cfg.cwd = Some(tmp.path.clone());

    let host_task = tokio::spawn(nexus_mux::run_mux_host(cfg));
    assert!(
        wait_until_async(Duration::from_secs(5), || {
            nexus_mux::read_manifest(&tmp.path, &sid)
                .ok()
                .flatten()
                .is_some()
        })
        .await,
        "timed out waiting for mux-host manifest"
    );

    let harness = MuxHarness::adopt(&tmp.path, &sid).await.unwrap();
    assert!(harness.is_alive());
    harness.kill().expect("live kill dispatch must succeed");

    assert!(
        wait_until_async(Duration::from_secs(5), || !harness.is_alive()).await,
        "live child must exit after kill dispatch"
    );
    let _ = tokio::time::timeout(Duration::from_secs(5), host_task).await;
}

fn composer_screen_ansi(header: &str, draft: &str) -> Vec<u8> {
    let border80 = "─".repeat(80);
    let cursor_col = 3 + draft.chars().count();
    format!(
        "\x1b[2J\x1b[H{header}\r\n{border80}\r\n> {draft}\r\n{border80}\r\n? for shortcuts\x1b[3;{cursor_col}H"
    )
    .into_bytes()
}

fn blocking_dialog_ansi(header: &str, question: &str) -> Vec<u8> {
    format!(
        "\x1b[2J\x1b[H{header}\r\n\r\n{question}\r\n> 1. Yes, allow\r\n  2. No, cancel\r\n\r\n  ↑/↓ Navigate · tab Amend\r\nesc to cancel\r\n"
    )
    .into_bytes()
}

fn assert_keyboard_reads_fail_closed(model: &ScreenModelBackend, stale_draft: &str) {
    assert!(!model.input_screen_available());
    assert!(model.contents_for_input().is_none());
    assert!(model.contents().is_empty());
    assert!(model.non_dim_contents().is_empty());
    assert_eq!(model.draft_panes(), (String::new(), String::new()));
    assert_eq!(
        model.draft_panes_for(TuiSubmitStrategy::Antigravity),
        (String::new(), String::new())
    );
    assert_eq!(
        model.draft_panes_for(TuiSubmitStrategy::Claude),
        (String::new(), String::new())
    );
    assert!(!model.composer_has_focus(TuiSubmitStrategy::Antigravity));
    assert!(model.cursor_state_for_input().is_none());
    assert!(model
        .composer_panes_for_input(TuiSubmitStrategy::Antigravity)
        .is_none());
    let paste = model.paste_view(TuiSubmitStrategy::Antigravity);
    assert!(!paste.output_coherent);
    assert!(TuiSubmitStrategy::Antigravity
        .owned_bus_paste(&paste, stale_draft)
        .is_none());
    assert!(model
        .with_input_frame(TuiSubmitStrategy::Antigravity, |_| ())
        .is_none());
    assert!(model.approval_screen_contents().is_empty());
    assert!(model.snapshot().is_none());
    assert!(model.native_input_snapshot().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_screen_model_fails_closed_across_gap_resnapshot_until_applied_and_isolates_peers() {
    let tmp = TempMuxDir::new("r1-held-gap");
    let sid = "s_r1_held_gap";
    let token = "tok-r1-held-gap";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4477);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (trigger_gap_tx, trigger_gap_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let old_composer = composer_screen_ansi("OLD_COMPOSER", "hello draft");
    let new_dialog = blocking_dialog_ansi("Edit: src/lib.rs", "Accept this file edit?");

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4477),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: old_composer,
            },
        )
        .await
        .unwrap();

        let _ = trigger_gap_rx.await;
        // Skip seq 2 -> MuxClient emits Lagged and MuxHarness reconnects for fresh Snapshot.
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 3,
                bytes: b"POST_GAP_IGNORED".to_vec(),
            },
        )
        .await
        .unwrap();

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4477),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 10,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: new_dialog,
            },
        )
        .await
        .unwrap();
        let _ = done_rx.await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let gate_a = Arc::new(ReaderPauseGate::new());
    let model_a = ScreenModelBackend::wrap_with_reader_gate_for_test(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        gate_a.clone(),
    );
    let model_b = ScreenModelBackend::wrap_with_witness(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );

    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_a.input_screen_available() && model_b.input_screen_available()
        })
        .await,
        "both consumers must apply initial composer seed"
    );

    for model in [&model_a, &model_b] {
        assert!(model
            .contents_for_input()
            .is_some_and(|s| s.contains("hello draft")));
        assert!(model
            .draft_panes_for(TuiSubmitStrategy::Antigravity)
            .0
            .contains("hello draft"));
        assert!(model
            .composer_panes_for_input(TuiSubmitStrategy::Antigravity)
            .is_some());
        let paste = model.paste_view(TuiSubmitStrategy::Antigravity);
        assert!(paste.output_coherent);
        assert!(TuiSubmitStrategy::Antigravity
            .owned_bus_paste(&paste, "hello draft")
            .is_some());
        assert!(model
            .with_input_frame(TuiSubmitStrategy::Antigravity, |f| f.full)
            .is_some());
        assert!(model.approval_screen_contents().contains("hello draft"));
    }

    // Hold Consumer A before the gap and resnapshot occur.
    gate_a.pause();
    gate_a.wait_until_paused().await;

    // Trigger stream gap + resnapshot to changed blocking approval dialog.
    let _ = trigger_gap_tx.send(());

    // Wait until independent Consumer B applies the new epoch seed and sees the dialog.
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_b.input_screen_available()
                && model_b
                    .contents_for_input()
                    .is_some_and(|s| s.contains("Accept this file edit?"))
        })
        .await,
        "peer Consumer B must recover and display new dialog"
    );
    assert!(harness.is_coherent());
    assert!(model_b
        .approval_screen_contents()
        .contains("Accept this file edit?"));

    // Consumer A is STILL paused: even though Consumer B acknowledged recovery and Consumer A's
    // channel already holds the fresh Seed, EVERY keyboard-evidence read on Consumer A MUST fail closed.
    assert_keyboard_reads_fail_closed(&model_a, "hello draft");
    // Peer Consumer B remains coherent throughout.
    assert!(model_b.input_screen_available());
    assert!(
        model_b
            .paste_view(TuiSubmitStrategy::Antigravity)
            .output_coherent
    );

    // Release Consumer A and verify it applies the matching-epoch Seed and shows ONLY the new screen.
    gate_a.resume();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_a.input_screen_available()
                && model_a
                    .contents_for_input()
                    .is_some_and(|s| s.contains("Accept this file edit?"))
        })
        .await,
        "Consumer A must recover once matching-epoch seed is applied"
    );
    let view_a = model_a.paste_view(TuiSubmitStrategy::Antigravity);
    assert!(view_a.output_coherent);
    let text_a = model_a.approval_screen_contents();
    assert!(text_a.contains("Accept this file edit?"));
    assert!(!text_a.contains("hello draft"));
    assert!(TuiSubmitStrategy::Antigravity
        .blocking_dialog(&text_a)
        .is_some());
    assert!(!model_a.composer_has_focus(TuiSubmitStrategy::Antigravity));
    assert!(model_a
        .composer_panes_for_input(TuiSubmitStrategy::Antigravity)
        .is_none());

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_sink_invalidates_only_affected_consumer_immediately_and_recovers_on_release() {
    let tmp = TempMuxDir::new("r1-saturated");
    let sid = "s_r1_saturated";
    let token = "tok-r1-saturated";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4488);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (start_flood_tx, start_flood_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let initial_composer = composer_screen_ansi("INITIAL_HEADER", "hello draft");
    let live_composer = composer_screen_ansi("RECOVERED_LIVE", "live post-flood");

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4488),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: initial_composer,
            },
        )
        .await
        .unwrap();

        let _ = start_flood_rx.await;
        // Emit > LOSSLESS_SINK_CAP (4096) frames in paced batches so unpaused Consumer B drains
        // cleanly while paused Consumer A hits Full and is retired immediately.
        let mut seq = 2u64;
        for _batch in 0..22 {
            for _ in 0..200 {
                write_host_frame(
                    &mut w1,
                    &HostFrame::Output {
                        seq,
                        bytes: b" ".to_vec(),
                    },
                )
                .await
                .unwrap();
                seq += 1;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq,
                bytes: live_composer.clone(),
            },
        )
        .await
        .unwrap();

        // Connection 2: triggered when Consumer A unpauses, observes closure, and resubscribes.
        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4488),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 5000,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: live_composer,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Output {
                seq: 5001,
                bytes: b"\x1b[s\x1b[1;16H _POST_RESUB\x1b[u".to_vec(),
            },
        )
        .await
        .unwrap();
        let _ = done_rx.await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let gate_a = Arc::new(ReaderPauseGate::new());
    let model_a = ScreenModelBackend::wrap_with_reader_gate_for_test(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        gate_a.clone(),
    );
    let model_b = ScreenModelBackend::wrap_with_witness(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );

    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_a.input_screen_available() && model_b.input_screen_available()
        })
        .await
    );

    // Pause Consumer A, then saturate Consumer A's sink while Consumer B stays healthy.
    gate_a.pause();
    gate_a.wait_until_paused().await;
    let _ = start_flood_tx.send(());

    assert!(
        wait_until_async(Duration::from_secs(5), || {
            model_b.input_screen_available()
                && model_b
                    .contents_for_input()
                    .is_some_and(|s| s.contains("RECOVERED_LIVE") && s.contains("live post-flood"))
        })
        .await,
        "healthy peer Consumer B must stay coherent and receive post-flood live output"
    );

    // Even BEFORE Consumer A's reader has resumed to observe channel closure, Consumer A MUST
    // already fail closed on every keyboard-evidence read while Consumer B stays coherent.
    assert_keyboard_reads_fail_closed(&model_a, "hello draft");
    assert!(model_b.input_screen_available());
    assert!(
        model_b
            .paste_view(TuiSubmitStrategy::Antigravity)
            .output_coherent
    );
    assert!(model_b
        .composer_panes_for_input(TuiSubmitStrategy::Antigravity)
        .is_some());

    // Release Consumer A: it observes closure, resubscribes via attach_lossless_epoch(),
    // applies the fresh Seed, and recovers without missing or duplicated trailing markers.
    gate_a.resume();
    assert!(
        wait_until_async(Duration::from_secs(5), || {
            model_a.input_screen_available()
                && model_a
                    .contents_for_input()
                    .is_some_and(|s| s.contains("RECOVERED_LIVE") && s.contains("_POST_RESUB"))
        })
        .await,
        "Consumer A must recover via fresh Seed after saturation closure"
    );
    let text_a = model_a.contents_for_input().unwrap();
    assert_eq!(
        text_a.matches("RECOVERED_LIVE").count(),
        1,
        "text={text_a:?}"
    );
    assert_eq!(text_a.matches("_POST_RESUB").count(), 1, "text={text_a:?}");
    assert_eq!(
        text_a.matches("live post-flood").count(),
        1,
        "text={text_a:?}"
    );
    assert!(model_a
        .composer_panes_for_input(TuiSubmitStrategy::Antigravity)
        .is_some());

    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_b
                .contents_for_input()
                .is_some_and(|s| s.contains("_POST_RESUB"))
        })
        .await
    );
    let text_b = model_b.contents_for_input().unwrap();
    assert_eq!(text_b.matches("_POST_RESUB").count(), 1, "text={text_b:?}");

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_seed_incoherent_until_applied_and_resubscription_lossless() {
    let tmp = TempMuxDir::new("r1-init-resub");
    let sid = "s_r1_init_resub";
    let token = "tok-r1-init-resub";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4499);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (send_resub_tx, send_resub_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();

    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4499),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("INIT_SEED_SCREEN", "draft one"),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 2,
                bytes: b"\x1b[1;20HPRE_A ".to_vec(),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 3,
                bytes: b"PRE_B ".to_vec(),
            },
        )
        .await
        .unwrap();

        let _ = send_resub_rx.await;
        write_host_frame(
            &mut w1,
            &HostFrame::Output {
                seq: 4,
                bytes: b"POST_C".to_vec(),
            },
        )
        .await
        .unwrap();

        // Resubscription connection 2: fresh snapshot after deltas + post-resubscription delta.
        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4499),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 4,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("RESUB_SEED_SCREEN", "draft two"),
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Output {
                seq: 5,
                bytes: b"\x1b[1;20HPOST_D".to_vec(),
            },
        )
        .await
        .unwrap();
        let _ = done_rx.await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let mut bcast = harness.output();

    // Wait for pre-attach deltas PRE_A and PRE_B to land in MuxHarness before wrapping model_a.
    let mut seen_pre = Vec::new();
    let dl = Instant::now() + Duration::from_secs(3);
    while Instant::now() < dl {
        if let Ok(Ok(chunk)) = tokio::time::timeout(Duration::from_millis(100), bcast.recv()).await
        {
            seen_pre.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&seen_pre).contains("PRE_B") {
                break;
            }
        }
    }
    assert!(String::from_utf8_lossy(&seen_pre).contains("PRE_B"));

    // Pause Consumer A BEFORE initial Seed is processed.
    let gate_a = Arc::new(ReaderPauseGate::new());
    gate_a.pause();
    let model_a = ScreenModelBackend::wrap_with_reader_gate_for_test(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        gate_a.clone(),
    );
    gate_a.wait_until_paused().await;

    // Initial Seed + pre-attach deltas are queued in model_a's channel, yet unapplied:
    // both model_a and harness.native_input_snapshot() MUST fail closed.
    assert_keyboard_reads_fail_closed(&model_a, "draft one");
    assert!(harness.native_input_snapshot().is_err());

    // Emit post-attach delta POST_C and release Consumer A.
    let _ = send_resub_tx.send(());
    gate_a.resume();

    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_a.input_screen_available()
                && model_a
                    .contents_for_input()
                    .is_some_and(|s| s.contains("POST_C"))
        })
        .await,
        "Consumer A must apply initial Seed + pre-attach + post-attach deltas"
    );
    assert!(harness.native_input_snapshot().is_ok());
    let text_a = model_a.contents_for_input().unwrap();
    assert_eq!(
        text_a.matches("INIT_SEED_SCREEN").count(),
        1,
        "text={text_a:?}"
    );
    assert_eq!(text_a.matches("PRE_A").count(), 1, "text={text_a:?}");
    assert_eq!(text_a.matches("PRE_B").count(), 1, "text={text_a:?}");
    assert_eq!(text_a.matches("POST_C").count(), 1, "text={text_a:?}");

    // Now wrap a second paused Consumer B after deltas advanced past snapshot_seq:
    // triggers fresh resnapshot, stays fail-closed until RESUB_SEED_SCREEN is applied,
    // and then carries zero stale seed + exact POST_D delta.
    let gate_b = Arc::new(ReaderPauseGate::new());
    gate_b.pause();
    let model_b = ScreenModelBackend::wrap_with_reader_gate_for_test(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
        gate_b.clone(),
    );
    gate_b.wait_until_paused().await;
    assert_keyboard_reads_fail_closed(&model_b, "draft two");

    gate_b.resume();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model_b.input_screen_available()
                && model_b
                    .contents_for_input()
                    .is_some_and(|s| s.contains("POST_D"))
        })
        .await,
        "resubscribed Consumer B must apply fresh Seed and POST_D"
    );
    let text_b = model_b.contents_for_input().unwrap();
    assert!(!text_b.contains("INIT_SEED_SCREEN"), "text={text_b:?}");
    assert_eq!(
        text_b.matches("RESUB_SEED_SCREEN").count(),
        1,
        "text={text_b:?}"
    );
    assert_eq!(text_b.matches("POST_D").count(), 1, "text={text_b:?}");

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn driver_input_updates_human_and_key_snapshots_while_daemon_write_does_not() {
    let tmp = TempMuxDir::new("viewer-input-origin");
    let sid = format!("s_viewer_origin_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-viewer-origin".to_owned();

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let host_task = tokio::spawn(nexus_mux::run_mux_host(cfg));
    assert!(
        wait_until_async(Duration::from_secs(5), || {
            nexus_mux::read_manifest(&tmp.path, &sid)
                .ok()
                .flatten()
                .is_some()
        })
        .await,
        "timed out waiting for mux-host manifest"
    );

    let harness = MuxHarness::adopt(&tmp.path, &sid)
        .await
        .expect("adopt mux host");
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));

    assert_eq!(model.human_input_snapshot().seq, 0);
    assert_eq!(
        TerminalBackend::key_input_snapshot(model.as_ref()).and_then(|(_, at)| at),
        None
    );

    // Daemon-originated write (`ClientRole::Daemon`) must NOT increment human/key snapshots.
    harness.write(b"printf 'DAEMON_WRITE_OK\\n'\r").unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.contents().contains("DAEMON_WRITE_OK")
        })
        .await
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(model.human_input_snapshot().seq, 0);
    assert_eq!(
        TerminalBackend::key_input_snapshot(model.as_ref()).and_then(|(_, at)| at),
        None
    );

    // Direct `ClientRole::Driver` non-key report increments seq, leaves key_input_snapshot None.
    let (driver, _, _, _driver_ev) =
        MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Driver)
            .await
            .expect("connect driver");
    driver.send_input(b"\x1b[I".to_vec()).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.human_input_snapshot().seq == 1
        })
        .await
    );
    assert_eq!(
        TerminalBackend::key_input_snapshot(model.as_ref()).and_then(|(_, at)| at),
        None
    );

    // Direct `ClientRole::Driver` key-bearing input increments seq and stamps key_input_snapshot.
    driver.send_input(b"a".to_vec()).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.human_input_snapshot().seq == 2
                && TerminalBackend::key_input_snapshot(model.as_ref())
                    .and_then(|(_, at)| at)
                    .is_some()
        })
        .await
    );

    // Recording via ScreenModelBackend (terminal_socket path) must increment seq once, not twice.
    model.record_human_input();
    assert_eq!(model.human_input_snapshot().seq, 3);

    drop(driver);
    drop(model);
    harness.kill().unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), host_task).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_daemon_subscriber_viewer_input_fails_closed_and_recovers_watermark() {
    let tmp = TempMuxDir::new("r1-saturated-viewer-input");
    let sid = format!("s_r1_sat_viewer_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-r1-sat-viewer".to_owned();
    let marker = tmp.path.join("viewer_reached");

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.args = vec![
        "-c".into(),
        format!(
            "stty -echo; read _; printf ok > '{}'; exec sleep 60",
            marker.display()
        ),
    ];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let (pause_tx, pause_rx) = tokio::sync::watch::channel(false);
    let full_notify = Arc::new(tokio::sync::Notify::new());
    let hooks = nexus_mux::host::MuxHostTestHooks {
        subscriber_queue_cap: Some(1),
        pause_daemon_writer: Some(pause_rx),
        daemon_queue_full_notify: Some(full_notify.clone()),
    };

    let harness = MuxHarness::spawn_in_process_with_hooks_for_test(cfg, hooks)
        .await
        .expect("spawn in-process mux host");
    let model_gate = Arc::new(ReaderPauseGate::new());
    let model = ScreenModelBackend::wrap_with_reader_gate_for_test(
        Arc::new(harness.clone()),
        RepaintWitness::SettledFrame,
        model_gate.clone(),
    );

    assert!(
        wait_until_async(Duration::from_secs(5), || model.input_screen_available()).await,
        "screen model must become initially coherent"
    );
    assert_eq!(model.human_input_snapshot().seq, 0);
    assert_eq!(
        TerminalBackend::key_input_snapshot(model.as_ref()).and_then(|(_, at)| at),
        None
    );

    let (driver, _, _, _driver_ev) =
        MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Driver)
            .await
            .expect("connect driver");

    // Hold ScreenModelBackend reader and pause the Daemon writer so `sub.tx` (cap = 1) fills.
    model_gate.pause();
    model_gate.wait_until_paused().await;
    pause_tx.send_replace(true);

    // With the Daemon writer paused before draining `rx`, one resize fills `sub.tx` (cap = 1).
    let full_notified = full_notify.notified();
    tokio::pin!(full_notified);
    full_notified.as_mut().enable();
    harness.resize(81, 24).unwrap();
    tokio::time::timeout(Duration::from_secs(3), full_notified)
        .await
        .expect("daemon subscriber queue must reach full capacity");

    // While the Daemon subscriber is saturated, a direct Driver types key-bearing input.
    driver.send_input(b"go\r".to_vec()).await.unwrap();

    // (a) Viewer bytes reach the PTY even though the Daemon subscriber queue is full.
    assert!(
        wait_until_async(Duration::from_secs(3), || marker.exists()).await,
        "viewer bytes must reach the PTY"
    );

    // (b) Saturated Daemon subscriber is retired immediately and ScreenModelBackend fails closed
    // while held (no stale automated clear/Enter authority).
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            !harness.is_coherent() && !model.input_screen_available()
        })
        .await,
        "saturated Daemon subscriber must fail closed immediately while held"
    );
    assert_keyboard_reads_fail_closed(&model, "ok");
    assert_eq!(model.human_input_snapshot().seq, 0);
    assert_eq!(
        TerminalBackend::key_input_snapshot(model.as_ref()).and_then(|(_, at)| at),
        None
    );

    // (c) Release the writer and ScreenModelBackend reader: reconnect resnapshot recovers
    // the monotonic human/key watermark BEFORE regaining screen authority.
    pause_tx.send_replace(false);
    model_gate.resume();
    assert!(
        wait_until_async(Duration::from_secs(5), || model.input_screen_available()).await,
        "screen model must recover coherence after resnapshot"
    );
    assert_eq!(model.human_input_snapshot().seq, 1);
    assert!(
        TerminalBackend::key_input_snapshot(model.as_ref())
            .and_then(|(_, at)| at)
            .is_some(),
        "key_input_snapshot must retain the advanced watermark after resnapshot"
    );

    // Subsequent Observer key-bearing input continues monotonically from the recovered watermark.
    let (observer, _, _, _obs_ev) =
        MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Observer)
            .await
            .expect("connect observer");
    observer.send_input(b"x".to_vec()).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.human_input_snapshot().seq == 2
        })
        .await
    );

    // Daemon-originated write does NOT advance human_input_snapshot.
    harness.write(b"printf 'DAEMON_ONLY\\n'\r").unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(model.human_input_snapshot().seq, 2);

    drop(observer);
    drop(driver);
    drop(model);
    harness.kill().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn viewer_input_sequence_discontinuity_fails_closed_and_recovers_watermark() {
    let tmp = TempMuxDir::new("r1-viewer-gap");
    let sid = "s_r1_viewer_gap";
    let token = "tok-r1-viewer-gap";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4501);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4501),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("BEFORE_GAP", "draft"),
            },
        )
        .await
        .unwrap();
        // Inject ViewerInput sequence discontinuity (expected 1, got 3).
        write_host_frame(
            &mut w1,
            &HostFrame::ViewerInput {
                seq: 3,
                key_seq: 2,
                key_bearing: true,
            },
        )
        .await
        .unwrap();

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4501),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 2,
                viewer_input_seq: 3,
                viewer_key_seq: 2,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("AFTER_GAP", ""),
            },
        )
        .await
        .unwrap();
        let _ = done_rx.await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let model = ScreenModelBackend::wrap_with_witness(
        Arc::new(harness.clone()),
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.input_screen_available()
                && model.human_input_snapshot().seq == 3
                && TerminalBackend::key_input_snapshot(model.as_ref())
                    .and_then(|(_, at)| at)
                    .is_some()
                && model
                    .contents_for_input()
                    .is_some_and(|s| s.contains("AFTER_GAP"))
        })
        .await,
        "viewer-input discontinuity must resnapshot and restore watermark before screen authority"
    );

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[test]
fn r1a_mixed_local_and_host_watermarks_advance_independently_and_revoke_stale_witness() {
    let tracker = HumanInputTracker::default();
    let old_ts = Instant::now() - Duration::from_secs(10);

    // 1. 10 local attached inputs + stale timestamp -> capture stale witness at unified seq = 10.
    for _ in 0..9 {
        tracker.record_input();
    }
    let witness = tracker.record_input_at(old_ts);
    assert_eq!(witness.seq, 10);
    assert_eq!(witness.mux_viewer_seq, 0);
    assert_eq!(tracker.mux_watermarks(), (0, 0));
    assert_eq!(tracker.key_seq(), 0);
    assert_eq!(tracker.key_input_snapshot().1, None);

    // 2. First direct Driver key (host_seq = 1, host_key_seq = 1):
    //    must advance unified seq 10 -> 11, key_seq 0 -> 1, and refresh BOTH timestamps!
    tracker.advance_to_watermark(1, 1);
    let after_key = tracker.snapshot();
    assert_eq!(after_key.seq, 11);
    assert_ne!(
        after_key.seq, witness.seq,
        "direct Driver key must revoke stale witness captured at local seq=10"
    );
    assert_eq!(after_key.mux_viewer_seq, 1);
    assert_eq!(tracker.mux_watermarks(), (1, 1));
    assert_eq!(tracker.key_seq(), 1);
    let refreshed_input_at = after_key
        .last_input_at
        .expect("last_input_at must be present");
    assert!(
        refreshed_input_at > old_ts,
        "last_input_at must refresh on host_seq delta even when local seq (10) > host_seq (1)"
    );
    let key_at_after_key = tracker
        .key_input_snapshot()
        .1
        .expect("last_key_input_at must be stamped on host_key_seq delta");

    // 3. Non-key report (host_seq = 2, host_key_seq = 1):
    //    backdate last_input_at first to prove non-key delta refreshes last_input_at WITHOUT bumping key_seq/last_key_input_at.
    tracker.test_set_last_input_at(Some(old_ts));
    tracker.advance_to_watermark(2, 1);
    let after_report = tracker.snapshot();
    assert_eq!(after_report.seq, 12);
    assert_eq!(after_report.mux_viewer_seq, 2);
    assert_eq!(tracker.mux_watermarks(), (2, 1));
    assert_eq!(tracker.key_seq(), 1);
    assert!(
        after_report.last_input_at.unwrap() > old_ts,
        "non-key report must refresh last_input_at"
    );
    assert_eq!(
        tracker.key_input_snapshot().1,
        Some(key_at_after_key),
        "non-key report must not bump key timestamp"
    );

    // 4. Duplicate snapshot (host_seq = 2, host_key_seq = 1):
    //    must invent ZERO extra input and leave all counters and timestamps untouched.
    tracker.test_set_last_input_at(Some(old_ts));
    tracker.test_set_last_key_input_at(Some(old_ts));
    tracker.advance_to_watermark(2, 1);
    let after_dup = tracker.snapshot();
    assert_eq!(after_dup.seq, 12);
    assert_eq!(after_dup.mux_viewer_seq, 2);
    assert_eq!(after_dup.last_input_at, Some(old_ts));
    assert_eq!(tracker.key_seq(), 1);
    assert_eq!(tracker.key_input_snapshot().1, Some(old_ts));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1a_reconnect_with_local_history_revokes_stale_witness_before_coherence() {
    let tmp = TempMuxDir::new("r1a-reconnect-local");
    let sid = "s_r1a_reconnect";
    let token = "tok-r1a-reconnect";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4601);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (disconnect_tx, disconnect_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let s1 = listener.accept().await.unwrap();
        let (mut r1, mut w1) = tokio::io::split(s1);
        let _ = read_client_frame(&mut r1).await.unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4601),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w1,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("BEFORE_RECONNECT", ""),
            },
        )
        .await
        .unwrap();
        let _ = disconnect_rx.await;
        drop(w1);
        drop(r1);

        let s2 = listener.accept().await.unwrap();
        let (mut r2, mut w2) = tokio::io::split(s2);
        let _ = read_client_frame(&mut r2).await.unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4601),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w2,
            &HostFrame::Snapshot {
                seq: 2,
                viewer_input_seq: 1,
                viewer_key_seq: 1,
                cols: 80,
                rows: 24,
                bytes: composer_screen_ansi("AFTER_RECONNECT", ""),
            },
        )
        .await
        .unwrap();
        let _ = done_rx.await;
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || model.input_screen_available()).await,
        "initial screen must become coherent"
    );

    // Record 10 local attached inputs (unified seq = 10, mux_viewer_seq = 0).
    for _ in 0..10 {
        model.record_human_input();
    }
    let stale_witness = model.human_input_snapshot();
    assert_eq!(stale_witness.seq, 10);
    assert_eq!(stale_witness.mux_viewer_seq, 0);

    // Drop connection and reconnect with host snapshot having viewer_input_seq = 1, viewer_key_seq = 1.
    let _ = disconnect_tx.send(());
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.input_screen_available()
                && model
                    .contents_for_input()
                    .is_some_and(|s| s.contains("AFTER_RECONNECT"))
        })
        .await,
        "model must reconnect and regain coherence"
    );
    let after = model.human_input_snapshot();
    assert_eq!(after.seq, 11);
    assert_eq!(after.mux_viewer_seq, 1);
    assert!(
        model
            .with_input_generation(stale_witness.seq, || ())
            .is_none(),
        "stale witness at local seq=10 must be revoked before coherence is restored"
    );

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1b_held_notice_non_saturated_fenced_write_rejects_stale_allows_positive_and_human() {
    let tmp = TempMuxDir::new("r1b-non-saturated");
    let sid = format!("s_r1b_nonsat_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-r1b-nonsat".to_owned();
    let capture = tmp.path.join("pty_input_capture.txt");

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.args = vec![
        "-c".into(),
        format!("stty -echo; exec cat > '{}'", capture.display()),
    ];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let hooks = nexus_mux::host::MuxHostTestHooks {
        subscriber_queue_cap: Some(64),
        pause_daemon_writer: None,
        daemon_queue_full_notify: None,
    };
    let (pump_pause_tx, pump_pause_rx) = tokio::sync::watch::channel(false);
    let harness =
        MuxHarness::spawn_in_process_with_pump_pause_for_test(cfg, hooks, Some(pump_pause_rx))
            .await
            .expect("spawn in-process mux host");
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || model.input_screen_available()).await,
        "model must become coherent"
    );

    // 1. Unchanged-generation positive control: matching mux_viewer_seq=0 applies cleanly.
    let snap0 = model.human_input_snapshot();
    assert_eq!(snap0.mux_viewer_seq, 0);
    model
        .write_automated_fenced(b"POSITIVE_OK\n", snap0.mux_viewer_seq)
        .await
        .expect("unchanged viewer watermark must allow fenced write");
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            std::fs::read_to_string(&capture)
                .map(|s| s.contains("POSITIVE_OK"))
                .unwrap_or(false)
        })
        .await,
        "positive fenced write must reach PTY"
    );

    // 2. Held-notice non-saturated control:
    //    Pause Daemon event pump while host subscriber queue has room (cap=64).
    pump_pause_tx.send_replace(true);
    tokio::task::yield_now().await;
    let (driver, _, _, _driver_ev) =
        MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Driver)
            .await
            .expect("connect driver");
    driver.send_input(b"DRIVER_KEY\n".to_vec()).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            std::fs::read_to_string(&capture)
                .map(|s| s.contains("DRIVER_KEY"))
                .unwrap_or(false)
        })
        .await,
        "driver key must reach PTY"
    );

    // Daemon's local mirror STILL sees mux_viewer_seq == 0 while ViewerInput sits unread in pump!
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 0);
    assert!(harness.is_coherent());

    // Automated write fenced against stale expected_viewer_seq=0 MUST be rejected at mux-host!
    let err = model
        .write_automated_fenced(b"STALE_AUTO_NON_SAT\n", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            PtyError::HumanInputInterrupted {
                expected: 0,
                actual: 1
            }
        ),
        "expected HumanInputInterrupted(0, 1), got {err:?}"
    );
    // Rejecting the write also advanced local watermark from host outcome.
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 1);
    assert!(model.human_input_snapshot().seq >= 1);

    // 3. Ordinary attached human input (`write_bytes`) remains completely unblocked!
    model
        .attach()
        .writer
        .write_bytes(b"ATTACHED_HUMAN_OK\n")
        .unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            std::fs::read_to_string(&capture)
                .map(|s| s.contains("ATTACHED_HUMAN_OK"))
                .unwrap_or(false)
        })
        .await,
        "ordinary attached human input must remain unblocked"
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    let captured = std::fs::read_to_string(&capture).unwrap();
    assert!(
        !captured.contains("STALE_AUTO_NON_SAT"),
        "ZERO stale automation bytes may reach PTY; captured={captured:?}"
    );

    let seq_before_resume = model.human_input_snapshot().seq;
    pump_pause_tx.send_replace(false);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 1);
    assert_eq!(
        model.human_input_snapshot().seq,
        seq_before_resume,
        "draining held ViewerInput(1) after pump resume must be idempotent"
    );
    drop(driver);
    drop(model);
    harness.kill().unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1b_held_notice_saturated_fenced_write_rejects_stale_zero_bytes() {
    let tmp = TempMuxDir::new("r1b-saturated");
    let sid = format!("s_r1b_sat_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let token = "tok-r1b-sat".to_owned();
    let capture = tmp.path.join("pty_sat_capture.txt");

    let mut cfg = nexus_mux::MuxHostConfig::new(&sid, tmp.path.as_path(), &sock, &token, "/bin/sh");
    cfg.args = vec![
        "-c".into(),
        format!("stty -echo; exec cat > '{}'", capture.display()),
    ];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let (pause_tx, pause_rx) = tokio::sync::watch::channel(false);
    let full_notify = Arc::new(tokio::sync::Notify::new());
    let hooks = nexus_mux::host::MuxHostTestHooks {
        subscriber_queue_cap: Some(1),
        pause_daemon_writer: Some(pause_rx),
        daemon_queue_full_notify: Some(full_notify.clone()),
    };
    let harness = MuxHarness::spawn_in_process_with_hooks_for_test(cfg, hooks)
        .await
        .expect("spawn in-process mux host");
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || model.input_screen_available()).await,
        "model must become coherent"
    );

    let (driver, _, _, _driver_ev) =
        MuxClient::connect(&sock, &token, nexus_mux::ClientRole::Driver)
            .await
            .expect("connect driver");

    // Saturate Daemon subscriber queue (cap=1) while host writer is paused.
    pause_tx.send_replace(true);
    let full_notified = full_notify.notified();
    tokio::pin!(full_notified);
    full_notified.as_mut().enable();
    harness.resize(81, 24).unwrap();
    tokio::time::timeout(Duration::from_secs(3), full_notified)
        .await
        .expect("daemon queue must reach full capacity");

    driver.send_input(b"DRIVER_SAT\n".to_vec()).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            std::fs::read_to_string(&capture)
                .map(|s| s.contains("DRIVER_SAT"))
                .unwrap_or(false)
        })
        .await,
        "driver bytes must reach PTY"
    );

    let res = model.write_automated_fenced(b"STALE_AUTO_SAT\n", 0).await;
    assert!(
        res.is_err(),
        "stale fenced write must fail closed on saturated subscriber"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    let captured = std::fs::read_to_string(&capture).unwrap();
    assert!(
        !captured.contains("STALE_AUTO_SAT"),
        "ZERO stale automation bytes may reach PTY on saturated path; captured={captured:?}"
    );

    pause_tx.send_replace(false);
    drop(driver);
    drop(model);
    harness.kill().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_client_against_legacy_mock_host_decodes_full_seed_and_fails_closed_fenced_write() {
    let tmp = TempMuxDir::new("r3-v1-host");
    let sid = "s_r3_v1_host";
    let token = "tok-r3-v1";
    let mut manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4701);
    manifest.protocol_version = LEGACY_PROTOCOL_VERSION;
    write_manifest(&tmp.path, &manifest).unwrap();

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (frame_tx, mut frame_rx) = mpsc::channel::<ClientFrame>(8);
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let vt_seed = b"\x1b[2J\x1b[HLEGACY_V1_FULL_VT_SEED_OVER_28_BYTES_VISIBLE".to_vec();
    assert!(vt_seed.len() > 28);

    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(stream);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: LEGACY_PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4701),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: vt_seed,
            },
        )
        .await
        .unwrap();
        tokio::select! {
            _ = async {
                while let Ok(frame) = read_client_frame(&mut r).await {
                    let _ = frame_tx.send(frame).await;
                }
            } => {}
            _ = done_rx => {}
        }
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    assert!(!harness.supports_fenced_input());
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model
                .contents()
                .contains("LEGACY_V1_FULL_VT_SEED_OVER_28_BYTES_VISIBLE")
        })
        .await,
        "v1 seed (>28 VT bytes) must decode verbatim without dropping leading bytes: {:?}",
        model.contents()
    );

    // Automated fenced write MUST fail closed with ZERO frames sent to the v1 host!
    let err = model
        .write_automated_fenced(b"STALE_ON_V1", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PtyError::FencedWriteRejected(_)),
        "expected FencedWriteRejected on v1 host, got {err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), frame_rx.recv())
            .await
            .is_err(),
        "failed-closed fenced write on v1 host must send ZERO frames to host"
    );

    // Ordinary attached human write still works on legacy v1 host.
    model.attach().writer.write_bytes(b"HUMAN_V1_OK").unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ClientFrame::Input(b"HUMAN_V1_OK".to_vec())
    );

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_adopted_host_supports_ordinary_delivery_direct_viewer_and_declines_strict_fenced() {
    let tmp = TempMuxDir::new("option-a-v1-host");
    let sid = "s_option_a_v1_host";
    let token = "tok-opt-a-v1";
    let mut manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4702);
    manifest.protocol_version = LEGACY_PROTOCOL_VERSION;
    write_manifest(&tmp.path, &manifest).unwrap();

    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
    let (gap_tx, mut gap_rx) = tokio::sync::oneshot::channel::<()>();
    let (frame_tx, mut frame_rx) = mpsc::channel::<ClientFrame>(16);
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let vt_seed = b"\x1b[2J\x1b[HOPTION_A_V1_FULL_VT_SEED_OVER_28_BYTES_VISIBLE".to_vec();
    assert!(vt_seed.len() > 28);

    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(stream);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: LEGACY_PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4702),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_legacy_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: vt_seed,
            },
        )
        .await
        .unwrap();
        loop {
            tokio::select! {
                frame = read_client_frame(&mut r) => {
                    match frame {
                        Ok(frame) => {
                            let _ = frame_tx.send(frame).await;
                        }
                        Err(_) => break,
                    }
                }
                _ = &mut gap_rx => {
                    let _ = write_legacy_host_frame(
                        &mut w,
                        &HostFrame::Output {
                            seq: 99,
                            bytes: b"SEQ_GAP".to_vec(),
                        },
                    )
                    .await;
                    // Keep listener alive without serving reconnect so stream remains incoherent.
                    let _ = (&mut done_rx).await;
                    break;
                }
                _ = &mut done_rx => break,
            }
        }
        drop(listener);
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    assert!(!harness.supports_fenced_input());
    assert_eq!(harness.session_id(), sid);
    assert!(harness.is_alive());
    assert_eq!(harness.child_pid(), Some(4702));

    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.input_screen_available()
                && model
                    .contents()
                    .contains("OPTION_A_V1_FULL_VT_SEED_OVER_28_BYTES_VISIBLE")
        })
        .await,
        "v1 seed (>28 VT bytes) must decode cleanly and expose coherent input screen: {:?}",
        model.contents()
    );

    // Direct human input works and advances local human_input_snapshot.
    let seq_before_human = model.human_input_snapshot().seq;
    model
        .attach()
        .writer
        .write_bytes(b"HUMAN_DIRECT_V1")
        .unwrap();
    model.record_human_input();
    assert_eq!(model.human_input_snapshot().seq, seq_before_human + 1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ClientFrame::Input(b"HUMAN_DIRECT_V1".to_vec())
    );

    // Ordinary delivery sends ClientFrame::Input when coherent and watermark matches.
    model
        .write_automated_delivery(b"DELIVERY_V1_OK", 0)
        .await
        .expect("ordinary delivery must succeed on coherent v1 host");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ClientFrame::Input(b"DELIVERY_V1_OK".to_vec())
    );

    // Ordinary delivery fails closed with HumanInputInterrupted when expected_mux_viewer_seq mismatches.
    let err = model
        .write_automated_delivery(b"STALE_SEQ_V1", 99)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            PtyError::HumanInputInterrupted {
                expected: 99,
                actual: 0
            }
        ),
        "expected HumanInputInterrupted(99, 0), got {err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), frame_rx.recv())
            .await
            .is_err(),
        "mismatched watermark on v1 must send ZERO frames"
    );

    // Strict host-fenced write STILL fails closed on v1 with ZERO frames sent.
    let err = model
        .write_automated_fenced(b"STRICT_ON_V1", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PtyError::FencedWriteRejected(_)),
        "expected FencedWriteRejected for strict write_automated_fenced on v1, got {err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), frame_rx.recv())
            .await
            .is_err(),
        "strict write_automated_fenced on v1 must send ZERO frames"
    );

    // Ordinary delivery fails closed with FencedWriteRejected if stream becomes incoherent.
    let _ = gap_tx.send(());
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            !harness.is_coherent() && !model.input_screen_available()
        })
        .await,
        "seq discontinuity must mark v1 stream incoherent"
    );
    let err = model
        .write_automated_delivery(b"INCOHERENT_V1", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PtyError::FencedWriteRejected(_)),
        "incoherent v1 stream must fail closed with FencedWriteRejected, got {err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), frame_rx.recv())
            .await
            .is_err(),
        "incoherent v1 delivery must send ZERO frames"
    );

    // Ordinary delivery still fails closed once detached while incoherent.
    harness.detach();
    let err = harness
        .write_automated_delivery(b"CLOSED_V1", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PtyError::Closed | PtyError::FencedWriteRejected(_)),
        "detached incoherent v1 harness must fail closed, got {err:?}"
    );

    let _ = done_tx.send(());
    let _ = server.await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_host_rejects_fenced_delivery_without_legacy_fallback_and_new_host_uses_current_protocol(
) {
    let tmp = TempMuxDir::new("option-a-v2-host");
    let sid = "s_option_a_v2_host";
    let token = "tok-opt-a-v2";
    let manifest = sample_manifest(&tmp, sid, token, std::process::id(), 4703);
    write_manifest(&tmp.path, &manifest).unwrap();

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (frame_tx, mut frame_rx) = mpsc::channel::<ClientFrame>(16);
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();

    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(stream);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid.into(),
                protocol_version: PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4703),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: b"\x1b[2J\x1b[HV2_READY".to_vec(),
            },
        )
        .await
        .unwrap();
        tokio::select! {
            _ = async {
                while let Ok(frame) = read_client_frame(&mut r).await {
                    let reply = match &frame {
                        ClientFrame::FencedInput { request_id, data, .. } => {
                            if data == b"V2_OK" {
                                Some(HostFrame::FencedInputResult {
                                    request_id: *request_id,
                                    applied: true,
                                    viewer_input_seq: 0,
                                    viewer_key_seq: 0,
                                })
                            } else {
                                Some(HostFrame::FencedInputResult {
                                    request_id: *request_id,
                                    applied: false,
                                    viewer_input_seq: 3,
                                    viewer_key_seq: 3,
                                })
                            }
                        }
                        _ => None,
                    };
                    let _ = frame_tx.send(frame).await;
                    if let Some(reply) = reply {
                        let _ = write_host_frame(&mut w, &reply).await;
                    }
                }
            } => {}
            _ = done_rx => {}
        }
    });

    let harness = MuxHarness::adopt(&tmp.path, sid).await.unwrap();
    assert!(harness.supports_fenced_input());
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            model.input_screen_available() && model.contents().contains("V2_READY")
        })
        .await,
        "v2 mock host must become coherent"
    );

    // Positive v2 FencedInputResult { applied: true } succeeds and sends FencedInput (never Input).
    model
        .write_automated_delivery(b"V2_OK", 0)
        .await
        .expect("v2 applied=true delivery must succeed");
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            ClientFrame::FencedInput {
                expected_viewer_seq: 0,
                ref data,
                ..
            } if data == b"V2_OK"
        ),
        "v2 write_automated_delivery must send ClientFrame::FencedInput"
    );

    // Rejected v2 FencedInputResult { applied: false, viewer_input_seq: 3, viewer_key_seq: 3 }
    // returns HumanInputInterrupted(0, 3) and NEVER falls back to ClientFrame::Input!
    let err = model
        .write_automated_delivery(b"V2_REJECTED", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            PtyError::HumanInputInterrupted {
                expected: 0,
                actual: 3
            }
        ),
        "expected HumanInputInterrupted(0, 3), got {err:?}"
    );
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), frame_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            ClientFrame::FencedInput {
                expected_viewer_seq: 0,
                ref data,
                ..
            } if data == b"V2_REJECTED"
        ),
        "rejected v2 delivery must send only ClientFrame::FencedInput"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), frame_rx.recv())
            .await
            .is_err(),
        "rejected v2 delivery must send ZERO legacy ClientFrame::Input fallback frames"
    );
    assert_eq!(model.human_input_snapshot().mux_viewer_seq, 3);

    let _ = done_tx.send(());
    harness.detach();
    let _ = server.await;

    // Spawning a real new MuxHarness upgrades cleanly to protocol v2 (supports_fenced_input == true).
    let tmp_new = TempMuxDir::new("option-a-new-v2");
    let sid_new = format!("s_option_a_new_v2_{}", std::process::id());
    let sock_new = mux_socket_path(&tmp_new.path, &sid_new);
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &sid_new,
        tmp_new.path.as_path(),
        &sock_new,
        "tok-new-v2",
        "/bin/sh",
    );
    cfg.args = vec!["-c".into(), "stty -echo; exec cat".into()];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp_new.path.clone());
    let new_harness = MuxHarness::spawn_in_process(cfg)
        .await
        .expect("spawn real new mux host");
    assert_eq!(new_harness.manifest().protocol_version, PROTOCOL_VERSION);
    assert!(new_harness.supports_fenced_input());
    new_harness.kill().unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || !new_harness.is_alive()).await,
        "killed mux host must report !is_alive()"
    );
    let err = new_harness
        .write_automated_delivery(b"AFTER_KILL", 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PtyError::Closed),
        "killed mux harness must return Closed, got {err:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn screen_model_closes_viewer_output_when_mux_host_exits() {
    let tmp = TempMuxDir::new("screen-model-exit-closes-viewer");
    let sid = format!("s_exit_viewer_{}", std::process::id());
    let sock = mux_socket_path(&tmp.path, &sid);
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &sid,
        tmp.path.as_path(),
        &sock,
        "tok-exit-viewer",
        "/bin/sh",
    );
    cfg.args = vec!["-c".into(), "IFS= read -r _; printf bye; exit 0".into()];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp.path.clone());

    let harness = MuxHarness::spawn_in_process(cfg)
        .await
        .expect("spawn mux host");
    let model = ScreenModelBackend::wrap(Arc::new(harness.clone()));
    assert!(
        wait_until_async(Duration::from_secs(3), || model.input_screen_available()).await,
        "screen model must become initially coherent"
    );

    let (mut attached, _snapshot) = model
        .attach_with_snapshot()
        .expect("attach_with_snapshot before exit");
    attached
        .writer
        .write_bytes(b"\n")
        .expect("trigger child exit");

    let mut seen = Vec::new();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match attached.reader.recv().await {
                Ok(bytes) => seen.extend_from_slice(&bytes),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return true,
            }
        }
    })
    .await
    .unwrap_or(false);

    assert!(
        closed,
        "ScreenModelBackend viewer_output must close within 2s after mux-host exits"
    );
    assert!(
        String::from_utf8_lossy(&seen).contains("bye"),
        "expected 'bye' before Closed, got {:?}",
        String::from_utf8_lossy(&seen)
    );
    assert!(
        model.attach_with_snapshot().is_err(),
        "subsequent attach_with_snapshot() after exit must return Err"
    );
    assert!(
        matches!(
            model.attach().reader.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Closed)
        ),
        "subsequent attach() after exit must return an already-closed receiver"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mux_harness_records_child_exit_code_on_exit_event() {
    // 1. Real child exiting with non-zero status via in-process mux host.
    let tmp_real = TempMuxDir::new("exit-code-real");
    let sid_real = format!("s_exit_code_real_{}", std::process::id());
    let sock_real = mux_socket_path(&tmp_real.path, &sid_real);
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &sid_real,
        tmp_real.path.as_path(),
        &sock_real,
        "tok-exit-code-real",
        "/bin/sh",
    );
    cfg.args = vec!["-c".into(), "IFS= read -r _; exit 42".into()];
    cfg.cols = 80;
    cfg.rows = 24;
    cfg.cwd = Some(tmp_real.path.clone());

    let harness = MuxHarness::spawn_in_process(cfg)
        .await
        .expect("spawn mux host");
    assert_eq!(harness.last_exit_code(), None);
    harness.attach().writer.write_bytes(b"\n").unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            !harness.is_alive() && harness.last_exit_code().is_some()
        })
        .await,
        "mux harness must observe exit event and record exit_code"
    );
    assert_eq!(harness.last_exit_code(), Some(Some(42)));

    // 2. Mock host emitting Exit { exit_code: None } (e.g., signal termination).
    let tmp_sig = TempMuxDir::new("exit-code-signal");
    let sid_sig = "s_exit_code_signal";
    let token = "tok-exit-sig";
    let manifest = sample_manifest(&tmp_sig, sid_sig, token, std::process::id(), 4801);
    write_manifest(&tmp_sig.path, &manifest).unwrap();
    let mut listener = MuxListener::bind(&manifest.socket_path).unwrap();
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let (mut r, mut w) = tokio::io::split(stream);
        let _ = read_client_frame(&mut r).await.unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Hello {
                session_id: sid_sig.into(),
                protocol_version: nexus_mux::PROTOCOL_VERSION,
                cols: 80,
                rows: 24,
                child_pid: Some(4801),
                child_alive: true,
            },
        )
        .await
        .unwrap();
        write_host_frame(
            &mut w,
            &HostFrame::Snapshot {
                seq: 1,
                viewer_input_seq: 0,
                viewer_key_seq: 0,
                cols: 80,
                rows: 24,
                bytes: Vec::new(),
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        write_host_frame(&mut w, &HostFrame::Exit { exit_code: None })
            .await
            .unwrap();
    });

    let sig_harness = MuxHarness::adopt(&tmp_sig.path, sid_sig).await.unwrap();
    assert!(
        wait_until_async(Duration::from_secs(3), || {
            !sig_harness.is_alive() && sig_harness.last_exit_code().is_some()
        })
        .await,
        "signal exit event must be recorded as Some(None)"
    );
    assert_eq!(sig_harness.last_exit_code(), Some(None));
    let _ = server.await;
}

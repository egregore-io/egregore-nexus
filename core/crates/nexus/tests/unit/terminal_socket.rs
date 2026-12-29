use super::*;
use nexus_pty::{PtySession, ScreenModelBackend};
use portable_pty::{CommandBuilder, PtySize};
use std::time::Duration;
use tokio::net::UnixStream;

async fn connect_and_drain_initial(
    endpoint: &TerminalSocketEndpoint,
    session: &SessionId,
) -> UnixStream {
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth(endpoint.token.clone()))
        .await
        .unwrap();
    let hello = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for Hello")
        .unwrap();
    assert_eq!(
        hello,
        TerminalFrame::Hello {
            session_id: session.0.clone()
        }
    );
    // Drain initial snapshot Resize + Output.
    let first = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for initial Resize")
        .unwrap();
    assert!(matches!(
        first,
        TerminalFrame::Resize { cols: 80, rows: 24 }
    ));
    let second = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for initial Output")
        .unwrap();
    assert!(matches!(second, TerminalFrame::Output(_)));
    stream
}

async fn expect_resize_frame(stream: &mut UnixStream, expected_cols: u16, expected_rows: u16) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_terminal_frame(stream).await.unwrap() {
                TerminalFrame::Resize { cols, rows }
                    if cols == expected_cols && rows == expected_rows =>
                {
                    return;
                }
                TerminalFrame::Output(_) => continue,
                other => panic!("expected Resize({expected_cols}, {expected_rows}), got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for Resize frame");
}

#[tokio::test]
async fn multi_client_resize_broadcasts_and_same_size_reclaim_echoes() {
    let dir = std::env::temp_dir().join(format!("nexus-t548-socket-test-{}", std::process::id()));
    let dir_str = dir.to_string_lossy().to_string();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_str.as_str()),
    )]);

    let pty = PtySession::spawn(
        CommandBuilder::new("cat"),
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .unwrap();
    let backend = ScreenModelBackend::wrap(Arc::new(pty.clone()));
    let registry = TerminalSocketRegistry::default();
    let session = SessionId("s_t548_multi_resize".to_string());
    let endpoint = registry.bind(session.clone(), backend.clone()).unwrap();

    let mut client_a = connect_and_drain_initial(&endpoint, &session).await;
    let mut client_b = connect_and_drain_initial(&endpoint, &session).await;

    // Client A resizes to 120x40 -> both A and B receive Resize(120, 40).
    write_terminal_frame(
        &mut client_a,
        TerminalFrame::Resize {
            cols: 120,
            rows: 40,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_a, 120, 40).await;
    expect_resize_frame(&mut client_b, 120, 40).await;
    assert_eq!(backend.current_size(), Some((120, 40)));

    // Client B resizes to 118x39 -> backend updates and A receives Resize(118, 39).
    write_terminal_frame(
        &mut client_b,
        TerminalFrame::Resize {
            cols: 118,
            rows: 39,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_b, 118, 39).await;
    expect_resize_frame(&mut client_a, 118, 39).await;
    assert_eq!(backend.current_size(), Some((118, 39)));

    // Same-size reclaim: Client B sends Resize(118, 39) again -> echo still broadcasts!
    write_terminal_frame(
        &mut client_b,
        TerminalFrame::Resize {
            cols: 118,
            rows: 39,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_b, 118, 39).await;
    expect_resize_frame(&mut client_a, 118, 39).await;
    assert_eq!(backend.current_size(), Some((118, 39)));

    registry.unbind(&session);
    let _ = pty.kill();
    let _ = std::fs::remove_dir_all(&dir);
}

struct Writer;

impl nexus_pty::TerminalWriter for Writer {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct Rawbackend {
    output: broadcast::Sender<Vec<u8>>,
}

impl Rawbackend {
    fn new() -> Arc<Self> {
        let (output, _) = broadcast::channel(64);
        Arc::new(Self { output })
    }

    fn emit(&self, bytes: &[u8]) {
        self.output.send(bytes.to_vec()).unwrap();
    }
}

impl TerminalBackend for Rawbackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: Arc::new(Writer),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

struct Atomicbackend {
    raw: Arc<Rawbackend>,
    state: Mutex<Vec<u8>>,
}

impl Atomicbackend {
    fn publish_locked(&self, state: &mut Vec<u8>, bytes: &[u8]) {
        state.extend_from_slice(bytes);
        self.raw.emit(bytes);
    }
}

impl TerminalBackend for Atomicbackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        let attachment = self.raw.attach();
        // Reproduce the OLD attach-then-snapshot race deterministically: these bytes enter
        // both the subscribed stream and the subsequently captured snapshot.
        self.publish_locked(&mut self.state.lock().unwrap(), b"raced-once\r\n");
        attachment
    }

    fn attach_with_snapshot(
        &self,
    ) -> Result<
        (
            nexus_pty::TerminalAttachment,
            Option<nexus_pty::TerminalSnapshot>,
        ),
        String,
    > {
        let mut state = self.state.lock().unwrap();
        let attachment = self.raw.attach();
        let seed = nexus_pty::TerminalSnapshot {
            cols: 80,
            rows: 24,
            bytes: state.clone(),
        };
        // Output produced AFTER this seed is already queued on the returned reader. It must
        // be preserved, rather than discarded by a post-snapshot receiver drain.
        self.publish_locked(&mut state, b"raced-once\r\n");
        Ok((attachment, Some(seed)))
    }

    fn snapshot(&self) -> Option<nexus_pty::TerminalSnapshot> {
        Some(nexus_pty::TerminalSnapshot {
            cols: 80,
            rows: 24,
            bytes: self.state.lock().unwrap().clone(),
        })
    }

    fn requires_initial_snapshot(&self) -> bool {
        true
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

struct Handle {
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    _binding_tx: watch::Sender<bool>,
}

async fn client_case(backend: Arc<dyn TerminalBackend>) -> (UnixStream, Handle) {
    let (mut client, server) = UnixStream::pair().unwrap();
    let (binding_tx, binding_active) = watch::channel(true);
    let task = tokio::spawn(handle_terminal_client(
        server,
        SessionId("s_t944".into()),
        "fixture-token".into(),
        backend,
        Arc::new(HoldCtrlCGuard),
        binding_active,
    ));
    write_terminal_frame(&mut client, TerminalFrame::Auth("fixture-token".into()))
        .await
        .unwrap();
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Hello {
            session_id: "s_t944".into()
        }
    );
    (
        client,
        Handle {
            task,
            _binding_tx: binding_tx,
        },
    )
}

async fn frame_case(client: &mut UnixStream) -> TerminalFrame {
    tokio::time::timeout(Duration::from_secs(2), read_terminal_frame(client))
        .await
        .expect("T944 terminal frame must arrive without an output gap")
        .unwrap()
}

async fn close_case(client: UnixStream, handle: Handle) {
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), handle.task)
        .await
        .expect("disconnected terminal task must exit")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn atomic_seed_does_not_duplicate_or_discard_racing_bytes() {
    let backend = Arc::new(Atomicbackend {
        raw: Rawbackend::new(),
        state: Mutex::new(b"seed\r\n".to_vec()),
    });
    let (mut client, handle) = client_case(backend.clone()).await;
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Resize { cols: 80, rows: 24 }
    );
    let mut observed = Vec::new();
    for _ in 0..2 {
        let TerminalFrame::Output(bytes) = frame_case(&mut client).await else {
            panic!("snapshot and its live suffix must be output");
        };
        observed.extend(bytes);
    }
    backend.publish_locked(&mut backend.state.lock().unwrap(), b"after-boundary\r\n");
    let TerminalFrame::Output(bytes) = frame_case(&mut client).await else {
        panic!("later output must retain the same live reader");
    };
    observed.extend(bytes);
    close_case(client, handle).await;
    assert_eq!(
        observed, b"seed\r\nraced-once\r\nafter-boundary\r\n",
        "one seed plus its exact live suffix must contain every byte exactly once"
    );
}

#[tokio::test]
async fn raw_backend_without_snapshot_keeps_its_live_stream() {
    let backend = Rawbackend::new();
    let (mut client, handle) = client_case(backend.clone()).await;
    // Hello precedes the backend attachment. Raw-only backends have no seed frame to fence
    // that cut, so wait on the actual subscription rather than racing the task scheduler.
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.output.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("raw terminal subscription was not installed");
    backend.emit(b"raw-live-only");
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Output(b"raw-live-only".to_vec())
    );
    close_case(client, handle).await;
}

struct Unsupportedsnapshotbackend(Arc<Rawbackend>);

impl TerminalBackend for Unsupportedsnapshotbackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        self.0.attach()
    }
    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
    fn snapshot(&self) -> Option<nexus_pty::TerminalSnapshot> {
        Some(nexus_pty::TerminalSnapshot {
            cols: 80,
            rows: 24,
            bytes: b"unfenced".to_vec(),
        })
    }
}

#[tokio::test]
async fn snapshot_backend_without_atomic_authority_is_refused() {
    let backend = Arc::new(Unsupportedsnapshotbackend(Rawbackend::new()));
    let (mut client, task) = client_case(backend).await;
    let frame = frame_case(&mut client).await;
    close_case(client, task).await;
    assert_eq!(
        frame,
        TerminalFrame::Error("terminal screen unavailable".into())
    );
}

struct Resumereader(Arc<nexus_pty::ReaderPauseGate>);
impl Drop for Resumereader {
    fn drop(&mut self) {
        self.0.resume();
    }
}

#[tokio::test]
async fn actual_screen_wrapper_preserves_output_received_before_its_reader_applies_it() {
    let inner = Rawbackend::new();
    let gate = Arc::new(nexus_pty::ReaderPauseGate::new());
    let _resume_on_failure = Resumereader(gate.clone());
    gate.pause();
    let screen = ScreenModelBackend::wrap_with_reader_gate_for_test(
        inner.clone(),
        nexus_pty::RepaintWitness::SettledFrame,
        gate.clone(),
    );
    tokio::time::timeout(Duration::from_secs(2), gate.wait_until_paused())
        .await
        .unwrap();
    inner.emit(b"pending-before-attach");
    let (mut client, task) = client_case(screen.clone()).await;
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Resize { cols: 80, rows: 24 }
    );
    let TerminalFrame::Output(seed) = frame_case(&mut client).await else {
        panic!("a real screen wrapper must provide a coherent seed");
    };
    assert!(!String::from_utf8_lossy(&seed).contains("pending-before-attach"));
    gate.resume();
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Output(b"pending-before-attach".to_vec()),
        "raw publication before attach is still a live suffix when the screen parser lagged"
    );
    inner.emit(b"-after-attach");
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Output(b"-after-attach".to_vec())
    );
    close_case(client, task).await;
}

struct Laggingbackend(Arc<Rawbackend>);

impl TerminalBackend for Laggingbackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        let attachment = self.0.attach();
        // Overflow before returning, so the socket's FIRST recv must report Lagged. Its
        // retained newest bytes deliberately look valid; they cannot repair the missing prefix.
        for _ in 0..8 {
            self.0.emit(b"untrusted-later-continuation");
        }
        attachment
    }

    fn attach_with_snapshot(
        &self,
    ) -> Result<
        (
            nexus_pty::TerminalAttachment,
            Option<nexus_pty::TerminalSnapshot>,
        ),
        String,
    > {
        Ok((self.attach(), self.snapshot()))
    }

    fn snapshot(&self) -> Option<nexus_pty::TerminalSnapshot> {
        Some(nexus_pty::TerminalSnapshot {
            cols: 80,
            rows: 24,
            bytes: b"coherent-seed".to_vec(),
        })
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn lagged_viewer_errors_and_closes_without_forwarding_a_raw_continuation() {
    let (output, _) = broadcast::channel(2);
    let backend = Arc::new(Laggingbackend(Arc::new(Rawbackend { output })));
    let (mut client, task) = client_case(backend).await;
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Resize { cols: 80, rows: 24 }
    );
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Output(b"coherent-seed".to_vec())
    );
    let lost = frame_case(&mut client).await;
    assert_eq!(
        lost,
        TerminalFrame::Error("terminal output lost; reconnect for a coherent screen".into()),
        "lag must refuse all later continuation bytes, never skip to the retained tail"
    );
    let end = tokio::time::timeout(Duration::from_secs(2), read_terminal_frame(&mut client))
        .await
        .expect("lagged viewer must close its output half");
    assert!(
        end.is_err(),
        "no raw continuation may follow the terminal error"
    );
    close_case(client, task).await;
}

#[tokio::test]
async fn handle_terminal_client_closes_socket_when_screen_model_exits() {
    let pty = PtySession::spawn(
        {
            let mut cmd = CommandBuilder::new("/bin/sh");
            cmd.args(["-c", "printf ready; IFS= read -r _; printf bye; exit 0"]);
            cmd
        },
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .unwrap();
    let backend = ScreenModelBackend::wrap(Arc::new(pty.clone()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !backend.contents().contains("ready") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("screen model never saw ready output");

    let (mut client, handle) = client_case(backend.clone()).await;
    assert_eq!(
        frame_case(&mut client).await,
        TerminalFrame::Resize { cols: 80, rows: 24 }
    );
    let TerminalFrame::Output(seed) = frame_case(&mut client).await else {
        panic!("expected initial snapshot output");
    };
    assert!(String::from_utf8_lossy(&seed).contains("ready"));

    write_terminal_frame(&mut client, TerminalFrame::Input(b"go\n".to_vec()))
        .await
        .unwrap();

    let mut seen = Vec::new();
    let eof = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_terminal_frame(&mut client).await {
                Ok(TerminalFrame::Output(bytes)) => seen.extend_from_slice(&bytes),
                Ok(_) => {}
                Err(err) => return err,
            }
        }
    })
    .await
    .expect("terminal socket did not close after screen model exit");
    assert!(
        matches!(
            eof.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
        ),
        "expected clean socket EOF, got {eof:?}"
    );
    assert!(
        String::from_utf8_lossy(&seen).contains("bye"),
        "final output before exit must flush to client: {:?}",
        String::from_utf8_lossy(&seen)
    );
    tokio::time::timeout(Duration::from_secs(2), handle.task)
        .await
        .expect("handle_terminal_client task must exit")
        .unwrap()
        .unwrap();
    let _ = pty.kill();
}

#[tokio::test]
async fn unbind_terminates_connected_terminal_client() {
    let dir = std::env::temp_dir().join(format!("nexus-t1007-unbind-test-{}", std::process::id()));
    let dir_str = dir.to_string_lossy().to_string();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_str.as_str()),
    )]);

    let pty = PtySession::spawn(
        {
            let mut cmd = CommandBuilder::new("/bin/sh");
            cmd.args(["-c", "sleep 30"]);
            cmd
        },
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .unwrap();
    let backend = ScreenModelBackend::wrap(Arc::new(pty.clone()));
    let registry = TerminalSocketRegistry::default();
    let session = SessionId("s_t1007_unbind".to_string());
    let endpoint = registry.bind(session.clone(), backend.clone()).unwrap();

    let mut client = connect_and_drain_initial(&endpoint, &session).await;

    // Unbind while client is connected and idle (no 0x03 sent): socket must close immediately.
    registry.unbind(&session);

    let eof = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match read_terminal_frame(&mut client).await {
                Ok(_) => {}
                Err(err) => return err,
            }
        }
    })
    .await
    .expect("unbind must terminate connected terminal client within 2s");
    assert!(matches!(
        eof.kind(),
        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
    ));

    let _ = pty.kill();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forward_attached_input_swallows_ctrl_c_when_binding_is_retired() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RecordingWriter(Arc<Mutex<Vec<Vec<u8>>>>);
    impl nexus_pty::TerminalWriter for RecordingWriter {
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().push(bytes.to_vec());
            Ok(())
        }
    }

    struct RetiredBackend {
        output: broadcast::Sender<Vec<u8>>,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
    }
    impl TerminalBackend for RetiredBackend {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: Arc::new(RecordingWriter(self.writes.clone())),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
    }

    struct NeverCalledCtrlCGuard(AtomicUsize);
    #[async_trait::async_trait]
    impl CtrlCInterruptGuard for NeverCalledCtrlCGuard {
        async fn handle_ctrl_c(&self, _session: &SessionId) -> CtrlCOutcome {
            self.0.fetch_add(1, Ordering::SeqCst);
            CtrlCOutcome::Interrupted
        }
    }

    let (output, _keepalive) = broadcast::channel(8);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let backend: Arc<dyn TerminalBackend> = Arc::new(RetiredBackend {
        output,
        writes: writes.clone(),
    });
    let writer = backend.attach().writer;
    let guard_impl = Arc::new(NeverCalledCtrlCGuard(AtomicUsize::new(0)));
    let ctrl_c_guard: Arc<dyn CtrlCInterruptGuard> = guard_impl.clone();
    let (_binding_tx, binding_active) = watch::channel(false);
    let (notice_tx, mut notice_rx) = mpsc::channel(8);
    let session = SessionId("s_t1007_retired_forward".into());

    forward_attached_input(
        b"ab\x03cd".to_vec(),
        &session,
        &backend,
        &writer,
        &ctrl_c_guard,
        &binding_active,
        &notice_tx,
        Duration::from_secs(1),
    )
    .await;

    assert_eq!(
        guard_impl.0.load(Ordering::SeqCst),
        0,
        "retired binding must swallow 0x03 without invoking CtrlCInterruptGuard"
    );
    let notice = notice_rx
        .try_recv()
        .expect("expected retired-binding held OSC notice");
    let notice_text = String::from_utf8_lossy(&notice);
    assert!(
        notice_text.contains("terminal binding retired (swallowed)"),
        "unexpected notice: {notice_text}"
    );
    let written = writes.lock().unwrap().clone();
    assert!(
        !written.iter().flatten().any(|&b| b == 0x03),
        "raw 0x03 must never reach PTY writer: {written:?}"
    );
    assert_eq!(written, vec![b"ab".to_vec(), b"cd".to_vec()]);
}

#[cfg(unix)]
#[tokio::test]
async fn auth_handshake_unblocks_when_binding_retires() {
    use tokio::net::UnixStream;

    struct IdleWriter;
    impl nexus_pty::TerminalWriter for IdleWriter {
        fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }
    struct IdleBackend(broadcast::Sender<Vec<u8>>);
    impl TerminalBackend for IdleBackend {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.0.subscribe(),
                writer: Arc::new(IdleWriter),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
    }

    let (tx, _keepalive) = broadcast::channel(8);
    let backend: Arc<dyn TerminalBackend> = Arc::new(IdleBackend(tx));
    let registry = TerminalSocketRegistry::default();
    let session = SessionId("s_t1067_auth_retire".into());
    let endpoint = registry.bind(session.clone(), backend).unwrap();

    // Connect without sending Auth, then retire the binding (simulating daemon restart/unbind).
    let mut client = UnixStream::connect(&endpoint.path).await.unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    registry.unbind(&session);

    let res = tokio::time::timeout(Duration::from_secs(2), read_terminal_frame(&mut client))
        .await
        .expect("retiring binding must terminate pending auth handshake within 2s");
    match res {
        Ok(TerminalFrame::Error(msg)) => assert!(msg.contains("closed"), "unexpected error: {msg}"),
        Err(err) => assert!(matches!(
            err.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
        )),
        other => panic!("unexpected frame on retired auth handshake: {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn manifest_is_written_atomically_with_0600_and_no_leftover_tmp() {
    use std::os::unix::fs::PermissionsExt as _;

    struct NoopWriter;
    impl nexus_pty::TerminalWriter for NoopWriter {
        fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }
    struct NoopBackend(broadcast::Sender<Vec<u8>>);
    impl TerminalBackend for NoopBackend {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.0.subscribe(),
                writer: Arc::new(NoopWriter),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
    }

    let dir = std::env::temp_dir().join(format!("nexus-t1067-manifest-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let _guard = manifest_env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let prev = std::env::var_os("NEXUS_TERMINAL_MANIFEST_DIR");
    std::env::set_var("NEXUS_TERMINAL_MANIFEST_DIR", &dir);

    let (tx, _keepalive) = broadcast::channel(8);
    let backend: Arc<dyn TerminalBackend> = Arc::new(NoopBackend(tx));
    let registry = TerminalSocketRegistry::default();
    let session = SessionId("s_t1067_atomic_manifest".into());
    let endpoint = registry.bind(session.clone(), backend).unwrap();

    let manifest_path = dir.join("s_t1067_atomic_manifest.json");
    assert!(manifest_path.exists());
    let mode = std::fs::metadata(&manifest_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);
    let parsed = read_terminal_endpoint_manifest(&session).expect("manifest readable");
    assert_eq!(parsed.token, endpoint.token);
    let entries: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["s_t1067_atomic_manifest.json"]);

    registry.unbind(&session);
    match prev {
        Some(v) => std::env::set_var("NEXUS_TERMINAL_MANIFEST_DIR", v),
        None => std::env::remove_var("NEXUS_TERMINAL_MANIFEST_DIR"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

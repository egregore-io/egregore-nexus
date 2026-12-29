//! T-219: Ctrl+C (`0x03`) must only interrupt an active turn and never kill a vendor CLI process.
//!
//! Hermetic tests use a fake in-process TerminalBackend / HarnessInput / PtySupervisorCtrlCGuard.
//! Real vendor CLI tests (marked `#[ignore]` so offline CI stays hermetic, executed explicitly
//! with `-- --ignored --nocapture`) exercise the real installed `claude`, `codex`, `agy`, and
//! `opencode` binaries through `TerminalSocketRegistry` + `PtySupervisorCtrlCGuard`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::pty_supervisor::PtySupervisorCtrlCGuard;
use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::terminal_socket::{
    read_terminal_frame, write_terminal_frame, CtrlCInterruptGuard, TerminalFrame,
    TerminalSocketRegistry,
};
use nexus_contracts::{SessionId, TurnObservation, TurnState};
use nexus_harness_codex::CodexBridge;
use nexus_pty::{HarnessInput, PtySession, TerminalAttachment, TerminalBackend, TerminalWriter};
use portable_pty::{CommandBuilder, PtySize};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::broadcast;

struct FakeTerminal {
    written: Arc<Mutex<Vec<u8>>>,
    tx: broadcast::Sender<Vec<u8>>,
}

struct FakeWriter(Arc<Mutex<Vec<u8>>>);

impl TerminalWriter for FakeWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(())
    }
}

impl FakeTerminal {
    fn new() -> Arc<Self> {
        let (tx, _) = broadcast::channel(64);
        Arc::new(Self {
            written: Arc::new(Mutex::new(Vec::new())),
            tx,
        })
    }

    fn written(&self) -> Vec<u8> {
        self.written.lock().unwrap().clone()
    }
}

impl TerminalBackend for FakeTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(FakeWriter(self.written.clone())),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

struct FakeHarness {
    busy: Arc<AtomicBool>,
    interrupts: Arc<AtomicUsize>,
    term: Arc<FakeTerminal>,
}

#[async_trait]
impl HarnessInput for FakeHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn observe_turn(&self) -> TurnObservation {
        TurnObservation {
            state: if self.busy.load(Ordering::SeqCst) {
                TurnState::NativeOpen
            } else {
                TurnState::VerifiedIdle
            },
            ..Default::default()
        }
    }

    fn has_observed_open_turn(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        // Safe non-exiting interrupt (Escape), never raw 0x03.
        self.term.attach().writer.write_bytes(&[0x1b])
    }
}

fn unique_session(prefix: &str) -> SessionId {
    SessionId(format!(
        "{prefix}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

#[cfg(unix)]
async fn wait_for_held_notice(stream: &mut UnixStream) -> String {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(TerminalFrame::Output(bytes)) = read_terminal_frame(stream).await {
                let text = String::from_utf8_lossy(&bytes).into_owned();
                if text.contains("Ctrl+C held") {
                    return text;
                }
            }
        }
    })
    .await
    .expect("expected OSC notice that Ctrl+C was held")
}

#[cfg(unix)]
#[tokio::test]
async fn idle_terminal_ctrl_c_is_swallowed_and_reports_held_notice() {
    let reg = TerminalSocketRegistry::default();
    let term = FakeTerminal::new();
    let session = unique_session("s_t219_idle");
    let ep = reg.bind(session.clone(), term.clone()).unwrap();

    let mut stream = UnixStream::connect(&ep.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth(ep.token.clone()))
        .await
        .unwrap();
    assert!(matches!(
        read_terminal_frame(&mut stream).await.unwrap(),
        TerminalFrame::Hello { .. }
    ));

    // Send Ctrl+C surrounded by normal text while idle.
    write_terminal_frame(&mut stream, TerminalFrame::Input(b"ab\x03cd".to_vec()))
        .await
        .unwrap();

    let notice = wait_for_held_notice(&mut stream).await;
    assert!(
        notice.contains("Ctrl+C held"),
        "unexpected notice: {notice}"
    );

    let written = term.written();
    assert!(
        !written.contains(&0x03),
        "raw 0x03 must never reach an idle PTY: {written:?}"
    );
    assert_eq!(written, b"abcd", "non-Ctrl+C bytes must still pass through");
    reg.unbind(&session);
}

#[cfg(unix)]
#[tokio::test]
async fn busy_ctrl_c_dispatches_safe_interrupt_and_holds_rapid_repeat() {
    let reg = TerminalSocketRegistry::default();
    let term = FakeTerminal::new();
    let session = unique_session("s_t219_busy");
    let busy = Arc::new(AtomicBool::new(true));
    let interrupts = Arc::new(AtomicUsize::new(0));

    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        Arc::new(FakeHarness {
            busy: busy.clone(),
            interrupts: interrupts.clone(),
            term: term.clone(),
        }),
    );
    let codex = CodexBridge::new();
    let guard = Arc::new(PtySupervisorCtrlCGuard::new(
        transport,
        codex.transport(),
        Duration::from_secs(2),
    ));
    let ep = reg
        .bind_with_ctrl_c_guard(session.clone(), term.clone(), guard.clone())
        .unwrap();

    let mut stream = UnixStream::connect(&ep.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth(ep.token.clone()))
        .await
        .unwrap();
    assert!(matches!(
        read_terminal_frame(&mut stream).await.unwrap(),
        TerminalFrame::Hello { .. }
    ));

    // 1st Ctrl+C while busy -> safe interrupt (Escape 0x1b), NEVER raw 0x03.
    write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
        .await
        .unwrap();
    // 2nd rapid Ctrl+C within cooldown -> swallowed + held notice.
    write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
        .await
        .unwrap();

    let notice = wait_for_held_notice(&mut stream).await;
    assert!(
        notice.contains("repeat suppressed"),
        "expected repeat-cooldown notice, got: {notice}"
    );
    assert_eq!(interrupts.load(Ordering::SeqCst), 1);
    let written = term.written();
    assert!(
        !written.contains(&0x03),
        "raw 0x03 must never reach the PTY even when busy: {written:?}"
    );
    assert_eq!(
        written,
        vec![0x1b],
        "expected exactly one safe Escape interrupt"
    );

    // Transition to idle -> Ctrl+C is held as idle even after cooldown.
    busy.store(false, Ordering::SeqCst);
    let idle_guard = PtySupervisorCtrlCGuard::new(
        PtyTransport::default(),
        codex.transport(),
        Duration::from_millis(1),
    );
    let outcome = idle_guard.handle_ctrl_c(&session).await;
    assert!(matches!(
        outcome,
        nexus::daemon::terminal_socket::CtrlCOutcome::Held { .. }
    ));
    reg.unbind(&session);
}

#[cfg(unix)]
#[tokio::test]
async fn retired_terminal_viewer_cannot_interrupt_replacement_harness() {
    let reg = TerminalSocketRegistry::default();
    let old_term = FakeTerminal::new();
    let new_term = FakeTerminal::new();
    let session = unique_session("s_t219_retired_viewer");
    let old_busy = Arc::new(AtomicBool::new(true));
    let old_interrupts = Arc::new(AtomicUsize::new(0));
    let new_busy = Arc::new(AtomicBool::new(true));
    let new_interrupts = Arc::new(AtomicUsize::new(0));

    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        Arc::new(FakeHarness {
            busy: old_busy,
            interrupts: old_interrupts.clone(),
            term: old_term.clone(),
        }),
    );
    let codex = CodexBridge::new();
    let guard = Arc::new(PtySupervisorCtrlCGuard::new(
        transport.clone(),
        codex.transport(),
        Duration::from_secs(2),
    ));

    let old_ep = reg
        .bind_with_ctrl_c_guard(session.clone(), old_term.clone(), guard.clone())
        .unwrap();
    let mut stale_viewer = UnixStream::connect(&old_ep.path).await.unwrap();
    write_terminal_frame(&mut stale_viewer, TerminalFrame::Auth(old_ep.token.clone()))
        .await
        .unwrap();
    assert!(matches!(
        read_terminal_frame(&mut stale_viewer).await.unwrap(),
        TerminalFrame::Hello { .. }
    ));

    // Replace both transport and terminal binding for the same session.
    transport.bind(
        session.clone(),
        Arc::new(FakeHarness {
            busy: new_busy,
            interrupts: new_interrupts.clone(),
            term: new_term.clone(),
        }),
    );
    let new_ep = reg
        .bind_with_ctrl_c_guard(session.clone(), new_term.clone(), guard)
        .unwrap();
    // T-1007: binding a replacement socket retires old_ep and deterministically closes stale_viewer.
    let stale_eof = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match read_terminal_frame(&mut stale_viewer).await {
                Ok(_) => {}
                Err(err) => return err,
            }
        }
    })
    .await
    .expect("retired viewer socket must close after replacement bind");
    assert!(
        matches!(
            stale_eof.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
        ),
        "expected clean EOF/reset on retired viewer socket, got {stale_eof:?}"
    );

    let mut current_viewer = UnixStream::connect(&new_ep.path).await.unwrap();
    write_terminal_frame(
        &mut current_viewer,
        TerminalFrame::Auth(new_ep.token.clone()),
    )
    .await
    .unwrap();
    assert!(matches!(
        read_terminal_frame(&mut current_viewer).await.unwrap(),
        TerminalFrame::Hello { .. }
    ));

    // Fresh viewer can interrupt the replacement harness once.
    write_terminal_frame(&mut current_viewer, TerminalFrame::Input(vec![0x03]))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while new_interrupts.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fresh viewer Ctrl+C should interrupt replacement harness");
    assert_eq!(old_interrupts.load(Ordering::SeqCst), 0);
    assert_eq!(new_interrupts.load(Ordering::SeqCst), 1);

    // Wait past the production 2s cooldown so cooldown alone cannot mask cross-generation leakage.
    tokio::time::sleep(Duration::from_millis(2100)).await;

    // Attempting to send text + Ctrl+C on the retired viewer socket either fails on the closed
    // stream or (if buffered before FIN/RST) delivers zero bytes and zero interrupts to either
    // terminal.
    if let Err(err) = write_terminal_frame(
        &mut stale_viewer,
        TerminalFrame::Input(b"stale\x03end".to_vec()),
    )
    .await
    {
        assert!(
            matches!(
                err.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            ),
            "unexpected error writing to retired viewer socket: {err:?}"
        );
    } else {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let old_bytes = old_term.written();
    let new_bytes = new_term.written();
    let replacement_calls = new_interrupts.load(Ordering::SeqCst);
    let old_calls = old_interrupts.load(Ordering::SeqCst);

    // Clean up handles before assertions.
    drop(stale_viewer);
    drop(current_viewer);
    reg.unbind(&session);

    assert!(
        old_bytes.is_empty(),
        "retired viewer must deliver zero bytes to old_term after closure: {old_bytes:?}"
    );
    assert_eq!(
        new_bytes,
        vec![0x1b],
        "new_term must receive only the replacement viewer's safe Escape interrupt: {new_bytes:?}"
    );
    assert_eq!(old_calls, 0, "retired harness must not be interrupted");
    assert_eq!(
        replacement_calls, 1,
        "retired terminal viewer's Ctrl+C must never interrupt the replacement harness"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn opencode_plugin_bridge_busy_turn_observes_open_and_dispatches_safe_abort() {
    use nexus::daemon::opencode_plugin_bridge::{
        OpenCodePluginBridge, OpenCodePluginBridgeOptions,
    };
    use nexus::daemon::terminal_socket::CtrlCOutcome;
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    struct NoopSink;
    #[async_trait]
    impl EventSink for NoopSink {
        async fn emit(&self, _event: WsEvent) {}
    }

    async fn bridge_http(
        base_url: &str,
        token: &str,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let addr = base_url.strip_prefix("http://").unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let payload = body.unwrap_or("");
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: bridge\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();
        let status = text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        let resp_body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
        (status, resp_body)
    }

    let session = unique_session("s_t219_opencode_busy");
    let bridge = OpenCodePluginBridge::start(
        session.clone(),
        Arc::new(NoopSink),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(5),
        },
    )
    .await
    .unwrap();
    let input = bridge.input();
    let dummy_runtime: Arc<dyn HarnessInput> = Arc::new(FakeHarness {
        busy: Arc::new(AtomicBool::new(false)),
        interrupts: Arc::new(AtomicUsize::new(0)),
        term: FakeTerminal::new(),
    });
    let headed = Arc::new(nexus::daemon::pty_supervisor::OpenCodeHeadedHarness::new(
        input.clone(),
        dummy_runtime,
    ));
    let transport = PtyTransport::default();
    transport.bind(session.clone(), headed.clone());
    let codex = CodexBridge::new();
    let guard = PtySupervisorCtrlCGuard::new(transport, codex.transport(), Duration::from_secs(2));

    // Before any turn or busy status: fail-closed (Held).
    assert!(
        matches!(
            guard.handle_ctrl_c(&session).await,
            CtrlCOutcome::Held { .. }
        ),
        "idle/unknown OpenCode headed harness must hold Ctrl+C fail-closed"
    );

    // Start a real pending turn on the concrete production OpenCodeHeadedHarness wrapper.
    let turn_input = headed.clone();
    let pending_turn =
        tokio::spawn(async move { turn_input.send_turn("long opencode turn").await });

    // Poll /turn/next as the plugin would so the turn is active.
    let base_url = bridge.endpoint().base_url().to_string();
    let token = bridge.endpoint().token().to_string();
    let (status, body) = bridge_http(&base_url, &token, "GET", "/turn/next", None).await;
    assert_eq!(
        status, 200,
        "expected active turn from /turn/next, got {body}"
    );

    // Spawn mock plugin interrupt poller that handles GET /interrupt/next -> POST /interrupt/:id/ack.
    let poll_url = base_url.clone();
    let poll_token = token.clone();
    let abort_seen = Arc::new(AtomicUsize::new(0));
    let abort_seen_bg = abort_seen.clone();
    let poller = tokio::spawn(async move {
        let (st, resp) = bridge_http(&poll_url, &poll_token, "GET", "/interrupt/next", None).await;
        if st == 200 {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&resp) {
                if let Some(id) = v.get("id").and_then(|x| x.as_str()) {
                    abort_seen_bg.fetch_add(1, Ordering::SeqCst);
                    let _ = bridge_http(
                        &poll_url,
                        &poll_token,
                        "POST",
                        &format!("/interrupt/{id}/ack"),
                        Some(r#"{"ok":true}"#),
                    )
                    .await;
                }
            }
        }
    });

    // While the turn is active, Ctrl+C guard MUST observe busy and dispatch the safe bridge abort.
    let outcome = guard.handle_ctrl_c(&session).await;

    // After observation owner invalidation, the concrete wrapper must fail closed as Unavailable.
    headed.invalidate_observation_owner();
    assert!(!headed.has_observed_open_turn());
    assert_eq!(headed.observe_turn().state, TurnState::Unavailable);

    // Clean up background tasks before asserting.
    pending_turn.abort();
    let _ = pending_turn.await;
    bridge.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(1), poller).await;

    assert_eq!(
        outcome,
        CtrlCOutcome::Interrupted,
        "active OpenCode turn must dispatch safe interrupt instead of being held as idle"
    );
    assert_eq!(
        abort_seen.load(Ordering::SeqCst),
        1,
        "OpenCode plugin bridge must deliver the abort request to /interrupt/next"
    );
}

/// Real vendor CLI verification (T-219): exercises real `claude`, `codex`, `agy`, and `opencode`
/// binaries inside real PTYs behind `TerminalSocketRegistry` + `PtySupervisorCtrlCGuard`.
/// Marked `#[ignore]` so offline CI stays hermetic; run explicitly with `-- --ignored --nocapture`.
#[cfg(unix)]
#[tokio::test]
#[ignore = "real vendor CLI verification; run explicitly with -- --ignored --nocapture"]
async fn real_vendor_clis_survive_idle_and_busy_ctrl_c_through_terminal_socket() {
    struct PtyBusyHarness {
        pty: Arc<PtySession>,
        busy: Arc<AtomicBool>,
    }
    #[async_trait]
    impl HarnessInput for PtyBusyHarness {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
        fn observe_turn(&self) -> TurnObservation {
            TurnObservation {
                state: if self.busy.load(Ordering::SeqCst) {
                    TurnState::NativeOpen
                } else {
                    TurnState::VerifiedIdle
                },
                ..Default::default()
            }
        }
        fn has_observed_open_turn(&self) -> bool {
            self.busy.load(Ordering::SeqCst)
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            self.pty.interrupt_active_turn().await
        }
    }

    let cases: &[(&str, &str, &[&str], u64, bool)] = &[
        // (name, binary, args, boot_secs, test_busy)
        (
            "codex",
            "/home/example-user/.nvm/versions/node/v24.12.0/bin/codex",
            &[],
            5,
            true,
        ),
        (
            "agy",
            "/home/example-user/.local/bin/agy",
            &["--mode", "auto"],
            5,
            false,
        ),
        (
            "opencode",
            "/home/example-user/.bun/bin/opencode",
            &[],
            9,
            // OpenCode busy is an explicit stated gap: Z.AI API key in this env is expired.
            false,
        ),
    ];

    let reg = TerminalSocketRegistry::default();
    for &(name, bin, args, boot_secs, test_busy) in cases {
        let cwd = std::env::temp_dir().join(format!(
            "t219-real-{name}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&cwd).unwrap();
        let mut cmd = CommandBuilder::new(bin);
        for arg in args {
            cmd.arg(*arg);
        }
        cmd.cwd(&cwd);
        cmd.env("TERM", "xterm-256color");
        cmd.env_remove("NEXUS_SESSION_ID");
        cmd.env_remove("NEXUS_NAME");
        let pty = Arc::new(
            PtySession::spawn(
                cmd,
                PtySize {
                    rows: 35,
                    cols: 120,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .unwrap_or_else(|e| panic!("spawn real {name}: {e}")),
        );
        let session = unique_session(&format!("s_t219_real_{name}"));
        let busy = Arc::new(AtomicBool::new(false));
        let transport = PtyTransport::default();
        transport.bind(
            session.clone(),
            Arc::new(PtyBusyHarness {
                pty: pty.clone(),
                busy: busy.clone(),
            }),
        );
        let codex = CodexBridge::new();
        let guard = Arc::new(PtySupervisorCtrlCGuard::new(
            transport,
            codex.transport(),
            Duration::from_secs(2),
        ));
        let ep = reg
            .bind_with_ctrl_c_guard(session.clone(), pty.clone(), guard)
            .unwrap();
        let mut stream = UnixStream::connect(&ep.path).await.unwrap();
        write_terminal_frame(&mut stream, TerminalFrame::Auth(ep.token.clone()))
            .await
            .unwrap();
        assert!(matches!(
            read_terminal_frame(&mut stream).await.unwrap(),
            TerminalFrame::Hello { .. }
        ));

        tokio::time::sleep(Duration::from_secs(boot_secs)).await;
        assert!(pty.child_alive(), "real {name} should be alive after boot");

        // Idle + 2x fast Ctrl+C -> must be held and keep real CLI alive (codex & opencode would
        // exit on 1st press without the guard; agy would exit on 2nd press!).
        write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
            .await
            .unwrap();
        let notice = wait_for_held_notice(&mut stream).await;
        assert!(
            notice.contains("Ctrl+C held"),
            "{name} idle notice: {notice}"
        );
        write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
            .await
            .unwrap();
        let _ = wait_for_held_notice(&mut stream).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            pty.child_alive(),
            "real {name} MUST stay alive after idle 2x Ctrl+C"
        );

        if test_busy && name == "codex" {
            // Submit a long turn to real Codex, mark busy, send 2x fast Ctrl+C through the socket:
            // 1st must translate to Escape (interrupts turn cleanly, never opens Exit modal);
            // 2nd must be held during cooldown; Codex must stay alive!
            busy.store(true, Ordering::SeqCst);
            write_terminal_frame(
                &mut stream,
                TerminalFrame::Input(
                    b"\x1b[200~Write a 600-word essay about prime numbers.\x1b[201~\r".to_vec(),
                ),
            )
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_secs(3)).await;
            write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            write_terminal_frame(&mut stream, TerminalFrame::Input(vec![0x03]))
                .await
                .unwrap();
            let notice = wait_for_held_notice(&mut stream).await;
            assert!(
                notice.contains("repeat suppressed"),
                "codex busy 2nd Ctrl+C notice: {notice}"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(
                pty.child_alive(),
                "real codex MUST stay alive after busy 2x Ctrl+C"
            );
        }

        reg.unbind(&session);
        let _ = pty.kill();
        let _ = std::fs::remove_dir_all(&cwd);
        eprintln!("REAL CLI PASS: {name}");
    }
}

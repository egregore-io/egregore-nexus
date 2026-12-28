//! ScreenModelBackend behavior: a daemon-side vt100 model that snapshots the CURRENT screen
//! (grid, size, cursor) for fresh attachers. Moved out of src/ per the core test-layout policy.

use nexus_pty::{ByteWriter, TerminalWriter};
use nexus_pty::{
    RepaintWitness, ScreenModelBackend, TerminalAttachment, TerminalBackend, TerminalSnapshot,
    TuiSubmitStrategy,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

struct FakeBackend {
    tx: broadcast::Sender<Vec<u8>>,
    size: Mutex<(u16, u16)>,
}

struct NoopWriter;
impl TerminalWriter for NoopWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

impl TerminalBackend for FakeBackend {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(NoopWriter) as ByteWriter,
        }
    }
    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        *self.size.lock().unwrap() = (cols, rows);
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.size.lock().unwrap())
    }
}

fn wait_until(deadline: Duration, check: impl Fn() -> bool) -> bool {
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

#[test]
fn snapshot_reproduces_streamed_screen_at_backend_size() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(64);
    let backend = Arc::new(FakeBackend {
        tx: tx.clone(),
        size: Mutex::new((100, 30)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);

    tx.send(b"hello \x1b[31mred\x1b[m world\r\n".to_vec())
        .unwrap();

    assert!(
        wait_until(Duration::from_secs(2), || {
            model
                .snapshot()
                .map(|s| String::from_utf8_lossy(&s.bytes).contains("hello"))
                .unwrap_or(false)
        }),
        "model never absorbed streamed bytes"
    );

    let snapshot = model.snapshot().expect("screen model always snapshots");
    assert_eq!((snapshot.cols, snapshot.rows), (100, 30));
    let text = String::from_utf8_lossy(&snapshot.bytes).into_owned();
    assert!(text.contains("hello"), "snapshot lost screen text: {text}");
    assert!(text.contains("red"), "snapshot lost colored text: {text}");
    // The burst must reset to a clean canvas and end with an explicit cursor pin (+ visibility restore).
    assert!(text.contains("\x1b[H\x1b[2J"));
    let trimmed = text
        .trim_end_matches("\x1b[?25h")
        .trim_end_matches("\x1b[?25l");
    assert!(
        trimmed.ends_with('H'),
        "snapshot must end with a cursor move (+ cursor visibility restore): {text:?}"
    );
}

#[test]
fn resize_updates_model_grid_and_inner_backend() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(8);
    let backend = Arc::new(FakeBackend {
        tx,
        size: Mutex::new((80, 24)),
    });
    let model = ScreenModelBackend::wrap(backend.clone() as Arc<dyn TerminalBackend>);

    model.resize(132, 43).unwrap();

    assert_eq!(model.current_size(), Some((132, 43)));
    assert_eq!(*backend.size.lock().unwrap(), (132, 43));
    let snapshot = model.snapshot().unwrap();
    assert_eq!((snapshot.cols, snapshot.rows), (132, 43));
}

#[test]
fn cursor_position_survives_snapshot() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(8);
    let backend = Arc::new(FakeBackend {
        tx: tx.clone(),
        size: Mutex::new((80, 24)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);

    // Park the cursor at row 5, col 11 (1-indexed) after drawing.
    tx.send(b"line one\r\n\x1b[5;11H".to_vec()).unwrap();

    assert!(wait_until(Duration::from_secs(2), || {
        model
            .snapshot()
            .map(|s| String::from_utf8_lossy(&s.bytes).ends_with("\x1b[5;11H\x1b[?25h"))
            .unwrap_or(false)
    }));
}

#[test]
fn resize_broadcasts_the_new_size_to_subscribers() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(8);
    let backend = Arc::new(FakeBackend {
        tx,
        size: Mutex::new((80, 24)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
    let mut sizes = model
        .subscribe_size()
        .expect("screen model tracks winsize changes");

    model.resize(150, 40).unwrap();

    // Every attached socket client gets this as a Resize frame — the tmux-client
    // semantic: one viewer resizes, all viewers adopt the new authoritative size.
    assert_eq!(sizes.try_recv().unwrap(), (150, 40));
}

struct SnapshotFakeBackend {
    tx: broadcast::Sender<Vec<u8>>,
    size: Mutex<(u16, u16)>,
    resizes: Mutex<Vec<(u16, u16)>>,
    lag_on_attach: AtomicBool,
    native_snapshot: Mutex<Option<(u16, u16, Vec<u8>)>>,
}

impl TerminalBackend for SnapshotFakeBackend {
    fn attach(&self) -> TerminalAttachment {
        let reader = self.tx.subscribe();
        if self.lag_on_attach.swap(false, Ordering::SeqCst) {
            for _ in 0..33 {
                let _ = self.tx.send(b"lag-chunk".to_vec());
            }
        }
        TerminalAttachment {
            reader,
            writer: Arc::new(NoopWriter) as ByteWriter,
        }
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        *self.size.lock().unwrap() = (cols, rows);
        self.resizes.lock().unwrap().push((cols, rows));
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.size.lock().unwrap())
    }

    fn native_input_snapshot(&self) -> Result<Option<TerminalSnapshot>, String> {
        Ok(self
            .native_snapshot
            .lock()
            .unwrap()
            .as_ref()
            .map(|(cols, rows, bytes)| TerminalSnapshot {
                cols: *cols,
                rows: *rows,
                bytes: bytes.clone(),
            }))
    }
}

#[test]
fn approval_screen_contents_reads_tmux_native_snapshot_when_stream_mirror_is_blank() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let dialog_bytes = concat!(
        "Edit: src/lib.rs\r\n",
        "+ 12  pub fn updated() {}\r\n",
        "\r\n",
        "Accept this file edit?\r\n",
        "> 1. Yes, accept this change\r\n",
        "  2. No, reject this change\r\n",
        "\r\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\r\n",
        "esc to cancel\r\n",
    )
    .as_bytes()
    .to_vec();
    let backend = Arc::new(SnapshotFakeBackend {
        tx,
        size: Mutex::new((100, 30)),
        resizes: Mutex::new(Vec::new()),
        lag_on_attach: AtomicBool::new(false),
        native_snapshot: Mutex::new(Some((100, 30, dialog_bytes))),
    });
    let model = ScreenModelBackend::wrap_with_witness(
        backend as Arc<dyn TerminalBackend>,
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );

    // Stream mirror has received zero bytes (blank), yet tmux native snapshot immediately exposes
    // the active permission dialog for approval tracking and pre-write re-verification.
    assert!(model.contents().trim().is_empty());
    let screen = model.approval_screen_contents();
    assert!(
        screen.contains("Edit: src/lib.rs"),
        "expected Edit header from tmux native snapshot, got: {screen:?}"
    );
    assert!(
        screen.contains("Accept this file edit?"),
        "expected permission question from tmux native snapshot, got: {screen:?}"
    );
}

struct ErrSnapshotFakeBackend {
    tx: broadcast::Sender<Vec<u8>>,
    size: Mutex<(u16, u16)>,
}

impl TerminalBackend for ErrSnapshotFakeBackend {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(NoopWriter) as ByteWriter,
        }
    }

    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        *self.size.lock().unwrap() = (cols, rows);
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some(*self.size.lock().unwrap())
    }

    fn native_input_snapshot(&self) -> Result<Option<TerminalSnapshot>, String> {
        Err("tmux pane is in copy-mode or dead".to_string())
    }
}

#[test]
fn approval_screen_contents_fails_closed_when_native_snapshot_errors() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let backend = Arc::new(ErrSnapshotFakeBackend {
        tx: tx.clone(),
        size: Mutex::new((100, 30)),
    });
    let model = ScreenModelBackend::wrap_with_witness(
        backend as Arc<dyn TerminalBackend>,
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );

    // Populate the coherent incremental stream mirror with an older approval screen.
    let stale_dialog = concat!(
        "Pending edit\r\n",
        "/tmp/stale.txt  +1 -1\r\n",
        "Accept this file edit?\r\n",
        "> 1. Yes, accept this change\r\n",
        "  2. No, reject this change\r\n",
        "  ↑/↓ Navigate · f full diff\r\n",
        "esc to cancel\r\n",
    );
    tx.send(stale_dialog.as_bytes().to_vec()).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            model.contents().contains("Accept this file edit?")
        }),
        "expected coherent stream mirror to contain stale dialog"
    );

    // When native_input_snapshot returns Err (e.g. copy-mode / dead / inactive tmux pane),
    // approval_screen_contents MUST fail closed and NEVER fall back to the stale mirror.
    assert!(
        model.approval_screen_contents().is_empty(),
        "expected empty approval screen on native_input_snapshot Err, got: {:?}",
        model.approval_screen_contents()
    );
}

#[test]
fn raw_pty_recovers_output_coherence_after_resize_when_edit_dialog_replaces_composer() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let backend = Arc::new(SnapshotFakeBackend {
        tx: tx.clone(),
        size: Mutex::new((80, 24)),
        resizes: Mutex::new(Vec::new()),
        lag_on_attach: AtomicBool::new(true),
        native_snapshot: Mutex::new(None),
    });
    let model = ScreenModelBackend::wrap_with_witness(
        backend.clone() as Arc<dyn TerminalBackend>,
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Antigravity),
    );

    // Wait for lag invalidation to drop coherence and enter Phase 1 (nudge width 79).
    assert!(
        wait_until(Duration::from_secs(2), || {
            !model.input_screen_available()
                && backend.resizes.lock().unwrap().contains(&(79, 24))
        }),
        "expected lag to enter Phase 1 recovery"
    );

    // Trigger a live resize to 100x30 while incoherent; recovery must re-nudge at 99x30.
    model.resize(100, 30).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().last() == Some(&(99, 30))
        }),
        "expected resize during recovery to nudge at 99x30, got {:?}",
        backend.resizes.lock().unwrap()
    );
    // Let `begin_nudge_epoch` finish installing the 99x30 parsers before streaming the frame.
    std::thread::sleep(Duration::from_millis(30));
    assert!(model.approval_screen_contents().is_empty());

    let dialog_frame = concat!(
        "\x1b[2J\x1b[H\x1b[?2026h",
        "Edit: src/lib.rs\r\n",
        "+ 12  pub fn updated() {}\r\n",
        "\r\n",
        "Accept this file edit?\r\n",
        "> 1. Yes, accept this change\r\n",
        "  2. No, reject this change\r\n",
        "\r\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\r\n",
        "esc to cancel",
        "\x1b[?2026l",
    );

    // Phase 1 repaint at 99x30 showing the edit permission dialog (NO composer!).
    tx.send(dialog_frame.as_bytes().to_vec()).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            backend.resizes.lock().unwrap().last() == Some(&(100, 30))
        }),
        "expected blocking edit dialog to advance Phase 1 -> Phase 2 (100x30), got {:?}",
        backend.resizes.lock().unwrap()
    );
    // Let `begin_target_frame` finish installing the 100x30 parsers before streaming the frame.
    std::thread::sleep(Duration::from_millis(30));

    // Phase 2 repaint at 100x30 showing the edit permission dialog restores output_coherent = true!
    tx.send(dialog_frame.as_bytes().to_vec()).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || model.input_screen_available()),
        "expected raw PTY output_coherent to recover when edit permission dialog replaces composer"
    );
    let screen = model.approval_screen_contents();
    assert!(screen.contains("Edit: src/lib.rs"));
    assert!(screen.contains("Accept this file edit?"));
}

#[test]
fn antigravity_blocking_dialog_recognizes_all_1520_permission_questions() {
    for question in [
        "Accept this file edit?",
        "Allow creation of this file?",
        "Allow access to this file?",
        "Run this command?",
        "Allow calling this tool?",
        "🔓 Allow sandbox bypass for command execution?",
        "Allow administrator elevation?",
        "Allow remote debugging?",
        "Do you want to proceed?",
    ] {
        let screen = format!(
            "{question}\n> 1. Yes, allow\n  2. No, cancel\n\n  ↑/↓ Navigate · tab Amend\nesc to cancel\n"
        );
        assert!(
            TuiSubmitStrategy::Antigravity
                .blocking_dialog(&screen)
                .is_some(),
            "expected blocking_dialog to recognize `{question}`"
        );
    }
}

#[test]
fn atomic_screen_seed_and_future_output_replay_each_character_once() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let backend = Arc::new(FakeBackend {
        tx: tx.clone(),
        size: Mutex::new((40, 8)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
    tx.send(b"BEFORE".to_vec()).unwrap();
    assert!(wait_until(Duration::from_secs(2), || model
        .contents()
        .contains("BEFORE")));
    let (mut attachment, seed) = model.attach_with_snapshot().unwrap();
    let seed = seed.unwrap();
    tx.send(b"-AFTER".to_vec()).unwrap();
    let mut bytes = Vec::new();
    assert!(wait_until(Duration::from_secs(2), || {
        // Receiver access is kept outside this Fn probe below; wait for canonical application.
        model.contents().contains("-AFTER")
    }));
    while let Ok(chunk) = attachment.reader.try_recv() {
        bytes.extend(chunk);
    }
    assert_eq!(String::from_utf8_lossy(&bytes).matches("BEFORE").count(), 0);
    assert_eq!(String::from_utf8_lossy(&bytes).matches("-AFTER").count(), 1);
    let mut replay = nexus_mux::MuxScreen::new(seed.cols, seed.rows, 100);
    replay.feed(&seed.bytes);
    replay.feed(&bytes);
    assert_eq!(replay.full_text(), model.contents());
}

#[test]
fn atomic_screen_seed_refuses_partial_control_and_recovers_at_boundary() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let backend = Arc::new(FakeBackend {
        tx: tx.clone(),
        size: Mutex::new((40, 8)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
    tx.send(b"OLD\x1b[2;".to_vec()).unwrap();
    assert!(wait_until(Duration::from_secs(2), || model
        .attach_with_snapshot()
        .is_err()));
    tx.send(b"3HNEW".to_vec()).unwrap();
    assert!(wait_until(Duration::from_secs(2), || model
        .attach_with_snapshot()
        .is_ok()));
    let (_, seed) = model.attach_with_snapshot().unwrap();
    let seed = seed.unwrap();
    let mut replay = nexus_mux::MuxScreen::new(seed.cols, seed.rows, 100);
    replay.feed(&seed.bytes);
    assert!(replay.full_text().contains("OLD"));
    assert!(replay.full_text().contains("NEW"));
}

#[test]
fn quiet_synchronized_body_flushes_to_canonical_viewer_without_more_native_bytes() {
    let (tx, _keep) = broadcast::channel::<Vec<u8>>(32);
    let backend = Arc::new(FakeBackend {
        tx: tx.clone(),
        size: Mutex::new((40, 8)),
    });
    let model = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
    let (mut attachment, _) = model.attach_with_snapshot().unwrap();
    tx.send(b"\x1b[?2026hQUIET-COMMIT".to_vec()).unwrap();
    // The reader must service the pinned VTE deadline despite no further native output.
    assert!(wait_until(Duration::from_secs(2), || model
        .contents()
        .contains("QUIET-COMMIT")));
    assert!(model.attach_with_snapshot().is_ok());
    let mut output = Vec::new();
    while let Ok(chunk) = attachment.reader.try_recv() {
        output.extend(chunk);
    }
    assert_eq!(
        String::from_utf8_lossy(&output)
            .matches("QUIET-COMMIT")
            .count(),
        1
    );
    assert!(output.ends_with(b"\x1b[?2026l"));
}

/// A backend that reports every resize back, as the terminal host does.
struct EchoingBackend {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    sizes: tokio::sync::broadcast::Sender<(u16, u16)>,
}

struct NoWriter;
impl nexus_pty::TerminalWriter for NoWriter {
    fn write_bytes(&self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

impl nexus_pty::TerminalBackend for EchoingBackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: std::sync::Arc::new(NoWriter),
        }
    }
    fn resize(&self, cols: u16, rows: u16) -> Result<(), String> {
        let _ = self.sizes.send((cols, rows));
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 40))
    }
    fn subscribe_size(&self) -> Option<tokio::sync::broadcast::Receiver<(u16, u16)>> {
        Some(self.sizes.subscribe())
    }
}

#[tokio::test]
async fn a_repaint_nudge_leaves_the_grid_as_wide_as_before() {
    let backend = std::sync::Arc::new(EchoingBackend {
        output: tokio::sync::broadcast::channel(16).0,
        sizes: tokio::sync::broadcast::channel(16).0,
    });
    let screen = nexus_pty::ScreenModelBackend::wrap(backend.clone());
    screen.nudge_composer_redraw().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let rule = "─".repeat(120);
    backend
        .output
        .send(format!("\x1b[H{rule}\r\n❯ \r\n{rule}\r\n  end").into_bytes())
        .unwrap();
    for _ in 0..100 {
        if screen.contents().contains("end") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let contents = screen.contents();
    let lines: Vec<&str> = contents.lines().collect();
    assert_eq!(lines[0], rule);
    assert_eq!(lines[2], rule);
}

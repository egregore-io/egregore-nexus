use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::SessionId;
use nexus_pty::{ScreenModelBackend, TerminalAttachment, TerminalBackend, TerminalWriter};
use tokio::sync::{broadcast, mpsc};

use crate::daemon::terminal_socket::{
    forward_attached_input, write_attached_key_bytes, CtrlCInterruptGuard, CtrlCOutcome,
};

struct RecordingWriter(Arc<Mutex<Vec<Vec<u8>>>>);

impl TerminalWriter for RecordingWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

struct RecordingBackend {
    output: broadcast::Sender<Vec<u8>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl TerminalBackend for RecordingBackend {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.output.subscribe(),
            writer: Arc::new(RecordingWriter(self.writes.clone())),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

struct CountingCtrlCGuard {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl CtrlCInterruptGuard for CountingCtrlCGuard {
    async fn handle_ctrl_c(&self, _session: &SessionId) -> CtrlCOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        CtrlCOutcome::Held {
            notice: "held in test".into(),
        }
    }
}

fn make_screen() -> (
    Arc<ScreenModelBackend>,
    Arc<dyn TerminalBackend>,
    nexus_pty::ByteWriter,
    Arc<Mutex<Vec<Vec<u8>>>>,
    broadcast::Receiver<Vec<u8>>,
) {
    let (output, keepalive) = broadcast::channel(64);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let inner = Arc::new(RecordingBackend {
        output,
        writes: writes.clone(),
    });
    let screen = ScreenModelBackend::wrap(inner);
    let backend: Arc<dyn TerminalBackend> = screen.clone();
    let writer = backend.attach().writer;
    (screen, backend, writer, writes, keepalive)
}

#[tokio::test]
async fn t549_mixed_ctrl_c_frame_revokes_pre_enter_cleanup_and_preserves_order() {
    let (screen, backend, writer, writes, _keepalive) = make_screen();
    let guard_impl = Arc::new(CountingCtrlCGuard {
        calls: AtomicUsize::new(0),
    });
    let ctrl_c_guard: Arc<dyn CtrlCInterruptGuard> = guard_impl.clone();
    let (_binding_tx, binding_active) = tokio::sync::watch::channel(true);
    let (notice_tx, mut notice_rx) = mpsc::channel(8);
    let session = SessionId("s-ctrlc".into());

    let gate = screen.begin_pre_enter_paste();
    assert!(gate.is_active_unrevoked());

    forward_attached_input(
        b"before\x03after".to_vec(),
        &session,
        &backend,
        &writer,
        &ctrl_c_guard,
        &binding_active,
        &notice_tx,
        Duration::from_secs(3),
    )
    .await;

    assert_eq!(guard_impl.calls.load(Ordering::SeqCst), 1);
    assert!(notice_rx.try_recv().is_ok());
    assert_eq!(
        *writes.lock().unwrap(),
        vec![b"before".to_vec(), b"after".to_vec()],
        "0x03 must be intercepted while non-0x03 chunks reach PTY in exact order"
    );
    assert!(gate.is_revoked());
    assert!(!gate.is_active_unrevoked());
    assert!(backend.intercept_pre_enter_paste().is_none());
}

#[tokio::test]
async fn t549_gate_replacement_between_release_and_flush_protects_new_paste_or_revokes() {
    // (a) Gate #1 releases cleanly, Gate #2 arms before flush with remaining budget:
    // human bytes must wait for Gate #2 rather than flushing past it.
    let (screen, backend, writer, writes, _keepalive) = make_screen();
    let gate1 = screen.begin_pre_enter_paste();
    let write_backend = backend.clone();
    let write_writer = writer.clone();
    let write_task = tokio::spawn(async move {
        write_attached_key_bytes(
            b"human".to_vec(),
            &write_backend,
            &write_writer,
            Duration::from_secs(2),
        )
        .await;
    });

    gate1.wait_interrupted().await;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let screen_for_swap = screen.clone();
    let gate2 = tokio::task::spawn_blocking(move || {
        let _fence = screen_for_swap.lock_key_fence();
        drop(gate1);
        screen_for_swap.begin_pre_enter_paste()
    })
    .await
    .unwrap();

    gate2.wait_interrupted().await;
    assert!(
        writes.lock().unwrap().is_empty(),
        "human bytes must not flush past replacement Gate #2 while budget remains"
    );
    assert!(!gate2.is_revoked());
    assert!(gate2.is_active_unrevoked());
    drop(gate2);
    write_task.await.unwrap();
    assert_eq!(*writes.lock().unwrap(), vec![b"human".to_vec()]);

    // (b) Gate #1 releases cleanly, Gate #2 arms before flush with 0ms remaining budget:
    // Gate #2 must be revoked under key_write_fence before human bytes reach the PTY.
    writes.lock().unwrap().clear();
    let gate1 = screen.begin_pre_enter_paste();
    let write_backend = backend.clone();
    let write_writer = writer.clone();
    let write_task = tokio::spawn(async move {
        write_attached_key_bytes(
            b"after-budget".to_vec(),
            &write_backend,
            &write_writer,
            Duration::from_millis(200),
        )
        .await;
    });

    gate1.wait_interrupted().await;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let screen_for_expire = screen.clone();
    let gate2 = tokio::task::spawn_blocking(move || {
        let _fence = screen_for_expire.lock_key_fence();
        drop(gate1);
        std::thread::sleep(Duration::from_millis(220));
        screen_for_expire.begin_pre_enter_paste()
    })
    .await
    .unwrap();

    write_task.await.unwrap();
    assert!(
        gate2.is_revoked(),
        "exhausted replacement Gate #2 must be revoked under key_write_fence before flush"
    );
    assert!(!gate2.is_active_unrevoked());
    assert_eq!(*writes.lock().unwrap(), vec![b"after-budget".to_vec()]);
}

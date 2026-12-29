//! Focused unit tests for T-547: systemd user-scope wrapping, raw PTY & tmux input health
//! probing, tmux non-destructive detach, and screen-model fault detection.

use std::sync::{Arc, Mutex, OnceLock};

use nexus_pty::systemd_scope::{
    build_systemd_user_scope_command, wrap_in_systemd_user_scope, NO_SYSTEMD_SCOPE_ENV,
};
use nexus_pty::{
    InputHealth, PtySession, RepaintWitness, ScreenModelBackend, TerminalAttachment,
    TerminalBackend, TerminalWriter, TuiSubmitStrategy,
};
use portable_pty::{CommandBuilder, PtySize};
use tokio::sync::broadcast;

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

#[test]
fn systemd_scope_argv_builder_and_opt_out_work() {
    let args = vec!["-S".to_string(), "/tmp/test.sock".to_string()];
    let (prog, wrapped) =
        build_systemd_user_scope_command("tmux", "session/with spaces!", "/usr/bin/tmux", &args);
    assert_eq!(prog, "systemd-run");
    assert_eq!(wrapped[0], "--user");
    assert_eq!(wrapped[1], "--scope");
    assert_eq!(wrapped[2], "--quiet");
    assert_eq!(wrapped[3], "--collect");
    assert!(
        wrapped[4].starts_with("--unit=nexus-tmux-session_with_spaces-")
            && wrapped[4].ends_with(".scope"),
        "unexpected unit arg: {}",
        wrapped[4]
    );
    assert_eq!(wrapped[5], "--property=Before=nexus-daemon.service");
    assert_eq!(wrapped[6], "--");
    assert_eq!(wrapped[7], "/usr/bin/tmux");
    assert_eq!(&wrapped[8..], &args[..]);

    let _guard = env_lock().lock().unwrap();
    let prev = std::env::var_os(NO_SYSTEMD_SCOPE_ENV);
    std::env::set_var(NO_SYSTEMD_SCOPE_ENV, "1");
    let skipped = wrap_in_systemd_user_scope("tmux", "demo", "/usr/bin/tmux", &args);
    match prev {
        Some(value) => std::env::set_var(NO_SYSTEMD_SCOPE_ENV, value),
        None => std::env::remove_var(NO_SYSTEMD_SCOPE_ENV),
    }
    assert!(
        skipped.is_none(),
        "NEXUS_NO_SYSTEMD_SCOPE=1 must disable scope wrapping"
    );
}

#[cfg(unix)]
#[test]
fn pty_session_check_input_health_transitions_healthy_to_dead() {
    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let mut cmd = CommandBuilder::new("cat");
    cmd.env(NO_SYSTEMD_SCOPE_ENV, "1");
    let session = PtySession::spawn(cmd, size).expect("spawn cat pty");
    assert_eq!(session.check_input_health(), InputHealth::Healthy);
    session.kill().expect("kill cat pty");
    assert_eq!(session.check_input_health(), InputHealth::Dead);
}

struct StubWriter;
impl TerminalWriter for StubWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct LaggingBackend {
    tx: broadcast::Sender<Vec<u8>>,
}

impl TerminalBackend for LaggingBackend {
    fn attach(&self) -> TerminalAttachment {
        let mut rx = self.tx.subscribe();
        // Overflow the bounded channel on attach so the ScreenModelBackend observes lag -> fault.
        for _ in 0..16 {
            let _ = self.tx.send(b"flood".to_vec());
        }
        let _ = rx.try_recv();
        TerminalAttachment {
            reader: rx,
            writer: Arc::new(StubWriter),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }

    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

#[test]
fn screen_model_fault_makes_input_screen_unavailable() {
    let (tx, _) = broadcast::channel(2);
    let backend = Arc::new(LaggingBackend { tx: tx.clone() });
    let model = ScreenModelBackend::wrap_with_witness(
        backend,
        RepaintWitness::FullWidthComposer(TuiSubmitStrategy::Claude),
    );
    // Flood the broadcast channel to induce lag / incoherence.
    for _ in 0..32 {
        let _ = tx.send(b"overflow chunk\r\n".to_vec());
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while model.input_screen_available() && std::time::Instant::now() < deadline {
        let _ = tx.send(b"overflow chunk\r\n".to_vec());
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        !model.input_screen_available(),
        "lag-faulted screen model must report input_screen_available() == false"
    );
}

#[test]
fn terminal_scope_orders_daemon_stop_first_without_lifecycle_coupling() {
    for kind in ["tmux", "pty"] {
        let (_, args) = build_systemd_user_scope_command(kind, "private", "/bin/true", &[]);
        let boundary = args.iter().position(|arg| arg == "--").unwrap();
        assert!(args[..boundary]
            .iter()
            .any(|arg| arg == "--property=Before=nexus-daemon.service"));
        assert!(!args.iter().any(|arg| arg.contains("PartOf=")
            || arg.contains("Requires=")
            || arg.contains("BindsTo=")));
    }
}

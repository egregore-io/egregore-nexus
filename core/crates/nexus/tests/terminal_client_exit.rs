#![cfg(unix)]

use std::io::Read as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus::daemon::terminal_socket::{manifest_env_lock, TerminalSocketRegistry};
use nexus_contracts::SessionId;
use nexus_pty::{PtySession, ScreenModelBackend};
use portable_pty::{CommandBuilder, PtySize};

struct EnvVarGuard {
    key: &'static str,
    prev: Option<String>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let prev = std::env::var(key).ok();
        std::env::set_var(key, value);
        Self { key, prev }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var(self.key, v),
            None => std::env::remove_var(self.key),
        }
    }
}

fn read_termios(fd: libc::c_int) -> libc::termios {
    let mut termios: libc::termios = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::tcgetattr(fd, &mut termios) };
    assert_eq!(
        rc,
        0,
        "tcgetattr failed: {}",
        std::io::Error::last_os_error()
    );
    termios
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_client_exits_zero_and_restores_termios_without_stdin_input() {
    let manifest_dir = tempfile::tempdir().expect("temp manifest dir");
    let nexus_home = tempfile::tempdir().expect("temp nexus home");

    let _env_lock = manifest_env_lock().lock().unwrap();
    let _manifest_env = EnvVarGuard::set(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        manifest_dir.path().to_str().unwrap(),
    );

    let mut backend_cmd = CommandBuilder::new("/bin/sh");
    backend_cmd.args(["-c", "printf READY; IFS= read -r _; printf BYE; exit 0"]);
    backend_cmd.env("NEXUS_NO_SYSTEMD_SCOPE", "1");
    let backend_pty = PtySession::spawn(
        backend_cmd,
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .expect("spawn backend pty");

    let screen = ScreenModelBackend::wrap(Arc::new(backend_pty.clone()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !screen.contents().contains("READY") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("backend never emitted READY");

    let registry = TerminalSocketRegistry::default();
    let session = SessionId(format!("s_t1007_cli_exit_{}", std::process::id()));
    let _endpoint = registry
        .bind(session.clone(), screen.clone())
        .expect("bind terminal socket");

    // Open a real PTY for the `nexus terminal-client` child so RawModeGuard operates on a real tty.
    let client_pty = portable_pty::native_pty_system()
        .openpty(PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        })
        .expect("open client pty");
    let master_fd = client_pty
        .master
        .as_raw_fd()
        .expect("master pty must expose raw fd");

    // Confirm initial canonical/echo flags before spawning.
    let initial_termios = read_termios(master_fd);
    assert_eq!(
        initial_termios.c_lflag & (libc::ICANON | libc::ECHO),
        libc::ICANON | libc::ECHO,
        "initial PTY must start with ICANON | ECHO"
    );

    let mut client_cmd = CommandBuilder::new(env!("CARGO_BIN_EXE_nexus"));
    client_cmd.args(["terminal-client", &session.0]);
    client_cmd.env(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        manifest_dir.path().to_str().unwrap(),
    );
    client_cmd.env("NEXUS_HOME", nexus_home.path().to_str().unwrap());
    client_cmd.env("NEXUS_NO_SETUP", "1");
    client_cmd.env("TERM", "xterm-256color");

    let mut client_child = client_pty
        .slave
        .spawn_command(client_cmd)
        .expect("spawn nexus terminal-client");
    drop(client_pty.slave);

    let mut reader = client_pty
        .master
        .try_clone_reader()
        .expect("clone pty master reader");
    let captured = Arc::new(Mutex::new(Vec::<u8>::new()));
    let captured_bg = Arc::clone(&captured);
    let drain_done = Arc::new(AtomicBool::new(false));
    let drain_done_bg = Arc::clone(&drain_done);
    let drain_thread = std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => captured_bg.lock().unwrap().extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        drain_done_bg.store(true, Ordering::Release);
    });

    // Wait until terminal-client has attached, printed READY, and switched the PTY into raw mode.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut entered_raw = false;
    while Instant::now() < deadline {
        let saw_ready = {
            let guard = captured.lock().unwrap();
            String::from_utf8_lossy(&guard).contains("READY")
        };
        let termios = read_termios(master_fd);
        if saw_ready && (termios.c_lflag & (libc::ICANON | libc::ECHO)) == 0 {
            entered_raw = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        entered_raw,
        "terminal-client must attach, display READY, and enter raw mode; output={:?}",
        String::from_utf8_lossy(&captured.lock().unwrap())
    );

    // Trigger backend exit directly WITHOUT writing any bytes to terminal-client's PTY stdin.
    backend_pty
        .write(b"go\n")
        .expect("unblock backend pty to exit");

    // Assert `nexus terminal-client` exits with code 0 within 3s without stdin input.
    let exit_deadline = Instant::now() + Duration::from_secs(3);
    let status = loop {
        match client_child.try_wait().expect("try_wait terminal-client") {
            Some(status) => break status,
            None if Instant::now() < exit_deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            None => {
                let _ = client_child.kill();
                panic!(
                    "nexus terminal-client hung on exit without stdin input; output={:?}",
                    String::from_utf8_lossy(&captured.lock().unwrap())
                );
            }
        }
    };
    assert!(
        status.success(),
        "terminal-client must exit 0 on backend exit, got {status:?}"
    );

    // Verify termios (ICANON | ECHO) is restored after RawModeGuard exits.
    let restored_termios = read_termios(master_fd);
    assert_eq!(
        restored_termios.c_lflag & (libc::ICANON | libc::ECHO),
        libc::ICANON | libc::ECHO,
        "termios ICANON | ECHO must be restored on exit"
    );

    drop(client_pty.master);
    let drain_deadline = Instant::now() + Duration::from_secs(2);
    while !drain_done.load(Ordering::Acquire) && Instant::now() < drain_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        drain_done.load(Ordering::Acquire),
        "PTY master drain thread did not finish within 2s after terminal-client exit"
    );
    let _ = drain_thread.join();

    let output = String::from_utf8_lossy(&captured.lock().unwrap()).into_owned();
    assert!(
        output.contains("BYE"),
        "expected final BYE output before exit, got {output:?}"
    );

    registry.unbind(&session);
    let _ = backend_pty.kill();
}

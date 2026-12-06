//! `nexus terminal-client <session>` — interactive terminal for a raw daemon-owned PTY runtime.
//!
//! The de-tmux (#22) attach path: the daemon owns the harness PTY and serves it over the
//! per-session terminal socket; this client turns ANY terminal emulator (Alacritty, kitty, your
//! current shell, Windows Terminal) into the viewer. Hidden plumbing — humans reach it through
//! `nexus attach` / `nexus pty-attach`, whose descriptor execs this subcommand for `raw-pty`
//! runtimes.
//!
//! The socket protocol and the relay loop are platform-neutral. Only the console plumbing
//! differs: Unix dials a Unix-domain socket, puts the tty into termios raw mode, and learns about
//! resizes from `SIGWINCH`; Windows dials the daemon's named pipe, switches the console into
//! virtual-terminal mode, and polls the window size because the console has no resize signal.
//!
//! Close the terminal or pane to detach cleanly — the harness keeps running inside `nexus-mux`.

use std::io::Write as _;
use std::process::ExitCode;

use nexus_contracts::SessionId;
use tokio::io::AsyncWriteExt;

use super::terminal_viewport::{
    FocusSequenceFilter, InputActivityClassifier, LocalResizeAction, TerminalViewportState,
    RAW_MODE_ENTER_SEQ, RAW_MODE_EXIT_SEQ,
};
use crate::daemon::terminal_socket::{
    read_terminal_endpoint_manifest, read_terminal_frame, write_terminal_frame, TerminalFrame,
};

/// `nexus terminal-client <session>` (hidden) — dial the session's terminal socket raw-mode.
#[derive(clap::Args, Debug)]
pub struct TerminalClientArgs {
    /// The Nexus session id whose daemon-owned PTY to view.
    pub session: String,
}

const ESC_FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(20);

fn write_raw_mode_enter<W: std::io::Write>(writer: &mut W) -> std::io::Result<()> {
    writer.write_all(RAW_MODE_ENTER_SEQ)?;
    writer.flush()
}

fn write_raw_mode_exit<W: std::io::Write>(writer: &mut W) -> std::io::Result<()> {
    writer.write_all(RAW_MODE_EXIT_SEQ)?;
    writer.flush()
}

pub async fn terminal_client(a: TerminalClientArgs) -> ExitCode {
    open_terminal(SessionId(a.session), false).await
}

pub(super) async fn print_saved_drafts(session: SessionId) -> ExitCode {
    open_terminal(session, true).await
}

async fn open_terminal(session: SessionId, read_drafts: bool) -> ExitCode {
    let Some(endpoint) = read_terminal_endpoint_manifest(&session) else {
        eprintln!(
            "error: no terminal endpoint manifest for {} — the runtime is not a live nexus-mux \
             headed session (daemon down or session dead)",
            session.0
        );
        return ExitCode::from(1);
    };

    let stream = match console::connect(&endpoint.path).await {
        Ok(stream) => stream,
        Err(e) => {
            eprintln!(
                "error: connect terminal socket {}: {e}",
                endpoint.path.display()
            );
            return ExitCode::from(1);
        }
    };
    let (mut sock_read, mut sock_write) = tokio::io::split(stream);

    let auth = if read_drafts {
        TerminalFrame::ReadSavedDrafts(endpoint.token)
    } else {
        TerminalFrame::Auth(endpoint.token)
    };
    if let Err(e) = write_terminal_frame(&mut sock_write, auth).await {
        eprintln!("error: terminal socket auth: {e}");
        return ExitCode::from(1);
    }
    match tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_terminal_frame(&mut sock_read),
    )
    .await
    {
        Ok(Ok(TerminalFrame::Hello { session_id })) if session_id == session.0 => {}
        Ok(Ok(TerminalFrame::Hello { session_id })) => {
            eprintln!(
                "error: terminal socket identity mismatch: requested {}, endpoint says {}",
                session.0, session_id
            );
            return ExitCode::from(1);
        }
        Ok(Ok(TerminalFrame::Error(message))) => {
            eprintln!("error: terminal socket auth failed: {message}");
            return ExitCode::from(1);
        }
        Ok(Ok(frame)) => {
            eprintln!(
                "error: terminal socket identity check failed for {}: expected hello, got {frame:?}",
                session.0
            );
            return ExitCode::from(1);
        }
        Ok(Err(e)) => {
            eprintln!("error: read terminal socket identity: {e}");
            return ExitCode::from(1);
        }
        Err(_) => {
            eprintln!(
                "error: timed out waiting for terminal socket identity for {}",
                session.0
            );
            return ExitCode::from(1);
        }
    }
    if read_drafts {
        match read_terminal_frame(&mut sock_read).await {
            Ok(TerminalFrame::Output(bytes)) => {
                if let Ok(drafts) = serde_json::from_slice::<Vec<String>>(&bytes) {
                    println!("{}", serde_json::json!(drafts));
                    return ExitCode::SUCCESS;
                }
            }
            Ok(_) => {}
            Err(error) => eprintln!("error reading saved drafts: {error}"),
        }
        return ExitCode::from(1);
    }
    let mut viewport = match console::terminal_size() {
        Some((cols, rows)) => {
            if let Err(e) =
                write_terminal_frame(&mut sock_write, TerminalFrame::Resize { cols, rows }).await
            {
                eprintln!("error: send initial terminal size: {e}");
                return ExitCode::from(1);
            }
            TerminalViewportState::new(cols, rows)
        }
        None => TerminalViewportState::new_without_initial_resize(80, 24),
    };

    eprintln!(
        "[attach] mux terminal {} via {} — close terminal/pane to detach (agent keeps running)",
        session.0,
        endpoint.path.display()
    );
    let raw_guard = match console::RawModeGuard::enable() {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("error: enable raw terminal mode: {e}");
            return ExitCode::from(1);
        }
    };

    let mut resize = match console::ResizeWatch::new() {
        Ok(resize) => resize,
        Err(e) => {
            eprintln!("error: watch terminal size: {e}");
            return ExitCode::from(1);
        }
    };
    let mut stdin = match StdinReader::spawn() {
        Ok(stdin) => stdin,
        Err(e) => {
            eprintln!("error: watch terminal stdin: {e}");
            return ExitCode::from(1);
        }
    };
    let mut stdout = tokio::io::stdout();
    let mut focus_filter = FocusSequenceFilter::new();
    let mut input_classifier = InputActivityClassifier::new();
    let mut esc_flush_deadline: Option<tokio::time::Instant> = None;

    let code = loop {
        tokio::select! {
            frame = read_terminal_frame(&mut sock_read) => match frame {
                Ok(TerminalFrame::Output(bytes)) => {
                    let rendered = viewport.on_daemon_output(&bytes);
                    if !rendered.is_empty() {
                        if stdout.write_all(&rendered).await.is_err() {
                            break 1;
                        }
                        let _ = stdout.flush().await;
                    }
                }
                Ok(TerminalFrame::Resize { cols, rows }) => {
                    if let Some(rendered) = viewport.on_daemon_resize(cols, rows) {
                        if !rendered.is_empty() {
                            if stdout.write_all(&rendered).await.is_err() {
                                break 1;
                            }
                            let _ = stdout.flush().await;
                        }
                    }
                }
                Ok(TerminalFrame::Error(message)) => {
                    drop_raw_and_eprintln(
                        &raw_guard,
                        viewport.is_alt_screen(),
                        &format!("terminal socket error: {message}"),
                    );
                    break 1;
                }
                Ok(_) => {} // Auth/Hello/Input are not terminal output; ignore if echoed.
                Err(_) => {
                    drop_raw_and_eprintln(
                        &raw_guard,
                        viewport.is_alt_screen(),
                        "connection closed by daemon",
                    );
                    break 0;
                }
            },
            read = stdin.recv() => match read {
                None => {
                    let pending = focus_filter.flush_pending();
                    if !pending.is_empty() {
                        input_classifier.reset();
                        if send_terminal_input(&mut sock_write, &mut viewport, pending, true)
                            .await
                            .is_err()
                        {
                            drop_raw_and_eprintln(
                                &raw_guard,
                                viewport.is_alt_screen(),
                                "connection closed by daemon",
                            );
                        }
                    }
                    break 0;
                }
                Some(Ok(chunk)) => {
                    let filtered = focus_filter.feed(&chunk);
                    esc_flush_deadline = focus_filter
                        .has_pending()
                        .then(|| tokio::time::Instant::now() + ESC_FLUSH_TIMEOUT);

                    match filtered.ended_focused {
                        Some(true) => {
                            if let Some((cols, rows)) = viewport.on_focus_in() {
                                if write_terminal_frame(
                                    &mut sock_write,
                                    TerminalFrame::Resize { cols, rows },
                                )
                                .await
                                .is_err()
                                {
                                    drop_raw_and_eprintln(
                                        &raw_guard,
                                        viewport.is_alt_screen(),
                                        "connection closed by daemon",
                                    );
                                    break 0;
                                }
                            }
                        }
                        Some(false) => {
                            viewport.on_focus_out();
                        }
                        None => {}
                    }

                    // Every byte (including Ctrl-] and Ctrl-b) passes straight through transparently;
                    // closing the terminal/pane detaches cleanly while mux-host keeps the agent alive.
                    if !filtered.forward_bytes.is_empty() {
                        let has_human = input_classifier.classify_chunk(&filtered.forward_bytes);
                        if send_terminal_input(
                            &mut sock_write,
                            &mut viewport,
                            filtered.forward_bytes,
                            has_human,
                        )
                        .await
                        .is_err()
                        {
                            drop_raw_and_eprintln(
                                &raw_guard,
                                viewport.is_alt_screen(),
                                "connection closed by daemon",
                            );
                            break 0;
                        }
                    }
                }
                Some(Err(_)) => break 1,
            },
            _ = tokio::time::sleep_until(
                esc_flush_deadline.unwrap_or_else(tokio::time::Instant::now)
            ), if esc_flush_deadline.is_some() => {
                esc_flush_deadline = None;
                let pending = focus_filter.flush_pending();
                if !pending.is_empty() {
                    input_classifier.reset();
                    if send_terminal_input(&mut sock_write, &mut viewport, pending, true)
                        .await
                        .is_err()
                    {
                        drop_raw_and_eprintln(
                            &raw_guard,
                            viewport.is_alt_screen(),
                            "connection closed by daemon",
                        );
                        break 0;
                    }
                }
            },
            _ = resize.changed() => {
                if let Some((cols, rows)) = console::terminal_size() {
                    match viewport.on_local_resize(cols, rows) {
                        LocalResizeAction::SendResize { cols, rows } => {
                            if write_terminal_frame(
                                &mut sock_write,
                                TerminalFrame::Resize { cols, rows },
                            )
                            .await
                            .is_err()
                            {
                                drop_raw_and_eprintln(
                                    &raw_guard,
                                    viewport.is_alt_screen(),
                                    "connection closed by daemon",
                                );
                                break 0;
                            }
                        }
                        LocalResizeAction::RenderPassive(rendered) => {
                            if !rendered.is_empty() {
                                if stdout.write_all(&rendered).await.is_err() {
                                    break 1;
                                }
                                let _ = stdout.flush().await;
                            }
                        }
                    }
                }
            }
        }
    };
    leave_raw_mode(&raw_guard, viewport.is_alt_screen());
    drop(raw_guard);
    drop(stdin);
    ExitCode::from(code)
}

/// Forward stdin bytes unchanged to the daemon; only reclaim PTY ownership BEFORE forwarding
/// when the bytes contain genuine human keyboard activity (not automatic terminal query replies).
async fn send_terminal_input<W>(
    sock_write: &mut W,
    viewport: &mut TerminalViewportState,
    bytes: Vec<u8>,
    has_human_input: bool,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    if has_human_input {
        if let Some((cols, rows)) = viewport.on_user_input() {
            write_terminal_frame(sock_write, TerminalFrame::Resize { cols, rows }).await?;
        }
    }
    write_terminal_frame(sock_write, TerminalFrame::Input(bytes)).await
}

fn leave_raw_mode(guard: &console::RawModeGuard, alt_screen: bool) {
    if alt_screen && !guard.is_restored() {
        let mut out = std::io::stdout().lock();
        let _ = out.write_all(b"\x1b[?1049l");
        let _ = out.flush();
    }
    guard.restore();
}

/// Leave raw mode before printing a status line so it renders on a sane terminal.
fn drop_raw_and_eprintln(guard: &console::RawModeGuard, alt_screen: bool, message: &str) {
    leave_raw_mode(guard, alt_screen);
    eprintln!("\r\n[attach] {message}");
}

/// Cancellable OS-thread stdin pump so Tokio's `Runtime::drop` never blocks waiting on `stdin`
/// after the daemon closes the terminal socket, and without setting `O_NONBLOCK` on `STDIN_FILENO`.
#[cfg(unix)]
struct StdinReader {
    rx: tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
    stop_write: Option<std::os::fd::OwnedFd>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl StdinReader {
    fn set_cloexec(fd: &std::os::fd::OwnedFd) -> std::io::Result<()> {
        use std::os::fd::AsRawFd as _;
        let raw = fd.as_raw_fd();
        let flags = unsafe { libc::fcntl(raw, libc::F_GETFD) };
        if flags < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(raw, libc::F_SETFD, flags | libc::FD_CLOEXEC) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn spawn() -> std::io::Result<Self> {
        use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};

        let mut fds = [-1 as libc::c_int; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let stop_read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let stop_write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        Self::set_cloexec(&stop_read)?;
        Self::set_cloexec(&stop_write)?;

        let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(16);
        let thread = std::thread::Builder::new()
            .name("terminal-client-stdin".into())
            .spawn(move || {
                let mut pollfds = [
                    libc::pollfd {
                        fd: libc::STDIN_FILENO,
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: stop_read.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                let mut buf = [0u8; 4096];
                loop {
                    pollfds[0].revents = 0;
                    pollfds[1].revents = 0;
                    let rc = unsafe { libc::poll(pollfds.as_mut_ptr(), 2, -1) };
                    if rc < 0 {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::Interrupted {
                            continue;
                        }
                        let _ = tx.blocking_send(Err(err));
                        break;
                    }
                    if pollfds[1].revents != 0 {
                        break;
                    }
                    let revents = pollfds[0].revents;
                    if (revents & libc::POLLIN) != 0 {
                        let n = unsafe {
                            libc::read(
                                libc::STDIN_FILENO,
                                buf.as_mut_ptr().cast::<libc::c_void>(),
                                buf.len(),
                            )
                        };
                        if n < 0 {
                            let err = std::io::Error::last_os_error();
                            if err.kind() == std::io::ErrorKind::Interrupted {
                                continue;
                            }
                            let _ = tx.blocking_send(Err(err));
                            break;
                        }
                        if n == 0 {
                            break;
                        }
                        if tx.blocking_send(Ok(buf[..n as usize].to_vec())).is_err() {
                            break;
                        }
                    } else if (revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                        break;
                    }
                }
            })?;

        Ok(Self {
            rx,
            stop_write: Some(stop_write),
            thread: Some(thread),
        })
    }

    async fn recv(&mut self) -> Option<std::io::Result<Vec<u8>>> {
        self.rx.recv().await
    }
}

#[cfg(unix)]
impl Drop for StdinReader {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd as _;
        self.rx.close();
        if let Some(stop_write) = self.stop_write.take() {
            let byte = [1u8];
            let _ = unsafe {
                libc::write(
                    stop_write.as_raw_fd(),
                    byte.as_ptr().cast::<libc::c_void>(),
                    byte.len(),
                )
            };
            drop(stop_write);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(not(unix))]
struct StdinReader {
    rx: tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
}

#[cfg(not(unix))]
impl StdinReader {
    fn spawn() -> std::io::Result<Self> {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        std::thread::Builder::new()
            .name("terminal-client-stdin".into())
            .spawn(move || {
                use std::io::Read as _;
                let mut stdin = std::io::stdin();
                let mut buf = [0u8; 4096];
                loop {
                    match stdin.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if tx.blocking_send(Ok(buf[..n].to_vec())).is_err() {
                                break;
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            let _ = tx.blocking_send(Err(err));
                            break;
                        }
                    }
                }
            })?;
        Ok(Self { rx })
    }

    async fn recv(&mut self) -> Option<std::io::Result<Vec<u8>>> {
        self.rx.recv().await
    }
}

/// Unix console plumbing: Unix-domain socket, termios raw mode, `SIGWINCH`.
#[cfg(unix)]
mod console {
    use std::path::Path;

    use tokio::net::UnixStream;
    use tokio::signal::unix::{signal, Signal, SignalKind};

    pub async fn connect(path: &Path) -> std::io::Result<UnixStream> {
        UnixStream::connect(path).await
    }

    pub fn terminal_size() -> Option<(u16, u16)> {
        let mut size: libc::winsize = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size) };
        (rc == 0 && size.ws_col > 0 && size.ws_row > 0).then_some((size.ws_col, size.ws_row))
    }

    /// Puts stdin into raw mode for the client's lifetime; restores the original termios on drop
    /// so the user's shell is never left raw, whichever way the loop exits.
    pub struct RawModeGuard {
        original: libc::termios,
        restored: std::sync::atomic::AtomicBool,
    }

    impl RawModeGuard {
        pub fn enable() -> std::io::Result<RawModeGuard> {
            let mut original: libc::termios = unsafe { std::mem::zeroed() };
            if unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut original) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut raw = original;
            unsafe { libc::cfmakeraw(&mut raw) };
            if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let _ = super::write_raw_mode_enter(&mut std::io::stdout().lock());
            Ok(RawModeGuard {
                original,
                restored: std::sync::atomic::AtomicBool::new(false),
            })
        }

        pub fn is_restored(&self) -> bool {
            self.restored.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub fn restore(&self) {
            if self
                .restored
                .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return;
            }
            let _ = super::write_raw_mode_exit(&mut std::io::stdout().lock());
            unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.original) };
        }
    }

    impl Drop for RawModeGuard {
        fn drop(&mut self) {
            self.restore();
        }
    }

    /// Resolves each time the terminal emulator reports a window-size change.
    pub struct ResizeWatch {
        winch: Signal,
    }

    impl ResizeWatch {
        pub fn new() -> std::io::Result<ResizeWatch> {
            Ok(ResizeWatch {
                winch: signal(SignalKind::window_change())?,
            })
        }

        pub async fn changed(&mut self) {
            if self.winch.recv().await.is_none() {
                // The signal stream closed; resizes can no longer be observed, so never wake.
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Windows console plumbing: named pipe, virtual-terminal console modes, size polling.
#[cfg(windows)]
mod console {
    use std::path::Path;
    use std::time::Duration;

    use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient};
    use windows_sys::Win32::Foundation::{ERROR_PIPE_BUSY, HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Console::{
        GetConsoleMode, GetConsoleScreenBufferInfo, GetStdHandle, SetConsoleMode, CONSOLE_MODE,
        CONSOLE_SCREEN_BUFFER_INFO, DISABLE_NEWLINE_AUTO_RETURN, ENABLE_ECHO_INPUT,
        ENABLE_LINE_INPUT, ENABLE_PROCESSED_INPUT, ENABLE_PROCESSED_OUTPUT,
        ENABLE_VIRTUAL_TERMINAL_INPUT, ENABLE_VIRTUAL_TERMINAL_PROCESSING, STD_INPUT_HANDLE,
        STD_OUTPUT_HANDLE,
    };

    /// How long to keep retrying a pipe whose instances are all mid-accept. The daemon creates
    /// the next instance as soon as it accepts the previous one, so this is a short window.
    const PIPE_BUSY_RETRY_BUDGET: Duration = Duration::from_secs(2);
    const PIPE_BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(50);

    pub async fn connect(path: &Path) -> std::io::Result<NamedPipeClient> {
        let deadline = std::time::Instant::now() + PIPE_BUSY_RETRY_BUDGET;
        loop {
            match ClientOptions::new().open(path) {
                Ok(client) => return Ok(client),
                Err(e)
                    if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
                        && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(PIPE_BUSY_RETRY_INTERVAL).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn std_handle(which: u32) -> std::io::Result<HANDLE> {
        let handle = unsafe { GetStdHandle(which) };
        if handle == INVALID_HANDLE_VALUE || handle.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        Ok(handle)
    }

    fn console_mode(handle: HANDLE) -> std::io::Result<CONSOLE_MODE> {
        let mut mode: CONSOLE_MODE = 0;
        if unsafe { GetConsoleMode(handle, &mut mode) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(mode)
    }

    fn set_console_mode(handle: HANDLE, mode: CONSOLE_MODE) -> std::io::Result<()> {
        if unsafe { SetConsoleMode(handle, mode) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    /// Terminal order (columns, rows) of the visible console window — the ConPTY the daemon
    /// owns must match this, not the (larger) scrollback buffer.
    pub fn terminal_size() -> Option<(u16, u16)> {
        let handle = std_handle(STD_OUTPUT_HANDLE).ok()?;
        let mut info: CONSOLE_SCREEN_BUFFER_INFO = unsafe { std::mem::zeroed() };
        if unsafe { GetConsoleScreenBufferInfo(handle, &mut info) } == 0 {
            return None;
        }
        let cols = i32::from(info.srWindow.Right) - i32::from(info.srWindow.Left) + 1;
        let rows = i32::from(info.srWindow.Bottom) - i32::from(info.srWindow.Top) + 1;
        (cols > 0 && rows > 0).then(|| (cols as u16, rows as u16))
    }

    /// The console-mode equivalent of termios raw mode: stdin stops cooking lines, echoing, and
    /// turning Ctrl-C into a signal (every key reaches the harness as VT input bytes), and stdout
    /// renders the ConPTY's VT output. Both
    /// original modes are restored on drop.
    pub struct RawModeGuard {
        // Raw console handles are `*mut c_void`; kept as integers so the guard stays `Send`
        // across the relay loop's awaits.
        stdin: usize,
        stdout: usize,
        stdin_mode: CONSOLE_MODE,
        stdout_mode: CONSOLE_MODE,
        restored: std::sync::atomic::AtomicBool,
    }

    impl RawModeGuard {
        pub fn enable() -> std::io::Result<RawModeGuard> {
            let stdin = std_handle(STD_INPUT_HANDLE)?;
            let stdout = std_handle(STD_OUTPUT_HANDLE)?;
            let stdin_mode = console_mode(stdin)?;
            let stdout_mode = console_mode(stdout)?;

            let raw_in = (stdin_mode
                & !(ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT))
                | ENABLE_VIRTUAL_TERMINAL_INPUT;
            set_console_mode(stdin, raw_in)?;
            let raw_out = stdout_mode
                | ENABLE_PROCESSED_OUTPUT
                | ENABLE_VIRTUAL_TERMINAL_PROCESSING
                | DISABLE_NEWLINE_AUTO_RETURN;
            if let Err(e) = set_console_mode(stdout, raw_out) {
                let _ = set_console_mode(stdin, stdin_mode);
                return Err(e);
            }
            let _ = super::write_raw_mode_enter(&mut std::io::stdout().lock());
            Ok(RawModeGuard {
                stdin: stdin as usize,
                stdout: stdout as usize,
                stdin_mode,
                stdout_mode,
                restored: std::sync::atomic::AtomicBool::new(false),
            })
        }

        pub fn is_restored(&self) -> bool {
            self.restored.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub fn restore(&self) {
            if self
                .restored
                .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return;
            }
            let _ = super::write_raw_mode_exit(&mut std::io::stdout().lock());
            let _ = set_console_mode(self.stdin as HANDLE, self.stdin_mode);
            let _ = set_console_mode(self.stdout as HANDLE, self.stdout_mode);
        }
    }

    impl Drop for RawModeGuard {
        fn drop(&mut self) {
            self.restore();
        }
    }

    /// Resolves each time the sampled console window size differs from the last sample.
    pub struct ResizeWatch {
        poll: super::PolledResize,
    }

    impl ResizeWatch {
        pub fn new() -> std::io::Result<ResizeWatch> {
            Ok(ResizeWatch {
                poll: super::PolledResize::new(terminal_size),
            })
        }

        pub async fn changed(&mut self) {
            self.poll.changed().await;
        }
    }
}

/// Polling is shared with portable tests so cancellation by busy relay branches is exercised.
#[cfg(any(windows, test))]
struct PolledResize {
    sample: fn() -> Option<(u16, u16)>,
    last: Option<(u16, u16)>,
    ticks: tokio::time::Interval,
}

#[cfg(any(windows, test))]
impl PolledResize {
    fn new(sample: fn() -> Option<(u16, u16)>) -> Self {
        let period = std::time::Duration::from_millis(250);
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            sample,
            last: sample(),
            ticks,
        }
    }

    async fn changed(&mut self) {
        loop {
            // Interval::tick is cancellation-safe: output/input activity cannot reset the
            // next sample deadline when the relay drops this changed() future.
            self.ticks.tick().await;
            let now = (self.sample)();
            if now.is_some() && now != self.last {
                self.last = now;
                return;
            }
        }
    }
}

#[path = "../../../tests/unit/terminal_client.rs"]
mod tests;

#[cfg(not(any(unix, windows)))]
mod console {
    use std::path::Path;

    fn unsupported() -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "the raw-pty terminal client requires Unix sockets or Windows named pipes",
        )
    }

    pub async fn connect(_path: &Path) -> std::io::Result<tokio::io::DuplexStream> {
        Err(unsupported())
    }

    pub fn terminal_size() -> Option<(u16, u16)> {
        None
    }

    pub struct RawModeGuard;

    impl RawModeGuard {
        pub fn enable() -> std::io::Result<RawModeGuard> {
            Err(unsupported())
        }

        pub fn restore(&self) {}
    }

    pub struct ResizeWatch;

    impl ResizeWatch {
        pub fn new() -> std::io::Result<ResizeWatch> {
            Err(unsupported())
        }

        pub async fn changed(&mut self) {
            std::future::pending::<()>().await
        }
    }
}

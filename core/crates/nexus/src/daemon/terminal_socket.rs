//! Local terminal byte side-channel for web terminal attach.
//!
//! PTY bytes are not durable bus/store data, so gateway websocket code dials this local socket
//! (Unix domain socket on Unix, named pipe on Windows) and relays framed terminal bytes to/from the
//! runtime's [`nexus_pty::TerminalBackend`]. The daemon owns the backend; the gateway owns network
//! auth and websocket framing.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus_contracts::SessionId;
use nexus_pty::TerminalBackend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(windows)]
use tokio::net::windows::named_pipe::{NamedPipeServer, PipeMode, ServerOptions};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

mod input_classifier;
use input_classifier::is_key_bearing;

/// Outcome of intercepting a terminal client's Ctrl+C (`0x03`) byte (T-219).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CtrlCOutcome {
    /// The agent had an active turn and its safe harness interrupt (never raw `0x03`) was sent.
    Interrupted,
    /// Ctrl+C was swallowed to avoid killing the vendor CLI; `notice` is emitted via OSC.
    Held { notice: String },
}

/// Per-session policy deciding whether a terminal Ctrl+C (`0x03`) interrupts an active turn or is
/// held with a viewer notice. Raw `0x03` is never forwarded to the agent PTY.
#[async_trait::async_trait]
pub trait CtrlCInterruptGuard: Send + Sync {
    async fn handle_ctrl_c(&self, session: &SessionId) -> CtrlCOutcome;
}

/// Default fail-closed guard when no turn-state owner is attached: swallows `0x03` and reports
/// that Ctrl+C was held so an unguarded terminal attach can never kill a vendor CLI.
struct HoldCtrlCGuard;

#[async_trait::async_trait]
impl CtrlCInterruptGuard for HoldCtrlCGuard {
    async fn handle_ctrl_c(&self, _session: &SessionId) -> CtrlCOutcome {
        CtrlCOutcome::Held {
            notice: "Ctrl+C held: agent is idle (swallowed to avoid exiting agent)".into(),
        }
    }
}

const FRAME_AUTH: u8 = 0x01;
const FRAME_READ_DRAFTS: u8 = 0x04;
const FRAME_INPUT: u8 = 0x02;
const FRAME_RESIZE: u8 = 0x03;
const FRAME_HELLO: u8 = 0x10;
const FRAME_OUTPUT: u8 = 0x11;
const FRAME_ERROR: u8 = 0x7f;
const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
const AUTH_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const ATTACH_BACKEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Local terminal socket endpoint for one PTY-backed runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalSocketEndpoint {
    /// Nexus session id this endpoint is bound to.
    pub session_id: SessionId,
    /// Local endpoint path the gateway should dial.
    ///
    /// Unix builds use a filesystem Unix-domain socket. Windows builds use a named-pipe path such
    /// as `\\.\pipe\nexus-terminal-...`.
    pub path: PathBuf,
    /// Bearer token expected as the first `Auth` frame on the socket.
    pub token: String,
}

/// Framed protocol carried over the local terminal socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalFrame {
    /// First client frame. Must match [`TerminalSocketEndpoint::token`].
    Auth(String),
    /// Authenticated, read-only connection for operator draft recovery.
    ReadSavedDrafts(String),
    /// Daemon -> client identity proof sent immediately after successful auth.
    Hello { session_id: String },
    /// Client -> daemon terminal input bytes.
    Input(Vec<u8>),
    /// Daemon -> client terminal output bytes.
    Output(Vec<u8>),
    /// Client -> daemon terminal resize control. Terminal order: columns, rows.
    Resize { cols: u16, rows: u16 },
    /// Daemon -> client terminal/socket error.
    Error(String),
}

/// Write one terminal protocol frame.
pub async fn write_terminal_frame<W>(writer: &mut W, frame: TerminalFrame) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let (kind, payload) = encode_frame(frame);
    writer.write_u8(kind).await?;
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    writer.flush().await
}

/// Read one terminal protocol frame.
pub async fn read_terminal_frame<R>(reader: &mut R) -> std::io::Result<TerminalFrame>
where
    R: AsyncRead + Unpin,
{
    let kind = reader.read_u8().await?;
    let len = reader.read_u32().await? as usize;
    if len > MAX_FRAME_LEN {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("terminal frame too large: {len}"),
        ));
    }
    let mut payload = vec![0; len];
    reader.read_exact(&mut payload).await?;
    decode_frame(kind, payload)
}

/// Registry of per-session terminal sockets. Cloned supervisors share the same socket map.
#[derive(Default, Clone)]
pub struct TerminalSocketRegistry {
    sockets: Arc<Mutex<HashMap<SessionId, TerminalSocketHandle>>>,
}

impl TerminalSocketRegistry {
    /// Bind a terminal backend to a fresh local socket for `session` using the default fail-closed
    /// Ctrl+C guard (swallows `0x03` and reports that it was held).
    pub fn bind(
        &self,
        session: SessionId,
        backend: Arc<dyn TerminalBackend>,
    ) -> Result<TerminalSocketEndpoint, String> {
        self.bind_with_ctrl_c_guard(session, backend, Arc::new(HoldCtrlCGuard))
    }

    /// Bind a terminal backend to a fresh local socket for `session` with an explicit Ctrl+C
    /// interrupt guard that checks live agent turn state before allowing an interrupt.
    pub fn bind_with_ctrl_c_guard(
        &self,
        session: SessionId,
        backend: Arc<dyn TerminalBackend>,
        ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    ) -> Result<TerminalSocketEndpoint, String> {
        self.unbind(&session);
        let path = terminal_socket_path(&session);
        cleanup_terminal_socket_path(&path);
        let endpoint = TerminalSocketEndpoint {
            session_id: session.clone(),
            path: path.clone(),
            token: Uuid::new_v4().to_string(),
        };
        let token = endpoint.token.clone();
        let (active, active_rx) = watch::channel(true);
        let task = spawn_terminal_socket(
            path.clone(),
            session.clone(),
            token,
            backend.clone(),
            ctrl_c_guard,
            active_rx,
        )
        .map_err(|e| format!("bind terminal socket {}: {e}", path.display()))?;
        write_terminal_endpoint_manifest(&session, &endpoint);
        self.sockets.lock().unwrap().insert(
            session,
            TerminalSocketHandle {
                endpoint: endpoint.clone(),
                backend,
                active,
                task,
            },
        );
        Ok(endpoint)
    }

    /// Return the endpoint for a bound terminal backend.
    pub fn endpoint(&self, session: &SessionId) -> Option<TerminalSocketEndpoint> {
        self.sockets
            .lock()
            .unwrap()
            .get(session)
            .map(|handle| handle.endpoint.clone())
    }

    /// Read key-only history from the active binding. An unbound screen can outlive its socket.
    pub fn key_input_snapshot(&self, session: &SessionId) -> Option<(u64, Option<Instant>)> {
        self.sockets
            .lock()
            .unwrap()
            .get(session)
            .and_then(|handle| handle.backend.key_input_snapshot())
    }

    /// Return the active waiting-delivery / draft-restore notice for a bound terminal session.
    pub fn waiting_delivery_notice(&self, session: &SessionId) -> Option<String> {
        self.sockets
            .lock()
            .unwrap()
            .get(session)
            .and_then(|handle| handle.backend.waiting_delivery_notice())
    }

    /// Remove one terminal socket and stop accepting new terminal clients.
    pub fn unbind(&self, session: &SessionId) {
        remove_terminal_endpoint_manifest(session);
        self.sockets.lock().unwrap().remove(session);
    }

    pub(crate) fn current_backend(&self, session: &SessionId) -> Option<Arc<dyn TerminalBackend>> {
        self.sockets
            .lock()
            .unwrap()
            .get(session)
            .map(|handle| Arc::clone(&handle.backend))
    }

    /// Conditionally remove `session`'s terminal socket only if its backend matches `expected`.
    /// Leaves any replacement binding's socket and manifest intact.
    pub(crate) fn unbind_if_same(
        &self,
        session: &SessionId,
        expected: &Arc<dyn TerminalBackend>,
    ) -> bool {
        let removed = {
            let mut sockets = self.sockets.lock().unwrap();
            if sockets
                .get(session)
                .is_some_and(|handle| Arc::ptr_eq(&handle.backend, expected))
            {
                sockets.remove(session).is_some()
            } else {
                false
            }
        };
        if removed {
            remove_terminal_endpoint_manifest(session);
        }
        removed
    }

    /// Remove every terminal socket. Used during supervisor shutdown.
    pub fn clear(&self) {
        let sessions: Vec<SessionId> = self.sockets.lock().unwrap().keys().cloned().collect();
        for session in &sessions {
            remove_terminal_endpoint_manifest(session);
        }
        self.sockets.lock().unwrap().clear();
    }
}

/// Directory holding per-session terminal endpoint manifests.
///
/// The daemon writes `{session_id, path, token}` here at bind time so LOCAL same-user tooling (the store-backed
/// `nexus attach`/`pty-attach` CLI) can dial a raw daemon-owned PTY without a daemon RPC. Files are
/// 0600 in `~/.nexus` (same trust domain as the client keys stored there);
/// `NEXUS_TERMINAL_MANIFEST_DIR` overrides for tests.
pub fn terminal_endpoint_manifest_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("NEXUS_TERMINAL_MANIFEST_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    nexus_common::resolve_nexus_home().join("terminal-endpoints")
}

/// Manifest path for one session's terminal endpoint.
pub fn terminal_endpoint_manifest_path(session: &SessionId) -> PathBuf {
    terminal_endpoint_manifest_dir().join(format!("{}.json", safe_session_id(session)))
}

/// Read a session's endpoint manifest, if the daemon currently exposes its terminal socket.
pub fn read_terminal_endpoint_manifest(session: &SessionId) -> Option<TerminalSocketEndpoint> {
    let raw = std::fs::read_to_string(terminal_endpoint_manifest_path(session)).ok()?;
    let value: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let manifest_session = value.get("session_id")?.as_str()?;
    if manifest_session != session.0 {
        return None;
    }
    let path = value.get("path")?.as_str()?;
    let token = value.get("token")?.as_str()?;
    Some(TerminalSocketEndpoint {
        session_id: session.clone(),
        path: PathBuf::from(path),
        token: token.to_string(),
    })
}

fn write_terminal_endpoint_manifest(session: &SessionId, endpoint: &TerminalSocketEndpoint) {
    let dir = terminal_endpoint_manifest_dir();
    if let Err(error) = std::fs::create_dir_all(&dir) {
        tracing::warn!(
            event = "daemon.ipc.error",
            session_id = %session.0,
            path = %dir.display(),
            %error,
            "failed to create terminal endpoint manifest directory"
        );
        return;
    }
    let manifest = serde_json::json!({
        "session_id": session.0,
        "path": endpoint.path.to_string_lossy(),
        "token": endpoint.token,
    });
    let path = terminal_endpoint_manifest_path(session);
    let tmp_path = dir.join(format!(
        ".{}.{}.{}.tmp",
        safe_session_id(session),
        std::process::id(),
        Uuid::new_v4()
    ));
    let payload = manifest.to_string();
    let write_res: std::io::Result<()> = (|| {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(payload.as_bytes())?;
        file.flush()?;
        drop(file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp_path, &path)
    })();
    if let Err(error) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        tracing::warn!(
            event = "daemon.ipc.error",
            session_id = %session.0,
            path = %path.display(),
            %error,
            "failed to write terminal endpoint manifest atomically"
        );
    }
}

fn remove_terminal_endpoint_manifest(session: &SessionId) {
    let _ = std::fs::remove_file(terminal_endpoint_manifest_path(session));
}

/// Process-wide lock for tests that mutate `NEXUS_TERMINAL_MANIFEST_DIR` (env is global).
///
/// Delegates to the CLI ambient env-test lock so terminal-manifest tests serialize with identity
/// env tests instead of maintaining a second lock.
pub fn manifest_env_lock() -> &'static std::sync::Mutex<()> {
    &crate::cli::ambient::ENV_TEST_LOCK
}

struct TerminalSocketHandle {
    endpoint: TerminalSocketEndpoint,
    backend: Arc<dyn TerminalBackend>,
    active: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Drop for TerminalSocketHandle {
    fn drop(&mut self) {
        let _ = self.active.send(false);
        self.task.abort();
        cleanup_terminal_socket_path(&self.endpoint.path);
    }
}

#[cfg(unix)]
fn spawn_terminal_socket(
    path: PathBuf,
    session: SessionId,
    token: String,
    backend: Arc<dyn TerminalBackend>,
    ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    binding_active: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = UnixListener::bind(&path)?;
    Ok(tokio::spawn(serve_terminal_socket(
        listener,
        session,
        token,
        backend,
        ctrl_c_guard,
        binding_active,
    )))
}

#[cfg(unix)]
async fn serve_terminal_socket(
    listener: UnixListener,
    session: SessionId,
    token: String,
    backend: Arc<dyn TerminalBackend>,
    ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    binding_active: watch::Receiver<bool>,
) {
    loop {
        let Ok((stream, _addr)) = listener.accept().await else {
            break;
        };
        let session = session.clone();
        let token = token.clone();
        let backend = backend.clone();
        let ctrl_c_guard = ctrl_c_guard.clone();
        let binding_active = binding_active.clone();
        tokio::spawn(async move {
            let _ = handle_terminal_client(
                stream,
                session,
                token,
                backend,
                ctrl_c_guard,
                binding_active,
            )
            .await;
        });
    }
}

#[cfg(windows)]
fn spawn_terminal_socket(
    path: PathBuf,
    session: SessionId,
    token: String,
    backend: Arc<dyn TerminalBackend>,
    ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    binding_active: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let pipe_name = path.to_string_lossy().into_owned();
    let first_server = ServerOptions::new()
        .pipe_mode(PipeMode::Byte)
        .first_pipe_instance(true)
        .create(&pipe_name)?;
    Ok(tokio::spawn(serve_terminal_pipe(
        pipe_name,
        session,
        token,
        backend,
        ctrl_c_guard,
        binding_active,
        first_server,
    )))
}

#[cfg(windows)]
async fn serve_terminal_pipe(
    pipe_name: String,
    session: SessionId,
    token: String,
    backend: Arc<dyn TerminalBackend>,
    ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    binding_active: watch::Receiver<bool>,
    mut server: NamedPipeServer,
) {
    loop {
        if server.connect().await.is_err() {
            break;
        }
        let connected = server;
        let next = match ServerOptions::new()
            .pipe_mode(PipeMode::Byte)
            .create(&pipe_name)
        {
            Ok(next) => next,
            Err(_) => {
                let session = session.clone();
                let token = token.clone();
                let backend = backend.clone();
                let ctrl_c_guard = ctrl_c_guard.clone();
                let binding_active = binding_active.clone();
                tokio::spawn(async move {
                    let _ = handle_terminal_client(
                        connected,
                        session,
                        token,
                        backend,
                        ctrl_c_guard,
                        binding_active,
                    )
                    .await;
                });
                break;
            }
        };
        let session = session.clone();
        let token = token.clone();
        let backend = backend.clone();
        let ctrl_c_guard = ctrl_c_guard.clone();
        let binding_active = binding_active.clone();
        tokio::spawn(async move {
            let _ = handle_terminal_client(
                connected,
                session,
                token,
                backend,
                ctrl_c_guard,
                binding_active,
            )
            .await;
        });
        server = next;
    }
}

async fn wait_binding_retired(binding_active: &mut watch::Receiver<bool>) {
    if !*binding_active.borrow() {
        return;
    }
    loop {
        if binding_active.changed().await.is_err() {
            return;
        }
        if !*binding_active.borrow_and_update() {
            return;
        }
    }
}

async fn handle_terminal_client<S>(
    mut stream: S,
    session: SessionId,
    token: String,
    backend: Arc<dyn TerminalBackend>,
    ctrl_c_guard: Arc<dyn CtrlCInterruptGuard>,
    mut binding_active: watch::Receiver<bool>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    use tokio::io::split;

    let auth_frame = tokio::select! {
        biased;
        () = wait_binding_retired(&mut binding_active) => {
            let _ = write_terminal_frame(&mut stream, TerminalFrame::Error("terminal session closed".into())).await;
            return Ok(());
        }
        res = tokio::time::timeout(AUTH_HANDSHAKE_TIMEOUT, read_terminal_frame(&mut stream)) => res,
    };
    let read_drafts = match auth_frame {
        Ok(Ok(TerminalFrame::Auth(got))) if got == token => false,
        Ok(Ok(TerminalFrame::ReadSavedDrafts(got))) if got == token => true,
        Err(_) => {
            let _ = write_terminal_frame(&mut stream, TerminalFrame::Error("auth timeout".into()))
                .await;
            return Ok(());
        }
        Ok(Ok(_)) | Ok(Err(_)) => {
            let _ = write_terminal_frame(&mut stream, TerminalFrame::Error("unauthorized".into()))
                .await;
            return Ok(());
        }
    };

    write_terminal_frame(
        &mut stream,
        TerminalFrame::Hello {
            session_id: session.0.clone(),
        },
    )
    .await?;

    if read_drafts {
        let drafts = serde_json::to_vec(&backend.saved_drafts())?;
        return write_terminal_frame(&mut stream, TerminalFrame::Output(drafts)).await;
    }

    // Size and delivery notices must already be observed while the seed is captured.
    let mut size_reader = backend.subscribe_size();
    let mut notice_reader = backend.subscribe_waiting_delivery_notice();
    let attach_backend = backend.clone();
    let attach_res = tokio::time::timeout(
        ATTACH_BACKEND_TIMEOUT,
        tokio::task::spawn_blocking(move || attach_backend.attach_with_snapshot()),
    )
    .await;
    let (attached, initial_snapshot) = match attach_res {
        Ok(Ok(Ok(attached))) => attached,
        Err(_) => {
            return write_terminal_frame(
                &mut stream,
                TerminalFrame::Error("terminal backend timed out during attach".into()),
            )
            .await;
        }
        Ok(Ok(Err(_))) | Ok(Err(_)) => {
            return write_terminal_frame(
                &mut stream,
                TerminalFrame::Error("terminal screen unavailable".into()),
            )
            .await;
        }
    };
    let terminal_writer = attached.writer.clone();
    let resize_backend = backend.clone();
    let mut terminal_reader = attached.reader;
    let (mut socket_reader, mut socket_writer) = split(stream);

    // A fresh attach starts from a coherent screen, not a mid-stream byte tap: declare the
    // authoritative pty size (a Resize frame daemon->client; legacy clients ignore it), then
    // one repaint burst captured atomically with its reader. The reader begins strictly after
    // this seed; no queued output is drained, guessed to be redundant or replayed twice.
    if let Some(snapshot) = initial_snapshot {
        let declared_size = write_terminal_frame(
            &mut socket_writer,
            TerminalFrame::Resize {
                cols: snapshot.cols,
                rows: snapshot.rows,
            },
        )
        .await;
        if declared_size.is_err()
            || write_terminal_frame(&mut socket_writer, TerminalFrame::Output(snapshot.bytes))
                .await
                .is_err()
        {
            return Ok(());
        }
    } else if backend.requires_initial_snapshot() {
        return write_terminal_frame(
            &mut socket_writer,
            TerminalFrame::Error("terminal screen unavailable".into()),
        )
        .await;
    }

    if let Some(notice) = backend.waiting_delivery_notice() {
        if write_terminal_frame(
            &mut socket_writer,
            TerminalFrame::Output(format_terminal_notice_osc(Some(&notice))),
        )
        .await
        .is_err()
        {
            return Ok(());
        }
    }

    // One forwarding task per client: live output bytes, winsize changes made by ANY viewer,
    // plus non-intrusive OSC delivery-waiting / draft-restore notices (sent ONLY to attached
    // Local viewer-only notices (e.g. held Ctrl+C) are sent through `output_task` so
    // `socket_writer` stays single-owner.
    let (local_notice_tx, mut local_notice_rx) = mpsc::channel::<Vec<u8>>(16);

    // viewers, never to the agent PTY stdin).
    let mut output_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                output = terminal_reader.recv() => match output {
                    Ok(bytes) => {
                        if write_terminal_frame(&mut socket_writer, TerminalFrame::Output(bytes))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // A missing raw prefix can contain arbitrary VT parser state. Never
                        // paint later bytes over that gap; the client needs a fresh seed.
                        let _ = write_terminal_frame(
                            &mut socket_writer,
                            TerminalFrame::Error("terminal output lost; reconnect for a coherent screen".into()),
                        ).await;
                        let _ = socket_writer.shutdown().await;
                        break;
                    },
                    Err(broadcast::error::RecvError::Closed) => {
                        let _ = socket_writer.shutdown().await;
                        break;
                    }
                },
                (cols, rows) = recv_size(&mut size_reader) => {
                    if write_terminal_frame(
                        &mut socket_writer,
                        TerminalFrame::Resize { cols, rows },
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
                notice = recv_notice(&mut notice_reader) => {
                    if write_terminal_frame(
                        &mut socket_writer,
                        TerminalFrame::Output(format_terminal_notice_osc(notice.as_deref())),
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
                Some(osc_bytes) = local_notice_rx.recv() => {
                    if write_terminal_frame(&mut socket_writer, TerminalFrame::Output(osc_bytes))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });

    let mut output_finished = false;
    loop {
        let received = tokio::select! {
            biased;
            _ = &mut output_task => {
                output_finished = true;
                break;
            }
            _ = wait_binding_retired(&mut binding_active) => break,
            frame = read_terminal_frame(&mut socket_reader) => frame,
        };
        let frame = match received {
            Ok(frame) => frame,
            Err(_) => break,
        };
        match frame {
            TerminalFrame::Input(bytes) => {
                forward_attached_input(
                    bytes,
                    &session,
                    &resize_backend,
                    &terminal_writer,
                    &ctrl_c_guard,
                    &binding_active,
                    &local_notice_tx,
                    PRE_ENTER_GATE_MAX_WAIT,
                )
                .await;
            }
            TerminalFrame::Resize { cols, rows } => {
                let backend = resize_backend.clone();
                let _ = tokio::task::spawn_blocking(move || backend.resize(cols, rows)).await;
            }
            TerminalFrame::Auth(_)
            | TerminalFrame::ReadSavedDrafts(_)
            | TerminalFrame::Hello { .. }
            | TerminalFrame::Output(_)
            | TerminalFrame::Error(_) => {
                // Ignore client frames that are not meaningful after auth.
            }
        }
    }
    if !output_finished {
        output_task.abort();
        let _ = output_task.await;
    }
    Ok(())
}

const PRE_ENTER_GATE_MAX_WAIT: Duration = Duration::from_secs(3);

/// Relay one attached terminal input frame through the key fence, pre-Enter paste gate, and
/// Ctrl+C guard before writing bytes into the PTY.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn forward_attached_input(
    bytes: Vec<u8>,
    session: &SessionId,
    backend: &Arc<dyn TerminalBackend>,
    writer: &nexus_pty::ByteWriter,
    ctrl_c_guard: &Arc<dyn CtrlCInterruptGuard>,
    binding_active: &watch::Receiver<bool>,
    local_notice_tx: &mpsc::Sender<Vec<u8>>,
    max_gate_wait: Duration,
) {
    if !bytes.is_empty() {
        backend.record_human_input();
    }
    let key_bearing = is_key_bearing(&bytes);
    if !bytes.contains(&0x03) {
        if key_bearing {
            write_attached_key_bytes(bytes, backend, writer, max_gate_wait).await;
        } else {
            let writer = writer.clone();
            let _ = tokio::task::spawn_blocking(move || writer.write_bytes(&bytes)).await;
        }
        return;
    }

    {
        let fence_backend = backend.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let fence = fence_backend.key_write_fence();
            let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
            if key_bearing {
                fence_backend.record_key_input();
            }
            fence_backend.revoke_pre_enter_paste();
        })
        .await;
    }

    // Intercept every raw Ctrl+C (0x03) byte before it can reach the vendor CLI
    // PTY (T-219). Non-0x03 bytes in the same frame still pass through in order.
    for (idx, chunk) in bytes.split(|&b| b == 0x03).enumerate() {
        if idx > 0 {
            if !*binding_active.borrow() {
                let _ = local_notice_tx.try_send(format_terminal_notice_osc(Some(
                    "Ctrl+C held: terminal binding retired (swallowed)",
                )));
            } else if let CtrlCOutcome::Held { notice } = ctrl_c_guard.handle_ctrl_c(session).await
            {
                let _ = local_notice_tx.try_send(format_terminal_notice_osc(Some(&notice)));
            }
        }
        if !chunk.is_empty() {
            let owned = chunk.to_vec();
            let chunk_writer = writer.clone();
            let chunk_backend = backend.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let fence = chunk_backend.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                chunk_backend.record_key_input();
                chunk_backend.revoke_pre_enter_paste();
                chunk_writer.write_bytes(&owned)
            })
            .await;
        }
    }
}

/// Write key-bearing attached bytes under `key_write_fence`, waiting cleanly for any active
/// pre-Enter paste gate up to `max_gate_wait` and revoking timed-out or replacement gates under
/// the fence before bytes hit the PTY.
pub(crate) async fn write_attached_key_bytes(
    bytes: Vec<u8>,
    backend: &Arc<dyn TerminalBackend>,
    writer: &nexus_pty::ByteWriter,
    max_gate_wait: Duration,
) {
    // A keystroke is recorded and written under the key fence, so a key-fenced
    // daemon write (the bus Enter) either sees it first or lands before it.
    let deadline = Instant::now() + max_gate_wait;
    loop {
        let step_backend = backend.clone();
        let step_writer = writer.clone();
        let step_bytes = bytes.clone();
        let wait = tokio::task::spawn_blocking(move || {
            let fence = step_backend.key_write_fence();
            let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
            step_backend.record_key_input();
            if let Some(gate) = step_backend.intercept_pre_enter_paste() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    gate.revoke();
                    step_backend.revoke_pre_enter_paste();
                    let _ = step_writer.write_bytes(&step_bytes);
                    return None;
                }
                return Some((gate, remaining));
            }
            let _ = step_writer.write_bytes(&step_bytes);
            None
        })
        .await
        .ok()
        .flatten();

        let Some((gate, remaining)) = wait else {
            break;
        };
        if !gate.wait_released(remaining).await {
            let flush_backend = backend.clone();
            let flush_writer = writer.clone();
            let flush_bytes = bytes;
            let _ = tokio::task::spawn_blocking(move || {
                let fence = flush_backend.key_write_fence();
                let _fence = fence.as_ref().map(|fence| fence.lock().unwrap());
                flush_backend.record_key_input();
                gate.revoke();
                flush_backend.revoke_pre_enter_paste();
                let _ = flush_writer.write_bytes(&flush_bytes);
            })
            .await;
            break;
        }
    }
}

/// Await the next winsize change. Backends without size tracking (`None`) — and a closed
/// channel after a rebind — pend forever, so the select loop follows output only.
async fn recv_size(reader: &mut Option<broadcast::Receiver<(u16, u16)>>) -> (u16, u16) {
    loop {
        match reader {
            Some(rx) => match rx.recv().await {
                Ok(size) => return size,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => *reader = None,
            },
            None => std::future::pending::<()>().await,
        }
    }
}

/// Await the next waiting-delivery notice transition.
async fn recv_notice(reader: &mut Option<broadcast::Receiver<Option<String>>>) -> Option<String> {
    loop {
        match reader {
            Some(rx) => match rx.recv().await {
                Ok(notice) => return notice,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => *reader = None,
            },
            None => std::future::pending::<()>().await,
        }
    }
}

/// Format a non-intrusive OSC 0 (window/tab title) + OSC 9 (terminal notification) sequence for
/// attached viewers (WebUI xterm.js and CLI `nexus attach`). Never writes into the terminal cell
/// grid or agent PTY stdin, and strips all control bytes to prevent escape injection.
fn format_terminal_notice_osc(notice: Option<&str>) -> Vec<u8> {
    match notice {
        Some(text) => {
            let clean: String = text
                .chars()
                .map(|ch| if ch.is_control() { ' ' } else { ch })
                .collect();
            let clean = clean.trim();
            format!("\x1b]0;Nexus: {clean}\x07\x1b]9;Nexus: {clean}\x07").into_bytes()
        }
        None => b"\x1b]0;Nexus\x07".to_vec(),
    }
}

fn encode_frame(frame: TerminalFrame) -> (u8, Vec<u8>) {
    match frame {
        TerminalFrame::Auth(token) => (FRAME_AUTH, token.into_bytes()),
        TerminalFrame::ReadSavedDrafts(token) => (FRAME_READ_DRAFTS, token.into_bytes()),
        TerminalFrame::Hello { session_id } => (FRAME_HELLO, session_id.into_bytes()),
        TerminalFrame::Input(bytes) => (FRAME_INPUT, bytes),
        TerminalFrame::Output(bytes) => (FRAME_OUTPUT, bytes),
        TerminalFrame::Resize { cols, rows } => {
            let mut payload = Vec::with_capacity(4);
            payload.extend_from_slice(&cols.to_be_bytes());
            payload.extend_from_slice(&rows.to_be_bytes());
            (FRAME_RESIZE, payload)
        }
        TerminalFrame::Error(message) => (FRAME_ERROR, message.into_bytes()),
    }
}

fn decode_frame(kind: u8, payload: Vec<u8>) -> std::io::Result<TerminalFrame> {
    match kind {
        FRAME_AUTH => Ok(TerminalFrame::Auth(payload_to_string(payload)?)),
        FRAME_READ_DRAFTS => Ok(TerminalFrame::ReadSavedDrafts(payload_to_string(payload)?)),
        FRAME_HELLO => Ok(TerminalFrame::Hello {
            session_id: payload_to_string(payload)?,
        }),
        FRAME_INPUT => Ok(TerminalFrame::Input(payload)),
        FRAME_OUTPUT => Ok(TerminalFrame::Output(payload)),
        FRAME_RESIZE => {
            if payload.len() != 4 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "resize frame must be 4 bytes",
                ));
            }
            Ok(TerminalFrame::Resize {
                cols: u16::from_be_bytes([payload[0], payload[1]]),
                rows: u16::from_be_bytes([payload[2], payload[3]]),
            })
        }
        FRAME_ERROR => Ok(TerminalFrame::Error(payload_to_string(payload)?)),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unknown terminal frame kind: {kind}"),
        )),
    }
}

fn payload_to_string(payload: Vec<u8>) -> std::io::Result<String> {
    String::from_utf8(payload)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))
}

/// Deterministic 12-hex-char fingerprint of a canonicalized `NEXUS_HOME` directory, used to
/// namespace terminal sockets when the home path is too deep for Unix `SUN_LEN` or on Windows
/// named pipes.
pub fn terminal_socket_home_hash(nexus_home: &std::path::Path) -> String {
    let resolved = super::home_isolation::resolve_path_for_boundary(nexus_home);
    let digest = nexus_common::sha256_hex(resolved.to_string_lossy().as_bytes());
    digest.chars().take(12).collect()
}

/// Resolve the terminal socket path scoped to `nexus_home` so two daemons with distinct
/// `NEXUS_HOME` directories can never collide on a shared `/tmp/nexus-terminal-<sid>.sock`.
pub fn terminal_socket_path_for_home(nexus_home: &std::path::Path, session: &SessionId) -> PathBuf {
    let sid = safe_session_id(session);
    let hash = terminal_socket_home_hash(nexus_home);
    #[cfg(windows)]
    {
        return PathBuf::from(format!(r"\\.\pipe\nexus-terminal-{hash}-{sid}"));
    }
    #[cfg(not(windows))]
    {
        const MAX_UNIX_SOCK_BYTES: usize = 96;
        let resolved_home = super::home_isolation::resolve_path_for_boundary(nexus_home);
        let tsock_dir = resolved_home.join("tsock");
        let preferred = tsock_dir.join(format!("{sid}.sock"));
        if preferred.as_os_str().len() <= MAX_UNIX_SOCK_BYTES {
            let _ = std::fs::create_dir_all(&tsock_dir);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&tsock_dir, std::fs::Permissions::from_mode(0o700));
            }
            return preferred;
        }
        let candidate = std::env::temp_dir().join(format!("nexus-t-{hash}-{sid}.sock"));
        if candidate.as_os_str().len() <= MAX_UNIX_SOCK_BYTES {
            return candidate;
        }
        let sid_tag = if sid.len() > 36 {
            nexus_common::sha256_hex(sid.as_bytes())
                .chars()
                .take(24)
                .collect::<String>()
        } else {
            sid
        };
        PathBuf::from("/tmp").join(format!("nexus-t-{hash}-{sid_tag}.sock"))
    }
}

fn terminal_socket_path(session: &SessionId) -> PathBuf {
    terminal_socket_path_for_home(&nexus_common::resolve_nexus_home(), session)
}

#[cfg(unix)]
fn cleanup_terminal_socket_path(path: &PathBuf) {
    let _ = std::fs::remove_file(path);
}

#[cfg(not(unix))]
fn cleanup_terminal_socket_path(_path: &PathBuf) {}

fn safe_session_id(session: &SessionId) -> String {
    session
        .0
        .chars()
        .map(|ch| match ch {
            '/' | ':' | '.' => '-',
            other => other,
        })
        .collect()
}

#[cfg(all(test, unix))]
#[path = "../../tests/unit/terminal_socket.rs"]
mod tests;

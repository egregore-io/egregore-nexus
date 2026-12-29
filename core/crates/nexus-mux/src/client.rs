use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::manifest::{read_manifest, MuxManifest};
use crate::protocol::{
    read_host_frame, read_host_frame_for_version, write_client_frame, ClientFrame, ClientRole,
    HostFrame, ScreenState,
};
use crate::transport::MuxStream;
use crate::{MuxError, LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION};

const CLIENT_OUT_QUEUE_CAP: usize = 2048;
const EVENT_QUEUE_CAP: usize = 4096;

/// Metadata returned in the initial `Hello` frame from `mux-host`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MuxHello {
    pub session_id: String,
    pub protocol_version: u32,
    pub cols: u16,
    pub rows: u16,
    pub child_pid: Option<u32>,
    pub child_alive: bool,
}

/// Sequence-stamped initial snapshot delivered atomically before live `Output` deltas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MuxInitialSnapshot {
    pub seq: u64,
    pub viewer_input_seq: u64,
    pub viewer_key_seq: u64,
    pub cols: u16,
    pub rows: u16,
    pub bytes: Vec<u8>,
}

/// Live events streamed from `mux-host` after the initial snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxStreamEvent {
    Output {
        seq: u64,
        bytes: Vec<u8>,
    },
    Resize {
        cols: u16,
        rows: u16,
    },
    /// Fail-closed notification that a sequence gap was detected and the client must
    /// reconnect for a fresh atomic `Snapshot`.
    Lagged {
        expected: u64,
        got: u64,
    },
    ViewerInput {
        seq: u64,
        key_seq: u64,
        key_bearing: bool,
    },
    Exit {
        exit_code: Option<i32>,
    },
    Error(String),
}

/// Outcome of an atomic host-fenced automated write (`ClientFrame::FencedInput`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FencedInputOutcome {
    pub applied: bool,
    pub viewer_input_seq: u64,
    pub viewer_key_seq: u64,
}

/// Result of probing the canonical `mux-host` endpoint and manifest for a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxOwnerProbe {
    /// Neither canonical socket nor manifest socket has a live listener.
    /// `stale_manifest` is `true` when a manifest file exists on disk so callers can clean it up
    /// only when provably dead.
    NoOwner { stale_manifest: bool },
    /// Both the manifest and a live `Observer` handshake verified ownership for `session_id`.
    LiveVerified {
        manifest: MuxManifest,
        hello: MuxHello,
    },
    /// Canonical socket has a live listener attested to match the valid same-session manifest
    /// (`session_id`, `socket_path`, supported `protocol_version`, kernel peer PID, and live OS
    /// host process), but the `Observer` handshake timed out (e.g. a memory-throttled or wedged
    /// `mux-host`).
    ///
    /// Callers MUST NOT delete the manifest or fork a second `mux-host`. Core surfaces this
    /// state as a read-only seam; any stop or revive policy stays outside core.
    LiveUnresponsive {
        socket_path: String,
        manifest: MuxManifest,
        peer_pid: Option<u32>,
        reason: String,
    },
    /// A live listener or indeterminate socket state exists, or the manifest/handshake could not
    /// be verified as a healthy same-session owner. Callers MUST NOT delete the manifest or fork
    /// a second `mux-host`.
    LiveUnverified {
        socket_path: String,
        manifest: Option<MuxManifest>,
        reason: String,
    },
}

impl MuxOwnerProbe {
    /// Stable snake_case state name for structured diagnostics and external policy seams.
    pub fn state_name(&self) -> &'static str {
        match self {
            Self::NoOwner { .. } => "no_owner",
            Self::LiveVerified { .. } => "live_verified",
            Self::LiveUnresponsive { .. } => "live_unresponsive",
            Self::LiveUnverified { .. } => "live_unverified",
        }
    }

    /// Return the parsed on-disk manifest when one was available during the probe.
    pub fn manifest(&self) -> Option<&MuxManifest> {
        match self {
            Self::NoOwner { .. } => None,
            Self::LiveVerified { manifest, .. } | Self::LiveUnresponsive { manifest, .. } => {
                Some(manifest)
            }
            Self::LiveUnverified { manifest, .. } => manifest.as_ref(),
        }
    }
}

fn classify_timed_out_mux_owner(
    manifest: MuxManifest,
    peer_pid: Option<u32>,
    timeout: Duration,
) -> MuxOwnerProbe {
    let socket_path = manifest.socket_path.clone();
    if let Some(pid) = peer_pid {
        if pid != manifest.pid {
            return MuxOwnerProbe::LiveUnverified {
                socket_path,
                reason: format!(
                    "mux owner probe timed out after {timeout:?} on foreign listener peer_pid={pid} (manifest pid={})",
                    manifest.pid
                ),
                manifest: Some(manifest),
            };
        }
    }
    let attested_live = match nexus_common::process_ids::probe_process_identity(manifest.pid) {
        nexus_common::process_ids::ProcessIdentityProbe::Found(ident) => {
            if !ident.is_live {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path,
                    reason: format!(
                        "mux owner probe timed out after {timeout:?} and manifest pid={} is not live",
                        manifest.pid
                    ),
                    manifest: Some(manifest),
                };
            }
            // On Unix, require kernel peer PID attestation matching manifest.pid so a foreign
            // listener can never spoof an unrelated live PID.
            #[cfg(unix)]
            {
                peer_pid == Some(manifest.pid)
            }
            #[cfg(not(unix))]
            {
                true
            }
        }
        nexus_common::process_ids::ProcessIdentityProbe::NotFound => {
            return MuxOwnerProbe::LiveUnverified {
                socket_path,
                reason: format!(
                    "mux owner probe timed out after {timeout:?} and manifest pid={} was not found",
                    manifest.pid
                ),
                manifest: Some(manifest),
            };
        }
        nexus_common::process_ids::ProcessIdentityProbe::Unavailable(_) => {
            // Non-Linux Unix (e.g. macOS): kernel LOCAL_PEERPID still proves the live socket
            // listener matches manifest.pid.
            peer_pid == Some(manifest.pid)
        }
    };
    if attested_live {
        MuxOwnerProbe::LiveUnresponsive {
            socket_path,
            manifest,
            peer_pid,
            reason: format!("mux owner probe timed out after {timeout:?}"),
        }
    } else {
        MuxOwnerProbe::LiveUnverified {
            socket_path,
            manifest: Some(manifest),
            reason: format!(
                "mux owner probe timed out after {timeout:?} without peer identity attestation"
            ),
        }
    }
}

/// Read-only probe of canonical `mux-host` ownership for `session_id`.
///
/// Never creates, modifies, or deletes any manifest or socket file.
pub async fn probe_canonical_owner(
    nexus_home: &Path,
    session_id: &str,
    timeout: Duration,
) -> MuxOwnerProbe {
    use crate::manifest::{manifest_path, mux_socket_path};
    use crate::transport::{probe_socket_owner, SocketOwnerProbe};

    let deadline = tokio::time::Instant::now() + timeout;
    let canonical_socket = mux_socket_path(nexus_home, session_id);
    let canonical_probe = probe_socket_owner(&canonical_socket);
    let manifest_file = manifest_path(nexus_home, session_id);
    let manifest_exists = std::fs::symlink_metadata(&manifest_file).is_ok();
    let manifest_res = read_manifest(nexus_home, session_id);

    let (manifest, manifest_err) = match manifest_res {
        Ok(Some(m)) => (Some(m), None),
        Ok(None) => (None, None),
        Err(e) => (None, Some(e.to_string())),
    };

    let manifest_sock_probe = manifest.as_ref().and_then(|m| {
        if m.socket_path != canonical_socket {
            Some((m.socket_path.clone(), probe_socket_owner(&m.socket_path)))
        } else {
            None
        }
    });

    match canonical_probe {
        SocketOwnerProbe::Indeterminate(reason) => {
            return MuxOwnerProbe::LiveUnverified {
                socket_path: canonical_socket,
                manifest,
                reason,
            };
        }
        SocketOwnerProbe::NoListener => match manifest_sock_probe {
            None | Some((_, SocketOwnerProbe::NoListener)) => {
                return MuxOwnerProbe::NoOwner {
                    stale_manifest: manifest_exists,
                };
            }
            Some((sock_path, SocketOwnerProbe::Indeterminate(reason))) => {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: sock_path,
                    manifest,
                    reason,
                };
            }
            Some((_sock_path, SocketOwnerProbe::ActiveListener)) => {}
        },
        SocketOwnerProbe::ActiveListener => {
            if let Some((sock_path, sock_probe)) = &manifest_sock_probe {
                let reason = match sock_probe {
                    SocketOwnerProbe::NoListener => format!(
                        "canonical mux socket {canonical_socket} is live while manifest points to dead socket {sock_path}"
                    ),
                    SocketOwnerProbe::ActiveListener => format!(
                        "canonical mux socket {canonical_socket} is live while manifest points to different live socket {sock_path}"
                    ),
                    SocketOwnerProbe::Indeterminate(err) => format!(
                        "canonical mux socket {canonical_socket} is live while manifest socket {sock_path} is indeterminate: {err}"
                    ),
                };
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: canonical_socket,
                    manifest,
                    reason,
                };
            }
        }
    }

    let Some(manifest) = manifest else {
        let reason = match manifest_err {
            Some(err) => format!("live mux socket has invalid manifest: {err}"),
            None => "live mux socket has no manifest on disk".to_owned(),
        };
        return MuxOwnerProbe::LiveUnverified {
            socket_path: canonical_socket,
            manifest: None,
            reason,
        };
    };

    if manifest.session_id != session_id {
        return MuxOwnerProbe::LiveUnverified {
            socket_path: manifest.socket_path.clone(),
            manifest: Some(manifest.clone()),
            reason: format!(
                "mux manifest owned by {}, expected {}",
                manifest.session_id, session_id
            ),
        };
    }

    if manifest.protocol_version != PROTOCOL_VERSION
        && manifest.protocol_version != LEGACY_PROTOCOL_VERSION
    {
        return MuxOwnerProbe::LiveUnverified {
            socket_path: manifest.socket_path.clone(),
            manifest: Some(manifest.clone()),
            reason: format!(
                "unsupported mux protocol version {}",
                manifest.protocol_version
            ),
        };
    }

    let stream =
        match tokio::time::timeout_at(deadline, MuxStream::connect(&manifest.socket_path)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: manifest.socket_path.clone(),
                    manifest: Some(manifest),
                    reason: format!("mux observer handshake failed: {}", MuxError::Io(err)),
                };
            }
            Err(_) => {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: manifest.socket_path.clone(),
                    manifest: Some(manifest),
                    reason: format!("mux owner probe timed out after {timeout:?}"),
                };
            }
        };
    let peer_pid = stream.peer_pid();

    match tokio::time::timeout_at(
        deadline,
        MuxClient::connect_stream(stream, &manifest.token, ClientRole::Observer),
    )
    .await
    {
        Ok(Ok((client, hello, _snapshot, _events))) => {
            drop(client);
            if hello.session_id != session_id {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: manifest.socket_path.clone(),
                    manifest: Some(manifest),
                    reason: format!(
                        "mux session owned by {}, expected {}",
                        hello.session_id, session_id
                    ),
                };
            }
            if hello.protocol_version != PROTOCOL_VERSION
                && hello.protocol_version != LEGACY_PROTOCOL_VERSION
            {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: manifest.socket_path.clone(),
                    manifest: Some(manifest),
                    reason: format!(
                        "unsupported mux hello protocol version {}",
                        hello.protocol_version
                    ),
                };
            }
            if !hello.child_alive {
                return MuxOwnerProbe::LiveUnverified {
                    socket_path: manifest.socket_path.clone(),
                    manifest: Some(manifest),
                    reason: "mux host child process is no longer alive".to_owned(),
                };
            }
            MuxOwnerProbe::LiveVerified { manifest, hello }
        }
        Ok(Err(err)) => MuxOwnerProbe::LiveUnverified {
            socket_path: manifest.socket_path.clone(),
            manifest: Some(manifest),
            reason: format!("mux observer handshake failed: {err}"),
        },
        Err(_) => classify_timed_out_mux_owner(manifest, peer_pid, timeout),
    }
}

enum ClientCommand {
    Frame(ClientFrame),
    QueryScreen(oneshot::Sender<Result<ScreenState, MuxError>>),
    Ping(oneshot::Sender<Result<(), MuxError>>),
    FencedInput {
        request_id: u64,
        expected_viewer_seq: u64,
        data: Vec<u8>,
        reply_tx: oneshot::Sender<Result<FencedInputOutcome, MuxError>>,
    },
}

struct PendingWaiters {
    screen_queries: VecDeque<oneshot::Sender<Result<ScreenState, MuxError>>>,
    pings: VecDeque<oneshot::Sender<Result<(), MuxError>>>,
    fenced_writes: HashMap<u64, oneshot::Sender<Result<FencedInputOutcome, MuxError>>>,
}

struct ClientTaskGuard {
    reader_task: tokio::task::JoinHandle<()>,
    writer_task: tokio::task::JoinHandle<()>,
}

impl Drop for ClientTaskGuard {
    fn drop(&mut self) {
        // Abort both tasks immediately when the final MuxClient clone drops so the split
        // socket closes cleanly even when the remote PTY is completely quiet.
        self.reader_task.abort();
        self.writer_task.abort();
    }
}

/// Cloneable async client connected to a live `nexus mux-host` process.
///
/// Dropping all clones disconnects cleanly from `mux-host` while leaving the PTY and
/// agent child process running untouched with the exact same PID.
#[derive(Clone)]
pub struct MuxClient {
    tx: mpsc::Sender<ClientCommand>,
    protocol_version: u32,
    next_fenced_request_id: Arc<AtomicU64>,
    _guard: Arc<ClientTaskGuard>,
}

impl MuxClient {
    /// Connect and authenticate to a live `mux-host` socket/pipe.
    pub async fn connect(
        socket_path: &str,
        token: &str,
        role: ClientRole,
    ) -> Result<
        (
            Self,
            MuxHello,
            MuxInitialSnapshot,
            mpsc::Receiver<MuxStreamEvent>,
        ),
        MuxError,
    > {
        let stream = MuxStream::connect(socket_path).await?;
        Self::connect_stream(stream, token, role).await
    }

    async fn connect_stream(
        stream: MuxStream,
        token: &str,
        role: ClientRole,
    ) -> Result<
        (
            Self,
            MuxHello,
            MuxInitialSnapshot,
            mpsc::Receiver<MuxStreamEvent>,
        ),
        MuxError,
    > {
        let (mut reader, mut writer) = tokio::io::split(stream);

        write_client_frame(
            &mut writer,
            &ClientFrame::Auth {
                token: token.to_owned(),
                role,
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await?;

        let hello = match read_host_frame(&mut reader).await? {
            HostFrame::Hello {
                session_id,
                protocol_version,
                cols,
                rows,
                child_pid,
                child_alive,
            } => MuxHello {
                session_id,
                protocol_version,
                cols,
                rows,
                child_pid,
                child_alive,
            },
            HostFrame::Error(msg) => {
                if msg == "unauthorized" {
                    return Err(MuxError::Unauthorized(msg));
                }
                return Err(MuxError::Protocol(msg));
            }
            other => {
                return Err(MuxError::Protocol(format!(
                    "expected Hello frame, got {other:?}"
                )));
            }
        };

        let negotiated_version = hello.protocol_version;
        if negotiated_version != PROTOCOL_VERSION && negotiated_version != LEGACY_PROTOCOL_VERSION {
            return Err(MuxError::UnsupportedProtocolVersion {
                expected: PROTOCOL_VERSION,
                actual: negotiated_version,
            });
        }

        let snapshot = match read_host_frame_for_version(&mut reader, negotiated_version).await? {
            HostFrame::Snapshot {
                seq,
                viewer_input_seq,
                viewer_key_seq,
                cols,
                rows,
                bytes,
            } => MuxInitialSnapshot {
                seq,
                viewer_input_seq,
                viewer_key_seq,
                cols,
                rows,
                bytes,
            },
            HostFrame::Error(msg) => return Err(MuxError::Protocol(msg)),
            other => {
                return Err(MuxError::Protocol(format!(
                    "expected Snapshot frame, got {other:?}"
                )));
            }
        };

        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ClientCommand>(CLIENT_OUT_QUEUE_CAP);
        let (ev_tx, ev_rx) = mpsc::channel::<MuxStreamEvent>(EVENT_QUEUE_CAP);
        let waiters = Arc::new(Mutex::new(PendingWaiters {
            screen_queries: VecDeque::new(),
            pings: VecDeque::new(),
            fenced_writes: HashMap::new(),
        }));

        // Outbound writer task registers query/ping/fenced-write waiters atomically in wire order.
        let waiters_w = waiters.clone();
        let writer_task = tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                let frame = match cmd {
                    ClientCommand::Frame(f) => f,
                    ClientCommand::QueryScreen(reply_tx) => {
                        let mut w = waiters_w.lock().unwrap_or_else(|e| e.into_inner());
                        w.screen_queries.push_back(reply_tx);
                        ClientFrame::QueryScreen
                    }
                    ClientCommand::Ping(reply_tx) => {
                        let mut w = waiters_w.lock().unwrap_or_else(|e| e.into_inner());
                        w.pings.push_back(reply_tx);
                        ClientFrame::Ping
                    }
                    ClientCommand::FencedInput {
                        request_id,
                        expected_viewer_seq,
                        data,
                        reply_tx,
                    } => {
                        let mut w = waiters_w.lock().unwrap_or_else(|e| e.into_inner());
                        w.fenced_writes.insert(request_id, reply_tx);
                        ClientFrame::FencedInput {
                            request_id,
                            expected_viewer_seq,
                            data,
                        }
                    }
                };
                if write_client_frame(&mut writer, &frame).await.is_err() {
                    break;
                }
            }
            fail_all_waiters(&waiters_w);
        });

        // Inbound reader task with strict contiguous sequence checking.
        let waiters_r = waiters.clone();
        let mut last_seq = snapshot.seq;
        let mut legacy_viewer_seq = 0u64;
        let mut legacy_viewer_key_seq = 0u64;
        let reader_task = tokio::spawn(async move {
            loop {
                match read_host_frame_for_version(&mut reader, negotiated_version).await {
                    Ok(HostFrame::Output { seq, bytes }) => {
                        let expected = last_seq.saturating_add(1);
                        if seq != expected {
                            let _ = ev_tx
                                .send(MuxStreamEvent::Lagged { expected, got: seq })
                                .await;
                            break;
                        }
                        last_seq = seq;
                        if ev_tx
                            .send(MuxStreamEvent::Output { seq, bytes })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(HostFrame::Resize { cols, rows }) => {
                        if ev_tx
                            .send(MuxStreamEvent::Resize { cols, rows })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(HostFrame::ScreenState(state)) => {
                        let waiter = {
                            let mut w = waiters_r.lock().unwrap_or_else(|e| e.into_inner());
                            w.screen_queries.pop_front()
                        };
                        if let Some(tx) = waiter {
                            let _ = tx.send(Ok(state));
                        }
                    }
                    Ok(HostFrame::Pong) => {
                        let waiter = {
                            let mut w = waiters_r.lock().unwrap_or_else(|e| e.into_inner());
                            w.pings.pop_front()
                        };
                        if let Some(tx) = waiter {
                            let _ = tx.send(Ok(()));
                        }
                    }
                    Ok(HostFrame::FencedInputResult {
                        request_id,
                        applied,
                        viewer_input_seq,
                        viewer_key_seq,
                    }) => {
                        let waiter = {
                            let mut w = waiters_r.lock().unwrap_or_else(|e| e.into_inner());
                            w.fenced_writes.remove(&request_id)
                        };
                        if let Some(tx) = waiter {
                            let _ = tx.send(Ok(FencedInputOutcome {
                                applied,
                                viewer_input_seq,
                                viewer_key_seq,
                            }));
                        }
                    }
                    Ok(HostFrame::ViewerInput {
                        seq,
                        key_seq,
                        key_bearing,
                    }) => {
                        let (seq, key_seq) = if negotiated_version == LEGACY_PROTOCOL_VERSION {
                            legacy_viewer_seq = legacy_viewer_seq.saturating_add(1);
                            if key_bearing {
                                legacy_viewer_key_seq = legacy_viewer_key_seq.saturating_add(1);
                            }
                            (legacy_viewer_seq, legacy_viewer_key_seq)
                        } else {
                            (seq, key_seq)
                        };
                        if ev_tx
                            .send(MuxStreamEvent::ViewerInput {
                                seq,
                                key_seq,
                                key_bearing,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(HostFrame::Exit { exit_code }) => {
                        let _ = ev_tx.send(MuxStreamEvent::Exit { exit_code }).await;
                        break;
                    }
                    Ok(HostFrame::Error(msg)) => {
                        let _ = ev_tx.send(MuxStreamEvent::Error(msg)).await;
                        break;
                    }
                    Ok(HostFrame::Hello { .. } | HostFrame::Snapshot { .. }) => {}
                    Err(_) => break,
                }
            }
            fail_all_waiters(&waiters_r);
        });

        Ok((
            Self {
                tx: cmd_tx,
                protocol_version: negotiated_version,
                next_fenced_request_id: Arc::new(AtomicU64::new(1)),
                _guard: Arc::new(ClientTaskGuard {
                    reader_task,
                    writer_task,
                }),
            },
            hello,
            snapshot,
            ev_rx,
        ))
    }

    pub fn protocol_version(&self) -> u32 {
        self.protocol_version
    }

    pub fn supports_fenced_input(&self) -> bool {
        self.protocol_version == PROTOCOL_VERSION
    }

    /// Adopt an already-running `mux-host` from its on-disk manifest under `<nexus_home>/mux/`.
    pub async fn adopt(
        nexus_home: &Path,
        session_id: &str,
        role: ClientRole,
    ) -> Result<
        (
            MuxManifest,
            Self,
            MuxHello,
            MuxInitialSnapshot,
            mpsc::Receiver<MuxStreamEvent>,
        ),
        MuxError,
    > {
        let manifest = read_manifest(nexus_home, session_id)?
            .ok_or_else(|| MuxError::NotFound(session_id.to_owned()))?;
        if manifest.protocol_version != PROTOCOL_VERSION
            && manifest.protocol_version != LEGACY_PROTOCOL_VERSION
        {
            return Err(MuxError::UnsupportedProtocolVersion {
                expected: PROTOCOL_VERSION,
                actual: manifest.protocol_version,
            });
        }
        let (client, hello, snapshot, events) =
            Self::connect(&manifest.socket_path, &manifest.token, role).await?;
        Ok((manifest, client, hello, snapshot, events))
    }

    pub async fn send_input(&self, bytes: Vec<u8>) -> Result<(), MuxError> {
        self.tx
            .send(ClientCommand::Frame(ClientFrame::Input(bytes)))
            .await
            .map_err(|_| MuxError::Closed)
    }

    /// Non-blocking input send for synchronous `TerminalWriter` callers.
    pub fn try_send_input(&self, bytes: Vec<u8>) -> Result<(), MuxError> {
        self.tx
            .try_send(ClientCommand::Frame(ClientFrame::Input(bytes)))
            .map_err(|_| MuxError::Closed)
    }

    /// Synchronously enqueue an atomic host-fenced write onto the outbound FIFO queue and return
    /// a `oneshot::Receiver` for the host's [`FencedInputOutcome`]. Fails closed immediately on
    /// legacy v1 connections or full/closed channels.
    pub fn try_begin_fenced_input(
        &self,
        expected_viewer_seq: u64,
        data: Vec<u8>,
    ) -> Result<oneshot::Receiver<Result<FencedInputOutcome, MuxError>>, MuxError> {
        if !self.supports_fenced_input() {
            return Err(MuxError::UnsupportedProtocolVersion {
                expected: PROTOCOL_VERSION,
                actual: self.protocol_version,
            });
        }
        let request_id = self.next_fenced_request_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send(ClientCommand::FencedInput {
                request_id,
                expected_viewer_seq,
                data,
                reply_tx: tx,
            })
            .map_err(|_| MuxError::Closed)?;
        Ok(rx)
    }

    pub async fn send_fenced_input(
        &self,
        expected_viewer_seq: u64,
        data: Vec<u8>,
    ) -> Result<FencedInputOutcome, MuxError> {
        self.send_fenced_input_timeout(expected_viewer_seq, data, Duration::from_secs(2))
            .await
    }

    pub async fn send_fenced_input_timeout(
        &self,
        expected_viewer_seq: u64,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<FencedInputOutcome, MuxError> {
        if !self.supports_fenced_input() {
            return Err(MuxError::UnsupportedProtocolVersion {
                expected: PROTOCOL_VERSION,
                actual: self.protocol_version,
            });
        }
        let request_id = self.next_fenced_request_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        if self
            .tx
            .send(ClientCommand::FencedInput {
                request_id,
                expected_viewer_seq,
                data,
                reply_tx: tx,
            })
            .await
            .is_err()
        {
            return Err(MuxError::Closed);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(MuxError::Closed),
            Err(_) => Err(MuxError::Protocol("fenced_input timed out".into())),
        }
    }

    pub async fn resize(&self, cols: u16, rows: u16) -> Result<(), MuxError> {
        self.tx
            .send(ClientCommand::Frame(ClientFrame::Resize { cols, rows }))
            .await
            .map_err(|_| MuxError::Closed)
    }

    pub fn try_resize(&self, cols: u16, rows: u16) -> Result<(), MuxError> {
        self.tx
            .try_send(ClientCommand::Frame(ClientFrame::Resize { cols, rows }))
            .map_err(|_| MuxError::Closed)
    }

    pub async fn query_screen(&self) -> Result<ScreenState, MuxError> {
        self.query_screen_timeout(Duration::from_secs(5)).await
    }

    pub async fn query_screen_timeout(&self, timeout: Duration) -> Result<ScreenState, MuxError> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(ClientCommand::QueryScreen(tx)).await.is_err() {
            return Err(MuxError::Closed);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(MuxError::Closed),
            Err(_) => Err(MuxError::Protocol("query_screen timed out".into())),
        }
    }

    pub async fn ping(&self, timeout: Duration) -> Result<(), MuxError> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(ClientCommand::Ping(tx)).await.is_err() {
            return Err(MuxError::Closed);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(MuxError::Closed),
            Err(_) => Err(MuxError::Protocol("ping timed out".into())),
        }
    }

    pub async fn signal(&self, sig: i32) -> Result<(), MuxError> {
        self.tx
            .send(ClientCommand::Frame(ClientFrame::Signal(sig)))
            .await
            .map_err(|_| MuxError::Closed)
    }

    pub async fn kill(&self) -> Result<(), MuxError> {
        self.tx
            .send(ClientCommand::Frame(ClientFrame::Kill))
            .await
            .map_err(|_| MuxError::Closed)
    }

    pub fn try_kill(&self) -> Result<(), MuxError> {
        self.tx
            .try_send(ClientCommand::Frame(ClientFrame::Kill))
            .map_err(|_| MuxError::Closed)
    }

    /// Construct a `MuxClient` backed by an in-memory bounded command queue for testing
    /// outbound queue saturation without spawning a socket.
    #[doc(hidden)]
    pub fn from_test_channel(
        cap: usize,
    ) -> (
        Self,
        tokio::sync::watch::Sender<bool>,
        mpsc::Receiver<ClientFrame>,
    ) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ClientCommand>(cap);
        let (frame_tx, frame_rx) = mpsc::channel::<ClientFrame>(cap);
        let (drain_tx, mut drain_rx) = tokio::sync::watch::channel(false);
        let writer_task = tokio::spawn(async move {
            loop {
                if !*drain_rx.borrow() {
                    if drain_rx.changed().await.is_err() {
                        break;
                    }
                    continue;
                }
                let Some(cmd) = cmd_rx.recv().await else {
                    break;
                };
                let frame = match cmd {
                    ClientCommand::Frame(frame) => Some(frame),
                    ClientCommand::FencedInput {
                        request_id,
                        expected_viewer_seq,
                        data,
                        ..
                    } => Some(ClientFrame::FencedInput {
                        request_id,
                        expected_viewer_seq,
                        data,
                    }),
                    ClientCommand::QueryScreen(_) | ClientCommand::Ping(_) => None,
                };
                if let Some(frame) = frame {
                    if frame_tx.send(frame).await.is_err() {
                        break;
                    }
                }
            }
        });
        let reader_task = tokio::spawn(std::future::pending::<()>());
        (
            Self {
                tx: cmd_tx,
                protocol_version: PROTOCOL_VERSION,
                next_fenced_request_id: Arc::new(AtomicU64::new(1)),
                _guard: Arc::new(ClientTaskGuard {
                    reader_task,
                    writer_task,
                }),
            },
            drain_tx,
            frame_rx,
        )
    }

    /// Construct a `MuxClient` whose outbound command channel is already closed.
    #[doc(hidden)]
    pub fn from_closed_test_channel() -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel::<ClientCommand>(1);
        drop(cmd_rx);
        Self {
            tx: cmd_tx,
            protocol_version: PROTOCOL_VERSION,
            next_fenced_request_id: Arc::new(AtomicU64::new(1)),
            _guard: Arc::new(ClientTaskGuard {
                reader_task: tokio::spawn(std::future::pending::<()>()),
                writer_task: tokio::spawn(std::future::pending::<()>()),
            }),
        }
    }
}

fn fail_all_waiters(waiters: &Mutex<PendingWaiters>) {
    let mut w = waiters.lock().unwrap_or_else(|e| e.into_inner());
    while let Some(tx) = w.screen_queries.pop_front() {
        let _ = tx.send(Err(MuxError::Closed));
    }
    while let Some(tx) = w.pings.pop_front() {
        let _ = tx.send(Err(MuxError::Closed));
    }
    for (_, tx) in w.fenced_writes.drain() {
        let _ = tx.send(Err(MuxError::Closed));
    }
}

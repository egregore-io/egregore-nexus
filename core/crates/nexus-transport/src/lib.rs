//! Local framed socket/named-pipe transport for reaching this computer's Nexus daemon.
//!
//! This crate deals strictly with bytes, endpoint discovery, framing, deadlines, and delivery
//! uncertainty (`not_reached` vs `unknown` vs `refused`). It knows nothing about objects,
//! methods, or contracts.

pub mod signing;

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

/// Maximum encoded local IPC frame length shared by both client and daemon server.
/// Accommodates a 16 MiB raw request body encoded as base64 (~21.3 MiB) plus envelope metadata.
pub const MAX_FRAME_LEN: usize = 24 * 1024 * 1024;

/// Manifest file inside `$NEXUS_HOME` published by the running daemon.
pub const ENDPOINT_MANIFEST: &str = "daemon-ipc-endpoint.json";

/// Local endpoint protocol version understood by this transport.
pub const SUPPORTED_ENDPOINT_VERSION: u32 = 1;

const WINDOWS_ERROR_PIPE_BUSY: i32 = 231;
#[cfg_attr(not(windows), allow(dead_code))]
const WINDOWS_PIPE_BUSY_RETRY_BUDGET: Duration = Duration::from_secs(2);
#[cfg_attr(not(windows), allow(dead_code))]
const WINDOWS_PIPE_BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(20);

/// Boot-scoped local endpoint published for CLI, MCP, gateway, and SDK callers.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DaemonIpcEndpoint {
    pub version: u32,
    pub path: PathBuf,
    pub token: String,
    pub daemon_boot_id: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

/// Delivery state reported on transport errors.
///
/// `NotReached` means zero bytes of the request were written to the daemon socket/pipe.
/// `Unknown` means at least one byte may have been written (or the reply was invalid or stale)
/// so callers must never silently resend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportErrorState {
    NotReached,
    Unknown,
    Refused,
}

impl TransportErrorState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotReached => "not_reached",
            Self::Unknown => "unknown",
            Self::Refused => "refused",
        }
    }
}

/// Error returned by [`NexusTransport`] operations.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
#[error("{state:?}: {message}")]
pub struct TransportError {
    pub state: TransportErrorState,
    pub message: String,
}

impl TransportError {
    pub fn not_reached(message: impl Into<String>) -> Self {
        Self {
            state: TransportErrorState::NotReached,
            message: message.into(),
        }
    }

    pub fn unknown(message: impl Into<String>) -> Self {
        Self {
            state: TransportErrorState::Unknown,
            message: message.into(),
        }
    }

    pub fn refused(message: impl Into<String>) -> Self {
        Self {
            state: TransportErrorState::Refused,
            message: message.into(),
        }
    }
}

/// Bound endpoint identity pinned at [`NexusTransport::connect`] time.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EndpointIdentity {
    version: u32,
    daemon_boot_id: String,
    node_id: Option<String>,
    path: PathBuf,
    token: String,
    capabilities: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawEndpointManifest {
    #[serde(flatten)]
    endpoint: DaemonIpcEndpoint,
    #[serde(default)]
    capabilities: Vec<String>,
}

impl RawEndpointManifest {
    fn into_parts(self) -> (DaemonIpcEndpoint, Vec<String>) {
        let caps = self
            .capabilities
            .into_iter()
            .filter(|v| !v.is_empty())
            .collect();
        (self.endpoint, caps)
    }

    fn identity(&self) -> EndpointIdentity {
        let caps = self
            .capabilities
            .iter()
            .filter(|v| !v.is_empty())
            .cloned()
            .collect();
        EndpointIdentity {
            version: self.endpoint.version,
            daemon_boot_id: self.endpoint.daemon_boot_id.clone(),
            node_id: self.endpoint.node_id.clone(),
            path: self.endpoint.path.clone(),
            token: self.endpoint.token.clone(),
            capabilities: caps,
        }
    }
}

/// Pure-bytes transport bound to one daemon boot and endpoint identity.
///
/// Re-verifies the manifest identity and caller-provided `current` predicate immediately before
/// writing and before delivering any reply. Never silently retries a request after bytes may have
/// been written.
#[derive(Debug, Clone)]
pub struct NexusTransport {
    nexus_home: PathBuf,
    timeout: Duration,
    endpoint: DaemonIpcEndpoint,
    capabilities: Vec<String>,
    identity: EndpointIdentity,
}

impl NexusTransport {
    /// Discover and bind the local daemon endpoint inside `nexus_home`.
    pub fn connect(nexus_home: PathBuf, timeout: Duration) -> Result<Self, TransportError> {
        if timeout.is_zero() {
            return Err(TransportError::not_reached("invalid transport timeout"));
        }
        let manifest = read_raw_manifest(&nexus_home)
            .ok_or_else(|| TransportError::not_reached("Nexus has no local endpoint"))?;
        if manifest.endpoint.version != SUPPORTED_ENDPOINT_VERSION {
            return Err(TransportError::not_reached(format!(
                "unsupported Nexus endpoint version {}",
                manifest.endpoint.version
            )));
        }
        if manifest.endpoint.path.as_os_str().is_empty()
            || manifest.endpoint.token.trim().is_empty()
            || manifest.endpoint.daemon_boot_id.trim().is_empty()
        {
            return Err(TransportError::not_reached(
                "Nexus endpoint manifest missing required fields",
            ));
        }
        let identity = manifest.identity();
        let (endpoint, capabilities) = manifest.into_parts();
        Ok(Self {
            nexus_home,
            timeout,
            endpoint,
            capabilities,
            identity,
        })
    }

    pub fn nexus_home(&self) -> &Path {
        &self.nexus_home
    }

    pub fn endpoint(&self) -> &DaemonIpcEndpoint {
        &self.endpoint
    }

    pub fn daemon_boot_id(&self) -> &str {
        &self.endpoint.daemon_boot_id
    }

    pub fn node_id(&self) -> Option<&str> {
        self.endpoint.node_id.as_deref()
    }

    pub fn capabilities(&self) -> &[String] {
        &self.capabilities
    }

    fn endpoint_matches_disk(&self) -> bool {
        read_raw_manifest(&self.nexus_home)
            .is_some_and(|manifest| manifest.identity() == self.identity)
    }

    /// Send one framed request payload and return the single reply frame.
    pub async fn write_raw<F>(&self, payload: &[u8], current: F) -> Result<Vec<u8>, TransportError>
    where
        F: Fn() -> bool,
    {
        if payload.is_empty() || payload.len() > MAX_FRAME_LEN {
            return Err(TransportError::not_reached(format!(
                "invalid IPC request frame length: {}",
                payload.len()
            )));
        }
        if !current() {
            return Err(TransportError::not_reached(
                "Nexus grant changed before write",
            ));
        }
        let mut sent = false;
        let result =
            tokio::time::timeout(self.timeout, self.exchange_one(payload, &current, &mut sent))
                .await;
        match result {
            Ok(inner) => inner,
            Err(_) => {
                if sent {
                    Err(TransportError::unknown(
                        "Nexus did not confirm delivery before deadline",
                    ))
                } else {
                    Err(TransportError::not_reached(
                        "Nexus timed out before request write",
                    ))
                }
            }
        }
    }

    /// Send one framed request payload and invoke `on_frame` for each reply frame until EOF or
    /// `on_frame` returns `false`.
    pub async fn listen_raw<C, H>(
        &self,
        payload: &[u8],
        current: C,
        mut on_frame: H,
    ) -> Result<(), TransportError>
    where
        C: Fn() -> bool,
        H: FnMut(Vec<u8>) -> bool,
    {
        if payload.is_empty() || payload.len() > MAX_FRAME_LEN {
            return Err(TransportError::not_reached(format!(
                "invalid IPC request frame length: {}",
                payload.len()
            )));
        }
        if !current() {
            return Err(TransportError::not_reached(
                "Nexus grant changed before write",
            ));
        }
        let mut sent = false;
        let result = tokio::time::timeout(
            self.timeout,
            self.exchange_stream(payload, &current, &mut on_frame, &mut sent),
        )
        .await;
        match result {
            Ok(inner) => inner,
            Err(_) => {
                if sent {
                    Err(TransportError::unknown(
                        "Nexus stream timed out after request write",
                    ))
                } else {
                    Err(TransportError::not_reached(
                        "Nexus timed out before request write",
                    ))
                }
            }
        }
    }

    async fn exchange_one<F>(
        &self,
        payload: &[u8],
        current: &F,
        sent: &mut bool,
    ) -> Result<Vec<u8>, TransportError>
    where
        F: Fn() -> bool,
    {
        let mut stream = connect_endpoint(&self.endpoint)
            .await
            .map_err(|err| TransportError::not_reached(err.to_string()))?;
        if !current() || !self.endpoint_matches_disk() {
            return Err(TransportError::not_reached(
                "Nexus endpoint or grant changed before write",
            ));
        }
        *sent = true;
        write_raw_frame(&mut stream, payload)
            .await
            .map_err(|err| map_io_after_attempt(*sent, err))?;
        let reply = read_raw_frame(&mut stream)
            .await
            .map_err(|err| TransportError::unknown(format!("invalid or lost reply: {err}")))?;
        if !current() || !self.endpoint_matches_disk() {
            return Err(TransportError::unknown(
                "Nexus endpoint or grant changed before reply delivery",
            ));
        }
        Ok(reply)
    }

    async fn exchange_stream<C, H>(
        &self,
        payload: &[u8],
        current: &C,
        on_frame: &mut H,
        sent: &mut bool,
    ) -> Result<(), TransportError>
    where
        C: Fn() -> bool,
        H: FnMut(Vec<u8>) -> bool,
    {
        let mut stream = connect_endpoint(&self.endpoint)
            .await
            .map_err(|err| TransportError::not_reached(err.to_string()))?;
        if !current() || !self.endpoint_matches_disk() {
            return Err(TransportError::not_reached(
                "Nexus endpoint or grant changed before write",
            ));
        }
        *sent = true;
        write_raw_frame(&mut stream, payload)
            .await
            .map_err(|err| map_io_after_attempt(*sent, err))?;
        loop {
            let reply = match read_raw_frame_or_eof(&mut stream).await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(()),
                Err(err) => {
                    return Err(TransportError::unknown(format!(
                        "invalid or lost stream frame: {err}"
                    )));
                }
            };
            if !current() || !self.endpoint_matches_disk() {
                return Err(TransportError::unknown(
                    "Nexus endpoint or grant changed before reply delivery",
                ));
            }
            if !on_frame(reply) {
                return Ok(());
            }
        }
    }
}

fn map_io_after_attempt(sent: bool, err: io::Error) -> TransportError {
    if sent {
        TransportError::unknown(format!("request write did not complete cleanly: {err}"))
    } else {
        TransportError::not_reached(err.to_string())
    }
}

/// Path to the daemon IPC endpoint manifest inside `nexus_home`.
pub fn daemon_ipc_endpoint_manifest_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(ENDPOINT_MANIFEST)
}

/// Read the daemon IPC endpoint manifest from `nexus_home`, if present and valid JSON.
pub fn read_daemon_ipc_endpoint(nexus_home: &Path) -> Option<DaemonIpcEndpoint> {
    let raw = std::fs::read_to_string(daemon_ipc_endpoint_manifest_path(nexus_home)).ok()?;
    serde_json::from_str(&raw).ok()
}

fn read_raw_manifest(nexus_home: &Path) -> Option<RawEndpointManifest> {
    let raw = std::fs::read_to_string(daemon_ipc_endpoint_manifest_path(nexus_home)).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Pure platform contract kept executable on every CI host. macOS and Linux share the Unix
/// filesystem socket shape; Windows uses a stable named pipe derived from the Nexus home.
pub fn endpoint_path_for_platform(nexus_home: &Path, windows: bool) -> PathBuf {
    if windows {
        let normalized = normalize_windows_pipe_path(nexus_home);
        let key = fnv_hash_64(normalized.as_bytes());
        return PathBuf::from(format!(r"\\.\pipe\nexus-daemon-ipc-{key:016x}"));
    }
    nexus_home.join("daemon-ipc.sock")
}

/// Normalize a Windows Nexus home path before hashing it into the named-pipe identifier.
pub fn normalize_windows_pipe_path(nexus_home: &Path) -> String {
    let mut normalized = nexus_home.to_string_lossy().replace('/', "\\");
    if let Some(stripped) = normalized.strip_prefix(r"\\?\") {
        normalized = stripped.to_string();
    }
    while normalized.len() > 1 && normalized.ends_with('\\') && !normalized.ends_with(":\\") {
        normalized.pop();
    }
    normalized.to_ascii_lowercase()
}

/// FNV-1a 64-bit hash used to derive stable Windows named-pipe names.
pub fn fnv_hash_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Retry predicate for Windows `ERROR_PIPE_BUSY (231)` during named-pipe client connect.
pub fn should_retry_windows_pipe_busy(
    raw_os_error: Option<i32>,
    elapsed: Duration,
    budget: Duration,
) -> bool {
    raw_os_error == Some(WINDOWS_ERROR_PIPE_BUSY) && elapsed < budget
}

/// Execute one JSON request/response exchange against `endpoint`.
pub async fn call_daemon_endpoint<Req, Resp>(
    endpoint: &DaemonIpcEndpoint,
    request: &Req,
) -> io::Result<Resp>
where
    Req: Serialize,
    Resp: DeserializeOwned,
{
    let mut stream = connect_endpoint(endpoint).await?;
    write_json_frame(&mut stream, request).await?;
    read_json_frame(&mut stream).await
}

#[cfg(unix)]
async fn connect_endpoint(endpoint: &DaemonIpcEndpoint) -> io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(&endpoint.path).await
}

#[cfg(windows)]
async fn connect_endpoint(
    endpoint: &DaemonIpcEndpoint,
) -> io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    let started = tokio::time::Instant::now();
    loop {
        match ClientOptions::new().open(&endpoint.path) {
            Ok(client) => return Ok(client),
            Err(err)
                if should_retry_windows_pipe_busy(
                    err.raw_os_error(),
                    started.elapsed(),
                    WINDOWS_PIPE_BUSY_RETRY_BUDGET,
                ) =>
            {
                tokio::time::sleep(WINDOWS_PIPE_BUSY_RETRY_INTERVAL).await;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Write a single `u32` big-endian length-prefixed raw frame in one syscall when small.
pub async fn write_raw_frame<W>(writer: &mut W, payload: &[u8]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if payload.len() > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("daemon IPC frame too large: {}", payload.len()),
        ));
    }
    let header = (payload.len() as u32).to_be_bytes();
    if payload.len() <= 64 * 1024 {
        let mut packet = Vec::with_capacity(4 + payload.len());
        packet.extend_from_slice(&header);
        packet.extend_from_slice(payload);
        writer.write_all(&packet).await?;
    } else {
        writer.write_all(&header).await?;
        writer.write_all(payload).await?;
    }
    writer.flush().await
}

/// Read a single `u32` big-endian length-prefixed raw frame.
pub async fn read_raw_frame<R>(reader: &mut R) -> io::Result<Vec<u8>>
where
    R: AsyncRead + Unpin,
{
    let len = reader.read_u32().await? as usize;
    if len == 0 || len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("daemon IPC frame too large: {len}"),
        ));
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(payload)
}

/// Read the next frame, returning `Ok(None)` strictly on clean EOF at a frame boundary.
async fn read_raw_frame_or_eof<R>(reader: &mut R) -> io::Result<Option<Vec<u8>>>
where
    R: AsyncRead + Unpin,
{
    let mut hdr = [0_u8; 4];
    match reader.read_exact(&mut hdr).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let len = u32::from_be_bytes(hdr) as usize;
    if len == 0 || len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid daemon IPC frame length: {len}"),
        ));
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

/// Serialize `value` as JSON and write it as one framed message.
pub async fn write_json_frame<W, T>(writer: &mut W, value: &T) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = serde_json::to_vec(value).map_err(invalid_data)?;
    write_raw_frame(writer, &payload).await
}

/// Read one framed message and deserialize it as JSON.
pub async fn read_json_frame<R, T>(reader: &mut R) -> io::Result<T>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let payload = read_raw_frame(reader).await?;
    serde_json::from_slice(&payload).map_err(invalid_data)
}

fn invalid_data(error: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Instant;

    fn write_manifest(home: &Path, sock_path: &Path, boot_id: &str, token: &str) {
        let body = serde_json::json!({
            "version": 1,
            "path": sock_path,
            "token": token,
            "daemonBootId": boot_id,
            "createdAt": 1,
            "capabilities": ["live.command.v1"]
        });
        std::fs::write(
            daemon_ipc_endpoint_manifest_path(home),
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn windows_pipe_helpers_match_contract() {
        let p = endpoint_path_for_platform(Path::new(r"\\?\C:\Users\dev\.nexus\"), true);
        let s = p.to_string_lossy();
        assert!(s.starts_with(r"\\.\pipe\nexus-daemon-ipc-"));
        assert_eq!(s.len(), r"\\.\pipe\nexus-daemon-ipc-".len() + 16);
        assert_eq!(
            endpoint_path_for_platform(Path::new("/tmp/nx"), false),
            PathBuf::from("/tmp/nx/daemon-ipc.sock")
        );
        assert!(should_retry_windows_pipe_busy(
            Some(231),
            Duration::from_millis(100),
            Duration::from_secs(2)
        ));
        assert!(!should_retry_windows_pipe_busy(
            Some(231),
            Duration::from_secs(2),
            Duration::from_secs(2)
        ));
        assert!(!should_retry_windows_pipe_busy(
            Some(5),
            Duration::from_millis(10),
            Duration::from_secs(2)
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transport_enforces_not_reached_unknown_and_measures_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("daemon-ipc.sock");
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        let drop_after_read = Arc::new(AtomicBool::new(false));
        let drop_flag = drop_after_read.clone();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let drop_flag = drop_flag.clone();
                tokio::spawn(async move {
                    if let Ok(req) = read_raw_frame(&mut stream).await {
                        if drop_flag.load(Ordering::SeqCst) {
                            return;
                        }
                        let _ = write_raw_frame(&mut stream, &req).await;
                    }
                });
            }
        });

        write_manifest(dir.path(), &sock, "boot_1", "tok_1");
        let tx = NexusTransport::connect(dir.path().to_path_buf(), Duration::from_secs(2)).unwrap();
        assert_eq!(tx.daemon_boot_id(), "boot_1");
        assert_eq!(tx.capabilities(), &["live.command.v1".to_string()]);

        // Oversized payload is refused before writing.
        let big = vec![b'x'; MAX_FRAME_LEN + 1];
        let err = tx.write_raw(&big, || true).await.unwrap_err();
        assert_eq!(err.state, TransportErrorState::NotReached);

        // Stale caller grant before write -> NotReached.
        let err = tx.write_raw(br#"{"ping":1}"#, || false).await.unwrap_err();
        assert_eq!(err.state, TransportErrorState::NotReached);

        // Drop after request read -> Unknown (never NotReached, no silent retry).
        drop_after_read.store(true, Ordering::SeqCst);
        let err = tx.write_raw(br#"{"ping":1}"#, || true).await.unwrap_err();
        assert_eq!(err.state, TransportErrorState::Unknown);
        drop_after_read.store(false, Ordering::SeqCst);

        // Round-trip latency measurement (1,000 sequential orders).
        let payload = br#"{"mode":"query","method":"daemon.ping","params":{}}"#;
        let mut samples_us = Vec::with_capacity(1000);
        for _ in 0..1000 {
            let t0 = Instant::now();
            let reply = tx.write_raw(payload, || true).await.unwrap();
            samples_us.push(t0.elapsed().as_micros());
            assert_eq!(reply, payload);
        }
        samples_us.sort_unstable();
        let p50_ms = samples_us[500] as f64 / 1000.0;
        let p95_ms = samples_us[950] as f64 / 1000.0;
        let max_ms = samples_us[999] as f64 / 1000.0;
        eprintln!(
            "nexus-transport unix round-trip (1000 orders): p50={p50_ms:.3}ms p95={p95_ms:.3}ms max={max_ms:.3}ms"
        );

        // Manifest changed after connect -> NotReached before write.
        write_manifest(dir.path(), &sock, "boot_2", "tok_2");
        let err = tx.write_raw(br#"{"ping":1}"#, || true).await.unwrap_err();
        assert_eq!(err.state, TransportErrorState::NotReached);

        // Post-write timeout (server holds reply past deadline) -> Unknown.
        let stall_dir = tempfile::tempdir().unwrap();
        let stall_sock = stall_dir.path().join("daemon-ipc.sock");
        let stall_listener = tokio::net::UnixListener::bind(&stall_sock).unwrap();
        let stall_srv = tokio::spawn(async move {
            if let Ok((mut s, _)) = stall_listener.accept().await {
                let _ = read_raw_frame(&mut s).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
        write_manifest(stall_dir.path(), &stall_sock, "boot_s", "tok_s");
        let stall_tx =
            NexusTransport::connect(stall_dir.path().to_path_buf(), Duration::from_millis(80))
                .unwrap();
        let err = stall_tx
            .write_raw(br#"{"ping":1}"#, || true)
            .await
            .unwrap_err();
        assert_eq!(err.state, TransportErrorState::Unknown);
        stall_srv.abort();

        // Missing socket / pre-write failure -> NotReached (never Unknown).
        let gone_dir = tempfile::tempdir().unwrap();
        let gone_sock = gone_dir.path().join("missing.sock");
        write_manifest(gone_dir.path(), &gone_sock, "boot_g", "tok_g");
        let gone_tx =
            NexusTransport::connect(gone_dir.path().to_path_buf(), Duration::from_millis(80))
                .unwrap();
        let err = gone_tx
            .write_raw(br#"{"ping":1}"#, || true)
            .await
            .unwrap_err();
        assert_eq!(err.state, TransportErrorState::NotReached);

        server.abort();
    }
}

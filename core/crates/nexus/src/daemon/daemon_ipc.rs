//! Daemon-owned local request ingress.
//!
//! Producers no longer need a libSQL/Hrana client. Command calls are inserted into the durable
//! `command_intents` ledger by the daemon, then the response waits on an in-process completion
//! wake. Query calls will use the same local frame boundary without creating command rows.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus_common::now;
use nexus_contracts::{
    codes, entity_kind, AgentId, Caller, CommandQueueMutationRequest, ContractError, DaemonIpcCall,
    DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Locality, MessageId, Presence,
    Request, RpcError, SessionId, Tier, Whoami, DAEMON_IPC_PROTOCOL_VERSION, JSONRPC_VERSION,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, CommandIntents, CommandQueue, DaemonState, Inbox, NewCommandIntent,
    Sessions,
};
use nexus_store::types::SessionRow;
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

mod account_bindings;
mod local_bridge;
mod peer_visibility_group;
mod plugin_control;
mod plugin_db;
mod plugin_mcp;
mod session_bindings;

use crate::daemon::AppState;
use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};
use crate::operator_provenance::{
    verify_operator_provenance_with_probe, OsProcessProvenanceProbe, PeerProvenance,
    ProcessProvenanceProbe,
};

/// Maximum encoded local IPC frame. Large transcripts are paginated domain responses; one caller
/// cannot turn the daemon socket into an unbounded allocation.
pub const MAX_DAEMON_IPC_FRAME_LEN: usize = 16 * 1024 * 1024;
const MAX_PENDING_SESSION_PROMPTS: i64 = 100;
const ENDPOINT_MANIFEST: &str = "daemon-ipc-endpoint.json";
const OPERATOR_SECRET_PREFIX: &str = "nx_op_";

#[derive(Clone)]
struct DaemonIpcBootSecrets {
    daemon_boot_id: String,
    operator_secret: String,
}

fn generate_operator_secret() -> String {
    let mut bytes = [0u8; 32];
    fill_csprng_bytes(&mut bytes);
    format!("{OPERATOR_SECRET_PREFIX}{}", encode_base64url_nopad(&bytes))
}

pub(crate) fn fill_csprng_bytes(out: &mut [u8]) {
    #[cfg(target_os = "linux")]
    {
        let mut filled = 0;
        while filled < out.len() {
            // SAFETY: `SYS_getrandom` writes into `out[filled..]` up to `out.len() - filled`.
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_getrandom,
                    out[filled..].as_mut_ptr(),
                    out.len() - filled,
                    0u32,
                )
            };
            if rc > 0 {
                filled += rc as usize;
                continue;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if filled == out.len() {
            return;
        }
    }
    #[cfg(unix)]
    {
        use std::io::Read as _;
        if let Ok(mut urandom) = std::fs::File::open("/dev/urandom") {
            if urandom.read_exact(out).is_ok() {
                return;
            }
        }
    }
    // Cross-platform CSPRNG fallback (Uuid::new_v4 is backed by OS getrandom).
    for chunk in out.chunks_mut(16) {
        let u = Uuid::new_v4();
        let raw = u.as_bytes();
        chunk.copy_from_slice(&raw[..chunk.len()]);
    }
}

fn encode_base64url_nopad(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(char::from(TABLE[((triple >> 18) & 0x3f) as usize]));
        out.push(char::from(TABLE[((triple >> 12) & 0x3f) as usize]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[((triple >> 6) & 0x3f) as usize]));
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[(triple & 0x3f) as usize]));
        }
    }
    out
}

/// Boot-scoped local endpoint published for CLI, MCP, and gateway producers.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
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

/// Store-backed diagnostics returned to the local lifecycle CLI without opening a second DB
/// connection outside the daemon.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DaemonStoreStatusSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub lane_depths: Vec<DaemonLaneDepth>,
    pub wedged_intents: i64,
    pub dead_letter_count: u64,
    pub dead_letter_oldest_created_at: Option<i64>,
    pub transport_pairs: Vec<DaemonTransportPair>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup_revive: Option<nexus_contracts::StartupReviveStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<crate::daemon::memory::DaemonMemoryReport>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unlinked_agents: Vec<crate::daemon::account_launch::UnlinkedAgent>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DaemonLaneDepth {
    pub kind: String,
    pub pending: i64,
    pub claimed: i64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DaemonTransportPair {
    pub session: String,
    pub name: String,
    pub transport: String,
    pub count: usize,
}

/// Owns the bound endpoint and removes its manifest/socket on daemon shutdown.
pub struct DaemonIpcHandle {
    endpoint: DaemonIpcEndpoint,
    manifest_path: PathBuf,
    task: Option<JoinHandle<()>>,
    state: AppState,
}

impl DaemonIpcHandle {
    pub fn endpoint(&self) -> &DaemonIpcEndpoint {
        &self.endpoint
    }
    /// Normal daemon shutdown revokes live attachments and joins every accepted socket task
    /// within a bounded 2s grace window before aborting stuck listener tasks.
    pub async fn shutdown(self) {
        self.shutdown_with_budget(std::time::Duration::from_secs(2))
            .await;
    }

    /// Bounded daemon IPC shutdown using the caller's remaining shutdown deadline budget.
    pub async fn shutdown_with_budget(mut self, budget: std::time::Duration) {
        self.state.acp_channel_registry.revoke();
        self.state.acp_channel_shutdown.cancel();
        if let Some(mut task) = self.task.take() {
            if budget.is_zero() || tokio::time::timeout(budget, &mut task).await.is_err() {
                tracing::warn!(
                    budget_ms = budget.as_millis(),
                    "daemon IPC listener shutdown timed out; aborting"
                );
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for DaemonIpcHandle {
    fn drop(&mut self) {
        self.state.acp_channel_registry.revoke();
        // Keep the listener's owned JoinSet alive to drain its revoked channels. Normal shutdown
        // explicitly awaits it; Drop cannot await, but must never abort away attachment cleanup.
        self.state.acp_channel_shutdown.cancel();
        cleanup_socket_path(&self.endpoint.path);
        let _ = std::fs::remove_file(&self.manifest_path);
    }
}

/// Bind the daemon's local request socket/pipe and atomically publish its boot manifest.
pub fn spawn_daemon_ipc(
    state: AppState,
    daemon_boot_id: String,
    nexus_home: &Path,
) -> std::io::Result<DaemonIpcHandle> {
    spawn_daemon_ipc_with_provenance_probe(
        state,
        daemon_boot_id,
        nexus_home,
        Arc::new(OsProcessProvenanceProbe),
    )
}

/// Bind the daemon's local request socket/pipe using an explicit peer provenance probe.
#[doc(hidden)]
pub fn spawn_daemon_ipc_with_provenance_probe(
    state: AppState,
    daemon_boot_id: String,
    nexus_home: &Path,
    probe: Arc<dyn ProcessProvenanceProbe>,
) -> std::io::Result<DaemonIpcHandle> {
    std::fs::create_dir_all(nexus_home)?;
    let node_id = match nexus_common::derive_node_id() {
        Ok(id) => Some(id),
        Err(error) => {
            tracing::warn!(%error, "daemon IPC node identity unavailable");
            None
        }
    };
    let endpoint = DaemonIpcEndpoint {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        path: daemon_ipc_socket_path(nexus_home),
        token: Uuid::new_v4().to_string(),
        daemon_boot_id,
        created_at: now(),
        node_id,
    };
    let operator_secret = generate_operator_secret();
    match nexus_common::publish_session_operator_secret(nexus_home, &operator_secret) {
        Ok(true) => {
            tracing::debug!("published per-boot operator secret to @s session keyring");
        }
        Ok(false) => {
            tracing::debug!(
                "session keyring unavailable or restricted; local.operator.token IPC remains active"
            );
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "failed to publish operator secret to @s session keyring; local.operator.token IPC remains active"
            );
        }
    }
    let boot_secrets = Arc::new(DaemonIpcBootSecrets {
        daemon_boot_id: endpoint.daemon_boot_id.clone(),
        operator_secret,
    });
    cleanup_socket_path(&endpoint.path);
    let task = spawn_socket_listener(endpoint.clone(), state.clone(), probe, boot_secrets)?;
    let manifest_path = daemon_ipc_endpoint_manifest_path(nexus_home);
    if let Err(error) = write_daemon_ipc_endpoint(&manifest_path, &endpoint) {
        task.abort();
        cleanup_socket_path(&endpoint.path);
        return Err(error);
    }
    Ok(DaemonIpcHandle {
        endpoint,
        manifest_path,
        task: Some(task),
        state,
    })
}

pub fn daemon_ipc_endpoint_manifest_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(ENDPOINT_MANIFEST)
}

pub fn read_daemon_ipc_endpoint(nexus_home: &Path) -> Option<DaemonIpcEndpoint> {
    let raw = std::fs::read_to_string(daemon_ipc_endpoint_manifest_path(nexus_home)).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Execute one producer call against the endpoint currently published by the daemon.
///
/// The boot token is always taken from the mode-0600 manifest, not from the caller's frame. A
/// daemon restart therefore makes a stale client reconnect through the new manifest instead of
/// continuing against an obsolete store owner.
pub async fn call_daemon_ipc(
    nexus_home: &Path,
    mut request: DaemonIpcRequest,
    timeout: std::time::Duration,
) -> std::io::Result<DaemonIpcResponse> {
    let endpoint = read_daemon_ipc_endpoint(nexus_home).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "Nexus daemon IPC endpoint is unavailable; start the daemon",
        )
    })?;
    if endpoint.version != DAEMON_IPC_PROTOCOL_VERSION {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsupported daemon IPC endpoint version {}; expected {}",
                endpoint.version, DAEMON_IPC_PROTOCOL_VERSION
            ),
        ));
    }
    request.token = endpoint.token.clone();
    tokio::time::timeout(timeout, call_daemon_endpoint(&endpoint, &request))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("daemon IPC request timed out: {}", request.request_id),
            )
        })?
}

#[cfg(unix)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &DaemonIpcRequest,
) -> std::io::Result<DaemonIpcResponse> {
    let mut stream = tokio::net::UnixStream::connect(&endpoint.path).await?;
    write_request_frame(&mut stream, request).await?;
    read_response_frame(&mut stream).await
}

#[cfg(windows)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &DaemonIpcRequest,
) -> std::io::Result<DaemonIpcResponse> {
    use tokio::net::windows::named_pipe::ClientOptions;
    let mut pipe = ClientOptions::new().open(&endpoint.path)?;
    write_request_frame(&mut pipe, request).await?;
    read_response_frame(&mut pipe).await
}

#[cfg(not(any(unix, windows)))]
async fn call_daemon_endpoint(
    _endpoint: &DaemonIpcEndpoint,
    _request: &DaemonIpcRequest,
) -> std::io::Result<DaemonIpcResponse> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "daemon IPC requires Unix sockets or Windows named pipes",
    ))
}

fn write_daemon_ipc_endpoint(
    manifest_path: &Path,
    endpoint: &DaemonIpcEndpoint,
) -> std::io::Result<()> {
    let tmp = manifest_path.with_extension(format!("json.tmp-{}", std::process::id()));
    let body = serde_json::to_string_pretty(endpoint).map_err(invalid_data)?;
    std::fs::write(&tmp, format!("{body}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    let _ = std::fs::remove_file(manifest_path);
    std::fs::rename(tmp, manifest_path)
}

fn daemon_ipc_socket_path(nexus_home: &Path) -> PathBuf {
    endpoint_path_for_platform(nexus_home, cfg!(windows))
}

/// Pure platform contract kept executable on every CI host. macOS and Linux share the Unix
/// filesystem socket shape; Windows uses a stable named pipe derived from the Nexus home.
fn endpoint_path_for_platform(nexus_home: &Path, windows: bool) -> PathBuf {
    if windows {
        let key = fnv_hash_64(nexus_home.to_string_lossy().as_bytes());
        return PathBuf::from(format!(r"\\.\pipe\nexus-daemon-ipc-{key:016x}"));
    }
    nexus_home.join("daemon-ipc.sock")
}

#[allow(dead_code)]
fn fnv_hash_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(unix)]
fn spawn_socket_listener(
    endpoint: DaemonIpcEndpoint,
    state: AppState,
    probe: Arc<dyn ProcessProvenanceProbe>,
    boot_secrets: Arc<DaemonIpcBootSecrets>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = UnixListener::bind(&endpoint.path)?;
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(&endpoint.path, std::fs::Permissions::from_mode(0o600))?;
    Ok(tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let accepted = tokio::select! {
                _=state.acp_channel_shutdown.cancelled()=>break,
                _=connections.join_next(),if !connections.is_empty()=>continue,
                accepted=listener.accept(),if connections.len()<128=>accepted,
            };
            let Ok((stream, _)) = accepted else {
                break;
            };
            let provenance = match stream.peer_cred() {
                Ok(cred) => PeerProvenance::UnixSocket {
                    pid: cred.pid().and_then(|p| u32::try_from(p).ok()),
                    uid: Some(cred.uid()),
                },
                Err(_) => PeerProvenance::Missing,
            };
            let state = state.clone();
            let token = endpoint.token.clone();
            let probe = probe.clone();
            let boot_secrets = boot_secrets.clone();
            connections.spawn(async move {
                if let Err(error) = serve_connection_with_boot_secrets(
                    stream,
                    state,
                    token,
                    provenance,
                    probe,
                    Some(boot_secrets),
                )
                .await
                {
                    tracing::debug!(%error, "daemon IPC connection closed with error");
                }
            });
        }
        while connections.join_next().await.is_some() {}
    }))
}

#[cfg(windows)]
fn spawn_socket_listener(
    endpoint: DaemonIpcEndpoint,
    state: AppState,
    probe: Arc<dyn ProcessProvenanceProbe>,
    boot_secrets: Arc<DaemonIpcBootSecrets>,
) -> std::io::Result<JoinHandle<()>> {
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};
    let name = endpoint.path.to_string_lossy().into_owned();
    let first = ServerOptions::new()
        .pipe_mode(PipeMode::Byte)
        .first_pipe_instance(true)
        .create(&name)?;
    Ok(tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        let mut server = first;
        loop {
            if connections.len() >= 128 {
                tokio::select! {_=state.acp_channel_shutdown.cancelled()=>break,_=connections.join_next()=>continue}
            }
            let connected = tokio::select! {_=state.acp_channel_shutdown.cancelled()=>break,result=server.connect()=>result};
            if connected.is_err() {
                break;
            }
            let connected = server;
            let next = match ServerOptions::new().pipe_mode(PipeMode::Byte).create(&name) {
                Ok(next) => next,
                Err(_) => break,
            };
            let state = state.clone();
            let token = endpoint.token.clone();
            let probe = probe.clone();
            let boot_secrets = boot_secrets.clone();
            connections.spawn(async move {
                if let Err(error) = serve_connection_with_boot_secrets(
                    connected,
                    state,
                    token,
                    PeerProvenance::Unknown,
                    probe,
                    Some(boot_secrets),
                )
                .await
                {
                    tracing::debug!(%error, "daemon IPC pipe closed with error");
                }
            });
            server = next;
            while connections.try_join_next().is_some() {}
        }
        while connections.join_next().await.is_some() {}
    }))
}

#[cfg(not(any(unix, windows)))]
fn spawn_socket_listener(
    _endpoint: DaemonIpcEndpoint,
    _state: AppState,
    _probe: Arc<dyn ProcessProvenanceProbe>,
    _boot_secrets: Arc<DaemonIpcBootSecrets>,
) -> std::io::Result<JoinHandle<()>> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "daemon IPC requires Unix sockets or Windows named pipes",
    ))
}

#[cfg(unix)]
fn cleanup_socket_path(path: &Path) {
    let _ = std::fs::remove_file(path);
}

#[cfg(not(unix))]
fn cleanup_socket_path(_path: &Path) {}

#[path = "../../tests/unit/daemon_ipc.rs"]
mod daemon_ipc_contracts;

/// Serve exactly one request/response exchange on a connected local stream.
pub async fn serve_connection<S>(
    stream: S,
    state: AppState,
    expected_token: String,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    serve_connection_with_provenance(
        stream,
        state,
        expected_token,
        PeerProvenance::InProcessTest,
        Arc::new(OsProcessProvenanceProbe),
    )
    .await
}

/// Serve one request/response exchange with verified socket/pipe peer provenance.
pub async fn serve_connection_with_provenance<S>(
    stream: S,
    state: AppState,
    expected_token: String,
    provenance: PeerProvenance,
    probe: Arc<dyn ProcessProvenanceProbe>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    serve_connection_with_boot_secrets(stream, state, expected_token, provenance, probe, None).await
}

async fn serve_connection_with_boot_secrets<S>(
    mut stream: S,
    state: AppState,
    expected_token: String,
    provenance: PeerProvenance,
    probe: Arc<dyn ProcessProvenanceProbe>,
    boot_secrets: Option<Arc<DaemonIpcBootSecrets>>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let request = tokio::select! {
        request=read_request_frame(&mut stream)=>request?,
        _=state.acp_channel_shutdown.cancelled()=>return Ok(()),
    };
    if matches!(&request.call,DaemonIpcCall::Query {method,..} if method=="agent.acp.channel.open")
    {
        if request.version != DAEMON_IPC_PROTOCOL_VERSION || request.token != expected_token {
            let response = handle_request_inner(
                &state,
                &expected_token,
                request,
                &provenance,
                probe.as_ref(),
                boot_secrets.as_deref(),
            )
            .await;
            return write_connection_response(&mut stream, &state, &response).await;
        }
        if request
            .caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_owner)
        {
            if let Err(denial) = verify_operator_provenance_with_probe(&provenance, probe.as_ref())
            {
                let response = failure(request.request_id, codes::UNAUTHORIZED, denial.message());
                return write_connection_response(&mut stream, &state, &response).await;
            }
        } else if let Some(key) = request
            .caller
            .as_ref()
            .and_then(|caller| caller.client_key.as_deref())
            .filter(|key| !key.is_empty())
        {
            // Same session-handle process binding as every other request (T-1234): this method is
            // served before the ordinary request path, so it must not become a bypass for a
            // handle copied out of an agent's environment.
            if let Err(denied) = Box::pin(enforce_handle_binding(
                &state,
                key,
                &provenance,
                probe.as_ref(),
                false,
            ))
            .await
            {
                let response = failure(request.request_id, codes::UNAUTHORIZED, denied.message());
                return write_connection_response(&mut stream, &state, &response).await;
            }
        }
        let DaemonIpcCall::Query { params, .. } = request.call else {
            unreachable!()
        };
        // Open cancels each pre-ownership/read wait internally. Do not select/drop the whole
        // future: it may own an attachment whose explicit close must be joined before return.
        return match super::services::acp_channel::open(&state, request.caller, params).await {
            Err(error) => {
                write_connection_response(
                    &mut stream,
                    &state,
                    &store_failure(request.request_id, error),
                )
                .await
            }
            Ok((authority, attachment, ack)) => {
                // Ordinary IPC success is completely written before any plain ACP frames.
                let ack = DaemonIpcResponse::success(request.request_id, ack);
                let written = tokio::select! {
                    result=write_response_frame(&mut stream,&ack)=>result,
                    _=state.acp_channel_shutdown.cancelled()=>Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"ACP shutdown")),
                };
                if let Err(error) = written {
                    let _ = attachment.close().await;
                    return Err(error);
                }
                super::acp_channel_socket::run(stream, authority, attachment).await
            }
        };
    }
    let shutdown = matches!(&request.call, DaemonIpcCall::Query { method, .. }
        if method == "local.daemon.shutdown");
    let ipc_started = std::time::Instant::now();
    let (ipc_mode, ipc_op) = match &request.call {
        DaemonIpcCall::Query { method, .. } => ("query", method.clone()),
        DaemonIpcCall::Command { kind, .. } => ("command", kind.clone()),
        DaemonIpcCall::Enqueue { kind, .. } => ("enqueue", kind.clone()),
    };
    let trace_id = extract_ipc_trace_id(&request).unwrap_or_else(nexus_common::new_trace_id);
    let client_message_id = extract_ipc_param_str(&request, &["clientMessageId", "client_message_id"]);
    let ipc_agent = extract_ipc_param_str(&request, &["agent", "agentId", "agent_id", "to", "name"])
        .or_else(|| request.caller.as_ref().and_then(|c| c.name.clone()));
    let ipc_session = extract_ipc_param_str(&request, &["sessionId", "session_id", "session"])
        .or_else(|| request.caller.as_ref().and_then(|c| c.session_id.clone()));
    let ipc_span = tracing::info_span!(
        target: "nexus::ipc",
        "daemon_ipc",
        trace_id = %trace_id,
        request_id = %request.request_id,
        client_message_id = client_message_id.as_deref().unwrap_or(""),
        agent = ipc_agent.as_deref().unwrap_or(""),
        session_id = ipc_session.as_deref().unwrap_or("")
    );
    let response = {
        use tracing::Instrument as _;
        tokio::select! {
            response=handle_request_inner(&state,&expected_token,request,&provenance,probe.as_ref(),boot_secrets.as_deref()).instrument(ipc_span.clone())=>response,
            _=state.acp_channel_shutdown.cancelled()=>return Ok(()),
        }
    };
    let duration_ms = ipc_started.elapsed().as_millis() as u64;
    {
        let _enter = ipc_span.enter();
        if let Some(err) = response.error.as_ref() {
            tracing::warn!(
                target: "nexus::ipc",
                event = "daemon.ipc.call",
                outcome = "fail",
                trace_id = %trace_id,
                client_message_id = client_message_id.as_deref().unwrap_or(""),
                agent = ipc_agent.as_deref().unwrap_or(""),
                session_id = ipc_session.as_deref().unwrap_or(""),
                mode = ipc_mode,
                operation = %ipc_op,
                duration_ms,
                error_code = err.code,
                error = %err.message,
                "daemon IPC call failed"
            );
        } else {
            tracing::info!(
                target: "nexus::ipc",
                event = "daemon.ipc.call",
                outcome = "ok",
                trace_id = %trace_id,
                client_message_id = client_message_id.as_deref().unwrap_or(""),
                agent = ipc_agent.as_deref().unwrap_or(""),
                session_id = ipc_session.as_deref().unwrap_or(""),
                mode = ipc_mode,
                operation = %ipc_op,
                duration_ms,
                "daemon IPC call completed"
            );
        }
    }
    let written = tokio::select! {
        result=write_response_frame(&mut stream,&response)=>result,
        _=state.acp_channel_shutdown.cancelled()=>return Ok(()),
    };
    // Attempt the ACK before waking main, which drops the listening task. A lost ACK does not
    // revoke an admitted stop; the caller verifies actual process exit, never resends to a new PID.
    if shutdown && response.error.is_none() {
        state.request_shutdown();
    }
    written
}

fn ipc_call_params(request: &DaemonIpcRequest) -> &serde_json::Value {
    match &request.call {
        DaemonIpcCall::Query { params, .. }
        | DaemonIpcCall::Command { params, .. }
        | DaemonIpcCall::Enqueue { params, .. } => params,
    }
}

fn extract_ipc_param_str(request: &DaemonIpcRequest, keys: &[&str]) -> Option<String> {
    let params = ipc_call_params(request);
    for key in keys {
        if let Some(val) = params.get(key).and_then(|v| v.as_str()).map(str::trim) {
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

fn extract_ipc_trace_id(request: &DaemonIpcRequest) -> Option<String> {
    if let Some(found) = extract_ipc_param_str(request, &["traceId", "trace_id"]) {
        return Some(found);
    }
    let req_id = request.request_id.trim();
    if req_id.starts_with("tr_") {
        let base = req_id.split(':').next().unwrap_or(req_id).trim();
        if !base.is_empty() {
            return Some(base.to_string());
        }
    }
    None
}

/// Error ACKs own the same shutdown boundary as successful ordinary exchanges. A peer which
/// refuses to read a rejection must not retain an accepted listener task during daemon drain.
async fn write_connection_response<W: AsyncWrite + Unpin>(
    writer: &mut W,
    state: &AppState,
    response: &DaemonIpcResponse,
) -> std::io::Result<()> {
    tokio::select! {
        result=write_response_frame(writer,response)=>result,
        _=state.acp_channel_shutdown.cancelled()=>Ok(()),
    }
}

pub async fn write_request_frame<W>(
    writer: &mut W,
    request: &DaemonIpcRequest,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    write_json_frame(writer, request).await
}

pub async fn read_request_frame<R>(reader: &mut R) -> std::io::Result<DaemonIpcRequest>
where
    R: AsyncRead + Unpin,
{
    read_json_frame(reader).await
}

pub async fn write_response_frame<W>(
    writer: &mut W,
    response: &DaemonIpcResponse,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    write_json_frame(writer, response).await
}

pub async fn read_response_frame<R>(reader: &mut R) -> std::io::Result<DaemonIpcResponse>
where
    R: AsyncRead + Unpin,
{
    read_json_frame(reader).await
}

async fn write_json_frame<W, T>(writer: &mut W, value: &T) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: serde::Serialize,
{
    let payload = serde_json::to_vec(value).map_err(invalid_data)?;
    if payload.len() > MAX_DAEMON_IPC_FRAME_LEN {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("daemon IPC frame too large: {}", payload.len()),
        ));
    }
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    writer.flush().await
}

async fn read_json_frame<R, T>(reader: &mut R) -> std::io::Result<T>
where
    R: AsyncRead + Unpin,
    T: serde::de::DeserializeOwned,
{
    let len = reader.read_u32().await? as usize;
    if len > MAX_DAEMON_IPC_FRAME_LEN {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("daemon IPC frame too large: {len}"),
        ));
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await?;
    serde_json::from_slice(&payload).map_err(invalid_data)
}

fn invalid_data(error: serde_json::Error) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}

/// Validate and execute one already-decoded local IPC request.
///
/// The socket server calls [`handle_request_with_provenance`] after extracting kernel peer
/// credentials. Keeping this thin wrapper preserves in-process non-socket unit tests without
/// bypassing peer checks on any real socket or pipe connection.
pub async fn handle_request(
    state: &AppState,
    expected_token: &str,
    request: DaemonIpcRequest,
) -> DaemonIpcResponse {
    handle_request_with_provenance(
        state,
        expected_token,
        request,
        &PeerProvenance::InProcessTest,
        &OsProcessProvenanceProbe,
    )
    .await
}

/// Validate peer provenance and execute one decoded local IPC request.
pub async fn handle_request_with_provenance(
    state: &AppState,
    expected_token: &str,
    request: DaemonIpcRequest,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> DaemonIpcResponse {
    handle_request_inner(state, expected_token, request, provenance, probe, None).await
}

/// A handle minted for a daemon-launched runtime is only usable from that runtime's process tree
/// (T-1234). The bound root is the pid the launcher recorded in the runtime process ledger.
/// Callers with no bound root (operator, humans, adopted sessions, a dead root) keep today's
/// checks, and so does the Gateway, which forwards handles under the IPC token.
async fn enforce_handle_binding(
    state: &AppState,
    key: &str,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    allow_mcp_hub: bool,
) -> Result<(), super::handle_binding::HandleBindingDenied> {
    // Connection kinds without a peer pid source never need the lookup.
    if !matches!(
        provenance,
        PeerProvenance::UnixSocket { .. } | PeerProvenance::Missing
    ) {
        return Ok(());
    }
    let Ok(Some(session)) = Sessions::new(&state.store)
        .find_by_client_key_any_project(key)
        .await
    else {
        return Ok(());
    };
    let root = nexus_store::repos::AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.session_id.0)
        .await
        .ok()
        .flatten()
        .filter(|runtime| runtime.active && runtime.stopped_at.is_none())
        .and_then(|runtime| runtime.runtime_process_ids())
        .map(|ids| ids.os_pid);
    let home = crate::daemon::lifecycle::nexus_home();
    let forwarder = super::handle_binding::gateway_pid(&home);
    if allow_mcp_hub {
        let hub_pid = super::handle_binding::mcp_hub_pid(&home);
        let current_exe = std::env::current_exe().ok();
        super::handle_binding::verify_handle_binding_with_mcp_hub(
            provenance,
            root,
            forwarder,
            hub_pid,
            current_exe.as_deref(),
            probe,
        )
    } else {
        super::handle_binding::verify_handle_binding(provenance, root, forwarder, probe)
    }
}

async fn handle_request_inner(
    state: &AppState,
    expected_token: &str,
    request: DaemonIpcRequest,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
) -> DaemonIpcResponse {
    let request_id = request.request_id.clone();
    if request.version != DAEMON_IPC_PROTOCOL_VERSION {
        return failure(
            request_id,
            codes::INVALID_REQUEST,
            format!(
                "unsupported daemon IPC version {}; expected {}",
                request.version, DAEMON_IPC_PROTOCOL_VERSION
            ),
        );
    }
    if request.token != expected_token {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "stale or invalid daemon IPC token",
        );
    }
    if request
        .caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_owner)
    {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return failure(request_id, codes::UNAUTHORIZED, denial.message());
        }
    } else if let Some(key) = request
        .caller
        .as_ref()
        .and_then(|caller| caller.client_key.as_deref())
        .filter(|key| !key.is_empty())
    {
        if let Err(denied) =
            Box::pin(enforce_handle_binding(state, key, provenance, probe, true)).await
        {
            return failure(request_id, codes::UNAUTHORIZED, denied.message());
        }
    }

    match request.call {
        DaemonIpcCall::Command {
            command_id,
            kind,
            params,
            idempotency_key,
        } => {
            handle_command_boxed(
                state,
                request_id,
                request.caller,
                provenance,
                command_id,
                kind,
                params,
                idempotency_key,
            )
            .await
        }
        DaemonIpcCall::Enqueue {
            command_id,
            kind,
            params,
            idempotency_key,
        } => {
            handle_enqueue_boxed(
                state,
                request_id,
                request.caller,
                provenance,
                command_id,
                kind,
                params,
                idempotency_key,
            )
            .await
        }
        DaemonIpcCall::Query { method, params } => {
            handle_query_boxed(
                state,
                request_id,
                request.caller,
                method,
                params,
                boot_secrets,
            )
            .await
        }
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn handle_command_boxed<'a>(
    state: &'a AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &'a PeerProvenance,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DaemonIpcResponse> + Send + 'a>> {
    Box::pin(handle_command(
        state,
        request_id,
        caller,
        provenance,
        command_id,
        kind,
        params,
        idempotency_key,
    ))
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn handle_enqueue_boxed<'a>(
    state: &'a AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &'a PeerProvenance,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DaemonIpcResponse> + Send + 'a>> {
    Box::pin(handle_enqueue(
        state,
        request_id,
        caller,
        provenance,
        command_id,
        kind,
        params,
        idempotency_key,
    ))
}

#[inline(never)]
fn handle_query_boxed<'a>(
    state: &'a AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: String,
    params: Value,
    boot_secrets: Option<&'a DaemonIpcBootSecrets>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = DaemonIpcResponse> + Send + 'a>> {
    Box::pin(handle_query(
        state,
        request_id,
        caller,
        method,
        params,
        boot_secrets,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn handle_enqueue(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> DaemonIpcResponse {
    let (row, caller_validated_boot_epoch, caller_device_authority_json) =
        match command_row_for_acceptance(
            state,
            caller,
            provenance,
            command_id,
            kind,
            params,
            idempotency_key,
        )
        .await
        {
            Ok(row) => row,
            Err(error) => return store_failure(request_id, error),
        };
    let commands = CommandIntents::new(&state.store);
    let durable_command_id = match insert_before_shutdown_fence(
        state,
        row,
        caller_validated_boot_epoch.as_deref(),
        caller_device_authority_json.as_deref(),
    )
    .await
    {
        Ok(command_id) => command_id,
        Err(error) => return store_failure(request_id, error),
    };
    let receipt = match commands.receipt(&durable_command_id).await {
        Ok(Some(receipt)) => receipt,
        Ok(None) => {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("command intent disappeared: {durable_command_id}"),
            )
        }
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    DaemonIpcResponse::success(
        request_id,
        json!({
            "commandId": receipt.command_id,
            "status": receipt.status,
            "createdAt": receipt.created_at,
            "revision": receipt.revision,
            "sessionId": receipt.session_id,
            "seq": receipt.seq,
        }),
    )
}

async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: String,
    params: Value,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
) -> DaemonIpcResponse {
    if method == "local.operator.token" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.operator.token requires local operator authority",
            );
        }
        let Some(secrets) = boot_secrets else {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                "daemon operator token is unavailable outside daemon IPC listener",
            );
        };
        let caller = caller.expect("checked above");
        let project = if caller.project.trim().is_empty() {
            state.project.clone()
        } else {
            caller.project
        };
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "token": secrets.operator_secret,
                "daemonBootId": secrets.daemon_boot_id,
                "name": local_operator_display_name(),
                "project": project,
            }),
        );
    }
    if method.starts_with(super::system_identities::METHOD_PREFIX) {
        // T-898: system identities are created and controlled only with local operator proof.
        // T-1296: a privileged agent may list, show, revoke and restore them (operator authority);
        // `ensure` mints a credential for another identity and stays with the operator.
        let operator_only = method == "local.system.ensure";
        let authorized = if operator_only {
            caller.as_ref().is_some_and(is_local_operator)
        } else {
            has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await
        };
        if !authorized {
            return failure(
                request_id,
                codes::FORBIDDEN,
                format!("{method} requires local operator authority"),
            );
        }
        let caller = caller.expect("checked above");
        let project = if caller.project.trim().is_empty() {
            state.project.clone()
        } else {
            caller.project
        };
        return match super::system_identities::handle(&state.store, &method, params, &project).await
        {
            Ok(result) => DaemonIpcResponse::success(request_id, result),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method == "local.peerVisibility.resolveGroup" {
        return peer_visibility_group::handle_query(state, request_id, caller, params).await;
    }
    if session_bindings::is_session_binding_method(&method) {
        return session_bindings::handle_query(state, request_id, caller, &method, params).await;
    }
    if account_bindings::is_account_binding_method(&method) {
        return account_bindings::handle_query(state, request_id, caller, &method, params).await;
    }
    if plugin_db::is_plugin_db_method(&method) {
        return plugin_db::handle_query(state, request_id, caller, &method, params).await;
    }
    if plugin_control::is_plugin_control_method(&method) {
        return plugin_control::handle_query(state, request_id, caller, &method, params).await;
    }
    if plugin_mcp::is_plugin_mcp_method(&method) {
        return plugin_mcp::handle_query(state, request_id, caller, &method, params).await;
    }
    if local_bridge::is_local_bridge_method(&method) {
        return local_bridge::handle_query(state, request_id, caller, &method, params).await;
    }
    if method == "local.daemon.shutdown" {
        if !caller.as_ref().is_some_and(is_local_operator) {
            return failure(
                request_id,
                codes::UNAUTHORIZED,
                "daemon shutdown requires local operator authority",
            );
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct ShutdownRequest {
            process_id: u32,
        }
        let Ok(request) = serde_json::from_value::<ShutdownRequest>(params) else {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "daemon shutdown requires exact processId",
            );
        };
        if request.process_id != std::process::id() {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "daemon process changed; refusing shutdown",
            );
        }
        return DaemonIpcResponse::success(request_id, json!({"accepted": true}));
    }
    if method == "local.store.export" {
        return handle_local_store_export_query(state, request_id, caller, params).await;
    }
    if method == "local.store.read" {
        if state.store.has_split_authority() {
            return failure(
                request_id,
                codes::METHOD_NOT_FOUND,
                "daemon store reads are unavailable; use the Nexus Gateway REST API",
            );
        }
        return handle_local_store_read_query(state, request_id, caller, params).await;
    }
    if method == "local.lifecycle.status" {
        return handle_local_lifecycle_status(state, request_id, caller, params).await;
    }
    if method == "local.sessionQueue.read" {
        return handle_local_session_queue_read(state, request_id, caller, params).await;
    }
    if method == "local.sessionQueue.mutate" {
        return handle_local_session_queue_mutation(state, request_id, caller, params).await;
    }
    if method == "local.humanRead.markDelivered" {
        return handle_local_human_read_settlement(state, request_id, caller, params).await;
    }
    if method == "local.daemon.sendNowCapability" {
        return DaemonIpcResponse::success(request_id, json!({"available": true}));
    }
    if method == "local.daemon.agentAvatarCapability" {
        return DaemonIpcResponse::success(request_id, json!({"available": true}));
    }
    if method == "local.runtime.subagents" {
        return handle_local_runtime_subagents_query(state, request_id, caller).await;
    }
    if method == "local.runtime.subagentsRecent" {
        return handle_local_runtime_subagents_recent_query(state, request_id, caller, params).await;
    }
    if method == "local.daemon.storeStatus" {
        return handle_local_daemon_status_query(state, request_id, caller).await;
    }
    if matches!(
        method.as_str(),
        "local.gateway.deliveryMode.show" | "local.gateway.deliveryMode.set"
    ) {
        return handle_local_gateway_delivery_mode_query(
            state, request_id, caller, &method, params,
        )
        .await;
    }
    if matches!(
        method.as_str(),
        "local.settings.agentMemory.get"
            | "local.settings.agentMemory.set"
            | "local.settings.agentMemory.getAgent"
            | "local.settings.agentMemory.setAgent"
            | "local.settings.agentMemory.deleteAgent"
    ) {
        return handle_local_agent_memory_query(state, request_id, caller, &method, params).await;
    }
    if method == "local.mcp.resolveIdentity" {
        return handle_local_mcp_identity_query(state, request_id, caller, params).await;
    }
    if method == "local.caller.resolve" {
        return handle_local_caller_resolve_query(state, request_id, caller, params).await;
    }
    if method == "local.reply.target" {
        return handle_local_reply_target_query(state, request_id, caller, params).await;
    }
    if matches!(
        method.as_str(),
        "local.deviceAuthority.syncPolicy"
            | "local.deviceAuthority.syncDevice"
            | "local.deviceAuthority.getState"
    ) {
        return handle_local_device_authority_query(state, request_id, caller, &method, params)
            .await;
    }
    if matches!(
        method.as_str(),
        "local.terminal.describe" | "local.terminal.revivePlan" | "local.terminal.switchSession"
    ) {
        return handle_local_terminal_query(state, request_id, caller, &method, &params).await;
    }
    if method == "whoami"
        && caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_owner)
    {
        let caller = caller.expect("checked above");
        let (session_id, name) =
            if let Some(owner) = super::device_authority::gateway_owner_caller_from_ipc(&caller) {
                (owner.session, Some(owner.name))
            } else {
                (
                    SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
                    Some(local_operator_display_name()),
                )
            };
        return DaemonIpcResponse::success(
            request_id,
            serde_json::to_value(Whoami {
                agent_id: None,
                name,
                session_id,
                role: None,
                tier: Tier::Admin,
                project: caller.project,
                presence: Presence::Online,
            })
            .unwrap_or(Value::Null),
        );
    }
    let peer_kind = caller
        .as_ref()
        .filter(|c| method == "bus.send" && is_gateway_delegated_peer_principal(&method, c))
        .map(|c| c.kind);
    let (caller, registered) = match caller {
        None => (None, None),
        Some(caller) if is_local_operator(&caller) => (
            Some(Caller {
                agent_id: None,
                session: SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
                name: local_operator_display_name(),
                project: caller.project,
                tier: Tier::Admin,
                locality: Default::default(),
                access: None,
                principal_id: None,
            }),
            None,
        ),
        Some(evidence) if is_gateway_service(&evidence) => {
            if !GATEWAY_SERVICE_RPC_METHODS.contains(&method.as_str()) {
                return failure(
                    request_id,
                    codes::UNAUTHORIZED,
                    format!("the Gateway service principal may not call {method}"),
                );
            }
            (
                Some(Caller {
                    agent_id: None,
                    session: SessionId(GATEWAY_SERVICE_SESSION_ID.into()),
                    name: "Nexus Gateway".into(),
                    project: evidence.project,
                    tier: Tier::Admin,
                    locality: Locality::Local,
                    access: Some("gateway".into()),
                    principal_id: Some("gateway".into()),
                }),
                None,
            )
        }
        Some(evidence)
            if super::device_authority::is_verified_gateway_owner_ipc_caller(&evidence) =>
        {
            (
                super::device_authority::gateway_owner_caller_from_ipc(&evidence),
                None,
            )
        }
        Some(evidence) if evidence.device_authority.is_some() => {
            match super::device_authority::verify_remote_device_authority(
                &state.store,
                &evidence,
                &method,
                &params,
                now(),
            )
            .await
            {
                Ok(verified) => (Some(verified.caller), None),
                Err(error) => return store_failure(request_id, error),
            }
        }
        Some(evidence) if is_gateway_delegated_peer_principal(&method, &evidence) => (
            Some(Caller {
                agent_id: None,
                session: SessionId(
                    evidence
                        .session_id
                        .clone()
                        .expect("verified peer query caller has a session id"),
                ),
                name: evidence
                    .name
                    .clone()
                    .expect("verified peer query caller has a qualified name"),
                project: evidence.project.clone(),
                tier: Tier::Agent,
                locality: Locality::Trusted,
                access: evidence.access.clone(),
                principal_id: evidence.principal_id.clone(),
            }),
            None,
        ),
        Some(evidence) => {
            match resolve_registered_query_caller_with_session(state, &evidence).await {
                Ok((caller, row)) => (
                    Some(caller),
                    Some(RegisteredQueryCredential {
                        evidence,
                        session: row.session_id,
                    }),
                ),
                Err(error) => return store_failure(request_id, error),
            }
        }
    };
    let route = crate::daemon::routing::route_request_with_sender_kind(
        state,
        caller,
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method,
            params: Some(params),
        },
        None,
        peer_kind,
    );
    let response = REGISTERED_QUERY_CREDENTIAL.scope(registered, route).await;
    match (response.result, response.error) {
        (Some(result), None) => DaemonIpcResponse::success(request_id, result),
        (_, Some(error)) => DaemonIpcResponse::failure(request_id, error),
        _ => failure(
            request_id,
            codes::INTERNAL_ERROR,
            "daemon query returned neither a result nor an error",
        ),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalGatewayDeliveryModeSetRequest {
    delivery_mode: String,
}

async fn handle_local_gateway_delivery_mode_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "Gateway delivery-mode control requires local operator authority",
        );
    }
    let Some(publisher) = state.ws.gateway_stream_publisher() else {
        return failure(
            request_id,
            codes::INTERNAL_ERROR,
            "daemon Gateway projection publisher is unavailable",
        );
    };
    if method == "local.gateway.deliveryMode.set" {
        let request: LocalGatewayDeliveryModeSetRequest = match serde_json::from_value(params) {
            Ok(request) => request,
            Err(error) => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid Gateway delivery-mode request: {error}"),
                )
            }
        };
        let mode = match request.delivery_mode.parse() {
            Ok(mode) => mode,
            Err(error) => return failure(request_id, codes::INVALID_PARAMS, error),
        };
        publisher.set_projection_delivery_mode(mode);
    }
    let stats = publisher.projection_stats();
    DaemonIpcResponse::success(
        request_id,
        json!({
            "configured": gateway_delivery_mode_token(stats.delivery_mode),
            "effective": gateway_delivery_mode_token(stats.delivery_mode),
            "daemonEpoch": stats.daemon_epoch,
            "events": stats.events,
            "bytes": stats.bytes,
            "gaps": stats.gaps,
            "dropped": stats.dropped,
            "coalesced": stats.coalesced,
            "ackedThrough": stats.acked_through,
            "nextSeq": stats.next_seq,
            "resyncRequired": stats.resync_required,
        }),
    )
}

fn gateway_delivery_mode_token(mode: nexus_common::GatewayProjectionDeliveryMode) -> &'static str {
    match mode {
        nexus_common::GatewayProjectionDeliveryMode::Buffered => "buffered",
        nexus_common::GatewayProjectionDeliveryMode::BestEffort => "best_effort",
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalAgentMemoryAgentTarget {
    agent_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalAgentMemorySetAgentRequest {
    agent_id: String,
    #[serde(default)]
    mode: Option<nexus_common::AgentMemoryMode>,
    #[serde(default, alias = "memory_high")]
    memory_high: Option<String>,
    #[serde(default, alias = "memory_max")]
    memory_max: Option<String>,
    #[serde(default, alias = "tasks_max")]
    tasks_max: Option<u64>,
    #[serde(default, alias = "agy_go_mem_limit")]
    agy_go_mem_limit: Option<String>,
    #[serde(default)]
    env: std::collections::BTreeMap<String, String>,
}

async fn handle_local_agent_memory_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "agent memory settings require local operator authority",
        );
    }
    if method == "local.settings.agentMemory.get" {
        let response = state.agent_memory_settings_response();
        return match serde_json::to_value(response) {
            Ok(value) => DaemonIpcResponse::success(request_id, value),
            Err(error) => failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("serialize agent memory settings: {error}"),
            ),
        };
    }

    if method == "local.settings.agentMemory.getAgent" {
        let req: LocalAgentMemoryAgentTarget = match serde_json::from_value(params) {
            Ok(req) => req,
            Err(error) => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid agent memory target payload: {error}"),
                );
            }
        };
        let response = match state.agent_memory_agent_response(&req.agent_id).await {
            Ok(response) => response,
            Err(error) => return failure(request_id, codes::INVALID_PARAMS, error),
        };
        return match serde_json::to_value(response) {
            Ok(value) => DaemonIpcResponse::success(request_id, value),
            Err(error) => failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("serialize agent memory settings: {error}"),
            ),
        };
    }

    if method == "local.settings.agentMemory.setAgent" {
        let req: LocalAgentMemorySetAgentRequest = match serde_json::from_value(params) {
            Ok(req) => req,
            Err(error) => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid per-agent memory override payload: {error}"),
                );
            }
        };
        let update = nexus_common::AgentMemoryAgentUpdate {
            mode: req.mode,
            memory_high: req.memory_high,
            memory_max: req.memory_max,
            tasks_max: req.tasks_max,
            agy_go_mem_limit: req.agy_go_mem_limit,
            env: req.env,
        };
        let response = match state.set_agent_memory_override(&req.agent_id, update).await {
            Ok(response) => response,
            Err(crate::daemon::app::AgentMemoryOverrideError::Invalid(error)) => {
                return failure(request_id, codes::INVALID_PARAMS, error);
            }
            Err(crate::daemon::app::AgentMemoryOverrideError::Persist(error)) => {
                return failure(request_id, codes::INTERNAL_ERROR, error);
            }
        };
        return match serde_json::to_value(response) {
            Ok(value) => DaemonIpcResponse::success(request_id, value),
            Err(error) => failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("serialize agent memory settings: {error}"),
            ),
        };
    }

    if method == "local.settings.agentMemory.deleteAgent" {
        let req: LocalAgentMemoryAgentTarget = match serde_json::from_value(params) {
            Ok(req) => req,
            Err(error) => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid agent memory target payload: {error}"),
                );
            }
        };
        let response = match state.delete_agent_memory_override(&req.agent_id).await {
            Ok(response) => response,
            Err(crate::daemon::app::AgentMemoryOverrideError::Invalid(error)) => {
                return failure(request_id, codes::INVALID_PARAMS, error);
            }
            Err(crate::daemon::app::AgentMemoryOverrideError::Persist(error)) => {
                return failure(request_id, codes::INTERNAL_ERROR, error);
            }
        };
        return match serde_json::to_value(response) {
            Ok(value) => DaemonIpcResponse::success(request_id, value),
            Err(error) => failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("serialize agent memory settings: {error}"),
            ),
        };
    }

    let update: nexus_common::AgentMemorySettingsUpdate = match serde_json::from_value(params) {
        Ok(update) => update,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid agent memory settings payload: {error}"),
            );
        }
    };
    let next = match update.into_settings() {
        Ok(settings) => settings,
        Err(error) => return failure(request_id, codes::INVALID_PARAMS, error),
    };
    let response = match state.update_agent_memory_settings(next) {
        Ok(response) => response,
        Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error),
    };
    match serde_json::to_value(response) {
        Ok(value) => DaemonIpcResponse::success(request_id, value),
        Err(error) => failure(
            request_id,
            codes::INTERNAL_ERROR,
            format!("serialize agent memory settings: {error}"),
        ),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalStoreExportRequest {
    kind: String,
    cursor: Option<String>,
    #[serde(default = "default_legacy_export_limit")]
    limit: u32,
}

fn default_legacy_export_limit() -> u32 {
    200
}

async fn handle_local_store_export_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    // T-1296 (review r2): whole-store export is a raw store primitive (every message,
    // notification and thread on the node), not operator authority: privileged agents never get it.
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "legacy Gateway export requires local operator authority",
        );
    }
    let request: LocalStoreExportRequest = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid legacy Gateway export request: {error}"),
            )
        }
    };
    let (use_identity_conn, table) = match request.kind.as_str() {
        "identities" => (true, "agents"),
        "runtimes" => (true, "agent_runtimes"),
        "threads" => (false, "threads"),
        "thread_members" => (false, "thread_members"),
        "topics" => (false, "topics"),
        "topic_subscriptions" => (false, "subscriptions"),
        "messages" => (false, "messages"),
        "notifications" => (false, "notifications"),
        "delivery_outcomes" => (false, "in_flight"),
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("unsupported legacy Gateway export kind: {}", request.kind),
            )
        }
    };
    if !(1..=500).contains(&request.limit) {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "legacy Gateway export limit must be between 1 and 500",
        );
    }
    let after_rowid = match request.cursor.as_deref().unwrap_or("0").parse::<i64>() {
        Ok(cursor) if cursor >= 0 => cursor,
        _ => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "legacy Gateway export cursor must be a non-negative integer",
            )
        }
    };
    let fetch_limit = i64::from(request.limit) + 1;
    let sql = format!(
        "SELECT rowid AS _cursor, * FROM {table} WHERE rowid > ?1 ORDER BY rowid ASC LIMIT ?2"
    );
    let conn = if use_identity_conn {
        state.store.identity_conn()
    } else {
        state.store.conn.clone()
    };
    let mut rows = match conn
        .query(&sql, libsql::params![after_rowid, fetch_limit])
        .await
    {
        Ok(rows) => rows,
        Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
    };
    let columns = (0..rows.column_count())
        .map(|index| rows.column_name(index).unwrap_or("").to_string())
        .collect::<Vec<_>>();
    let mut output = Vec::new();
    loop {
        let row = match rows.next().await {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
        };
        let cursor = match row.get::<i64>(0) {
            Ok(cursor) => cursor,
            Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
        };
        let mut object = serde_json::Map::new();
        for (index, column) in columns.iter().enumerate().skip(1) {
            let value = match row.get_value(index as i32) {
                Ok(value) => sql_to_json_value(value),
                Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
            };
            object.insert(column.clone(), value);
        }
        output.push((cursor, Value::Object(object)));
    }
    let has_more = output.len() > request.limit as usize;
    output.truncate(request.limit as usize);
    let next_cursor = has_more
        .then(|| output.last().map(|(cursor, _)| cursor.to_string()))
        .flatten();
    DaemonIpcResponse::success(
        request_id,
        json!({
            "kind": request.kind,
            "authority": if use_identity_conn { "identity" } else { "transport" },
            "rows": output.into_iter().map(|(_, row)| row).collect::<Vec<_>>(),
            "nextCursor": next_cursor,
        }),
    )
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalHumanReadSettlementRequest {
    session_id: String,
    message_ids: Vec<MessageId>,
    now: i64,
}

async fn handle_local_human_read_settlement(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "human read settlement requires local operator authority",
        );
    }
    let request: LocalHumanReadSettlementRequest = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid human read settlement: {error}"),
            )
        }
    };
    match Inbox::new(&state.store)
        .mark_human_read_delivered(&request.session_id, &request.message_ids, request.now)
        .await
    {
        Ok(changed) => DaemonIpcResponse::success(request_id, json!({ "changed": changed })),
        Err(error) => store_failure(request_id, error.to_contract_error()),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalSessionQueueMutationRequest {
    project: String,
    now: i64,
    request: CommandQueueMutationRequest,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalSessionQueueReadRequest {
    #[serde(default)]
    project: Option<String>,
    /// Trusted Gateway read-gate evidence, not a public client-selected ownership flag.
    #[serde(default)]
    requester: Option<DaemonIpcCaller>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    expected_session_id: Option<String>,
    #[serde(default)]
    events_after: Option<i64>,
    #[serde(default)]
    client_message_id: Option<String>,
}

/// T-795: exact operator lifecycle command status by id. `local.store.read` is unavailable under
/// split store authority, so the Gateway reads only the three lifecycle command kinds here.
async fn handle_local_lifecycle_status(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "lifecycle status reads require local operator authority",
        );
    }
    let Some(command_id) = params
        .get("commandId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
    else {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "lifecycle status requires an exact commandId",
        );
    };
    use nexus_store::command_kinds::harness;
    let row = match CommandIntents::new(&state.store).get(command_id).await {
        Ok(row) => row.filter(|row| {
            matches!(
                row.kind.as_str(),
                harness::REVIVE | harness::RECOVER | harness::RESTART | harness::STOP
            )
        }),
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    let Some(row) = row else {
        return DaemonIpcResponse::success(request_id, json!({ "command": null }));
    };
    let parse = |raw: &Option<String>| {
        raw.as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(Value::Null)
    };
    let request: Value = serde_json::from_str(&row.request_json).unwrap_or(Value::Null);
    DaemonIpcResponse::success(
        request_id,
        json!({ "command": {
            "commandId": row.command_id,
            "kind": row.kind,
            "status": row.status,
            "sessionId": request.get("sessionId").cloned().unwrap_or(Value::Null),
            "error": parse(&row.error_json),
            "revision": row.revision,
        }}),
    )
}

async fn handle_local_session_queue_read(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    let is_device_caller = caller
        .as_ref()
        .is_some_and(|c| c.device_authority.is_some());
    if let Some(evidence) = caller.as_ref().filter(|_| is_device_caller) {
        if let Err(error) = super::device_authority::verify_remote_device_authority(
            &state.store,
            evidence,
            "local.sessionQueue.read",
            &params,
            now(),
        )
        .await
        {
            return store_failure(request_id, error);
        }
    } else if !has_ipc_operator_authority(
        state,
        caller.as_ref(),
        is_local_operator_or_gateway_owner,
    )
    .await
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "session queue reads require local operator authority",
        );
    }
    if let Err(error) = nexus_contracts::prompt::validate_expected_session(&params) {
        return store_failure(request_id, error);
    }
    if let Some(id) = params.get("clientMessageId") {
        if !id.as_str().is_some_and(|id| {
            !id.trim().is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
        }) || params.get("expectedSessionId").is_none()
            || params.get("eventsAfter").is_some()
        {
            return failure(request_id, codes::INVALID_PARAMS, "submission lookup requires valid clientMessageId and an exact session pair, without eventsAfter");
        }
    }
    let request: LocalSessionQueueReadRequest = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid session queue read: {error}"),
            )
        }
    };
    let queue = CommandQueue::new(&state.store);
    if request.events_after.is_some() && request.expected_session_id.is_some() {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "eventsAfter is a global read and cannot select an exact lane",
        );
    }
    let requester = if is_device_caller {
        caller.clone()
    } else if request.requester.is_some() {
        resolve_queue_requester(
            state,
            request.project.as_deref(),
            request.requester.as_ref(),
        )
        .await
    } else if caller
        .as_ref()
        .is_some_and(super::device_authority::is_verified_gateway_owner_ipc_caller)
    {
        resolve_queue_requester(state, request.project.as_deref(), caller.as_ref()).await
    } else {
        None
    };
    let result: Result<Value, ContractError> = match request.events_after {
        Some(after_seq) if after_seq >= 0 => queue
            .events_for_requester(after_seq, requester.as_ref())
            .await
            .map_err(|error| error.to_contract_error())
            .map(|page| {
                json!({
                    "events": page.events,
                    "nextSeq": page.next_seq,
                    "latestSeq": page.latest_seq,
                    "gap": page.gap,
                })
            }),
        Some(_) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "eventsAfter must be a non-negative integer",
            )
        }
        None => {
            let name = request
                .name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty());
            if name.is_none() && request.agent_id.is_none() {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "name or agentId is required",
                );
            }
            let active_sessions = state.agent.active_turn_sessions();
            let snapshot = if let Some(client_id) = request.client_message_id.as_deref() {
                let Some(requester) = requester.as_ref() else {
                    return failure(
                        request_id,
                        codes::UNAUTHORIZED,
                        "submission lookup requires authenticated requester evidence",
                    );
                };
                queue
                    .snapshot_for_submission(
                        request.agent_id.as_ref().expect("validated exact pair"),
                        request
                            .expected_session_id
                            .as_deref()
                            .expect("validated exact pair"),
                        client_id,
                        requester,
                    )
                    .await
            } else {
                queue
                    .snapshot_for_requester(
                        name,
                        request.agent_id.as_ref(),
                        request.expected_session_id.as_deref(),
                        &active_sessions,
                        requester.as_ref(),
                    )
                    .await
            };
            let snapshot = match snapshot {
                Ok(mut snapshot) => {
                    if let Some(session) = snapshot.session_id.clone() {
                        let sid = SessionId(session.clone());
                        let observed = state.agent.observe_turn(&sid);
                        snapshot.steer_capability = observed.steer_capability;
                        match observed.state {
                            nexus_contracts::TurnState::VerifiedIdle => {
                                snapshot.turn_active = false
                            }
                            nexus_contracts::TurnState::NativeOpen => snapshot.turn_active = true,
                            nexus_contracts::TurnState::Unknown
                                if state.agent.is_idle_for_queue(&sid) =>
                            {
                                if snapshot.turn_active {
                                    tracing::info!(
                                        target: "nexus::queue",
                                        session_id = %sid,
                                        reason = "cleared_stale_turn_active_for_idle_acp_session",
                                        "cleared stale turn_active on queue snapshot for idle ACP session (T-1422)"
                                    );
                                }
                                snapshot.turn_active = false;
                            }
                            _ => {}
                        }
                        snapshot.observation = Some(
                            nexus_contracts::prompt::QueueTurnObservation::from_observation(
                                session, observed,
                            ),
                        );
                        if let Some(native_queue) = state.agent.observe_native_queue(&sid) {
                            snapshot.native_queue = Some(
                                crate::daemon::antigravity_native_forwarder::enrich_native_queue_state(
                                    &state.store,
                                    &sid,
                                    native_queue,
                                    Some(&snapshot.commands),
                                )
                                .await,
                            );
                        }
                    }
                    snapshot
                }
                Err(error) => return session_queue_failure(request_id, error),
            };
            serde_json::to_value(snapshot).map_err(json_contract_error)
        }
    };
    match result {
        Ok(value) => DaemonIpcResponse::success(request_id, value),
        Err(error) => store_failure(request_id, error),
    }
}

async fn resolve_queue_requester(
    state: &AppState,
    project: Option<&str>,
    evidence: Option<&DaemonIpcCaller>,
) -> Option<DaemonIpcCaller> {
    let evidence = evidence?;
    if project != Some(evidence.project.as_str()) {
        return None;
    }
    if is_local_operator_or_gateway_owner(evidence)
        || super::device_authority::is_verified_owner_peer_ipc_caller(evidence)
    {
        return Some(evidence.clone());
    }
    if evidence.kind != Kind::Human
        || evidence
            .principal_id
            .as_deref()
            .is_none_or(|id| id.is_empty())
    {
        return None;
    }
    let key = evidence
        .client_key
        .as_deref()
        .filter(|key| !key.is_empty())?;
    // The ordinary query resolver is read-only, but its legacy key lookup selects one row.
    // Reject ambiguity here instead of guessing or registering/rebinding a human during a read.
    let sessions = Sessions::new(&state.store).list_all().await.ok()?;
    if sessions
        .iter()
        .filter(|row| {
            row.client_key
                .as_deref()
                .is_some_and(|stored| nexus_store::client_key::matches(stored, key))
        })
        .count()
        != 1
    {
        return None;
    }
    let (caller, session) = resolve_registered_query_caller_with_session(state, evidence)
        .await
        .ok()?;
    if session.project != evidence.project || caller.project != evidence.project {
        return None;
    }
    let mut resolved = evidence.clone();
    resolved.session_id = Some(session.session_id.0.clone());
    resolved.runtime_id = Some(session.session_id.0);
    resolved.agent_id = caller.agent_id.map(|id| id.0);
    Some(resolved)
}

async fn handle_local_session_queue_mutation(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if let Some(evidence) = caller.as_ref().filter(|c| c.device_authority.is_some()) {
        if let Err(error) = super::device_authority::verify_remote_device_authority(
            &state.store,
            evidence,
            "local.sessionQueue.mutate",
            &params,
            now(),
        )
        .await
        {
            return store_failure(request_id, error);
        }
    } else if !has_ipc_operator_authority(
        state,
        caller.as_ref(),
        is_local_operator_or_gateway_owner,
    )
    .await
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "session queue mutations require local operator authority",
        );
    }
    if let Some(request) = params.get("request") {
        if let Err(error) = nexus_contracts::prompt::validate_expected_session(request) {
            return store_failure(request_id, error);
        }
    }
    let request: LocalSessionQueueMutationRequest = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid session queue mutation: {error}"),
            )
        }
    };
    let active_sessions = state.agent.active_turn_sessions();
    // Capture adapter evidence before entering the identity transaction. Only a matching
    // transaction-resolved session may use it; committed retries do not depend on this read.
    let sessions = Sessions::new(&state.store);
    let captured_session = if let Some(session) = request.request.expected_session_id.clone() {
        Some(session)
    } else if let Some(agent) = request.request.agent_id.as_ref() {
        match sessions
            .active_runtime_session_for_agent(&agent.0)
            .await
            .ok()
            .flatten()
        {
            Some(row) => Some(row.session_id),
            None => sessions
                .find_by_agent_id(&agent.0)
                .await
                .ok()
                .flatten()
                .map(|row| row.session_id),
        }
    } else if let Some(name) = request.request.name.as_deref() {
        sessions
            .find_unique_by_name_any_project(name.trim())
            .await
            .ok()
            .flatten()
            .map(|row| row.session_id)
    } else {
        None
    };
    let capability = captured_session.map(|session_id| {
        let observed = state.agent.observe_turn(&session_id);
        nexus_store::repos::command_queue::CapturedQueueCapability {
            session_id,
            steer_capability: observed.steer_capability,
        }
    });
    match CommandQueue::new(&state.store)
        .mutate_with_capability(
            &request.project,
            &request.request,
            request.now,
            &active_sessions,
            capability.as_ref(),
        )
        .await
    {
        Ok(outcome) => DaemonIpcResponse::success(
            request_id,
            json!({ "status": outcome.status, "body": outcome.body }),
        ),
        Err(error) => session_queue_failure(request_id, error),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalStoreReadRequest {
    sql: String,
    #[serde(default)]
    args: Vec<Value>,
}

async fn handle_local_store_read_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    // T-1296 (review r2): raw SQL over the whole store exposes other principals' secrets
    // (client keys, source tokens, credential hashes, every private message). It acts as the
    // human, not with the agent's own credential, so privileged agents never get it.
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "raw gateway reads require local operator authority",
        );
    }
    let request: LocalStoreReadRequest = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local store read request: {error}"),
            )
        }
    };
    if !is_single_select(&request.sql) {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "local store read accepts exactly one SELECT statement",
        );
    }
    let args = match request
        .args
        .into_iter()
        .map(json_to_sql_value)
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(args) => args,
        Err(message) => return failure(request_id, codes::INVALID_PARAMS, message),
    };
    let mut rows = match state
        .store
        .conn
        .query(&request.sql, libsql::params_from_iter(args))
        .await
    {
        Ok(rows) => rows,
        Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
    };
    let columns = (0..rows.column_count())
        .map(|index| rows.column_name(index).unwrap_or("").to_string())
        .collect::<Vec<_>>();
    let mut output = Vec::new();
    loop {
        let row = match rows.next().await {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
        };
        let mut values = Vec::with_capacity(columns.len());
        for index in 0..columns.len() {
            let value = match row.get_value(index as i32) {
                Ok(value) => sql_to_json_value(value),
                Err(error) => return failure(request_id, codes::INTERNAL_ERROR, error.to_string()),
            };
            values.push(value);
        }
        output.push(Value::Array(values));
    }
    DaemonIpcResponse::success(
        request_id,
        json!({
            "columns": columns,
            "rows": output,
            "rowsAffected": 0,
        }),
    )
}

fn is_single_select(sql: &str) -> bool {
    let trimmed = sql.trim();
    let without_trailing = trimmed.strip_suffix(';').unwrap_or(trimmed).trim_end();
    without_trailing
        .split_whitespace()
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("SELECT"))
        && !without_trailing.contains(';')
}

fn json_to_sql_value(value: Value) -> Result<libsql::Value, String> {
    match value {
        Value::Null => Ok(libsql::Value::Null),
        Value::Bool(value) => Ok(libsql::Value::Integer(i64::from(value))),
        Value::Number(value) => value
            .as_i64()
            .map(libsql::Value::Integer)
            .or_else(|| value.as_f64().map(libsql::Value::Real))
            .ok_or_else(|| "daemon IPC SQL argument is outside the supported number range".into()),
        Value::String(value) => Ok(libsql::Value::Text(value)),
        Value::Object(mut value) => match (value.remove("$blob"), value.remove("$integer")) {
            (Some(Value::Array(bytes)), None) => bytes
                .into_iter()
                .map(|byte| {
                    byte.as_u64()
                        .filter(|byte| *byte <= u8::MAX as u64)
                        .map(|byte| byte as u8)
                        .ok_or_else(|| "daemon IPC blob argument contains a non-byte value".into())
                })
                .collect::<Result<Vec<_>, String>>()
                .map(libsql::Value::Blob),
            (None, Some(Value::String(integer))) => integer
                .parse::<i64>()
                .map(libsql::Value::Integer)
                .map_err(|_| "daemon IPC integer argument is outside the i64 range".into()),
            _ => Err(
                "daemon IPC SQL arguments must be scalar values, {$blob:[...]}, or {$integer:\"...\"}"
                    .into(),
            ),
        },
        Value::Array(_) => {
            Err("daemon IPC SQL arguments must be scalar values or {$blob:[...]}".into())
        }
    }
}

fn sql_to_json_value(value: libsql::Value) -> Value {
    match value {
        libsql::Value::Null => Value::Null,
        libsql::Value::Integer(value) => Value::Number(value.into()),
        libsql::Value::Real(value) => serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        libsql::Value::Text(value) => Value::String(value),
        libsql::Value::Blob(value) => json!({ "$blob": value }),
    }
}

async fn handle_local_mcp_identity_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "MCP identity resolution requires local operator authority",
        );
    }
    let request = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid MCP identity request: {error}"),
            )
        }
    };
    let identity =
        crate::cli::commands::mcp::resolve_legacy_mcp_identity_in_daemon(request, &state.store)
            .await;
    match serde_json::to_value(identity) {
        Ok(value) => DaemonIpcResponse::success(request_id, value),
        Err(error) => store_failure(request_id, json_contract_error(error)),
    }
}

async fn handle_local_daemon_status_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator_or_gateway_service)
        .await
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "daemon status query requires local operator authority",
        );
    }
    let command_intents = CommandIntents::new(&state.store);
    let lane_depths = match command_intents.lane_depths().await {
        Ok(depths) => depths
            .into_iter()
            .map(|depth| DaemonLaneDepth {
                kind: depth.kind,
                pending: depth.pending,
                claimed: depth.claimed,
            })
            .collect(),
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    let wedged_intents = match command_intents.expired_claimed_count(now()).await {
        Ok(count) => count,
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    let dead_letters = match Inbox::new(&state.store).dead_letter_summary().await {
        Ok(summary) => summary,
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    let sessions = match Sessions::new(&state.store).list_all().await {
        Ok(sessions) => sessions,
        Err(error) => return store_failure(request_id, error.to_contract_error()),
    };
    let transport_pairs = sessions
        .into_iter()
        .filter(|row| {
            matches!(
                row.presence.as_deref(),
                Some("online")
                    | Some("busy")
                    | Some("paused")
                    | Some("not_responding")
                    | Some("needs_setup")
            )
        })
        .filter_map(|row| {
            let name = row.display_name();
            let transport = row.transport?;
            Some(DaemonTransportPair {
                session: row.session_id.0,
                name,
                transport,
                count: 1,
            })
        })
        .collect();
    let startup_revive = state.startup_revive_status().await;
    let memory = Some(crate::daemon::memory::collect_daemon_memory_report(state).await);
    let unlinked_agents = match crate::daemon::account_launch::find_unlinked_agents(
        &state.store,
        Path::new(state.nexus_home()),
    )
    .await
    {
        Ok(list) => list,
        Err(error) => {
            tracing::warn!(error = %error, "failed collecting unlinked agents for daemon status");
            Vec::new()
        }
    };
    let node_id = nexus_common::derive_node_id().ok();
    let snapshot = DaemonStoreStatusSnapshot {
        node_id,
        lane_depths,
        wedged_intents,
        dead_letter_count: dead_letters.count,
        dead_letter_oldest_created_at: dead_letters.oldest_created_at,
        transport_pairs,
        startup_revive,
        memory,
        unlinked_agents,
    };
    match serde_json::to_value(snapshot) {
        Ok(value) => DaemonIpcResponse::success(request_id, value),
        Err(error) => store_failure(request_id, json_contract_error(error)),
    }
}

async fn handle_local_terminal_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: &Value,
) -> DaemonIpcResponse {
    let Some(caller) =
        (if has_ipc_operator_authority(state, caller.as_ref(), is_local_operator_or_gateway_owner)
            .await
        {
            caller
        } else {
            None
        })
    else {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "local terminal queries require local operator authority",
        );
    };
    let Some(target) = params
        .get("target")
        .and_then(Value::as_str)
        .filter(|target| !target.is_empty())
    else {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "local terminal query requires a non-empty target",
        );
    };
    let read = crate::cli::read_client::ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        local_operator_display_name(),
        caller.project,
        Some(LOCAL_OPERATOR_SESSION_ID.into()),
        None,
        Tier::Admin,
    );
    let result = match method {
        "local.terminal.describe" => {
            read.pty_attach_descriptor(target)
                .await
                .and_then(|descriptor| {
                    if state
                        .pty_supervisor()
                        .and_then(|s| s.bound_harness_alive(&descriptor.session_id))
                        == Some(false)
                    {
                        return Err(ContractError {
                            code: codes::NOT_FOUND,
                            message: format!("harness {} exited", descriptor.session_id),
                        });
                    }
                    serde_json::to_value(descriptor).map_err(json_contract_error)
                })
        }
        "local.terminal.revivePlan" => {
            let preserve_transport = params
                .get("preserveTransport")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let plan = if preserve_transport {
                read.resume_revive_plan(target).await
            } else {
                read.attach_revive_plan(target).await
            };
            plan.and_then(|value| serde_json::to_value(value).map_err(json_contract_error))
        }
        "local.terminal.switchSession" => read
            .resolve_switch_session(target)
            .await
            .and_then(|session_id| serde_json::to_value(session_id).map_err(json_contract_error)),
        _ => unreachable!("terminal query method checked by caller"),
    };
    match result {
        Ok(value) => DaemonIpcResponse::success(request_id, value),
        Err(error) => store_failure(request_id, error),
    }
}

async fn resolve_registered_query_caller(
    state: &AppState,
    evidence: &DaemonIpcCaller,
) -> Result<Caller, ContractError> {
    resolve_registered_query_caller_with_session(state, evidence)
        .await
        .map(|(caller, _)| caller)
}

/// Trusted local operator proof is the existing exact local operator shape plus the boot token
/// checked at socket ingress. All other callers must resolve through their registered client key.
pub(crate) async fn resolve_acp_channel_caller(
    state: &AppState,
    evidence: &DaemonIpcCaller,
) -> Result<Caller, ContractError> {
    if is_local_operator(evidence)
        && evidence.locality == Locality::Local
        && evidence.agent_id.is_none()
    {
        Ok(Caller {
            agent_id: None,
            session: SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
            name: local_operator_display_name(),
            project: evidence.project.clone(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        })
    } else if let Some(owner) = super::device_authority::gateway_owner_caller_from_ipc(evidence) {
        Ok(owner)
    } else {
        resolve_registered_query_caller(state, evidence).await
    }
}

// Keep authenticated evidence outside the serializable Caller. Only a queued switch
// retains it beyond this request, including the exact row selected at authentication.
#[derive(Clone)]
pub(crate) struct RegisteredQueryCredential {
    evidence: DaemonIpcCaller,
    session: SessionId,
}

tokio::task_local! {
    pub(crate) static REGISTERED_QUERY_CREDENTIAL: Option<RegisteredQueryCredential>;
}

impl RegisteredQueryCredential {
    pub(crate) async fn recheck(
        &self,
        store: &nexus_store::Store,
        identity: &dyn nexus_contracts::IdentityPort,
        caller: &Caller,
    ) -> Result<(), &'static str> {
        let (current, row) = resolve_registered_query(store, identity, &self.evidence)
            .await
            .map_err(|e| match e.code {
                codes::UNAUTHORIZED | codes::NOT_FOUND => "credential_revoked",
                _ => "authority_unavailable",
            })?;
        if row.session_id != self.session
            || current.session != caller.session
            || current.agent_id != caller.agent_id
        {
            return Err("credential_revoked");
        }
        Ok(())
    }
}

async fn resolve_registered_query_caller_with_session(
    state: &AppState,
    evidence: &DaemonIpcCaller,
) -> Result<(Caller, SessionRow), ContractError> {
    resolve_registered_query(&state.store, state.identity.as_ref(), evidence).await
}

async fn handle_local_reply_target_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    let Some(evidence) = caller else {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "local reply target resolution requires an authenticated caller",
        );
    };
    #[derive(serde::Deserialize, Default)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct LocalReplyTargetRequest {
        #[serde(default)]
        client_key: Option<String>,
        #[serde(default)]
        caller: Option<DaemonIpcCaller>,
    }
    let request = if params.is_null() {
        LocalReplyTargetRequest::default()
    } else {
        match serde_json::from_value::<LocalReplyTargetRequest>(params) {
            Ok(request) => request,
            Err(error) => {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    format!("invalid local reply target request: {error}"),
                );
            }
        }
    };
    let is_operator = is_local_operator(&evidence) && evidence.locality == Locality::Local;
    let target_caller = if is_operator {
        let param_client_key = request
            .client_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty());
        if let Some(mut delegated) = request.caller {
            let delegated_client_key = delegated
                .client_key
                .as_deref()
                .map(str::trim)
                .filter(|key| !key.is_empty())
                .map(ToString::to_string);
            if let (Some(param_ck), Some(delegated_ck)) =
                (param_client_key, delegated_client_key.as_deref())
            {
                if param_ck != delegated_ck {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        "conflicting clientKey and caller.clientKey in local reply target request",
                    );
                }
            }
            let has_client_key = delegated_client_key.is_some() || param_client_key.is_some();
            delegated.client_key =
                delegated_client_key.or_else(|| param_client_key.map(ToString::to_string));
            if has_client_key {
                match resolve_registered_query_caller_with_session(state, &delegated).await {
                    Ok((resolved, _)) => resolved,
                    Err(error) => return store_failure(request_id, error),
                }
            } else if is_local_operator(&delegated) && delegated.locality == Locality::Local {
                Caller {
                    agent_id: None,
                    session: SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
                    name: delegated
                        .name
                        .as_deref()
                        .map(str::trim)
                        .filter(|name| !name.is_empty())
                        .map(ToString::to_string)
                        .unwrap_or_else(local_operator_display_name),
                    project: delegated.project,
                    tier: Tier::Admin,
                    locality: Locality::Local,
                    access: delegated.access,
                    principal_id: delegated.principal_id,
                }
            } else {
                let agent_id = delegated
                    .agent_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(|id| AgentId(id.to_string()));
                let session_str = delegated
                    .session_id
                    .as_deref()
                    .or(delegated.runtime_id.as_deref())
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(ToString::to_string);
                let session = match session_str.as_deref() {
                    Some(id) => SessionId(id.to_string()),
                    None if agent_id.is_some() => SessionId(String::new()),
                    None if delegated.kind == Kind::Human
                        && delegated.tier == Tier::Admin
                        && delegated.locality == Locality::Local =>
                    {
                        SessionId(LOCAL_OPERATOR_SESSION_ID.into())
                    }
                    None if delegated.kind == Kind::Human && delegated.tier == Tier::Admin => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            "local.reply.target requires local locality or explicit sessionId/runtimeId/agentId",
                        );
                    }
                    None => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            "delegated reply target caller without clientKey requires sessionId, runtimeId, or agentId",
                        );
                    }
                };
                let name = delegated
                    .name
                    .as_deref()
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(ToString::to_string)
                    .or_else(|| agent_id.as_ref().map(|id| id.0.clone()))
                    .or(session_str)
                    .unwrap_or_else(local_operator_display_name);
                Caller {
                    agent_id,
                    session,
                    name,
                    project: delegated.project,
                    tier: delegated.tier,
                    locality: delegated.locality,
                    access: delegated.access,
                    principal_id: delegated.principal_id,
                }
            }
        } else if let Some(client_key) = param_client_key {
            match resolve_registered_client_key(
                &state.store,
                state.identity.as_ref(),
                client_key,
                None,
            )
            .await
            {
                Ok((resolved, _)) => resolved,
                Err(error) => return store_failure(request_id, error),
            }
        } else {
            Caller {
                agent_id: None,
                session: SessionId(LOCAL_OPERATOR_SESSION_ID.into()),
                name: local_operator_display_name(),
                project: evidence.project,
                tier: Tier::Admin,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            }
        }
    } else if super::device_authority::is_verified_gateway_owner_ipc_caller(&evidence) {
        if request.client_key.is_some() || request.caller.is_some() {
            return failure(
                request_id,
                codes::UNAUTHORIZED,
                "only local operator may resolve another caller's reply target",
            );
        }
        super::device_authority::gateway_owner_caller_from_ipc(&evidence).expect("checked above")
    } else {
        if request.client_key.is_some() || request.caller.is_some() {
            return failure(
                request_id,
                codes::UNAUTHORIZED,
                "only local operator may resolve another caller's reply target",
            );
        }
        match resolve_registered_query_caller_with_session(state, &evidence).await {
            Ok((resolved, _)) => resolved,
            Err(error) => return store_failure(request_id, error),
        }
    };
    match state.bus.resolve_reply_target(&target_caller).await {
        Ok(target) => match serde_json::to_value(target) {
            Ok(value) => DaemonIpcResponse::success(request_id, value),
            Err(error) => store_failure(request_id, json_contract_error(error)),
        },
        Err(error) => store_failure(request_id, error),
    }
}

async fn handle_local_caller_resolve_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "local caller resolution requires local operator authority",
        );
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct LocalCallerResolveRequest {
        client_key: String,
    }
    let request = match serde_json::from_value::<LocalCallerResolveRequest>(params) {
        Ok(request) => request,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local caller resolve request: {error}"),
            );
        }
    };
    let client_key = request.client_key.trim();
    if client_key.is_empty() {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "local caller resolution requires a non-empty clientKey",
        );
    }
    match resolve_registered_client_key(&state.store, state.identity.as_ref(), client_key, None)
        .await
    {
        Ok((resolved, session)) => {
            let (locality, kind) = match session.entity_kind() {
                Ok(parsed) => parsed,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let binding = match resolved.agent_id.as_ref() {
                Some(aid) => nexus_store::repos::SessionBindings::new(&state.store)
                    .get(&aid.0)
                    .await
                    .ok()
                    .flatten(),
                None => None,
            };
            let sender_kind = match kind {
                Kind::Human => "user",
                Kind::App => "system",
                Kind::Agent => {
                    if resolved.tier == Tier::System {
                        "system"
                    } else {
                        "agent"
                    }
                }
                Kind::Notification => "system",
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "agentId": resolved.agent_id.map(|id| id.0),
                    "name": resolved.name,
                    "project": resolved.project,
                    "sessionId": resolved.session.0,
                    "kind": kind,
                    "senderKind": sender_kind,
                    "locality": locality,
                    "tier": resolved.tier,
                    "identityTier": binding.as_ref().map(|b| b.tier),
                    "tierVersion": binding.as_ref().map(|b| b.tier_version).unwrap_or(0),
                    "keyId": binding.as_ref().and_then(|b| b.key_id.clone()),
                    "scopes": binding.as_ref().map(|b| b.scopes.clone()),
                }),
            )
        }
        Err(error) => store_failure(request_id, error),
    }
}

pub(super) async fn resolve_registered_client_key(
    store: &nexus_store::Store,
    identity: &dyn nexus_contracts::IdentityPort,
    client_key: &str,
    principal_id: Option<String>,
) -> Result<(Caller, SessionRow), ContractError> {
    let session = Sessions::new(store)
        .find_by_client_key_any_project(client_key)
        .await
        .map_err(|error| error.to_contract_error())?
        .ok_or_else(|| unauthorized("daemon IPC caller client key is not registered"))?;
    let caller = match session.agent_id.as_deref() {
        Some(agent_id) => {
            let agent = Agents::new(store)
                .find_by_id(agent_id)
                .await
                .map_err(|error| error.to_contract_error())?
                .ok_or_else(|| {
                    unauthorized("daemon IPC caller stored agent id is not registered")
                })?;
            let mut resolved_tier = Tier::from_stored(session.tier.as_str());
            // T-1333 Seam 3: consult neutral session_bindings on every request for live
            // archive/key revocation and operator-signed tier updates.
            if let Some(binding) = nexus_store::repos::SessionBindings::new(store)
                .get(&agent.agent_id)
                .await
                .map_err(|error| error.to_contract_error())?
            {
                if binding.status == nexus_store::repos::SessionBindingStatus::Archived {
                    return Err(unauthorized(
                        "daemon IPC caller agent identity is archived",
                    ));
                }
                if let Some(ref presented_key) = principal_id {
                    if binding.is_key_revoked(presented_key) {
                        return Err(unauthorized(
                            "daemon IPC caller credential key has been revoked",
                        ));
                    }
                }
                if binding.tier_version > 0 {
                    resolved_tier = binding.effective_tier();
                }
            }
            Caller {
                agent_id: Some(AgentId(agent.agent_id)),
                session: session.session_id.clone(),
                name: agent.name.unwrap_or_else(|| session.display_name()),
                project: agent.project,
                tier: resolved_tier,
                locality: session
                    .entity_kind()
                    .map_err(|error| error.to_contract_error())?
                    .0,
                access: session
                    .access()
                    .map_err(|error| error.to_contract_error())?,
                principal_id,
            }
        }
        None if session
            .entity_kind()
            .map_err(|error| error.to_contract_error())?
            .1
            == Kind::Human =>
        {
            Caller {
                agent_id: None,
                session: session.session_id.clone(),
                name: session.name.clone().ok_or_else(|| {
                    unauthorized("daemon IPC human caller session has no canonical name")
                })?,
                project: session.project.clone(),
                tier: Tier::from_stored(session.tier.as_str()),
                locality: session
                    .entity_kind()
                    .map_err(|error| error.to_contract_error())?
                    .0,
                access: session
                    .access()
                    .map_err(|error| error.to_contract_error())?,
                principal_id,
            }
        }
        None => match session.name.as_deref() {
            Some(name) => identity.resolve(&session.project, name).await?,
            None => {
                return Err(unauthorized(
                    "daemon IPC caller session has no durable agent identity",
                ));
            }
        },
    };
    Ok((caller, session))
}

async fn resolve_registered_query(
    store: &nexus_store::Store,
    identity: &dyn nexus_contracts::IdentityPort,
    evidence: &DaemonIpcCaller,
) -> Result<(Caller, SessionRow), ContractError> {
    let client_key = evidence
        .client_key
        .as_deref()
        .ok_or_else(|| unauthorized("daemon IPC caller requires a registered client key"))?;
    let (caller, session) =
        resolve_registered_client_key(store, identity, client_key, evidence.principal_id.clone())
            .await?;
    validate_query_caller(evidence, &session, &caller)?;
    Ok((caller, session))
}

fn validate_query_caller(
    evidence: &DaemonIpcCaller,
    session: &SessionRow,
    caller: &Caller,
) -> Result<(), ContractError> {
    // A display name is mutable metadata. Running harnesses retain their launch-time environment,
    // so NEXUS_NAME can legitimately be stale after an operator rename. Authenticate the stable
    // client key above and, when present, the runtime/agent ids below; always project the current
    // canonical name from the registered session instead of treating the old label as evidence.
    for value in [
        evidence.session_id.as_deref(),
        evidence.runtime_id.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if !matches_session_id(value, session, caller) {
            return Err(unauthorized(
                "daemon IPC caller runtime does not match registered client key",
            ));
        }
    }
    if evidence
        .agent_id
        .as_deref()
        .is_some_and(|agent_id| caller.agent_id.as_ref().map(|id| id.0.as_str()) != Some(agent_id))
    {
        return Err(unauthorized(
            "daemon IPC caller agent does not match registered client key",
        ));
    }
    // T-1234: kind and tier are the registered session's, never the client's assertion. An
    // over-claim gains nothing and an under-claim (an older SDK or CLI) is not refused; callers
    // read them from the session row, not from `evidence`.
    Ok(())
}

fn matches_session_id(value: &str, session: &SessionRow, caller: &Caller) -> bool {
    value == session.session_id.0
        || value == caller.session.0
        || session.harness_session_id.as_deref() == Some(value)
}

fn unauthorized(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::UNAUTHORIZED,
        message: message.into(),
    }
}

fn json_contract_error(error: serde_json::Error) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("daemon IPC response serialization failed: {error}"),
    }
}

fn is_local_operator(caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && caller.session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
        && matches!(
            caller.runtime_id.as_deref(),
            None | Some(LOCAL_OPERATOR_SESSION_ID)
        )
        && caller.client_key.is_none()
        && caller.kind == Kind::Human
        && caller.tier == Tier::Admin
}

/// T-1234: session id of the Gateway's own service principal on daemon IPC.
pub const GATEWAY_SERVICE_SESSION_ID: &str = "gateway-service";

/// T-1234: generic RPCs the Gateway service principal may call. Everything else is refused: the
/// service is never the operator and never acts for a human.
const GATEWAY_SERVICE_RPC_METHODS: &[&str] = &[
    "bus.publishStatus",
    "hook.metadata.merge",
    "source.list",
    "source.show",
    "source.token",
];

/// T-1234: the Gateway's own background principal (projection reads, device-authority sync, hook
/// metadata merge, delivery settlement, caller resolution). It is an app, never a human, so it
/// cannot satisfy [`is_local_operator`] or any human or operator check.
pub(super) fn is_gateway_service(caller: &DaemonIpcCaller) -> bool {
    caller.kind == Kind::App
        && caller.locality == Locality::Local
        && caller.device_authority.is_none()
        && caller.client_key.is_none()
        && caller.agent_id.is_none()
        && caller.session_id.as_deref() == Some(GATEWAY_SERVICE_SESSION_ID)
        && caller
            .runtime_id
            .as_deref()
            .is_none_or(|runtime| runtime == GATEWAY_SERVICE_SESSION_ID)
}

/// T-1234: Gateway-internal daemon methods admit the local operator or the Gateway service.
fn is_local_operator_or_gateway_service(caller: &DaemonIpcCaller) -> bool {
    is_local_operator(caller) || is_gateway_service(caller)
}

fn is_local_operator_or_gateway_owner(caller: &DaemonIpcCaller) -> bool {
    is_local_operator(caller)
        || super::device_authority::is_verified_gateway_owner_ipc_caller(caller)
}

/// T-1296: a privileged agent on daemon IPC. A registered local agent session whose verified
/// tier is Admin. Kind, tier and locality come from the registered session and identity, never
/// from the client's own assertion. Devices, peers, apps and humans never match.
async fn is_admin_agent_ipc_caller(state: &AppState, caller: &DaemonIpcCaller) -> bool {
    if caller.device_authority.is_some()
        || caller.client_key.is_none()
        || caller.locality != Locality::Local
    {
        return false;
    }
    let Ok((resolved, session)) = resolve_registered_query_caller_with_session(state, caller).await
    else {
        return false;
    };
    resolved.tier == Tier::Admin
        && resolved.locality == Locality::Local
        && resolved.agent_id.is_some()
        && matches!(session.entity_kind(), Ok((_, Kind::Agent)))
}

/// T-1296: operator authority on daemon IPC. The method's existing operator check, or a
/// privileged agent. Excluded and act-as-the-human methods keep calling their check directly.
async fn has_ipc_operator_authority(
    state: &AppState,
    caller: Option<&DaemonIpcCaller>,
    operator_check: fn(&DaemonIpcCaller) -> bool,
) -> bool {
    match caller {
        None => false,
        Some(caller) => operator_check(caller) || is_admin_agent_ipc_caller(state, caller).await,
    }
}

async fn handle_local_device_authority_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::FORBIDDEN,
            format!("{method} requires local operator authority"),
        );
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct SyncPolicyRequest {
        enabled: bool,
        policy_revision: i64,
        #[serde(default)]
        updated_at: Option<i64>,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct SyncDeviceRequest {
        device_id: String,
        label: String,
        status: String,
        key_epoch: i64,
        grant_revision: i64,
        #[serde(default)]
        scopes: Vec<String>,
        #[serde(default)]
        resources: nexus_store::RemoteDeviceResources,
        #[serde(default)]
        operate_expires_at: Option<i64>,
        #[serde(default)]
        updated_at: Option<i64>,
    }
    #[derive(serde::Deserialize, Default)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct GetStateRequest {
        #[serde(default)]
        device_id: Option<String>,
    }

    match method {
        "local.deviceAuthority.syncPolicy" => {
            let req: SyncPolicyRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.deviceAuthority.syncPolicy params: {error}"),
                    );
                }
            };
            let updated_at = req.updated_at.unwrap_or_else(now);
            match state
                .store
                .sync_remote_device_policy(req.enabled, req.policy_revision, updated_at)
                .await
            {
                Ok(row) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(row).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.deviceAuthority.syncDevice" => {
            let req: SyncDeviceRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.deviceAuthority.syncDevice params: {error}"),
                    );
                }
            };
            if !matches!(req.status.as_str(), "active" | "revoked") {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "remote device status must be 'active' or 'revoked'",
                );
            }
            let row = nexus_store::RemoteDeviceRow {
                device_id: req.device_id,
                label: req.label,
                status: req.status,
                key_epoch: req.key_epoch,
                grant_revision: req.grant_revision,
                scopes: req.scopes,
                resources: req.resources,
                operate_expires_at: req.operate_expires_at,
                updated_at: req.updated_at.unwrap_or_else(now),
            };
            match state.store.sync_remote_device(&row).await {
                Ok(()) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(row).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.deviceAuthority.getState" => {
            let req = if params.is_null() {
                GetStateRequest::default()
            } else {
                match serde_json::from_value::<GetStateRequest>(params) {
                    Ok(req) => req,
                    Err(error) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid local.deviceAuthority.getState params: {error}"),
                        );
                    }
                }
            };
            let policy = match state.store.get_remote_device_policy().await {
                Ok(policy) => policy,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let device = match req
                .device_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(device_id) => match state.store.get_remote_device(device_id).await {
                    Ok(device) => device,
                    Err(error) => return store_failure(request_id, error.to_contract_error()),
                },
                None => None,
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "policy": policy,
                    "device": device,
                }),
            )
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            "unknown deviceAuthority method",
        ),
    }
}

async fn handle_local_runtime_subagents_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator_or_gateway_service)
        .await
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "runtime subagents query requires local operator authority",
        );
    }
    let runtime_roots = AgentRuntimes::new(&state.store)
        .list_active_runtime_pids()
        .await
        .unwrap_or_default();
    let registry = state.subagents.clone();
    let by_runtime_id = tokio::task::spawn_blocking(move || registry.snapshot_all(&runtime_roots))
        .await
        .unwrap_or_default();
    DaemonIpcResponse::success(request_id, json!({ "byRuntimeId": by_runtime_id }))
}

async fn handle_local_runtime_subagents_recent_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator_or_gateway_service)
        .await
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "runtime subagents recent query requires local operator authority",
        );
    }
    let agent_id = params
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let runtime_id = params
        .get("runtimeId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let limit = params
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| usize::try_from(n).unwrap_or(50))
        .unwrap_or(50);
    let subagents = state.subagents.recent_snapshot(
        agent_id.as_deref(),
        runtime_id.as_deref(),
        limit,
    );
    DaemonIpcResponse::success(request_id, json!({ "subagents": subagents }))
}

#[allow(clippy::too_many_arguments)]
async fn handle_command(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> DaemonIpcResponse {
    let (row, caller_validated_boot_epoch, caller_device_authority_json) =
        match command_row_for_acceptance(
            state,
            caller,
            provenance,
            command_id.clone(),
            kind.clone(),
            params,
            idempotency_key,
        )
        .await
        {
            Ok(row) => row,
            Err(error) => return store_failure(request_id, error),
        };
    let commands = CommandIntents::new(&state.store);
    let durable_command_id = match insert_before_shutdown_fence(
        state,
        row,
        caller_validated_boot_epoch.as_deref(),
        caller_device_authority_json.as_deref(),
    )
    .await
    {
        Ok(command_id) => command_id,
        Err(error) => return store_failure(request_id, error),
    };

    loop {
        // Snapshot before reading so a completion racing the SELECT cannot be lost.
        let epoch = state.store.command_completions_epoch();
        let row = match commands.get(&durable_command_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("command intent disappeared: {durable_command_id}"),
                )
            }
            Err(error) => return store_failure(request_id, error.to_contract_error()),
        };
        match row.status.as_str() {
            "done" => {
                let result = row
                    .result_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok())
                    .unwrap_or(Value::Null);
                return DaemonIpcResponse::success(request_id, result);
            }
            "error" => {
                let error = row
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<RpcError>(raw).ok())
                    .unwrap_or_else(|| RpcError {
                        code: codes::INTERNAL_ERROR,
                        message: format!(
                            "command intent failed without a valid error: {durable_command_id}"
                        ),
                        data: None,
                    });
                return DaemonIpcResponse::failure(request_id, error);
            }
            "cancelled" => {
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("command intent was cancelled: {durable_command_id}"),
                )
            }
            _ => state.store.wait_for_command_completion_after(epoch).await,
        }
    }
}

/// Linearize durable ingress against the daemon shutdown fence.
///
/// If insertion owns the store write gate first, shutdown waits and the worker drains that row. If
/// shutdown owns it first, the request is rejected without a durable acceptance that a new boot
/// could no longer authenticate from its boot-local session registry.
async fn insert_before_shutdown_fence(
    state: &AppState,
    row: NewCommandIntent,
    caller_validated_boot_epoch: Option<&str>,
    caller_device_authority_json: Option<&str>,
) -> Result<String, ContractError> {
    let _ingress_guard = state.store.write_lock().lock_owned().await;
    if state.command_worker_is_shutting_down() {
        return Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: "daemon is shutting down; retry against the next boot".into(),
        });
    }
    let commands = CommandIntents::new(&state.store);
    if let Some(device_authority_json) = caller_device_authority_json {
        return commands
            .insert_pending_or_resume_with_device_authority(row, device_authority_json)
            .await
            .map_err(|error| error.to_contract_error());
    }
    match (row.kind.as_str(), caller_validated_boot_epoch) {
        (nexus_store::command_kinds::harness::PROMPT, Some(boot_epoch)) => {
            commands
                .insert_pending_or_resume_bounded_session_prompt_with_validated_caller(
                    row,
                    MAX_PENDING_SESSION_PROMPTS,
                    boot_epoch,
                )
                .await
        }
        (nexus_store::command_kinds::harness::PROMPT, None) => {
            commands
                .insert_pending_or_resume_bounded_session_prompt(row, MAX_PENDING_SESSION_PROMPTS)
                .await
        }
        (_, Some(boot_epoch)) => {
            commands
                .insert_pending_or_resume_with_validated_caller(row, boot_epoch)
                .await
        }
        (_, None) => commands.insert_pending_or_resume(row).await,
    }
    .map_err(|error| error.to_contract_error())
}

async fn command_row_for_acceptance(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> Result<(NewCommandIntent, Option<String>, Option<String>), ContractError> {
    if matches!(
        kind.as_str(),
        nexus_store::command_kinds::harness::PROMPT
            | nexus_store::command_kinds::harness::STEER
            | nexus_store::command_kinds::harness::INTERRUPT
            | nexus_store::command_kinds::harness::COMPACT
    ) {
        nexus_contracts::prompt::validate_expected_session(&params)?;
    }
    if matches!(
        kind.as_str(),
        nexus_store::command_kinds::harness::PROMPT | nexus_store::command_kinds::harness::STEER
    ) {
        nexus_contracts::PromptRequest::validate_supported_options(&params)?;
    }
    super::slash_commands::reject_queued_model_switch(&state.store, &kind, &params).await?;
    let Some(evidence) = caller else {
        if !matches!(provenance, PeerProvenance::InProcessTest)
            && command_requires_registered_caller(&kind)
        {
            return Err(unauthorized(
                "daemon IPC command requires an authenticated caller",
            ));
        }
        return Ok((
            command_row(None, command_id, kind, params, idempotency_key),
            None,
            None,
        ));
    };
    if evidence.device_authority.is_some() {
        let verified = super::device_authority::verify_remote_device_authority(
            &state.store,
            &evidence,
            &kind,
            &params,
            now(),
        )
        .await?;
        let device_authority_json =
            serde_json::to_string(&verified.authority).map_err(|error| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("serialize device authority: {error}"),
            })?;
        let canonical = DaemonIpcCaller {
            name: Some(verified.caller.name),
            project: verified.caller.project,
            session_id: Some(verified.caller.session.0.clone()),
            agent_id: None,
            runtime_id: Some(verified.caller.session.0),
            client_key: None,
            kind: Kind::Human,
            locality: Locality::External,
            access: Some("device".into()),
            principal_id: verified.caller.principal_id,
            tier: Tier::Agent,
            device_authority: Some(verified.authority),
        };
        return Ok((
            command_row(Some(canonical), command_id, kind, params, idempotency_key),
            None,
            Some(device_authority_json),
        ));
    }
    if !command_requires_registered_caller(&kind)
        || is_local_operator(&evidence)
        || super::device_authority::is_verified_gateway_owner_ipc_caller(&evidence)
        || is_source_push_caller(&kind, &evidence)
        || is_gateway_transport_external_principal(&kind, &evidence)
        || is_gateway_local_bus_bridge_principal(&kind, &evidence)
        || is_gateway_delegated_peer_principal(&kind, &evidence)
        || super::peer_delivery_failure::valid_request(
            &kind,
            &evidence,
            &params,
            idempotency_key.as_deref(),
        )
    {
        return Ok((
            command_row(Some(evidence), command_id, kind, params, idempotency_key),
            None,
            None,
        ));
    }

    let (caller, session) = resolve_registered_query_caller_with_session(state, &evidence).await?;
    // The registered session's kind and tier, never the client's assertion (T-1234).
    let (_, session_kind) = session
        .entity_kind()
        .map_err(|error| error.to_contract_error())?;
    let boot_epoch = DaemonState::new(&state.store)
        .boot_epoch()
        .await
        .map_err(|error| error.to_contract_error())?
        .filter(|epoch| !epoch.is_empty())
        .ok_or_else(|| ContractError {
            code: codes::INTERNAL_ERROR,
            message: "daemon boot epoch is unavailable at command acceptance".into(),
        })?;
    let canonical = DaemonIpcCaller {
        name: Some(caller.name),
        project: caller.project,
        session_id: Some(caller.session.0.clone()),
        agent_id: caller.agent_id.map(|agent_id| agent_id.0),
        runtime_id: Some(caller.session.0),
        client_key: session.client_key,
        kind: session_kind,
        locality: caller.locality,
        access: caller.access,
        principal_id: caller.principal_id,
        tier: caller.tier,
        device_authority: None,
    };
    Ok((
        command_row(Some(canonical), command_id, kind, params, idempotency_key),
        Some(boot_epoch),
        None,
    ))
}

fn command_requires_registered_caller(kind: &str) -> bool {
    !matches!(
        kind,
        nexus_store::command_kinds::identity::REGISTER
            | nexus_store::command_kinds::notification::NOTIFY
    )
}

fn is_source_push_caller(kind: &str, caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && kind == nexus_store::command_kinds::source::PUSH
        && caller.kind == Kind::Notification
        && caller.tier == Tier::Agent
        && caller.client_key.is_none()
}

fn is_gateway_transport_external_principal(kind: &str, caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && kind == nexus_store::command_kinds::message_post::SEND
        && caller
            .session_id
            .as_deref()
            .is_some_and(|session_id| session_id.starts_with("transport:") && session_id.len() > 10)
        && caller.runtime_id == caller.session_id
        && caller.agent_id.is_none()
        && caller.client_key.is_none()
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|principal_id| principal_id.starts_with("x_") && principal_id.len() > 2)
        && caller.kind == Kind::Human
        && caller.locality == Locality::External
        && caller.access.as_deref() == Some("guest")
        && caller.tier == Tier::Agent
}

fn is_gateway_local_bus_bridge_principal(kind: &str, caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && kind == nexus_store::command_kinds::message_post::SEND
        && caller.session_id.as_deref() == Some("local-bus-cli")
        && caller.runtime_id.as_deref() == Some("local-bus-cli")
        && caller.agent_id.is_none()
        && caller.client_key.is_none()
        && caller.kind == Kind::Human
        && caller.locality == Locality::Local
        && caller.tier == Tier::Agent
}

/// The boot-token-authenticated local Gateway delegates a peer caller after enforcing outside peer
/// link policy (Owner vs Talk) at the Gateway boundary. The daemon validates only well-formed
/// delegated peer identity shape and never duplicates outside peer ACLs or command allowlists.
fn is_gateway_delegated_peer_principal(_kind: &str, caller: &DaemonIpcCaller) -> bool {
    if caller.device_authority.is_some() {
        return false;
    }
    let Some(_) = caller
        .name
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_qualified_peer_name)
    else {
        return false;
    };
    let Some((session_ns, _)) = caller
        .session_id
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_peer_identity)
    else {
        return false;
    };
    let Some((principal_ns, _)) = caller
        .principal_id
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_peer_identity)
    else {
        return false;
    };
    let access_ok = match caller.access.as_deref() {
        Some("peer") => matches!(caller.kind, Kind::Human | Kind::Agent),
        Some("peer:owner") => caller.kind == Kind::Human,
        _ => false,
    };
    access_ok
        && session_ns == principal_ns
        && caller.runtime_id == caller.session_id
        && caller.agent_id.is_none()
        && caller.client_key.is_none()
        && caller.locality == Locality::Trusted
        && caller.tier == Tier::Agent
        && caller.project == "default"
}

fn command_row(
    caller: Option<DaemonIpcCaller>,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
) -> NewCommandIntent {
    let caller = caller.unwrap_or_else(anonymous_caller);
    let caller_tier = if caller.locality == Locality::Trusted
        && caller.access.as_deref() == Some("peer:owner")
        && caller.tier == Tier::Agent
        && caller.kind == Kind::Human
    {
        "peer_owner".into()
    } else {
        tier_token(caller.tier).into()
    };
    let caller_name = caller
        .name
        .clone()
        .or_else(|| caller.agent_id.clone())
        .or_else(|| caller.session_id.clone())
        .or_else(|| {
            caller
                .client_key
                .as_deref()
                .map(nexus_store::client_key::to_stored)
        })
        .unwrap_or_else(|| "anonymous".into());
    NewCommandIntent {
        command_id,
        kind,
        project: caller.project,
        caller_name,
        caller_session_id: caller.session_id,
        caller_agent_id: caller.agent_id,
        caller_runtime_id: caller.runtime_id,
        caller_client_key: caller.client_key,
        caller_principal_id: caller.principal_id,
        caller_kind: Some(entity_kind::dotted(caller.locality, caller.kind)),
        caller_tier: Some(caller_tier),
        idempotency_key,
        request_json: serde_json::to_string(&params).unwrap_or_else(|_| "null".into()),
        created_at: now(),
    }
}

fn anonymous_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: None,
        project: "default".into(),
        session_id: None,
        agent_id: None,
        runtime_id: None,
        client_key: None,
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn tier_token(tier: Tier) -> &'static str {
    tier.token()
}

fn session_queue_failure(request_id: String, error: nexus_common::NexusError) -> DaemonIpcResponse {
    let contract = error.to_contract_error();
    let data = nexus_store::repos::command_queue::is_session_not_retained_error(&error)
        .then(|| json!({ "code": "session_not_retained" }));
    DaemonIpcResponse::failure(
        request_id,
        RpcError {
            code: contract.code,
            message: contract.message,
            data,
        },
    )
}

fn store_failure(request_id: String, error: ContractError) -> DaemonIpcResponse {
    DaemonIpcResponse::failure(
        request_id,
        RpcError {
            code: error.code,
            message: error.message,
            data: None,
        },
    )
}

fn failure(request_id: String, code: i32, message: impl Into<String>) -> DaemonIpcResponse {
    DaemonIpcResponse::failure(
        request_id,
        RpcError {
            code,
            message: message.into(),
            data: Some(json!({"transport": "daemon_ipc"})),
        },
    )
}

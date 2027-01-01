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
#[cfg(any(target_os = "linux", windows))]
#[cfg_attr(windows, path = "daemon_ipc/windows_desktop.rs")]
pub(super) mod desktop_peer;
mod events;
mod lens_store;
pub(crate) mod live_command;
pub use live_command::all_live_command_methods;
mod live_stream;
mod local_bridge;
mod peer_visibility_group;
mod plugin_control;
#[cfg(target_os = "linux")]
mod plugin_terminal;
pub use plugin_control::parse_home_only_from_proc_environ;
mod plugin_db;
mod plugin_mcp;
mod session_bindings;

use crate::daemon::plugin_calls;
use crate::daemon::AppState;
use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};
use crate::operator_provenance::{
    extract_peer_credentials, verify_operator_provenance_with_probe, OsProcessProvenanceProbe,
    PeerProvenance, ProcessProvenanceProbe,
};

use super::handle_binding::{
    verify_handle_binding_for_requirement, HandleBindingDenied, HandleBindingRequirement,
};
use super::process_identity::{
    check_operator_tty_reason, classify_verified_sender_kind, classify_verified_via,
    derive_script_identity, provenance_kind_mismatch, wrap_script_warning_envelope,
    VerifiedClassificationInputs, VerifiedSenderKind,
};
use super::session_key_proof::{sign_from_env, SessionKeyProof};
use super::system_identities::{resolve_detected_script_identity, DetectedScriptResolution};

/// Reserved daemon-only field stamped into durable `command_intents.request_json` after OS peer
/// verification and stripped unconditionally from all untrusted wire frames on ingress.
pub(crate) const DAEMON_PROVENANCE_PARAM_KEY: &str = "_daemonProvenance";

#[derive(Debug, Default)]
struct VerifiedIpcIdentityContext {
    verified_desktop: bool,
    lease: Option<super::routing::IdentityLease>,
    recorder_tool_bus: bool,
    recorder_receipt: Option<Box<super::proxy_control::events::ProxyDeliveryEvent>>,
    /// True only when the daemon itself rewrote `request.caller` to a verified system identity
    /// (never settable from wire input).
    daemon_stamped_system_caller: bool,
    /// Verified message provenance (`kind`, `via`, `node`) stamped by daemon when provenance or
    /// script-identity enforcement is enabled.
    provenance: Option<nexus_contracts::VerifiedMessageProvenance>,
    /// True when an unminted session was quarantined at the lowest tier (`enforce_fork_isolation`).
    unminted_lowest_tier: bool,
    /// True when a previously-signed resumed session was allowed under `SignaturePending` while
    /// the owner keyring is locked (no new rights granted).
    signature_pending: bool,
    /// Authoritative session resolved by daemon from OS peer ancestry + fresh Ed25519 proof for
    /// an anonymous (`caller: null`) `whoami` query (never settable from wire input).
    daemon_resolved_whoami_session: Option<SessionRow>,
}

fn strip_reserved_daemon_params(call: &mut DaemonIpcCall) {
    let params = match call {
        DaemonIpcCall::Command { params, .. }
        | DaemonIpcCall::Enqueue { params, .. }
        | DaemonIpcCall::Query { params, .. } => params,
    };
    if let Some(obj) = params.as_object_mut() {
        obj.remove(DAEMON_PROVENANCE_PARAM_KEY);
    }
}

fn apply_script_message_overrides(
    call: &mut DaemonIpcCall,
    verified_source: Option<&str>,
    envelope: Option<(&str, bool, bool)>,
) {
    let (kind, params) = match call {
        DaemonIpcCall::Command { kind, params, .. }
        | DaemonIpcCall::Enqueue { kind, params, .. } => (kind.as_str(), params),
        DaemonIpcCall::Query { .. } => return,
    };
    let Some(obj) = params.as_object_mut() else {
        return;
    };
    if kind == nexus_store::command_kinds::notification::SEND {
        if let Some(source) = verified_source {
            obj.insert("source".to_string(), Value::String(source.to_string()));
        }
    }
    if matches!(
        kind,
        nexus_store::command_kinds::message_post::SEND
            | nexus_store::command_kinds::notification::SEND
    ) {
        if let Some((source_path, registered, content_changed)) = envelope {
            if let Some(body) = obj
                .get("body")
                .and_then(Value::as_str)
                .map(ToString::to_string)
            {
                obj.insert(
                    "body".to_string(),
                    Value::String(wrap_script_warning_envelope(
                        source_path,
                        registered,
                        content_changed,
                        &body,
                    )),
                );
            }
        }
    }
}

/// Verify that a daemon IPC caller is a genuine local human operator (or the supervised local
/// `live.stream` bridge plugin acting on the operator's behalf). Refuses all other plugins,
/// agents, managed agent process trees, delegated system/service principals, and remote callers.
pub(crate) async fn check_strict_local_operator_provenance(
    state: &AppState,
    caller: Option<&DaemonIpcCaller>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    method: &str,
) -> Result<(), (i32, String)> {
    if let Some(plugin) = calling_plugin(state, provenance, probe) {
        let is_live_bridge = state
            .plugin_manager
            .bindings_for(crate::cli::plugin_registry::ExtensionPointKind::LiveStream)
            .iter()
            .any(|b| b.plugin_id == plugin);
        if !is_live_bridge {
            return Err((
                codes::FORBIDDEN,
                format!("plugin_forbidden: plugin '{plugin}' cannot invoke {method}"),
            ));
        }
    }
    let valid_caller = caller.is_some_and(|c| {
        is_local_operator(c)
            && c.locality == Locality::Local
            && c.agent_id.is_none()
            && c.access.is_none()
            && c.principal_id.is_none()
    });
    if !valid_caller {
        return Err((
            codes::FORBIDDEN,
            format!(
                "operator_only: {method} requires local human operator authority (agents, plugins, and remote callers are denied)"
            ),
        ));
    }
    let peer_creds = extract_peer_credentials(provenance, probe);
    let Some(peer_pid) = peer_creds.pid else {
        return Err((
            codes::UNAUTHORIZED,
            format!("peer_pid_required: OS peer PID is required for {method}"),
        ));
    };
    live_command::require_unmanaged(state, peer_pid, probe, method).await
        .map_err(|reason| (codes::FORBIDDEN, reason))
}

/// Wire frame carrying [`DaemonIpcRequest`] plus optional T-1241 Ed25519 session key proof.
/// Uses `#[serde(flatten)]` so existing JSON clients stay 100% wire-compatible without altering
/// `nexus-contracts` or `contracts.gen.ts`.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
struct DaemonIpcWireRequest {
    #[serde(flatten)]
    request: DaemonIpcRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_proof: Option<SessionKeyProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operator_proof: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    persistent: bool,
}

/// Maximum encoded local IPC frame. Accommodates a 16 MiB raw request body
/// encoded as base64 (~21.3 MiB) plus envelope metadata for opting `proxy.request` hooks.
pub const MAX_DAEMON_IPC_FRAME_LEN: usize = 24 * 1024 * 1024;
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
    /// Work tied to this daemon that cannot finish after transport teardown.
    #[serde(default)]
    pub pending_shutdown_turns: usize,
    /// Presentation only. Detailed identity evidence stays in the operator audit.
    #[serde(default)]
    pub owner_notice: crate::daemon::session_mint::OwnerKeyNotice,
    #[serde(default)]
    pub owner_locked: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_history_import_warning: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pact_recorder: Option<crate::daemon::pact_recorder::DaemonPactRecorderStatus>,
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

/// Owns the bound endpoint and removes its manifest/socket and session keyring lease on shutdown.
pub struct DaemonIpcHandle {
    endpoint: DaemonIpcEndpoint,
    manifest_path: PathBuf,
    task: Option<JoinHandle<()>>,
    key_lease_task: Option<JoinHandle<()>>,
    operator_secret_key_desc: Option<String>,
    state: AppState,
}

impl DaemonIpcHandle {
    pub fn endpoint(&self) -> &DaemonIpcEndpoint {
        &self.endpoint
    }

    fn cleanup_operator_secret_key(&mut self) {
        if let Some(lease_task) = self.key_lease_task.take() {
            lease_task.abort();
        }
        if let Some(desc) = self.operator_secret_key_desc.take() {
            if let Err(error) = nexus_common::remove_session_operator_secret_by_desc(&desc) {
                tracing::error!(%error, "failed to remove operator secret key from @s session keyring");
            }
        }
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
        self.cleanup_operator_secret_key();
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
        self.cleanup_operator_secret_key();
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
    #[cfg(windows)]
    crate::daemon::win_pipe_security::ensure_private_dir_win32(nexus_home)?;
    #[cfg(not(windows))]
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
    let key_desc = nexus_common::operator_secret_key_desc(nexus_home);
    let published_key_desc = match nexus_common::publish_session_operator_secret_by_desc_with_ttl(
        &key_desc,
        &operator_secret,
        nexus_common::DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS,
    ) {
        Ok(true) => {
            tracing::debug!(
                ttl_secs = nexus_common::DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS,
                "published per-boot operator secret lease to @s session keyring"
            );
            Some(key_desc)
        }
        Ok(false) => {
            tracing::debug!(
                "session keyring unavailable or restricted; local.operator.token IPC remains active"
            );
            None
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "failed to publish operator secret to @s session keyring; local.operator.token IPC remains active"
            );
            None
        }
    };
    let boot_secrets = Arc::new(DaemonIpcBootSecrets {
        daemon_boot_id: endpoint.daemon_boot_id.clone(),
        operator_secret: operator_secret.clone(),
    });
    state
        .operator_proofs
        .bind_daemon_boot_id(&endpoint.daemon_boot_id);
    cleanup_socket_path(&endpoint.path);
    let task = match spawn_socket_listener(endpoint.clone(), state.clone(), probe, boot_secrets) {
        Ok(task) => task,
        Err(error) => {
            if let Some(desc) = published_key_desc.as_deref() {
                let _ = nexus_common::remove_session_operator_secret_by_desc(desc);
            }
            return Err(error);
        }
    };
    let manifest_path = daemon_ipc_endpoint_manifest_path(nexus_home);
    if let Err(error) = write_daemon_ipc_endpoint(&manifest_path, &endpoint) {
        task.abort();
        cleanup_socket_path(&endpoint.path);
        if let Some(desc) = published_key_desc.as_deref() {
            let _ = nexus_common::remove_session_operator_secret_by_desc(desc);
        }
        return Err(error);
    }
    let key_lease_task = published_key_desc.clone().map(|desc| {
        let shutdown = state.acp_channel_shutdown.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(
                nexus_common::DEFAULT_OPERATOR_SECRET_KEY_REFRESH_SECS,
            ));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip the immediate initial tick (key was just published with a fresh TTL).
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = interval.tick() => {
                        if let Err(error) = nexus_common::publish_session_operator_secret_by_desc_with_ttl(
                            &desc,
                            &operator_secret,
                            nexus_common::DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS,
                        ) {
                            tracing::debug!(
                                %error,
                                "failed to refresh operator secret lease in @s session keyring"
                            );
                        }
                    }
                }
            }
        })
    });
    Ok(DaemonIpcHandle {
        endpoint,
        manifest_path,
        task: Some(task),
        key_lease_task,
        operator_secret_key_desc: published_key_desc,
        state,
    })
}

pub fn daemon_ipc_endpoint_manifest_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(ENDPOINT_MANIFEST)
}

#[cfg(test)]
pub(crate) struct MockOperatorIpcGuard {
    task: JoinHandle<()>,
    socket_path: PathBuf,
    manifest_path: PathBuf,
}

#[cfg(test)]
impl Drop for MockOperatorIpcGuard {
    fn drop(&mut self) {
        self.task.abort();
        cleanup_socket_path(&self.socket_path);
        let _ = std::fs::remove_file(&self.manifest_path);
    }
}

/// Bind a minimal local IPC endpoint answering `local.operator.token` for CLI mock-gateway tests.
#[cfg(test)]
pub(crate) fn spawn_mock_operator_token_ipc(
    nexus_home: &Path,
    operator_token: &str,
) -> MockOperatorIpcGuard {
    #[cfg(windows)]
    crate::daemon::win_pipe_security::ensure_private_dir_win32(nexus_home).unwrap();
    #[cfg(not(windows))]
    std::fs::create_dir_all(nexus_home).unwrap();
    let socket_path = daemon_ipc_socket_path(nexus_home);
    let manifest_path = daemon_ipc_endpoint_manifest_path(nexus_home);
    let endpoint = DaemonIpcEndpoint {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        path: socket_path.clone(),
        token: Uuid::new_v4().to_string(),
        daemon_boot_id: "mock-operator-ipc-boot".to_string(),
        created_at: now(),
        node_id: None,
    };
    cleanup_socket_path(&socket_path);
    let reply_token = operator_token.to_string();
    #[cfg(unix)]
    let task = {
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let reply_token = reply_token.clone();
                tokio::spawn(async move {
                    if let Ok(wire) =
                        read_json_frame::<_, DaemonIpcWireRequest>(&mut stream).await
                    {
                        let resp = DaemonIpcResponse::success(
                            wire.request.request_id,
                            json!({ "token": reply_token }),
                        );
                        let _ = write_json_frame(&mut stream, &resp).await;
                    }
                });
            }
        })
    };
    #[cfg(windows)]
    let task = {
        let name = socket_path.to_string_lossy().into_owned();
        let first = crate::daemon::win_pipe_security::create_owner_only_pipe(&name, true).unwrap();
        tokio::spawn(async move {
            let mut server = first;
            loop {
                if server.connect().await.is_err() {
                    break;
                }
                let mut connected = server;
                let Ok(next) =
                    crate::daemon::win_pipe_security::create_owner_only_pipe(&name, false)
                else {
                    break;
                };
                server = next;
                let reply_token = reply_token.clone();
                tokio::spawn(async move {
                    if let Ok(wire) =
                        read_json_frame::<_, DaemonIpcWireRequest>(&mut connected).await
                    {
                        let resp = DaemonIpcResponse::success(
                            wire.request.request_id,
                            json!({ "token": reply_token }),
                        );
                        let _ = write_json_frame(&mut connected, &resp).await;
                    }
                });
            }
        })
    };
    write_daemon_ipc_endpoint(&manifest_path, &endpoint).unwrap();
    MockOperatorIpcGuard {
        task,
        socket_path,
        manifest_path,
    }
}

pub fn read_daemon_ipc_endpoint_checked(nexus_home: &Path) -> std::io::Result<DaemonIpcEndpoint> {
    let path = daemon_ipc_endpoint_manifest_path(nexus_home);
    let raw = std::fs::read_to_string(&path)?;
    serde_json::from_str(&raw).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("malformed daemon IPC endpoint manifest {}: {err}", path.display()),
        )
    })
}

pub fn read_daemon_ipc_endpoint(nexus_home: &Path) -> Option<DaemonIpcEndpoint> {
    read_daemon_ipc_endpoint_checked(nexus_home).ok()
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
    let endpoint = read_daemon_ipc_endpoint_checked(nexus_home).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Nexus daemon IPC endpoint is unavailable; start the daemon",
            )
        } else {
            err
        }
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
    let key_proof = request
        .caller
        .as_ref()
        .and_then(|c| c.client_key.as_deref())
        .filter(|k| !k.is_empty())
        .and_then(|client_key| {
            sign_from_env(
                &request.request_id,
                &endpoint.daemon_boot_id,
                client_key,
                now(),
            )
        });
    let wire = DaemonIpcWireRequest { request, key_proof, operator_proof: None, persistent: false };
    tokio::time::timeout(timeout, call_daemon_endpoint(&endpoint, &wire))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("daemon IPC request timed out: {}", wire.request.request_id),
            )
        })?
}

#[cfg(unix)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &DaemonIpcWireRequest,
) -> std::io::Result<DaemonIpcResponse> {
    let mut stream = tokio::net::UnixStream::connect(&endpoint.path).await?;
    write_json_frame(&mut stream, request).await?;
    read_response_frame(&mut stream).await
}

#[allow(dead_code)]
const WINDOWS_ERROR_PIPE_BUSY: i32 = 231;
#[allow(dead_code)]
const WINDOWS_PIPE_BUSY_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
#[allow(dead_code)]
const WINDOWS_PIPE_BUSY_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

#[allow(dead_code)]
fn should_retry_windows_pipe_busy(
    raw_os_error: Option<i32>,
    elapsed: std::time::Duration,
    budget: std::time::Duration,
) -> bool {
    raw_os_error == Some(WINDOWS_ERROR_PIPE_BUSY) && elapsed < budget
}

#[cfg(windows)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &DaemonIpcWireRequest,
) -> std::io::Result<DaemonIpcResponse> {
    use tokio::net::windows::named_pipe::ClientOptions;
    let started = tokio::time::Instant::now();
    let mut pipe = loop {
        match ClientOptions::new().open(&endpoint.path) {
            Ok(client) => break client,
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
    };
    write_json_frame(&mut pipe, request).await?;
    read_response_frame(&mut pipe).await
}

#[cfg(not(any(unix, windows)))]
async fn call_daemon_endpoint(
    _endpoint: &DaemonIpcEndpoint,
    _request: &DaemonIpcWireRequest,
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
    let mut manifest = serde_json::to_value(endpoint).map_err(invalid_data)?;
    manifest["commandEvents"] = Value::Bool(true);
    manifest["capabilities"] = json!(["thread.rename.guarded.v1"]);
    let body = serde_json::to_string_pretty(&manifest).map_err(invalid_data)?;
    std::fs::write(&tmp, format!("{body}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(windows)]
    {
        return nexus_common::mcp_hub::replace_file_atomically(&tmp, manifest_path);
    }
    #[cfg(not(windows))]
    {
        let _ = std::fs::remove_file(manifest_path);
        std::fs::rename(tmp, manifest_path)
    }
}

fn daemon_ipc_socket_path(nexus_home: &Path) -> PathBuf {
    endpoint_path_for_platform(nexus_home, cfg!(windows))
}

/// Pure platform contract kept executable on every CI host. macOS and Linux share the Unix
/// filesystem socket shape; Windows uses a stable named pipe derived from the Nexus home.
fn endpoint_path_for_platform(nexus_home: &Path, windows: bool) -> PathBuf {
    if windows {
        let normalized = normalize_windows_pipe_path(nexus_home);
        let key = fnv_hash_64(normalized.as_bytes());
        return PathBuf::from(format!(r"\\.\pipe\nexus-daemon-ipc-{key:016x}"));
    }
    nexus_home.join("daemon-ipc.sock")
}

fn normalize_windows_pipe_path(nexus_home: &Path) -> String {
    let mut normalized = nexus_home.to_string_lossy().replace('/', "\\");
    if let Some(stripped) = normalized.strip_prefix(r"\\?\") {
        normalized = stripped.to_string();
    }
    while normalized.len() > 1 && normalized.ends_with('\\') && !normalized.ends_with(":\\") {
        normalized.pop();
    }
    normalized.to_ascii_lowercase()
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
pub(super) fn pipe_peer(
    connected: &tokio::net::windows::named_pipe::NamedPipeServer,
) -> PeerProvenance {
    use std::os::windows::io::AsRawHandle as _;
    let mut client_pid: u32 = 0;
    // SAFETY: `connected` is a connected Windows named pipe server handle and
    // `client_pid` points to writable stack storage.
    let ok = unsafe {
        windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId(
            connected.as_raw_handle() as _,
            &mut client_pid,
        )
    };
    if ok != 0 && client_pid != 0 {
        PeerProvenance::WindowsNamedPipe {
            pid: Some(client_pid),
        }
    } else {
        PeerProvenance::Missing
    }
}

#[cfg(windows)]
fn spawn_socket_listener(
    endpoint: DaemonIpcEndpoint,
    state: AppState,
    probe: Arc<dyn ProcessProvenanceProbe>,
    boot_secrets: Arc<DaemonIpcBootSecrets>,
) -> std::io::Result<JoinHandle<()>> {
    let name = endpoint.path.to_string_lossy().into_owned();
    let first = crate::daemon::win_pipe_security::create_owner_only_pipe(&name, true)?;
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
            let provenance = pipe_peer(&connected);
            let next = match crate::daemon::win_pipe_security::create_owner_only_pipe(&name, false)
            {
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
                    provenance,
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
    let wire: DaemonIpcWireRequest = tokio::select! {
        wire=read_json_frame(&mut stream)=>wire?,
        _=state.acp_channel_shutdown.cancelled()=>return Ok(()),
    };
    let mut request = wire.request;
    let key_proof = wire.key_proof;
    let operator_proof = wire.operator_proof;
    // These keep the connection open after the answer.
    let subscribes_events = matches!(&request.call, DaemonIpcCall::Query { method, .. }
        if method == events::SUBSCRIBE);
    let subscribes_live = matches!(&request.call, DaemonIpcCall::Query { method, .. }
        if method == live_stream::SUBSCRIBE);
    if subscribes_events
        || subscribes_live
        || matches!(&request.call,DaemonIpcCall::Query {method,..} if method=="agent.acp.channel.open")
    {
        let plugin = calling_plugin(&state, &provenance, probe.as_ref());
        if request.version != DAEMON_IPC_PROTOCOL_VERSION || request.token != expected_token {
            let response = handle_request_inner(
                &state,
                &expected_token,
                request,
                &provenance,
                probe.as_ref(),
                boot_secrets.as_deref(),
                key_proof.as_ref(), operator_proof.as_ref(), None,
            )
            .await;
            return write_connection_response(&mut stream, &state, &response).await;
        }
        let daemon_boot_id = boot_secrets
            .as_deref()
            .map(|s| s.daemon_boot_id.as_str())
            .unwrap_or("");
        if let Err((code, reason)) = Box::pin(verify_frame_identity(
            &state,
            &mut request,
            daemon_boot_id,
            key_proof.as_ref(),
            operator_proof.as_ref(),
            &provenance,
            probe.as_ref(),
            false,
        ))
        .await
        {
            let response = failure(request.request_id, code, reason);
            return write_connection_response(&mut stream, &state, &response).await;
        }
        let DaemonIpcCall::Query { params, .. } = request.call else {
            unreachable!()
        };
        if subscribes_events {
            let request_id = request.request_id;
            let caller = request.caller;
            return events::serve(stream, &state, request_id, caller, plugin, params).await;
        }
        if subscribes_live {
            let request_id = request.request_id;
            let caller = request.caller;
            // An ancestor is useful for attribution but cannot grant a subscription.
            let direct = caller.as_ref().and_then(|c| c.access.as_deref())
                .and_then(|access| access.strip_prefix("system:plugin:")).map(str::to_owned);
            if plugin.is_some() && direct.is_none() {
                let response = failure(request_id, codes::FORBIDDEN, "live stream requires a verified plugin process");
                return write_connection_response(&mut stream, &state, &response).await;
            }
            return live_stream::serve(stream, &state, request_id, caller, direct, params).await;
        }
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
    let persistent = wire.persistent;
    let mut frame = DaemonIpcWireRequest { request, key_proof, operator_proof, persistent };
    let mut reader = tokio::io::BufReader::with_capacity(128 * 1024, stream);
    loop {
        let mut admissions = Admissions::default();
        let mut carry = None;
        let (start, view): (_, Arc<dyn ProcessProvenanceProbe>) = if persistent {
            let (peer, os) = (provenance.clone(), probe.clone());
            tokio::task::spawn_blocking(move || (std::time::Instant::now(),
                Arc::new(peer.ancestry(os.as_ref())) as Arc<dyn ProcessProvenanceProbe>)).await?
        } else { (std::time::Instant::now(), probe.clone()) };
        // A bad sibling or a lost refusal reply cannot cancel already verified orders.
        let terminal: std::io::Result<()> = async {
            let mut frame = frame;
            for index in 1..=64 {
                if persistent != frame.persistent || (persistent && !matches!(&frame.request.call,
                    DaemonIpcCall::Query { method, .. } if matches!(method.as_str(), "live.command" | "local.operator.proof.register"))) {
                    return Err(std::io::ErrorKind::InvalidData.into());
                }
                // Flush before any synchronous command can run ahead of buffered admissions.
                let object = matches!(&frame.request.call, DaemonIpcCall::Query { method, params }
                    if method == "live.command" && params["params"].get("expectedThreadId").is_some()
                    && params["method"] == nexus_store::command_kinds::thread::RENAME);
                if index > 1 && (!object || start.elapsed() >= std::time::Duration::from_millis(5)) {
                    carry = Some(frame);
                    break;
                }
                // A cached ancestry has no generation probe. Enrollment, like
                // signed calls, needs the current OS process rather than that cache.
                let needs_live_peer = frame.operator_proof.is_some() || matches!(
                    &frame.request.call, DaemonIpcCall::Query { method, .. }
                        if method == "local.operator.proof.register"
                );
                boxed_dispatch(|| serve_rpc(reader.get_mut(), &state, &expected_token, &provenance,
                    if needs_live_peer { probe.as_ref() } else { view.as_ref() },
                    boot_secrets.as_deref(), frame, &mut admissions)).await?;
                if !persistent || !object { break; }
                // Never wait for another byte while reusing this group's OS view.
                let buf = reader.buffer();
                if index == 64 || buf.len() < 4 ||
                    u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize > buf.len() - 4 { break; }
                frame = read_json_frame(&mut reader).await?;
            }
            Ok(())
        }.await;
        drop(view);
        if let Some(secrets) = boot_secrets.as_ref().filter(|_| !admissions.rows.is_empty()) {
            admissions.commit(&state, &secrets.daemon_boot_id).await;
            for reply in admissions.replies {
                write_connection_response(reader.get_mut(), &state, &reply).await?;
            }
        }
        terminal?;
        if !persistent { return Ok(()); }
        if let Some(next) = carry { frame = next; continue; }
        frame = tokio::select! {
            next = read_json_frame(&mut reader) => next?,
            _ = state.acp_channel_shutdown.cancelled() => return Ok(()),
        };
    }
}

#[derive(Default)]
struct Admissions {
    rows: Vec<NewCommandIntent>,
    replies: Vec<DaemonIpcResponse>,
}

impl Admissions {
    async fn commit(&mut self, state: &AppState, boot: &str) {
        let _guard = state.store.write_lock().lock_owned().await;
        let _identity = state.store.lock_split_identity_write().await;
        let mut stored = if state.command_worker_is_shutting_down() {
            Err("Nexus is shutting down".to_owned())
        } else {
            CommandIntents::new(&state.store).insert_validated_group(&mut self.rows, boot)
                .await.map_err(|e| e.to_string())
        };
        for (row, reply) in self.rows.iter().zip(&mut self.replies) {
            let (code, message) = match &mut stored {
                Ok(ids) => {
                    if ids.remove(&row.command_id) { continue; }
                    (codes::CONFLICT, "duplicate callId")
                }
                Err(reason) => (codes::INTERNAL_ERROR, reason.as_str()),
            };
            tracing::error!(target: "nexus::ipc", command_id = %row.command_id, code, "command admission failed");
            *reply = failure(std::mem::take(&mut reply.request_id), code, message);
        }
    }
}

async fn wait_for_peer_disconnect<R: AsyncRead + Unpin>(reader: &mut R) {
    let mut byte = [0u8; 1];
    loop {
        match reader.read(&mut byte).await {
            Ok(0) | Err(_) => return,
            Ok(_) => continue,
        }
    }
}

async fn serve_rpc<S: AsyncRead + AsyncWrite + Unpin>(
    writer: &mut S, state: &AppState, expected_token: &str, provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe, boot_secrets: Option<&DaemonIpcBootSecrets>, wire: DaemonIpcWireRequest,
    admissions: &mut Admissions,
) -> std::io::Result<()> {
    let cancel_on_peer_close = !wire.persistent
        && matches!(
            &wire.request.call,
            DaemonIpcCall::Query { method, .. }
                if matches!(method.as_str(), "session.history" | "session.history.block")
        );
    let DaemonIpcWireRequest { request, key_proof, operator_proof, .. } = wire;
    let shutdown = matches!(&request.call, DaemonIpcCall::Query { method, .. }
        if method == "local.daemon.shutdown");
    let ipc_started = std::time::Instant::now();
    let (ipc_mode, ipc_op) = match &request.call {
        DaemonIpcCall::Query { method, .. } => ("query", method.clone()),
        DaemonIpcCall::Command { kind, .. } => ("command", kind.clone()),
        DaemonIpcCall::Enqueue { kind, .. } => ("enqueue", kind.clone()),
    };
    let plugin = requesting_plugin(state, &request, provenance, probe);
    let trace_id = extract_ipc_trace_id(&request).unwrap_or_else(nexus_common::new_trace_id);
    let client_message_id =
        extract_ipc_param_str(&request, &["clientMessageId", "client_message_id"]);
    let ipc_agent =
        extract_ipc_param_str(&request, &["agent", "agentId", "agent_id", "to", "name"])
            .or_else(|| request.caller.as_ref().and_then(|c| c.name.clone()));
    let ipc_session = extract_ipc_param_str(&request, &["sessionId", "session_id", "session"])
        .or_else(|| request.caller.as_ref().and_then(|c| c.session_id.clone()));
    // What a plugin writes into the place of an ID goes into the log only if it is one.
    let shown = |id: Option<&str>| -> String {
        let id = id.unwrap_or("");
        if plugin.is_some() {
            plugin_calls::checked_id(id).unwrap_or("").into()
        } else {
            id.into()
        }
    };
    let trace_id = match &plugin {
        Some(_) if plugin_calls::checked_id(&trace_id).is_none() => nexus_common::new_trace_id(),
        _ => trace_id,
    };
    let ipc_span = tracing::info_span!(
        target: "nexus::ipc",
        "daemon_ipc",
        trace_id = %trace_id,
        request_id = %shown(Some(&request.request_id)),
        client_message_id = shown(client_message_id.as_deref()),
        agent = shown(ipc_agent.as_deref()),
        session_id = shown(ipc_session.as_deref())
    );
    let mut pending = None;
    let response = {
        use tracing::Instrument as _;
        if cancel_on_peer_close {
            tokio::select! {
                response = boxed_dispatch(|| handle_request_inner(
                    state, expected_token, request, provenance, probe, boot_secrets,
                    key_proof.as_ref(), operator_proof.as_ref(), boot_secrets.map(|_| &mut pending),
                )).instrument(ipc_span.clone()) => response,
                _ = state.acp_channel_shutdown.cancelled() => return Ok(()),
                _ = wait_for_peer_disconnect(writer) => return Ok(()),
            }
        } else {
            tokio::select! {
                response = boxed_dispatch(|| handle_request_inner(
                    state, expected_token, request, provenance, probe, boot_secrets,
                    key_proof.as_ref(), operator_proof.as_ref(), boot_secrets.map(|_| &mut pending),
                )).instrument(ipc_span.clone()) => response,
                _ = state.acp_channel_shutdown.cancelled() => return Ok(()),
            }
        }
    };
    if let Some(row) = pending {
        admissions.rows.push(row);
        admissions.replies.push(response);
        return Ok(());
    }
    let duration_ms = ipc_started.elapsed().as_millis() as u64;
    let mut routine_query_to_record: Option<(&str, u64)> = None;
    {
        let _enter = ipc_span.enter();
        if let Some(plugin) = &plugin {
            plugin_calls::PluginRequest {
                plugin_id: plugin,
                mode: ipc_mode,
                operation: &ipc_op,
                trace_id: &trace_id,
                duration: ipc_started.elapsed(),
                answer: match &response.error {
                    Some(error) => Err(error.code),
                    None => Ok(response.result.as_ref().unwrap_or(&Value::Null)),
                },
            }
            .write();
        } else if let Some(err) = response.error.as_ref() {
            let ordinary = matches!(
                err.code,
                codes::NOT_FOUND | codes::INVALID_PARAMS | -32004
            );
            if ordinary {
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
                tracing::error!(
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
            }
        } else if is_routine_ipc_success(ipc_mode, &ipc_op, duration_ms) {
            tracing::debug!(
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
                "daemon IPC routine query completed"
            );
            routine_query_to_record = Some((&ipc_op, duration_ms));
        } else {
            tracing::info!(
                target: "nexus::ipc",
                event = "daemon.ipc.call",
                outcome = "ok",
                slow = (duration_ms >= IPC_SLOW_CALL_THRESHOLD_MS),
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
    if let Some((op, dur_ms)) = routine_query_to_record {
        // Recorded strictly outside `ipc_span` (and emitted with `parent: None`) so the rollup
        // never inherits the triggering request's trace_id, request_id, agent, or session_id.
        record_routine_ipc_query(op, dur_ms);
    }
    let written = write_connection_response(writer, state, &response).await;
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
    handle_request_inner(
        state,
        expected_token,
        request,
        provenance,
        probe,
        None,
        None, None, None,
    )
    .await
}

/// Test/integration entrypoint exercising daemon IPC with explicit peer provenance, daemon boot ID,
/// and optional T-1241 Ed25519 session key proof.
pub async fn handle_request_with_key_proof(
    state: &AppState,
    expected_token: &str,
    request: DaemonIpcRequest,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    daemon_boot_id: &str,
    key_proof: Option<&SessionKeyProof>,
) -> DaemonIpcResponse {
    let secrets = (!daemon_boot_id.is_empty()).then(|| DaemonIpcBootSecrets {
        daemon_boot_id: daemon_boot_id.to_string(),
        operator_secret: String::new(),
    });
    handle_request_inner(
        state,
        expected_token,
        request,
        provenance,
        probe,
        secrets.as_ref(),
        key_proof, None, None,
    )
    .await
}

fn ipc_call_audit_label(call: &DaemonIpcCall) -> String {
    match call {
        DaemonIpcCall::Query { method, .. } => method.clone(),
        DaemonIpcCall::Command { kind, .. } => format!("command:{kind:?}"),
        DaemonIpcCall::Enqueue { kind, .. } => format!("enqueue:{kind:?}"),
    }
}

// This marker is stripped from wire callers before verification. It conveys no operator
// privileges and is accepted only by the corresponding local health handlers.
const LOCAL_MAINTENANCE: &str = "system:local_maintenance";

fn is_local_maintenance(caller: &DaemonIpcCaller) -> bool {
    caller.kind == Kind::System && caller.tier == Tier::System
        && caller.access.as_deref() == Some(LOCAL_MAINTENANCE)
}

fn maintenance_query(call: &DaemonIpcCall) -> bool {
    matches!(call, DaemonIpcCall::Query { method, .. } if matches!(method.as_str(),
        "local.daemon.storeStatus" | "local.daemon.gatewayStatus"
        | "proxy.status" | "whoami"))
}

#[cfg(windows)]
fn note_gateway_refusal(state: &AppState, peer: &PeerProvenance, probe: &dyn ProcessProvenanceProbe) {
    let PeerProvenance::WindowsNamedPipe { pid: Some(pid) } = peer else { return };
    if probe.process_start_ticks(*pid)
        .is_some_and(|start| super::gateway_supervisor::supervises(*pid, start))
    {
        super::gateway_supervisor::record_storage_refusal(&state.gateway_supervisor_status, *pid);
    }
}

/// The Windows named pipe peer must be the supervised packaged child.
#[cfg(windows)]
async fn verified_gateway_forwarder(
    _home: &Path,
    peer: &crate::operator_provenance::PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    let Some(pid) = peer.pid else { return false };
    if peer.harness_ancestor.is_some() || peer.cgroup_scope.is_some() {
        return false;
    }
    let Some(start) = probe.process_start_ticks(pid) else { return false };
    if !super::gateway_supervisor::supervises(pid, start) {
        return false;
    }
    let Ok(daemon) = std::env::current_exe().and_then(std::fs::canonicalize) else { return false };
    let Some(runtime) = daemon.parent().and_then(Path::parent) else { return false };
    let Some(node) = probe.process_exe(pid) else { return false };
    let Some(script) = probe.launcher_script(pid) else { return false };
    probe.inspect_process(pid).is_ok_and(|p| p.ppid == Some(std::process::id()))
        && super::handle_binding::packaged_gateway_paths(runtime, &node, &script)
        && probe.process_start_ticks(pid) == Some(start)
        && super::gateway_supervisor::supervises(pid, start)
}

#[cfg(not(windows))]
async fn verified_gateway_forwarder(
    home: &Path,
    peer: &crate::operator_provenance::PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    let Some(pid) = peer.pid else { return false };
    if !cfg!(target_os = "linux") && super::handle_binding::is_verified_gateway_peer(
        pid, super::handle_binding::gateway_pid(home), probe,
    ) {
        return true;
    }
    if peer.script_path.is_none() || peer.script_sha256.is_none() {
        return false;
    }
    super::handle_binding::is_verified_gateway_candidate(home.to_path_buf(), peer).await
}

/// Only the notification emitted after a successful recorder write.
fn recorder_receipt(params: &serde_json::Value) -> Option<super::proxy_control::events::ProxyDeliveryEvent> {
    let fields = params.as_object()?;
    if fields.keys().any(|key| !matches!(key.as_str(),
        "kind" | "tier" | "agentId" | "sessionId" | "clientMessageId" | "traceId" | "ts"))
        || params["kind"] != "pact_recorded" || params["tier"] != "pact"
        || ["agentId", "sessionId", "clientMessageId"].iter().any(|key| {
            !params[*key].as_str().is_some_and(|s| !s.trim().is_empty())
        })
    {
        return None;
    }
    serde_json::from_value(params.clone()).ok()
}

/// Unified T-1234 + T-1241 + T-1225 + T-940 peer provenance, process-ancestry, session-key-proof,
/// operator-TTY, script system-identity, and sender-kind provenance verification gate.
///
/// Pre-existing T-1234 hard refusals (managed agent scope, harness ancestor, live-root
/// NotDescendant, missing Unix peer PID) remain always enforced. Every new T-1241/T-1225/T-940 gap
/// runs log-only (`auth.identity.would_deny` / `auth.provenance.would_change` /
/// `auth.script.would_attribute`) by default until its independent switch in
/// `state.process_identity_policy` is enabled.
async fn verify_request_process_identity(
    state: &AppState,
    request: &mut DaemonIpcRequest,
    daemon_boot_id: &str,
    key_proof: Option<&SessionKeyProof>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    allow_mcp_hub: bool,
) -> Result<VerifiedIpcIdentityContext, (i32, String)> {
    strip_reserved_daemon_params(&mut request.call);
    // Strip any client-supplied `system:*` access marker so delegated authority is strictly server-stamped.
    if let Some(caller) = request.caller.as_mut() {
        if caller
            .access
            .as_deref()
            .is_some_and(|a| a.starts_with("system:"))
        {
            caller.access = None;
        }
    }

    // `plugin.db.*` storage RPCs authenticate exclusively via their daemon-minted boot-scoped
    // `nx_plg_*` bearer credential inside `daemon_ipc::plugin_db` (after same-UID OS peer
    // verification here). They are never human shell commands or bus messages, so skip
    // operator-TTY and bus sender-kind provenance rewriting across all caller branches.
    if matches!(
        &request.call,
        DaemonIpcCall::Query { method, .. } if plugin_db::is_plugin_db_method(method)
    ) {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return Err((codes::UNAUTHORIZED, denial.message()));
        }
        return Ok(VerifiedIpcIdentityContext::default());
    }

    // Plugin-owned proxy ingestion and read-only account-binding queries also accept a verified
    // same-UID OS peer carrying a boot-scoped `nx_plg_*` credential with the exact required
    // manifest capability (no exceptions by plugin name).
    if matches!(
        &request.call,
        DaemonIpcCall::Query { method, params }
            if (matches!(method.as_str(), "proxy.event" | "proxy.raw_stream.ingest")
                && plugin_control::authenticated_plugin_has_capability(
                    state,
                    params,
                    request.caller.as_ref(),
                    "proxy.routing",
                ))
            || (matches!(
                    method.as_str(),
                    "account_binding.get"
                        | "local.accountBinding.get"
                        | "account_binding.list"
                        | "local.accountBinding.list"
                )
                && plugin_control::authenticated_plugin_has_capability(
                    state,
                    params,
                    request.caller.as_ref(),
                    crate::cli::plugin_registry::ACCOUNTS_PROVIDER_CAPABILITY,
                ))
            || (matches!(method.as_str(), "proxy.mode.get" | "proxy.status")
                && plugin_control::is_authenticated_proxy_dependent_plugin(
                    state,
                    params,
                    request.caller.as_ref(),
                ))
    ) {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return Err((codes::UNAUTHORIZED, denial.message()));
        }
        return Ok(VerifiedIpcIdentityContext::default());
    }

    // Only direct, daemon-spawned programs can use these grants. Discard all
    // wire identity fields, including claims of local operator authority.
    let pid = match provenance {
        PeerProvenance::UnixSocket { pid, .. } | PeerProvenance::WindowsNamedPipe { pid } => *pid,
        _ => None,
    };
    if let Some(pid) = pid {
        if let DaemonIpcCall::Query { method, params } = &request.call {
            if matches!(method.as_str(),
                "proxy.event" | "bus.register" | "bus.create" | "bus.subscribe" | "bus.send"
            ) {
                if let Some(feeder) = state.ws.gateway_stream_publisher()
                    .and_then(|gateway| gateway.daemon_pact_feeder())
                {
                    let owns_peer = match feeder.supervisor() {
                        Some(recorder) if feeder.is_healthy() => {
                            recorder.owns_receipt_peer(pid, probe).await
                        }
                        _ => false,
                    };
                    if owns_peer {
                        verify_operator_provenance_with_probe(provenance, probe)
                            .map_err(|reason| (codes::UNAUTHORIZED, reason.message()))?;
                        if method.starts_with("bus.") {
                            request.caller = None;
                            return Ok(VerifiedIpcIdentityContext {
                                recorder_tool_bus: true,
                                ..Default::default()
                            });
                        }
                        let receipt = recorder_receipt(params)
                            .ok_or_else(|| (codes::FORBIDDEN, "invalid recorder receipt".into()))?;
                        request.caller = None;
                        return Ok(VerifiedIpcIdentityContext {
                            recorder_receipt: Some(Box::new(receipt)),
                            ..Default::default()
                        });
                    }
                }
            }
        }
        let manager = &state.plugin_manager;
        if let Some(id) = manager.worker_pool().direct_program(manager, pid, probe)
            .map_err(|reason| (codes::UNAUTHORIZED, reason.into()))?
        {
            verify_operator_provenance_with_probe(provenance, probe)
                .map_err(|reason| (codes::UNAUTHORIZED, reason.message()))?;
            let method = match &request.call {
                DaemonIpcCall::Query { method, .. } => method.as_str(),
                _ => return Err((codes::FORBIDDEN, "plugin cannot submit commands".into())),
            };
            let allowed = match id.as_str() {
                "lens" => matches!(method, live_stream::SUBSCRIBE | "local.operator.proof.verify"
                    | "live.command" | "live.command.status") && manager
                    .bindings_for(crate::cli::plugin_registry::ExtensionPointKind::LiveStream)
                    .iter().any(|binding| binding.plugin_id == id),
                // The export handlers also require a matching active migration credential.
                "identities" => method == "plugin.legacy.export_identities"
                    && manager.plugin_has_capability(&id, "identities.carrier"),
                "accounts" => matches!(method, "whoami" | "account_binding.get" | "account_binding.list"
                    | "plugin.legacy.export_accounts")
                    && manager.plugin_has_capability(&id, crate::cli::plugin_registry::ACCOUNTS_PROVIDER_CAPABILITY),
                // The handler still authenticates the proxy.routing token.
                "proxy" => matches!(method, "whoami" | "plugin.legacy.export_proxy_grants"
                    | "plugin.proxy.evaluate_request" | "plugin.proxy.evaluate_response")
                    && manager.plugin_has_capability(&id, "proxy.routing"),
                // The handler additionally requires an active migration token.
                "gateway" => method == "plugin.legacy.export_gateway_store",
                _ => false,
            };
            if !allowed {
                return Err((codes::FORBIDDEN, format!("plugin {id} cannot call {method}")));
            }
            request.caller = Some(DaemonIpcCaller {
                name: Some(format!("plugin {id}")),
                session_id: Some(format!("plugin:{id}")),
                access: Some(format!("system:plugin:{id}")),
                kind: Kind::System,
                tier: Tier::System,
                locality: Locality::Local,
                ..anonymous_caller()
            });
            return Ok(VerifiedIpcIdentityContext {
                daemon_stamped_system_caller: true,
                ..Default::default()
            });
        }
    }

    // Verified sibling `nexus-tray` service principal: never claims `Kind::Human`, never carries
    // operator/wildcard authority, and is restricted strictly to `agents.roster`, scoped
    // `live.subscribe`, and user-initiated `local.daemon.shutdown` with exact `processId`.
    if request.caller.as_ref().is_some_and(is_tray_service_caller) {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return Err((codes::UNAUTHORIZED, denial.message()));
        }
        let expected_tray = expected_sibling_tray_exe();
        if let Err(msg) = verify_tray_service_peer(provenance, probe, expected_tray.as_deref()) {
            return Err((codes::UNAUTHORIZED, msg));
        }
        let allowed_method = matches!(
            &request.call,
            DaemonIpcCall::Query { method, .. }
                if matches!(
                    method.as_str(),
                    "agents.roster" | "live.subscribe" | "local.daemon.shutdown"
                )
        );
        if !allowed_method {
            return Err((
                codes::FORBIDDEN,
                "tray service may only call agents.roster, live.subscribe, or local.daemon.shutdown"
                    .into(),
            ));
        }
        if let Some(caller) = request.caller.as_mut() {
            caller.kind = Kind::System;
            caller.tier = Tier::System;
            caller.access = Some(TRAY_SERVICE_ACCESS.to_string());
        }
        return Ok(VerifiedIpcIdentityContext::default());
    }

    // `local.system.mint` is OS peer-verified first-contact program minting (no TTY or operator token).
    // `local.operator.session.status` is a read-only pass-through status check for local programs.
    // `local.operator.proof.*` and `live.command*` authenticate via OS peer provenance + per-boot
    // Ed25519 operator proofs inside `daemon_ipc::live_command`.
    if matches!(
        &request.call,
        DaemonIpcCall::Query { method, .. }
            if method == "local.system.mint"
                || method == "local.operator.session.status"
                || live_command::is_operator_proof_or_live_command_method(method)
    ) {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return Err((codes::UNAUTHORIZED, denial.message()));
        }
        return Ok(VerifiedIpcIdentityContext::default());
    }

    let policy = *state
        .process_identity_policy
        .read()
        .unwrap_or_else(|e| e.into_inner());
    let peer_creds = extract_peer_credentials(provenance, probe);
    let method_label = ipc_call_audit_label(&request.call);
    let mut audit = state.process_identity_auditor.begin_request();

    let home = if state.nexus_home_path().as_os_str().is_empty() {
        crate::daemon::lifecycle::nexus_home()
    } else {
        state.nexus_home_path().to_path_buf()
    };
    let hub_identity = allow_mcp_hub
        .then(|| super::handle_binding::mcp_hub_peer_identity(&home))
        .flatten();
    let is_gateway_forwarder = verified_gateway_forwarder(&home, &peer_creds, probe).await;
    // A service principal is reserved even if sender-kind enforcement is in audit mode.
    #[cfg(windows)]
    if matches!(provenance, PeerProvenance::WindowsNamedPipe { .. })
        && request.caller.as_ref().is_some_and(is_gateway_service)
        && !is_gateway_forwarder
    {
        if matches!(&request.call, DaemonIpcCall::Query { method, .. }
            if matches!(method.as_str(), "plugin.db.capability_token" | "plugin.retry"))
        {
            note_gateway_refusal(state, provenance, probe);
        }
        return Err((codes::FORBIDDEN, "Gateway service requires the supervised packaged child".into()));
    }
    let forwarder_pid = peer_creds.pid.filter(|_| is_gateway_forwarder);
    let is_mcp_hub_forwarder = allow_mcp_hub
        && peer_creds.pid.is_some_and(|pid| {
            super::handle_binding::is_verified_mcp_hub_peer(pid, hub_identity.as_ref(), probe)
        });
    let is_trusted_forwarder = is_gateway_forwarder || is_mcp_hub_forwarder;

    // A CLI may carry an agent identity instead of claiming local operator authority.
    // Require a proven console before either kind of direct Windows launch is queued.
    if !is_trusted_forwarder
        && matches!(provenance, PeerProvenance::WindowsNamedPipe { .. })
        && matches!(&request.call,
            DaemonIpcCall::Command { kind, .. } | DaemonIpcCall::Enqueue { kind, .. }
                if kind == nexus_store::command_kinds::harness::LAUNCH)
        && !crate::operator_provenance::verified_windows_console(&peer_creds)
    {
        return Err((
            codes::UNAUTHORIZED,
            "operator authority refused (non_interactive_shell_parent): launch from an interactive Windows console".into(),
        ));
    }

    #[cfg(target_os = "linux")]
    let peer_creds = {
        let mut creds = peer_creds;
        if !is_trusted_forwarder
            && (request.caller.as_ref().is_some_and(is_local_operator)
                || (request.caller.is_none()
                    && matches!(&request.call, DaemonIpcCall::Query { method, .. } if method == "whoami")))
            && check_operator_tty_reason(&creds) == Some("non_interactive_shell_parent")
            && Box::pin(plugin_terminal::verified(state, &home, provenance, probe, &creds)).await.is_some()
        {
            // Classify the verified CLI handoff using its shell. Retain the socket PID
            // and executable for all subsequent identity, audit and session checks.
            creds.parent_is_interactive_shell = Some(true);
        }
        creds
    };

    let claimed_name = request.caller.as_ref().and_then(|c| c.name.clone());
    let claimed_kind = request.caller.as_ref().map(|c| c.kind);
    let claimed_session_id = request.caller.as_ref().and_then(|c| c.session_id.clone());

    if request
        .caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_owner)
    {
        if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
            return Err((codes::UNAUTHORIZED, denial.message()));
        }
        let class_inputs = VerifiedClassificationInputs {
            is_gateway_forwarder,
            is_mcp_hub_forwarder,
            mcp_hub_plugin_id: hub_identity.as_ref().map(|h| h.plugin_id.as_str()),
            has_registered_system_identity: false,
            has_matched_agent_session: false,
        };
        let (verified_kind, basis) = classify_verified_sender_kind(&peer_creds, class_inputs);
        let verified_via =
            classify_verified_via(&peer_creds, class_inputs).map(ToString::to_string);
        let mut ctx = VerifiedIpcIdentityContext::default();

        let is_raw_local_operator = request.caller.as_ref().is_some_and(is_local_operator);
        if is_raw_local_operator && !is_trusted_forwarder {
            // A service or SSH command running this very Nexus executable can inspect
            // health. Never turn its whoami into admin proof for a plugin.
            if maintenance_query(&request.call) && check_operator_tty_reason(&peer_creds).is_some() {
                if let PeerProvenance::UnixSocket { pid: Some(pid), uid: Some(uid) } = provenance {
                    if probe.current_euid() == Some(*uid)
                        && std::env::current_exe().is_ok_and(|exe| probe.process_exe(*pid).as_ref() == Some(&exe))
                        && calling_plugin(state, provenance, probe).is_none()
                    {
                        Box::pin(check_strict_local_operator_provenance(
                            state, request.caller.as_ref(), provenance, probe, &method_label,
                        )).await?;
                        if !matches!(state.session_key_proofs.find_unique_session_by_peer_ancestry(*pid, probe), Ok(None)) {
                            return Err((codes::FORBIDDEN, "agent session cannot claim local maintenance".into()));
                        }
                        request.caller = Some(DaemonIpcCaller {
                            name: Some("nexus".into()),
                            project: state.project.clone(),
                            session_id: Some("sys:local-maintenance".into()),
                            kind: Kind::System,
                            tier: Tier::System,
                            locality: Locality::Local,
                            access: Some(LOCAL_MAINTENANCE.into()),
                            ..anonymous_caller()
                        });
                        ctx.daemon_stamped_system_caller = true;
                        return Ok(ctx);
                    }
                }
            }
            // Resolve verified program/script identity BEFORE applying `operator_tty` refusal so
            // registered services do not emit false `operator_tty` would-deny warnings or fail
            // under enforcement once stamped as `Kind::System`.
            let mut resolved_registered_system_identity = false;
            // T-1225: non-interactive script / systemd service falling through as local-operator.
            if verified_kind == VerifiedSenderKind::System {
                if let Some((derived_name, script_path)) = derive_script_identity(&peer_creds) {
                    let project = request
                        .caller
                        .as_ref()
                        .map(|c| c.project.as_str())
                        .filter(|p| !p.trim().is_empty())
                        .unwrap_or(&state.project);
                    let auto_register_owner_service =
                        peer_creds.systemd_unit.as_deref().is_some_and(
                            super::system_identities::is_auto_registrable_owner_service_unit,
                        ) && peer_creds.script_sha256.is_some();
                    let dry_run = !(policy.enforce_script_identity || auto_register_owner_service);
                    let resolution = resolve_detected_script_identity(
                        &state.store,
                        project,
                        &derived_name,
                        &script_path,
                        peer_creds.script_sha256.as_deref(),
                        peer_creds.systemd_unit.as_deref(),
                        dry_run,
                    )
                    .await
                    .map_err(|e| {
                        (
                            codes::INTERNAL_ERROR,
                            format!("script identity resolution failed: {e}"),
                        )
                    })?;

                    match resolution {
                        DetectedScriptResolution::Revoked { name, .. } => {
                            audit.record_gate_event(
                                policy.enforce_script_identity,
                                "script_identity",
                                "revoked_script_identity",
                                &method_label,
                                claimed_name.as_deref(),
                                claimed_kind,
                                verified_kind,
                                basis,
                                Some(&name),
                                &peer_creds,
                            );
                            if policy.enforce_script_identity {
                                return Err((
                                    codes::FORBIDDEN,
                                    format!(
                                        "system identity '{name}' is revoked; restore it with 'nexus admin scripts restore'"
                                    ),
                                ));
                            }
                        }
                        DetectedScriptResolution::Unregistered {
                            suggested_name,
                            path,
                            ..
                        } => {
                            audit.record_script_event(
                                false,
                                "unregistered_script",
                                &method_label,
                                &suggested_name,
                                claimed_name.as_deref(),
                                claimed_kind,
                                basis,
                                &peer_creds,
                            );
                            if policy.enforce_script_envelope {
                                apply_script_message_overrides(
                                    &mut request.call,
                                    None,
                                    Some((&path, false, false)),
                                );
                            }
                        }
                        DetectedScriptResolution::AutoRegistered { agent_id, name } => {
                            let _ = state
                                .ensure_signed_session_mint(
                                    &format!("sys:{agent_id}"),
                                    &agent_id,
                                    "system",
                                    "",
                                    Some(nexus_store::repos::MintReason::Launch),
                                )
                                .await;
                            audit.record_script_event(
                                policy.enforce_script_identity,
                                "auto_registered_script",
                                &method_label,
                                &name,
                                claimed_name.as_deref(),
                                claimed_kind,
                                basis,
                                &peer_creds,
                            );
                            if policy.enforce_script_identity {
                                if let Some(caller) = request.caller.as_mut() {
                                    caller.name = Some(name.clone());
                                    caller.agent_id = Some(agent_id.clone());
                                    caller.session_id = Some(format!("sys:{agent_id}"));
                                    caller.runtime_id = Some(format!("sys:{agent_id}"));
                                    caller.kind = Kind::System;
                                    caller.tier = Tier::System;
                                }
                                ctx.daemon_stamped_system_caller = true;
                                ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                                    kind: Some(Kind::System),
                                    via: verified_via.clone(),
                                    node: Some("local".to_string()),
                                    plugin: None,
                                });
                                let env = policy.enforce_script_envelope.then_some((
                                    script_path.as_str(),
                                    false,
                                    false,
                                ));
                                apply_script_message_overrides(&mut request.call, Some(&name), env);
                            }
                        }
                        DetectedScriptResolution::Registered {
                            agent_id,
                            name,
                            manually_registered,
                            content_changed,
                        } => {
                            if !content_changed
                                && !state.session_mints.is_owner_key_locked()
                                && !state.session_mints.is_owner_key_lost()
                            {
                                let _ = state
                                    .ensure_signed_session_mint(
                                        &format!("sys:{agent_id}"),
                                        &agent_id,
                                        "system",
                                        "",
                                        Some(nexus_store::repos::MintReason::Launch),
                                    )
                                    .await;
                            }
                            if manually_registered && !content_changed {
                                resolved_registered_system_identity = true;
                            }
                            let reason = if content_changed {
                                "script_content_changed"
                            } else if manually_registered {
                                "registered_script"
                            } else {
                                "auto_registered_script"
                            };
                            audit.record_script_event(
                                policy.enforce_script_identity,
                                reason,
                                &method_label,
                                &name,
                                claimed_name.as_deref(),
                                claimed_kind,
                                basis,
                                &peer_creds,
                            );
                            let needs_envelope = policy.enforce_script_envelope
                                && (!manually_registered || content_changed);
                            if policy.enforce_script_identity {
                                if content_changed {
                                    return Err((
                                        codes::FORBIDDEN,
                                        format!(
                                            "registered script '{name}' content changed; re-approve it before calling Nexus"
                                        ),
                                    ));
                                }
                                if let Some(caller) = request.caller.as_mut() {
                                    caller.name = Some(name.clone());
                                    caller.agent_id = Some(agent_id.clone());
                                    caller.session_id = Some(format!("sys:{agent_id}"));
                                    caller.runtime_id = Some(format!("sys:{agent_id}"));
                                    caller.kind = Kind::System;
                                    caller.tier = Tier::System;
                                }
                                ctx.daemon_stamped_system_caller = true;
                                ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                                    kind: Some(Kind::System),
                                    via: verified_via.clone(),
                                    node: Some("local".to_string()),
                                    plugin: None,
                                });
                                let env = needs_envelope.then_some((
                                    script_path.as_str(),
                                    manually_registered,
                                    content_changed,
                                ));
                                apply_script_message_overrides(&mut request.call, Some(&name), env);
                            } else if needs_envelope {
                                apply_script_message_overrides(
                                    &mut request.call,
                                    None,
                                    Some((
                                        script_path.as_str(),
                                        manually_registered,
                                        content_changed,
                                    )),
                                );
                            }
                        }
                    }
                }
            }

            // Only bypass `operator_tty` for verified manually registered, untampered services
            // when either running in report-only soak mode (both switches off) or stamped by
            // `enforce_script_identity`. Never let an unstamped non-TTY `local-operator` Human
            // slip through when `enforce_operator_tty` is enabled without `enforce_script_identity`.
            if !resolved_registered_system_identity
                || (policy.enforce_operator_tty && !policy.enforce_script_identity)
            {
                if let Some(tty_reason) = check_operator_tty_reason(&peer_creds) {
                    audit.record_gate_event(
                        policy.enforce_operator_tty,
                        "operator_tty",
                        tty_reason,
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        claimed_session_id.as_deref(),
                        &peer_creds,
                    );
                    if policy.enforce_operator_tty {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!(
                                "operator authority refused ({tty_reason}): run from an interactive foreground terminal or register as a system identity"
                            ),
                        ));
                    }
                }
            }
        }

        if !is_trusted_forwarder && !ctx.daemon_stamped_system_caller {
            if let Some(caller) = request.caller.as_mut() {
                if let Some(verified_contract_kind) =
                    provenance_kind_mismatch(caller.kind, verified_kind)
                {
                    audit.record_provenance_event(
                        policy.enforce_provenance_kind,
                        &method_label,
                        claimed_name.as_deref(),
                        caller.kind,
                        verified_kind,
                        basis,
                        claimed_session_id.as_deref(),
                        &peer_creds,
                    );
                    if policy.enforce_provenance_kind {
                        caller.kind = verified_contract_kind;
                        if verified_kind == VerifiedSenderKind::System && caller.tier == Tier::Admin
                        {
                            caller.tier = Tier::System;
                            ctx.daemon_stamped_system_caller = true;
                        }
                    }
                }
            }
        }
        if !is_trusted_forwarder
            && ctx.provenance.is_none()
            && (policy.enforce_provenance_kind || policy.enforce_script_identity)
        {
            ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                kind: verified_kind.to_contract_kind(),
                via: verified_via,
                node: Some("local".to_string()),
                plugin: None,
            });
        }
        return Ok(ctx);
    }

    // When a trusted forwarder (Gateway) forwards a verified local `Tier::System` program caller
    // without carrying the plaintext client key over HTTP, hydrate `client_key` from the daemon's
    // in-memory system-session cache if the system identity session is still active.
    if is_trusted_forwarder {
        let needs_hydration = request.caller.as_ref().and_then(|c| {
            if c.kind == Kind::System
                && c.tier == Tier::System
                && c.client_key.as_deref().is_none_or(str::is_empty)
            {
                Some((c.agent_id.clone()?, c.session_id.clone()?))
            } else {
                None
            }
        });
        if let Some((aid, sid)) = needs_hydration {
            if super::system_identities::system_identity_session_is_active(&state.store, &aid, &sid)
                .await
            {
                if let Some(ck) =
                    super::system_identities::plaintext_client_key_for_system_session(&sid)
                {
                    if let Some(caller) = request.caller.as_mut() {
                        caller.client_key = Some(ck);
                    }
                }
            }
        }
    }

    if let Some(key) = request
        .caller
        .as_ref()
        .and_then(|caller| caller.client_key.as_deref())
        .filter(|key| !key.is_empty())
        .map(ToString::to_string)
    {
        let session = Sessions::new(&state.store)
            .find_by_client_key_any_project(&key)
            .await
            .ok()
            .flatten();
        let lease = session.as_ref().and_then(|s| s.agent_id.as_deref())
            .map(|id| super::routing::identity_lease(state, id)).transpose()
            .map_err(|e| (e.code, e.message))?;
        let resolved_session_id = session
            .as_ref()
            .map(|s| s.session_id.0.clone())
            .or_else(|| claimed_session_id.clone());
        let session_is_system = session
            .as_ref()
            .is_some_and(|s| s.tier == Tier::System.token());
        let registered_system_fingerprint = match session
            .as_ref()
            .and_then(|sess| sess.agent_id.as_deref())
        {
            Some(agent_id) => {
                super::system_identities::registered_fingerprint_for_agent(&state.store, agent_id)
                    .await
            }
            None => None,
        };
        let has_registered_system_identity =
            session_is_system || registered_system_fingerprint.is_some();
        let class_inputs = VerifiedClassificationInputs {
            is_gateway_forwarder,
            is_mcp_hub_forwarder,
            mcp_hub_plugin_id: hub_identity.as_ref().map(|h| h.plugin_id.as_str()),
            has_registered_system_identity,
            has_matched_agent_session: session.is_some() && !has_registered_system_identity,
        };
        let (verified_kind, basis) = classify_verified_sender_kind(&peer_creds, class_inputs);
        let verified_via =
            classify_verified_via(&peer_creds, class_inputs).map(ToString::to_string);

        let is_os_peer = matches!(
            provenance,
            PeerProvenance::UnixSocket { .. }
                | PeerProvenance::WindowsNamedPipe { .. }
                | PeerProvenance::Missing
        );
        if let Some(ref sess) = session {
            let mut system_fingerprint_verified = false;
            if is_os_peer {
                let runtime = nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(&sess.session_id.0)
                    .await
                    .ok()
                    .flatten();
                let requirement = match runtime {
                    Some(rt) if rt.active && rt.stopped_at.is_none() => {
                        match rt.runtime_process_ids() {
                            Some(ids) => {
                                let expected_start_ticks = state
                                    .session_key_proofs
                                    .root_start_ticks(&sess.session_id.0, ids.os_pid);
                                let auxiliary_roots = state
                                    .session_key_proofs
                                    .auxiliary_root_processes(&sess.session_id.0);
                                HandleBindingRequirement::LiveRoot {
                                    root_pid: ids.os_pid,
                                    expected_start_ticks,
                                    auxiliary_roots,
                                }
                            }
                            None => HandleBindingRequirement::MissingOrStoppedRoot {
                                session_id: sess.session_id.0.clone(),
                            },
                        }
                    }
                    Some(_) => HandleBindingRequirement::MissingOrStoppedRoot {
                        session_id: sess.session_id.0.clone(),
                    },
                    None if sess.transport.is_some() => {
                        HandleBindingRequirement::MissingOrStoppedRoot {
                            session_id: sess.session_id.0.clone(),
                        }
                    }
                    None => HandleBindingRequirement::Unbound,
                };
                if let Err(denied) = verify_handle_binding_for_requirement(
                    provenance,
                    &requirement,
                    forwarder_pid,
                    allow_mcp_hub,
                    hub_identity.as_ref(),
                    probe,
                ) {
                    let enforced =
                        denied.is_legacy_enforced(provenance) || policy.enforce_process_ancestry;
                    audit.record_gate_event(
                        enforced,
                        denied.gap_name(),
                        denied.reason_code(),
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if enforced {
                        return Err((codes::UNAUTHORIZED, denied.message()));
                    }
                }

                // T-1241 Slice 3: If this session belongs to an active registered system identity,
                // verify its OS peer executable / script SHA-256 against the registered
                // `SystemRecord.fingerprint`. A verified matching fingerprint authenticates the
                // service/script without requiring a daemon-minted harness session key file; a
                // mismatched process logs `would_deny` (or fails closed when `enforce_process_ancestry`
                // is enabled).
                if !is_trusted_forwarder
                    && matches!(
                        provenance,
                        PeerProvenance::UnixSocket { .. } | PeerProvenance::WindowsNamedPipe { .. }
                    )
                {
                    let verification = match sess.agent_id.as_deref() {
                        Some(agent_id) => {
                            match super::system_identities::verify_peer_for_registered_system_agent(
                                &state.store,
                                agent_id,
                                &peer_creds,
                                probe,
                                policy.enforce_script_identity,
                            )
                            .await
                            {
                                Ok(Some(v)) => Some(v),
                                Ok(None) => registered_system_fingerprint.as_ref().map(
                                    |(expected_path, expected_sha256)| {
                                        super::process_identity::verify_peer_system_fingerprint(
                                            expected_path,
                                            expected_sha256,
                                            &peer_creds,
                                            probe,
                                        )
                                    },
                                ),
                                Err(err) => {
                                    return Err((
                                        codes::INTERNAL_ERROR,
                                        format!(
                                            "failed to verify or persist registered script identity: {err}"
                                        ),
                                    ));
                                }
                            }
                        }
                        None => None,
                    };
                    if let Some(result) = verification {
                        match result {
                            super::process_identity::SystemFingerprintVerification::Matched => {
                                system_fingerprint_verified = true;
                            }
                            super::process_identity::SystemFingerprintVerification::Mismatch {
                                reason,
                            } => {
                                audit.record_gate_event(
                                    policy.enforce_process_ancestry,
                                    "process_ancestry",
                                    "system_identity_fingerprint_mismatch",
                                    &method_label,
                                    claimed_name.as_deref(),
                                    claimed_kind,
                                    verified_kind,
                                    reason,
                                    Some(&sess.session_id.0),
                                    &peer_creds,
                                );
                                if policy.enforce_process_ancestry {
                                    return Err((
                                        codes::UNAUTHORIZED,
                                        format!(
                                            "system identity process fingerprint mismatch ({reason})"
                                        ),
                                    ));
                                }
                                if policy.enforce_script_identity
                                    && matches!(
                                        reason,
                                        "peer_sha256_mismatch"
                                            | "content_changed"
                                            | "peer_file_unreadable"
                                    )
                                {
                                    let message = if reason == "peer_file_unreadable" {
                                        "registered script could not be read for verification (peer_file_unreadable); re-approve it before calling Nexus"
                                    } else {
                                        "registered script content changed; re-approve it before calling Nexus"
                                    };
                                    return Err((codes::FORBIDDEN, message.to_string()));
                                }
                            }
                        }
                    }
                    let mut system_service_content_changed = false;
                    if !is_trusted_forwarder
                        && !system_fingerprint_verified
                        && peer_creds.systemd_unit.as_deref().is_some_and(
                            super::system_identities::is_auto_registrable_owner_service_unit,
                        )
                        && peer_creds.script_sha256.is_some()
                        && (session_is_system
                            || matches!(
                                sess.kind.to_ascii_lowercase().as_str(),
                                "app" | "local.app" | "system" | "local.system"
                            ))
                    {
                        if let Some((derived_name, script_path)) =
                            derive_script_identity(&peer_creds)
                        {
                            let project = request
                                .caller
                                .as_ref()
                                .map(|c| c.project.as_str())
                                .filter(|p| !p.trim().is_empty())
                                .unwrap_or(&state.project);
                            match resolve_detected_script_identity(
                                &state.store,
                                project,
                                &derived_name,
                                &script_path,
                                peer_creds.script_sha256.as_deref(),
                                peer_creds.systemd_unit.as_deref(),
                                false,
                            )
                            .await
                            {
                                Ok(resolution) => match resolution {
                                    DetectedScriptResolution::AutoRegistered { agent_id, name } => {
                                        if sess
                                            .agent_id
                                            .as_deref()
                                            .is_none_or(|existing| existing == agent_id)
                                        {
                                            let _ = state
                                                .ensure_signed_session_mint(
                                                    &sess.session_id.0,
                                                    &agent_id,
                                                    "system",
                                                    &key,
                                                    Some(nexus_store::repos::MintReason::Launch),
                                                )
                                                .await;
                                        }
                                        audit.record_script_event(
                                            policy.enforce_script_identity,
                                            "auto_registered_script",
                                            &method_label,
                                            &name,
                                            claimed_name.as_deref(),
                                            claimed_kind,
                                            basis,
                                            &peer_creds,
                                        );
                                    }
                                    DetectedScriptResolution::Registered {
                                        agent_id,
                                        name,
                                        content_changed,
                                        ..
                                    } => {
                                        system_service_content_changed = content_changed;
                                        if !content_changed {
                                            if sess
                                                .agent_id
                                                .as_deref()
                                                .is_none_or(|existing| existing == agent_id)
                                            {
                                                let _ = state
                                                    .ensure_signed_session_mint(
                                                        &sess.session_id.0,
                                                        &agent_id,
                                                        "system",
                                                        &key,
                                                        Some(nexus_store::repos::MintReason::Launch),
                                                    )
                                                    .await;
                                            }
                                        } else {
                                            audit.record_script_event(
                                                policy.enforce_script_identity,
                                                "script_content_changed",
                                                &method_label,
                                                &name,
                                                claimed_name.as_deref(),
                                                claimed_kind,
                                                basis,
                                                &peer_creds,
                                            );
                                        }
                                    }
                                    _ => {}
                                },
                                Err(err) => {
                                    tracing::warn!(
                                        target: "nexus::auth",
                                        error = %err,
                                        script_path = %script_path,
                                        "service identity auto-registration failed"
                                    );
                                    if policy.enforce_script_identity {
                                        return Err((
                                            codes::INTERNAL_ERROR,
                                            format!("service identity resolution failed: {err}"),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    if policy.enforce_script_identity && system_service_content_changed {
                        return Err((
                            codes::FORBIDDEN,
                            "registered script content changed; re-approve it before calling Nexus"
                                .to_string(),
                        ));
                    }
                }
            }
            if session_is_system {
                if let Some(agent_id) = sess.agent_id.as_deref() {
                    if !super::system_identities::system_identity_session_is_active(
                        &state.store,
                        agent_id,
                        &sess.session_id.0,
                    )
                    .await
                    {
                        return Err((
                            codes::UNAUTHORIZED,
                            "system identity session has been revoked or retired".into(),
                        ));
                    }
                    // Stamp `system:full_operator` or `system:local_program_read` ONLY when
                    // forwarded by trusted Gateway or OS peer fingerprint matched (never
                    // `PeerProvenance::Missing`, `InProcessTest`, or bare stolen `clientKey` on
                    // a direct OS socket).
                    if is_trusted_forwarder || system_fingerprint_verified {
                        if super::system_identities::active_delegation_scope_for_agent(
                            state,
                            agent_id,
                            Some(&sess.session_id.0),
                        )
                        .await
                        .as_deref()
                            == Some(super::system_identities::DELEGATION_SCOPE_FULL_OPERATOR)
                        {
                            if let Some(caller) = request.caller.as_mut() {
                                caller.tier = Tier::System;
                                if caller.agent_id.is_none() {
                                    caller.agent_id = Some(agent_id.to_string());
                                }
                                caller.access = Some(
                                    super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS
                                        .to_string(),
                                );
                            }
                        } else if super::system_identities::is_active_manual_local_program(
                            state,
                            agent_id,
                            Some(&sess.session_id.0),
                        )
                        .await
                        {
                            if let Some(caller) = request.caller.as_mut() {
                                caller.tier = Tier::System;
                                if caller.agent_id.is_none() {
                                    caller.agent_id = Some(agent_id.to_string());
                                }
                                caller.access = Some(
                                    super::system_identities::DELEGATED_LOCAL_PROGRAM_READ_ACCESS
                                        .to_string(),
                                );
                            }
                        }
                    }
                }
            }

                // Session key proof audit / enforcement on direct OS connections (never forwarders
                // and never registered system identities already verified by OS binary/script hash).
                if !is_trusted_forwarder
                    && !system_fingerprint_verified
                    && matches!(
                        provenance,
                        PeerProvenance::UnixSocket { .. } | PeerProvenance::WindowsNamedPipe { .. }
                    )
                {
                    if state
                        .session_key_proofs
                        .has_registered_key(&sess.session_id.0)
                    {
                        if let Err(denied) = state.session_key_proofs.verify_proof(
                            &sess.session_id.0,
                            &key,
                            &request.request_id,
                            daemon_boot_id,
                            key_proof,
                            now(),
                        ) {
                            audit.record_gate_event(
                                policy.enforce_session_key_proof,
                                "session_key_proof",
                                denied.reason_code(),
                                &method_label,
                                claimed_name.as_deref(),
                                claimed_kind,
                                verified_kind,
                                basis,
                                Some(&sess.session_id.0),
                                &peer_creds,
                            );
                            if policy.enforce_session_key_proof {
                                return Err((codes::UNAUTHORIZED, denied.message()));
                            }
                        }
                    } else {
                        audit.record_gate_event(
                            policy.enforce_session_key_proof,
                            "session_key_proof",
                            if key_proof.is_none() {
                                "bare_client_key_without_session_proof"
                            } else {
                                "unregistered_session_key_with_proof"
                            },
                            &method_label,
                            claimed_name.as_deref(),
                            claimed_kind,
                            verified_kind,
                            basis,
                            Some(&sess.session_id.0),
                            &peer_creds,
                        );
                        if policy.enforce_session_key_proof {
                            return Err((
                                codes::UNAUTHORIZED,
                                HandleBindingDenied::KeyProofMissing.message(),
                            ));
                        }
                    }
                }
        }

        // T-1917 Slice 1 + Slice 3: verify client-key ticket against the signed session mint ledger.
        // Log-only (`auth.mint.would_deny`) while both `enforce_session_mint` and
        // `enforce_fork_isolation` are false; fail closed on `enforce_session_mint`, or cap
        // unminted sessions to the lowest tier when `enforce_fork_isolation` is enabled.
        let mut unminted_lowest_tier = false;
        let mut signature_pending = false;
        if let Some(ref sess) = session {
            let caller_root_process = state.session_key_proofs.root_process(&sess.session_id.0);
            let owner_locked = state.session_mints.is_owner_key_locked();
            match super::session_mint::verify_caller_ticket_with_pending(
                &state.store,
                &sess.session_id.0,
                &key,
                owner_locked,
                caller_root_process,
            )
            .await
            {
                Ok(super::session_mint::MintTicketStatus::Valid { .. }) => {}
                Ok(super::session_mint::MintTicketStatus::SignaturePending {
                    prior_mint_id,
                    ..
                }) => {
                    signature_pending = true;
                    state
                        .process_identity_auditor
                        .record_mint_warning("signature_pending_allowed");
                    let requests_new_rights = method_label.starts_with("local.system.")
                        || method_label.starts_with("local.auth.")
                        || method_label.starts_with("admin.")
                        || method_label == "agent.transferOwner"
                        || method_label == "agent.setTier"
                        || method_label == "agent.grant";
                    if requests_new_rights && policy.enforce_session_mint {
                        return Err((
                            codes::FORBIDDEN,
                            format!(
                                "session '{}' is signature_pending until login keyring unlocks; no new rights may be granted",
                                sess.session_id.0
                            ),
                        ));
                    }
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "auth.mint.signature_pending_allowed",
                        session_id = %sess.session_id.0,
                        prior_mint_id = %prior_mint_id,
                        method = %method_label,
                        "allowing previously-signed resumed session while owner keyring is locked (no new rights)"
                    );
                }
                Ok(super::session_mint::MintTicketStatus::Unminted) => {
                    audit.record_mint_event(
                        policy.enforce_session_mint,
                        "unminted_session",
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if policy.enforce_session_mint {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!(
                                "session '{}' has no verified Nexus session mint; if this agent was started before upgrading Nexus, restart it to receive a verified session",
                                sess.session_id.0
                            ),
                        ));
                    }
                    if policy.enforce_fork_isolation {
                        unminted_lowest_tier = true;
                        if let Some(caller) = request.caller.as_mut() {
                            if caller.tier == Tier::Admin {
                                caller.tier = Tier::Agent;
                            }
                        }
                        tracing::warn!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "auth.mint.unminted_capped_lowest_tier",
                            session_id = %sess.session_id.0,
                            method = %method_label,
                            "unminted session capped at lowest tier (enforce_fork_isolation=true)"
                        );
                    }
                }
                Ok(super::session_mint::MintTicketStatus::Retired { mint_id, .. }) => {
                    audit.record_mint_event(
                        policy.enforce_session_mint,
                        "retired_session_mint",
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if policy.enforce_session_mint {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!(
                                "session mint '{mint_id}' is retired; its ticket is no longer valid"
                            ),
                        ));
                    }
                }
                Ok(super::session_mint::MintTicketStatus::TicketMismatch { mint_id }) => {
                    audit.record_mint_event(
                        policy.enforce_session_mint,
                        "mint_ticket_mismatch",
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if policy.enforce_session_mint {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!("client key ticket does not match session mint '{mint_id}'"),
                        ));
                    }
                }
                Ok(super::session_mint::MintTicketStatus::InvalidMint { mint_id, reason }) => {
                    audit.record_mint_event(
                        policy.enforce_session_mint,
                        "invalid_session_mint",
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if policy.enforce_session_mint {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!("session mint '{mint_id}' failed verification: {reason}"),
                        ));
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        session_id = %sess.session_id.0,
                        "session mint verification store error"
                    );
                    audit.record_mint_event(
                        policy.enforce_session_mint,
                        "mint_verification_error",
                        &method_label,
                        claimed_name.as_deref(),
                        claimed_kind,
                        verified_kind,
                        basis,
                        Some(&sess.session_id.0),
                        &peer_creds,
                    );
                    if policy.enforce_session_mint {
                        return Err((
                            codes::INTERNAL_ERROR,
                            "session mint verification failed (fail-closed)".to_string(),
                        ));
                    }
                }
            }
        }

        let mut ctx = VerifiedIpcIdentityContext {
            lease,
            unminted_lowest_tier,
            signature_pending,
            ..VerifiedIpcIdentityContext::default()
        };
        if !is_trusted_forwarder {
            if let Some(caller) = request.caller.as_mut() {
                if let Some(verified_contract_kind) =
                    provenance_kind_mismatch(caller.kind, verified_kind)
                {
                    audit.record_provenance_event(
                        policy.enforce_provenance_kind,
                        &method_label,
                        claimed_name.as_deref(),
                        caller.kind,
                        verified_kind,
                        basis,
                        resolved_session_id.as_deref(),
                        &peer_creds,
                    );
                    if policy.enforce_provenance_kind {
                        caller.kind = verified_contract_kind;
                        if verified_kind == VerifiedSenderKind::System && caller.tier == Tier::Admin
                        {
                            caller.tier = Tier::System;
                        }
                    }
                }
            }
            if policy.enforce_provenance_kind {
                ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                    kind: verified_kind.to_contract_kind(),
                    via: verified_via,
                    node: Some("local".to_string()),
                    plugin: None,
                });
            }
        } else if is_mcp_hub_forwarder && policy.enforce_provenance_kind {
            ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                kind: None,
                via: hub_identity.as_ref().map(|h| h.plugin_id.clone()),
                node: Some("local".to_string()),
                plugin: None,
            });
        }
        return Ok(ctx);
    }

    // Anonymous (`caller: null`) `whoami`: resolve strictly from OS peer provenance + unique live
    // session ancestry + fresh Ed25519 session key proof (or an interactive foreground TTY outside
    // any bound session tree). Never trusts env vars or forwarders and never defaults non-TTY
    // processes to operator.
    if request.caller.is_none()
        && matches!(&request.call, DaemonIpcCall::Query { method, .. } if method == "whoami")
    {
        if is_trusted_forwarder {
            return Err((
                codes::UNAUTHORIZED,
                "anonymous whoami is not permitted from a forwarder principal".to_string(),
            ));
        }
        let peer_pid = match provenance {
            PeerProvenance::UnixSocket { pid: Some(pid), uid: Some(peer_uid) } => {
                if let Some(daemon_uid) = probe.current_euid() {
                    if *peer_uid != daemon_uid {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!(
                                "anonymous whoami refused: peer uid {peer_uid} does not match daemon uid {daemon_uid}"
                            ),
                        ));
                    }
                }
                *pid
            }
            PeerProvenance::WindowsNamedPipe { pid: Some(pid) } => *pid,
            PeerProvenance::UnixSocket { .. } | PeerProvenance::WindowsNamedPipe { .. } => {
                return Err((
                    codes::UNAUTHORIZED,
                    "anonymous whoami refused: unable to verify calling process PID/UID".to_string(),
                ));
            }
            _ => {
                return Err((
                    codes::UNAUTHORIZED,
                    "anonymous whoami requires a direct OS socket or named pipe peer".to_string(),
                ));
            }
        };
        match state
            .session_key_proofs
            .find_unique_session_by_peer_ancestry(peer_pid, probe)
        {
            Err(reason) => {
                return Err((
                    codes::UNAUTHORIZED,
                    format!(
                        "anonymous whoami refused ({reason}): multiple live sessions match calling process ancestry"
                    ),
                ));
            }
            Ok(Some(session_id)) => {
                let mut sess = Sessions::new(&state.store)
                    .find_by_session_id(&SessionId(session_id.clone()))
                    .await
                    .map_err(|e| (codes::INTERNAL_ERROR, format!("session lookup failed: {e}")))?
                    .ok_or_else(|| {
                        (
                            codes::UNAUTHORIZED,
                            format!(
                                "anonymous whoami refused: bound session '{session_id}' is no longer active; restart this agent"
                            ),
                        )
                    })?;
                if let Some(rt) = nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(&session_id)
                    .await
                    .map_err(|e| (codes::INTERNAL_ERROR, format!("runtime lookup failed: {e}")))?
                {
                    if !rt.active || rt.stopped_at.is_some() {
                        return Err((
                            codes::UNAUTHORIZED,
                            format!(
                                "anonymous whoami refused: bound session '{session_id}' has stopped; restart this agent"
                            ),
                        ));
                    }
                }
                let lease = sess.agent_id.as_deref().map(|id| super::routing::identity_lease(state, id))
                    .transpose().map_err(|e| (e.code, e.message))?;
                if let Some(agent_id) = sess.agent_id.as_deref() {
                    if let Some(tier) = super::routing::live_authority(state, agent_id, Some(&sess.session_id.0), None, "whoami")
                        .await.map_err(|e| (e.code, e.message))? {
                        sess.tier = tier.token().to_string();
                    }
                }
                if let Err(denied) = state.session_key_proofs.verify_proof_by_session(
                    &session_id,
                    &request.request_id,
                    daemon_boot_id,
                    key_proof,
                    now(),
                ) {
                    audit.record_gate_event(
                        true,
                        "session_key_proof",
                        denied.reason_code(),
                        &method_label,
                        None,
                        None,
                        VerifiedSenderKind::Agent,
                        "anonymous_whoami",
                        Some(&session_id),
                        &peer_creds,
                    );
                    return Err((codes::UNAUTHORIZED, denied.message()));
                }
                let mut ctx = VerifiedIpcIdentityContext::default();
                ctx.lease = lease;
                ctx.daemon_resolved_whoami_session = Some(sess);
                return Ok(ctx);
            }
            Ok(None) => {
                // Only after confirming the caller is NOT inside a bound agent session do we
                // apply full operator provenance (rejecting unbound AI harness processes/cgroups)
                // and require an interactive foreground TTY.
                if let Err(denial) = verify_operator_provenance_with_probe(provenance, probe) {
                    return Err((codes::UNAUTHORIZED, denial.message()));
                }
                if let Some(tty_reason) = check_operator_tty_reason(&peer_creds) {
                    return Err((
                        codes::UNAUTHORIZED,
                        format!(
                            "caller identity could not be verified ({tty_reason}): not inside a live bound agent session and not an interactive foreground terminal"
                        ),
                    ));
                }
                request.caller = Some(operator_evidence(&live_command::operator_caller(
                    state, request.caller.as_ref(),
                )));
                return Ok(VerifiedIpcIdentityContext::default());
            }
        }
    }

    // Non-operator, non-client-key caller over a direct OS socket/pipe: still audit sender-kind
    // provenance so no caller can spoof kind/tier on the wire undetected.
    let mut ctx = VerifiedIpcIdentityContext::default();
    if !is_trusted_forwarder {
        if let Some(caller) = request.caller.as_mut() {
            let class_inputs = VerifiedClassificationInputs {
                is_gateway_forwarder,
                is_mcp_hub_forwarder,
                mcp_hub_plugin_id: hub_identity.as_ref().map(|h| h.plugin_id.as_str()),
                has_registered_system_identity: false,
                has_matched_agent_session: false,
            };
            let (verified_kind, basis) = classify_verified_sender_kind(&peer_creds, class_inputs);
            let verified_via =
                classify_verified_via(&peer_creds, class_inputs).map(ToString::to_string);
            if let Some(verified_contract_kind) =
                provenance_kind_mismatch(caller.kind, verified_kind)
            {
                audit.record_provenance_event(
                    policy.enforce_provenance_kind,
                    &method_label,
                    claimed_name.as_deref(),
                    caller.kind,
                    verified_kind,
                    basis,
                    claimed_session_id.as_deref(),
                    &peer_creds,
                );
                if policy.enforce_provenance_kind {
                    caller.kind = verified_contract_kind;
                    if verified_kind == VerifiedSenderKind::System && caller.tier == Tier::Admin {
                        caller.tier = Tier::System;
                    }
                }
            }
            if policy.enforce_provenance_kind {
                ctx.provenance = Some(nexus_contracts::VerifiedMessageProvenance {
                    kind: verified_kind.to_contract_kind(),
                    via: verified_via,
                    node: Some("local".to_string()),
                    plugin: None,
                });
            }
        }
    }

    Ok(ctx)
}

/// The plugin whose program, or a child of one, is calling.
fn calling_plugin(
    state: &AppState,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Option<String> {
    let programs = state.plugin_manager.worker_pool();
    if !programs.runs_programs() {
        return None;
    }
    let peer = match provenance {
        PeerProvenance::UnixSocket { pid, .. } | PeerProvenance::WindowsNamedPipe { pid } => *pid,
        _ => None,
    };
    let parent = |pid: &u32| {
        probe.inspect_process(*pid).ok()?.ppid.filter(|pid| {
            #[cfg(windows)]
            {
                *pid != 0 && *pid != 4
            }
            #[cfg(not(windows))]
            {
                *pid > 1
            }
        })
    };
    programs.plugin_of(std::iter::successors(peer, parent).take(32))
}

/// The plugin a message comes from, directly or through the Gateway. An error when the message shows
/// a proof that Nexus has not given out since it started: then it is from a plugin, but nobody knows
/// from which.
fn sending_plugin(
    state: &AppState,
    call: &DaemonIpcCall,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<Option<String>, &'static str> {
    let (DaemonIpcCall::Command { kind, params, .. } | DaemonIpcCall::Enqueue { kind, params, .. }) =
        call
    else {
        return Ok(None);
    };
    if kind != nexus_store::command_kinds::message_post::SEND {
        return Ok(None);
    }
    let shown = params.get("originProof").filter(|proof| !proof.is_null());
    let plugin = shown
        .and_then(Value::as_str)
        .and_then(|proof| state.plugin_manager.worker_pool().plugin_with_proof(proof))
        .or_else(|| calling_plugin(state, provenance, probe));
    if shown.is_some() && plugin.is_none() {
        return Err(
            "not sent: Nexus has started again since it said which plugin the message comes from",
        );
    }
    Ok(plugin)
}

/// The plugin behind a request, for the log.
fn requesting_plugin(
    state: &AppState,
    request: &DaemonIpcRequest,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Option<String> {
    sending_plugin(state, &request.call, provenance, probe)
        .unwrap_or_default()
        .or_else(|| calling_plugin(state, provenance, probe))
        .or_else(|| {
            // A program that no longer runs under the plugin still shows the plugin's own key.
            let shown = ipc_call_params(request).get("pluginToken");
            let caller = request.caller.as_ref();
            let key = shown
                .and_then(Value::as_str)
                .or_else(|| caller?.client_key.as_deref())?;
            let policy = state.plugin_db.as_ref()?.authenticate(key).ok()?;
            Some(policy.plugin_id)
        })
}

// Construct large dispatch futures outside the caller's stack frame, including in debug builds.
#[inline(never)]
pub(super) fn boxed_dispatch<'a, T: 'a, F>(make: impl FnOnce() -> F)
    -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>
where
    F: std::future::Future<Output = T> + Send + 'a,
{
    Box::pin(make())
}

// Used by both ordinary RPCs and the long-lived subscription entry point.
#[allow(clippy::too_many_arguments)]
async fn verify_frame_identity(
    state: &AppState,
    request: &mut DaemonIpcRequest,
    boot: &str,
    key: Option<&SessionKeyProof>,
    signed: Option<&Value>,
    peer: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    allow_hub: bool,
) -> Result<VerifiedIpcIdentityContext, (i32, String)> {
    #[cfg(any(target_os = "linux", windows))]
    {
        use super::operator_proof::SignedOperatorProof;
        let denied = |message: String| (codes::FORBIDDEN, message);
        let method = match &request.call {
            DaemonIpcCall::Query { method, .. } => method.as_str(),
            _ => "",
        };
        // The program SDK authenticates independently. Never translate its
        // scoped Gateway exchange into a human operator request.
        let program_exchange = matches!(method, "local.system.mint" | "local.system.gatewayToken");
        if let Some(raw) = signed {
            if key.is_some() || program_exchange || matches!(method, "local.operator.token"
                | "local.operator.proof.register" | "local.operator.proof.verify")
            {
                return Err(denied("invalid desktop credential request".into()));
            }
            let proof = SignedOperatorProof::from_wire_value(raw)
                .map_err(|e| denied(e.message()))?;
            let binding = desktop_peer::verify(state, peer, probe).await.map_err(denied)?;
            if let DaemonIpcCall::Query { method, params } = &request.call {
                if matches!(method.as_str(), "live.command" | "live.command.status") {
                    let inner = SignedOperatorProof::from_wire_value(&params["operatorProof"])
                        .map_err(|e| denied(e.message()))?;
                    if inner.attestation != proof.attestation {
                        return Err(denied("command signer does not match desktop peer".into()));
                    }
                }
            }
            let target = serde_json::to_value(&request.call).map_err(|e| denied(e.to_string()))?;
            state.operator_proofs.verify_desktop(binding, &proof, "daemon.ipc", &target, now())
                .map_err(|e| denied(e.message()))?;
            strip_reserved_daemon_params(&mut request.call);
            request.caller = Some(operator_evidence(&live_command::operator_caller(
                state, request.caller.as_ref(),
            )));
            return Ok(VerifiedIpcIdentityContext {
                verified_desktop: true,
                ..Default::default()
            });
        }
        if matches!(method, "live.command" | "live.command.status")
            || (!program_exchange && method != "local.operator.proof.register"
                && peer.pid().is_some_and(|pid| state.operator_proofs.desktop_registered(pid, probe)))
        {
            return Err(denied("missing_operator_proof".into()));
        }
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    if signed.is_some() {
        return Err((codes::FORBIDDEN, "desktop proof is unavailable on this platform".into()));
    }
    verify_request_process_identity(state, request, boot, key, peer, probe, allow_hub).await
}

pub(super) fn provider_request_permitted(
    provenance: &PeerProvenance,
    _probe: &dyn ProcessProvenanceProbe,
    method: &str,
    params: &serde_json::Value,
) -> bool {
    match provenance {
        #[cfg(target_os = "linux")]
        PeerProvenance::UnixSocket { pid: Some(pid), uid: Some(uid) }
            if Some(*uid) == _probe.current_euid() =>
        {
            super::accounts_bridge::provider_write::authorize(*pid, method, params)
        }
        #[cfg(windows)]
        PeerProvenance::WindowsNamedPipe { pid: Some(pid) } => {
            super::accounts_bridge::provider_write::authorize(*pid, method, params)
        }
        _ => false,
    }
}

async fn handle_request_inner(
    state: &AppState,
    expected_token: &str,
    mut request: DaemonIpcRequest,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
    key_proof: Option<&SessionKeyProof>,
    operator_proof: Option<&Value>,
    pending: Option<&mut Option<NewCommandIntent>>,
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
    if let DaemonIpcCall::Query { method, params } = &request.call {
        let claim = method == "local.accounts.consumeWrite";
        if claim || matches!(method.as_str(), "account_binding.set_account_status" | "account_binding.set_account_proxy" | "account_binding.report_auth_probe") {
            let permitted = provider_request_permitted(provenance, probe, method, params);
            if claim {
                return if permitted {
                    DaemonIpcResponse::success(request_id, json!({"consumed":true}))
                } else {
                    failure(request_id,codes::FORBIDDEN,"account write does not match a live provider launch")
                };
            }
            if permitted {
                return Box::pin(account_bindings::handle_query(state,request_id,None,method,params.clone(),true)).await;
            }
        }
    }
    let daemon_boot_id = boot_secrets
        .map(|s| s.daemon_boot_id.as_str())
        .unwrap_or("");
    let mut verified_ctx = match Box::pin(verify_frame_identity(
        state,
        &mut request,
        daemon_boot_id,
        key_proof,
        operator_proof,
        provenance,
        probe,
        true,
    ))
    .await
    {
        Ok(ctx) => ctx,
        Err((code, reason)) => return failure(request_id, code, reason),
    };
    'owner: {
        let DaemonIpcCall::Query { method, params } = &request.call else { break 'owner };
        let result = match method.as_str() {
            "local.gateway.ownerRequest" if verified_ctx.verified_desktop => {
                Box::pin(super::owner_request::forward(
                    state.nexus_home_path(), daemon_boot_id, params,
                )).await
            }
            "local.gateway.ownerRequest" => None,
            "local.gateway.takeOwnerRequest" | "local.gateway.finishOwnerRequest" => {
                let peer = extract_peer_credentials(provenance, probe);
                if request.caller.as_ref().is_some_and(is_gateway_service)
                    && verified_gateway_forwarder(state.nexus_home_path(), &peer, probe).await
                {
                    peer.pid.and_then(|pid| super::owner_request::exchange(
                        daemon_boot_id, pid, params, method == "local.gateway.finishOwnerRequest",
                    ))
                } else {
                    None
                }
            }
            _ => break 'owner,
        };
        return match result {
            Some(value) => DaemonIpcResponse::success(request_id, value),
            None => failure(request_id, codes::FORBIDDEN, "owner request unavailable"),
        };
    }
    if verified_ctx.recorder_tool_bus {
        let DaemonIpcCall::Query { method, params } = request.call else {
            return failure(request_id, codes::FORBIDDEN, "expected recorder query");
        };
        return match Box::pin(super::consumer_bus::recorder_query(state, &method, params)).await {
            Ok(reply) => DaemonIpcResponse::success(request_id, reply),
            Err(err) => failure(request_id, err.code, err.message),
        };
    }
    if let Some(receipt) = verified_ctx.recorder_receipt.take() {
        let sid = nexus_contracts::SessionId(receipt.session_id.clone().unwrap_or_default());
        let session = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&sid).await;
        if !matches!(session, Ok(Some(row)) if row.agent_id == receipt.agent_id) {
            return failure(request_id, codes::FORBIDDEN, "recorder session owner unavailable");
        }
        return match Box::pin(super::proxy_control::events::ingest_proxy_event_for_verified_plugin(
            state, *receipt,
        )).await {
            Ok(ack) => DaemonIpcResponse::success(request_id, serde_json::to_value(ack).unwrap()),
            Err(error) => store_failure(request_id, error),
        };
    }
    let lease = verified_ctx.lease.take();
    match sending_plugin(state, &request.call, provenance, probe) {
        Ok(None) => {}
        Ok(plugin) => {
            verified_ctx
                .provenance
                .get_or_insert_with(Default::default)
                .plugin = plugin;
        }
        Err(reason) => return failure(request_id, codes::CONFLICT, reason),
    }

    match request.call {
        DaemonIpcCall::Command {
            command_id,
            kind,
            params,
            idempotency_key,
        } => {
            boxed_dispatch(|| handle_command(
                state, lease,
                request_id,
                request.caller,
                provenance,
                verified_ctx,
                command_id,
                kind,
                params,
                idempotency_key,
            ))
            .await
        }
        DaemonIpcCall::Enqueue {
            command_id,
            kind,
            params,
            idempotency_key,
            retry_failed,
        } => {
            boxed_dispatch(|| handle_enqueue(
                state,
                request_id,
                request.caller,
                provenance,
                verified_ctx,
                command_id,
                kind,
                params,
                idempotency_key,
                retry_failed,
            ))
            .await
        }
        DaemonIpcCall::Query { method, params } => {
            // Local-only query handlers may return before the general RPC router.
            if let Some(evidence) = request.caller.as_ref().filter(|c| {
                !session_bindings::is_session_binding_method(&method) && !is_local_operator(c) && c.client_key.is_some() && c.device_authority.is_none()
                    && c.locality == Locality::Local && c.kind == Kind::Agent
            }) {
                let mut current = match resolve_registered_query_caller(state, evidence).await {
                    Ok(caller) => caller,
                    Err(e) => return store_failure(request_id, e),
                };
                if let Err(e) = super::routing::enforce_live_caller_binding(state, &mut current, &method).await {
                    return failure(request_id, e.code, e.message);
                }
            }
            boxed_dispatch(|| handle_query(
                state,
                request_id,
                request.caller,
                verified_ctx.daemon_stamped_system_caller,
                verified_ctx.daemon_resolved_whoami_session,
                provenance,
                probe,
                method,
                params,
                boot_secrets, pending,
            ))
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_enqueue(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    verified_ctx: VerifiedIpcIdentityContext,
    command_id: String,
    kind: String,
    params: Value,
    idempotency_key: Option<String>,
    retry_failed: bool,
) -> DaemonIpcResponse {
    let (row, caller_validated_boot_epoch, caller_device_authority_json) =
        match command_row_for_acceptance(
            state,
            caller,
            provenance,
            verified_ctx,
            command_id,
            kind,
            params,
            idempotency_key,
            Some(&request_id),
        )
        .await
        {
            Ok(row) => row,
            Err(error) => return store_failure(request_id, error),
        };
    let commands = CommandIntents::new(&state.store);
    let durable_command_id = match insert_before_shutdown_fence_with_retry(
        state,
        row,
        caller_validated_boot_epoch.as_deref(),
        caller_device_authority_json.as_deref(),
        retry_failed,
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
    if retry_failed {
        if let Some(session_id) = receipt.session_id.as_deref() {
            state.clear_prompt_retry_hold(&SessionId(session_id.to_string()));
        }
    }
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

fn operator_evidence(op_caller: &Caller) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(op_caller.name.clone()),
        project: op_caller.project.clone(),
        session_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
        runtime_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
        kind: Kind::Human,
        locality: Locality::Local,
        tier: Tier::Admin,
        ..anonymous_caller()
    }
}

/// Enqueue a verified local-operator `harness.prompt` command intent onto the durable
/// `command_worker` queue so headless ACP prompts enter `submit_prompt_for_acceptance`
/// (live streaming) and headed prompts get full queue/delivery tracking.
pub(super) async fn enqueue_local_operator_harness_prompt(
    state: &AppState,
    op_caller: &Caller,
    call_id: &str,
    mut params: Value,
) -> Result<Value, ContractError> {
    let kind = nexus_store::command_kinds::harness::PROMPT.to_string();
    preserve_action_trace_id(&kind, &mut params, Some(call_id));
    nexus_contracts::prompt::validate_expected_session(&params)?;
    nexus_contracts::PromptRequest::validate_supported_options(&params)?;
    super::slash_commands::reject_queued_model_switch(&state.store, &kind, &params).await?;

    let evidence = operator_evidence(op_caller);
    let row = command_row(
        Some(evidence),
        call_id.to_string(),
        kind,
        params,
        Some(call_id.to_string()),
    );
    let durable_command_id =
        insert_before_shutdown_fence_with_retry(state, row, None, None, false).await?;
    state.store.notify_command_intent_inserted();
    let receipt = CommandIntents::new(&state.store)
        .receipt(&durable_command_id)
        .await
        .map_err(|error| error.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("command intent disappeared: {durable_command_id}"),
        })?;
    Ok(json!({
        "commandId": receipt.command_id,
        "status": receipt.status,
        "createdAt": receipt.created_at,
        "revision": receipt.revision,
        "sessionId": receipt.session_id,
        "seq": receipt.seq,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    daemon_stamped_system_caller: bool,
    daemon_resolved_whoami_session: Option<SessionRow>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    method: String,
    params: Value,
    boot_secrets: Option<&DaemonIpcBootSecrets>,
    pending: Option<&mut Option<NewCommandIntent>>,
) -> DaemonIpcResponse {
    if method == "local.send.originProof" {
        let proof = calling_plugin(state, provenance, probe)
            .map(|plugin| state.plugin_manager.worker_pool().origin_proof(&plugin));
        return DaemonIpcResponse::success(request_id, json!({ "originProof": proof }));
    }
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
    if method == "local.operator.session.status" {
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "unlocked": false,
                "operatorLoginEpoch": Value::Null,
                "enforceOperatorLoginProof": false,
                "mode": "pass_through",
            }),
        );
    }
    if method == "local.system.mint" {
        let Some(secrets) = boot_secrets else {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                "daemon boot id unavailable outside daemon IPC listener",
            );
        };
        let peer_creds = extract_peer_credentials(provenance, probe);
        return match super::system_identities::handle_mint(
            state,
            params,
            &peer_creds,
            probe,
            &secrets.daemon_boot_id,
        )
        .await
        {
            Ok(result) => DaemonIpcResponse::success(request_id, result),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method == "local.system.gatewayToken" {
        let Some(secrets) = boot_secrets else {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                "daemon boot secrets unavailable outside daemon IPC listener",
            );
        };
        let Some(ref evidence) = caller else {
            return failure(
                request_id,
                codes::UNAUTHORIZED,
                "local.system.gatewayToken requires an authenticated system caller",
            );
        };
        let (resolved, row) =
            match resolve_registered_query_caller_with_session(state, evidence).await {
                Ok(pair) => pair,
                Err(err) => return store_failure(request_id, err),
            };
        if resolved.tier != Tier::System {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.system.gatewayToken requires a verified system identity caller",
            );
        }
        let Some(agent_id) = resolved.agent_id.as_ref().map(|a| a.0.as_str()) else {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "system identity caller missing durable agentId",
            );
        };
        return match super::system_identities::handle_gateway_token(
            state,
            agent_id,
            &row.session_id.0,
            params,
            &secrets.daemon_boot_id,
            &secrets.operator_secret,
        )
        .await
        {
            Ok(result) => DaemonIpcResponse::success(request_id, result),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method == "local.system.sessionStatus" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.system.sessionStatus requires gateway service or local operator authority",
            );
        }
        return match super::system_identities::handle_session_status(state, params).await {
            Ok(result) => DaemonIpcResponse::success(request_id, result),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method == "local.system.verifyGatewayToken" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.system.verifyGatewayToken requires gateway service or local operator authority",
            );
        }
        let Some(secrets) = boot_secrets else {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                "daemon boot secrets unavailable outside daemon IPC listener",
            );
        };
        return match super::system_identities::handle_verify_gateway_token(
            state,
            params,
            &secrets.daemon_boot_id,
            &secrets.operator_secret,
        )
        .await
        {
            Ok(result) => DaemonIpcResponse::success(request_id, result),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method.starts_with(super::system_identities::METHOD_PREFIX) {
        let is_op = caller.as_ref().is_some_and(is_local_operator);
        let is_priv_agent = match caller.as_ref() {
            Some(c) => is_admin_agent_ipc_caller(state, c).await,
            None => false,
        };
        if method == "local.system.ensure" {
            if !is_op {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires local operator authority"),
                );
            }
        } else if method == "local.system.restore" {
            if !(is_op || is_priv_agent) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires local operator or admin agent authority"),
                );
            }
        } else if matches!(
            method.as_str(),
            "local.system.register" | "local.system.refresh" | "local.system.revoke"
        ) {
            let direct_ok = is_op || (method == "local.system.revoke" && is_priv_agent);
            if !direct_ok {
                let Some(ref evidence) = caller else {
                    return failure(
                        request_id,
                        codes::FORBIDDEN,
                        format!("{method} requires local operator authority"),
                    );
                };
                if !is_delegated_system_ipc_caller(evidence) {
                    return failure(
                        request_id,
                        codes::FORBIDDEN,
                        format!("{method} requires local operator authority"),
                    );
                }
                let (resolved, row) =
                    match resolve_registered_query_caller_with_session(state, evidence).await {
                        Ok(pair) => pair,
                        Err(err) => return store_failure(request_id, err),
                    };
                let Some(parent_agent_id) = resolved.agent_id.as_ref().map(|a| a.0.as_str()) else {
                    return failure(
                        request_id,
                        codes::FORBIDDEN,
                        format!("{method} requires local operator authority"),
                    );
                };
                let project = if evidence.project.trim().is_empty() {
                    state.project.clone()
                } else {
                    evidence.project.clone()
                };
                let boot_id = boot_secrets
                    .map(|s| s.daemon_boot_id.as_str())
                    .unwrap_or_default();
                return match super::system_identities::handle_as_delegated_parent(
                    state,
                    parent_agent_id,
                    &row.session_id.0,
                    &method,
                    params,
                    &project,
                    boot_id,
                )
                .await
                {
                    Ok(result) => DaemonIpcResponse::success(request_id, result),
                    Err(error) => store_failure(request_id, error),
                };
            }
        } else if method == "local.system.list" {
            let allowed = has_ipc_operator_authority(state, caller.as_ref(), is_local_operator)
                .await
                || caller
                    .as_ref()
                    .is_some_and(is_local_program_read_ipc_caller);
            if !allowed {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires local operator authority"),
                );
            }
        } else if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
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
        return boxed_dispatch(|| session_bindings::handle_query(state, request_id, caller, &method, params)).await;
    }
    if account_bindings::is_account_binding_method(&method) {
        return account_bindings::handle_query(state, request_id, caller, &method, params, false).await;
    }
    if crate::daemon::accounts_bridge::is_accounts_query_method(&method) {
        if let Err((code, msg)) = Box::pin(check_strict_local_operator_provenance(
            state,
            caller.as_ref(),
            provenance,
            probe,
            &method,
        ))
        .await
        {
            return failure(request_id, code, msg);
        }
        return Box::pin(crate::daemon::accounts_bridge::handle_query(
            state, request_id, caller, &method, params,
        ))
        .await;
    }
    if plugin_db::is_plugin_db_method(&method) {
        return plugin_db::handle_query(state, request_id, caller, &method, params).await;
    }
    if method == "proxy.event"
        && plugin_control::authenticated_plugin_has_capability(
            state,
            &params,
            caller.as_ref(),
            "proxy.routing",
        )
    {
        let mut clean_params = params;
        if let Some(obj) = clean_params.as_object_mut() {
            obj.remove("pluginToken");
        }
        let event: crate::daemon::proxy_control::events::ProxyDeliveryEvent =
            match serde_json::from_value(clean_params) {
                Ok(ev) => ev,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid proxy.event params: {error}"),
                    );
                }
            };
        return match crate::daemon::proxy_control::events::ingest_proxy_event_for_verified_plugin(
            state, event,
        )
        .await
        {
            Ok(ack) => DaemonIpcResponse::success(request_id, serde_json::to_value(ack).unwrap()),
            Err(error) => store_failure(request_id, error),
        };
    }
    if method == "proxy.raw_stream.ingest"
        && plugin_control::authenticated_plugin_has_capability(
            state,
            &params,
            caller.as_ref(),
            "proxy.routing",
        )
    {
        let mut clean_params = params;
        if let Some(obj) = clean_params.as_object_mut() {
            obj.remove("pluginToken");
        }
        let record: crate::daemon::proxy_control::raw_stream::RawStreamRecord =
            match serde_json::from_value(clean_params) {
                Ok(rec) => rec,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid proxy.raw_stream.ingest params: {error}"),
                    );
                }
            };
        let published =
            crate::daemon::proxy_control::raw_stream::handle_ingest_rpc_for_verified_plugin(
                state, record,
            )
            .await;
        return DaemonIpcResponse::success(request_id, serde_json::to_value(published).unwrap());
    }
    if lens_store::is_lens_store_method(&method) {
        return lens_store::handle_query(state, request_id, caller, &method, params).await;
    }
    if plugin_control::is_plugin_control_method(&method) {
        let response = plugin_control::handle_query(state, request_id, caller, &method, params).await;
        #[cfg(windows)]
        if matches!(method.as_str(), "plugin.db.capability_token" | "plugin.retry")
            && response.error.as_ref().is_some_and(|e| e.code == codes::FORBIDDEN)
        {
            note_gateway_refusal(state, provenance, probe);
        }
        return response;
    }
    if plugin_mcp::is_plugin_mcp_method(&method) {
        return plugin_mcp::handle_query(state, request_id, caller, &method, params).await;
    }
    if local_bridge::is_local_bridge_method(&method) {
        return local_bridge::handle_query(state, request_id, caller, &method, params).await;
    }
    if method == "local.auth.identity_audit" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.auth.identity_audit requires local operator or gateway service authority",
            );
        }
        let limit = params
            .get("limit")
            .and_then(|v| v.as_u64())
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(100);
        let policy = *state
            .process_identity_policy
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let snapshot = state.process_identity_auditor.snapshot(limit);
        let pending_signatures = nexus_store::repos::SessionMints::new(&state.store)
            .count_pending_signatures()
            .await
            .unwrap_or(0);
        let registered_services =
            super::system_identities::list_service_health_entries(&state.store)
                .await
                .unwrap_or_default();
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "policy": policy,
                "envOverrides": super::process_identity::ProcessIdentityPolicy::env_overrides(),
                "activeSessionKeys": state.session_key_proofs.active_key_count(),
                "trackedRootProcesses": state.session_key_proofs.tracked_root_count(),
                "signingKeyStorage": state.session_mints.signing_key_storage_status(),
                "ownerKeyState": state.session_mints.owner_key_state(),
                "pendingSignatures": pending_signatures,
                "retainedSeedFiles": state.session_mints.retained_seed_file_count(),
                "registeredServices": registered_services,
                "counts": snapshot.counts,
                "events": snapshot.events,
            }),
        );
    }
    if method == "local.mint.force_head" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_owner)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.mint.force_head requires Lens local operator click authority (agents, scripts, CLI, and gateway service are forbidden)",
            );
        }
        return handle_local_mint_force_head(state, request_id, &params).await;
    }
    if method.starts_with("local.mint.") {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                format!("{method} requires local operator or gateway service authority"),
            );
        }
        return handle_local_mint_query(state, request_id, &method, &params).await;
    }
    if method == "local.auth.identity_policy.get" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.auth.identity_policy.get requires local operator or gateway service authority",
            );
        }
        let policy = *state
            .process_identity_policy
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let report = super::process_identity::ProcessIdentityPolicy::load_persisted(
            state.nexus_home_path(),
        );
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "policy": policy,
                "disabledGates": policy.disabled_gates(),
                "legacyPolicyIgnored": report.legacy_policy_ignored,
                "legacyDisabledGates": report.legacy_disabled_gates,
                "unreadablePolicy": report.unreadable_policy,
                "envOverrides": super::process_identity::ProcessIdentityPolicy::env_overrides(),
            }),
        );
    }
    if method == "local.auth.identity_policy.set" {
        if !caller
            .as_ref()
            .is_some_and(is_local_operator_or_gateway_service)
        {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "local.auth.identity_policy.set requires local operator or gateway service authority",
            );
        }
        let patch: super::process_identity::ProcessIdentityPolicyPatch =
            match serde_json::from_value(params) {
                Ok(p) => p,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid identity policy patch: {error}"),
                    );
                }
            };
        if patch.is_empty() {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "identity policy patch must specify at least one enforcement switch",
            );
        }
        let current = *state
            .process_identity_policy
            .read()
            .unwrap_or_else(|e| e.into_inner());
        // Rules: approvals (enabling enforcement switches) are Lens clicks only (via the
        // verified local Gateway forwarder). Disabling switches (emergency off-switch) remains
        // available to the local operator so lockout is impossible.
        let is_os_peer = matches!(
            provenance,
            PeerProvenance::UnixSocket { .. }
                | PeerProvenance::WindowsNamedPipe { .. }
                | PeerProvenance::Missing
        );
        if is_os_peer && patch.enables_any(&current) {
            let peer = extract_peer_credentials(provenance, probe);
            let is_gateway = verified_gateway_forwarder(state.nexus_home_path(), &peer, probe).await;
            if !is_gateway {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "enabling enforcement switches requires Lens approval via Gateway; direct CLI callers may only inspect or disable switches",
                );
            }
        }
        let persisted_before = super::process_identity::ProcessIdentityPolicy::load_persisted(
            state.nexus_home_path(),
        )
        .persisted;
        let updated_persisted = patch.apply(persisted_before);
        if let Err(error) = updated_persisted.save_atomic(state.nexus_home_path()) {
            return failure(
                request_id,
                codes::INTERNAL_ERROR,
                format!("failed to persist process identity policy: {error}"),
            );
        }
        let env_overrides = super::process_identity::ProcessIdentityPolicy::env_overrides();
        let updated = env_overrides.apply(updated_persisted);
        {
            let mut guard = state
                .process_identity_policy
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = updated;
        }
        tracing::warn!(
            target: "nexus::auth",
            enforce_process_ancestry = updated.enforce_process_ancestry,
            enforce_session_key_proof = updated.enforce_session_key_proof,
            enforce_operator_tty = updated.enforce_operator_tty,
            enforce_provenance_kind = updated.enforce_provenance_kind,
            enforce_script_identity = updated.enforce_script_identity,
            enforce_script_envelope = updated.enforce_script_envelope,
            enforce_session_mint = updated.enforce_session_mint,
            enforce_session_succession = updated.enforce_session_succession,
            enforce_fork_isolation = updated.enforce_fork_isolation,
            enforce_workspace_cwd = updated.enforce_workspace_cwd,
            disabled_gates = ?updated.disabled_gates(),
            "auth.identity.policy_changed"
        );
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "policy": updated,
                "previous": current,
                "persisted": true,
                "disabledGates": updated.disabled_gates(),
                "envOverrides": env_overrides,
            }),
        );
    }
    if method == "agents.roster"
        && caller
            .as_ref()
            .is_some_and(is_verified_tray_service_ipc_caller)
    {
        return match crate::daemon::session_views::handle_agents_roster_for_verified_tray(
            state,
            (!params.is_null()).then_some(&params),
        )
        .await
        {
            Ok(val) => DaemonIpcResponse::success(request_id, val),
            Err(err) => DaemonIpcResponse::failure(request_id, err),
        };
    }
    if method == "local.daemon.shutdown" {
        let is_operator = caller.as_ref().is_some_and(is_local_operator);
        let is_tray = caller
            .as_ref()
            .is_some_and(is_verified_tray_service_ipc_caller);
        if !is_operator && !is_tray {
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
            #[serde(default)]
            user_initiated: bool,
        }
        let Ok(request) = serde_json::from_value::<ShutdownRequest>(params) else {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                "daemon shutdown requires exact processId",
            );
        };
        if is_tray && !request.user_initiated {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "tray shutdown requires explicit user action",
            );
        }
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
    if method == "live.turn_recorded" {
        return handle_live_turn_recorded(state, request_id, caller, params).await;
    }
    if method == "session.turn_saved" {
        return handle_session_turn_saved(state, request_id, caller, provenance, probe, params)
            .await;
    }
    if method == "local.operator.proof.register" {
        return live_command::handle_register_operator_key(
            state,
            request_id,
            caller,
            provenance,
            probe,
            params,
            boot_secrets,
        )
        .await;
    }
    if method == "local.operator.proof.verify" {
        return live_command::handle_verify_operator_proof(state, request_id, params, boot_secrets, caller.as_ref(), probe)
            .await;
    }
    if method == "live.command" {
        return boxed_dispatch(|| live_command::handle_live_command(
            state,
            request_id,
            caller,
            provenance,
            probe,
            params,
            boot_secrets, pending,
        ))
        .await;
    }
    if method == "live.command.status" {
        return live_command::handle_live_command_status(
            state,
            request_id,
            caller,
            provenance,
            probe,
            params,
            boot_secrets,
        )
        .await;
    }
    if method == "questions.pending" {
        return live_command::handle_pending_questions(state, request_id, caller, params).await;
    }
    if method == "permissions.autoApprove.get" {
        if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "permissions.autoApprove.get requires local operator authority",
            );
        }
        let op_caller = live_command::operator_caller(state, caller.as_ref());
        return match super::local_gaps::handle_auto_approve_get(state, &op_caller, &params).await {
            Ok(val) => DaemonIpcResponse::success(request_id, val),
            Err(err) => failure(request_id, err.code, err.message),
        };
    }
    if method == "agent.activity" {
        if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "agent.activity requires local operator authority",
            );
        }
        return match super::local_gaps::handle_agent_activity(state, &params).await {
            Ok(val) => DaemonIpcResponse::success(request_id, val),
            Err(err) => failure(request_id, err.code, err.message),
        };
    }
    if method == "notification.feed" {
        if !has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "notification.feed requires local operator authority",
            );
        }
        let op_caller = live_command::operator_caller(state, caller.as_ref());
        return match super::local_gaps::handle_notification_feed(state, &op_caller, &params).await {
            Ok(val) => DaemonIpcResponse::success(request_id, val),
            Err(err) => failure(request_id, err.code, err.message),
        };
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
        return handle_local_runtime_subagents_recent_query(state, request_id, caller, params)
            .await;
    }
    if method == "local.daemon.storeStatus" {
        return handle_local_daemon_status_query(state, request_id, caller).await;
    }
    if method == "local.daemon.gatewayStatus" {
        let snapshot = state
            .gateway_supervisor_status
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        return DaemonIpcResponse::success(request_id, serde_json::json!(snapshot));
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
    if method == "whoami" {
        if let Some(row) = daemon_resolved_whoami_session {
            let locality = match row.entity_kind() {
                Ok((locality, _)) => locality,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let access = match row.access() {
                Ok(access) => access,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let resolved_caller = Caller {
                agent_id: row.agent_id.clone().map(AgentId),
                session: row.session_id.clone(),
                name: row.name.clone().unwrap_or_else(|| row.session_id.0.clone()),
                project: row.project.clone(),
                tier: Tier::from_stored(row.tier.as_str()),
                locality,
                access,
                principal_id: None,
            };
            return match state.identity.whoami(&resolved_caller).await {
                Ok(mut who) => {
                    who.tier = resolved_caller.tier;
                    DaemonIpcResponse::success(
                        request_id,
                        serde_json::to_value(who).unwrap_or(Value::Null),
                    )
                }
                Err(error) => store_failure(request_id, error),
            };
        }
    }
    if method == "whoami" && daemon_stamped_system_caller {
        if let Some(caller) = caller {
            return DaemonIpcResponse::success(
                request_id,
                serde_json::to_value(Whoami {
                    agent_id: caller.agent_id.map(AgentId),
                    name: caller.name,
                    session_id: SessionId(
                        caller
                            .session_id
                            .unwrap_or_else(|| "sys:unknown".to_string()),
                    ),
                    role: Some("system".to_string()),
                    tier: Tier::System,
                    project: caller.project,
                    presence: Presence::Online,
                })
                .unwrap_or(Value::Null),
            );
        }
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
        let mut val = serde_json::to_value(Whoami {
            agent_id: None,
            name,
            session_id,
            role: None,
            tier: Tier::Admin,
            project: caller.project,
            presence: Presence::Online,
        })
        .unwrap_or(Value::Null);
        if let Some(obj) = val.as_object_mut() {
            if let Ok(node_id) = nexus_common::derive_node_id() {
                obj.insert("nodeId".to_string(), Value::String(node_id));
            }
        }
        return DaemonIpcResponse::success(request_id, val);
    }
    let peer_kind = caller
        .as_ref()
        .filter(|c| method == "bus.send" && is_gateway_delegated_peer_principal(&method, c))
        .map(|c| c.kind);
    let (caller, registered) = match caller {
        None => (None, None),
        Some(evidence) if daemon_stamped_system_caller => (
            Some(Caller {
                agent_id: evidence.agent_id.map(AgentId),
                session: SessionId(
                    evidence
                        .session_id
                        .unwrap_or_else(|| "sys:unknown".to_string()),
                ),
                name: evidence.name.unwrap_or_else(|| "system".to_string()),
                project: evidence.project,
                tier: Tier::System,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            }),
            None,
        ),
        Some(caller) if is_local_operator(&caller) => (
            Some(live_command::operator_caller(state, Some(&caller))),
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
    let route = boxed_dispatch(|| crate::daemon::routing::route_request_with_sender_kind(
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
    ));
    let response = REGISTERED_QUERY_CREDENTIAL
        .scope(registered, route)
        .await;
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
    let mut transition_resync_required = false;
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
        let transition = publisher.set_projection_delivery_mode(mode);
        transition_resync_required = transition.resync_required;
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
            "resyncRequired": stats.resync_required || transition_resync_required,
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

pub(super) async fn handle_local_agent_memory_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !caller.as_ref().is_some_and(is_local_operator) {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "agent memory settings require local human operator authority",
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
    } else if let Some(local) = caller.as_ref().filter(|c| {
        c.locality == Locality::Local && is_local_operator(c)
    }) {
        // A signed desktop has no separate requester. Use the same verified
        // identity and workspace as chat.prompt, never a project from params.
        let operator = live_command::operator_caller(state, Some(local));
        request.project.as_deref()
            .is_none_or(|project| project == operator.project)
            .then(|| operator_evidence(&operator))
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
        Ok(outcome) => {
            if let Some(session_id) = capability
                .as_ref()
                .map(|c| c.session_id.0.as_str())
                .or_else(|| {
                    request
                        .request
                        .expected_session_id
                        .as_ref()
                        .map(|s| s.0.as_str())
                })
            {
                let agent_id =
                    request
                        .request
                        .agent_id
                        .as_ref()
                        .map(|a| a.0.clone())
                        .or(Sessions::new(&state.store)
                            .find_by_session_id(&SessionId(session_id.to_string()))
                            .await
                            .ok()
                            .flatten()
                            .and_then(|row| row.agent_id));
                state.core_events.publish_queue_state(
                    agent_id,
                    session_id,
                    outcome.body.clone(),
                    request.now,
                );
            }
            DaemonIpcResponse::success(
                request_id,
                json!({ "status": outcome.status, "body": outcome.body }),
            )
        }
        Err(error) => session_queue_failure(request_id, error),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LiveTurnRecordedRequest {
    session_id: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    helper_id: Option<String>,
    #[serde(default)]
    step: Option<u64>,
    #[serde(default)]
    step_id: Option<String>,
    #[serde(default)]
    turn_id: Option<String>,
    #[serde(default)]
    client_message_id: Option<String>,
    /// Fail closed: only an explicit `complete: true` receipt with exact `turnId` may clear WAL.
    #[serde(default)]
    complete: bool,
    #[serde(default)]
    expected_pieces: Option<u64>,
    #[serde(default)]
    recorded_pieces: Option<u64>,
    #[serde(default)]
    missing_pieces: Vec<u64>,
    #[serde(default)]
    dropped: bool,
    #[serde(default)]
    reason: Option<String>,
}

async fn handle_live_turn_recorded(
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
            codes::FORBIDDEN,
            "live.turn_recorded requires local operator or gateway service authority",
        );
    }
    let req: LiveTurnRecordedRequest = match serde_json::from_value(params) {
        Ok(req) => req,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid live.turn_recorded params: {error}"),
            );
        }
    };
    let agent_id = match req.agent_id {
        Some(aid) => Some(aid),
        None => Sessions::new(&state.store)
            .find_by_session_id(&SessionId(req.session_id.clone()))
            .await
            .ok()
            .flatten()
            .and_then(|row| row.agent_id),
    };
    let complete_from_wire = req.complete
        && req.expected_pieces.is_some_and(|n| n >= 1)
        && !req.dropped
        && req.missing_pieces.is_empty();
    state.core_events.publish_turn_recorded_receipt(
        crate::daemon::core_events::TurnRecordedReceipt {
            agent_id,
            session_id: req.session_id,
            helper_id: req.helper_id,
            step: req.step,
            step_id: req.step_id,
            turn_id: req.turn_id,
            client_message_id: req.client_message_id,
            complete: complete_from_wire,
            expected_pieces: req.expected_pieces,
            recorded_pieces: req.recorded_pieces,
            missing_pieces: req.missing_pieces,
            dropped: req.dropped,
            reason: req.reason.unwrap_or_default(),
            occurred_at: now(),
        },
    );
    DaemonIpcResponse::success(request_id, json!({ "recorded": true }))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionTurnSavedRequest {
    session_id: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    helper_id: Option<String>,
    #[serde(default)]
    turn_id: Option<String>,
    #[serde(default)]
    step: Option<u64>,
    #[serde(default)]
    step_id: Option<String>,
    #[serde(default)]
    client_message_id: Option<String>,
}

async fn handle_session_turn_saved(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    params: Value,
) -> DaemonIpcResponse {
    if let Some(plugin) = calling_plugin(state, provenance, probe) {
        let is_live_bridge = state
            .plugin_manager
            .bindings_for(crate::cli::plugin_registry::ExtensionPointKind::LiveStream)
            .iter()
            .any(|b| b.plugin_id == plugin);
        if !is_live_bridge {
            return failure(
                request_id,
                codes::FORBIDDEN,
                format!("plugin_forbidden: plugin '{plugin}' cannot invoke session.turn_saved"),
            );
        }
    }
    if !caller
        .as_ref()
        .is_some_and(is_local_operator_or_gateway_service)
    {
        return failure(
            request_id,
            codes::FORBIDDEN,
            "session.turn_saved requires local operator, gateway service, or live.stream bridge authority",
        );
    }
    let peer_creds = extract_peer_credentials(provenance, probe);
    if let Some(peer_pid) = peer_creds.pid {
        if let Err(reason) = live_command::require_unmanaged(state, peer_pid, probe, "session.turn_saved").await {
            return failure(request_id, codes::FORBIDDEN, reason);
        }
    }
    let req: SessionTurnSavedRequest = match serde_json::from_value(params) {
        Ok(req) => req,
        Err(error) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid session.turn_saved params: {error}"),
            );
        }
    };
    let session_id = req.session_id.trim().to_string();
    if session_id.is_empty() {
        return failure(
            request_id,
            codes::INVALID_PARAMS,
            "session.turn_saved requires non-empty sessionId",
        );
    }
    let authoritative_agent_id =
        super::session_views::resolve_agent_id_for_session(&state.store, &session_id).await;
    if let Some(req_aid) = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if authoritative_agent_id.as_deref() != Some(req_aid) {
            return failure(
                request_id,
                codes::FORBIDDEN,
                "session.turn_saved agentId does not match authoritative session owner",
            );
        }
    }
    let agent_id = authoritative_agent_id;
    let helper_id = req
        .helper_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let query = crate::daemon::pact_history::TurnSavedQuery {
        helper_id: helper_id.clone(),
        turn_id: req.turn_id,
        step: req.step,
        step_id: req.step_id,
        client_message_id: req.client_message_id,
    };
    if state.store.has_split_authority() {
        if let Some(turn) = query.turn_id.as_deref() {
            match crate::daemon::chat_history::receipt(
                &state.store,
                &session_id,
                helper_id.as_deref().unwrap_or(""),
                turn,
            )
            .await
            {
                Ok(Some(mut result)) => {
                    result["agentId"] = json!(agent_id);
                    result["step"] = json!(query.step);
                    return DaemonIpcResponse::success(request_id, result);
                }
                Ok(None) => (),
                Err(e) => return DaemonIpcResponse::failure(request_id, e),
            }
        }
    }
    let Some(resolved_agent_id) = agent_id else {
        let missing_turn_id = query
            .turn_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none();
        return DaemonIpcResponse::success(
            request_id,
            json!({
                "status": if missing_turn_id { "unknown" } else { "not_found" },
                "saved": false,
                "source": "none",
                "reason": if missing_turn_id { "missing_turn_id" } else { "no_recording" },
                "sessionId": session_id,
                "agentId": Value::Null,
                "helperId": helper_id,
                "turnId": query.turn_id,
                "expectedPieces": Value::Null,
                "recordedPieces": Value::Null,
                "missingPieces": [],
                "step": query.step,
                "contiguousFinishedStep": Value::Null,
                "finalizedAt": Value::Null,
            }),
        );
    };

    let result = match crate::daemon::pact_history::check_pact_turn_saved_with_active(
        std::path::Path::new(state.nexus_home()),
        state.active_pact_read_binding(),
        state.active_pact_hooks_root(),
        &resolved_agent_id,
        &session_id,
        &query,
    )
    .await {
        Ok(result) => result,
        Err(error) => return failure(request_id, error.code, error.message),
    };

    DaemonIpcResponse::success(
        request_id,
        json!({
            "status": result.status,
            "saved": result.saved,
            "source": result.source,
            "reason": result.reason,
            "sessionId": session_id,
            "agentId": resolved_agent_id,
            "helperId": helper_id,
            "turnId": result.turn_id,
            "expectedPieces": result.expected_pieces,
            "recordedPieces": result.recorded_pieces,
            "missingPieces": result.missing_pieces,
            "step": result.step,
            "contiguousFinishedStep": result.contiguous_finished_step,
            "finalizedAt": result.finalized_at,
        }),
    )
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
    if !caller
        .as_ref()
        .is_some_and(|c| is_local_operator_or_gateway_service(c) || is_local_maintenance(c))
    {
        return failure(
            request_id,
            codes::UNAUTHORIZED,
            "daemon status query requires local human operator authority",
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
                    | Some("quota_exhausted")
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
    let legacy_history_import_warning =
        nexus_store::repos::thread_import::read_legacy_history_import_warning(&state.store).await;
    let pact_recorder = Some(state.daemon_pact_recorder_status());
    let node_id = nexus_common::derive_node_id().ok();
    let snapshot = DaemonStoreStatusSnapshot {
        pending_shutdown_turns: state.agent.shutdown_drain_turn_sessions().len(),
        owner_notice: state.session_mints.owner_notice(),
        owner_locked: state.session_mints.is_owner_key_locked(),
        node_id,
        lane_depths,
        wedged_intents,
        dead_letter_count: dead_letters.count,
        dead_letter_oldest_created_at: dead_letters.oldest_created_at,
        transport_pairs,
        startup_revive,
        memory,
        unlinked_agents,
        legacy_history_import_warning,
        pact_recorder,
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
    let (mut caller, session) =
        resolve_registered_query(&state.store, state.identity.as_ref(), evidence).await?;
    if caller.tier == Tier::System {
        if let Some(agent_id) = caller.agent_id.as_ref().map(|a| a.0.as_str()) {
            if !super::system_identities::system_identity_session_is_active(
                &state.store,
                agent_id,
                &session.session_id.0,
            )
            .await
            {
                return Err(unauthorized(
                    "system identity session has been revoked or retired",
                ));
            }
            if evidence.access.as_deref()
                == Some(super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS)
                && super::system_identities::active_delegation_scope_for_agent(
                    state,
                    agent_id,
                    Some(&session.session_id.0),
                )
                .await
                .as_deref()
                    == Some(super::system_identities::DELEGATION_SCOPE_FULL_OPERATOR)
            {
                caller.access =
                    Some(super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS.to_string());
            } else if evidence.access.as_deref()
                == Some(super::system_identities::DELEGATED_LOCAL_PROGRAM_READ_ACCESS)
                && super::system_identities::is_active_manual_local_program(
                    state,
                    agent_id,
                    Some(&session.session_id.0),
                )
                .await
            {
                caller.access =
                    Some(super::system_identities::DELEGATED_LOCAL_PROGRAM_READ_ACCESS.to_string());
            } else {
                caller.access = None;
            }
        }
    }
    Ok((caller, session))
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
                Kind::System | Kind::App | Kind::Notification => "system",
                Kind::Agent => {
                    if resolved.tier == Tier::System {
                        "system"
                    } else {
                        "agent"
                    }
                }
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

async fn restore_session_for_client_key_from_identity(
    store: &nexus_store::Store,
    client_key: &str,
) -> Result<Option<SessionRow>, ContractError> {
    if !store.has_split_authority() {
        return Ok(None);
    }
    let identity_sessions = nexus_store::repos::IdentitySessions::new(store);
    let Some(descriptor) = identity_sessions
        .find_by_client_key(client_key)
        .await
        .map_err(|error| error.to_contract_error())?
    else {
        return Ok(None);
    };
    let all_for_agent = identity_sessions
        .list()
        .await
        .map_err(|error| error.to_contract_error())?
        .into_iter()
        .find(|row| row.agent_id == descriptor.agent_id);
    if all_for_agent
        .as_ref()
        .is_some_and(|newest| newest.runtime_id != descriptor.runtime_id)
    {
        return Ok(None);
    }
    let Some(agent) = Agents::new(store)
        .find_by_id(&descriptor.agent_id)
        .await
        .map_err(|error| error.to_contract_error())?
    else {
        return Ok(None);
    };
    if agent.disabled_at.is_some() {
        return Ok(None);
    }
    let Some(transport) =
        AppState::transport_for_identity_session(&descriptor.mode, &descriptor.harness)
    else {
        return Ok(None);
    };
    let sessions = Sessions::new(store);
    let session_id = SessionId(descriptor.runtime_id.clone());
    // Insert with `agent_id` bound atomically in one statement so concurrent lookups and
    // cancellation can never observe or strand an unbound row.
    if let Err(err) = sessions
        .create_bound_agent_session(
            nexus_store::repos::NewSession {
                session_id: session_id.clone(),
                name: agent.name.clone(),
                agent: Some(descriptor.harness.clone()),
                kind: "agent".to_string(),
                role: agent.role.clone(),
                tier: agent.tier.clone(),
                harness_session_id: descriptor.native_resume_key.clone(),
                client_key: Some(client_key.to_string()),
                cwd: descriptor.cwd.clone(),
                project: descriptor.project.clone(),
                transport,
            },
            &descriptor.agent_id,
        )
        .await
    {
        if let Ok(Some(existing)) = sessions.find_by_client_key_any_project(client_key).await {
            if existing.agent_id.as_deref() == Some(descriptor.agent_id.as_str()) {
                return Ok(Some(existing));
            }
        }
        return Err(err.to_contract_error());
    }
    let restored = sessions
        .find_by_client_key_any_project(client_key)
        .await
        .map_err(|error| error.to_contract_error())?
        .ok_or_else(|| unauthorized("daemon IPC caller client key is not registered"))?;
    tracing::warn!(
        target: "nexus::ipc",
        event = "daemon.sessions.self_healed_from_identity",
        session_id = %session_id,
        agent_id = %descriptor.agent_id,
        "restored missing session row from identity_sessions capsule on authenticated IPC call"
    );
    Ok(Some(restored))
}

pub(super) async fn resolve_registered_client_key(
    store: &nexus_store::Store,
    identity: &dyn nexus_contracts::IdentityPort,
    client_key: &str,
    principal_id: Option<String>,
) -> Result<(Caller, SessionRow), ContractError> {
    let session = match Sessions::new(store)
        .find_by_client_key_any_project(client_key)
        .await
        .map_err(|error| error.to_contract_error())?
    {
        Some(row) => row,
        None => restore_session_for_client_key_from_identity(store, client_key)
            .await?
            .ok_or_else(|| unauthorized("daemon IPC caller client key is not registered"))?,
    };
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
                    return Err(unauthorized("daemon IPC caller agent identity is archived"));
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
            Some(name) => match identity.resolve(&session.project, name).await {
                Ok(resolved) => resolved,
                // An unbound app/system session (agent_id IS NULL) must not lock itself out when
                // auto-registration creates a matching `agents` row with the same unit/script name
                // without back-filling `sessions.agent_id`.
                Err(err)
                    if !session.is_agent()
                        && err.code == codes::NOT_FOUND
                        && err.message.contains("has no runtime session") =>
                {
                    Caller {
                        agent_id: None,
                        session: session.session_id.clone(),
                        name: name.to_string(),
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
                Err(err) => return Err(err),
            },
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

pub(crate) fn is_local_operator(caller: &DaemonIpcCaller) -> bool {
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

/// True when `caller` carries server-stamped `system:full_operator` delegation (verified in
/// `verify_request_process_identity` after stripping any wire-supplied `system:*` access value).
pub(super) fn is_delegated_system_ipc_caller(caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && caller.locality == Locality::Local
        && caller.tier == Tier::System
        && caller.agent_id.is_some()
        && caller.access.as_deref()
            == Some(super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS)
}

/// True when `caller` carries a server-stamped marker for an active manually registered local
/// program (`system:full_operator` or `system:local_program_read`). Used strictly for read-only
/// list endpoints (`local.system.list`).
pub(super) fn is_local_program_read_ipc_caller(caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && caller.locality == Locality::Local
        && caller.tier == Tier::System
        && caller.agent_id.is_some()
        && matches!(
            caller.access.as_deref(),
            Some(
                super::system_identities::DELEGATED_FULL_OPERATOR_ACCESS
                    | super::system_identities::DELEGATED_LOCAL_PROGRAM_READ_ACCESS
            )
        )
}

/// Session id of the native tray service principal on daemon IPC.
pub const TRAY_SERVICE_SESSION_ID: &str = "nexus-tray-service";

/// Server-stamped access marker applied exclusively after verifying the sibling `nexus-tray`
/// binary via OS peer credentials. Never accepted from wire input (stripped under `system:*`).
pub const TRAY_SERVICE_ACCESS: &str = "system:tray_service";

/// Exact `live.subscribe` event kinds allowed for the native tray service.
pub const TRAY_SERVICE_LIVE_EVENTS: &[&str] =
    &["live.agent_status", "live.question", "live.settled"];

/// Caller identity presented by `nexus-tray` (never `Kind::Human`, never `Tier::Admin`).
pub fn tray_service_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("nexus-tray".into()),
        project: "default".into(),
        session_id: Some(TRAY_SERVICE_SESSION_ID.into()),
        runtime_id: Some(TRAY_SERVICE_SESSION_ID.into()),
        agent_id: None,
        client_key: None,
        kind: Kind::System,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::System,
        device_authority: None,
    }
}

/// Read the daemon PID recorded in `<nexus_home>/daemon.pid`.
pub fn read_daemon_pid(nexus_home: &Path) -> Option<u32> {
    let raw = std::fs::read_to_string(nexus_home.join("daemon.pid")).ok()?;
    raw.trim().parse::<u32>().ok().filter(|&pid| pid > 0)
}

pub(crate) fn is_tray_service_caller(caller: &DaemonIpcCaller) -> bool {
    caller.kind == Kind::System
        && caller.tier == Tier::System
        && caller.locality == Locality::Local
        && caller.device_authority.is_none()
        && caller.client_key.is_none()
        && caller.agent_id.is_none()
        && caller.session_id.as_deref() == Some(TRAY_SERVICE_SESSION_ID)
        && caller
            .runtime_id
            .as_deref()
            .is_none_or(|runtime| runtime == TRAY_SERVICE_SESSION_ID)
}

pub(crate) fn is_verified_tray_service_ipc_caller(caller: &DaemonIpcCaller) -> bool {
    is_tray_service_caller(caller) && caller.access.as_deref() == Some(TRAY_SERVICE_ACCESS)
}

fn expected_sibling_tray_exe() -> Option<PathBuf> {
    let current = std::env::current_exe().ok()?;
    let bin_name = if cfg!(windows) {
        "nexus-tray.exe"
    } else {
        "nexus-tray"
    };
    Some(current.parent()?.join(bin_name))
}

pub(crate) fn verify_tray_service_peer(
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    expected_tray_exe: Option<&Path>,
) -> Result<(), String> {
    let peer_pid = match provenance {
        PeerProvenance::UnixSocket { pid: Some(pid), .. }
        | PeerProvenance::WindowsNamedPipe { pid: Some(pid), .. } => *pid,
        _ => return Err("tray service requires OS peer credentials".into()),
    };
    let Some(expected) = expected_tray_exe else {
        return Err("installed nexus-tray binary path unavailable".into());
    };
    let expected_canon = std::fs::canonicalize(expected)
        .map_err(|_| "installed nexus-tray binary is missing".to_string())?;
    let peer_exe = probe
        .process_exe(peer_pid)
        .ok_or_else(|| "tray service peer executable could not be verified".to_string())?;
    if peer_exe.to_string_lossy().ends_with(" (deleted)") {
        return Err("tray service peer executable has been replaced or deleted".into());
    }
    let peer_canon = std::fs::canonicalize(&peer_exe)
        .map_err(|_| "tray service peer executable could not be canonicalized".to_string())?;
    if peer_canon != expected_canon {
        return Err("tray service caller executable does not match installed nexus-tray".into());
    }
    Ok(())
}

/// T-1234: session id of the Gateway's own service principal on daemon IPC.
pub const GATEWAY_SERVICE_SESSION_ID: &str = "gateway-service";

/// T-1234: generic RPCs the Gateway service principal may call. Everything else is refused: the
/// service is never the operator and never acts for a human.
const GATEWAY_SERVICE_RPC_METHODS: &[&str] = &[
    "bus.publishStatus",
    "hook.metadata.merge",
    "owner.profile.sharedEmail",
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
        Some(caller) => {
            operator_check(caller)
                || is_delegated_system_ipc_caller(caller)
                || is_admin_agent_ipc_caller(state, caller).await
        }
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
    let subagents =
        state
            .subagents
            .recent_snapshot(agent_id.as_deref(), runtime_id.as_deref(), limit);
    DaemonIpcResponse::success(request_id, json!({ "subagents": subagents }))
}

#[allow(clippy::too_many_arguments)]
async fn handle_command(
    state: &AppState,
    lease: Option<super::routing::IdentityLease>,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    verified_ctx: VerifiedIpcIdentityContext,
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
            verified_ctx,
            command_id.clone(),
            kind.clone(),
            params,
            idempotency_key,
            Some(&request_id),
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

    drop(lease); // The worker rechecks the current identity under its own lease.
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
    insert_before_shutdown_fence_with_retry(
        state,
        row,
        caller_validated_boot_epoch,
        caller_device_authority_json,
        false,
    )
    .await
}

async fn insert_before_shutdown_fence_with_retry(
    state: &AppState,
    row: NewCommandIntent,
    caller_validated_boot_epoch: Option<&str>,
    caller_device_authority_json: Option<&str>,
    retry_failed: bool,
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
        (nexus_store::command_kinds::harness::PROMPT, boot_epoch) => {
            commands
                .insert_pending_or_resume_bounded_session_prompt_with_retry(
                    row,
                    MAX_PENDING_SESSION_PROMPTS,
                    boot_epoch,
                    retry_failed,
                )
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

#[allow(clippy::too_many_arguments)]
async fn command_row_for_acceptance(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    provenance: &PeerProvenance,
    verified_ctx: VerifiedIpcIdentityContext,
    command_id: String,
    kind: String,
    mut params: Value,
    idempotency_key: Option<String>,
    request_id: Option<&str>,
) -> Result<(NewCommandIntent, Option<String>, Option<String>), ContractError> {
    preserve_action_trace_id(&kind, &mut params, request_id);
    if let Some(ref verified_prov) = verified_ctx.provenance {
        if matches!(
            kind.as_str(),
            nexus_store::command_kinds::message_post::SEND
                | nexus_store::command_kinds::notification::SEND
        ) {
            if let Some(obj) = params.as_object_mut() {
                if let Ok(val) = serde_json::to_value(verified_prov) {
                    obj.insert(DAEMON_PROVENANCE_PARAM_KEY.to_string(), val);
                }
            }
        }
    }
    if matches!(
        kind.as_str(),
        nexus_store::command_kinds::harness::PROMPT
            | nexus_store::command_kinds::harness::STEER
            | nexus_store::command_kinds::harness::INTERRUPT
            | nexus_store::command_kinds::harness::COMPACT
            | nexus_store::command_kinds::harness::MODEL
            | nexus_store::command_kinds::harness::CLEAR
            | nexus_store::command_kinds::harness::SLASH_COMMAND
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
    if verified_ctx.daemon_stamped_system_caller {
        let boot_epoch = DaemonState::new(&state.store)
            .boot_epoch()
            .await
            .map_err(|error| error.to_contract_error())?
            .filter(|epoch| !epoch.is_empty())
            .ok_or_else(|| ContractError {
                code: codes::INTERNAL_ERROR,
                message: "daemon boot epoch is unavailable at command acceptance".into(),
            })?;
        return Ok((
            command_row(Some(evidence), command_id, kind, params, idempotency_key),
            Some(boot_epoch),
            None,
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

    let (mut caller, session) = resolve_registered_query_caller_with_session(state, &evidence).await?;
    let checked_method = super::command_worker::command_method(&kind).unwrap_or(kind.as_str());
    super::routing::enforce_live_caller_binding(state, &mut caller, checked_method)
        .await
        .map_err(|e| ContractError {
            code: e.code,
            message: e.message,
        })?;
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

fn preserve_action_trace_id(kind: &str, params: &mut Value, request_id: Option<&str>) {
    let is_action = nexus_contracts::NonMessageActionCode::from_command_kind(kind).is_some();
    let from_params = nexus_contracts::extract_action_id_from_params(params);
    let from_request_id = request_id
        .map(str::trim)
        .filter(|id| id.starts_with("tr_"))
        .and_then(|id| id.split(':').next())
        .and_then(|base| nexus_contracts::normalize_action_id(Some(base)));
    let single_id = match from_params.or(from_request_id) {
        Some(id) => id,
        None if is_action => nexus_common::new_trace_id(),
        None => return,
    };
    if let Some(obj) = params.as_object_mut() {
        if is_action
            && obj
                .get("actionId")
                .and_then(Value::as_str)
                .is_none_or(|s| nexus_contracts::normalize_action_id(Some(s)).is_none())
        {
            obj.insert("actionId".to_string(), Value::String(single_id.clone()));
        }
        if obj
            .get("traceId")
            .and_then(Value::as_str)
            .is_none_or(|s| nexus_contracts::normalize_action_id(Some(s)).is_none())
        {
            obj.insert("traceId".to_string(), Value::String(single_id));
        }
    }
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

async fn handle_local_mint_query(
    state: &AppState,
    request_id: String,
    method: &str,
    params: &Value,
) -> DaemonIpcResponse {
    let repo = nexus_store::repos::SessionMints::new(&state.store);
    let cp_repo = nexus_store::repos::SessionMintCheckpoints::new(&state.store);
    match method {
        "local.mint.show" => {
            let session_id = params
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mint_id = params
                .get("mintId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let found = match (session_id, mint_id) {
                (Some(sid), _) => repo.find_by_session_id(sid).await,
                (None, Some(mid)) => repo.find_by_mint_id(mid).await,
                (None, None) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        "local.mint.show requires sessionId or mintId",
                    );
                }
            };
            match found {
                Ok(Some(mint)) => {
                    let verification = match super::session_mint::verify_mint_record(&mint) {
                        Ok(()) => json!({ "valid": true }),
                        Err(err) => json!({ "valid": false, "error": err }),
                    };
                    DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "mint": mint,
                            "archived": false,
                            "verification": verification,
                        }),
                    )
                }
                Ok(None) => {
                    let archived = match (session_id, mint_id) {
                        (Some(sid), _) => cp_repo.find_archived_by_session_id(sid).await,
                        (None, Some(mid)) => cp_repo.find_archived_by_mint_id(mid).await,
                        (None, None) => Ok(None),
                    };
                    match archived {
                        Ok(Some(row)) => {
                            let verification =
                                match super::session_mint::verify_mint_record(&row.mint) {
                                    Ok(()) => json!({ "valid": true }),
                                    Err(err) => json!({ "valid": false, "error": err }),
                                };
                            DaemonIpcResponse::success(
                                request_id,
                                json!({
                                    "mint": row.mint,
                                    "archived": true,
                                    "checkpointId": row.checkpoint_id,
                                    "leafIndex": row.leaf_index,
                                    "archivedAtMs": row.archived_at_ms,
                                    "verification": verification,
                                }),
                            )
                        }
                        Ok(None) => failure(request_id, codes::NOT_FOUND, "session mint not found"),
                        Err(error) => store_failure(request_id, error.to_contract_error()),
                    }
                }
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.chain" => {
            let Some(agent_id) = params
                .get("agentId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "local.mint.chain requires agentId",
                );
            };
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(200);
            let identity_key = match repo.get_identity_key(agent_id).await {
                Ok(v) => v,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            let head = match repo.get_head(agent_id).await {
                Ok(v) => v,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            let checkpoints = match cp_repo.list_checkpoints(agent_id).await {
                Ok(v) => v,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            let mints = match repo.list_for_agent(agent_id, limit).await {
                Ok(v) => v,
                Err(e) => return store_failure(request_id, e.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                serde_json::to_value(super::session_mint::MintChainSnapshot {
                    agent_id: agent_id.to_string(),
                    identity_key,
                    head,
                    checkpoints,
                    mints,
                })
                .unwrap_or(Value::Null),
            )
        }
        "local.mint.verify" => {
            let Some(agent_id) = params
                .get("agentId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "local.mint.verify requires agentId",
                );
            };
            match super::session_mint::verify_agent_chain(&state.store, agent_id).await {
                Ok(report) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(report).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.status" => {
            let summary = match repo.ledger_summary().await {
                Ok(v) => v,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let policy = *state
                .process_identity_policy
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let report = super::session_mint::MintStatusReport {
                enforce_session_mint: policy.enforce_session_mint,
                enforce_session_succession: policy.enforce_session_succession,
                enforce_fork_isolation: policy.enforce_fork_isolation,
                operator_session_pubkey: state.session_mints.operator_session_pubkey(),
                summary,
            };
            DaemonIpcResponse::success(
                request_id,
                serde_json::to_value(report).unwrap_or(Value::Null),
            )
        }
        "local.mint.lineage" => {
            let Some(agent_id) = params
                .get("agentId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "local.mint.lineage requires agentId",
                );
            };
            match super::session_mint::inspect_agent_lineage(&state.store, agent_id).await {
                Ok(report) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(report).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.classify_copy" => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct ClassifyCopyParams {
                original_agent_id: String,
                candidate_session_id: String,
                harness: String,
                original_alive: bool,
                #[serde(default)]
                continuity_kind: Option<String>,
                #[serde(default)]
                presented_continuity_point: Option<String>,
                #[serde(default)]
                expected_last_continuity_point: Option<String>,
                #[serde(default)]
                client_key: Option<String>,
                #[serde(default)]
                fork_name_hint: Option<String>,
            }
            let req: ClassifyCopyParams = match serde_json::from_value(params.clone()) {
                Ok(v) => v,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.mint.classify_copy params: {err}"),
                    );
                }
            };
            let continuity_kind = match req.continuity_kind.as_deref() {
                Some(raw) => match nexus_store::repos::MintContinuityKind::parse(raw) {
                    Ok(k) => k,
                    Err(err) => return store_failure(request_id, err.to_contract_error()),
                },
                None => nexus_store::repos::MintContinuityKind::None,
            };
            let policy = *state
                .process_identity_policy
                .read()
                .unwrap_or_else(|e| e.into_inner());
            match state
                .session_mints
                .classify_copy_or_adopt(
                    &state.store,
                    super::session_mint::CopyClassificationInput {
                        original_agent_id: req.original_agent_id,
                        candidate_session_id: req.candidate_session_id,
                        harness: req.harness,
                        original_alive: req.original_alive,
                        continuity_kind,
                        presented_continuity_point: req.presented_continuity_point,
                        expected_last_continuity_point: req.expected_last_continuity_point,
                        client_key: req.client_key,
                        fork_name_hint: req.fork_name_hint,
                        minted_at_ms: None,
                    },
                    policy.enforce_session_succession,
                    policy.enforce_fork_isolation,
                )
                .await
            {
                Ok(outcome) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(outcome).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.checkpoint" => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct CheckpointParams {
                agent_id: String,
                #[serde(default)]
                keep_recent: Option<usize>,
                #[serde(default)]
                older_than_ms: Option<i64>,
                #[serde(default)]
                max_mints: Option<usize>,
            }
            let req: CheckpointParams = match serde_json::from_value(params.clone()) {
                Ok(v) => v,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.mint.checkpoint params: {err}"),
                    );
                }
            };
            match super::session_mint_checkpoint::create_checkpoint(
                &state.store,
                &state.session_mints,
                super::session_mint_checkpoint::CreateCheckpointInput {
                    agent_id: req.agent_id,
                    keep_recent: req.keep_recent,
                    older_than_ms: req.older_than_ms,
                    max_mints: req.max_mints,
                    created_at_ms: None,
                },
            )
            .await
            {
                Ok(outcome) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(outcome).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.prove_ancestry" => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct ProveParams {
                agent_id: String,
                #[serde(default)]
                session_id: Option<String>,
                #[serde(default)]
                mint_id: Option<String>,
                #[serde(default)]
                mint_hash: Option<String>,
            }
            let req: ProveParams = match serde_json::from_value(params.clone()) {
                Ok(v) => v,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.mint.prove_ancestry params: {err}"),
                    );
                }
            };
            match super::session_mint_checkpoint::prove_ancestry(
                &state.store,
                super::session_mint_checkpoint::ProveAncestryInput {
                    agent_id: req.agent_id,
                    session_id: req.session_id,
                    mint_id: req.mint_id,
                    mint_hash: req.mint_hash,
                },
            )
            .await
            {
                Ok(bundle) => DaemonIpcResponse::success(
                    request_id,
                    serde_json::to_value(bundle).unwrap_or(Value::Null),
                ),
                Err(error) => store_failure(request_id, error.to_contract_error()),
            }
        }
        "local.mint.verify_ancestry" => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct VerifyParams {
                proof: super::session_mint_checkpoint::AncestryProofBundle,
                #[serde(default)]
                expected_identity_pubkey: Option<String>,
                #[serde(default)]
                expected_operator_pubkey: Option<String>,
            }
            let req: VerifyParams = match serde_json::from_value(params.clone()) {
                Ok(v) => v,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid local.mint.verify_ancestry params: {err}"),
                    );
                }
            };
            // Pure offline verifier: touches ZERO database tables or `session_mints_archive`.
            let report = super::session_mint_checkpoint::verify_ancestry_offline(
                &req.proof,
                req.expected_identity_pubkey.as_deref(),
                req.expected_operator_pubkey.as_deref(),
            );
            DaemonIpcResponse::success(
                request_id,
                serde_json::to_value(report).unwrap_or(Value::Null),
            )
        }
        other => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown local.mint method '{other}'"),
        ),
    }
}

/// Lens-only operator click backend for forcing an identity's head session (T-1917 Slice 2).
/// Never exposed as a CLI subcommand; agents, scripts, and the gateway service are forbidden.
async fn handle_local_mint_force_head(
    state: &AppState,
    request_id: String,
    params: &Value,
) -> DaemonIpcResponse {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct ForceHeadParams {
        agent_id: String,
        session_id: String,
        harness: String,
        operator_reason: String,
        confirmation_source: String,
        #[serde(default)]
        continuity_kind: Option<String>,
        #[serde(default)]
        continuity_point: Option<String>,
        #[serde(default)]
        expected_prev_mint_id: Option<String>,
        #[serde(default)]
        client_key: Option<String>,
    }

    let req: ForceHeadParams = match serde_json::from_value(params.clone()) {
        Ok(v) => v,
        Err(err) => {
            return failure(
                request_id,
                codes::INVALID_PARAMS,
                format!("invalid local.mint.force_head params: {err}"),
            );
        }
    };
    if req.confirmation_source.trim() != "lens_operator_click" {
        return failure(
            request_id,
            codes::FORBIDDEN,
            "local.mint.force_head requires confirmationSource='lens_operator_click' (Lens UI approval only)",
        );
    }
    let continuity_kind = match req.continuity_kind.as_deref() {
        Some(raw) => match nexus_store::repos::MintContinuityKind::parse(raw) {
            Ok(k) => k,
            Err(err) => return store_failure(request_id, err.to_contract_error()),
        },
        None => nexus_store::repos::MintContinuityKind::None,
    };
    let enforce_succession = state
        .process_identity_policy
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .enforce_session_succession;
    match state
        .session_mints
        .force_head(
            &state.store,
            super::session_mint::ForceHeadInput {
                session_id: req.session_id,
                agent_id: req.agent_id,
                harness: req.harness,
                operator_reason: req.operator_reason,
                continuity_kind,
                continuity_point: req.continuity_point,
                expected_prev_mint_id: req.expected_prev_mint_id,
                client_key: req.client_key,
                minted_at_ms: None,
            },
            enforce_succession,
        )
        .await
    {
        Ok(receipt) => DaemonIpcResponse::success(
            request_id,
            serde_json::to_value(receipt).unwrap_or(Value::Null),
        ),
        Err(error) => store_failure(request_id, error.to_contract_error()),
    }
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

pub(crate) fn failure(
    request_id: String,
    code: i32,
    message: impl Into<String>,
) -> DaemonIpcResponse {
    DaemonIpcResponse::failure(
        request_id,
        RpcError {
            code,
            message: message.into(),
            data: Some(json!({"transport": "daemon_ipc"})),
        },
    )
}

/// Fast successful `query` IPC calls below this duration are counted in `daemon.ipc.summary`
/// (and logged individually only at `debug` level) so routine reads don't flood daemon logs (T-1873).
const IPC_SLOW_CALL_THRESHOLD_MS: u64 = 250;
const IPC_SUMMARY_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const IPC_SUMMARY_FLUSH_CALLS: u64 = 500;
const IPC_SUMMARY_MAX_OPS: usize = 64;

/// Allowlist of known high-frequency routine IPC query operations eligible for
/// `daemon.ipc.summary` rollup (fast reads plus high-frequency `plugin.db.execute` writes).
/// All other write/mutation/shutdown operations carried over wire `query`
/// (e.g. `local.sessionQueue.mutate`, `local.humanRead.markDelivered`,
/// `local.gateway.deliveryMode.set`, `local.settings.agentMemory.setAgent`,
/// `local.settings.agentMemory.deleteAgent`, `local.daemon.shutdown`,
/// `plugin.db.batch`, `plugin.enable`, and any unknown method) default to 1:1 `INFO` logging.
fn is_routine_ipc_read_operation(operation: &str) -> bool {
    matches!(
        operation,
        "local.operator.token"
            | "local.send.originProof"
            | "local.caller.resolve"
            | "local.sessionQueue.read"
            | "local.system.list"
            | "local.gateway.deliveryMode.get"
            | "local.settings.agentMemory.get"
            | "local.settings.agentMemory.list"
            | "plugin.db.query"
            | "plugin.db.execute"
            | "plugin.db.tables"
            | "lens.store.read"
            | "lens.store.receipt"
            | "lens.store.changes"
            | "plugin.list"
            | "plugin.lifecycle_states"
            | "plugin.mcp.list_tools"
            | "status"
            | "agents"
            | "agents.roster"
            | "questions.pending"
            | "permissions.autoApprove.get"
            | "agent.activity"
            | "notification.feed"
            | "session.history"
            | "session.history.block"
            | "session.turn_saved"
            | "channels.list"
            | "thread.history"
            | "dm.history"
            | "dm.recency"
            | "messages.read"
            | "messages.search"
            | "thread.metadata.get"
            | "topics"
            | "thread.members"
            | "jobs.list"
            | "jobs.get"
            | "jobs.runs"
            | "jobs.for_agent"
            | "jobs.recent_messages"
            | "daemon.memory"
            | "local.daemon.storeStatus"
            | "local.daemon.gatewayStatus"
            | "local.settings.agentMemory.getAgent"
            | "history"
            | "read"
            | "threads"
            | "members"
            | "search"
            | "health"
            | "ping"
            | "runtime.list"
            | "runtime.status"
            | "sessions.list"
    )
}

fn is_routine_ipc_success(mode: &str, operation: &str, duration_ms: u64) -> bool {
    mode == "query"
        && duration_ms < IPC_SLOW_CALL_THRESHOLD_MS
        && is_routine_ipc_read_operation(operation)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct IpcOpStats {
    count: u64,
    max_duration_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IpcQuerySummaryFlush {
    total_calls: u64,
    window_secs: u64,
    operations: String,
}

struct IpcQuerySummaryCounter {
    window_started: std::time::Instant,
    total_calls: u64,
    by_op: std::collections::BTreeMap<String, IpcOpStats>,
}

impl IpcQuerySummaryCounter {
    fn new(now: std::time::Instant) -> Self {
        Self {
            window_started: now,
            total_calls: 0,
            by_op: std::collections::BTreeMap::new(),
        }
    }

    fn record(
        &mut self,
        operation: &str,
        duration_ms: u64,
        now: std::time::Instant,
    ) -> Option<IpcQuerySummaryFlush> {
        self.total_calls = self.total_calls.saturating_add(1);
        let key = if self.by_op.contains_key(operation) || self.by_op.len() < IPC_SUMMARY_MAX_OPS {
            operation
        } else {
            "_other"
        };
        let entry = self.by_op.entry(key.to_string()).or_default();
        entry.count = entry.count.saturating_add(1);
        entry.max_duration_ms = entry.max_duration_ms.max(duration_ms);

        let elapsed = now.saturating_duration_since(self.window_started);
        if self.total_calls >= IPC_SUMMARY_FLUSH_CALLS || elapsed >= IPC_SUMMARY_FLUSH_INTERVAL {
            let total_calls = self.total_calls;
            let window_secs = elapsed.as_secs();
            let mut parts: Vec<String> = Vec::with_capacity(self.by_op.len());
            for (op, stats) in &self.by_op {
                parts.push(format!(
                    "{op}={} (max={}ms)",
                    stats.count, stats.max_duration_ms
                ));
            }
            self.total_calls = 0;
            self.by_op.clear();
            self.window_started = now;
            return Some(IpcQuerySummaryFlush {
                total_calls,
                window_secs,
                operations: parts.join(", "),
            });
        }
        None
    }
}

fn emit_routine_ipc_summary(summary: &IpcQuerySummaryFlush) {
    // Emit with `parent: None` so tracing subscribers that merge `ctx.event_scope(event)`
    // (such as `nexus-common/src/log.rs`) NEVER attach any triggering request's span fields
    // (`trace_id`, `request_id`, `agent`, `session_id`, `client_message_id`) to the rollup.
    tracing::info!(
        target: "nexus::ipc",
        parent: None,
        event = "daemon.ipc.summary",
        total_calls = summary.total_calls,
        window_secs = summary.window_secs,
        operations = %summary.operations,
        "daemon IPC routine query summary"
    );
}

fn record_routine_ipc_query(operation: &str, duration_ms: u64) {
    static COUNTER: std::sync::OnceLock<std::sync::Mutex<IpcQuerySummaryCounter>> =
        std::sync::OnceLock::new();
    let lock = COUNTER.get_or_init(|| {
        std::sync::Mutex::new(IpcQuerySummaryCounter::new(std::time::Instant::now()))
    });
    let flush = {
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.record(operation, duration_ms, std::time::Instant::now())
    };
    if let Some(summary) = flush {
        emit_routine_ipc_summary(&summary);
    }
}

#[cfg(test)]
mod ipc_log_summary_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    #[test]
    fn routine_ipc_classification_restricts_to_known_reads_and_keeps_writes_shutdown_unknowns_at_info(
    ) {
        // Known fast routine operations roll up.
        assert!(is_routine_ipc_success("query", "local.operator.token", 0));
        assert!(is_routine_ipc_success("query", "plugin.db.query", 12));
        assert!(is_routine_ipc_success("query", "plugin.db.execute", 2));
        assert!(is_routine_ipc_success(
            "query",
            "local.sessionQueue.read",
            IPC_SLOW_CALL_THRESHOLD_MS - 1
        ));

        // Slow known operations still log 1:1 at INFO.
        assert!(!is_routine_ipc_success(
            "query",
            "plugin.db.query",
            IPC_SLOW_CALL_THRESHOLD_MS
        ));
        assert!(!is_routine_ipc_success(
            "query",
            "plugin.db.execute",
            IPC_SLOW_CALL_THRESHOLD_MS
        ));

        // Wire `query` writes, mutations, shutdown, and unknown methods MUST stay 1:1 INFO.
        for non_routine in [
            "local.sessionQueue.mutate",
            "local.humanRead.markDelivered",
            "local.gateway.deliveryMode.set",
            "local.settings.agentMemory.setAgent",
            "local.settings.agentMemory.deleteAgent",
            "local.daemon.shutdown",
            "plugin.db.batch",
            "plugin.enable",
            "bus.send",
            "bus.receive",
            "bus.dlq",
            "bus.publishStatus",
            "inbox",
            "unknown.future.method",
        ] {
            assert!(
                !is_routine_ipc_success("query", non_routine, 0),
                "expected '{non_routine}' to stay 1:1 INFO, not roll up as routine read"
            );
        }

        // Non-query modes always stay 1:1 INFO.
        assert!(!is_routine_ipc_success("command", "status", 0));
        assert!(!is_routine_ipc_success("enqueue", "status", 0));
    }

    #[test]
    fn summary_event_emits_without_inheriting_active_request_span_scope() {
        struct RootEventCapture {
            next_id: AtomicU64,
            active_spans: Mutex<Vec<tracing::span::Id>>,
            captured: Arc<Mutex<Vec<(bool, bool, usize)>>>,
        }
        impl tracing::Subscriber for RootEventCapture {
            fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                let id = self.next_id.fetch_add(1, Ordering::Relaxed);
                tracing::span::Id::from_u64(id)
            }
            fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {
            }
            fn event(&self, event: &tracing::Event<'_>) {
                if event.metadata().target() == "nexus::ipc" {
                    let active_depth = self.active_spans.lock().unwrap().len();
                    self.captured.lock().unwrap().push((
                        event.is_root(),
                        event.parent().is_none(),
                        active_depth,
                    ));
                }
            }
            fn enter(&self, span: &tracing::span::Id) {
                self.active_spans.lock().unwrap().push(span.clone());
            }
            fn exit(&self, _span: &tracing::span::Id) {
                self.active_spans.lock().unwrap().pop();
            }
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = RootEventCapture {
            next_id: AtomicU64::new(1),
            active_spans: Mutex::new(Vec::new()),
            captured: Arc::clone(&captured),
        };
        tracing::subscriber::with_default(subscriber, || {
            let req_span = tracing::info_span!(
                target: "nexus::ipc",
                "daemon_ipc",
                trace_id = "tr_should_not_leak",
                request_id = "req_should_not_leak",
                client_message_id = "cmsg_should_not_leak",
                agent = "alice",
                session_id = "s_alice"
            );
            let _enter = req_span.enter();
            emit_routine_ipc_summary(&IpcQuerySummaryFlush {
                total_calls: 500,
                window_secs: 60,
                operations: "plugin.db.query=500 (max=4ms)".to_string(),
            });
        });

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(
            events[0].0,
            "summary event must be a root event (parent: None)"
        );
        assert!(
            events[0].1,
            "summary event must have no explicit parent span"
        );
        assert_eq!(
            events[0].2, 1,
            "request span must have been active during emit so parent: None is actually exercised"
        );
    }

    #[test]
    fn summary_counter_flushes_at_call_cap_and_resets() {
        let start = Instant::now();
        let mut counter = IpcQuerySummaryCounter::new(start);
        for i in 0..(IPC_SUMMARY_FLUSH_CALLS - 1) {
            let op = if i % 2 == 0 {
                "plugin.db.query"
            } else {
                "local.operator.token"
            };
            assert!(counter.record(op, (i % 10) as u64, start).is_none());
        }
        let flush = counter
            .record("plugin.db.query", 42, start)
            .expect("must flush at IPC_SUMMARY_FLUSH_CALLS");
        assert_eq!(flush.total_calls, IPC_SUMMARY_FLUSH_CALLS);
        assert!(flush.operations.contains("plugin.db.query=251 (max=42ms)"));
        assert!(flush
            .operations
            .contains("local.operator.token=249 (max=9ms)"));
        // Counters reset cleanly after flush.
        assert!(counter.record("status", 1, start).is_none());
        assert_eq!(counter.total_calls, 1);
    }

    #[test]
    fn summary_counter_flushes_after_time_window_and_caps_cardinality() {
        let start = Instant::now();
        let mut counter = IpcQuerySummaryCounter::new(start);
        for i in 0..(IPC_SUMMARY_MAX_OPS + 5) {
            assert!(counter.record(&format!("op.{i}"), 3, start).is_none());
        }
        assert_eq!(counter.by_op.len(), IPC_SUMMARY_MAX_OPS + 1);
        assert_eq!(counter.by_op.get("_other").map(|s| s.count), Some(5));

        let later = start + IPC_SUMMARY_FLUSH_INTERVAL;
        let flush = counter
            .record("op.0", 12, later)
            .expect("must flush once IPC_SUMMARY_FLUSH_INTERVAL elapses");
        assert_eq!(flush.total_calls, (IPC_SUMMARY_MAX_OPS + 6) as u64);
        assert_eq!(flush.window_secs, IPC_SUMMARY_FLUSH_INTERVAL.as_secs());
        assert!(flush.operations.contains("_other=5 (max=3ms)"));
        assert!(flush.operations.contains("op.0=2 (max=12ms)"));
    }

    #[test]
    fn windows_pipe_busy_retry_predicate_respects_error_code_and_budget() {
        let budget = WINDOWS_PIPE_BUSY_RETRY_BUDGET;
        assert!(should_retry_windows_pipe_busy(
            Some(WINDOWS_ERROR_PIPE_BUSY),
            std::time::Duration::from_millis(0),
            budget,
        ));
        assert!(should_retry_windows_pipe_busy(
            Some(WINDOWS_ERROR_PIPE_BUSY),
            budget - std::time::Duration::from_millis(1),
            budget,
        ));
        assert!(!should_retry_windows_pipe_busy(
            Some(WINDOWS_ERROR_PIPE_BUSY),
            budget,
            budget,
        ));
        assert!(!should_retry_windows_pipe_busy(
            Some(2), // ERROR_FILE_NOT_FOUND
            std::time::Duration::from_millis(0),
            budget,
        ));
        assert!(!should_retry_windows_pipe_busy(
            None,
            std::time::Duration::from_millis(0),
            budget,
        ));
    }

    #[test]
    fn preserve_action_trace_id_reuses_caller_or_ipc_trace_id() {
        let mut explicit = json!({ "name": "agent", "actionId": "tr_explicit_1" });
        preserve_action_trace_id(
            nexus_store::command_kinds::harness::INTERRUPT,
            &mut explicit,
            Some("tr_different:abcd1234"),
        );
        assert_eq!(explicit["actionId"], "tr_explicit_1");
        assert_eq!(explicit["traceId"], "tr_explicit_1");

        let mut from_ipc = json!({ "name": "agent" });
        preserve_action_trace_id(
            nexus_store::command_kinds::harness::STEER,
            &mut from_ipc,
            Some("tr_from_ipc_2:12345678"),
        );
        assert_eq!(from_ipc["actionId"], "tr_from_ipc_2");
        assert_eq!(from_ipc["traceId"], "tr_from_ipc_2");

        let mut generated = json!({ "name": "agent", "commandName": "status" });
        preserve_action_trace_id(
            nexus_store::command_kinds::harness::SLASH_COMMAND,
            &mut generated,
            Some("req_plain"),
        );
        let action_id = generated["actionId"].as_str().unwrap();
        assert!(action_id.starts_with("tr_"));
        assert_eq!(generated["traceId"], action_id);
    }

    #[tokio::test]
    async fn gateway_collects_one_exact_owner_request_and_returns_the_http_error() {
        use crate::daemon::owner_request::{exchange, forward};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let home = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let pid = std::process::id();
        std::fs::write(
            home.path().join("gateway.json"),
            json!({"url":origin,"pid":pid}).to_string(),
        ).unwrap();
        let params = json!({"method":"POST","origin":origin,
            "pathAndQuery":"/api/v1/links/accept?preview=false","bodyBase64":"e30="});
        let mut invalid = params.clone();
        for path in ["/api/v1/agents", "/api/v1/links/../agents", "/api/v1/links/%2e%2e"] {
            invalid["pathAndQuery"] = json!(path);
            assert!(forward(home.path(), "boot", &invalid).await.is_none());
        }
        let gateway = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(socket.read_u8().await.unwrap());
            }
            let wake = String::from_utf8(bytes).unwrap();
            assert!(!wake.contains("e30=") && !wake.contains("accept?"));
            let id = wake.lines().find_map(|l| l.strip_prefix("x-nexus-owner-request: ")).unwrap();
            let claim = json!({"id":id,"origin":origin});
            assert!(exchange("boot", pid + 1, &claim, false).is_none());
            assert!(exchange("other", pid, &claim, false).is_none());
            assert_eq!(exchange("boot", pid, &claim, false).as_ref(), Some(&params));
            assert!(exchange("boot", pid, &claim, false).is_none());
            let finish = json!({"id":id,"origin":origin,"status":409,"bodyBase64":"e30="});
            assert!(exchange("boot", pid, &finish, true).is_some());
            assert!(exchange("boot", pid, &finish, true).is_none());
            socket.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n").await.unwrap();
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(forward(home.path(), "boot", &params), gateway)
        }).await.unwrap();
        assert_eq!(result, Some(json!({"status":409,"bodyBase64":"e30="})));
    }

    #[test]
    fn tray_service_caller_and_peer_verification_enforce_exact_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let real_tray = dir.path().join("nexus-tray");
        let fake_tray = dir.path().join("fake-tray");
        std::fs::write(&real_tray, b"bin").expect("write real tray");
        std::fs::write(&fake_tray, b"bin").expect("write fake tray");

        struct ExeProbe {
            exe: PathBuf,
        }
        impl ProcessProvenanceProbe for ExeProbe {
            fn current_euid(&self) -> Option<u32> {
                Some(1000)
            }
            fn inspect_process(
                &self,
                pid: u32,
            ) -> Result<crate::operator_provenance::ProcessSnapshot, String> {
                Ok(crate::operator_provenance::ProcessSnapshot {
                    pid,
                    ppid: Some(1),
                    comm: Some("nexus-tray".into()),
                    cmdline: vec!["nexus-tray".into()],
                    cgroup_text: None,
                })
            }
            fn process_exe(&self, _pid: u32) -> Option<PathBuf> {
                Some(self.exe.clone())
            }
            fn process_start_ticks(&self, _pid: u32) -> Option<u64> {
                Some(1)
            }
            fn process_tty(
                &self,
                _pid: u32,
            ) -> Option<crate::operator_provenance::ProcessTtyInfo> {
                None
            }
        }

        let caller = tray_service_caller();
        assert_eq!(caller.kind, Kind::System);
        assert_eq!(caller.tier, Tier::System);
        assert!(is_tray_service_caller(&caller));
        assert!(!is_verified_tray_service_ipc_caller(&caller));
        assert!(!is_local_operator(&caller));

        let mut stamped = caller.clone();
        stamped.access = Some(TRAY_SERVICE_ACCESS.to_string());
        assert!(is_verified_tray_service_ipc_caller(&stamped));

        let mut spoofed_human = caller.clone();
        spoofed_human.kind = Kind::Human;
        assert!(!is_tray_service_caller(&spoofed_human));

        let mut spoofed_admin = caller.clone();
        spoofed_admin.tier = Tier::Admin;
        assert!(!is_tray_service_caller(&spoofed_admin));

        let prov = PeerProvenance::UnixSocket {
            pid: Some(4242),
            uid: Some(1000),
        };
        assert!(verify_tray_service_peer(
            &prov,
            &ExeProbe {
                exe: real_tray.clone(),
            },
            Some(&real_tray),
        )
        .is_ok());
        assert!(verify_tray_service_peer(
            &prov,
            &ExeProbe { exe: fake_tray },
            Some(&real_tray),
        )
        .is_err());
        assert!(verify_tray_service_peer(
            &prov,
            &ExeProbe {
                exe: PathBuf::from(format!("{} (deleted)", real_tray.display())),
            },
            Some(&real_tray),
        )
        .is_err());
        assert!(verify_tray_service_peer(
            &PeerProvenance::Missing,
            &ExeProbe {
                exe: real_tray.clone(),
            },
            Some(&real_tray),
        )
        .is_err());
    }

    #[tokio::test]
    async fn tray_service_shutdown_requires_user_initiated_and_exact_pid() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            nexus_store::Store::open(&db_path.to_string_lossy())
                .await
                .expect("open store"),
        );
        store.migrate().await.expect("migrate");
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store, &cfg);
        let mut tray = tray_service_caller();
        tray.access = Some(TRAY_SERVICE_ACCESS.to_string());
        let probe = crate::operator_provenance::OsProcessProvenanceProbe;
        let prov = PeerProvenance::InProcessTest;

        let missing_flag = handle_query(
            &state,
            "r1".into(),
            Some(tray.clone()),
            false,
            None,
            &prov,
            &probe,
            "local.daemon.shutdown".into(),
            json!({ "processId": std::process::id() }),
            None,
            None,
        )
        .await;
        assert_eq!(
            missing_flag.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN)
        );

        let wrong_pid = handle_query(
            &state,
            "r2".into(),
            Some(tray.clone()),
            false,
            None,
            &prov,
            &probe,
            "local.daemon.shutdown".into(),
            json!({ "processId": std::process::id() + 1, "userInitiated": true }),
            None,
            None,
        )
        .await;
        assert_eq!(
            wrong_pid.error.as_ref().map(|e| e.code),
            Some(codes::INVALID_PARAMS)
        );

        let ok = handle_query(
            &state,
            "r3".into(),
            Some(tray),
            false,
            None,
            &prov,
            &probe,
            "local.daemon.shutdown".into(),
            json!({ "processId": std::process::id(), "userInitiated": true }),
            None,
            None,
        )
        .await;
        assert!(ok.error.is_none(), "expected tray shutdown ok: {ok:?}");
        assert_eq!(ok.result.expect("result")["accepted"], json!(true));
    }

    #[tokio::test]
    async fn tray_service_live_stream_restricts_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            nexus_store::Store::open(&db_path.to_string_lossy())
                .await
                .expect("open store"),
        );
        store.migrate().await.expect("migrate");
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store, &cfg);
        let mut tray = tray_service_caller();
        tray.access = Some(TRAY_SERVICE_ACCESS.to_string());

        assert!(live_stream::allowed(
            &state,
            Some(&tray),
            None,
            json!({ "events": ["live.agent_status", "live.question", "live.settled"] }),
        )
        .is_ok());
        assert_eq!(
            live_stream::allowed(&state, Some(&tray), None, json!({}))
                .err()
                .map(|(c, _)| c),
            Some(codes::FORBIDDEN)
        );
        for forbidden in ["live.piece", "live.accounts", "live.message", "command.done"] {
            assert_eq!(
                live_stream::allowed(
                    &state,
                    Some(&tray),
                    None,
                    json!({ "events": [forbidden] }),
                )
                .err()
                .map(|(c, _)| c),
                Some(codes::FORBIDDEN),
                "expected tray denied for {forbidden}"
            );
        }
    }

    #[test]
    fn read_daemon_ipc_endpoint_checked_distinguishes_absent_from_malformed() {
        let dir = std::env::temp_dir().join(format!(
            "nexus-ipc-endpoint-check-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let missing = read_daemon_ipc_endpoint_checked(&dir).unwrap_err();
        assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);

        let manifest = daemon_ipc_endpoint_manifest_path(&dir);
        std::fs::write(&manifest, "{not valid json").unwrap();
        let malformed = read_daemon_ipc_endpoint_checked(&dir).unwrap_err();
        assert_eq!(malformed.kind(), std::io::ErrorKind::InvalidData);

        let _ = std::fs::remove_dir_all(&dir);
    }
}

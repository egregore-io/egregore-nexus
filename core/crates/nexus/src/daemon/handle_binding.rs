//! Process binding for session handles (T-1234).
//!
//! A client key is a bearer handle. The daemon records the root process it spawned for the
//! runtime (`agent_runtimes.os_pid`, the same ledger daemon boot uses to reap process groups).
//! A caller that presents that runtime's handle over a direct daemon-socket connection must be that
//! root or one of its descendants, so a handle copied out of an environment into an unrelated
//! process is refused.
//!
//! Callers without a bound root keep today's checks: the operator, Gateway-forwarded callers (the
//! peer is the Gateway process, vouched for by the local IPC token and the handle), adopted
//! sessions and humans have no spawned root, and a root that is no longer alive binds nothing.
//!
//! Peer pid sources: Linux `SO_PEERCRED` and macOS `LOCAL_PEERPID` arrive through
//! `UnixStream::peer_cred` as [`PeerProvenance::UnixSocket`]. Windows named pipes arrive via
//! `GetNamedPipeClientProcessId` as [`PeerProvenance::WindowsNamedPipe`] and enforce the same
//! foreign-process refusal.

use std::collections::HashSet;

use crate::operator_provenance::{PeerProvenance, ProcessProvenanceProbe};

const MAX_ANCESTOR_DEPTH: usize = 64;

/// Process-binding requirement derived from the session's durable runtime record (T-1241).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleBindingRequirement {
    /// Session is not a daemon-spawned OS process tree (e.g. human, operator, or external
    /// `harness=other` pull session with `transport=None`).
    Unbound,
    /// Daemon-launched runtime with a live recorded root PID (and optional start_ticks to defeat
    /// OS PID reuse), plus any auxiliary bound roots (e.g. a daemon-owned shared `codex
    /// app-server` spawning tool/MCP children on behalf of a session whose primary `os_pid` is
    /// its viewer).
    LiveRoot {
        root_pid: u32,
        expected_start_ticks: Option<u64>,
        auxiliary_roots: Vec<(u32, Option<u64>)>,
    },
    /// Daemon-managed agent session whose runtime is inactive/stopped or lacks a recorded live
    /// root PID.
    MissingOrStoppedRoot { session_id: String },
}

/// How a bound handle was admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleBindingOutcome {
    /// Direct socket/pipe caller verified inside the runtime's process tree.
    Direct,
    /// Verified local Gateway or enabled `mcp.hub` plugin forwarder.
    Forwarder,
    /// No direct OS process-binding check applied (unbound session or in-process test).
    Unbound,
}

/// Why a bound handle or session key proof was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleBindingDenied {
    /// The socket/pipe peer is not the bound root or one of its descendants.
    NotDescendant { peer_pid: u32, root_pid: u32 },
    /// The connection is a Unix socket or Windows named pipe but the kernel gave no peer pid.
    MissingPeerPid,
    /// The bound root process has exited; stale handles fail closed when ancestry is enforced.
    BoundRootExited { root_pid: u32 },
    /// The recorded root PID was reused by a newer OS process (`start_ticks` mismatch).
    RootPidReused {
        root_pid: u32,
        expected_start_ticks: u64,
        actual_start_ticks: u64,
    },
    /// Daemon-managed session has no active live root process to bind to.
    MissingOrStoppedRoot { session_id: String },
    /// Session requires an Ed25519 key proof, but the caller presented only a bare client key.
    KeyProofMissing,
    /// Ed25519 key proof timestamp is outside the freshness window.
    KeyProofExpired,
    /// Ed25519 key proof signature or binding did not verify.
    KeyProofInvalid,
    /// Ed25519 key proof `request_id` was replayed within the freshness window.
    KeyProofReplayed,
}

impl HandleBindingDenied {
    /// Stable snake_case telemetry reason token for `auth.identity.would_deny` / `denied` logs.
    pub fn reason_code(&self) -> &'static str {
        match self {
            Self::NotDescendant { .. } => "not_descendant",
            Self::MissingPeerPid => "missing_peer_pid",
            Self::BoundRootExited { .. } => "bound_root_exited",
            Self::RootPidReused { .. } => "root_pid_reused",
            Self::MissingOrStoppedRoot { .. } => "missing_or_stopped_root",
            Self::KeyProofMissing => "key_proof_missing",
            Self::KeyProofExpired => "key_proof_expired",
            Self::KeyProofInvalid => "key_proof_invalid",
            Self::KeyProofReplayed => "key_proof_replayed",
        }
    }

    /// Which T-1241 enforcement gap governs this denial (`"process_ancestry"` or `"session_key_proof"`).
    pub fn gap_name(&self) -> &'static str {
        match self {
            Self::KeyProofMissing
            | Self::KeyProofExpired
            | Self::KeyProofInvalid
            | Self::KeyProofReplayed => "session_key_proof",
            _ => "process_ancestry",
        }
    }

    /// Returns `true` for direct peer-PID ancestry refusals that remain enforced across Unix and
    /// Windows named pipes even while newer identity gap switches are in log-only mode (`false`).
    pub fn is_legacy_enforced(&self, provenance: &PeerProvenance) -> bool {
        match self {
            Self::NotDescendant { .. } => matches!(
                provenance,
                PeerProvenance::UnixSocket { .. } | PeerProvenance::WindowsNamedPipe { .. }
            ),
            Self::MissingPeerPid => {
                matches!(
                    provenance,
                    PeerProvenance::UnixSocket { .. }
                        | PeerProvenance::WindowsNamedPipe { .. }
                        | PeerProvenance::Missing
                )
            }
            _ => false,
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::NotDescendant { peer_pid, root_pid } => format!(
                "session handle refused: caller process {peer_pid} is not the process tree Nexus launched for this session (root {root_pid})"
            ),
            Self::MissingPeerPid => {
                "session handle refused: unable to verify the calling process".to_string()
            }
            Self::BoundRootExited { root_pid } => format!(
                "session handle refused: bound runtime root process {root_pid} is no longer alive; restart this agent to bind a new runtime"
            ),
            Self::RootPidReused {
                root_pid,
                expected_start_ticks,
                actual_start_ticks,
            } => format!(
                "session handle refused: runtime root pid {root_pid} was reused (expected start {expected_start_ticks}, actual {actual_start_ticks}); restart this agent to bind a new runtime"
            ),
            Self::MissingOrStoppedRoot { session_id } => format!(
                "session handle refused: managed session '{session_id}' has no active live runtime process; restart this agent to bind a new runtime"
            ),
            Self::KeyProofMissing => {
                "session handle refused: missing Ed25519 session key proof (bare NEXUS_CLIENT_KEY is not accepted); if this agent was started before upgrading Nexus, restart it to receive a session key"
                    .to_string()
            }
            Self::KeyProofExpired => {
                "session handle refused: Ed25519 session key proof expired".to_string()
            }
            Self::KeyProofInvalid => {
                "session handle refused: invalid Ed25519 session key proof".to_string()
            }
            Self::KeyProofReplayed => {
                "session handle refused: replayed Ed25519 session key proof".to_string()
            }
        }
    }
}

/// Peer pid for binding, or `None` when this connection kind has no OS peer pid source.
fn peer_pid_for_binding(provenance: &PeerProvenance) -> Result<Option<u32>, HandleBindingDenied> {
    match provenance {
        PeerProvenance::UnixSocket { pid: Some(pid), .. }
        | PeerProvenance::WindowsNamedPipe { pid: Some(pid) } => Ok(Some(*pid)),
        PeerProvenance::UnixSocket { pid: None, .. }
        | PeerProvenance::WindowsNamedPipe { pid: None }
        | PeerProvenance::Missing => Err(HandleBindingDenied::MissingPeerPid),
        PeerProvenance::CurrentProcess
        | PeerProvenance::Unknown
        | PeerProvenance::InProcessTest => Ok(None),
    }
}

/// Whether `peer` is `root` or has `root` among its ancestors (ppid walk via the probe).
pub fn descends_from(peer: u32, root: u32, probe: &dyn ProcessProvenanceProbe) -> bool {
    let mut visited = HashSet::new();
    let mut current = peer;
    for _ in 0..MAX_ANCESTOR_DEPTH {
        if current == root {
            return true;
        }
        if current <= 1 || !visited.insert(current) {
            return false;
        }
        match probe.inspect_process(current).ok().and_then(|p| p.ppid) {
            Some(parent) => current = parent,
            None => return false,
        }
    }
    false
}

/// The Gateway runs as the `nexus-gateway.service` unit; its cgroup identifies it when
/// `gateway.json` is absent or stale.
fn is_gateway_service_process(pid: u32, probe: &dyn ProcessProvenanceProbe) -> bool {
    probe
        .inspect_process(pid)
        .ok()
        .and_then(|snapshot| snapshot.cgroup_text)
        .is_some_and(|cgroup| is_exact_service_cgroup(&cgroup, "nexus-gateway.service"))
}

/// Match an exact systemd unit segment in `/proc/<pid>/cgroup` so non-service `.scope` or
/// spoofed units are never matched.
fn is_exact_service_cgroup(cgroup: &str, unit_name: &str) -> bool {
    cgroup.lines().any(|line| {
        let Some((_, path)) = line.rsplit_once(':') else {
            return false;
        };
        path.split('/').any(|seg| seg == unit_name)
    })
}

fn is_mcp_hub_service_process(
    pid: u32,
    systemd_unit: Option<&str>,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    let Some(unit_name) = systemd_unit.filter(|u| !u.is_empty()) else {
        return false;
    };
    probe
        .inspect_process(pid)
        .ok()
        .and_then(|snapshot| snapshot.cgroup_text)
        .is_some_and(|cgroup| is_exact_service_cgroup(&cgroup, unit_name))
}

/// Pid of the local Gateway process from its registered discovery record, when present.
pub fn gateway_pid(nexus_home: &std::path::Path) -> Option<u32> {
    let bytes = std::fs::read(crate::cli::plugin_registry::gateway_discovery_path(nexus_home)).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    u32::try_from(value.get("pid")?.as_u64()?).ok()
}

/// Returns `true` when `<nexus_home>/mcp-hub/hub.lock` is held by a live exclusive lock.
pub(crate) fn is_mcp_hub_lock_held(hub_dir: &std::path::Path) -> bool {
    let lock_path = hub_dir.join("hub.lock");
    let Ok(file) = std::fs::File::open(&lock_path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: non-blocking advisory flock probe on a valid FD we own.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            // Lock was NOT held by a live hub; release immediately and reject stale hub.json.
            let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
            return false;
        }
        matches!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EWOULDBLOCK) | Some(libc::EAGAIN)
        )
    }
    #[cfg(windows)]
    {
        // A stale discovery PID can be reused. Only lock contention proves ownership.
        matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        false
    }
}

/// Capability-discovered identity of the enabled `mcp.hub` plugin forwarder (T-1923 Slice 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpHubPeerIdentity {
    pub plugin_id: String,
    pub pid: Option<u32>,
    pub expected_exe: Option<std::path::PathBuf>,
    pub systemd_unit: Option<String>,
}

/// Resolve the live, lock-verified PID, SHA-256-verified plugin binary path, and systemd unit
/// name for the currently enabled `mcp.hub` capability plugin.
pub fn mcp_hub_peer_identity(nexus_home: &std::path::Path) -> Option<McpHubPeerIdentity> {
    let info = crate::cli::plugin_registry::find_enabled_mcp_hub_plugin(nexus_home)?;
    let pid = if is_mcp_hub_lock_held(&info.state_dir) {
        std::fs::read(&info.discovery_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .and_then(|v| v.get("pid").and_then(|p| p.as_u64()))
            .and_then(|p| u32::try_from(p).ok())
    } else {
        None
    };
    Some(McpHubPeerIdentity {
        plugin_id: info.plugin_id,
        pid,
        expected_exe: info.binary,
        systemd_unit: Some(info.systemd_unit),
    })
}

/// Pid of the enabled `mcp.hub` plugin process from its validated `stateDir/hub.json`, ONLY when
/// `stateDir/hub.lock` is actively held by a live hub process.
pub fn mcp_hub_pid(nexus_home: &std::path::Path) -> Option<u32> {
    mcp_hub_peer_identity(nexus_home).and_then(|id| id.pid)
}

fn canonical_or_raw(path: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Verify that `peer_pid` is the live, verified `mcp.hub` plugin forwarder.
///
/// Admits ONLY:
/// 1. A process in the enabled `mcp.hub` plugin's exact systemd service unit cgroup, OR
/// 2. The exact PID from the enabled `mcp.hub` plugin's `hub.json` (verified under live
///    `hub.lock`) whose `/proc/<pid>/exe` resolves to the SHA-256-verified plugin binary
///    (`expected_exe`). Fails closed on unverified exe or missing lock.
fn is_verified_mcp_hub_process(
    peer_pid: u32,
    hub_pid: Option<u32>,
    expected_exe: Option<&std::path::Path>,
    systemd_unit: Option<&str>,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    if is_mcp_hub_service_process(peer_pid, systemd_unit, probe) {
        return true;
    }
    if hub_pid != Some(peer_pid) {
        return false;
    }
    let Some(expected_exe) = expected_exe else {
        return false;
    };
    let Some(peer_exe) = probe.process_exe(peer_pid) else {
        return false;
    };
    canonical_or_raw(&peer_exe) == canonical_or_raw(expected_exe)
}

/// Decide whether a connection may use a handle bound to `bound_root`.
///
/// `forwarder_pid` is the local Gateway process: it presents handles on behalf of its own callers
/// and is vouched for by the IPC token, so it is never required to descend from an agent root.
pub fn verify_handle_binding(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    verify_handle_binding_inner(
        provenance,
        bound_root,
        forwarder_pid,
        false,
        None,
        None,
        None,
        probe,
    )
}

/// Decide whether a connection may use a handle bound to `bound_root`, additionally admitting the
/// verified local `mcp.hub` plugin forwarder (T-1292 / T-1923 Slice 1).
pub fn verify_handle_binding_with_mcp_hub(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    hub_pid: Option<u32>,
    expected_hub_exe: Option<&std::path::Path>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    verify_handle_binding_inner(
        provenance,
        bound_root,
        forwarder_pid,
        true,
        hub_pid,
        expected_hub_exe,
        None,
        probe,
    )
}

/// Decide whether a connection may use a handle bound to `bound_root`, additionally admitting the
/// capability-discovered `mcp.hub` plugin identity (`hub.json` PID + verified binary + unit).
pub fn verify_handle_binding_with_mcp_hub_identity(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    hub_identity: Option<&McpHubPeerIdentity>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    verify_handle_binding_inner(
        provenance,
        bound_root,
        forwarder_pid,
        hub_identity.is_some(),
        hub_identity.and_then(|id| id.pid),
        hub_identity.and_then(|id| id.expected_exe.as_deref()),
        hub_identity.and_then(|id| id.systemd_unit.as_deref()),
        probe,
    )
}

/// Check whether `peer_pid` is the verified local Gateway process (discovery PID or systemd unit).
pub(crate) fn is_verified_gateway_peer(
    peer_pid: u32,
    forwarder_pid: Option<u32>,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    forwarder_pid == Some(peer_pid) || is_gateway_service_process(peer_pid, probe)
}

#[cfg(not(target_os = "linux"))]
/// Lazily verify a standalone Gateway candidate off the async IPC worker when `gateway.json` and
/// `nexus-gateway.service` did not already match. Short-circuits with zero disk work when either
/// `script_path` or `script_sha256` is absent.
pub(crate) async fn is_verified_gateway_candidate(
    nexus_home: std::path::PathBuf,
    peer_creds: &crate::operator_provenance::PeerCredentialsSummary,
) -> bool {
    let (Some(peer_script), Some(peer_sha)) = (
        peer_creds.script_path.clone(),
        peer_creds.script_sha256.clone(),
    ) else {
        return false;
    };
    tokio::task::spawn_blocking(move || {
        let ep = crate::cli::plugin_registry::find_enabled_gateway_plugin_entrypoint_for_script(
            &nexus_home,
            std::path::Path::new(&peer_script),
        );
        ep.is_some_and(|ep| {
            canonical_or_raw(std::path::Path::new(&peer_script)) == canonical_or_raw(&ep.script_path)
                && peer_sha.eq_ignore_ascii_case(&ep.expected_sha256)
        })
    })
    .await
    .unwrap_or(false)
}

#[cfg(target_os = "linux")]
pub(super) mod gateway_node;

#[cfg(target_os = "linux")]
fn gateway_user_service(cgroup: &str, uid: u32) -> bool {
    let user = format!("/user.slice/user-{uid}.slice/user@{uid}.service/");
    cgroup.lines().any(|line| {
        let Some(path) = line.splitn(3, ':').nth(2) else { return false };
        matches!(path.strip_prefix(&user), Some("app.slice/nexus-gateway.service" | "nexus-gateway.service"))
    })
}

#[cfg(target_os = "linux")]
fn installed_gateway_script(
    home: &std::path::Path,
    runtime: &std::path::Path,
    script: &std::path::Path,
    digest: &str,
) -> bool {
    use crate::cli::plugin_registry::{load_registry, sha256_file, PluginState, PluginTier};
    const ENTRY: &str = "scripts/nexus-gateway.mjs";
    let Ok(registry) = load_registry(home) else { return false };
    let Some(record) = registry.plugins.get("gateway") else { return false };
    let manifest = &record.manifest;
    let Some(pin) = manifest.files.get(ENTRY) else { return false };
    let package = runtime.join("gateway");
    let expected = package.join(ENTRY);
    let Ok(installation) = std::fs::canonicalize(&record.install_dir) else { return false };
    let managed = crate::cli::plugin_registry::plugins_root(home).join("gateway");
    if installation != package && installation != managed { return false; }
    record.state == PluginState::Enabled
        && record.id == "gateway"
        && manifest.id == "gateway"
        && manifest.tier == PluginTier::Privileged
        && manifest.capabilities.iter().any(|cap| cap == "gateway.remote")
        && manifest.binary == ENTRY
        && script.canonicalize().ok().as_ref() == Some(&expected)
        && pin.eq_ignore_ascii_case(digest)
        && sha256_file(&expected).is_ok_and(|actual| actual.eq_ignore_ascii_case(pin))
}

/// Linux Gateway proof is independent of discovery, including the first request at boot.
#[cfg(target_os = "linux")]
pub(crate) async fn is_verified_gateway_candidate(
    nexus_home: std::path::PathBuf,
    peer: &crate::operator_provenance::PeerCredentialsSummary,
) -> bool {
    use crate::operator_provenance::{extract_script_path_from_process, OsProcessProvenanceProbe};
    use std::path::Path;
    let (Some(pid), Some(uid), Some(script), Some(digest)) =
        (peer.pid, peer.uid, peer.script_path.clone(), peer.script_sha256.clone())
    else { return false };
    if peer.harness_ancestor.is_some() || peer.cgroup_scope.is_some() {
        return false;
    }
    tokio::task::spawn_blocking(move || {
        let probe = OsProcessProvenanceProbe;
        if probe.current_euid() != Some(uid) { return false; }
        let Some(start) = probe.process_start_ticks(pid).filter(|t| *t > 0) else { return false };
        let Ok(process) = probe.inspect_process(pid) else { return false };
        let supervised = process.ppid == Some(std::process::id())
            && super::gateway_supervisor::supervises(pid, start);
        let service = process.cgroup_text.as_deref()
            .is_some_and(|text| gateway_user_service(text, uid));
        if !supervised && !service { return false; }
        let Ok(daemon) = std::env::current_exe().and_then(std::fs::canonicalize) else { return false };
        let Some(runtime) = daemon.parent().and_then(Path::parent) else { return false };
        let Some(node) = probe.process_exe(pid) else { return false };
        if !gateway_node::accepted(runtime, &node, uid, pid) {
            return false;
        }
        let cwd = probe.process_cwd(pid);
        extract_script_path_from_process(&process, cwd.as_deref(), Some(&node)).as_ref() == Some(&script)
            && installed_gateway_script(&nexus_home, runtime, Path::new(&script), &digest)
            && probe.process_start_ticks(pid) == Some(start)
    }).await.unwrap_or(false)
}

/// Check whether `peer_pid` is the verified enabled `mcp.hub` plugin forwarder.
pub(crate) fn is_verified_mcp_hub_peer(
    peer_pid: u32,
    hub_identity: Option<&McpHubPeerIdentity>,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    let Some(id) = hub_identity else {
        return false;
    };
    is_verified_mcp_hub_process(
        peer_pid,
        id.pid,
        id.expected_exe.as_deref(),
        id.systemd_unit.as_deref(),
        probe,
    )
}

/// Decide whether a connection satisfies a structured [`HandleBindingRequirement`] (T-1241).
pub fn verify_handle_binding_for_requirement(
    provenance: &PeerProvenance,
    requirement: &HandleBindingRequirement,
    forwarder_pid: Option<u32>,
    allow_mcp_hub: bool,
    hub_identity: Option<&McpHubPeerIdentity>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<HandleBindingOutcome, HandleBindingDenied> {
    let Some(peer_pid) = peer_pid_for_binding(provenance)? else {
        return Ok(HandleBindingOutcome::Unbound);
    };
    // Linux and Windows ingress supply only the PID that passed the full async check.
    #[cfg(any(target_os = "linux", windows))]
    let verified_gateway = forwarder_pid == Some(peer_pid);
    #[cfg(not(any(target_os = "linux", windows)))]
    let verified_gateway = is_verified_gateway_peer(peer_pid, forwarder_pid, probe);
    if verified_gateway
        || (allow_mcp_hub && is_verified_mcp_hub_peer(peer_pid, hub_identity, probe))
    {
        return Ok(HandleBindingOutcome::Forwarder);
    }
    match requirement {
        HandleBindingRequirement::Unbound => Ok(HandleBindingOutcome::Unbound),
        HandleBindingRequirement::MissingOrStoppedRoot { session_id } => {
            Err(HandleBindingDenied::MissingOrStoppedRoot {
                session_id: session_id.clone(),
            })
        }
        HandleBindingRequirement::LiveRoot {
            root_pid,
            expected_start_ticks,
            auxiliary_roots,
        } => {
            let primary_result =
                verify_single_live_root(peer_pid, *root_pid, *expected_start_ticks, probe);
            if primary_result.is_ok() {
                return Ok(HandleBindingOutcome::Direct);
            }
            for &(aux_pid, aux_start_ticks) in auxiliary_roots {
                if verify_single_live_root(peer_pid, aux_pid, aux_start_ticks, probe).is_ok() {
                    return Ok(HandleBindingOutcome::Direct);
                }
            }
            primary_result.map(|()| HandleBindingOutcome::Direct)
        }
    }
}

pub(crate) fn verify_single_live_root(
    peer_pid: u32,
    root_pid: u32,
    expected_start_ticks: Option<u64>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    if probe.inspect_process(root_pid).is_err() {
        return Err(HandleBindingDenied::BoundRootExited { root_pid });
    }
    if let Some(expected) = expected_start_ticks {
        if let Some(actual) = probe.process_start_ticks(root_pid) {
            if actual != expected {
                return Err(HandleBindingDenied::RootPidReused {
                    root_pid,
                    expected_start_ticks: expected,
                    actual_start_ticks: actual,
                });
            }
        }
    }
    if descends_from(peer_pid, root_pid, probe) {
        Ok(())
    } else {
        Err(HandleBindingDenied::NotDescendant { peer_pid, root_pid })
    }
}

fn verify_handle_binding_inner(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    allow_mcp_hub: bool,
    hub_pid: Option<u32>,
    expected_hub_exe: Option<&std::path::Path>,
    hub_systemd_unit: Option<&str>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    let Some(root_pid) = bound_root else {
        return Ok(());
    };
    // A root that has exited binds nothing: the process the handle was minted for is gone.
    if probe.inspect_process(root_pid).is_err() {
        return Ok(());
    }
    let Some(peer_pid) = peer_pid_for_binding(provenance)? else {
        return Ok(());
    };
    if forwarder_pid == Some(peer_pid)
        || is_gateway_service_process(peer_pid, probe)
        || (allow_mcp_hub
            && is_verified_mcp_hub_process(
                peer_pid,
                hub_pid,
                expected_hub_exe,
                hub_systemd_unit,
                probe,
            ))
        || descends_from(peer_pid, root_pid, probe)
    {
        return Ok(());
    }
    Err(HandleBindingDenied::NotDescendant { peer_pid, root_pid })
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn gateway_installation_accepts_current_runtime_and_rejects_copies() {
    use crate::cli::plugin_registry::{registry_path, sha256_file};
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let runtime = home.join("runtime");
    let package = runtime.join("gateway");
    let script = package.join("scripts/nexus-gateway.mjs");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, b"// installed entrypoint").unwrap();
    let digest = sha256_file(&script).unwrap();
    let registry = serde_json::json!({
        "schemaVersion": 1,
        "plugins": {"gateway": {
            "id": "gateway", "state": "enabled", "installDir": package,
            "stateDir": "gateway-plugin", "installedAt": 1, "updatedAt": 1,
            "manifest": {
                "schemaVersion": 2, "id": "gateway", "package": "@egregore/nexus-gateway",
                "version": "0.0.0", "tier": "privileged", "binary": "scripts/nexus-gateway.mjs",
                "capabilities": ["gateway.remote"], "files": {"scripts/nexus-gateway.mjs": digest}
            }
        }}
    });
    fs::create_dir_all(registry_path(home).parent().unwrap()).unwrap();
    fs::write(registry_path(home), registry.to_string()).unwrap();
    let current = home.join("current");
    std::os::unix::fs::symlink(&runtime, &current).unwrap();
    let entry = current.join("gateway/scripts/nexus-gateway.mjs");
    assert!(installed_gateway_script(home, &runtime, &entry, &digest));
    let copy = home.join("copy.mjs");
    fs::copy(&entry, &copy).unwrap();
    assert!(!installed_gateway_script(home, &runtime, &copy, &digest));
    fs::write(&script, b"// changed").unwrap();
    assert!(!installed_gateway_script(home, &runtime, &entry, &digest));

    let unit = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service";
    assert!(gateway_user_service(unit, 1000));
    assert!(!gateway_user_service(unit, 1001));
    assert!(!gateway_user_service(&format!("{unit}/child.scope"), 1000));
}

#[cfg(any(windows, test))]
pub(super) fn packaged_gateway_paths(
    runtime: &std::path::Path,
    node: &std::path::Path,
    script: &std::path::Path,
) -> bool {
    // Compare to literal paths beneath the canonical running runtime. Never
    // follow an installed link out of the package or trust launch overrides.
    node.is_absolute() && script.is_absolute()
        && node.canonicalize().is_ok_and(|p| p == runtime.join("node-runtime").join("node.exe"))
        && script.canonicalize().is_ok_and(|p| p == runtime.join("gateway").join("scripts").join("gateway-serve.mjs"))
}

#[test]
fn packaged_gateway_requires_both_installed_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let node = root.join("node-runtime/node.exe");
    let script = root.join("gateway/scripts/gateway-serve.mjs");
    let copy = root.join("gateway-serve.mjs");
    for path in [&node, &script, &copy] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"fixture").unwrap();
    }
    assert!(packaged_gateway_paths(&root, &node, &script));
    assert!(!packaged_gateway_paths(&root, &node, &copy));
    assert!(!packaged_gateway_paths(&root, &copy, &script));
}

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
//! Peer pid sources: Linux `SO_PEERCRED` and macOS `LOCAL_PEERPID` both arrive through
//! `UnixStream::peer_cred` as [`PeerProvenance::UnixSocket`]. Windows named pipes expose no pid
//! here yet, so [`PeerProvenance::WindowsNamedPipe`] is an explicit unsupported stub that keeps
//! today's behaviour.

use std::collections::HashSet;

use crate::operator_provenance::{PeerProvenance, ProcessProvenanceProbe};

const MAX_ANCESTOR_DEPTH: usize = 64;

/// Why a bound handle was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleBindingDenied {
    /// The socket peer is not the bound root or one of its descendants.
    NotDescendant { peer_pid: u32, root_pid: u32 },
    /// The connection is a unix socket but the kernel gave no peer pid; a bound handle fails closed.
    MissingPeerPid,
}

impl HandleBindingDenied {
    pub fn message(&self) -> String {
        match self {
            Self::NotDescendant { peer_pid, root_pid } => format!(
                "session handle refused: caller process {peer_pid} is not the process tree Nexus launched for this session (root {root_pid})"
            ),
            Self::MissingPeerPid => {
                "session handle refused: unable to verify the calling process".to_string()
            }
        }
    }
}

/// Peer pid for binding, or `None` when this connection kind has no pid source (in-process tests,
/// Windows named pipes: unsupported stub, today's behaviour).
fn peer_pid_for_binding(provenance: &PeerProvenance) -> Result<Option<u32>, HandleBindingDenied> {
    match provenance {
        PeerProvenance::UnixSocket { pid: Some(pid), .. } => Ok(Some(*pid)),
        PeerProvenance::UnixSocket { pid: None, .. } | PeerProvenance::Missing => {
            Err(HandleBindingDenied::MissingPeerPid)
        }
        PeerProvenance::WindowsNamedPipe { .. }
        | PeerProvenance::CurrentProcess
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
        .is_some_and(|cgroup| cgroup.contains("nexus-gateway.service"))
}

/// The local MCP Hub runs as `nexus-mcp-hub.service`; parse `/proc/<pid>/cgroup` lines and
/// require an exact `nexus-mcp-hub.service` unit segment so non-service `.scope` or spoofed
/// units (e.g. `evil-nexus-mcp-hub.scope`) are never matched.
fn is_mcp_hub_service_cgroup(cgroup: &str) -> bool {
    cgroup.lines().any(|line| {
        let Some((_, path)) = line.rsplit_once(':') else {
            return false;
        };
        path.split('/').any(|seg| seg == "nexus-mcp-hub.service")
    })
}

fn is_mcp_hub_service_process(pid: u32, probe: &dyn ProcessProvenanceProbe) -> bool {
    probe
        .inspect_process(pid)
        .ok()
        .and_then(|snapshot| snapshot.cgroup_text)
        .is_some_and(|cgroup| is_mcp_hub_service_cgroup(&cgroup))
}

/// Pid of the local Gateway process from its registered discovery record, when present.
pub fn gateway_pid(nexus_home: &std::path::Path) -> Option<u32> {
    let bytes = std::fs::read(crate::cli::plugin_registry::gateway_discovery_path(nexus_home)).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    u32::try_from(value.get("pid")?.as_u64()?).ok()
}

/// Returns `true` when `<nexus_home>/mcp-hub/hub.lock` is actively held by a live exclusive flock.
fn is_mcp_hub_lock_held(hub_dir: &std::path::Path) -> bool {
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
    #[cfg(not(unix))]
    {
        let _ = file;
        true
    }
}

/// Pid of the local MCP Hub process from `<nexus_home>/mcp-hub/hub.json`, ONLY when
/// `<nexus_home>/mcp-hub/hub.lock` is actively held by a live hub process.
pub fn mcp_hub_pid(nexus_home: &std::path::Path) -> Option<u32> {
    let hub_dir = nexus_home.join("mcp-hub");
    if !is_mcp_hub_lock_held(&hub_dir) {
        return None;
    }
    let bytes = std::fs::read(hub_dir.join("hub.json")).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    u32::try_from(value.get("pid")?.as_u64()?).ok()
}

fn canonical_or_raw(path: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Verify that `peer_pid` is the live, daemon-managed `nexus mcp-hub` forwarder.
///
/// Admits ONLY:
/// 1. A process in the exact `nexus-mcp-hub.service` systemd unit cgroup, OR
/// 2. The exact PID from `mcp-hub/hub.json` (verified under live `hub.lock`) whose `/proc/<pid>/exe`
///    resolves to the same installed `nexus` binary as the daemon (`expected_exe`) AND whose
///    non-empty `cmdline` has `argv[1] == "mcp-hub"`. Fails closed on empty/unreadable cmdline or
///    unverified exe.
fn is_verified_mcp_hub_process(
    peer_pid: u32,
    hub_pid: Option<u32>,
    expected_exe: Option<&std::path::Path>,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    if is_mcp_hub_service_process(peer_pid, probe) {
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
    if canonical_or_raw(&peer_exe) != canonical_or_raw(expected_exe) {
        return false;
    }
    probe
        .inspect_process(peer_pid)
        .ok()
        .is_some_and(|snapshot| {
            snapshot.cmdline.len() >= 2 && snapshot.cmdline[1] == "mcp-hub"
        })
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
        probe,
    )
}

/// Decide whether a connection may use a handle bound to `bound_root`, additionally admitting the
/// verified local `nexus mcp-hub` forwarder (T-1292).
///
/// Like the local Gateway, `nexus mcp-hub` is a shared daemon-managed process that authenticates
/// callers via per-session `NEXUS_MCP_TOKEN` and holds the local daemon IPC token, so it sits
/// outside any individual agent session's launched `os_pid` tree.
pub fn verify_handle_binding_with_mcp_hub(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    hub_pid: Option<u32>,
    expected_nexus_exe: Option<&std::path::Path>,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), HandleBindingDenied> {
    verify_handle_binding_inner(
        provenance,
        bound_root,
        forwarder_pid,
        true,
        hub_pid,
        expected_nexus_exe,
        probe,
    )
}

fn verify_handle_binding_inner(
    provenance: &PeerProvenance,
    bound_root: Option<u32>,
    forwarder_pid: Option<u32>,
    allow_mcp_hub: bool,
    hub_pid: Option<u32>,
    expected_nexus_exe: Option<&std::path::Path>,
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
            && is_verified_mcp_hub_process(peer_pid, hub_pid, expected_nexus_exe, probe))
        || descends_from(peer_pid, root_pid, probe)
    {
        return Ok(());
    }
    Err(HandleBindingDenied::NotDescendant { peer_pid, root_pid })
}

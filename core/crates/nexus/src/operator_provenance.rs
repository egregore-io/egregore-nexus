//! Fail-closed local-operator provenance classifier for Daemon IPC and CLI ambient fallback.
//!
//! Verifies whether a calling OS process is running inside a managed Nexus agent cgroup scope
//! (any `nexus-<kind>-*.scope` Nexus creates: mux, pty, acp, codex, opencode, hermes, agent, …) or
//! descends from a known AI harness (`claude`, `codex`, `opencode`, `agy`, `antigravity`, `gemini`,
//! `hermes`, or `nexus mux-host`). Both checks fail closed before any `local-operator` authority
//! is granted.

use std::collections::HashSet;

const MAX_ANCESTOR_DEPTH: usize = 64;

/// Every transient scope Nexus creates is `nexus-<kind>-<name>-<pid>-<n>.scope`
/// (nexus-common/nexus-pty `systemd_scope`). Any of them hosts agent code or its descendants, and
/// a descendant that detaches keeps the scope's cgroup, so the rule matches the whole family rather
/// than a list of kinds (a fixed list missed `nexus-acp-*` and `nexus-pty-*`). Nexus services
/// (`nexus-daemon.service`, `nexus-gateway.service`) are units, not scopes, and stay eligible.
const MANAGED_AGENT_SCOPE_PREFIX: &str = "nexus-";
const MANAGED_AGENT_SCOPE_SUFFIX: &str = ".scope";

fn is_managed_agent_scope_segment(segment: &str) -> bool {
    segment.len() > MANAGED_AGENT_SCOPE_PREFIX.len() + MANAGED_AGENT_SCOPE_SUFFIX.len()
        && segment.starts_with(MANAGED_AGENT_SCOPE_PREFIX)
        && segment.ends_with(MANAGED_AGENT_SCOPE_SUFFIX)
}

const DIRECT_HARNESS_NAMES: &[&str] = &[
    "claude",
    "claude-code",
    "claude-agent-acp",
    "claude-agent-ac",
    "codex",
    "codex-acp",
    "opencode",
    "agy",
    "antigravity",
    "gemini",
    "hermes",
];

/// Provenance of a caller attempting to act as `local-operator`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerProvenance {
    /// Connected over a Unix domain socket with kernel `SO_PEERCRED`.
    UnixSocket { pid: Option<u32>, uid: Option<u32> },
    /// Connected over a Windows named pipe with `GetNamedPipeClientProcessId`.
    WindowsNamedPipe { pid: Option<u32> },
    /// Current CLI process checking its own OS provenance before falling back to `local-operator`.
    CurrentProcess,
    /// Socket/pipe peer credentials could not be obtained from the OS; always fails closed.
    Missing,
    /// Platform without peer-PID provenance support (e.g. Windows named pipe without PID lookup).
    Unknown,
    /// Non-socket in-process unit test entrypoint (`daemon_ipc::handle_request`).
    /// Never constructed by any socket or named-pipe listener.
    InProcessTest,
}

/// Reason a caller was refused implicit `local-operator` authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorDeniedReason {
    ManagedAgentScope(String),
    HarnessAncestor(String),
    MissingPeerProvenance,
    PeerUidMismatch { peer_uid: u32, daemon_uid: u32 },
}

impl OperatorDeniedReason {
    /// Actionable user-facing refusal message.
    pub fn message(&self) -> String {
        match self {
            Self::ManagedAgentScope(scope) => format!(
                "operator authority refused: caller is running inside a managed Nexus agent scope ({scope}) without agent credentials; restore agent credentials or run from the operator's own terminal"
            ),
            Self::HarnessAncestor(name) => format!(
                "operator authority refused: caller is running under AI harness '{name}' without agent credentials; adopt this session ('nexus adopt') or launch it through Nexus with its own agent credential"
            ),
            Self::MissingPeerProvenance => {
                "operator authority refused: unable to verify socket peer credentials".to_string()
            }
            Self::PeerUidMismatch {
                peer_uid,
                daemon_uid,
            } => format!(
                "operator authority refused: socket peer uid ({peer_uid}) does not match daemon uid ({daemon_uid})"
            ),
        }
    }
}

/// Snapshot of a single OS process inspected during provenance verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSnapshot {
    pub pid: u32,
    pub ppid: Option<u32>,
    pub comm: Option<String>,
    pub cmdline: Vec<String>,
    pub cgroup_text: Option<String>,
}

/// Abstraction over OS process inspection so unit and socket tests can inject synthetic process
/// trees and cgroup contents without needing root or systemd.
pub trait ProcessProvenanceProbe: Send + Sync {
    fn current_euid(&self) -> Option<u32>;
    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String>;
    /// Resolve the executable path of `pid` (e.g. `/proc/<pid>/exe` on Linux).
    fn process_exe(&self, _pid: u32) -> Option<std::path::PathBuf> {
        None
    }
}

/// Default OS-backed provenance probe (`/proc` on Linux, `ps` on macOS, safe fallback elsewhere).
#[derive(Debug, Default, Clone, Copy)]
pub struct OsProcessProvenanceProbe;

impl ProcessProvenanceProbe for OsProcessProvenanceProbe {
    fn current_euid(&self) -> Option<u32> {
        #[cfg(unix)]
        {
            // SAFETY: `geteuid()` is always safe to call on Unix.
            Some(unsafe { libc::geteuid() })
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        inspect_os_process(pid)
    }

    fn process_exe(&self, pid: u32) -> Option<std::path::PathBuf> {
        #[cfg(target_os = "linux")]
        {
            if pid == 0 {
                return None;
            }
            std::fs::read_link(format!("/proc/{pid}/exe")).ok()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            None
        }
    }
}

#[cfg(target_os = "linux")]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .map_err(|e| format!("read /proc/{pid}/stat: {e}"))?;
    let (comm, ppid) = parse_proc_stat_comm_and_ppid(&stat)
        .ok_or_else(|| format!("malformed /proc/{pid}/stat"))?;
    let cmdline = match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(bytes) => parse_proc_cmdline(&bytes),
        Err(e) => return Err(format!("read /proc/{pid}/cmdline: {e}")),
    };
    let cgroup_text = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .map_err(|e| format!("read /proc/{pid}/cgroup: {e}"))?;
    Ok(ProcessSnapshot {
        pid,
        ppid: Some(ppid),
        comm: Some(comm),
        cmdline,
        cgroup_text: Some(cgroup_text),
    })
}

#[cfg(target_os = "macos")]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    let header = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "ppid=,comm="])
        .output()
        .map_err(|e| format!("run ps for pid {pid}: {e}"))?;
    if !header.status.success() {
        return Err(format!("ps exited with {} for pid {pid}", header.status));
    }
    let header_str = String::from_utf8_lossy(&header.stdout);
    let trimmed = header_str.trim();
    if trimmed.is_empty() {
        return Err(format!("process {pid} not found in ps"));
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let ppid = parts
        .next()
        .and_then(|s| s.trim().parse::<u32>().ok());
    let comm = parts
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let args_out = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "args="])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| {
            String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    Ok(ProcessSnapshot {
        pid,
        ppid,
        comm,
        cmdline: args_out,
        cgroup_text: None,
    })
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    Ok(ProcessSnapshot {
        pid,
        ppid: None,
        comm: None,
        cmdline: Vec::new(),
        cgroup_text: None,
    })
}

/// Check whether the current CLI process is eligible for implicit `local-operator` fallback.
pub fn check_current_process_operator_eligibility() -> Result<(), OperatorDeniedReason> {
    verify_operator_provenance(&PeerProvenance::CurrentProcess)
}

/// Verify operator provenance for a socket peer or current process using the real OS probe.
pub fn verify_operator_provenance(provenance: &PeerProvenance) -> Result<(), OperatorDeniedReason> {
    verify_operator_provenance_with_probe(provenance, &OsProcessProvenanceProbe)
}

/// Verify operator provenance using an explicit [`ProcessProvenanceProbe`].
pub fn verify_operator_provenance_with_probe(
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), OperatorDeniedReason> {
    match provenance {
        PeerProvenance::InProcessTest | PeerProvenance::Unknown => Ok(()),
        PeerProvenance::Missing => Err(OperatorDeniedReason::MissingPeerProvenance),
        PeerProvenance::UnixSocket { pid, uid } => {
            let Some(peer_uid) = *uid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            if let Some(daemon_uid) = probe.current_euid() {
                if peer_uid != daemon_uid {
                    return Err(OperatorDeniedReason::PeerUidMismatch {
                        peer_uid,
                        daemon_uid,
                    });
                }
            }
            let Some(peer_pid) = *pid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            verify_pid_operator_eligibility_with_probe(peer_pid, probe)
        }
        PeerProvenance::WindowsNamedPipe { pid } => {
            let Some(peer_pid) = *pid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            verify_pid_operator_eligibility_with_probe(peer_pid, probe)
        }
        PeerProvenance::CurrentProcess => {
            verify_pid_operator_eligibility_with_probe(std::process::id(), probe)
        }
    }
}

/// Check a specific OS PID's cgroup and ancestor chain using the default OS probe.
pub fn check_peer_operator_eligibility(pid: u32) -> Result<(), OperatorDeniedReason> {
    verify_pid_operator_eligibility_with_probe(pid, &OsProcessProvenanceProbe)
}

/// Check a specific OS PID's cgroup and ancestor chain using an explicit probe.
pub fn verify_pid_operator_eligibility_with_probe(
    pid: u32,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), OperatorDeniedReason> {
    let start = probe
        .inspect_process(pid)
        .map_err(|_| OperatorDeniedReason::MissingPeerProvenance)?;

    if let Some(cgroup) = start.cgroup_text.as_deref() {
        if let Some(scope) = classify_managed_scope_from_cgroup(cgroup) {
            return Err(OperatorDeniedReason::ManagedAgentScope(scope));
        }
    }

    if let Some(harness) = classify_process_harness(start.comm.as_deref(), &start.cmdline) {
        return Err(OperatorDeniedReason::HarnessAncestor(harness));
    }

    let mut visited = HashSet::new();
    visited.insert(start.pid);

    let mut next_pid = start.ppid;
    for _ in 1..MAX_ANCESTOR_DEPTH {
        let Some(cur_pid) = next_pid else {
            break;
        };
        if cur_pid == 0 || !visited.insert(cur_pid) {
            break;
        }
        let Ok(snapshot) = probe.inspect_process(cur_pid) else {
            // An intermediate ancestor may exit mid-walk; stop cleanly once the peer itself
            // was already verified.
            break;
        };
        if let Some(harness) = classify_process_harness(snapshot.comm.as_deref(), &snapshot.cmdline)
        {
            return Err(OperatorDeniedReason::HarnessAncestor(harness));
        }
        if cur_pid == 1 {
            break;
        }
        next_pid = snapshot.ppid;
    }

    Ok(())
}

/// Parse Linux `/proc/<pid>/stat` into `(comm, ppid)`.
pub fn parse_proc_stat_comm_and_ppid(stat: &str) -> Option<(String, u32)> {
    let open = stat.find('(')?;
    let close = stat.rfind(") ")?;
    if close <= open {
        return None;
    }
    let comm = stat[open + 1..close].to_string();
    let after = stat.get(close + 2..)?;
    let mut fields = after.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    Some((comm, ppid))
}

/// Parse NUL-delimited `/proc/<pid>/cmdline` bytes into an argument list.
pub fn parse_proc_cmdline(bytes: &[u8]) -> Vec<String> {
    let mut args: Vec<String> = bytes
        .split(|&b| b == 0)
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect();
    while args.last().is_some_and(String::is_empty) {
        args.pop();
    }
    args
}

/// Inspect Linux `/proc/<pid>/cgroup` v1/v2 lines for a managed Nexus agent scope segment.
pub fn classify_managed_scope_from_cgroup(cgroup_text: &str) -> Option<String> {
    for line in cgroup_text.lines() {
        let trimmed_line = line.trim();
        if trimmed_line.is_empty() {
            continue;
        }
        let mut parts = trimmed_line.splitn(3, ':');
        let _id = parts.next();
        let _controllers = parts.next();
        let Some(path) = parts.next() else {
            continue;
        };
        for segment in path.split('/') {
            let segment = segment.trim();
            if segment.is_empty() {
                continue;
            }
            if is_managed_agent_scope_segment(segment) {
                return Some(segment.to_string());
            }
        }
    }
    None
}

/// Classify whether a process (`comm` and `cmdline`) is a known AI harness or `nexus mux-host`.
pub fn classify_process_harness(comm: Option<&str>, cmdline: &[String]) -> Option<String> {
    let first_argv_base = cmdline.first().map(|s| normalized_exec_basename(s));
    let comm_base = comm.map(normalized_exec_basename);

    if first_argv_base.as_deref() == Some("nexus") || comm_base.as_deref() == Some("nexus") {
        if cmdline.get(1).map(|s| s.trim()) == Some("mux-host") {
            return Some("nexus mux-host".to_string());
        }
    }

    if let Some(base) = first_argv_base.as_deref() {
        if DIRECT_HARNESS_NAMES.contains(&base) {
            return Some(base.to_string());
        }
    }
    if let Some(base) = comm_base.as_deref() {
        if DIRECT_HARNESS_NAMES.contains(&base) {
            return Some(base.to_string());
        }
    }

    let launcher = first_argv_base
        .as_deref()
        .filter(|base| is_runtime_launcher(base))
        .or_else(|| comm_base.as_deref().filter(|base| is_runtime_launcher(base)));

    if launcher.is_some() {
        for arg in cmdline.iter().skip(1) {
            if arg.starts_with('-') {
                continue;
            }
            let lower = arg.to_ascii_lowercase();
            if lower.contains("@anthropic-ai/claude-code") {
                return Some("claude".to_string());
            }
            if lower.contains("claude-code") {
                return Some("claude-code".to_string());
            }
            if lower.contains("codex") {
                return Some("codex".to_string());
            }
            if lower.contains("opencode") {
                return Some("opencode".to_string());
            }
            if lower.contains("antigravity") {
                return Some("antigravity".to_string());
            }
            if lower.contains("hermes") {
                return Some("hermes".to_string());
            }
            if lower.contains("gemini-cli") {
                return Some("gemini".to_string());
            }
        }
    }

    None
}

fn is_runtime_launcher(basename: &str) -> bool {
    matches!(
        basename,
        "node" | "nodejs" | "bun" | "deno" | "npx" | "pnpx" | "uvx" | "python"
    ) || basename.starts_with("python3")
}

fn normalized_exec_basename(raw: &str) -> String {
    let after_slash = raw.rsplit(['/', '\\']).next().unwrap_or(raw);
    let lower = after_slash.trim().to_ascii_lowercase();
    lower.strip_suffix(".exe").unwrap_or(&lower).to_string()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    struct MockProbe {
        euid: Option<u32>,
        procs: HashMap<u32, ProcessSnapshot>,
    }

    impl ProcessProvenanceProbe for MockProbe {
        fn current_euid(&self) -> Option<u32> {
            self.euid
        }

        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            self.procs
                .get(&pid)
                .cloned()
                .ok_or_else(|| format!("missing mock pid {pid}"))
        }
    }

    #[test]
    fn cgroup_classifier_rejects_managed_agent_scopes_and_allows_gateway_and_terminals() {
        assert_eq!(
            classify_managed_scope_from_cgroup(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mux-s_triage-1538-5.scope\n"
            )
            .as_deref(),
            Some("nexus-mux-s_triage-1538-5.scope")
        );
        for prefix in [
            "nexus-codex-s_1-100-1.scope",
            "nexus-opencode-s_2-200-1.scope",
            "nexus-hermes-s_3-300-1.scope",
            "nexus-agent-s_4-400-1.scope",
        ] {
            let legacy_cgroup = format!("12:memory:/user.slice/app.slice/{prefix}\n");
            assert_eq!(
                classify_managed_scope_from_cgroup(&legacy_cgroup).as_deref(),
                Some(prefix)
            );
        }

        for allowed in [
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n",
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n",
            "0::/user.slice/user-1000.slice/session-2.scope\n",
            "0::/system.slice/buildbox-runner.service\n",
        ] {
            assert_eq!(classify_managed_scope_from_cgroup(allowed), None, "{allowed}");
        }
    }

    #[test]
    fn proc_stat_and_cmdline_parsing_handles_spaces_in_comm() {
        let stat = "4210 (Web Content (1)) S 1414 4210 1414 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 12345 0 0";
        assert_eq!(
            parse_proc_stat_comm_and_ppid(stat),
            Some(("Web Content (1)".to_string(), 1414))
        );
        assert_eq!(
            parse_proc_cmdline(b"/usr/local/bin/nexus\0whoami\0\0"),
            vec!["/usr/local/bin/nexus".to_string(), "whoami".to_string()]
        );
    }

    #[test]
    fn process_harness_classifier_matches_harnesses_and_mux_host_only() {
        assert_eq!(
            classify_process_harness(Some("claude"), &["/usr/bin/claude".into()]).as_deref(),
            Some("claude")
        );
        assert_eq!(
            classify_process_harness(Some("Codex.exe"), &[]).as_deref(),
            Some("codex")
        );
        assert_eq!(
            classify_process_harness(
                Some("node"),
                &[
                    "node".into(),
                    "/home/user/.npm/_npx/123/node_modules/@anthropic-ai/claude-code/cli.js".into(),
                ],
            )
            .as_deref(),
            Some("claude")
        );
        assert_eq!(
            classify_process_harness(
                Some("python3.12"),
                &["python3".into(), "-m".into(), "hermes_agent".into()],
            )
            .as_deref(),
            Some("hermes")
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "mux-host".into(), "--spec".into(), "/tmp/s.json".into()],
            )
            .as_deref(),
            Some("nexus mux-host")
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "whoami".into()],
            ),
            None
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "daemon".into(), "run".into()],
            ),
            None
        );
    }

    #[test]
    fn ancestry_walk_denies_harness_in_kitty_and_allows_clean_terminal_chain() {
        let mut procs = HashMap::new();
        procs.insert(
            1,
            ProcessSnapshot {
                pid: 1,
                ppid: Some(0),
                comm: Some("systemd".into()),
                cmdline: vec!["/sbin/init".into()],
                cgroup_text: Some("0::/init.scope\n".into()),
            },
        );
        procs.insert(
            100,
            ProcessSnapshot {
                pid: 100,
                ppid: Some(1),
                comm: Some("kitty".into()),
                cmdline: vec!["/usr/bin/kitty".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            101,
            ProcessSnapshot {
                pid: 101,
                ppid: Some(100),
                comm: Some("tmux".into()),
                cmdline: vec!["tmux".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            102,
            ProcessSnapshot {
                pid: 102,
                ppid: Some(101),
                comm: Some("zsh".into()),
                cmdline: vec!["-zsh".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            103,
            ProcessSnapshot {
                pid: 103,
                ppid: Some(102),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            200,
            ProcessSnapshot {
                pid: 200,
                ppid: Some(102),
                comm: Some("claude".into()),
                cmdline: vec!["claude".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            201,
            ProcessSnapshot {
                pid: 201,
                ppid: Some(200),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            300,
            ProcessSnapshot {
                pid: 300,
                ppid: Some(1),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/nexus-mux-s_triage-1538-5.scope\n".into()),
            },
        );

        let probe = MockProbe {
            euid: Some(1000),
            procs,
        };

        assert_eq!(
            verify_operator_provenance_with_probe(
                &PeerProvenance::UnixSocket {
                    pid: Some(103),
                    uid: Some(1000),
                },
                &probe,
            ),
            Ok(())
        );

        let denied_harness = verify_operator_provenance_with_probe(
            &PeerProvenance::UnixSocket {
                pid: Some(201),
                uid: Some(1000),
            },
            &probe,
        )
        .unwrap_err();
        assert_eq!(
            denied_harness,
            OperatorDeniedReason::HarnessAncestor("claude".into())
        );
        assert!(denied_harness.message().contains("nexus adopt"));

        let denied_scope = verify_operator_provenance_with_probe(
            &PeerProvenance::UnixSocket {
                pid: Some(300),
                uid: Some(1000),
            },
            &probe,
        )
        .unwrap_err();
        assert_eq!(
            denied_scope,
            OperatorDeniedReason::ManagedAgentScope("nexus-mux-s_triage-1538-5.scope".into())
        );

        assert_eq!(
            verify_operator_provenance_with_probe(&PeerProvenance::Missing, &probe),
            Err(OperatorDeniedReason::MissingPeerProvenance)
        );
        assert_eq!(
            verify_operator_provenance_with_probe(
                &PeerProvenance::UnixSocket {
                    pid: Some(103),
                    uid: Some(1001),
                },
                &probe,
            ),
            Err(OperatorDeniedReason::PeerUidMismatch {
                peer_uid: 1001,
                daemon_uid: 1000,
            })
        );
    }

    #[test]
    fn ancestry_walk_guards_against_cycles() {
        let mut procs = HashMap::new();
        procs.insert(
            50,
            ProcessSnapshot {
                pid: 50,
                ppid: Some(51),
                comm: Some("zsh".into()),
                cmdline: vec!["zsh".into()],
                cgroup_text: Some("0::/user.slice/session-1.scope\n".into()),
            },
        );
        procs.insert(
            51,
            ProcessSnapshot {
                pid: 51,
                ppid: Some(50),
                comm: Some("tmux".into()),
                cmdline: vec!["tmux".into()],
                cgroup_text: Some("0::/user.slice/session-1.scope\n".into()),
            },
        );
        let probe = MockProbe {
            euid: Some(1000),
            procs,
        };
        assert_eq!(
            verify_pid_operator_eligibility_with_probe(50, &probe),
            Ok(())
        );
    }
}

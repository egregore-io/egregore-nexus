//! A registered native CLI command inherits the foreground job of the Nexus CLI.
use super::{calling_plugin, live_command, AppState};
use crate::cli::external_subcommand::resolve_manifest_plugin_command;
use crate::operator_provenance::{
    classify_interactive_shell, compute_file_sha256, PeerCredentialsSummary, PeerProvenance,
    ProcessProvenanceProbe,
};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Debug, PartialEq, Eq)]
struct Chain {
    command: String,
    plugin: PathBuf,
    cli: u32,
    shell: u32,
    starts: [u64; 3],
}

fn chain(
    creds: &PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
    nexus: &Path,
) -> Option<Chain> {
    if creds.uid? != probe.current_euid()?
        || creds.systemd_unit.is_some()
        || creds.harness_ancestor.is_some()
        || creds.cgroup_scope.is_some()
    {
        return None;
    }
    let pid = creds.pid?;
    let cli = creds.parent_pid?;
    let child = probe.inspect_process(pid).ok()?;
    if child.ppid? != cli || probe.process_exe(cli)? != nexus {
        return None;
    }
    let parent = probe.inspect_process(cli).ok()?;
    let command = parent.cmdline.get(1)?;
    if !matches!(
        command.as_str(),
        "accounts" | "identities" | "proxy" | "mcp-hub"
    ) || child.cmdline.get(1..)? != &parent.cmdline[2..]
    {
        return None;
    }
    let shell = parent.ppid?;
    let tty = probe.process_tty(pid)?;
    let terminal = probe.process_tty(shell)?;
    if !tty.is_foreground()
        || probe.process_tty(cli)? != tty
        || terminal.tty_nr != tty.tty_nr
        || terminal.tpgid != tty.tpgid
    {
        return None;
    }
    let sh = probe.inspect_process(shell).ok()?;
    let exe = probe.process_exe(shell)?;
    let name = exe.file_name()?.to_str()?;
    if !matches!(exe.parent()?.to_str()?, "/bin" | "/usr/bin")
        || !classify_interactive_shell(Some(name), &[name.to_owned()])
        || !classify_interactive_shell(sh.comm.as_deref(), &sh.cmdline)
    {
        return None;
    }
    let starts = [
        probe.process_start_ticks(pid)?,
        probe.process_start_ticks(cli)?,
        probe.process_start_ticks(shell)?,
    ];
    if starts.contains(&0) {
        return None;
    }
    Some(Chain {
        command: command.clone(),
        plugin: probe.process_exe(pid)?,
        cli,
        shell,
        starts,
    })
}

fn image(path: impl AsRef<Path>) -> Option<(u64, u64)> {
    let m = fs::metadata(path).ok()?;
    Some((m.dev(), m.ino()))
}

pub(super) async fn verified(
    state: &AppState,
    home: &Path,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
    creds: &PeerCredentialsSummary,
) -> Option<()> {
    let pid = creds.pid?;
    let nexus = std::env::current_exe().ok()?;
    let before = chain(creds, probe, &nexus)?;
    if calling_plugin(state, provenance, probe).is_some()
        || !matches!(
            state
                .session_key_proofs
                .find_unique_session_by_peer_ancestry(pid, probe),
            Ok(None)
        )
    {
        return None;
    }
    live_command::require_unmanaged(state, pid, probe, "plugin command")
        .await
        .ok()?;
    let home = home.to_owned();
    let command = before.command.clone();
    let resolved = tokio::task::spawn_blocking(move || {
        resolve_manifest_plugin_command(&home, &command)
            .ok()
            .flatten()
    })
    .await
    .ok()??;
    let (active, digest) = state.plugin_manager.active_program(&before.command)?;
    let binary = resolved.binary.canonicalize().ok()?;
    // The CLI must be the daemon's very same executable image, not a hash-equivalent copy.
    let daemon = image("/proc/self/exe")?;
    if resolved.plugin_id != before.command
        || binary != before.plugin
        || image(format!("/proc/{}/exe", before.cli))? != daemon
        || image(&nexus)? != daemon
        || image(format!("/proc/{pid}/exe"))? != image(&binary)?
        || !compute_file_sha256(&binary)?.eq_ignore_ascii_case(&digest)
        || !compute_file_sha256(&active)?.eq_ignore_ascii_case(&digest)
        || chain(creds, probe, &nexus)? != before
    {
        return None;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator_provenance::{extract_peer_credentials, ProcessSnapshot, ProcessTtyInfo};

    struct Job<'a> {
        command: &'a str,
        case: &'a str,
    }

    impl ProcessProvenanceProbe for Job<'_> {
        fn current_euid(&self) -> Option<u32> {
            Some(1000)
        }
        fn process_start_ticks(&self, pid: u32) -> Option<u64> {
            Some(pid.into())
        }
        fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
            Some(ProcessTtyInfo {
                tty_nr: if self.case == "detached" { 0 } else { 42 },
                pgrp: if pid == 10 { 10 } else { 11 },
                tpgid: 11,
            })
        }
        fn process_exe(&self, pid: u32) -> Option<PathBuf> {
            Some(match pid {
                10 => "/usr/bin/bash".into(),
                11 if self.case == "copy" => "/tmp/nexus".into(),
                11 => "/opt/nexus".into(),
                12 => format!("/plugins/nexus-{}", self.command).into(),
                _ => return None,
            })
        }
        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            let args = match pid {
                9 if self.case == "agent" => vec!["claude"],
                10 if self.case == "script" => vec!["bash", "-c", "nexus"],
                10 => vec!["bash", "-i"],
                11 => vec!["nexus", self.command, "list"],
                12 => vec![
                    "plugin",
                    if self.case == "mismatch" {
                        "other"
                    } else {
                        "list"
                    },
                ],
                _ => return Err("end".into()),
            };
            Ok(ProcessSnapshot {
                pid,
                ppid: Some(pid - 1),
                comm: Some(args[0].into()),
                cmdline: args.into_iter().map(str::to_string).collect(),
                cgroup_text: None,
            })
        }
    }

    fn check(command: &str) {
        for case in ["person", "script", "agent", "copy", "detached", "mismatch"] {
            let job = Job { command, case };
            let creds = extract_peer_credentials(
                &PeerProvenance::UnixSocket {
                    pid: Some(12),
                    uid: Some(1000),
                },
                &job,
            );
            assert_eq!(
                chain(&creds, &job, Path::new("/opt/nexus")).is_some(),
                case == "person",
                "{command} {case}"
            );
        }
    }

    #[test]
    fn accounts() {
        check("accounts");
    }
    #[test]
    fn identities() {
        check("identities");
    }
    #[test]
    fn proxy() {
        check("proxy");
    }
    #[test]
    fn mcp_hub() {
        check("mcp-hub");
    }
}

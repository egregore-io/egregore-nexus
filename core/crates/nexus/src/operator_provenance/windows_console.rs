//! Who sits at a Windows console. Windows has no controlling terminal to ask, so the arguments of
//! the shell and all of its parents decide together. What is not known here is not a person.

use super::{
    classify_interactive_shell, normalized_exec_basename, ProcessProvenanceProbe, ProcessSnapshot,
    INTERACTIVE_SHELL_NAMES, MAX_ANCESTOR_DEPTH,
};

/// Programs a person opens a shell in, and the desktop itself.
const TERMINALS: &[&str] = &[
    "windowsterminal",
    "openconsole",
    "conhost",
    "mintty",
    "alacritty",
    "wezterm-gui",
    "code",
    "code - insiders",
];
#[cfg(windows)]
pub(crate) fn shell_pid() -> Option<u32> {
    use windows_sys::Win32::UI::WindowsAndMessaging::{GetShellWindow, GetWindowThreadProcessId};
    // SAFETY: GetShellWindow returns a borrowed HWND. The output lives through the call.
    let shell = unsafe { GetShellWindow() };
    if shell.is_null() {
        return None;
    }
    let mut pid = 0;
    // SAFETY: pid is writable and a stale window yields zero.
    let thread = unsafe { GetWindowThreadProcessId(shell, &mut pid) };
    (thread != 0 && pid != 0).then_some(pid)
}

fn program(snapshot: &ProcessSnapshot) -> Option<String> {
    snapshot.comm.as_deref().map(normalized_exec_basename)
}

fn is_shell(name: &str) -> bool {
    matches!(name, "cmd" | "powershell") || INTERACTIVE_SHELL_NAMES.contains(&name)
}

/// `cmd` also takes its switches joined, such as `/d/c`. Only switches that start nothing pass.
fn cmd_waits(args: &[String]) -> bool {
    args.iter().all(|arg| {
        arg.strip_prefix('/').is_some_and(|switches| {
            switches.to_ascii_lowercase().split('/').all(|switch| {
                matches!(switch, "s" | "q" | "d" | "a" | "u")
                    || ["t:", "e:", "f:", "v:"]
                        .iter()
                        .any(|known| switch.starts_with(known))
            })
        })
    })
}

/// PowerShell takes every switch shortened, so only the known harmless ones pass. Staying open
/// after a command (`-NoExit -Command`) does not show that a person typed what comes next.
fn powershell_waits(args: &[String]) -> bool {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let Some(switch) = arg.strip_prefix(['-', '/']).map(str::to_ascii_lowercase) else {
            return false;
        };
        let short_for =
            |name: &str, least: usize| switch.len() >= least && name.starts_with(&switch);
        if short_for("nologo", 3)
            || short_for("noprofile", 3)
            || short_for("noexit", 3)
            || short_for("login", 1)
        {
            continue;
        }
        if switch == "ep"
            || switch == "wd"
            || short_for("executionpolicy", 2)
            || short_for("workingdirectory", 2)
        {
            if args.next().is_none() {
                return false;
            }
        } else {
            return false;
        }
    }
    true
}

/// It was opened without a command and waits for what the person types.
fn waits(name: &str, pid: u32, probe: &dyn ProcessProvenanceProbe) -> bool {
    let Some(args) = probe.shell_arguments(pid) else {
        return false;
    };
    let Some(rest) = args.get(1..) else {
        return false;
    };
    match name {
        "cmd" => cmd_waits(rest),
        "powershell" | "pwsh" => powershell_waits(rest),
        _ => classify_interactive_shell(Some(name), &args),
    }
}

pub(super) fn older_than(
    parent: &ProcessSnapshot,
    child: &ProcessSnapshot,
    probe: &dyn ProcessProvenanceProbe,
) -> bool {
    matches!((probe.process_start_ticks(parent.pid), probe.process_start_ticks(child.pid)),
        (Some(p), Some(c)) if p > 0 && p < c)
}

/// A terminal can outlive its launcher. Only the current desktop shell ends the walk.
pub(super) fn person_sits_at(shell: &ProcessSnapshot, probe: &dyn ProcessProvenanceProbe) -> bool {
    let Some(desktop) = probe.desktop_shell_pid().filter(|pid| *pid != 0) else {
        return false;
    };
    let mut below = shell.clone();
    for depth in 0..MAX_ANCESTOR_DEPTH {
        let Some(name) = program(&below) else {
            return false;
        };
        if below.pid == desktop {
            return depth > 0 && name == "explorer" && probe.desktop_shell_pid() == Some(desktop);
        }
        if is_shell(&name) {
            if !waits(&name, below.pid, probe) {
                return false;
            }
        } else if depth == 0 || !TERMINALS.contains(&name.as_str()) {
            return false;
        }
        let Some(pid) = below.ppid.filter(|pid| *pid != 0) else {
            return false;
        };
        let Ok(parent) = probe.inspect_process(pid) else {
            return false;
        };
        if parent.pid != pid || !older_than(&parent, &below, probe) {
            return false;
        }
        below = parent;
    }
    false
}

pub(crate) fn verified_windows_console(peer: &super::PeerCredentialsSummary) -> bool {
    peer.pid.is_some_and(|pid| pid != 0)
        && peer.parent_is_interactive_shell == Some(true)
        && peer.harness_ancestor.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::process_identity::check_operator_tty_reason;
    use crate::operator_provenance::{extract_peer_credentials, PeerProvenance};
    use std::collections::HashMap;

    /// From the shell upwards; each program started before the one below it.
    struct Chain(HashMap<u32, (ProcessSnapshot, Vec<String>, u64)>);

    impl ProcessProvenanceProbe for Chain {
        fn current_euid(&self) -> Option<u32> {
            None
        }
        fn has_windows_consoles(&self) -> bool {
            true
        }
        fn desktop_shell_pid(&self) -> Option<u32> {
            self.0.keys().max().copied()
        }
        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            self.0
                .get(&pid)
                .map(|found| found.0.clone())
                .ok_or_else(|| "ended".to_string())
        }
        fn process_start_ticks(&self, pid: u32) -> Option<u64> {
            self.0.get(&pid).map(|found| found.2)
        }
        fn shell_arguments(&self, pid: u32) -> Option<Vec<String>> {
            self.0.get(&pid).map(|found| found.1.clone())
        }
    }

    fn chain(programs: &[&[&str]]) -> Chain {
        let procs = (10u32..).zip(programs).map(|(pid, args)| {
            let args: Vec<String> = args.iter().map(ToString::to_string).collect();
            let snapshot = ProcessSnapshot {
                pid,
                ppid: Some(pid + 1),
                comm: Some(args[0].clone()),
                // What Windows tells about every process: its program, and no arguments.
                cmdline: vec![args[0].clone()],
                cgroup_text: None,
            };
            (pid, (snapshot, args, 1000 - u64::from(pid)))
        });
        Chain(procs.collect())
    }

    fn person(programs: &[&[&str]]) -> bool {
        let probe = chain(programs);
        person_sits_at(&probe.inspect_process(10).unwrap(), &probe)
    }

    #[test]
    fn direct_launch_needs_positive_console_proof() {
        let peer = PeerProvenance::WindowsNamedPipe { pid: Some(10) };
        let fixture = chain(&[&["nexus.exe"], &["powershell.exe"], &["explorer.exe"]]);
        let mut creds = extract_peer_credentials(&peer, &fixture);
        assert!(verified_windows_console(&creds));
        creds.harness_ancestor = Some("opencode".into());
        assert!(!verified_windows_console(&creds));
        assert!(!verified_windows_console(&Default::default()));
        let tool = chain(&[
            &["nexus.exe"],
            &["cmd.exe", "/c", "step.cmd"],
            &["conhost.exe"],
            &["opencode.exe"],
            &["powershell.exe"],
            &["explorer.exe"],
        ]);
        assert!(!verified_windows_console(&extract_peer_credentials(
            &peer, &tool
        )));
    }

    #[test]
    fn incomplete_console_evidence_refuses_launch() {
        let peer = PeerProvenance::WindowsNamedPipe { pid: Some(10) };
        let fixture = || {
            chain(&[
                &["nexus.exe"],
                &["cmd.exe"],
                &["conhost.exe"],
                &["explorer.exe"],
            ])
        };
        let refused = |probe: &Chain| {
            assert_eq!(
                extract_peer_credentials(&peer, probe).parent_is_interactive_shell,
                Some(false)
            )
        };
        let mut probe = fixture();
        probe.0.remove(&12);
        refused(&probe);
        let mut probe = fixture();
        probe.0.get_mut(&11).unwrap().1.clear();
        refused(&probe);
        for pid in 11..=13 {
            let mut probe = fixture();
            probe.0.get_mut(&pid).unwrap().2 = 1001 - u64::from(pid);
            refused(&probe);
        }
    }

    #[test]
    fn the_operator_check_asks_the_windows_rule() {
        let refused = |programs: &[&[&str]]| {
            let peer = PeerProvenance::WindowsNamedPipe { pid: Some(10) };
            check_operator_tty_reason(&extract_peer_credentials(&peer, &chain(programs)))
        };
        let desktop: &[&str] = &["explorer.exe"];
        assert_eq!(refused(&[&["nexus.exe"], &["cmd.exe"], desktop]), None);
        for programs in [
            &[&["nexus.exe"][..], &["cmd.exe", "/c", "x.cmd"], desktop][..],
            &[&["nexus.exe"], &["cmd.exe"], &["node.exe"], desktop],
            &[&["nexus.exe"]],
        ] {
            assert_eq!(
                refused(programs),
                Some("non_interactive_shell_parent"),
                "{programs:?}"
            );
        }
    }

    #[test]
    fn a_console_opened_by_a_person_counts_and_a_script_or_an_agent_does_not() {
        let desktop: &[&str] = &["explorer.exe"];
        let vscode_start = [
            "powershell.exe",
            "-noexit",
            "-command",
            "try { . \"shellIntegration.ps1\" } catch {}",
        ];
        for programs in [
            &[&["CMD.EXE"][..], desktop][..],
            &[&["cmd", "/D/Q"], desktop],
            &[&["powershell.exe"], desktop],
            &[
                &["pwsh.exe", "-NoLogo", "-ep", "RemoteSigned"],
                &["WindowsTerminal.exe"],
                desktop,
            ],
            // A shell inside of a shell, and the terminal of an editor.
            &[&["cmd.exe"], &["powershell.exe"], desktop],
            &[&["cmd.exe"], &["Code.exe"], &["Code.exe"], desktop],
            &[&["bash.exe", "--login", "-i"], &["mintty.exe"], desktop],
        ] {
            assert!(person(programs), "{programs:?}");
        }
        for programs in [
            &[&["cmd.exe"][..], &["WindowsTerminal.exe"], &["svchost.exe"]][..],
            &[&["cmd.exe"], &["conhost.exe"]],
            &[
                &["cmd.exe"],
                &["conhost.exe"],
                &["powershell.exe", "-c", "x"],
                desktop,
            ],
            &[&["cmd.exe"], &["conhost.exe"], &["opencode.exe"], desktop],
            &[&["conhost.exe"], desktop],
            // Scripts.
            &[&["cmd.exe", "/C", "x.cmd"][..], desktop][..],
            &[&["cmd.exe", "/d/c", "x.cmd"], desktop],
            &[&["cmd.exe", "/cx.cmd"], desktop],
            &[&["cmd.exe", "/k", "x.cmd"], desktop],
            &[&["powershell.exe", "-File", "x.ps1"], desktop],
            &[&["powershell.exe", "-nop", "-c", "x"], desktop],
            &[&["powershell.exe", "/enc", "eA=="], desktop],
            &[&["pwsh.exe", "x.ps1"], desktop],
            &[&["bash.exe", "-c", "x"], desktop],
            // A start script, also that of an editor, and a shell typed into such a one.
            &[&vscode_start, desktop],
            &[&vscode_start, &["Code.exe"], desktop],
            &[&["cmd.exe"], &vscode_start, &["Code.exe"], desktop],
            // A shell started by a script.
            &[&["cmd.exe"], &["cmd.exe", "/c", "x.cmd"], desktop],
            // Agents, also where only their runtime shows and below a terminal of their own.
            &[&["cmd.exe"], &["claude.exe"], &["cmd.exe"], desktop],
            &[
                &["powershell.exe"],
                &["node.exe"],
                &["powershell.exe"],
                desktop,
            ],
            &[&["cmd.exe"], &["conhost.exe"], &["node.exe"], desktop],
            &[&["cmd.exe"], &["explorer.exe"], &["node.exe"], desktop],
            // The daemon, a service, and a parent that has ended.
            &[&["cmd.exe"], &["nexus.exe"], desktop],
            &[&["cmd.exe"], &["svchost.exe"]],
            &[&["cmd.exe"]],
        ] {
            assert!(!person(programs), "{programs:?}");
        }
        // The parent has ended and the desktop got its number later.
        let mut reused = chain(&[&["cmd.exe"], desktop]);
        reused.0.get_mut(&11).unwrap().2 = 5000;
        assert!(!person_sits_at(
            &reused.inspect_process(10).unwrap(),
            &reused
        ));
    }
}

//! Who sits at a Windows console. Windows has no controlling terminal to ask, so the arguments of
//! the shell and all of its parents decide together. What is not known here is not a person.

use super::{
    classify_interactive_shell, normalized_exec_basename, ProcessProvenanceProbe, ProcessSnapshot,
    INTERACTIVE_SHELL_NAMES, MAX_ANCESTOR_DEPTH,
};

/// Programs a person opens a shell in, and the desktop itself.
const TERMINALS: &[&str] = &[
    "explorer",
    "windowsterminal",
    "openconsole",
    "conhost",
    "mintty",
    "alacritty",
    "wezterm-gui",
    "code",
    "code - insiders",
];
/// Parts of Windows that open a terminal or the desktop.
const SYSTEM: &[&str] = &[
    "svchost",
    "sihost",
    "runtimebroker",
    "userinit",
    "winlogon",
    "taskmgr",
];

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
            args.next();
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
    match name {
        "cmd" => cmd_waits(args.get(1..).unwrap_or(&[])),
        "powershell" | "pwsh" => powershell_waits(args.get(1..).unwrap_or(&[])),
        _ => classify_interactive_shell(Some(name), &args),
    }
}

/// The parent, unless it has ended and its number belongs to a younger process by now.
fn parent(child: &ProcessSnapshot, probe: &dyn ProcessProvenanceProbe) -> Option<ProcessSnapshot> {
    let parent = probe
        .inspect_process(child.ppid.filter(|pid| *pid != 0)?)
        .ok()?;
    let older = probe.process_start_ticks(parent.pid)? <= probe.process_start_ticks(child.pid)?;
    older.then_some(parent)
}

/// True when `shell` is a shell that a person opened: none of its arguments starts a command, and
/// everything above it is a shell, a terminal or the desktop. Agents run in programs that are none
/// of these, and many of them only show up as `node.exe`.
pub(super) fn person_sits_at(shell: &ProcessSnapshot, probe: &dyn ProcessProvenanceProbe) -> bool {
    let mut below = shell.clone();
    let mut in_terminal = false;
    for _ in 0..MAX_ANCESTOR_DEPTH {
        let Some(name) = program(&below) else {
            return false;
        };
        if TERMINALS.contains(&name.as_str()) {
            in_terminal = true;
        } else if !is_shell(&name) {
            return in_terminal && SYSTEM.contains(&name.as_str());
        } else if !in_terminal && !waits(&name, below.pid, probe) {
            // A shell above the terminal only opened it, and may have done so by command.
            return false;
        }
        match parent(&below, probe) {
            Some(next) => below = next,
            // The desktop and most terminals outlive what opened them.
            None => return in_terminal,
        }
    }
    false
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
            &[&["cmd.exe"], &["WindowsTerminal.exe"], &["svchost.exe"]],
            // A shell inside of a shell, and the terminal of an editor.
            &[&["cmd.exe"], &["powershell.exe"], desktop],
            &[&["cmd.exe"], &["Code.exe"], &["Code.exe"]],
            &[&["bash.exe", "--login", "-i"], &["mintty.exe"], desktop],
        ] {
            assert!(person(programs), "{programs:?}");
        }
        for programs in [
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

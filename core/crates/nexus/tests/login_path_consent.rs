//! Real CLI under a PTY: the PATH offer asks first, edits only the user's HOME profiles (never
//! NEXUS_HOME), and remembers the answer in NEXUS_HOME. HOME and NEXUS_HOME are distinct.
#![cfg(target_os = "linux")]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Homes {
    _root: tempfile::TempDir,
    home: PathBuf,
    state: PathBuf,
}

fn homes() -> Homes {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let state = root.path().join("nexus-state");
    fs::create_dir_all(&home).unwrap();
    Homes {
        home,
        state,
        _root: root,
    }
}

fn pty(h: &Homes, args: &str, input: &[u8]) -> Output {
    let binary = env!("CARGO_BIN_EXE_nexus").replace('\'', "'\\''");
    let mut command = Command::new("timeout");
    command
        .args([
            "20s",
            "script",
            "-qec",
            &format!("'{binary}' {args}"),
            "/dev/null",
        ])
        .env("HOME", &h.home)
        .env("NEXUS_HOME", &h.state)
        .env("XDG_CONFIG_HOME", h.home.join(".config"))
        .env("SHELL", "/bin/bash")
        .env("PATH", "/usr/bin:/bin");
    for key in [
        "NEXUS_NAME",
        "NEXUS_CLIENT_KEY",
        "NEXUS_SESSION_ID",
        "CI",
        "NEXUS_NO_SETUP",
        "NEXUS_NO_AUTOSTART",
        "NEXUS_INSTALL_METHOD",
        "NEXUS_LAUNCHER_PATH",
        "NEXUS_MANAGED_PACKAGE",
        "NEXUS_MANAGED_PACKAGE_ROOT",
        "NEXUS_NODE_PATH",
    ] {
        command.env_remove(key);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

fn exe_dir() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_nexus"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn decision(h: &Homes) -> serde_json::Value {
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(h.state.join("login-path.json")).unwrap()).unwrap();
    state["decisions"][exe_dir().to_str().unwrap()].clone()
}

fn login_shell_finds_nexus(home: &Path) -> String {
    let output = Command::new("/bin/bash")
        .args(["-l", "-i", "-c", "command -v nexus"])
        .env_clear()
        .env("HOME", home)
        .env("TERM", "dumb")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[test]
fn yes_writes_the_line_to_home_profiles_only_and_is_not_asked_again() {
    if !Path::new("/bin/bash").exists() {
        return;
    }
    let h = homes();
    assert_eq!(login_shell_finds_nexus(&h.home), "");
    let output = pty(&h, "whoami", b"y\n");
    let text = String::from_utf8_lossy(&output.stdout);
    assert_ne!(output.status.code(), Some(124), "{text}");
    assert!(text.contains("cannot find `nexus`"), "{text}");
    assert!(
        text.contains("Add this line to ~/.bashrc and ~/.profile now? [y/N]"),
        "{text}"
    );
    for profile in [".bashrc", ".profile"] {
        let body = fs::read_to_string(h.home.join(profile)).unwrap();
        assert_eq!(
            body.matches("# Egregore Nexus npm PATH").count(),
            1,
            "{profile}"
        );
        assert!(body.contains(exe_dir().to_str().unwrap()), "{profile}");
        assert!(
            !h.state.join(profile).exists(),
            "NEXUS_HOME/{profile} was written"
        );
    }
    assert_eq!(decision(&h), "added");
    assert_eq!(
        login_shell_finds_nexus(&h.home),
        env!("CARGO_BIN_EXE_nexus")
    );

    let again = pty(&h, "whoami", b"");
    assert!(!String::from_utf8_lossy(&again.stdout).contains("[y/N]"));
}

#[test]
fn no_leaves_every_profile_untouched_and_remembers_the_decline() {
    if !Path::new("/bin/bash").exists() {
        return;
    }
    let h = homes();
    let output = pty(&h, "whoami", b"n\n");
    let text = String::from_utf8_lossy(&output.stdout);
    assert_ne!(output.status.code(), Some(124), "{text}");
    assert!(text.contains("[y/N]"), "{text}");
    assert!(text.contains("Left your profiles unchanged"), "{text}");
    for dir in [&h.home, &h.state] {
        for profile in [".bashrc", ".profile", ".bash_profile"] {
            assert!(
                !dir.join(profile).exists(),
                "{}",
                dir.join(profile).display()
            );
        }
    }
    assert_eq!(decision(&h), "declined");
    let again = pty(&h, "whoami", b"");
    assert!(!String::from_utf8_lossy(&again.stdout).contains("[y/N]"));
}

#[test]
fn scripted_and_agent_runs_never_probe_or_record() {
    let h = homes();
    for args in ["--version", "whoami --json"] {
        let output = pty(&h, args, b"");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("[y/N]"));
    }
    let output = Command::new(env!("CARGO_BIN_EXE_nexus"))
        .arg("whoami")
        .env("HOME", &h.home)
        .env("NEXUS_HOME", &h.state)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!String::from_utf8_lossy(&output.stderr).contains("[y/N]"));
    assert!(!h.state.join("login-path.json").exists());
    assert!(!h.home.join(".bashrc").exists());
}

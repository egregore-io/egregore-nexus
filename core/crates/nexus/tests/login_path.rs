//! Login-shell PATH check, profile line and service PATH parsing in disposable homes.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};

use nexus::login_path::{
    append_line, evaluate, launchd_plist_path, offer_allowed, parse_probe, path_line,
    probe_login_shell, profile_files, remember, remembered, service_path_findings,
    systemd_unit_path, Probe, ShellKind,
};

fn temp_home(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nx-login-path-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn line_matches_the_npm_installer_byte_for_byte() {
    // packages/nexus-cli/lib/path-setup.mjs writes this exact line; both sides dedupe on it.
    assert_eq!(
        path_line(Path::new("/home/u/.local/opt/node/bin"), None).unwrap(),
        "case \":${PATH-}:\" in *:'/home/u/.local/opt/node/bin':*) ;; *) export PATH='/home/u/.local/opt/node/bin'\"${PATH:+:$PATH}\";; esac # Egregore Nexus npm PATH"
    );
    assert_eq!(
        path_line(Path::new("/p/it's/bin"), Some(Path::new("/n/bin"))).unwrap(),
        "case \":${PATH-}:\" in *:'/p/it'\"'\"'s/bin':*) ;; *) export PATH='/p/it'\"'\"'s/bin'\"${PATH:+:$PATH}\";; esac; if ! command -v node >/dev/null 2>&1; then export PATH=\"${PATH:+$PATH:}\"'/n/bin'; fi # Egregore Nexus npm PATH"
    );
    // node in the command directory itself (nodejs.org tarball prefix) needs no fallback.
    assert!(!path_line(Path::new("/a/bin"), Some(Path::new("/a/bin")))
        .unwrap()
        .contains("command -v node"));
    assert_eq!(path_line(Path::new("relative/bin"), None), None);
    assert_eq!(path_line(Path::new("/a:b/bin"), None), None);
}

#[test]
fn profiles_follow_the_login_shell() {
    let home = temp_home("profiles");
    assert_eq!(ShellKind::of(Path::new("/usr/bin/bash")), ShellKind::Bash);
    assert_eq!(ShellKind::of(Path::new("/bin/zsh")), ShellKind::Zsh);
    assert_eq!(ShellKind::of(Path::new("/usr/bin/fish")), ShellKind::Fish);
    assert_eq!(ShellKind::of(Path::new("/bin/dash")), ShellKind::Posix);
    assert_eq!(
        profile_files(ShellKind::Bash, &home),
        [home.join(".bashrc"), home.join(".profile")]
    );
    fs::write(home.join(".bash_login"), "").unwrap();
    assert_eq!(
        profile_files(ShellKind::Bash, &home),
        [home.join(".bashrc"), home.join(".bash_login")]
    );
    assert_eq!(
        profile_files(ShellKind::Zsh, &home),
        [home.join(".zshrc"), home.join(".zprofile")]
    );
    assert_eq!(
        profile_files(ShellKind::Posix, &home),
        [home.join(".profile")]
    );
    assert!(profile_files(ShellKind::Fish, &home).is_empty());
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn append_is_idempotent_and_refuses_unsafe_profiles() {
    let home = temp_home("append");
    let profile = home.join(".profile");
    fs::write(&profile, "# mine\n").unwrap();
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(append_line(&profile, "LINE").unwrap());
    assert!(!append_line(&profile, "LINE").unwrap());
    assert_eq!(fs::read_to_string(&profile).unwrap(), "# mine\n\nLINE\n");

    let target = home.join("managed");
    fs::write(&target, "# managed\n").unwrap();
    symlink(&target, home.join(".zshrc")).unwrap();
    assert!(append_line(&home.join(".zshrc"), "LINE").is_err());
    assert_eq!(fs::read_to_string(&target).unwrap(), "# managed\n");

    let shared = home.join(".bashrc");
    fs::write(&shared, "").unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(append_line(&shared, "LINE").is_err());
    assert_eq!(fs::read_to_string(&shared).unwrap(), "");

    let created = home.join(".zprofile");
    assert!(append_line(&created, "LINE").unwrap());
    assert_eq!(fs::read_to_string(&created).unwrap(), "\nLINE\n");
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn probe_output_ignores_profile_noise() {
    assert_eq!(
        parse_probe("Welcome!\n/home/u/bin/nexus\nnode: not found\n"),
        Probe::Resolved {
            nexus: Some(PathBuf::from("/home/u/bin/nexus")),
            node: None
        }
    );
    assert_eq!(
        parse_probe(""),
        Probe::Resolved {
            nexus: None,
            node: None
        }
    );
}

#[test]
fn findings_name_the_shell_profiles_and_exact_line() {
    let home = Path::new("/home/u");
    let dir = Path::new("/home/u/.local/opt/node/bin");
    let check = evaluate(Path::new("/bin/bash"), home, dir, Some(dir), None, None);
    let finding = check.finding(home).unwrap();
    assert!(finding.starts_with("a new /bin/bash login shell does not resolve `nexus` or `node`;"));
    assert!(finding.contains("add to ~/.bashrc, ~/.profile: case"));
    let ok = evaluate(
        Path::new("/bin/bash"),
        home,
        dir,
        Some(dir),
        Some(dir.join("nexus")),
        Some(dir.join("node")),
    );
    assert_eq!(ok.finding(home), None);
    // A native (non-npm) install has no node requirement.
    let native = evaluate(
        Path::new("/bin/sh"),
        home,
        dir,
        None,
        Some(dir.join("nexus")),
        None,
    );
    assert_eq!(native.finding(home), None);
    let fish = evaluate(Path::new("/usr/bin/fish"), home, dir, None, None, None);
    assert!(fish
        .finding(home)
        .unwrap()
        .contains("fish_add_path --universal"));
}

#[test]
fn service_path_is_read_from_unit_and_plist() {
    let unit = "[Service]\nEnvironment=NEXUS_HOME=/h\nEnvironment=\"PATH=/a/b:/c 100%%:/d\\\"q\"\n";
    assert_eq!(
        systemd_unit_path(unit).as_deref(),
        Some("/a/b:/c 100%:/d\"q")
    );
    assert_eq!(systemd_unit_path("[Service]\nExecStart=/x\n"), None);
    let plist = "<dict><key>NEXUS_HOME</key><string>/h</string><key>PATH</key><string>/a&amp;b:/c</string></dict>";
    assert_eq!(launchd_plist_path(plist).as_deref(), Some("/a&b:/c"));
}

#[test]
fn service_findings_require_executable_nexus_and_node() {
    let root = temp_home("service");
    let bin = root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let nexus = bin.join("nexus");
    fs::write(&nexus, "#!/bin/sh\n").unwrap();
    let unit = root.join("nexus-daemon.service");
    let path = format!("{}:/nonexistent", bin.display());
    // A plain file is not a command the service can run.
    fs::set_permissions(&nexus, fs::Permissions::from_mode(0o644)).unwrap();
    let findings = service_path_findings(&unit, Some(&path), false);
    assert_eq!(findings.len(), 1);
    assert!(findings[0].contains("does not resolve `nexus`"));
    // An execute bit for others only does not let the owner (the service user) run it.
    // Root may execute any file with an execute bit, so this case only holds for other users.
    fs::set_permissions(&nexus, fs::Permissions::from_mode(0o641)).unwrap();
    if unsafe { libc::geteuid() } != 0 {
        let findings = service_path_findings(&unit, Some(&path), false);
        assert_eq!(findings.len(), 1);
        assert!(findings[0].contains("does not resolve `nexus`"));
    }
    // A directory named like the command is not one either.
    fs::create_dir_all(bin.join("node")).unwrap();
    fs::set_permissions(&nexus, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(service_path_findings(&unit, Some(&path), false).is_empty());
    let findings = service_path_findings(&unit, Some(&path), true);
    assert_eq!(findings.len(), 1);
    assert!(findings[0].contains("does not resolve `node`"));
    assert!(service_path_findings(&unit, None, false)[0].contains("sets no PATH"));
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn decisions_are_kept_per_command_directory() {
    let state = temp_home("decisions");
    let (a, b) = (Path::new("/opt/a/bin"), Path::new("/opt/b/bin"));
    assert!(!remembered(&state, a));
    remember(&state, a, "declined").unwrap();
    remember(&state, b, "added").unwrap();
    // Checking B must not forget A, so A is not asked again.
    assert!(remembered(&state, a));
    assert!(remembered(&state, b));
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(state.join("login-path.json")).unwrap()).unwrap();
    assert_eq!(value["decisions"]["/opt/a/bin"], "declined");
    assert_eq!(value["decisions"]["/opt/b/bin"], "added");
    // A corrupt state file asks again rather than suppressing the check.
    fs::write(state.join("login-path.json"), "{not json").unwrap();
    assert!(!remembered(&state, a));
    fs::remove_dir_all(&state).unwrap();
}

#[test]
fn offer_only_on_interactive_commands() {
    let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert!(offer_allowed(&args(&["launch", "claude"]), true, false));
    assert!(!offer_allowed(&args(&["launch"]), false, false));
    assert!(!offer_allowed(&args(&["launch"]), true, true));
    assert!(!offer_allowed(&args(&["--version"]), true, false));
    assert!(!offer_allowed(&args(&["agents", "--json"]), true, false));
    assert!(!offer_allowed(&args(&["daemon", "run"]), true, false));
}

#[tokio::test]
async fn fresh_bash_login_shell_finds_nexus_only_after_the_profile_line() {
    let bash = Path::new("/bin/bash");
    if !bash.exists() {
        return;
    }
    let home = temp_home("probe");
    let bin = home.join(".local/opt/node/bin");
    fs::create_dir_all(&bin).unwrap();
    for name in ["nexus", "node"] {
        fs::write(bin.join(name), "#!/bin/sh\n").unwrap();
        fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
    }
    let before = probe_login_shell(bash, &home).await;
    assert!(
        matches!(&before, Probe::Resolved { nexus: None, .. }),
        "{before:?}"
    );
    let line = path_line(&bin, None).unwrap();
    for profile in profile_files(ShellKind::Bash, &home) {
        assert!(append_line(&profile, &line).unwrap());
    }
    let after = probe_login_shell(bash, &home).await;
    assert_eq!(
        after,
        Probe::Resolved {
            nexus: Some(bin.join("nexus")),
            node: Some(bin.join("node"))
        }
    );
    fs::remove_dir_all(&home).unwrap();
}

//! Tests for shared launch-context executable resolution and OpenCode left-to-right PATH
//! precedence (`T-799`).

use std::ffi::OsString;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use nexus_harness_core::{
    resolve_acp_cmd_override, resolve_opencode_executable_for, OpenCodeNativeTarget,
};
#[cfg(unix)]
use nexus_harness_core::{
    resolve_executable_in_context, resolve_harness_executable_in_context,
    resolve_harness_executable_in_context_with_roots, resolve_opencode_executable_in_context,
    HostUserRoots, AGY_BIN_ENV_VARS, CLAUDE_BIN_ENV_VARS, CODEX_BIN_ENV_VARS,
};

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

struct EnvRestore(Vec<(&'static str, Option<OsString>)>);

impl EnvRestore {
    fn capture(keys: &[&'static str]) -> Self {
        Self(keys.iter().map(|k| (*k, std::env::var_os(k))).collect())
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..) {
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-t799-core-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(unix)]
fn write_executable(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn opencode_direct_binary_earlier_on_path_beats_later_npm_package() {
    for target in [
        OpenCodeNativeTarget::LinuxX64,
        OpenCodeNativeTarget::MacArm64,
        OpenCodeNativeTarget::WindowsX64,
    ] {
        let root = temp_dir(&format!("opencode-order-{}", target.package_suffix()));
        let direct_dir = root.join("first-on-path");
        let npm_dir = root.join("second-npm-on-path");
        std::fs::create_dir_all(&direct_dir).unwrap();
        let bin_name = match target {
            OpenCodeNativeTarget::WindowsX64 | OpenCodeNativeTarget::WindowsArm64 => "opencode.exe",
            _ => "opencode",
        };
        let direct_bin = direct_dir.join(bin_name);
        std::fs::write(&direct_bin, b"direct-fixture").unwrap();

        let pkg_bin = npm_dir
            .join("node_modules")
            .join("opencode-ai")
            .join("bin")
            .join("opencode.exe");
        std::fs::create_dir_all(pkg_bin.parent().unwrap()).unwrap();
        std::fs::write(&pkg_bin, b"pkg-fixture").unwrap();

        let path_env = std::env::join_paths([&direct_dir, &npm_dir]).unwrap();
        let resolved = resolve_opencode_executable_for(
            None,
            Some(path_env.to_string_lossy().as_ref()),
            target,
        )
        .expect("should resolve earlier direct binary");
        assert_eq!(
            resolved,
            direct_bin.to_string_lossy(),
            "earlier direct binary must beat later npm package for {target:?}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(unix)]
#[test]
fn shared_resolver_enforces_override_precedence_rejects_relative_and_uses_launch_cwd() {
    let _lock = env_lock();
    let _restore = EnvRestore::capture(&[
        "NEXUS_CLAUDE_BIN",
        "CLAUDE_CODE_EXECUTABLE",
        "NEXUS_CODEX_BIN",
        "CODEX_PATH",
        "NEXUS_AGY_BIN",
        "NEXUS_ANTIGRAVITY_BIN",
    ]);
    for key in CLAUDE_BIN_ENV_VARS
        .iter()
        .chain(CODEX_BIN_ENV_VARS.iter())
        .chain(AGY_BIN_ENV_VARS.iter())
    {
        std::env::remove_var(key);
    }

    let root = temp_dir("shared-resolver");
    let first_dir = root.join("first");
    let second_dir = root.join("second");
    let nonexec_dir = root.join("nonexec");
    let launch_cwd = root.join("agent-cwd");
    let rel_bin_dir = launch_cwd.join("rel-bin");
    for d in [&first_dir, &second_dir, &nonexec_dir, &rel_bin_dir] {
        std::fs::create_dir_all(d).unwrap();
    }

    let claude_a = first_dir.join("claude");
    let claude_b = second_dir.join("claude");
    let claude_rel = rel_bin_dir.join("claude");
    write_executable(&claude_a, "#!/bin/sh\necho a\n");
    write_executable(&claude_b, "#!/bin/sh\necho b\n");
    write_executable(&claude_rel, "#!/bin/sh\necho rel\n");
    std::fs::write(nonexec_dir.join("claude"), "not executable").unwrap();

    let claude_a_canon = std::fs::canonicalize(&claude_a).unwrap_or_else(|_| claude_a.clone());
    let claude_b_canon = std::fs::canonicalize(&claude_b).unwrap_or_else(|_| claude_b.clone());
    let claude_rel_canon =
        std::fs::canonicalize(&claude_rel).unwrap_or_else(|_| claude_rel.clone());

    // 1. NEXUS_CLAUDE_BIN takes precedence over CLAUDE_CODE_EXECUTABLE and PATH.
    let env_both = vec![
        ("PATH".into(), second_dir.display().to_string()),
        (
            "CLAUDE_CODE_EXECUTABLE".into(),
            claude_b.display().to_string(),
        ),
        ("NEXUS_CLAUDE_BIN".into(), claude_a.display().to_string()),
    ];
    assert_eq!(
        resolve_harness_executable_in_context("claude", None, &env_both).unwrap(),
        claude_a_canon
    );

    // 2. Empty / whitespace NEXUS_CLAUDE_BIN is ignored and falls through to alias / PATH.
    let env_empty_primary = vec![
        ("NEXUS_CLAUDE_BIN".into(), "   ".into()),
        (
            "CLAUDE_CODE_EXECUTABLE".into(),
            claude_b.display().to_string(),
        ),
    ];
    assert_eq!(
        resolve_harness_executable_in_context("claude", None, &env_empty_primary).unwrap(),
        claude_b_canon
    );

    // 3. Relative or bare explicit override fails closed without falling back to PATH.
    for bad in ["./rel-bin/claude", "claude", "../claude"] {
        let env_bad = vec![
            ("PATH".into(), first_dir.display().to_string()),
            ("NEXUS_CLAUDE_BIN".into(), bad.into()),
        ];
        let err = resolve_harness_executable_in_context("claude", Some(&launch_cwd), &env_bad)
            .expect_err("relative override must fail closed");
        assert!(
            err.contains("must be an absolute executable path"),
            "unexpected error for {bad}: {err}"
        );
    }

    // 4. Missing or non-executable explicit override fails closed without falling back to PATH.
    let env_missing = vec![
        ("PATH".into(), first_dir.display().to_string()),
        (
            "NEXUS_CLAUDE_BIN".into(),
            nonexec_dir.join("claude").display().to_string(),
        ),
    ];
    let err = resolve_harness_executable_in_context("claude", None, &env_missing)
        .expect_err("non-executable override must fail closed");
    assert!(err.contains("non-existent or non-executable file"), "{err}");

    // 5. Relative PATH entry resolves strictly against launch cwd and skips non-executable hits.
    let path_rel = std::env::join_paths([
        nonexec_dir.as_path(),
        Path::new("rel-bin"),
        second_dir.as_path(),
    ])
    .unwrap();
    let env_rel = vec![("PATH".into(), path_rel.to_string_lossy().into_owned())];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &env_rel).unwrap(),
        claude_rel_canon
    );

    // 6. Missing executable returns clear actionable error naming binary and override env vars.
    let empty_dir = root.join("empty");
    std::fs::create_dir_all(&empty_dir).unwrap();
    let env_none = vec![("PATH".into(), empty_dir.display().to_string())];
    let err = resolve_harness_executable_in_context_with_roots(
        "agy",
        None,
        &env_none,
        &HostUserRoots::empty(),
    )
    .expect_err("missing agy must fail closed");
    assert!(err.contains("agy"), "{err}");
    assert!(err.contains("NEXUS_AGY_BIN"), "{err}");
    assert!(err.contains("NEXUS_ANTIGRAVITY_BIN"), "{err}");

    // 7. Generic resolve_executable_in_context works for ACP adapter binaries too.
    let adapter_bin = first_dir.join("claude-agent-acp");
    write_executable(&adapter_bin, "#!/bin/sh\nexit 0\n");
    let adapter_canon = std::fs::canonicalize(&adapter_bin).unwrap_or_else(|_| adapter_bin.clone());
    let env_adapter = vec![("PATH".into(), first_dir.display().to_string())];
    assert_eq!(
        resolve_executable_in_context(
            "Claude ACP adapter",
            &["claude-agent-acp"],
            &[],
            None,
            &env_adapter
        )
        .unwrap(),
        adapter_canon
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn opencode_in_context_rejects_relative_override_and_uses_launch_cwd() {
    let _lock = env_lock();
    let _restore = EnvRestore::capture(&["NEXUS_OPENCODE_BIN"]);
    std::env::remove_var("NEXUS_OPENCODE_BIN");

    let root = temp_dir("opencode-ctx");
    let launch_cwd = root.join("workspace");
    let rel_bin = launch_cwd.join("tools");
    let later_npm = root.join("later-npm");
    std::fs::create_dir_all(&rel_bin).unwrap();

    let direct = rel_bin.join("opencode");
    write_executable(&direct, "#!/bin/sh\necho direct\n");
    let staged = later_npm
        .join("node_modules")
        .join("opencode-ai")
        .join("bin")
        .join("opencode.exe");
    write_executable(&staged, "#!/bin/sh\necho staged\n");

    let path_val = std::env::join_paths([Path::new("tools"), later_npm.as_path()]).unwrap();
    let env = vec![("PATH".into(), path_val.to_string_lossy().into_owned())];
    let resolved = resolve_opencode_executable_in_context(Some(&launch_cwd), &env).unwrap();
    let expected = std::fs::canonicalize(&direct).unwrap_or_else(|_| direct.clone());
    assert_eq!(PathBuf::from(resolved), expected);

    let bad_env = vec![
        ("PATH".into(), path_val.to_string_lossy().into_owned()),
        ("NEXUS_OPENCODE_BIN".into(), "./tools/opencode".into()),
    ];
    let err = resolve_opencode_executable_in_context(Some(&launch_cwd), &bad_env)
        .expect_err("relative NEXUS_OPENCODE_BIN must fail closed");
    assert!(err.contains("must be an absolute executable path"), "{err}");

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn acp_cmd_override_ignores_empty_and_whitespace_values() {
    let _lock = env_lock();
    let _restore = EnvRestore::capture(&["NEXUS_TEST_ACP_CMD", "NEXUS_TEST_ACP_ARGS"]);
    std::env::remove_var("NEXUS_TEST_ACP_CMD");
    std::env::remove_var("NEXUS_TEST_ACP_ARGS");

    assert_eq!(
        resolve_acp_cmd_override(
            "NEXUS_TEST_ACP_CMD",
            "NEXUS_TEST_ACP_ARGS",
            &["acp"],
            &[("NEXUS_TEST_ACP_CMD".into(), "".into())],
        ),
        None
    );
    assert_eq!(
        resolve_acp_cmd_override(
            "NEXUS_TEST_ACP_CMD",
            "NEXUS_TEST_ACP_ARGS",
            &["acp"],
            &[("NEXUS_TEST_ACP_CMD".into(), "   \t  ".into())],
        ),
        None
    );
    assert_eq!(
        resolve_acp_cmd_override(
            "NEXUS_TEST_ACP_CMD",
            "NEXUS_TEST_ACP_ARGS",
            &["acp", "--accept-hooks"],
            &[(
                "NEXUS_TEST_ACP_CMD".into(),
                "  /usr/local/bin/custom  ".into()
            )],
        ),
        Some((
            "/usr/local/bin/custom".to_string(),
            vec!["acp".to_string(), "--accept-hooks".to_string()]
        ))
    );
    assert_eq!(
        resolve_acp_cmd_override(
            "NEXUS_TEST_ACP_CMD",
            "NEXUS_TEST_ACP_ARGS",
            &["acp"],
            &[
                ("NEXUS_TEST_ACP_CMD".into(), "/usr/local/bin/custom".into()),
                ("NEXUS_TEST_ACP_ARGS".into(), "--stdio --debug".into()),
            ],
        ),
        Some((
            "/usr/local/bin/custom".to_string(),
            vec!["--stdio".to_string(), "--debug".to_string()]
        ))
    );
}

#[cfg(unix)]
#[test]
fn empty_posix_path_components_resolve_against_launch_cwd_in_left_to_right_order() {
    let _lock = env_lock();
    let _restore = EnvRestore::capture(&[
        "NEXUS_CLAUDE_BIN",
        "CLAUDE_CODE_EXECUTABLE",
        "NEXUS_OPENCODE_BIN",
    ]);
    for key in [
        "NEXUS_CLAUDE_BIN",
        "CLAUDE_CODE_EXECUTABLE",
        "NEXUS_OPENCODE_BIN",
    ] {
        std::env::remove_var(key);
    }

    let root = temp_dir("empty-posix-path");
    let launch_cwd = root.join("agent-cwd");
    let rel_bin = launch_cwd.join("rel-bin");
    let early_abs = root.join("early-abs");
    let late_abs = root.join("late-abs");
    let empty_abs = root.join("empty-abs");
    for d in [&launch_cwd, &rel_bin, &early_abs, &late_abs, &empty_abs] {
        std::fs::create_dir_all(d).unwrap();
    }

    let cwd_claude = launch_cwd.join("claude");
    let rel_claude = rel_bin.join("claude");
    let early_claude = early_abs.join("claude");
    let late_claude = late_abs.join("claude");
    write_executable(&cwd_claude, "#!/bin/sh\necho cwd\n");
    write_executable(&rel_claude, "#!/bin/sh\necho rel\n");
    write_executable(&early_claude, "#!/bin/sh\necho early\n");
    write_executable(&late_claude, "#!/bin/sh\necho late\n");

    let cwd_opencode = launch_cwd.join("opencode");
    let late_opencode = late_abs.join("opencode");
    write_executable(&cwd_opencode, "#!/bin/sh\necho cwd-opencode\n");
    write_executable(&late_opencode, "#!/bin/sh\necho late-opencode\n");

    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let cwd_claude_canon = canon(&cwd_claude);
    let rel_claude_canon = canon(&rel_claude);
    let early_claude_canon = canon(&early_claude);
    let cwd_opencode_canon = canon(&cwd_opencode);

    // 1. Explicitly empty PATH="" searches no directories even when launch_cwd contains the binary.
    let empty_path_env = vec![("PATH".into(), String::new())];
    assert!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &empty_path_env)
            .is_err()
    );
    assert!(resolve_opencode_executable_in_context(Some(&launch_cwd), &empty_path_env).is_err());

    // 2. Leading empty POSIX PATH component (`:rel-bin:<late_abs>`) resolves launch_cwd first.
    let leading_env = vec![("PATH".into(), format!(":rel-bin:{}", late_abs.display()))];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &leading_env).unwrap(),
        cwd_claude_canon
    );
    assert_eq!(
        PathBuf::from(
            resolve_opencode_executable_in_context(Some(&launch_cwd), &leading_env).unwrap()
        ),
        cwd_opencode_canon
    );

    // 3. Ordinary relative entry BEFORE an empty component (`rel-bin::<late_abs>`) wins left-to-right.
    let rel_before_empty = vec![("PATH".into(), format!("rel-bin::{}", late_abs.display()))];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &rel_before_empty)
            .unwrap(),
        rel_claude_canon
    );

    // 4. Doubled separator (`<empty_abs>::<late_abs>`) resolves launch_cwd before later absolute dir.
    let doubled_env = vec![(
        "PATH".into(),
        format!("{}::{}", empty_abs.display(), late_abs.display()),
    )];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &doubled_env).unwrap(),
        cwd_claude_canon
    );
    assert_eq!(
        PathBuf::from(
            resolve_opencode_executable_in_context(Some(&launch_cwd), &doubled_env).unwrap()
        ),
        cwd_opencode_canon
    );

    // 5. Earlier populated absolute entry before doubled separator (`<early_abs>::<late_abs>`) wins.
    let early_before_doubled = vec![(
        "PATH".into(),
        format!("{}::{}", early_abs.display(), late_abs.display()),
    )];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &early_before_doubled)
            .unwrap(),
        early_claude_canon
    );

    // 6. Trailing empty component (`<empty_abs>:`) falls through to launch_cwd.
    let trailing_env = vec![("PATH".into(), format!("{}:", empty_abs.display()))];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &trailing_env).unwrap(),
        cwd_claude_canon
    );
    assert_eq!(
        PathBuf::from(
            resolve_opencode_executable_in_context(Some(&launch_cwd), &trailing_env).unwrap()
        ),
        cwd_opencode_canon
    );

    // 7. Earlier populated absolute entry before trailing empty component (`<early_abs>:`) wins.
    let early_before_trailing = vec![("PATH".into(), format!("{}:", early_abs.display()))];
    assert_eq!(
        resolve_harness_executable_in_context("claude", Some(&launch_cwd), &early_before_trailing)
            .unwrap(),
        early_claude_canon
    );

    let _ = std::fs::remove_dir_all(&root);
}

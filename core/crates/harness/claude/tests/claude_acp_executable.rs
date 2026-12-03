//! Tests for T-668 + T-799: resolving user-installed `claude-agent-acp` (no pinned `@0.58.1`
//! or default `npx -y`), pointing headless Claude ACP at the user's installed host `claude`
//! executable via `CLAUDE_CODE_EXECUTABLE`, enforcing a minimum version only when declared in the
//! adapter's `package.json` metadata, and cancellation-safe process-group cleanup.

#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::OnceLock;
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use nexus_agent::{Adapter, LaunchCtx};
use nexus_harness_claude::{parse_claude_code_version, parse_min_semver_requirement};
#[cfg(unix)]
use nexus_harness_claude::{
    adapter_declared_min_claude_version, claude_command_in_context,
    resolve_and_verify_claude_code_executable, resolve_claude_code_executable,
    resolve_claude_code_executable_in_context, verify_claude_code_executable,
    verify_claude_code_executable_in_context, ClaudeAdapter, CLAUDE_CODE_EXECUTABLE_ENV,
    NEXUS_CLAUDE_BIN_ENV,
};

#[cfg(unix)]
async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await
}

#[cfg(unix)]
struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

#[cfg(unix)]
impl EnvRestore {
    fn capture(keys: &[&'static str]) -> Self {
        Self(keys.iter().map(|k| (*k, std::env::var_os(k))).collect())
    }
}

#[cfg(unix)]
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

#[cfg(unix)]
fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-t799-claude-{label}-{}-{}",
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
fn parses_claude_code_version_and_semver_requirements() {
    assert_eq!(
        parse_claude_code_version("2.1.334 (Claude Code)\n"),
        Some((2, 1, 334))
    );
    assert_eq!(parse_claude_code_version("2.1.290"), Some((2, 1, 290)));
    assert_eq!(
        parse_claude_code_version("2.1.205 (Claude Code)"),
        Some((2, 1, 205))
    );
    assert_eq!(
        parse_claude_code_version("claude v2.2.0-beta.1 (Claude Code)"),
        Some((2, 2, 0))
    );
    assert_eq!(parse_claude_code_version("Claude Code"), None);
    assert_eq!(parse_claude_code_version("2.1"), None);
    assert_eq!(parse_claude_code_version(""), None);

    // Semver minimum requirements from adapter package.json metadata.
    assert_eq!(
        parse_min_semver_requirement(">=2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement(">= 2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement("^2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement("~2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(parse_min_semver_requirement("2.1.290"), Some((2, 1, 290)));
    assert_eq!(
        parse_min_semver_requirement("v2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement(">2.1.290"),
        Some((2, 1, 291))
    );
    assert_eq!(parse_min_semver_requirement(">=2.1"), Some((2, 1, 0)));
    assert_eq!(parse_min_semver_requirement(">=2"), Some((2, 0, 0)));
    assert_eq!(
        parse_min_semver_requirement(">=2.1.290 <3.0.0"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement(">=2.1.290, <3.0.0"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement("^2.1.290 || ^3.0.0"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement("^3.0.0 || ^2.1.290"),
        Some((2, 1, 290))
    );
    assert_eq!(
        parse_min_semver_requirement("2.1.290 - 3.0.0"),
        Some((2, 1, 290))
    );
    assert_eq!(parse_min_semver_requirement("*"), None);
    assert_eq!(parse_min_semver_requirement("latest"), None);
    assert_eq!(parse_min_semver_requirement("<3.0.0"), None);
    assert_eq!(parse_min_semver_requirement("* || >=2.1.290"), None);
    assert_eq!(parse_min_semver_requirement(""), None);
}

#[cfg(unix)]
#[test]
fn adapter_package_metadata_reads_only_explicit_claude_code_requirements() {
    let dir = temp_dir("pkg-meta");
    let pkg_dir = dir.join("node_modules/@agentclientprotocol/claude-agent-acp");
    let dist_dir = pkg_dir.join("dist");
    let bin_dir = dir.join("node_modules/.bin");
    std::fs::create_dir_all(&dist_dir).unwrap();
    std::fs::create_dir_all(&bin_dir).unwrap();

    let entry = dist_dir.join("index.js");
    write_executable(&entry, "#!/bin/sh\nexit 0\n");
    let bin_link = bin_dir.join("claude-agent-acp");
    std::os::unix::fs::symlink(
        "../@agentclientprotocol/claude-agent-acp/dist/index.js",
        &bin_link,
    )
    .unwrap();

    // Unrelated ancestor workspace package.json must never leak past the adapter's own package root.
    std::fs::write(
        dir.join("package.json"),
        r#"{"name":"outer-workspace","engines":{"claude-code":">=9.9.9"}}"#,
    )
    .unwrap();

    // Real `@agentclientprotocol/claude-agent-acp` package.json shape: declares node engine and
    // `@anthropic-ai/claude-agent-sdk` (0.3.x series), NOT a Claude Code CLI minimum.
    std::fs::write(
        pkg_dir.join("package.json"),
        r#"{
            "name": "@agentclientprotocol/claude-agent-acp",
            "version": "0.58.1",
            "engines": { "node": ">=22" },
            "dependencies": {
                "@anthropic-ai/claude-agent-sdk": "0.3.205"
            }
        }"#,
    )
    .unwrap();
    assert_eq!(adapter_declared_min_claude_version(&bin_link), None);

    // Subdirectory ESM marker `dist/package.json` without `name` does not block walking up to the
    // enclosing package root.
    std::fs::write(dist_dir.join("package.json"), r#"{"type":"module"}"#).unwrap();

    // engines["claude-code"]
    std::fs::write(
        pkg_dir.join("package.json"),
        r#"{"name":"@agentclientprotocol/claude-agent-acp","engines":{"node":">=22","claude-code":">=2.1.290"}}"#,
    )
    .unwrap();
    assert_eq!(
        adapter_declared_min_claude_version(&bin_link).as_deref(),
        Some(">=2.1.290")
    );

    // engines.claude
    std::fs::write(
        pkg_dir.join("package.json"),
        r#"{"name":"@agentclientprotocol/claude-agent-acp","engines":{"claude":">=2.1.300"}}"#,
    )
    .unwrap();
    assert_eq!(
        adapter_declared_min_claude_version(&bin_link).as_deref(),
        Some(">=2.1.300")
    );

    // claudeCode.minVersion
    std::fs::write(
        pkg_dir.join("package.json"),
        r#"{"name":"@agentclientprotocol/claude-agent-acp","claudeCode":{"minVersion":"2.1.290"}}"#,
    )
    .unwrap();
    assert_eq!(
        adapter_declared_min_claude_version(&bin_link).as_deref(),
        Some("2.1.290")
    );

    // peerDependencies["@anthropic-ai/claude-code"]
    std::fs::write(
        pkg_dir.join("package.json"),
        r#"{"name":"@agentclientprotocol/claude-agent-acp","peerDependencies":{"@anthropic-ai/claude-code":"^2.1.290"}}"#,
    )
    .unwrap();
    assert_eq!(
        adapter_declared_min_claude_version(&bin_link).as_deref(),
        Some("^2.1.290")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn resolves_and_verifies_host_claude_with_and_without_declared_floor() {
    let dir = temp_dir("verify");
    let bin_ok = dir.join("bin-ok");
    let bin_old = dir.join("bin-old");
    let bin_empty = dir.join("bin-empty");
    let bin_hang = dir.join("bin-hang");
    for d in [&bin_ok, &bin_old, &bin_empty, &bin_hang] {
        std::fs::create_dir_all(d).unwrap();
    }

    let ok_claude = bin_ok.join("claude");
    write_executable(&ok_claude, "#!/bin/sh\necho '2.1.334 (Claude Code)'\n");

    let old_claude = bin_old.join("claude");
    write_executable(&old_claude, "#!/bin/sh\necho '2.1.205 (Claude Code)'\n");

    let hang_claude = bin_hang.join("claude");
    write_executable(&hang_claude, "#!/bin/sh\nexec sleep 30\n");

    // Non-executable file earlier on PATH is skipped in favor of real executable.
    let bin_nonexec = dir.join("bin-nonexec");
    std::fs::create_dir_all(&bin_nonexec).unwrap();
    std::fs::write(bin_nonexec.join("claude"), "not executable").unwrap();

    {
        let _lock = env_lock().await;
        let _restore = EnvRestore::capture(&[NEXUS_CLAUDE_BIN_ENV, CLAUDE_CODE_EXECUTABLE_ENV]);
        std::env::remove_var(NEXUS_CLAUDE_BIN_ENV);
        std::env::remove_var(CLAUDE_CODE_EXECUTABLE_ENV);

        let ok_claude_canon =
            std::fs::canonicalize(&ok_claude).unwrap_or_else(|_| ok_claude.clone());
        let old_claude_canon =
            std::fs::canonicalize(&old_claude).unwrap_or_else(|_| old_claude.clone());
        let path_ok = format!("{}:{}", bin_nonexec.display(), bin_ok.display());
        let env_ok = vec![("PATH".to_string(), path_ok)];
        assert_eq!(
            resolve_claude_code_executable(&env_ok).as_deref(),
            Some(ok_claude_canon.as_path())
        );

        let (resolved, ver) = resolve_and_verify_claude_code_executable(
            None,
            &env_ok,
            Some(">=2.1.290"),
            Duration::from_secs(2),
        )
        .await
        .expect("2.1.334 passes >=2.1.290");
        assert_eq!(resolved, ok_claude_canon);
        assert_eq!(ver, (2, 1, 334));

        // Without a declared minimum, 2.1.205 is accepted as-is (no hard-coded version floor).
        let env_old = vec![("PATH".to_string(), bin_old.display().to_string())];
        let (old_resolved, old_ver) = resolve_and_verify_claude_code_executable(
            None,
            &env_old,
            None,
            Duration::from_secs(2),
        )
        .await
        .expect("2.1.205 passes when no minimum is declared");
        assert_eq!(old_resolved, old_claude_canon);
        assert_eq!(old_ver, (2, 1, 205));

        // When the adapter declares >=2.1.290, 2.1.205 fails closed with a clear diagnostic.
        let err = resolve_and_verify_claude_code_executable(
            None,
            &env_old,
            Some(">=2.1.290"),
            Duration::from_secs(2),
        )
        .await
        .expect_err("2.1.205 must be rejected against declared >=2.1.290");
        let msg = err.to_string();
        assert!(
            msg.contains("Claude Code 2.1.205 is installed"),
            "unexpected error: {msg}"
        );
        assert!(
            msg.contains("the adapter needs >=2.1.290"),
            "unexpected error: {msg}"
        );

        // NEXUS_CLAUDE_BIN takes precedence over CLAUDE_CODE_EXECUTABLE and PATH.
        let env_nexus_bin = vec![
            ("PATH".to_string(), bin_old.display().to_string()),
            (
                CLAUDE_CODE_EXECUTABLE_ENV.to_string(),
                old_claude.to_string_lossy().into_owned(),
            ),
            (
                NEXUS_CLAUDE_BIN_ENV.to_string(),
                ok_claude.to_string_lossy().into_owned(),
            ),
        ];
        let (bin_path, bin_ver) = resolve_and_verify_claude_code_executable(
            None,
            &env_nexus_bin,
            Some(">=2.1.290"),
            Duration::from_secs(2),
        )
        .await
        .expect("NEXUS_CLAUDE_BIN overrides CLAUDE_CODE_EXECUTABLE and PATH");
        assert_eq!(bin_path, ok_claude_canon);
        assert_eq!(bin_ver, (2, 1, 334));

        // Explicit CLAUDE_CODE_EXECUTABLE override is honored and version-checked when required.
        let env_explicit_ok = vec![
            ("PATH".to_string(), bin_old.display().to_string()),
            (
                CLAUDE_CODE_EXECUTABLE_ENV.to_string(),
                ok_claude.to_string_lossy().into_owned(),
            ),
        ];
        let (explicit_path, explicit_ver) = resolve_and_verify_claude_code_executable(
            None,
            &env_explicit_ok,
            Some(">=2.1.290"),
            Duration::from_secs(2),
        )
        .await
        .expect("explicit 2.1.334 passes even with old claude on PATH");
        assert_eq!(explicit_path, ok_claude_canon);
        assert_eq!(explicit_ver, (2, 1, 334));

        let env_explicit_old = vec![(
            CLAUDE_CODE_EXECUTABLE_ENV.to_string(),
            old_claude.to_string_lossy().into_owned(),
        )];
        assert!(resolve_and_verify_claude_code_executable(
            None,
            &env_explicit_old,
            Some(">=2.1.290"),
            Duration::from_secs(2),
        )
        .await
        .is_err());

        // Missing claude on PATH fails closed instead of silently using bundled legacy binary.
        let env_empty = vec![("PATH".to_string(), bin_empty.display().to_string())];
        let missing_err = resolve_and_verify_claude_code_executable(
            None,
            &env_empty,
            None,
            Duration::from_secs(2),
        )
        .await
        .expect_err("missing claude must fail closed");
        assert!(missing_err.to_string().contains("CLAUDE_CODE_EXECUTABLE"));
    }

    // Hanging --version times out boundedly and kills the child.
    let timeout_err = verify_claude_code_executable(
        &hang_claude,
        Some(">=2.1.290"),
        Duration::from_millis(200),
    )
    .await
    .expect_err("hanging version check must time out");
    assert!(timeout_err.to_string().contains("timed out"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn claude_adapter_uses_installed_claude_as_is_and_enforces_adapter_declared_minimum() {
    let dir = temp_dir("adapter");
    let bin_ok = dir.join("bin-ok");
    let bin_old = dir.join("bin-old");
    let bin_no_bridge = dir.join("bin-no-bridge");
    let bin_empty = dir.join("bin-empty");
    let bin_req_engines = dir.join("bin-req-engines");
    for d in [
        &bin_ok,
        &bin_old,
        &bin_no_bridge,
        &bin_empty,
        &bin_req_engines,
    ] {
        std::fs::create_dir_all(d).unwrap();
    }

    let ok_claude = bin_ok.join("claude");
    write_executable(&ok_claude, "#!/bin/sh\necho '2.1.334 (Claude Code)'\n");
    let old_claude = bin_old.join("claude");
    write_executable(&old_claude, "#!/bin/sh\necho '2.1.205 (Claude Code)'\n");
    write_executable(
        &bin_no_bridge.join("claude"),
        "#!/bin/sh\necho '2.1.334 (Claude Code)'\n",
    );

    let fake_acp = env!("CARGO_BIN_EXE_fake_claude_acp_agent");

    // 1) Adapter package declaring NO Claude Code minimum (mirrors real
    //    `@agentclientprotocol/claude-agent-acp` with `engines.node` and SDK `0.3.205`).
    let recorded_no_floor = dir.join("recorded-no-floor.txt");
    let no_floor_pkg = dir.join("pkg-no-floor");
    let no_floor_entry = no_floor_pkg.join("dist/index.js");
    std::fs::create_dir_all(no_floor_pkg.join("dist")).unwrap();
    std::fs::write(
        no_floor_pkg.join("package.json"),
        r#"{
            "name": "@agentclientprotocol/claude-agent-acp",
            "version": "0.58.1",
            "engines": { "node": ">=22" },
            "dependencies": { "@anthropic-ai/claude-agent-sdk": "0.3.205" }
        }"#,
    )
    .unwrap();
    write_executable(
        &no_floor_entry,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$CLAUDE_CODE_EXECUTABLE\" >> '{}'\nexec '{}'\n",
            recorded_no_floor.display(),
            fake_acp,
        ),
    );
    let ok_bridge = bin_ok.join("claude-agent-acp");
    std::os::unix::fs::symlink(&no_floor_entry, &ok_bridge).unwrap();
    let old_no_floor_bridge = bin_old.join("claude-agent-acp");
    std::os::unix::fs::symlink(&no_floor_entry, &old_no_floor_bridge).unwrap();

    // 2) Adapter package declaring `engines["claude-code"] = ">=2.1.290"` (resolved from PATH).
    let recorded_req = dir.join("recorded-req.txt");
    let req_engines_pkg = dir.join("pkg-req-engines");
    let req_engines_entry = req_engines_pkg.join("dist/index.js");
    let req_trap_flag = dir.join("req-engines-trap-ran");
    std::fs::create_dir_all(req_engines_pkg.join("dist")).unwrap();
    std::fs::write(
        req_engines_pkg.join("package.json"),
        r#"{
            "name": "@agentclientprotocol/claude-agent-acp",
            "engines": { "node": ">=22", "claude-code": ">=2.1.290" }
        }"#,
    )
    .unwrap();
    write_executable(
        &req_engines_entry,
        &format!(
            "#!/bin/sh\nif [ \"$CLAUDE_CODE_EXECUTABLE\" = '{}' ]; then touch '{}'; exit 1; fi\nprintf '%s\\n' \"$CLAUDE_CODE_EXECUTABLE\" >> '{}'\nexec '{}'\n",
            std::fs::canonicalize(&old_claude)
                .unwrap_or_else(|_| old_claude.clone())
                .display(),
            req_trap_flag.display(),
            recorded_req.display(),
            fake_acp,
        ),
    );
    let req_engines_bridge = bin_req_engines.join("claude-agent-acp");
    std::os::unix::fs::symlink(&req_engines_entry, &req_engines_bridge).unwrap();

    // 3) Custom adapter package declaring `peerDependencies["@anthropic-ai/claude-code"] = "^2.1.290"`
    //    (launched via `NEXUS_CLAUDE_ACP_CMD`).
    let custom_req_pkg = dir.join("pkg-req-peer");
    let custom_req_entry = custom_req_pkg.join("dist/index.js");
    let custom_req_trap_flag = dir.join("custom-req-trap-ran");
    std::fs::create_dir_all(custom_req_pkg.join("dist")).unwrap();
    std::fs::write(
        custom_req_pkg.join("package.json"),
        r#"{
            "name": "custom-claude-acp",
            "peerDependencies": { "@anthropic-ai/claude-code": "^2.1.290" }
        }"#,
    )
    .unwrap();
    write_executable(
        &custom_req_entry,
        &format!(
            "#!/bin/sh\nif [ \"$CLAUDE_CODE_EXECUTABLE\" = '{}' ]; then touch '{}'; exit 1; fi\nprintf '%s\\n' \"$CLAUDE_CODE_EXECUTABLE\" >> '{}'\nexec '{}'\n",
            std::fs::canonicalize(&old_claude)
                .unwrap_or_else(|_| old_claude.clone())
                .display(),
            custom_req_trap_flag.display(),
            recorded_req.display(),
            fake_acp,
        ),
    );

    // 4) Trap custom bridge (no declared floor) for missing / relative host claude negative controls.
    let custom_trap_flag = dir.join("custom-trap-ran");
    let custom_trap_bridge = dir.join("custom-trap-bridge");
    write_executable(
        &custom_trap_bridge,
        &format!(
            "#!/bin/sh\ntouch '{}'\nexit 1\n",
            custom_trap_flag.display()
        ),
    );

    let (ok_claude_canon, old_claude_canon) = {
        let _lock = env_lock().await;
        let _restore = EnvRestore::capture(&[
            "NEXUS_CLAUDE_ACP_CMD",
            "NEXUS_CLAUDE_ACP_ARGS",
            "NEXUS_CLAUDE_ACP_PACKAGE",
            NEXUS_CLAUDE_BIN_ENV,
            CLAUDE_CODE_EXECUTABLE_ENV,
            "PATH",
            "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
            "NEXUS_SKIP_AGENT_HOOK_INSTALL",
        ]);
        for key in [
            "NEXUS_CLAUDE_ACP_CMD",
            "NEXUS_CLAUDE_ACP_ARGS",
            "NEXUS_CLAUDE_ACP_PACKAGE",
            NEXUS_CLAUDE_BIN_ENV,
            CLAUDE_CODE_EXECUTABLE_ENV,
        ] {
            std::env::remove_var(key);
        }
        std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
        std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");

        let base_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
        let ok_path = format!("{}:{base_path}", bin_ok.display());
        let old_path = format!("{}:{base_path}", bin_old.display());
        let no_bridge_path = bin_no_bridge.display().to_string();
        let req_with_old_claude_path = format!(
            "{}:{}:{base_path}",
            bin_req_engines.display(),
            bin_old.display()
        );
        let req_with_ok_claude_path = format!(
            "{}:{}:{base_path}",
            bin_req_engines.display(),
            bin_ok.display()
        );

        let ok_bridge_canon =
            std::fs::canonicalize(&ok_bridge).unwrap_or_else(|_| ok_bridge.clone());
        let ok_claude_canon =
            std::fs::canonicalize(&ok_claude).unwrap_or_else(|_| ok_claude.clone());
        let old_claude_canon =
            std::fs::canonicalize(&old_claude).unwrap_or_else(|_| old_claude.clone());

        // 1) Missing `claude-agent-acp` on PATH fails clearly without invoking npx -y.
        let missing_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), no_bridge_path)],
            ..Default::default()
        });
        let missing_err = missing_adapter
            .open_session()
            .await
            .expect_err("missing claude-agent-acp must fail clearly");
        let missing_msg = missing_err.to_string();
        assert!(missing_msg.contains("claude-agent-acp"), "{missing_msg}");
        assert!(missing_msg.contains("NEXUS_CLAUDE_ACP_CMD"), "{missing_msg}");

        // 2) When the adapter declares NO minimum, installed `claude 2.1.205` succeeds as-is on
        //    open_session, resume, and custom `NEXUS_CLAUDE_ACP_CMD` open/resume, injecting
        //    canonical CLAUDE_CODE_EXECUTABLE every time.
        let old_as_is_open = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), old_path.clone())],
            ..Default::default()
        });
        old_as_is_open
            .open_session()
            .await
            .expect("installed claude 2.1.205 succeeds as-is when adapter declares no minimum");
        old_as_is_open.kill().await;

        let old_as_is_resume = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), old_path.clone())],
            ..Default::default()
        });
        old_as_is_resume
            .resume("fake-session")
            .await
            .expect("resume succeeds as-is with 2.1.205 when adapter declares no minimum");
        old_as_is_resume.kill().await;

        let old_custom_open = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), old_path.clone()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    no_floor_entry.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        old_custom_open
            .open_session()
            .await
            .expect("custom NEXUS_CLAUDE_ACP_CMD without declared minimum uses 2.1.205 as-is");
        old_custom_open.kill().await;

        let old_custom_resume = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), old_path.clone()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    no_floor_entry.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        old_custom_resume
            .resume("fake-session")
            .await
            .expect("custom NEXUS_CLAUDE_ACP_CMD resume without declared minimum uses 2.1.205 as-is");
        old_custom_resume.kill().await;

        // 3) Empty NEXUS_CLAUDE_ACP_CMD is ignored, resolves user-installed claude-agent-acp, and
        //    injects canonical CLAUDE_CODE_EXECUTABLE for 2.1.334 on open and resume.
        let ok_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), ok_path.clone()),
                ("NEXUS_CLAUDE_ACP_CMD".to_string(), "   ".to_string()),
            ],
            ..Default::default()
        });
        assert_eq!(ok_adapter.command().program, ok_bridge_canon.to_string_lossy());
        assert!(ok_adapter.command().args.is_empty());
        assert!(ok_adapter.command().env.contains(&(
            CLAUDE_CODE_EXECUTABLE_ENV.to_string(),
            ok_claude_canon.to_string_lossy().into_owned(),
        )));
        ok_adapter
            .open_session()
            .await
            .expect("open_session succeeds with installed claude-agent-acp + claude 2.1.334");
        ok_adapter.kill().await;

        let resume_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), ok_path.clone())],
            ..Default::default()
        });
        resume_adapter
            .resume("fake-session")
            .await
            .expect("resume succeeds with 2.1.334");
        resume_adapter.kill().await;

        // 4a) When PATH adapter's package.json declares `engines["claude-code"] = ">=2.1.290"`,
        //     2.1.205 fails closed before spawning the bridge with a clear diagnostic, while
        //     2.1.334 succeeds and receives canonical CLAUDE_CODE_EXECUTABLE.
        let req_old_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), req_with_old_claude_path)],
            ..Default::default()
        });
        for req_err in [
            req_old_adapter
                .open_session()
                .await
                .expect_err("2.1.205 must fail closed against adapter engines >=2.1.290 on open"),
            req_old_adapter
                .resume("s_prev")
                .await
                .expect_err("2.1.205 must fail closed against adapter engines >=2.1.290 on resume"),
        ] {
            let msg = req_err.to_string();
            assert!(
                msg.contains("Claude Code 2.1.205 is installed"),
                "unexpected declared-min error: {msg}"
            );
            assert!(
                msg.contains("the adapter needs >=2.1.290"),
                "unexpected declared-min error: {msg}"
            );
        }
        assert!(
            !req_trap_flag.exists(),
            "outdated claude must be rejected before spawning claude-agent-acp"
        );

        let req_ok_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![("PATH".to_string(), req_with_ok_claude_path)],
            ..Default::default()
        });
        req_ok_adapter
            .open_session()
            .await
            .expect("2.1.334 passes adapter declared engines >=2.1.290");
        req_ok_adapter.kill().await;

        // 4b) When custom NEXUS_CLAUDE_ACP_CMD adapter's package.json declares
        //     `peerDependencies["@anthropic-ai/claude-code"] = "^2.1.290"`, 2.1.205 fails closed
        //     on open and resume, while 2.1.334 succeeds on open and resume.
        let custom_req_old = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), old_path.clone()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    custom_req_entry.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        for custom_req_err in [
            custom_req_old
                .open_session()
                .await
                .expect_err("custom adapter with ^2.1.290 must reject 2.1.205 on open"),
            custom_req_old
                .resume("s_prev")
                .await
                .expect_err("custom adapter with ^2.1.290 must reject 2.1.205 on resume"),
        ] {
            let msg = custom_req_err.to_string();
            assert!(
                msg.contains("Claude Code 2.1.205 is installed"),
                "unexpected custom declared-min error: {msg}"
            );
            assert!(
                msg.contains("the adapter needs ^2.1.290"),
                "unexpected custom declared-min error: {msg}"
            );
        }
        assert!(
            !custom_req_trap_flag.exists(),
            "custom ACP bridge must not spawn when host claude violates declared peerDependencies"
        );

        let custom_req_ok_open = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), ok_path.clone()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    custom_req_entry.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        custom_req_ok_open
            .open_session()
            .await
            .expect("custom adapter with ^2.1.290 succeeds on open with 2.1.334");
        custom_req_ok_open.kill().await;

        let custom_req_ok_resume = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), ok_path.clone()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    custom_req_entry.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        custom_req_ok_resume
            .resume("fake-session")
            .await
            .expect("custom adapter with ^2.1.290 succeeds on resume with 2.1.334");
        custom_req_ok_resume.kill().await;

        // 5a) Missing host `claude` fails closed on both open_session and resume for custom
        //     NEXUS_CLAUDE_ACP_CMD even when the adapter declares no minimum.
        let custom_missing_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), bin_empty.display().to_string()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    custom_trap_bridge.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        let custom_missing_open = custom_missing_adapter
            .open_session()
            .await
            .expect_err("NEXUS_CLAUDE_ACP_CMD with missing host claude must fail closed on open");
        assert!(
            custom_missing_open
                .to_string()
                .contains(CLAUDE_CODE_EXECUTABLE_ENV),
            "unexpected missing-host error: {custom_missing_open}"
        );
        let custom_missing_resume = custom_missing_adapter
            .resume("s_prev")
            .await
            .expect_err("NEXUS_CLAUDE_ACP_CMD with missing host claude must fail closed on resume");
        assert!(
            custom_missing_resume
                .to_string()
                .contains(CLAUDE_CODE_EXECUTABLE_ENV),
            "unexpected missing-host resume error: {custom_missing_resume}"
        );
        assert!(
            !custom_trap_flag.exists(),
            "custom ACP bridge must not spawn when host claude is missing"
        );

        // 5b) Relative NEXUS_CLAUDE_BIN fails closed on both open_session and resume for custom
        //     NEXUS_CLAUDE_ACP_CMD.
        let custom_rel_adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: Some(dir.to_string_lossy().into_owned()),
            env: vec![
                ("PATH".to_string(), ok_path.clone()),
                (NEXUS_CLAUDE_BIN_ENV.to_string(), "./bin-ok/claude".to_string()),
                (
                    "NEXUS_CLAUDE_ACP_CMD".to_string(),
                    custom_trap_bridge.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });
        for custom_rel_err in [
            custom_rel_adapter
                .open_session()
                .await
                .expect_err("NEXUS_CLAUDE_ACP_CMD with relative NEXUS_CLAUDE_BIN must fail closed on open"),
            custom_rel_adapter
                .resume("s_prev")
                .await
                .expect_err("NEXUS_CLAUDE_ACP_CMD with relative NEXUS_CLAUDE_BIN must fail closed on resume"),
        ] {
            assert!(
                custom_rel_err
                    .to_string()
                    .contains("absolute executable path"),
                "unexpected relative override error: {custom_rel_err}"
            );
        }
        assert!(
            !custom_trap_flag.exists(),
            "custom ACP bridge must not spawn on relative NEXUS_CLAUDE_BIN"
        );

        // 6) Explicit opt-in NEXUS_CLAUDE_ACP_PACKAGE uses npx -y <package> (no hardcoded default).
        let pkg_cmd = claude_command_in_context(
            None,
            &[(
                "NEXUS_CLAUDE_ACP_PACKAGE".to_string(),
                "@agentclientprotocol/claude-agent-acp".to_string(),
            )],
        )
        .expect("explicit opt-in package resolves via npx");
        assert_eq!(
            pkg_cmd.program,
            nexus_harness_core::native_npm_runner(
                nexus_harness_core::NativeProcessPlatform::current()
            )
        );
        assert_eq!(
            pkg_cmd.args,
            vec!["-y", "@agentclientprotocol/claude-agent-acp"]
        );

        (ok_claude_canon, old_claude_canon)
    };

    let ok_claude_str = ok_claude_canon.to_string_lossy();
    let old_claude_str = old_claude_canon.to_string_lossy();

    let no_floor_recorded = std::fs::read_to_string(&recorded_no_floor)
        .expect("no-floor adapter recorded CLAUDE_CODE_EXECUTABLE");
    let no_floor_lines: Vec<&str> = no_floor_recorded.lines().collect();
    assert_eq!(
        no_floor_lines,
        vec![
            old_claude_str.as_ref(),
            old_claude_str.as_ref(),
            old_claude_str.as_ref(),
            old_claude_str.as_ref(),
            ok_claude_str.as_ref(),
            ok_claude_str.as_ref(),
        ],
        "expected 4x 2.1.205 (open/resume + custom open/resume) + 2x 2.1.334 (open/resume)"
    );

    let req_recorded = std::fs::read_to_string(&recorded_req)
        .expect("declared-minimum adapters recorded CLAUDE_CODE_EXECUTABLE");
    let req_lines: Vec<&str> = req_recorded.lines().collect();
    assert_eq!(
        req_lines,
        vec![
            ok_claude_str.as_ref(),
            ok_claude_str.as_ref(),
            ok_claude_str.as_ref(),
        ],
        "expected PATH engines-adapter open + custom peerDependencies-adapter open/resume with 2.1.334"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
fn pid_exists(pid: i32) -> bool {
    if pid <= 1 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: `kill(pid, 0)` only checks process existence.
        unsafe { libc::kill(pid, 0) == 0 }
    }
}

#[cfg(unix)]
fn read_two_pids(path: &Path) -> Option<(i32, i32)> {
    let raw = std::fs::read_to_string(path).ok()?;
    let mut parts = raw.split_whitespace();
    let root: i32 = parts.next()?.parse().ok()?;
    let child: i32 = parts.next()?.parse().ok()?;
    Some((root, child))
}

#[cfg(unix)]
#[tokio::test]
async fn t668_r1_refuses_relative_override_and_resolves_relative_path_in_agent_launch_context() {
    let dir = temp_dir("r1-context");
    let daemon_dir = dir.join("daemon-cwd");
    let agent_dir = dir.join("agent-cwd");
    let agent_rel_bin = agent_dir.join("local-bin");
    let daemon_rel_bin = daemon_dir.join("local-bin");
    for d in [&daemon_dir, &agent_dir, &agent_rel_bin, &daemon_rel_bin] {
        std::fs::create_dir_all(d).unwrap();
    }

    let daemon_claude = daemon_rel_bin.join("claude");
    write_executable(&daemon_claude, "#!/bin/sh\necho '2.1.334 (Claude Code)'\n");

    let agent_old_claude = agent_rel_bin.join("claude");
    write_executable(&agent_old_claude, "#!/bin/sh\necho '2.1.205 (Claude Code)'\n");

    let _lock = env_lock().await;
    let _restore = EnvRestore::capture(&[NEXUS_CLAUDE_BIN_ENV, CLAUDE_CODE_EXECUTABLE_ENV]);
    std::env::remove_var(NEXUS_CLAUDE_BIN_ENV);
    std::env::remove_var(CLAUDE_CODE_EXECUTABLE_ENV);

    // 1) Explicit relative or bare CLAUDE_CODE_EXECUTABLE / NEXUS_CLAUDE_BIN is refused fail-closed.
    for key in [CLAUDE_CODE_EXECUTABLE_ENV, NEXUS_CLAUDE_BIN_ENV] {
        for bad_override in ["./local-bin/claude", "claude", "../claude"] {
            let env = vec![(key.to_string(), bad_override.to_string())];
            let err = resolve_claude_code_executable_in_context(Some(&agent_dir), &env)
                .expect_err("relative override must fail closed");
            assert!(
                err.to_string().contains("absolute executable path"),
                "unexpected error for {key}={bad_override}: {err}"
            );
        }
    }

    // 2) Relative verify path passed directly is also refused fail-closed.
    assert!(verify_claude_code_executable(
        Path::new("./local-bin/claude"),
        Some(">=2.1.290"),
        Duration::from_secs(1),
    )
    .await
    .is_err());

    // 3) Relative PATH entry ("local-bin") resolves strictly against agent_dir, NOT daemon_dir.
    let rel_path_env = vec![("PATH".to_string(), "local-bin:/usr/bin:/bin".to_string())];
    let resolved_agent =
        resolve_claude_code_executable_in_context(Some(&agent_dir), &rel_path_env).unwrap();
    let expected_agent_old =
        std::fs::canonicalize(&agent_old_claude).unwrap_or_else(|_| agent_old_claude.clone());
    assert_eq!(resolved_agent, expected_agent_old);
    assert!(resolved_agent.is_absolute());
    let old_err = resolve_and_verify_claude_code_executable(
        Some(&agent_dir),
        &rel_path_env,
        Some(">=2.1.290"),
        Duration::from_secs(2),
    )
    .await
    .expect_err("agent cwd's 2.1.205 binary must be rejected against declared >=2.1.290");
    assert!(old_err.to_string().contains("Claude Code 2.1.205 is installed"));
    assert!(old_err.to_string().contains("the adapter needs >=2.1.290"));

    // 4) Wrapper script verifies probe runs in exact agent launch cwd + launch env.
    let agent_good_dir = dir.join("agent-good");
    let agent_good_bin = agent_good_dir.join("local-bin");
    std::fs::create_dir_all(&agent_good_bin).unwrap();
    let probe_proof = dir.join("probe-proof.txt");
    let agent_good_claude = agent_good_bin.join("claude");
    write_executable(
        &agent_good_claude,
        &format!(
            "#!/bin/sh\nprintf '%s|%s\\n' \"$PWD\" \"$LAUNCH_CTX_MARKER\" > '{}'\necho '2.1.334 (Claude Code)'\n",
            probe_proof.display()
        ),
    );
    let good_env = vec![
        ("PATH".to_string(), "local-bin:/usr/bin:/bin".to_string()),
        (
            "LAUNCH_CTX_MARKER".to_string(),
            "exact-launch-env".to_string(),
        ),
    ];
    let (resolved_good, ver) = resolve_and_verify_claude_code_executable(
        Some(&agent_good_dir),
        &good_env,
        Some(">=2.1.290"),
        Duration::from_secs(2),
    )
    .await
    .expect("wrapper in agent cwd + launch env must verify");
    let expected_good =
        std::fs::canonicalize(&agent_good_claude).unwrap_or_else(|_| agent_good_claude.clone());
    assert_eq!(resolved_good, expected_good);
    assert_eq!(ver, (2, 1, 334));

    let proof_text = std::fs::read_to_string(&probe_proof).unwrap();
    let expected_cwd =
        std::fs::canonicalize(&agent_good_dir).unwrap_or_else(|_| agent_good_dir.clone());
    assert_eq!(
        proof_text.trim(),
        format!("{}|exact-launch-env", expected_cwd.display())
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn t668_r2_abort_before_budget_and_pipe_holding_timeout_kill_entire_process_group() {
    use std::time::Instant;

    let dir = temp_dir("r2-group");

    // Case A: Abort before caller budget kills both root wrapper and background grandchild.
    let pid_file_abort = dir.join("abort-pids.txt");
    let abort_script = dir.join("claude-abort");
    write_executable(
        &abort_script,
        &format!(
            "#!/bin/sh\nsleep 30 &\nchild=$!\nprintf '%s %s\\n' \"$$\" \"$child\" > '{}'\nwait\n",
            pid_file_abort.display()
        ),
    );
    let abort_script_canon =
        std::fs::canonicalize(&abort_script).unwrap_or_else(|_| abort_script.clone());

    let task = tokio::spawn(async move {
        verify_claude_code_executable_in_context(
            &abort_script_canon,
            Some(">=2.1.290"),
            None,
            &[],
            Duration::from_secs(10),
        )
        .await
    });

    let wait_deadline = Instant::now() + Duration::from_secs(2);
    let (root_pid, child_pid) = loop {
        if let Some(pids) = read_two_pids(&pid_file_abort) {
            break pids;
        }
        assert!(
            Instant::now() < wait_deadline,
            "abort fixture did not record pids"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    task.abort();
    let _ = task.await;

    let cleanup_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < cleanup_deadline && (pid_exists(root_pid) || pid_exists(child_pid)) {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        !pid_exists(root_pid),
        "aborted probe root {root_pid} must be killed and reaped"
    );
    assert!(
        !pid_exists(child_pid),
        "aborted probe descendant {child_pid} must be killed by process-group SIGKILL"
    );

    // Case B: Root exits quickly while background grandchild keeps stdout pipe open ->
    // root stays unreaped during pipe drain, preserving trustworthy group generation so timeout
    // kills the pipe-holding descendant and reaps root cleanly.
    let pid_file_pipe = dir.join("pipe-pids.txt");
    let pipe_script = dir.join("claude-pipe-holder");
    write_executable(
        &pipe_script,
        &format!(
            "#!/bin/sh\nsleep 30 &\nchild=$!\nprintf '%s %s\\n' \"$$\" \"$child\" > '{}'\necho '2.1.334 (Claude Code)'\nexit 0\n",
            pid_file_pipe.display()
        ),
    );
    let pipe_script_canon =
        std::fs::canonicalize(&pipe_script).unwrap_or_else(|_| pipe_script.clone());

    let err = verify_claude_code_executable_in_context(
        &pipe_script_canon,
        Some(">=2.1.290"),
        None,
        &[],
        Duration::from_millis(300),
    )
    .await
    .expect_err("pipe-holding descendant must trigger bounded timeout");
    assert!(err.to_string().contains("timed out"), "unexpected err: {err}");

    let (pipe_root, pipe_child) = read_two_pids(&pid_file_pipe)
        .expect("pipe-holder fixture must have recorded root + descendant pids");
    let pipe_cleanup_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < pipe_cleanup_deadline
        && (pid_exists(pipe_root) || pid_exists(pipe_child))
    {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        !pid_exists(pipe_root),
        "timed-out pipe-holder root {pipe_root} must be reaped"
    );
    assert!(
        !pid_exists(pipe_child),
        "timed-out pipe-holding descendant {pipe_child} must be killed by group SIGKILL"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

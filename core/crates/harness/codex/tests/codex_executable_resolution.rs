//! Tests for T-799 Codex binary and ACP adapter resolution:
//! - No pinned `@1.1.2` / no default `npx -y`
//! - User-installed `codex-acp` resolved from launch `PATH` (or explicit `NEXUS_CODEX_ACP_CMD` /
//!   opt-in `NEXUS_CODEX_ACP_PACKAGE`, ignoring empty overrides)
//! - `codex` resolved in launch `ctx.cwd` + `ctx.env` (never daemon `cwd`)
//! - `NEXUS_CODEX_BIN` / `CODEX_PATH` honored for both ACP and headed app-server, refusing
//!   relative overrides fail-closed
//! - Arch-aware Windows package subpaths (`x86_64` and `aarch64`)

#[cfg(unix)]
use std::ffi::OsString;
#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::OnceLock;

#[cfg(unix)]
use nexus_agent::{Adapter, LaunchCtx};
use nexus_harness_codex::windows_codex_package_subpaths;
#[cfg(unix)]
use nexus_harness_codex::{
    codex_command_in_context, resolve_codex_executable_in_context, CodexAdapter, CODEX_PATH_ENV,
    NEXUS_CODEX_BIN_ENV,
};

#[cfg(unix)]
#[tokio::test]
async fn t1294_packaged_codex_checks_host_cli_before_open_and_resume() {
    use std::fs;
    let here = std::env::current_exe().unwrap();
    if std::env::var_os("T1294_Codex_CHILD").is_none() {
        let root = temp_dir("bundle");
        let child = root.join("bin/test");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("acp/bin")).unwrap();
        fs::copy(&here, &child).unwrap();
        fs::write(
            root.join("acp/manifest.json"),
            include_str!("../../../nexus-common/src/acp-manifest.json"),
        )
        .unwrap();
        fs::write(root.join("acp/bin/codex-acp.mjs"), "// fixture").unwrap();
        let status = std::process::Command::new(child)
            .args([
                "--exact",
                "t1294_packaged_codex_checks_host_cli_before_open_and_resume",
            ])
            .env_clear()
            .env("HOME", &root)
            .env("T1294_Codex_CHILD", "1")
            .status()
            .unwrap();
        fs::remove_dir_all(root).unwrap();
        assert!(status.success());
        return;
    }
    let root = here.parent().unwrap().parent().unwrap();
    let bin = root.join("host");
    write_executable(
        &bin.join("node"),
        "#!/bin/sh\necho started > node-started\nexit 9\n",
    );
    let selected = root.join("configured codex");
    write_executable(
        &selected,
        "#!/bin/sh\n[ \"$1\" = --version ] && echo 0.0.1\n",
    );
    let mut env = vec![
        ("PATH".into(), bin.display().to_string()),
        (NEXUS_CODEX_BIN_ENV.into(), selected.display().to_string()),
    ];
    let cmd = codex_command_in_context(Some(root), &env).unwrap();
    assert_eq!(
        cmd.args,
        [root.join("acp/bin/codex-acp.mjs").display().to_string()]
    );
    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(root.display().to_string()),
        env: env.clone(),
        ..Default::default()
    });
    for err in [
        adapter.open_session().await.unwrap_err(),
        adapter.resume("previous").await.unwrap_err(),
    ] {
        assert!(err.to_string().contains("0.0.1"), "{err}");
    }
    assert!(!root.join("node-started").exists());
    write_executable(&bin.join("codex-acp"), "#!/bin/sh\nexit 0\n");
    assert_eq!(
        codex_command_in_context(Some(root), &env).unwrap().program,
        bin.join("codex-acp").display().to_string()
    );
    env.push(("NEXUS_CODEX_ACP_CMD".into(), "my-bridge".into()));
    assert_eq!(
        codex_command_in_context(Some(root), &env).unwrap().program,
        "my-bridge"
    );
}

#[cfg(unix)]
async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await
}

#[cfg(unix)]
struct EnvRestore(Vec<(&'static str, Option<OsString>)>);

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
        "nexus-t799-codex-{label}-{}-{}",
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
fn windows_codex_package_subpaths_are_arch_aware() {
    let x64 = windows_codex_package_subpaths("x86_64");
    assert!(
        x64[0].to_string_lossy().contains("codex-win32-x64")
            && x64[0].to_string_lossy().contains("x86_64-pc-windows-msvc"),
        "unexpected x86_64 subpath: {:?}",
        x64[0]
    );
    let arm64 = windows_codex_package_subpaths("aarch64");
    assert!(
        arm64[0].to_string_lossy().contains("codex-win32-arm64")
            && arm64[0]
                .to_string_lossy()
                .contains("aarch64-pc-windows-msvc"),
        "unexpected aarch64 subpath: {:?}",
        arm64[0]
    );
    assert_ne!(x64, arm64);
}

#[cfg(unix)]
#[tokio::test]
async fn codex_acp_resolves_installed_bridge_without_pinned_npx_and_uses_launch_cwd() {
    let _lock = env_lock().await;
    let _restore = EnvRestore::capture(&[
        "NEXUS_CODEX_ACP_CMD",
        "NEXUS_CODEX_ACP_ARGS",
        "NEXUS_CODEX_ACP_PACKAGE",
        NEXUS_CODEX_BIN_ENV,
        CODEX_PATH_ENV,
        "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
        "NEXUS_SKIP_AGENT_HOOK_INSTALL",
    ]);
    for key in [
        "NEXUS_CODEX_ACP_CMD",
        "NEXUS_CODEX_ACP_ARGS",
        "NEXUS_CODEX_ACP_PACKAGE",
        NEXUS_CODEX_BIN_ENV,
        CODEX_PATH_ENV,
    ] {
        std::env::remove_var(key);
    }
    std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
    std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");

    let root = temp_dir("acp-resolution");
    let agent_cwd = root.join("agent-cwd");
    let rel_bin = agent_cwd.join("rel-bin");
    let override_dir = root.join("override-bin");
    let no_bridge_dir = root.join("no-bridge");
    for d in [&rel_bin, &override_dir, &no_bridge_dir] {
        std::fs::create_dir_all(d).unwrap();
    }

    let codex_in_cwd = rel_bin.join("codex");
    write_executable(&codex_in_cwd, "#!/bin/sh\nexit 0\n");
    let codex_override = override_dir.join("codex");
    write_executable(&codex_override, "#!/bin/sh\nexit 0\n");
    let codex_in_no_bridge = no_bridge_dir.join("codex");
    write_executable(&codex_in_no_bridge, "#!/bin/sh\nexit 0\n");

    let fake_acp = env!("CARGO_BIN_EXE_codex_fake_acp_agent");
    let recorded = root.join("recorded-codex-path.txt");
    let installed_bridge = rel_bin.join("codex-acp");
    write_executable(
        &installed_bridge,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$CODEX_PATH\" >> '{}'\nexec '{}'\n",
            recorded.display(),
            fake_acp,
        ),
    );

    let codex_cwd_canon =
        std::fs::canonicalize(&codex_in_cwd).unwrap_or_else(|_| codex_in_cwd.clone());
    let codex_override_canon =
        std::fs::canonicalize(&codex_override).unwrap_or_else(|_| codex_override.clone());
    let bridge_canon =
        std::fs::canonicalize(&installed_bridge).unwrap_or_else(|_| installed_bridge.clone());

    // 1) Resolves user-installed `codex-acp` and `codex` relative to launch `ctx.cwd` (not daemon cwd),
    //    ignoring empty `NEXUS_CODEX_ACP_CMD=""`, and injects `CODEX_PATH` into the spawned bridge.
    let raw_new = serde_json::json!({
        "sessionId": "fake-session-1",
        "models": {
            "currentModelId": "gpt-5[medium]",
            "availableModels": [{"modelId": "gpt-5[medium]", "name": "GPT-5"}]
        },
        "configOptions": [{
            "id": "model",
            "name": "Model",
            "type": "select",
            "currentValue": "gpt-5",
            "options": [{"value": "gpt-5", "name": "GPT-5"}]
        }]
    })
    .to_string();
    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(agent_cwd.to_string_lossy().into_owned()),
        env: vec![
            ("PATH".into(), "rel-bin:/usr/bin:/bin".into()),
            ("NEXUS_CODEX_ACP_CMD".into(), "   ".into()),
            ("FAKE_ACP_RAW_NEW".into(), raw_new),
        ],
        ..Default::default()
    });
    assert_eq!(adapter.command().program, bridge_canon.to_string_lossy());
    assert!(adapter.command().args.is_empty());
    assert!(adapter.command().env.contains(&(
        CODEX_PATH_ENV.to_string(),
        codex_cwd_canon.to_string_lossy().into_owned(),
    )));
    adapter
        .open_session()
        .await
        .expect("installed codex-acp on launch PATH must open session");
    adapter.kill().await;
    assert_eq!(
        std::fs::read_to_string(&recorded)
            .expect("codex-acp recorded CODEX_PATH")
            .trim(),
        codex_cwd_canon.to_string_lossy()
    );

    // 2) Missing `codex-acp` on PATH fails clearly (no npx -y @1.1.2 fallback).
    let missing_bridge_adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(agent_cwd.to_string_lossy().into_owned()),
        env: vec![("PATH".into(), no_bridge_dir.display().to_string())],
        ..Default::default()
    });
    let err = missing_bridge_adapter
        .open_session()
        .await
        .expect_err("missing codex-acp must fail clearly");
    let msg = err.to_string();
    assert!(msg.contains("codex-acp"), "{msg}");
    assert!(msg.contains("NEXUS_CODEX_ACP_CMD"), "{msg}");

    // 3) NEXUS_CODEX_BIN takes precedence over CODEX_PATH and PATH for both ACP and app-server.
    let override_env = vec![
        ("PATH".into(), "rel-bin:/usr/bin:/bin".into()),
        (
            CODEX_PATH_ENV.to_string(),
            codex_in_cwd.to_string_lossy().into_owned(),
        ),
        (
            NEXUS_CODEX_BIN_ENV.to_string(),
            codex_override.to_string_lossy().into_owned(),
        ),
    ];
    let resolved_appserver =
        resolve_codex_executable_in_context("codex", Some(&agent_cwd), &override_env)
            .expect("app-server honors NEXUS_CODEX_BIN");
    assert_eq!(
        PathBuf::from(resolved_appserver),
        codex_override_canon
    );

    let override_adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(agent_cwd.to_string_lossy().into_owned()),
        env: override_env,
        ..Default::default()
    });
    assert!(override_adapter.command().env.contains(&(
        CODEX_PATH_ENV.to_string(),
        codex_override_canon.to_string_lossy().into_owned(),
    )));

    // 4) Relative NEXUS_CODEX_BIN / CODEX_PATH fails closed without falling back to PATH.
    for key in [NEXUS_CODEX_BIN_ENV, CODEX_PATH_ENV] {
        let bad_env = vec![
            ("PATH".into(), "rel-bin:/usr/bin:/bin".into()),
            (key.to_string(), "./rel-bin/codex".into()),
        ];
        let err = resolve_codex_executable_in_context("codex", Some(&agent_cwd), &bad_env)
            .expect_err("relative override must fail closed");
        assert!(err.contains("must be an absolute executable path"), "{err}");
    }

    // 5) Explicit opt-in NEXUS_CODEX_ACP_PACKAGE uses npx -y <package>.
    let pkg_cmd = codex_command_in_context(
        Some(&agent_cwd),
        &[(
            "NEXUS_CODEX_ACP_PACKAGE".into(),
            "@agentclientprotocol/codex-acp".into(),
        )],
    )
    .expect("explicit opt-in package resolves via npx");
    assert_eq!(
        pkg_cmd.program,
        nexus_harness_core::native_npm_runner(nexus_harness_core::NativeProcessPlatform::current())
    );
    assert_eq!(pkg_cmd.args, vec!["-y", "@agentclientprotocol/codex-acp"]);

    let _ = std::fs::remove_dir_all(&root);
}

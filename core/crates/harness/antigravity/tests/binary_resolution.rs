//! Tests for T-799 Antigravity (`agy`) executable resolution across overrides and launch `PATH`.
#![cfg(unix)]

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use nexus_agent::adapter::engine::build_new_session_request;
use nexus_agent::{Adapter, LaunchCtx};
use nexus_harness_antigravity::native::bridge::SKILL_MD;
use nexus_harness_antigravity::{antigravity_command_in_context, AntigravityAdapter};

async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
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
        "nexus-t799-agy-{label}-{}-{}",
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

#[tokio::test]
async fn headless_agy_uses_the_builtin_bus_skill_and_existing_acp_mcp() {
    let _lock = env_lock().await;
    let root = temp_dir("t771");
    let binary = root.join("agy-fixture");
    write_executable(&binary, "#!/bin/sh\nexit 0\n");
    let ctx = LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![
            (
                "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
                binary.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL".into(), "0".into()),
            ("NEXUS_SKIP_AGENT_SKILL_INSTALL".into(), "0".into()),
        ],
        bus_name: Some("agy-fixture".into()),
        bus_project: Some("fixture-project".into()),
        ..Default::default()
    };
    let request =
        serde_json::to_value(build_new_session_request(ctx.cwd.as_deref(), &ctx)).unwrap();
    let adapter = AntigravityAdapter::new(ctx);
    let skill = std::fs::read_to_string(root.join(".agents/skills/nexus-bus/SKILL.md"));
    let has_headed_plugin = root.join(".agents/plugins").exists();
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(request["mcpServers"].as_array().unwrap().len(), 1);
    assert_eq!(request["mcpServers"][0]["name"], "nexus-bus");
    assert_eq!(
        skill.expect("the headless workspace includes Nexus bus instructions"),
        SKILL_MD
    );
    assert!(!has_headed_plugin, "ACP must not install the headed plugin");
    assert!(!adapter.command().args.iter().any(|arg| arg == "--settings"));
}

#[tokio::test]
async fn headless_agy_preserves_local_skills_and_honors_opt_out() {
    let _lock = env_lock().await;
    let root = temp_dir("t771-opt-out");
    let binary = root.join("agy-fixture");
    write_executable(&binary, "#!/bin/sh\nexit 0\n");
    let launch = |cwd: &Path, skip_bootstrap: &str, skip_skill: &str| {
        AntigravityAdapter::new(LaunchCtx {
            cwd: Some(cwd.to_string_lossy().into_owned()),
            env: vec![
                (
                    "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
                    binary.to_string_lossy().into_owned(),
                ),
                (
                    "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL".into(),
                    skip_bootstrap.into(),
                ),
                ("NEXUS_SKIP_AGENT_SKILL_INSTALL".into(), skip_skill.into()),
            ],
            bus_name: Some("agy-fixture".into()),
            bus_project: Some("fixture-project".into()),
            ..Default::default()
        })
    };
    let owned = root.join("owned");
    let skill = owned.join(".agents/skills/nexus-bus/SKILL.md");
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::write(&skill, "workspace instructions").unwrap();
    launch(&owned, "0", "0");
    let preserved = std::fs::read_to_string(&skill).unwrap();

    let skipped_bootstrap = root.join("skip-bootstrap");
    let skipped_skill = root.join("skip-skill");
    std::fs::create_dir(&skipped_bootstrap).unwrap();
    std::fs::create_dir(&skipped_skill).unwrap();
    launch(&skipped_bootstrap, "1", "0");
    launch(&skipped_skill, "0", "1");
    let installed_when_skipped =
        skipped_bootstrap.join(".agents").exists() || skipped_skill.join(".agents").exists();
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(preserved, "workspace instructions");
    assert!(!installed_when_skipped);
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_honors_nexus_agy_bin_and_alias_ignores_empty_acp_cmd_and_rejects_relative() {
    let _lock = env_lock().await;
    let _restore = EnvRestore::capture(&[
        "NEXUS_ANTIGRAVITY_ACP_CMD",
        "NEXUS_ANTIGRAVITY_ACP_ARGS",
        "NEXUS_AGY_BIN",
        "NEXUS_ANTIGRAVITY_BIN",
    ]);
    for key in [
        "NEXUS_ANTIGRAVITY_ACP_CMD",
        "NEXUS_ANTIGRAVITY_ACP_ARGS",
        "NEXUS_AGY_BIN",
        "NEXUS_ANTIGRAVITY_BIN",
    ] {
        std::env::remove_var(key);
    }

    let root = temp_dir("agy");
    let primary_bin = root.join("agy-primary");
    let alias_bin = root.join("agy-alias");
    let cwd_dir = root.join("cwd");
    let rel_bin = cwd_dir.join("local-bin").join("agy");
    write_executable(&primary_bin, "#!/bin/sh\nexit 0\n");
    write_executable(&alias_bin, "#!/bin/sh\nexit 0\n");
    write_executable(&rel_bin, "#!/bin/sh\nexit 0\n");

    let primary_canon = std::fs::canonicalize(&primary_bin).unwrap_or_else(|_| primary_bin.clone());
    let alias_canon = std::fs::canonicalize(&alias_bin).unwrap_or_else(|_| alias_bin.clone());
    let rel_canon = std::fs::canonicalize(&rel_bin).unwrap_or_else(|_| rel_bin.clone());

    // 1) Empty NEXUS_ANTIGRAVITY_ACP_CMD is ignored; NEXUS_AGY_BIN beats NEXUS_ANTIGRAVITY_BIN.
    let env_both = vec![
        ("NEXUS_ANTIGRAVITY_ACP_CMD".into(), "  ".into()),
        (
            "NEXUS_ANTIGRAVITY_BIN".into(),
            alias_bin.to_string_lossy().into_owned(),
        ),
        (
            "NEXUS_AGY_BIN".into(),
            primary_bin.to_string_lossy().into_owned(),
        ),
    ];
    let cmd = antigravity_command_in_context(Some(&cwd_dir), &env_both).unwrap();
    assert_eq!(cmd.program, primary_canon.to_string_lossy());
    assert_eq!(cmd.args, vec!["acp"]);

    // 2) NEXUS_ANTIGRAVITY_BIN works when NEXUS_AGY_BIN is unset/empty.
    let env_alias = vec![
        ("NEXUS_AGY_BIN".into(), "".into()),
        (
            "NEXUS_ANTIGRAVITY_BIN".into(),
            alias_bin.to_string_lossy().into_owned(),
        ),
    ];
    let adapter = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(cwd_dir.to_string_lossy().into_owned()),
        env: env_alias,
        ..Default::default()
    });
    assert_eq!(adapter.command().program, alias_canon.to_string_lossy());
    assert_eq!(adapter.command().args, vec!["acp"]);

    // 3) Relative PATH resolves against launch cwd.
    let env_rel_path = vec![("PATH".into(), "local-bin".into())];
    let rel_cmd = antigravity_command_in_context(Some(&cwd_dir), &env_rel_path).unwrap();
    assert_eq!(rel_cmd.program, rel_canon.to_string_lossy());

    // 4) Relative NEXUS_AGY_BIN fails closed on open_session.
    let bad_adapter = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(cwd_dir.to_string_lossy().into_owned()),
        env: vec![
            ("PATH".into(), "local-bin".into()),
            ("NEXUS_AGY_BIN".into(), "./local-bin/agy".into()),
        ],
        ..Default::default()
    });
    let err = bad_adapter
        .open_session()
        .await
        .expect_err("relative NEXUS_AGY_BIN must fail closed");
    assert!(
        err.to_string()
            .contains("must be an absolute executable path"),
        "{err}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn packaged_native_acp_checks_launch_and_resume_but_not_explicit_bridges() {
    use nexus_agent::adapter::{HermesAdapter, OpenCodeAdapter};

    // Re-exec in a release layout, without installing anything beside the developer's binaries.
    let current = std::env::current_exe().unwrap();
    if !current.ends_with("bin/nexus") {
        let root = temp_dir("packaged").canonicalize().unwrap();
        let exe = root.join("bin/nexus");
        std::fs::create_dir(root.join("bin")).unwrap();
        std::fs::create_dir(root.join("acp")).unwrap();
        std::fs::copy(&current, &exe).unwrap();
        std::fs::write(
            root.join("acp/manifest.json"),
            nexus_common::acp_bundle::MANIFEST,
        )
        .unwrap();
        let status = std::process::Command::new(exe)
            .args([
                "--exact",
                "packaged_native_acp_checks_launch_and_resume_but_not_explicit_bridges",
            ])
            .env_clear()
            .env("HOME", &root)
            .env("PATH", &root)
            .current_dir(&root)
            .status()
            .unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert!(status.success());
        return;
    }

    let root = current.parent().unwrap().parent().unwrap();
    let home = root.join("provider");
    std::fs::create_dir(&home).unwrap();
    let ctx = LaunchCtx {
        cwd: Some(root.display().to_string()),
        env: vec![
            ("HOME".into(), home.display().to_string()),
            ("HERMES_HOME".into(), home.display().to_string()),
            ("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL".into(), "1".into()),
        ],
        ..Default::default()
    };
    for harness in ["agy", "opencode", "hermes"] {
        write_executable(
            &root.join(harness),
            r#"#!/bin/sh
echo "$*|$HOME|$HERMES_HOME" >> calls
echo '0.0.1'
"#,
        );
        let adapter: Box<dyn Adapter> = match harness {
            "agy" => Box::new(AntigravityAdapter::new(ctx.clone())),
            "opencode" => Box::new(OpenCodeAdapter::new(ctx.clone())),
            _ => Box::new(HermesAdapter::new(ctx.clone())),
        };
        let launch = adapter.open_session().await.unwrap_err();
        let resume = adapter.resume("saved").await.unwrap_err();
        for err in [launch, resume] {
            assert!(err.to_string().contains("0.0.1"), "{harness}: {err}");
        }
        let probe = format!("--version|{0}|{0}\n", home.display());
        assert_eq!(
            std::fs::read_to_string(root.join("calls")).unwrap(),
            probe.repeat(2)
        );
        std::fs::remove_file(root.join("calls")).unwrap();
    }

    let mut custom = ctx;
    custom.env.extend([
        (
            "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
            root.join("agy").display().to_string(),
        ),
        ("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), "custom bridge".into()),
    ]);
    // This fixture exits immediately instead of speaking ACP; only the explicit args may run.
    AntigravityAdapter::new(custom)
        .open_session()
        .await
        .unwrap_err();
    assert_eq!(
        std::fs::read_to_string(root.join("calls")).unwrap(),
        format!("custom bridge|{0}|{0}\n", home.display())
    );
}

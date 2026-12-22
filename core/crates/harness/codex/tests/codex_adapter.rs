//! Codex ACP adapter — full-turn over the hermetic fake (moved from nexus-agent).
use std::ffi::OsString;
use std::sync::Mutex;

use nexus_agent::adapter::engine::HarnessCommand;
use nexus_agent::Adapter;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_codex::{codex_command, CodexAdapter};

#[test]
fn preservation_codex_launch_config_keeps_user_inline_settings() {
    let _lock = nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let root = std::env::temp_dir().join(format!("nexus-codex-overlay-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let caller = serde_json::json!({"model":"user-model","hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"echo user-hook"}]}]},"approval_policy":"on-request"});
    let adapter = CodexAdapter::new(nexus_agent::LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![("CODEX_CONFIG".into(), caller.to_string())],
        ..Default::default()
    });
    let contents = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "CODEX_CONFIG")
        .unwrap()
        .1
        .clone();
    let config: serde_json::Value = serde_json::from_str(&contents).unwrap();
    assert_eq!(config["model"], "user-model");
    assert_eq!(config["approval_policy"], "on-request");
    let hooks = config["hooks"]["SessionStart"].as_array().unwrap();
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0], caller["hooks"]["SessionStart"][0]);
    let raw_script = nexus_harness_codex::skill::shared_bootstrap_script_path();
    let expected_script = std::fs::canonicalize(&raw_script).unwrap_or(raw_script);
    let expected_cmd = format!(
        "[ ! -x '{}' ] || '{}'",
        expected_script.display(),
        expected_script.display()
    );
    assert_eq!(hooks[1]["hooks"][0]["command"], expected_cmd);
    assert!(!hooks[1]["hooks"][0]["command"]
        .as_str()
        .unwrap()
        .contains("./.nexus/bootstrap-register.sh"));
    assert!(!root.join(".codex").exists());
    assert!(!root.join(".nexus").exists());
    let codex_home = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_HOME")
        .map(|(_, v)| std::path::PathBuf::from(v))
        .expect("CodexAdapter::new must wire synthetic CODEX_HOME for skill discovery");
    assert!(
        codex_home.join("skills/nexus-bus/SKILL.md").exists(),
        "synthetic CODEX_HOME must expose nexus-bus skill at {}",
        codex_home.display()
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The compiled fake harness binary. `CARGO_BIN_EXE_<name>` is injected by Cargo because the
/// harness is a `[[bin]]` of this crate, so it is always built before these tests run.
const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_codex_fake_acp_agent");

#[tokio::test]
async fn malformed_codex_launch_config_never_spawns_or_exposes_content() {
    let root = std::env::temp_dir().join(format!(
        "nexus-codex-invalid-config-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    for input in [
        "{secret-fixture",
        "null",
        "[]",
        "{\"hooks\":false}",
        "{\"hooks\":{\"SessionStart\":false}}",
    ] {
        let adapter = CodexAdapter::new(nexus_agent::LaunchCtx {
            cwd: Some(root.to_string_lossy().into_owned()),
            env: vec![("CODEX_CONFIG".into(), input.into())],
            ..Default::default()
        });
        for error in [
            adapter.open_session().await.unwrap_err(),
            adapter.resume("fixture").await.unwrap_err(),
            adapter.new_session_only().await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("CODEX_CONFIG"));
            assert!(!error.to_string().contains("secret-fixture"));
        }
        assert!(adapter.runtime_process_ids().is_none());
    }
    std::fs::remove_dir_all(root).unwrap();
}

static COMMAND_ENV_LOCK: Mutex<()> = Mutex::new(());
const COMMAND_ENV_KEYS: [&str; 7] = [
    "NEXUS_CODEX_ACP_CMD",
    "NEXUS_CODEX_ACP_ARGS",
    "NEXUS_CODEX_BIN",
    "CODEX_PATH",
    "NEXUS_CODEX_ACP_PACKAGE",
    "NEXUS_CODEX_REASONING_SUMMARY",
    "NEXUS_CODEX_RAW_REASONING",
];

struct EnvGuard(Vec<(&'static str, Option<OsString>)>);

impl EnvGuard {
    fn clear() -> Self {
        let saved = COMMAND_ENV_KEYS
            .into_iter()
            .map(|key| {
                let value = std::env::var_os(key);
                std::env::remove_var(key);
                (key, value)
            })
            .collect();
        Self(saved)
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..) {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn reply_chunks(events: Vec<nexus_agent::StreamEvent>) -> Vec<String> {
    events
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|t| t.as_str())
                .map(str::to_owned)
        })
        .collect()
}

fn fake_command() -> HarnessCommand {
    HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn codex_adapter_strict_observed_returns_owned_buffer() {
    let adapter = CodexAdapter::with_command(fake_command());
    adapter.open_session().await.expect("open_session");
    let events = adapter
        .inject_completion_observed("strict".to_string())
        .await
        .expect("strict completion delegates to ACP engine");
    assert_eq!(reply_chunks(events), vec!["echo: ", "strict"]);
    assert!(adapter
        .stream_updates()
        .await
        .expect("stream_updates")
        .is_empty());
    adapter.kill().await;
}

#[tokio::test]
async fn codex_adapter_full_turn_over_acp() {
    let adapter = CodexAdapter::with_command(fake_command());
    adapter.open_session().await.expect("open_session");
    adapter.inject("status?".to_string()).await.expect("inject");
    let chunks = reply_chunks(adapter.stream_updates().await.expect("stream_updates"));
    assert_eq!(chunks, vec!["echo: ".to_string(), "status?".to_string()]);
}

#[tokio::test]
async fn codex_adapter_compact_uses_the_acp_native_command() {
    let adapter = CodexAdapter::with_command(fake_command());
    adapter.open_session().await.expect("open_session");

    adapter.compact().await.expect("compact");

    let chunks = reply_chunks(adapter.stream_updates().await.expect("stream_updates"));
    assert_eq!(
        chunks,
        vec!["echo: ".to_string(), "/compact".to_string()],
        "the pinned codex-acp bridge recognizes /compact and maps it to thread/compact/start"
    );
}

#[test]
fn codex_defaults_to_user_installed_codex_acp_without_pinned_npx() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();

    let cmd = codex_command(None);

    assert_ne!(
        cmd.program,
        nexus_harness_core::native_npm_runner(nexus_harness_core::NativeProcessPlatform::current()),
        "default headless Codex must not launch npx with a pinned version"
    );
    assert!(
        cmd.args.is_empty(),
        "user-installed codex-acp takes no npx -y package pin: {:?}",
        cmd.args
    );
    let profile = CodexAdapter::model_reporting_profile();
    let telemetry = profile.telemetry().unwrap();
    assert_eq!(telemetry.quota().capability(), nexus_contracts::ModelEvidenceCapability::Unsupported,
        "bridge keeps account windows internally; _meta.quota contains token usage, not account allowance");
    assert!(telemetry.quota().source().is_none());
    assert!(telemetry.quota_dialect().is_none());
}

#[test]
fn codex_package_override_is_passed_without_package_specific_arguments() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    std::env::set_var("NEXUS_CODEX_ACP_PACKAGE", "example-codex-acp@4.2.0");
    std::env::set_var("NEXUS_CODEX_REASONING_SUMMARY", "detailed");
    std::env::set_var("NEXUS_CODEX_RAW_REASONING", "true");

    let cmd = codex_command(Some("/tmp/project".into()));

    assert_eq!(
        cmd.program,
        nexus_harness_core::native_npm_runner(nexus_harness_core::NativeProcessPlatform::current())
    );
    assert_eq!(cmd.args, ["-y", "example-codex-acp@4.2.0"]);
    assert_eq!(cmd.cwd.as_deref(), Some("/tmp/project"));
}

#[test]
fn codex_complete_command_override_remains_authoritative() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    std::env::set_var("NEXUS_CODEX_ACP_CMD", "/opt/codex-acp");
    std::env::set_var("NEXUS_CODEX_ACP_ARGS", "--stdio --verbose");

    let cmd = codex_command(None);

    assert_eq!(cmd.program, "/opt/codex-acp");
    assert_eq!(cmd.args, ["--stdio", "--verbose"]);
}

#[tokio::test]
async fn installed_codex_rejects_model_absent_from_session_catalog() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    std::env::set_var("NEXUS_CODEX_ACP_CMD", FAKE_HARNESS);
    let response = serde_json::json!({
        "sessionId":"fake-session-1",
        "models":{
            "currentModelId":"requested[medium]",
            "availableModels":[{"modelId":"other[medium]","name":"Other"}]
        },
        "configOptions":[{
            "id":"model","name":"Model","type":"select","currentValue":"requested",
            "options":[{"value":"requested","name":"Requested"}]
        }]
    });
    let adapter = CodexAdapter::new(nexus_agent::LaunchCtx {
        env: vec![
            ("CODEX_PATH".into(), FAKE_HARNESS.into()),
            ("FAKE_ACP_RAW_NEW".into(), response.to_string()),
        ],
        ..Default::default()
    });
    let result = adapter.open_session().await;
    assert!(adapter
        .inject("must never reach the peer".into())
        .await
        .is_err());
    let error = result.expect_err("must reject missing model before the first prompt");
    assert!(error.to_string().contains("requested"));
    assert!(error.to_string().contains("catalog"));
}

#[tokio::test]
async fn installed_codex_resolves_path_before_the_npm_runner() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let root = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir(&root).unwrap();
    let binary = root.join(format!("codex{}", std::env::consts::EXE_SUFFIX));
    std::fs::write(&binary, b"").unwrap();
    std::fs::set_permissions(
        &binary,
        std::fs::metadata(FAKE_HARNESS).unwrap().permissions(),
    )
    .unwrap();
    let adapter = CodexAdapter::new(nexus_agent::LaunchCtx {
        env: vec![("PATH".into(), root.display().to_string())],
        ..Default::default()
    });
    let expected_binary = std::fs::canonicalize(&binary).unwrap_or_else(|_| binary.clone());
    assert!(adapter
        .command()
        .env
        .contains(&("CODEX_PATH".into(), expected_binary.display().to_string())));

    let missing = root.join("missing-codex");
    std::env::set_var("CODEX_PATH", &missing);
    let adapter = CodexAdapter::new(nexus_agent::LaunchCtx {
        env: vec![("PATH".into(), root.display().to_string())],
        ..Default::default()
    });
    let error = adapter.open_session().await.unwrap_err();
    std::fs::remove_dir_all(root).unwrap();
    assert!(error.to_string().contains("missing-codex"));
    assert!(adapter.runtime_process_ids().is_none());
}

/// The fake bridge reads only its process CODEX_CONFIG, just like bridge1.1.2's
/// createSessionConfig -> thread/resume. No vendor config/auth file is opened.
#[cfg(unix)]
fn configured_resume_fixture(
    journal: &std::path::Path,
    hint: bool,
    extra: Vec<(String, String)>,
) -> CodexAdapter {
    let mut env = vec![
        ("CODEX_PATH".into(), FAKE_HARNESS.into()),
        ("CODEX_CONFIG".into(), serde_json::json!({"model":"startup-astra", "model_reasoning_effort":"high", "approval_policy":"on-request", "fixture_preserved":true}).to_string()),
        ("FAKE_ACP_BRIDGE_STARTUP_CONFIG".into(), "1".into()),
        ("FAKE_ACP_METHOD_JOURNAL".into(), journal.to_string_lossy().into_owned()),
    ];
    env.extend(extra);
    CodexAdapter::new(nexus_agent::LaunchCtx {
        env,
        resume_configured_model: hint.then(|| {
            nexus_agent::adapter::ResumeConfiguredModel::new(
                "fake-session-1".into(),
                "restored-sol".into(),
            )
            .unwrap()
        }),
        ..Default::default()
    })
}

#[cfg(unix)]
struct ResumeFixtureDir(std::path::PathBuf);
#[cfg(unix)]
impl ResumeFixtureDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
#[cfg(unix)]
impl Drop for ResumeFixtureDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn configured_resume_restores_native_model_without_new_session_or_prompt() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    std::env::set_var("NEXUS_CODEX_ACP_CMD", FAKE_HARNESS);
    let root = ResumeFixtureDir::new();
    let baseline_log = root.0.join("baseline-methods");
    let baseline = configured_resume_fixture(&baseline_log, false, vec![]);
    baseline.resume("fake-session-1").await.unwrap();
    assert_eq!(
        baseline.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"],
        "startup-astra"
    );
    baseline.kill().await;
    let restored_log = root.0.join("restored-methods");
    let restored = configured_resume_fixture(&restored_log, true, vec![]);
    restored.resume("fake-session-1").await.unwrap();
    let state = restored.acp_state().await.unwrap();
    assert_eq!(state["session"]["sessionId"], "fake-session-1");
    assert_eq!(
        state["session"]["_meta"]["fixtureProcessConfigPreserved"],
        true
    );
    assert_eq!(
        state["session"]["configOptions"][0]["currentValue"],
        "restored-sol"
    );
    assert_eq!(
        state["session"]["models"]["currentModelId"],
        "restored-sol[high]"
    );
    assert_eq!(
        std::fs::read_to_string(&restored_log).unwrap(),
        "initialize\nsession/load\n"
    );
    restored.kill().await;
    assert_eq!(
        std::fs::read_dir(&root.0).unwrap().count(),
        2,
        "only method-name journals; no provider configuration files"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn configured_resume_mismatch_wrong_root_unoffered_and_load_failure_are_fatal() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    std::env::set_var("NEXUS_CODEX_ACP_CMD", FAKE_HARNESS);
    let root = ResumeFixtureDir::new();
    let response = |native: &str, model: &str, offered: bool| {
        serde_json::json!({
        "sessionId":native,
        "models":{"currentModelId":format!("{model}[high]"),"availableModels":[{"modelId":format!("{model}[high]"),"name":"Native"}]},
        "configOptions":[{"id":"model","name":"Model","category":"model","type":"select","currentValue":model,
          "options": if offered { serde_json::json!([{"value":model,"name":"Native"}]) } else { serde_json::json!([]) }}]
    }).to_string()
    };
    let cases = [
        vec![(
            "FAKE_ACP_RAW_LOAD".into(),
            response("fake-session-1", "startup-astra", true),
        )],
        vec![(
            "FAKE_ACP_RAW_LOAD".into(),
            response("foreign-native", "restored-sol", true),
        )],
        vec![(
            "FAKE_ACP_RAW_LOAD".into(),
            response("fake-session-1", "restored-sol", false),
        )],
        vec![("FAKE_ACP_FAIL_LOAD".into(), "1".into())],
    ];
    for (index, extra) in cases.into_iter().enumerate() {
        let log = root.0.join(format!("methods-{index}"));
        let adapter = configured_resume_fixture(&log, true, extra);
        assert!(matches!(
            adapter.resume("fake-session-1").await.unwrap_err(),
            nexus_common::NexusError::Invalid(_)
        ));
        assert!(matches!(
            adapter.new_session_only().await.unwrap_err(),
            nexus_common::NexusError::Invalid(_)
        ));
        assert!(!std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .any(|method| matches!(method, "session/new" | "session/prompt")));
        adapter.kill().await;
    }
    let wrong_binding = configured_resume_fixture(&root.0.join("must-not-spawn"), true, vec![]);
    assert!(matches!(
        wrong_binding.resume("other-key").await.unwrap_err(),
        nexus_common::NexusError::Invalid(_)
    ));
    assert!(!root.0.join("must-not-spawn").exists());
}

/// When `codex-acp` advertises `_meta.steering.supported = true` during `initialize`,
/// `CodexAdapter` must expose `SteerCapability::NativeSteer` and delegate `steer_active_turn`
/// over `_session/steering` without cancelling the active turn.
#[cfg(unix)]
#[tokio::test]
async fn codex_acp_adapter_advertises_and_routes_native_steer() {
    let _lock = COMMAND_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let dir = ResumeFixtureDir::new();
    let steer_log = dir.0.join("steer.log");
    let init_json = serde_json::json!({
        "protocolVersion": 1,
        "agentCapabilities": { "loadSession": true },
        "_meta": { "steering": { "supported": true } }
    })
    .to_string();
    let adapter = CodexAdapter::with_command(HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_RAW_INITIALIZE".into(), init_json),
            ("FAKE_ACP_STEER_MODE".into(), "injected".into()),
            (
                "FAKE_ACP_STEER_LOG".into(),
                steer_log.to_string_lossy().into_owned(),
            ),
        ],
    });
    adapter.open_session().await.expect("open_session");

    assert_eq!(
        adapter.steer_capability(),
        nexus_contracts::SteerCapability::NativeSteer,
        "CodexAdapter must advertise NativeSteer when codex-acp reports _meta.steering.supported"
    );
    let outcome = adapter
        .steer_active_turn("mid-turn steer payload".into())
        .await
        .expect("CodexAdapter::steer_active_turn must route _session/steering");
    assert_eq!(outcome, nexus_agent::NativeSteerOutcome::Injected);
    let logged = std::fs::read_to_string(&steer_log).expect("steer log written");
    assert!(
        logged.contains("mid-turn steer payload"),
        "expected steer payload in log, got: {logged}"
    );
    adapter.kill().await;
}

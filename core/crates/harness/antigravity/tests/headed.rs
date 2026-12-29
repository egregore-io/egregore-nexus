use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_antigravity::native::bridge::{
    default_transcript_path_for_conversation, mcp_hub_server_name_for_session,
    mcp_server_name_for_session, plugin_dir_for_session, plugin_name_for_session,
    render_hook_script, session_settings, session_settings_with_custom_and_mcp_hub_permissions,
    session_settings_with_mcp_hub_permissions, session_settings_with_mcp_permissions,
    validate_conversation_id, validate_transcript_path_under_brain_root, write_launch_bridge,
    write_launch_bridge_with_user_settings, AntigravityNativeBridgePaths, NEXUS_BUS_ALLOWED_TOOLS,
};
use nexus_harness_antigravity::native::forwarder::{
    forward_once_with_observations_in_brain_root, AntigravityHookObservationSink,
    AntigravityToolObservationSink,
};
use nexus_harness_antigravity::native::model_reporting::{
    parse_response_model, profile, AntigravityResponseModel, AntigravityTranscriptRead,
};
use nexus_harness_antigravity::native::transcript::{
    extract_user_request, parse_hook_record, parse_transcript_value, AntigravityHookRecord,
    AntigravityToolUpdate,
};
use nexus_harness_antigravity::storage::{AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo};
use nexus_harness_antigravity::AntigravityHarness;
use nexus_harness_core::{
    harness_conformance, Harness, HarnessIdentity, SlashCommand, SlashCommandAction,
};
use nexus_store::Store;
use nexus_transcript::{ToolCallObservation, ToolCallPhase};
use serde_json::json;

harness_conformance!(AntigravityHarness);

fn temp_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-agy-headed-test-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[derive(Default)]
struct CaptureSink {
    events: Mutex<Vec<WsEvent>>,
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[derive(Default)]
struct CaptureToolSink {
    observations: Mutex<Vec<ToolCallObservation>>,
}

impl AntigravityToolObservationSink for CaptureToolSink {
    fn publish_tool_call(&self, _session: &SessionId, observation: ToolCallObservation) {
        self.observations.lock().unwrap().push(observation);
    }
}

#[derive(Default)]
struct CaptureHookSink {
    models: Mutex<Vec<AntigravityResponseModel>>,
    suppress_prompt: bool,
}

#[async_trait]
impl AntigravityHookObservationSink for CaptureHookSink {
    fn observe_hooks(
        &self,
        _records: &[AntigravityHookRecord],
        _file_len: Option<u64>,
        _complete: bool,
    ) {
    }

    fn observe_models(
        &self,
        _path: &Path,
        records: &[(AntigravityResponseModel, u64)],
        _source: Option<&AntigravityTranscriptRead>,
        _complete: bool,
    ) {
        let mut guard = self.models.lock().unwrap();
        for (model, _) in records {
            guard.push(model.clone());
        }
    }

    async fn accept_input(&self, _record: &AntigravityHookRecord) -> bool {
        self.suppress_prompt
    }
}

#[test]
fn headed_command_defaults_to_auto_mode_and_respects_explicit_mode() {
    let identity = HarnessIdentity {
        name: "ag1",
        project: "default",
        client_key: "ck_1",
        agent: "agy",
    };

    let cmd = AntigravityHarness
        .headed_pty_command(
            &identity,
            "/usr/bin/nexus",
            &["--model".into(), "gemini".into()],
        )
        .unwrap();
    assert_eq!(cmd.args, vec!["--mode", "auto", "--model", "gemini"]);
    assert!(
        !cmd.args.iter().any(|a| a.contains("dangerously")),
        "must never pass --dangerously-skip-permissions"
    );

    let custom = AntigravityHarness
        .headed_pty_command(
            &identity,
            "/usr/bin/nexus",
            &["--mode".into(), "plan".into()],
        )
        .unwrap();
    assert_eq!(custom.args, vec!["--mode", "plan"]);
}

#[test]
fn launch_spec_isolates_fresh_and_external_resume_and_reuses_only_owned_session_dir() {
    let fresh = AntigravityHarness.launch_spec(
        "/state/agents/a1",
        "s_fresh",
        Some("/work/repo".into()),
        false,
    );
    assert_eq!(fresh.cwd, "/state/agents/a1/sessions/s_fresh");
    assert!(fresh.private_cwd);
    assert_eq!(fresh.extra_args, vec!["--add-dir", "/work/repo"]);

    // External `--conversation <id>` launch targeting a user workspace MUST still get a private
    // owned session directory and pass the user workspace via `--add-dir`, never writing
    // `.agents/plugins/nexus-bridge/mcp_config.json` into `/work/repo`.
    let external_import = AntigravityHarness.launch_spec(
        "/state/agents/a1",
        "s_import",
        Some("/work/repo".into()),
        true,
    );
    assert_eq!(external_import.cwd, "/state/agents/a1/sessions/s_import");
    assert!(external_import.private_cwd);
    assert_eq!(external_import.extra_args, vec!["--add-dir", "/work/repo"]);

    // Traversal attempts that look superficially prefixed with `{agent_root}/sessions/` must NOT
    // be treated as owned session directories.
    let traversal = AntigravityHarness.launch_spec(
        "/state/agents/a1",
        "s_trav",
        Some("/state/agents/a1/sessions/../outside".into()),
        true,
    );
    assert_eq!(traversal.cwd, "/state/agents/a1/sessions/s_trav");
    assert!(traversal.private_cwd);

    // Reviving an already-owned daemon session directory reuses it verbatim.
    let owned_revive = AntigravityHarness.launch_spec(
        "/state/agents/a1",
        "s_fresh",
        Some("/state/agents/a1/sessions/s_fresh".into()),
        true,
    );
    assert_eq!(owned_revive.cwd, "/state/agents/a1/sessions/s_fresh");
    assert!(!owned_revive.private_cwd);
    assert!(owned_revive.extra_args.is_empty());
}

#[test]
fn requested_native_resume_key_parses_conversation_flags() {
    let args1 = ["--conversation".into(), "conv-123".into()];
    let ok1 = AntigravityHarness
        .requested_native_resume_key(&args1)
        .unwrap();
    assert_eq!(ok1, Some("conv-123"));

    let args2 = ["--conversation=conv-456".into()];
    let ok2 = AntigravityHarness
        .requested_native_resume_key(&args2)
        .unwrap();
    assert_eq!(ok2, Some("conv-456"));

    assert!(AntigravityHarness
        .requested_native_resume_key(&["--conversation".into()])
        .is_err());
    assert!(AntigravityHarness
        .requested_native_resume_key(&[
            "--conversation".into(),
            "conv-1".into(),
            "--conversation=conv-2".into()
        ])
        .is_err());
}

#[test]
fn slash_commands_inject_verbatim() {
    let cmd = SlashCommand::parse("/compact").unwrap();
    assert_eq!(
        AntigravityHarness.translate_slash_command(&cmd).unwrap(),
        SlashCommandAction::InjectVerbatim
    );
}

const HEADED_HOOKS_APPROVED: &str = include_str!("fixtures/agy-1.5.14/headed_hooks_approved.jsonl");
const HEADED_TRANSCRIPT_APPROVED: &str =
    include_str!("fixtures/agy-1.5.14/headed_transcript_approved.jsonl");
const HEADED_HOOKS_DENIED: &str = include_str!("fixtures/agy-1.5.14/headed_hooks_denied.jsonl");
const HEADED_TRANSCRIPT_DENIED: &str =
    include_str!("fixtures/agy-1.5.14/headed_transcript_denied.jsonl");

#[test]
fn hook_script_never_approves_pre_tool_use_and_outputs_empty_stdout() {
    let root = temp_dir("hook-script");
    let session = SessionId("s_agy_hook_policy".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let script = render_hook_script(&paths);
    assert!(
        script.contains("hook-decisions"),
        "T-1918 PreToolUse hook must route decisions through Nexus HookDecisionBroker: {script}"
    );
    assert!(
        script.contains("\"plan\""),
        "T-1918 PreToolUse hook must preserve --mode plan by skipping broker approval: {script}"
    );

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        use std::process::{Command, Stdio};

        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        let pre_tool_line = HEADED_HOOKS_APPROVED
            .lines()
            .find(|line| line.contains("\"PreToolUse\""))
            .expect("approved fixture contains PreToolUse");
        let pre_tool_envelope: serde_json::Value = serde_json::from_str(pre_tool_line).unwrap();
        let pre_tool_payload = serde_json::to_string(&pre_tool_envelope["payload"]).unwrap();

        let mut child = Command::new(&paths.hook_script_path)
            .arg("PreToolUse")
            .env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
            .env_remove("NEXUS_STATE_DIR")
            .env_remove("NEXUS_HOME")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(pre_tool_payload.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "PreToolUse hook failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.stdout.is_empty(),
            "PreToolUse must emit empty stdout to preserve operator policy; got {:?}",
            String::from_utf8_lossy(&out.stdout)
        );

        let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
        let logged_lines: Vec<serde_json::Value> = logged
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(logged_lines.len(), 1);
        assert_eq!(logged_lines[0]["event"], "PreToolUse");
        assert_eq!(logged_lines[0]["payload"]["toolCall"]["name"], "read_file");
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn write_launch_bridge_creates_plugin_hooks_mcp_and_settings() {
    let root = temp_dir("bridge");
    let state_root = root.join("state");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();

    let session = SessionId("s_agy_bridge".into());
    let paths = AntigravityNativeBridgePaths::new(&state_root, &session);
    write_launch_bridge_with_user_settings(
        &paths,
        &cwd,
        &["/work/repo".into()],
        None,
        "ag1",
        Some(&session),
        "default",
        "/usr/local/bin/nexus",
        "ck_secret",
        "agy",
    )
    .unwrap();

    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&paths.settings_path).unwrap()).unwrap();
    assert_eq!(
        settings["trustedWorkspaces"],
        json!([cwd.to_string_lossy()]),
        "session settings must only pre-trust the daemon-owned private session dir, never arbitrary --add-dir user workspaces"
    );
    assert_eq!(
        settings["showFeedbackSurvey"],
        json!(false),
        "session settings must disable the proactive feedback survey banner"
    );
    let expected_plugin_name = plugin_name_for_session(Some(&session));
    assert!(
        expected_plugin_name.starts_with("nx-")
            && expected_plugin_name.len() == 11
            && expected_plugin_name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
        "expected short kebab-case nx-<8hex> plugin name, got {expected_plugin_name}"
    );
    let expected_server = mcp_server_name_for_session(&session.0);
    assert_eq!(expected_server, format!("{expected_plugin_name}_nexus-bus"));
    let allow_entries = settings["permissions"]["allow"]
        .as_array()
        .expect("sessioned bridge settings must include permissions.allow");
    for tool in NEXUS_BUS_ALLOWED_TOOLS {
        let expected_rule = format!("mcp({expected_server}/{tool})");
        assert!(
            allow_entries
                .iter()
                .any(|v| v.as_str() == Some(expected_rule.as_str())),
            "missing expected MCP allow rule {expected_rule} in {allow_entries:?}"
        );
    }
    assert!(
        !allow_entries
            .iter()
            .any(|v| v.as_str() == Some(format!("mcp({expected_server}/*)").as_str())),
        "bridge must grant explicit per-tool rules, never a server-wide wildcard"
    );
    assert_eq!(
        session_settings("/state/agents/a1/sessions/s1", &["/work/repo".into()]),
        json!({
            "trustedWorkspaces": ["/state/agents/a1/sessions/s1"],
            "showFeedbackSurvey": false
        })
    );
    assert!(paths.hook_script_path.exists());
    assert!(paths.identity_path.exists());

    let pdir = plugin_dir_for_session(&cwd, Some(&session));
    let plugin_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(pdir.join("plugin.json")).unwrap()).unwrap();
    assert_eq!(plugin_json["name"], expected_plugin_name);
    assert_eq!(plugin_json["version"], "1.0.0");

    let hooks_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(pdir.join("hooks.json")).unwrap()).unwrap();
    let spec = &hooks_json[&expected_plugin_name];
    assert!(spec["SessionStart"].is_array());
    assert!(spec["PreInvocation"].is_array());
    assert!(spec["Stop"].is_array());
    assert_eq!(spec["PreToolUse"][0]["matcher"], "*");
    assert_eq!(spec["PostToolUse"][0]["matcher"], "*");

    let mcp_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(pdir.join("mcp_config.json")).unwrap()).unwrap();
    let server = &mcp_json["mcpServers"]["nexus-bus"];
    assert_eq!(server["command"], "/usr/local/bin/nexus");
    assert_eq!(
        server["args"],
        json!([
            "mcp",
            "--as",
            "ag1",
            "--project",
            "default",
            "--client-key",
            "ck_secret",
            "--agent",
            "agy"
        ])
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn session_settings_disables_feedback_survey_without_permissions() {
    let settings = session_settings("/state/agents/a1/sessions/s1", &["/work/repo".into()]);
    assert_eq!(settings["showFeedbackSurvey"], json!(false));
    assert_eq!(
        settings["trustedWorkspaces"],
        json!(["/state/agents/a1/sessions/s1"])
    );
    assert!(
        settings.get("permissions").is_none(),
        "session settings must not include permissions"
    );

    let empty_cwd_settings = session_settings("   ", &[]);
    assert_eq!(empty_cwd_settings["showFeedbackSurvey"], json!(false));
    assert_eq!(empty_cwd_settings["trustedWorkspaces"], json!([]));
    assert!(empty_cwd_settings.get("permissions").is_none());
}

#[test]
fn write_launch_bridge_protects_credentials_and_refuses_symlinks() {
    let root = temp_dir("bridge-security");
    let state_root = root.join("state");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();

    let session = SessionId("s_agy_sec".into());
    let paths = AntigravityNativeBridgePaths::new(&state_root, &session);
    write_launch_bridge(
        &paths,
        &cwd,
        &[],
        "ag_sec",
        Some(&session),
        "default",
        "/usr/local/bin/nexus",
        "ck_top_secret",
        "agy",
    )
    .unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let pdir = plugin_dir_for_session(&cwd, Some(&session));
        let bridge_mode = std::fs::symlink_metadata(&paths.bridge_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(bridge_mode, 0o700, "bridge_dir must be 0o700");

        let plugin_mode = std::fs::symlink_metadata(&pdir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(plugin_mode, 0o700, "plugin_dir must be 0o700");

        let mcp_mode = std::fs::symlink_metadata(pdir.join("mcp_config.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mcp_mode, 0o600, "mcp_config.json must be 0o600");

        let id_mode = std::fs::symlink_metadata(&paths.identity_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(id_mode, 0o600, "identity.env must be 0o600");

        let settings_mode = std::fs::symlink_metadata(&paths.settings_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(settings_mode, 0o600, "settings.json must be 0o600");

        // Replace mcp_config.json with a symlink pointing outside and verify write_launch_bridge
        // refuses to follow or overwrite through the symlink.
        let decoy = root.join("decoy.txt");
        std::fs::write(&decoy, "untouched").unwrap();
        std::fs::remove_file(pdir.join("mcp_config.json")).unwrap();
        std::os::unix::fs::symlink(&decoy, pdir.join("mcp_config.json")).unwrap();

        let err = write_launch_bridge(
            &paths,
            &cwd,
            &[],
            "ag_sec",
            Some(&session),
            "default",
            "/usr/local/bin/nexus",
            "ck_top_secret",
            "agy",
        )
        .expect_err("write_launch_bridge must refuse symlinked mcp_config.json");
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(
            std::fs::read_to_string(&decoy).unwrap(),
            "untouched",
            "decoy target must not be modified"
        );
        std::fs::remove_file(pdir.join("mcp_config.json")).unwrap();

        // Also refuse a symlinked settings.json.
        std::fs::remove_file(&paths.settings_path).unwrap();
        std::os::unix::fs::symlink(&decoy, &paths.settings_path).unwrap();
        let settings_err = write_launch_bridge(
            &paths,
            &cwd,
            &[],
            "ag_sec",
            Some(&session),
            "default",
            "/usr/local/bin/nexus",
            "ck_top_secret",
            "agy",
        )
        .expect_err("write_launch_bridge must refuse symlinked settings.json");
        assert_eq!(settings_err.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read_to_string(&decoy).unwrap(), "untouched");
        std::fs::remove_file(&paths.settings_path).unwrap();

        // Also refuse a symlinked identity.env.
        std::fs::remove_file(&paths.identity_path).unwrap();
        std::os::unix::fs::symlink(&decoy, &paths.identity_path).unwrap();
        let id_err = write_launch_bridge(
            &paths,
            &cwd,
            &[],
            "ag_sec",
            Some(&session),
            "default",
            "/usr/local/bin/nexus",
            "ck_top_secret",
            "agy",
        )
        .expect_err("write_launch_bridge must refuse symlinked identity.env");
        assert_eq!(id_err.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read_to_string(&decoy).unwrap(), "untouched");
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn hook_script_enforces_bridge_identity_guard() {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let root = temp_dir("hook-identity");
        let state_root = root.join("state");
        let cwd = root.join("cwd");
        std::fs::create_dir_all(&cwd).unwrap();

        let session = SessionId("s_owner_1".into());
        let paths = AntigravityNativeBridgePaths::new(&state_root, &session);
        write_launch_bridge(
            &paths,
            &cwd,
            &[],
            "agent-alpha",
            Some(&session),
            "default",
            "/usr/local/bin/nexus",
            "ck_alpha",
            "agy",
        )
        .unwrap();

        // Mismatched NEXUS_NAME / NEXUS_SESSION_ID must exit 64 and write nothing to hooks.jsonl.
        let mut wrong = Command::new(&paths.hook_script_path)
            .arg("SessionStart")
            .env("NEXUS_NAME", "agent-beta")
            .env("NEXUS_SESSION_ID", "s_other_2")
            .env_remove("NEXUS_AGENT_ID")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        wrong
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"{\"hookEventName\":\"SessionStart\",\"conversationId\":\"conv-1\"}")
            .unwrap();
        let wrong_out = wrong.wait_with_output().unwrap();
        assert_eq!(
            wrong_out.status.code(),
            Some(64),
            "mismatched identity must exit 64; stderr={}",
            String::from_utf8_lossy(&wrong_out.stderr)
        );
        assert!(
            !paths.hook_log_path.exists(),
            "mismatched identity must not append anything to hooks.jsonl"
        );

        // Matching NEXUS_NAME + NEXUS_SESSION_ID must succeed and append the record.
        let mut right = Command::new(&paths.hook_script_path)
            .arg("SessionStart")
            .env("NEXUS_NAME", "agent-alpha")
            .env("NEXUS_SESSION_ID", "s_owner_1")
            .env_remove("NEXUS_AGENT_ID")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        right
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"{\"hookEventName\":\"SessionStart\",\"conversationId\":\"conv-1\"}")
            .unwrap();
        let right_out = right.wait_with_output().unwrap();
        assert!(
            right_out.status.success(),
            "matching identity must succeed; stderr={}",
            String::from_utf8_lossy(&right_out.stderr)
        );
        assert!(paths.hook_log_path.exists());

        let _ = std::fs::remove_dir_all(&root);
    }
}

#[test]
fn two_agents_launched_from_same_user_folder_remain_completely_isolated() {
    let root = temp_dir("two-agents-same-folder");
    let user_repo = root.join("shared-user-repo");
    let state_root = root.join("state");
    let alpha_root = root.join("agents").join("a_alpha");
    let beta_root = root.join("agents").join("a_beta");
    std::fs::create_dir_all(&user_repo).unwrap();

    let session_alpha = SessionId("s_alpha_1".into());
    let session_beta = SessionId("s_beta_2".into());

    // Agent Alpha: fresh launch targeting user_repo.
    let spec_alpha = AntigravityHarness.launch_spec(
        &alpha_root.to_string_lossy(),
        &session_alpha.0,
        Some(user_repo.to_string_lossy().into_owned()),
        false,
    );
    // Agent Beta: external `--conversation <id>` import ALSO targeting the exact same user_repo.
    let spec_beta = AntigravityHarness.launch_spec(
        &beta_root.to_string_lossy(),
        &session_beta.0,
        Some(user_repo.to_string_lossy().into_owned()),
        true,
    );

    assert!(spec_alpha.private_cwd);
    assert!(spec_beta.private_cwd);
    assert_ne!(spec_alpha.cwd, spec_beta.cwd);
    assert_ne!(spec_alpha.cwd, user_repo.to_string_lossy());
    assert_ne!(spec_beta.cwd, user_repo.to_string_lossy());
    assert_eq!(
        spec_alpha.extra_args,
        vec!["--add-dir", &user_repo.to_string_lossy()]
    );
    assert_eq!(
        spec_beta.extra_args,
        vec!["--add-dir", &user_repo.to_string_lossy()]
    );

    let cwd_alpha = std::path::PathBuf::from(&spec_alpha.cwd);
    let cwd_beta = std::path::PathBuf::from(&spec_beta.cwd);
    std::fs::create_dir_all(&cwd_alpha).unwrap();
    std::fs::create_dir_all(&cwd_beta).unwrap();

    let paths_alpha = AntigravityNativeBridgePaths::new(&state_root, &session_alpha);
    let paths_beta = AntigravityNativeBridgePaths::new(&state_root, &session_beta);

    write_launch_bridge(
        &paths_alpha,
        &cwd_alpha,
        &[],
        "alpha",
        Some(&session_alpha),
        "default",
        "/usr/local/bin/nexus",
        "ck_alpha_secret",
        "agy",
    )
    .unwrap();
    write_launch_bridge(
        &paths_beta,
        &cwd_beta,
        &[],
        "beta",
        Some(&session_beta),
        "default",
        "/usr/local/bin/nexus",
        "ck_beta_secret",
        "agy",
    )
    .unwrap();

    // User repository must remain completely untouched: no .agents/ plugin, no client keys.
    assert!(
        std::fs::read_dir(&user_repo).unwrap().next().is_none(),
        "launching two Antigravity agents on the same user folder must write zero files into it"
    );

    let pdir_alpha = plugin_dir_for_session(&cwd_alpha, Some(&session_alpha));
    let pdir_beta = plugin_dir_for_session(&cwd_beta, Some(&session_beta));
    assert_ne!(
        pdir_alpha.file_name(),
        pdir_beta.file_name(),
        "each session must get a unique plugin name so ancestor or --add-dir plugins cannot shadow it"
    );
    let plugin_alpha: serde_json::Value =
        serde_json::from_slice(&std::fs::read(pdir_alpha.join("plugin.json")).unwrap()).unwrap();
    let plugin_beta: serde_json::Value =
        serde_json::from_slice(&std::fs::read(pdir_beta.join("plugin.json")).unwrap()).unwrap();
    assert_eq!(
        plugin_alpha["name"],
        plugin_name_for_session(Some(&session_alpha))
    );
    assert_eq!(
        plugin_beta["name"],
        plugin_name_for_session(Some(&session_beta))
    );
    assert_ne!(plugin_alpha["name"], plugin_beta["name"]);
    assert_eq!(plugin_alpha["version"], "1.0.0");
    assert_eq!(plugin_beta["version"], "1.0.0");

    let mcp_alpha = std::fs::read_to_string(pdir_alpha.join("mcp_config.json")).unwrap();
    let mcp_beta = std::fs::read_to_string(pdir_beta.join("mcp_config.json")).unwrap();
    assert!(mcp_alpha.contains("ck_alpha_secret") && mcp_alpha.contains("\"alpha\""));
    assert!(!mcp_alpha.contains("ck_beta_secret") && !mcp_alpha.contains("\"beta\""));
    assert!(mcp_beta.contains("ck_beta_secret") && mcp_beta.contains("\"beta\""));
    assert!(!mcp_beta.contains("ck_alpha_secret") && !mcp_beta.contains("\"alpha\""));

    let id_alpha = std::fs::read_to_string(&paths_alpha.identity_path).unwrap();
    let id_beta = std::fs::read_to_string(&paths_beta.identity_path).unwrap();
    assert!(id_alpha.contains("NEXUS_BRIDGE_NAME='alpha'") && id_alpha.contains("s_alpha_1"));
    assert!(id_beta.contains("NEXUS_BRIDGE_NAME='beta'") && id_beta.contains("s_beta_2"));

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let invoke_hook = |script: &Path, name: &str, sid: &str| {
            let mut child = Command::new(script)
                .arg("SessionStart")
                .env("NEXUS_NAME", name)
                .env("NEXUS_SESSION_ID", sid)
                .env_remove("NEXUS_AGENT_ID")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(b"{\"hookEventName\":\"SessionStart\",\"conversationId\":\"conv-iso\"}")
                .unwrap();
            child.wait_with_output().unwrap()
        };

        // Cross-identity hook invocations must fail closed (exit 64) and write nothing.
        let beta_on_alpha = invoke_hook(&paths_alpha.hook_script_path, "beta", "s_beta_2");
        assert_eq!(beta_on_alpha.status.code(), Some(64));
        assert!(!paths_alpha.hook_log_path.exists());

        let alpha_on_beta = invoke_hook(&paths_beta.hook_script_path, "alpha", "s_alpha_1");
        assert_eq!(alpha_on_beta.status.code(), Some(64));
        assert!(!paths_beta.hook_log_path.exists());

        // Matching identities succeed into their own isolated hook logs.
        let alpha_ok = invoke_hook(&paths_alpha.hook_script_path, "alpha", "s_alpha_1");
        assert!(alpha_ok.status.success());
        assert!(paths_alpha.hook_log_path.exists());
        assert!(!paths_beta.hook_log_path.exists());

        let beta_ok = invoke_hook(&paths_beta.hook_script_path, "beta", "s_beta_2");
        assert!(beta_ok.status.success());
        assert!(paths_beta.hook_log_path.exists());
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn parsers_extract_hooks_transcript_and_response_model() {
    let approved_hooks: Vec<AntigravityHookRecord> = HEADED_HOOKS_APPROVED
        .lines()
        .enumerate()
        .map(|(i, line)| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            parse_hook_record(&value, ((i + 1) * 100) as u64)
        })
        .collect();
    assert_eq!(approved_hooks.len(), 8);
    assert!(approved_hooks.iter().all(|r| r.valid));
    assert_eq!(approved_hooks[0].event.as_deref(), Some("SessionStart"));
    assert_eq!(
        approved_hooks[0].conversation_id.as_deref(),
        Some("632049ac-1061-4ea9-afa4-cd26fd562a30")
    );
    assert!(
        approved_hooks[1].is_turn_start(),
        "invocationNum == 0 starts turn"
    );
    assert!(
        !approved_hooks[5].is_turn_start(),
        "invocationNum == 1 continuation must not be a new turn start"
    );
    assert_eq!(
        approved_hooks[2].tool_update,
        Some(AntigravityToolUpdate::Start {
            id: "call_4907699220351481702".into(),
            name: "read_file".into(),
            input: Some(json!({ "Path": "/tmp/agy-headed-approved/workspace/sample.txt" })),
        })
    );
    assert_eq!(
        approved_hooks[3].tool_update,
        Some(AntigravityToolUpdate::Result {
            id: "call_4907699220351481702".into(),
            name: "read_file".into(),
            error: None,
        })
    );
    assert!(approved_hooks[7].is_terminal_stop());
    let boundary = approved_hooks[7].turn_boundary().unwrap();
    assert!(boundary.fully_idle);
    assert_eq!(boundary.termination_reason.as_deref(), Some("NO_TOOL_CALL"));
    assert_eq!(boundary.error, None);

    // Real agy 1.5.14 operator-denied capture: PreToolUse fires with empty stdout, operator deny
    // blocks write_file so PostToolUse never fires, and turn still completes cleanly.
    let denied_hooks: Vec<AntigravityHookRecord> = HEADED_HOOKS_DENIED
        .lines()
        .enumerate()
        .map(|(i, line)| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            parse_hook_record(&value, ((i + 1) * 100) as u64)
        })
        .collect();
    assert_eq!(denied_hooks.len(), 7);
    assert_eq!(denied_hooks[2].event.as_deref(), Some("PreToolUse"));
    assert!(
        !denied_hooks
            .iter()
            .any(|r| r.event.as_deref() == Some("PostToolUse")),
        "operator-denied tool call must have no PostToolUse in real agy 1.5.14 capture"
    );
    assert!(denied_hooks[6].is_terminal_stop());

    let transcript_rows: Vec<serde_json::Value> = HEADED_TRANSCRIPT_APPROVED
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(transcript_rows.len(), 4);

    let user_row = parse_transcript_value(&transcript_rows[0]).unwrap();
    assert_eq!(
        user_row.user_prompt.as_deref(),
        Some("Use read_file to read /tmp/agy-headed-approved/workspace/sample.txt and reply with its exact contents only.")
    );
    assert_eq!(
        extract_user_request(transcript_rows[0]["content"].as_str().unwrap()),
        "Use read_file to read /tmp/agy-headed-approved/workspace/sample.txt and reply with its exact contents only."
    );
    assert_eq!(
        extract_user_request("<USER_REQUEST>\n  keep  \n\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nx\n</ADDITIONAL_METADATA>"),
        "  keep  \n"
    );
    assert_eq!(
        extract_user_request("<USER_REQUEST>\r\n\r\n  lead\r\n</USER_REQUEST>"),
        "\r\n  lead"
    );

    let planner_thinking = parse_transcript_value(&transcript_rows[1]).unwrap();
    assert!(planner_thinking
        .thinking
        .as_deref()
        .is_some_and(|t| t.contains("Attempting to read the specified file path")));
    assert_eq!(planner_thinking.content, None);

    let planner_final = parse_transcript_value(&transcript_rows[3]).unwrap();
    assert_eq!(planner_final.content.as_deref(), Some("hello-b1"));

    let model1 =
        parse_response_model(&transcript_rows[1], "632049ac-1061-4ea9-afa4-cd26fd562a30").unwrap();
    assert_eq!(model1.model, Ok(Some("gemini-4-neon-high".into())));
    assert_eq!(model1.native_message_id, "step-1");
    assert_eq!(model1.usage.as_ref().unwrap().input_tokens, 2118);
    assert_eq!(model1.usage.as_ref().unwrap().cache_read_tokens, Some(7613));
    assert_eq!(model1.usage.as_ref().unwrap().output_tokens, 148);

    let model3 =
        parse_response_model(&transcript_rows[3], "632049ac-1061-4ea9-afa4-cd26fd562a30").unwrap();
    assert_eq!(model3.model, Ok(Some("gemini-4-neon-high".into())));
    assert_eq!(model3.native_message_id, "step-3");
    assert_eq!(model3.usage.as_ref().unwrap().input_tokens, 2112);
    assert_eq!(model3.usage.as_ref().unwrap().cache_read_tokens, Some(7863));
    assert_eq!(model3.usage.as_ref().unwrap().output_tokens, 25);

    let denied_rows: Vec<serde_json::Value> = HEADED_TRANSCRIPT_DENIED
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(denied_rows[2]["status"], "ERROR");
    assert!(denied_rows[2]["error"]
        .as_str()
        .unwrap()
        .contains("operator-policy-denied"));

    assert_eq!(profile().backend().as_str(), "antigravity.transcript");
}

#[tokio::test]
async fn forward_once_emits_structured_events_and_persists_session_and_cursors() {
    let root = temp_dir("forwarder");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_fwd".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: Some(4242),
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let conv_id = "632049ac-1061-4ea9-afa4-cd26fd562a30";
    let transcript_path = root
        .join("brain")
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, HEADED_TRANSCRIPT_APPROVED).unwrap();

    let fixture_transcript_str = format!(
        "/home/tester/.gemini/antigravity-cli/brain/{conv_id}/.system_generated/logs/transcript_full.jsonl"
    );
    let hook_lines =
        HEADED_HOOKS_APPROVED.replace(&fixture_transcript_str, &transcript_path.to_string_lossy());
    std::fs::write(&paths.hook_log_path, hook_lines).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let tools = Arc::new(CaptureToolSink::default());
    let hooks = Arc::new(CaptureHookSink::default());

    let brain_root = root.join("brain");
    let stats = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        Some(tools.clone()),
        Some(hooks.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    assert_eq!(stats.session_start_events, 1);
    assert_eq!(stats.user_input_events, 1);
    assert_eq!(stats.tool_call_events, 2);
    assert_eq!(stats.thinking_events, 1);
    assert_eq!(stats.text_events, 1);
    assert_eq!(stats.turn_end_events, 1);

    let emitted = sink.events.lock().unwrap().clone();
    let kinds: Vec<AgentUpdateKind> = emitted
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::Thinking,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ]
    );

    {
        let obs = tools.observations.lock().unwrap();
        assert_eq!(obs.len(), 2);
        assert_eq!(obs[0].phase, ToolCallPhase::Pre);
        assert_eq!(obs[0].tool, "read_file");
        assert_eq!(obs[1].phase, ToolCallPhase::Post);
        assert!(obs[1].ok);
    }

    {
        let models = hooks.models.lock().unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].model, Ok(Some("gemini-4-neon-high".into())));
        assert_eq!(models[1].model, Ok(Some("gemini-4-neon-high".into())));
    }

    let saved = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.antigravity_session_id.as_deref(), Some(conv_id));
    assert_eq!(
        saved.transcript_path.as_deref(),
        Some(transcript_path.as_path())
    );
    assert!(saved.hook_cursor > 0);
    assert!(saved.transcript_cursor > 0);

    // Re-running with no new bytes must be an idempotent no-op.
    let second = forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink,
        Some(tools),
        Some(hooks),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(second, Default::default());

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b3_conversation_id_and_transcript_path_validation_rejects_traversal_and_symlinks() {
    assert!(validate_conversation_id(
        "632049ac-1061-4ea9-afa4-cd26fd562a30"
    ));
    assert!(validate_conversation_id("conv_live-1"));
    for bad in [
        "", ".", "..", "../other", "a/b", "a\\b", "foo..bar", "id\0x",
    ] {
        assert!(
            !validate_conversation_id(bad),
            "must reject invalid conversationId {bad:?}"
        );
        assert!(
            default_transcript_path_for_conversation(Path::new("/home/tester"), bad).is_none(),
            "default_transcript_path_for_conversation must reject {bad:?}"
        );
        if !bad.is_empty() {
            let parsed = parse_hook_record(
                &json!({
                    "event": "SessionStart",
                    "payload": {
                        "hookEventName": "SessionStart",
                        "conversationId": bad
                    }
                }),
                10,
            );
            assert!(
                !parsed.valid && parsed.conversation_id.is_none(),
                "parse_hook_record must reject malformed conversationId {bad:?}"
            );
            assert!(
                AntigravityHarness
                    .requested_native_resume_key(&["--conversation".into(), bad.into()])
                    .is_err(),
                "requested_native_resume_key must reject {bad:?}"
            );
        }
    }

    let root = temp_dir("b3-path-pinning");
    let brain_root = root.join("brain");
    let conv_a = brain_root
        .join("conv-a")
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let conv_b = brain_root
        .join("conv-b")
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(conv_a.parent().unwrap()).unwrap();
    std::fs::create_dir_all(conv_b.parent().unwrap()).unwrap();
    std::fs::write(&conv_a, "{}\n").unwrap();
    std::fs::write(&conv_b, "{}\n").unwrap();

    assert!(validate_transcript_path_under_brain_root(&brain_root, "conv-a", &conv_a).is_some());
    assert!(
        validate_transcript_path_under_brain_root(&brain_root, "conv-a", &conv_b).is_none(),
        "must reject another conversation's brain dir"
    );
    assert!(
        validate_transcript_path_under_brain_root(&brain_root, "conv-a", Path::new("/etc/passwd"))
            .is_none(),
        "must reject out-of-root path"
    );

    #[cfg(unix)]
    {
        let symlink_path = brain_root
            .join("conv-a")
            .join(".system_generated")
            .join("logs")
            .join("evil.jsonl");
        std::os::unix::fs::symlink(&conv_b, &symlink_path).unwrap();
        assert!(
            validate_transcript_path_under_brain_root(&brain_root, "conv-a", &symlink_path)
                .is_none(),
            "must reject symlinked transcript file"
        );
        assert!(
            AntigravityTranscriptRead::open(&symlink_path).is_err(),
            "AntigravityTranscriptRead::open must refuse symlinks"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn b3_subagent_foreign_conversation_never_overwrites_pinned_root_binding_or_transcript() {
    let root = temp_dir("b3-root-pin");
    let brain_root = root.join("brain");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_pin".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let conv_root = "632049ac-1061-4ea9-afa4-cd26fd562a30";
    let conv_sub = "4d259600-a93a-499e-851c-5fb640a91ef5";
    let transcript_root = brain_root
        .join(conv_root)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let transcript_sub = brain_root
        .join(conv_sub)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_root.parent().unwrap()).unwrap();
    std::fs::create_dir_all(transcript_sub.parent().unwrap()).unwrap();
    std::fs::write(&transcript_root, HEADED_TRANSCRIPT_APPROVED).unwrap();
    std::fs::write(&transcript_sub, HEADED_TRANSCRIPT_DENIED).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: Some(conv_root.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: Some(transcript_root.clone()),
            bridge_pid: Some(4242),
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // First poll: root conversation hooks establish normal baseline.
    let fixture_path = format!(
        "/home/tester/.gemini/antigravity-cli/brain/{conv_root}/.system_generated/logs/transcript_full.jsonl"
    );
    let initial_hooks =
        HEADED_HOOKS_APPROVED.replace(&fixture_path, &transcript_root.to_string_lossy());
    std::fs::write(&paths.hook_log_path, &initial_hooks).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let first = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(first.text_events, 1);
    assert_eq!(first.turn_end_events, 1);

    let after_first = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_first.antigravity_session_id.as_deref(),
        Some(conv_root)
    );
    assert_eq!(
        after_first.transcript_path.as_deref(),
        Some(transcript_root.as_path())
    );
    let root_cursor_before = after_first.transcript_cursor;

    // Now a subagent inherits the parent's plugin and fires SessionStart/PreInvocation/Stop
    // carrying its own foreign conversationId + transcriptPath!
    {
        use std::io::Write;
        let sub_fixture = format!(
            "/home/tester/.gemini/antigravity-cli/brain/{conv_sub}/.system_generated/logs/transcript_full.jsonl"
        );
        let sub_hooks =
            HEADED_HOOKS_DENIED.replace(&sub_fixture, &transcript_sub.to_string_lossy());
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        hf.write_all(sub_hooks.as_bytes()).unwrap();
    }

    let second = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        second,
        Default::default(),
        "foreign subagent hook records must not emit parent session events or read subagent transcript"
    );

    let after_sub = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_sub.antigravity_session_id.as_deref(),
        Some(conv_root),
        "subagent foreign conversationId must NEVER overwrite pinned root antigravity_session_id"
    );
    assert_eq!(
        after_sub.transcript_path.as_deref(),
        Some(transcript_root.as_path()),
        "subagent foreign transcriptPath must NEVER replace pinned root transcript_path"
    );
    assert_eq!(
        after_sub.transcript_cursor, root_cursor_before,
        "subagent events must not disturb pinned root transcript cursor"
    );
    assert!(
        after_sub.hook_cursor > after_first.hook_cursor,
        "hook_cursor still advances past ignored subagent records"
    );

    // Storage layer itself must also refuse overwriting a pinned root conversationId with a
    // different conversationId.
    let overwrite_err = AntigravityRuntimeStateRepo::new(&store)
        .set_session(&session, conv_sub, Some(transcript_sub.clone()))
        .await;
    assert!(
        overwrite_err.is_err(),
        "storage set_session must refuse overwriting pinned root conversationId"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn b3_unrelated_record_transcript_path_is_ignored_and_atomic_bind_updates_together() {
    let root = temp_dir("b3-unrelated-path");
    let brain_root = root.join("brain");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_unrel".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: Some(4242),
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let conv_root = "conv-root-1";
    let conv_other = "conv-other-2";
    let transcript_other = brain_root
        .join(conv_other)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_other.parent().unwrap()).unwrap();
    std::fs::write(&transcript_other, HEADED_TRANSCRIPT_APPROVED).unwrap();

    // First record pins conv_root WITHOUT a transcriptPath; second record is from conv_other
    // WITH transcript_other. Forwarder must NOT borrow conv_other's path for conv_root!
    let hooks_body = format!(
        "{}\n{}\n",
        json!({
            "event": "SessionStart",
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": conv_root
            }
        }),
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_other,
                "invocationNum": 0,
                "transcriptPath": transcript_other.to_string_lossy()
            }
        })
    );
    std::fs::write(&paths.hook_log_path, hooks_body).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let stats = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(stats.session_start_events, 1);
    assert_eq!(stats.text_events, 0);

    let saved = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.antigravity_session_id.as_deref(), Some(conv_root));
    assert_eq!(
        saved.transcript_path, None,
        "must never borrow transcript_path from an unrelated conversation record"
    );
    assert_eq!(saved.transcript_cursor, 0);

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b4_missing_or_mistyped_invocation_num_and_fully_idle_are_not_turn_start_or_terminal_stop() {
    let missing_inv = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-1",
                "lastUserInput": "hello"
            }
        }),
        10,
    );
    assert!(
        !missing_inv.is_turn_start(),
        "missing invocationNum must NOT default to 0 / turn start"
    );

    let wrong_type_inv = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-1",
                "invocationNum": "0",
                "lastUserInput": "hello"
            }
        }),
        20,
    );
    assert!(
        !wrong_type_inv.is_turn_start(),
        "mistyped invocationNum must NOT count as turn start"
    );

    let nonzero_inv = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-1",
                "invocationNum": 1,
                "lastUserInput": "hello"
            }
        }),
        30,
    );
    assert!(!nonzero_inv.is_turn_start());

    let missing_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-1",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        40,
    );
    assert!(
        !missing_idle.is_terminal_stop(),
        "missing fullyIdle must NOT default to true / terminal stop"
    );
    assert!(missing_idle.turn_boundary().is_none());

    let null_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-1",
                "fullyIdle": null
            }
        }),
        50,
    );
    assert!(!null_idle.is_terminal_stop());
    assert!(null_idle.turn_boundary().is_none());

    let wrong_type_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-1",
                "fullyIdle": "true"
            }
        }),
        60,
    );
    assert!(!wrong_type_idle.is_terminal_stop());
    assert!(wrong_type_idle.turn_boundary().is_none());

    let false_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-1",
                "fullyIdle": false
            }
        }),
        70,
    );
    assert!(!false_idle.is_terminal_stop());
    assert!(false_idle.turn_boundary().is_none());

    let explicit_true = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-1",
                "fullyIdle": true,
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        80,
    );
    assert!(explicit_true.is_terminal_stop());
    assert_eq!(
        explicit_true.turn_boundary().map(|b| b.fully_idle),
        Some(true)
    );
}

#[tokio::test]
async fn b5_zero_row_storage_updates_return_error() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let repo = AntigravityRuntimeStateRepo::new(&store);
    let missing = SessionId("s_missing_row".into());

    assert!(
        repo.set_cursors(&missing, Some(10), Some(20))
            .await
            .is_err(),
        "zero-row set_cursors must return Err"
    );
    assert!(
        repo.set_session(&missing, "conv-1", None).await.is_err(),
        "zero-row set_session must return Err"
    );
    assert!(
        repo.bind_session_transcript_and_cursor(&missing, "conv-1", None, 0)
            .await
            .is_err(),
        "zero-row bind_session_transcript_and_cursor must return Err"
    );
    assert!(
        repo.set_transcript_path_and_cursor(&missing, std::path::PathBuf::from("/tmp/x"), 0)
            .await
            .is_err(),
        "zero-row set_transcript_path_and_cursor must return Err"
    );
    assert!(
        repo.set_process_detail(&missing, Some(1234)).await.is_err(),
        "zero-row set_process_detail must return Err"
    );
    assert!(
        repo.set_tmux(&missing, None, "tmux-1").await.is_err(),
        "zero-row set_tmux must return Err"
    );
}

#[tokio::test]
async fn b5_restart_adoption_restores_identities_and_eof_cursors_with_zero_replay_and_forwards_new_events(
) {
    let root = temp_dir("b5-adoption");
    let brain_root = root.join("brain");
    let session = SessionId("s_agy_adopt".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let conv_id = "632049ac-1061-4ea9-afa4-cd26fd562a30";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, HEADED_TRANSCRIPT_APPROVED).unwrap();

    let fixture_path = format!(
        "/home/tester/.gemini/antigravity-cli/brain/{conv_id}/.system_generated/logs/transcript_full.jsonl"
    );
    let old_hooks =
        HEADED_HOOKS_APPROVED.replace(&fixture_path, &transcript_path.to_string_lossy());
    std::fs::write(&paths.hook_log_path, &old_hooks).unwrap();

    let expected_hook_eof = std::fs::metadata(&paths.hook_log_path).unwrap().len() as i64;
    let expected_transcript_eof = std::fs::metadata(&transcript_path).unwrap().len() as i64;

    // Fresh in-memory store simulates daemon restart where volatile antigravity_runtime_state
    // was wiped while hooks.jsonl and transcript_full.jsonl remain on disk.
    let restarted_store = Arc::new(Store::open(":memory:").await.unwrap());
    restarted_store.migrate().await.unwrap();
    let repo = AntigravityRuntimeStateRepo::new(&restarted_store);

    let adopted = repo
        .ensure_adopted_baseline(
            &session,
            &paths,
            Some(&root.join("cwd")),
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();
    assert_eq!(adopted.antigravity_session_id.as_deref(), Some(conv_id));
    assert_eq!(
        adopted.transcript_path.as_deref(),
        Some(transcript_path.as_path())
    );
    assert_eq!(adopted.hook_cursor, expected_hook_eof);
    assert_eq!(adopted.transcript_cursor, expected_transcript_eof);

    // First forward pass after adoption must replay ZERO historical events.
    let sink = Arc::new(CaptureSink::default());
    let first = forward_once_with_observations_in_brain_root(
        restarted_store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        first,
        Default::default(),
        "adoption must replay zero historical events"
    );
    assert!(sink.events.lock().unwrap().is_empty());

    // Now append a brand-new turn to hooks.jsonl + transcript_full.jsonl and confirm it streams.
    {
        use std::io::Write;
        let mut tf = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            tf,
            "{}",
            json!({
                "step_index": 10,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-11-23T05:00:00Z",
                "model": "gemini-4-neon-high",
                "input_tokens": 500,
                "cache_read_tokens": 100,
                "output_tokens": 20,
                "content": "post-restart-reply"
            })
        )
        .unwrap();

        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "lastUserInput": "after restart",
                    "transcriptPath": transcript_path.to_string_lossy()
                }
            })
        )
        .unwrap();
        writeln!(
            hf,
            "{}",
            json!({
                "event": "Stop",
                "payload": {
                    "hookEventName": "Stop",
                    "conversationId": conv_id,
                    "fullyIdle": true,
                    "terminationReason": "NO_TOOL_CALL",
                    "transcriptPath": transcript_path.to_string_lossy()
                }
            })
        )
        .unwrap();
    }

    let second = forward_once_with_observations_in_brain_root(
        restarted_store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(second.user_input_events, 1);
    assert_eq!(second.text_events, 1);
    assert_eq!(second.turn_end_events, 1);

    let after = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    assert!(after.hook_cursor > expected_hook_eof);
    assert!(after.transcript_cursor > expected_transcript_eof);

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn m6_split_authority_rejects_missing_capsule_and_preserves_discovered_resume_key() {
    let root = temp_dir("m6-split-capsule");
    let identity_db = root.join("identity.db");
    let daemon_store = nexus_store::DaemonStore::open(identity_db.to_str().unwrap())
        .await
        .unwrap();
    let store = daemon_store.compatibility_store();
    assert!(store.has_split_authority());

    let session = SessionId("s_agy_m6_capsule".into());
    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: root.join("bridge"),
        antigravity_session_id: None,
        launch_cwd: root.join("cwd"),
        transcript_path: None,
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    // Without an identity_sessions capsule row, set_session and bind_session_transcript_and_cursor
    // must NOT silently discard the zero-row update from IdentitySessions::set_native_resume_key.
    assert!(
        repo.set_session(&session, "conv-m6-missing", None)
            .await
            .is_err(),
        "set_session must fail in split-authority mode when resurrection capsule is absent"
    );
    assert!(
        repo.bind_session_transcript_and_cursor(&session, "conv-m6-missing", None, 0)
            .await
            .is_err(),
        "bind_session_transcript_and_cursor must fail when resurrection capsule is absent"
    );

    // Once the resurrection capsule exists BEFORE native observation, recording the discovered key
    // succeeds AND a later descriptor upsert with `native_resume_key: None` preserves it.
    let capsules = nexus_store::repos::IdentitySessions::new(&store);
    capsules
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_m6".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headed".into(),
            backend: Some("pty".into()),
            cwd: Some(root.join("cwd").to_string_lossy().into_owned()),
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();

    repo.set_session(&session, "conv-m6-discovered", None)
        .await
        .unwrap();
    let after_discover = capsules.find(&session.0).await.unwrap().unwrap();
    assert_eq!(
        after_discover.native_resume_key.as_deref(),
        Some("conv-m6-discovered")
    );

    // Final descriptor upsert (e.g. stamping client_key after registration) passes None for
    // native_resume_key and must NOT erase the already-discovered key.
    capsules
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_m6".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headed".into(),
            backend: Some("pty".into()),
            cwd: Some(root.join("cwd").to_string_lossy().into_owned()),
            native_resume_key: None,
            client_key: Some("ck_m6".into()),
        })
        .await
        .unwrap();
    let after_final = capsules.find(&session.0).await.unwrap().unwrap();
    assert_eq!(
        after_final.native_resume_key.as_deref(),
        Some("conv-m6-discovered"),
        "later descriptor upsert with None must preserve discovered native_resume_key"
    );
    assert_eq!(after_final.client_key.as_deref(), Some("ck_m6"));

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn m9_two_turns_in_one_poll_stay_ordered_with_turn_ids_and_background_output_tagged() {
    let root = temp_dir("m9-turn-order");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_m9_order".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-m9-order";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let hooks_data = [
        json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"turn one","transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"PreToolUse","payload":{"hookEventName":"PreToolUse","conversationId":conv_id,"stepIdx":2,"toolCall":{"id":"tc-1","name":"read_file","args":{"path":"a.rs"}}}}),
        json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}}),
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"turn two","transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}}),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    std::fs::write(&paths.hook_log_path, hooks_data).unwrap();

    let transcript_data = [
        json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nturn one\n</USER_REQUEST>"}),
        json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer one","model":"gemini-4"}),
        json!({"step_index":2,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nturn two\n</USER_REQUEST>"}),
        json!({"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer two","model":"gemini-4"}),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    std::fs::write(&transcript_path, transcript_data).unwrap();

    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let events = sink.events.lock().unwrap().clone();
    let summary: Vec<(AgentUpdateKind, String)> = events
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate { kind, data, .. } => Some((
                *kind,
                data.get("text")
                    .or_else(|| data.get("tool"))
                    .or_else(|| data.get("reason"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (AgentUpdateKind::UserInput, "turn one".to_string()),
            (AgentUpdateKind::ToolCall, "read_file".to_string()),
            (AgentUpdateKind::Text, "answer one".to_string()),
            (AgentUpdateKind::TurnEnd, "NO_TOOL_CALL".to_string()),
            (AgentUpdateKind::UserInput, "turn two".to_string()),
            (AgentUpdateKind::Text, "answer two".to_string()),
            (AgentUpdateKind::TurnEnd, "NO_TOOL_CALL".to_string()),
        ],
        "two turns in one poll must stay strictly ordered per turn"
    );

    // Every UserInput must carry a non-null promptId and matching nativeTurnId with its answer & TurnEnd.
    let turn1_id = match &events[0] {
        WsEvent::AgentUpdate { data, .. } => {
            assert!(
                data["promptId"].as_str().is_some_and(|s| !s.is_empty()),
                "UserInput must carry a non-null promptId: {data}"
            );
            data["nativeTurnId"]
                .as_str()
                .expect("UserInput must carry nativeTurnId")
                .to_string()
        }
        _ => unreachable!(),
    };
    for idx in [1usize, 2, 3] {
        if let WsEvent::AgentUpdate { data, .. } = &events[idx] {
            assert_eq!(
                data["nativeTurnId"].as_str(),
                Some(turn1_id.as_str()),
                "event {idx} must correlate with turn 1: {data}"
            );
        }
    }

    // Autonomous / post-Stop output with no open turn must be tagged explicitly as background.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","content":"late background note","model":"gemini-4"})
        )
        .unwrap();
    }
    sink.events.lock().unwrap().clear();
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    let bg = sink.events.lock().unwrap().clone();
    assert_eq!(bg.len(), 1);
    match &bg[0] {
        WsEvent::AgentUpdate { kind, data, .. } => {
            assert_eq!(*kind, AgentUpdateKind::Text);
            assert_eq!(data["text"], "late background note");
            assert_eq!(data["attribution"], "background");
            assert_eq!(data["uncorrelated"], true);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn m9_transcript_read_failure_still_checkpoints_published_hooks_without_republish() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("m9-hook-checkpoint");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_m9_ckpt".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-m9-ckpt";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","content":"later answer"})
        ),
    )
    .unwrap();
    // Make transcript unreadable so open() fails while symlink_metadata validation succeeds.
    std::fs::set_permissions(&transcript_path, std::fs::Permissions::from_mode(0o000)).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"hello","transcriptPath":transcript_path.to_string_lossy()}})
        ),
    )
    .unwrap();

    let sink = Arc::new(CaptureSink::default());
    let first = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await;
    assert!(first.is_err(), "unreadable transcript must return an error");

    // Restore read permissions and retry: hooks published before the failure must NOT republish.
    std::fs::set_permissions(&transcript_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let emitted_after_first = sink.events.lock().unwrap().len();
    let second = forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(second.text_events, 1, "transcript text must now be emitted");
    if emitted_after_first > 0 {
        assert_eq!(
            second.user_input_events, 0,
            "already-published hook events must not be republished on retry"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn m10_malformed_line_advances_monotonically_and_truncation_resets_cleanly() {
    let root = temp_dir("m10-offset-and-truncate");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_m10".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-m10";

    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        antigravity_session_id: Some(conv_id.to_string()),
        launch_cwd: root.join("cwd"),
        transcript_path: None,
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    // Malformed line BEFORE a valid record followed by another malformed line and a second valid record.
    let hooks_raw = format!(
        "not-json-at-all-padding-line-1234567890\n{}\n{{broken\n{}\n",
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"after corrupt 1"}}),
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"after corrupt 2"}}),
    );
    std::fs::write(&paths.hook_log_path, &hooks_raw).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let first = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(first.user_input_events, 2);
    let state_after_first = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    assert_eq!(
        state_after_first.hook_cursor as usize,
        hooks_raw.len(),
        "cursor must advance to full EOF without regressing to a subslice-relative offset"
    );

    // Second poll with no new bytes must emit zero duplicate events (proves no regression loop).
    let noop = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(noop.user_input_events, 0);

    // Truncate / replace the hook log with a SHORTER valid record: cursor must reset cleanly and emit it.
    let replaced_raw = format!(
        "{}\n",
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"after truncate"}}),
    );
    assert!(replaced_raw.len() < hooks_raw.len());
    std::fs::write(&paths.hook_log_path, &replaced_raw).unwrap();

    let after_trunc = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        after_trunc.user_input_events, 1,
        "truncation/replacement must reset cursor and emit the new record"
    );
    let state_after_trunc = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    assert_eq!(state_after_trunc.hook_cursor as usize, replaced_raw.len());

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn m11_bounded_pass_drains_large_log_and_hook_script_bounds_oversized_stdin() {
    let root = temp_dir("m11-bounded");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_m11".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-m11";

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: Some(conv_id.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let mut bulk = String::new();
    for i in 0..200 {
        bulk.push_str(
            &json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":format!("msg-{i}")}})
                .to_string(),
        );
        bulk.push('\n');
    }
    std::fs::write(&paths.hook_log_path, &bulk).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let pass1 = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert!(
        pass1.user_input_events > 0 && pass1.user_input_events < 200,
        "single forwarder pass must cap work instead of draining all 200 records at once: got {}",
        pass1.user_input_events
    );
    let mut total = pass1.user_input_events;
    for _ in 0..8 {
        let next = forward_once_with_observations_in_brain_root(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();
        total += next.user_input_events;
        if next.user_input_events == 0 {
            break;
        }
    }
    assert_eq!(
        total, 200,
        "bounded passes must eventually drain all 200 records"
    );

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        use std::process::{Command, Stdio};

        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        std::fs::remove_file(&paths.hook_log_path).unwrap();

        let huge_payload = format!("{{\"data\":\"{}\"}}", "x".repeat(300 * 1024));
        let mut child = Command::new(&paths.hook_script_path)
            .arg("PostToolUse")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(huge_payload.as_bytes());
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "hook script must handle oversized stdin cleanly"
        );
        let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
        assert!(
            logged.len() < 4096,
            "oversized stdin must be bounded instead of written verbatim ({} bytes)",
            logged.len()
        );
        let parsed: serde_json::Value = serde_json::from_str(logged.trim()).unwrap();
        assert_eq!(parsed["event"], "PostToolUse");
        assert_eq!(parsed["payload"]["truncated"], true);
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn hook_script_preserves_fragmented_below_limit_stdin_and_bounds_oversized() {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::process::{Command, Stdio};

    let root = temp_dir("r2-fragmented-stdin");
    let session = SessionId("s_agy_r2".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    // (a) Valid 2,052-byte JSON payload delivered in >65 fragmented short pipe writes (16 bytes
    //     every 1ms -> 129 separate writes) must NOT be truncated by short-read block counting.
    let body = "a".repeat(2020);
    let fragmented_payload = format!("{{\"hookEventName\":\"PreInvocation\",\"msg\":\"{body}\"}}");
    assert!(fragmented_payload.len() > 2000 && fragmented_payload.len() < 4096);
    {
        let mut child = Command::new(&paths.hook_script_path)
            .arg("PreInvocation")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let payload_bytes = fragmented_payload.as_bytes().to_vec();
        let writer = std::thread::spawn(move || {
            for chunk in payload_bytes.chunks(16) {
                stdin.write_all(chunk).unwrap();
                stdin.flush().unwrap();
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        let out = child.wait_with_output().unwrap();
        writer.join().unwrap();
        assert!(
            out.status.success(),
            "fragmented stdin failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // (b) Single-write valid JSON payload.
    {
        let mut child = Command::new(&paths.hook_script_path)
            .arg("Stop")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(br#"{"hookEventName":"Stop","fullyIdle":true}"#)
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
    }

    // (c) Oversized >262144-byte payload must emit a valid truncated JSON envelope.
    {
        let huge = format!("{{\"data\":\"{}\"}}", "z".repeat(270 * 1024));
        let mut child = Command::new(&paths.hook_script_path)
            .arg("PostToolUse")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(huge.as_bytes());
        }
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
    }

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let lines: Vec<serde_json::Value> = logged
        .lines()
        .map(|l| {
            serde_json::from_str(l)
                .unwrap_or_else(|e| panic!("invalid JSON line in hooks.jsonl ({e}): {l:?}"))
        })
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["event"], "PreInvocation");
    assert_eq!(
        lines[0]["payload"]["msg"].as_str(),
        Some(body.as_str()),
        "fragmented below-limit JSON payload must be preserved completely without truncation"
    );
    assert!(lines[0]["payload"].get("truncated").is_none());
    assert_eq!(lines[1]["event"], "Stop");
    assert_eq!(lines[1]["payload"]["fullyIdle"], true);
    assert_eq!(lines[2]["event"], "PostToolUse");
    assert_eq!(lines[2]["payload"]["truncated"], true);

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn launch_settings_write_and_corrupt_read_errors_propagate_and_clean_reopen_recovers() {
    let root = temp_dir("r5-launch-settings");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let repo = AntigravityRuntimeStateRepo::new(&store);

    // (a) Deterministic write failure: place a directory at `launch_settings.json`.
    let session_fail = SessionId("s_agy_r5_fail".into());
    let paths_fail = AntigravityNativeBridgePaths::new(&root.join("state"), &session_fail);
    std::fs::create_dir_all(paths_fail.bridge_dir.join("launch_settings.json")).unwrap();
    let write_err = repo
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session_fail.clone(),
            bridge_dir: paths_fail.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: vec!["/work/r5".into()],
            execution_mode: Some("plan".into()),
        })
        .await;
    assert!(
        write_err.is_err(),
        "upsert_launch must propagate durable launch_settings.json write failure instead of returning Ok(())"
    );

    // (b) Corrupt launch_settings.json on read must return Err, never silently default to auto.
    let session_corrupt = SessionId("s_agy_r5_corrupt".into());
    let paths_corrupt = AntigravityNativeBridgePaths::new(&root.join("state"), &session_corrupt);
    std::fs::create_dir_all(&paths_corrupt.bridge_dir).unwrap();
    std::fs::write(
        paths_corrupt.bridge_dir.join("launch_settings.json"),
        b"{corrupt-json",
    )
    .unwrap();
    let read_err = repo
        .find_revive_spec(&session_corrupt, Some(&root.join("state")))
        .await;
    assert!(
        read_err.is_err(),
        "corrupt launch_settings.json must fail closed instead of silently defaulting"
    );

    // (c) Clean durable write survives volatile sidecar DB reset and recovers `--mode plan` + `--add-dir`.
    let session_ok = SessionId("s_agy_r5_ok".into());
    let state_root = root.join("state");
    let paths_ok = AntigravityNativeBridgePaths::new(&state_root, &session_ok);
    std::fs::create_dir_all(&paths_ok.bridge_dir).unwrap();
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session_ok.clone(),
        bridge_dir: paths_ok.bridge_dir.clone(),
        antigravity_session_id: Some("conv-r5-ok".into()),
        launch_cwd: root.join("cwd"),
        transcript_path: None,
        bridge_pid: None,
        add_dirs: vec!["/work/r5-clean".into()],
        execution_mode: Some("plan".into()),
    })
    .await
    .unwrap();

    let reopened_store = Arc::new(Store::open(":memory:").await.unwrap());
    reopened_store.migrate().await.unwrap();
    let (_, recovered_dirs, recovered_mode) = AntigravityRuntimeStateRepo::new(&reopened_store)
        .find_revive_spec(&session_ok, Some(&state_root))
        .await
        .unwrap();
    assert_eq!(recovered_dirs, vec!["/work/r5-clean".to_string()]);
    assert_eq!(recovered_mode.as_deref(), Some("plan"));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn build_revive_tail_preserves_exact_add_dir_path_bytes() {
    use nexus_harness_antigravity::headed::build_revive_tail;

    let trailing = "/tmp/workspace-with-trailing-space ".to_string();
    let ordinary = "/tmp/ordinary-workspace".to_string();
    let tail = build_revive_tail(
        "conv-r6",
        &[trailing.clone(), ordinary.clone(), trailing.clone()],
        Some(" plan "),
    );
    assert_eq!(
        tail,
        vec![
            "--conversation",
            "conv-r6",
            "--mode",
            "plan",
            "--add-dir",
            "/tmp/workspace-with-trailing-space ",
            "--add-dir",
            "/tmp/ordinary-workspace",
        ],
        "build_revive_tail must preserve exact filesystem path bytes without trimming"
    );
}

#[tokio::test]
async fn split_poll_mismatched_delayed_transcript_never_borrows_next_hook_turn_id() {
    use std::io::Write;

    let root = temp_dir("r3-split-poll-mismatch");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_r3".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r3";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    // Transcript file exists in poll 1 but is still empty.
    std::fs::write(&transcript_path, "").unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Poll 1: Turn A's hooks arrive while transcript is still empty.
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"prompt A","transcriptPath":transcript_path.to_string_lossy()}}),
            json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}}),
        ),
    )
    .unwrap();

    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    sink.events.lock().unwrap().clear();

    // Poll 2: Turn B's hooks land alongside delayed transcript for Turn A (`USER_INPUT prompt A` / `answer A`).
    {
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"prompt B","transcriptPath":transcript_path.to_string_lossy()}})
        )
        .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}})
        )
        .unwrap();
    }
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n{}\n",
            json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nprompt A\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer A","model":"gemini-4"}),
        ),
    )
    .unwrap();

    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let events = sink.events.lock().unwrap().clone();
    let turn_b_id = events
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } if data["text"] == "prompt B" => data["nativeTurnId"].as_str().map(str::to_string),
            _ => None,
        })
        .expect("Turn B UserInput must be emitted with nativeTurnId");
    let answer_a = events
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "answer A" => Some(data.clone()),
            _ => None,
        })
        .expect("delayed answer A must still be emitted");
    assert_ne!(
        answer_a.get("nativeTurnId").and_then(|v| v.as_str()),
        Some(turn_b_id.as_str()),
        "explicitly mismatched delayed transcript A must NEVER borrow Turn B's nativeTurnId: {answer_a}"
    );
    assert_eq!(
        answer_a["attribution"], "background",
        "mismatched delayed transcript A must be tagged as uncorrelated background output: {answer_a}"
    );
    assert_eq!(answer_a["uncorrelated"], true);

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn two_poll_fresh_discovery_emits_turn1_while_external_resume_starts_at_eof() {
    use std::io::Write;

    let root = temp_dir("r4-two-poll-fresh-vs-resume");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let brain_root = root.join("brain");

    // (1) Fresh session: Poll 1 observes SessionStart WITHOUT transcriptPath; Poll 2 observes
    //     PreInvocation WITH transcriptPath after Turn 1 answer is already written.
    let fresh_session = SessionId("s_agy_r4_fresh".into());
    let fresh_paths = AntigravityNativeBridgePaths::new(&root.join("state"), &fresh_session);
    std::fs::create_dir_all(&fresh_paths.bridge_dir).unwrap();
    let fresh_conv = "conv-r4-fresh";
    let fresh_transcript = brain_root
        .join(fresh_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(fresh_transcript.parent().unwrap()).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: fresh_session.clone(),
            bridge_dir: fresh_paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Poll 1: SessionStart without transcriptPath.
    std::fs::write(
        &fresh_paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":fresh_conv}})
        ),
    )
    .unwrap();
    let fresh_sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        fresh_session.clone(),
        fresh_paths.clone(),
        fresh_sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    // Poll 2: transcript appears with Turn 1 answer already written + PreInvocation with path.
    std::fs::write(
        &fresh_transcript,
        format!(
            "{}\n{}\n",
            json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nfresh hi\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"fresh turn 1 answer","model":"gemini-4"}),
        ),
    )
    .unwrap();
    {
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&fresh_paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":fresh_conv,"invocationNum":0,"lastUserInput":"fresh hi","transcriptPath":fresh_transcript.to_string_lossy()}})
        )
        .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":fresh_conv,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}})
        )
        .unwrap();
    }
    let fresh_poll2 = forward_once_with_observations_in_brain_root(
        store.clone(),
        fresh_session,
        fresh_paths,
        fresh_sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        fresh_poll2.text_events, 1,
        "two-poll fresh session discovery must start at byte 0 and emit Turn 1 Text"
    );

    // (2) External resume negative mirror: launched WITH explicit `--conversation`, transcript
    //     path absent at launch and discovered in poll 1 with historical bytes -> starts at EOF.
    let resume_session = SessionId("s_agy_r4_resume".into());
    let resume_paths = AntigravityNativeBridgePaths::new(&root.join("state"), &resume_session);
    std::fs::create_dir_all(&resume_paths.bridge_dir).unwrap();
    let resume_conv = "conv-r4-resume";
    let resume_transcript = brain_root
        .join(resume_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(resume_transcript.parent().unwrap()).unwrap();
    std::fs::write(
        &resume_transcript,
        format!(
            "{}\n",
            json!({"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","content":"old historical answer","model":"gemini-4"})
        ),
    )
    .unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: resume_session.clone(),
            bridge_dir: resume_paths.bridge_dir.clone(),
            antigravity_session_id: Some(resume_conv.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    std::fs::write(
        &resume_paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":resume_conv,"transcriptPath":resume_transcript.to_string_lossy()}})
        ),
    )
    .unwrap();
    let resume_sink = Arc::new(CaptureSink::default());
    let resume_poll1 = forward_once_with_observations_in_brain_root(
        store,
        resume_session,
        resume_paths,
        resume_sink,
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        resume_poll1.text_events, 0,
        "external resume first transcript discovery must seed EOF with zero historical replay"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn three_poll_open_turn_b_never_borrows_for_delayed_transcript_a() {
    use std::io::Write;

    let root = temp_dir("r3-three-poll-open-b-mismatch");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_r3_3poll_neg".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r3-3poll-neg";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "").unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Poll 1: Hook A PreInvocation("prompt A") + Stop with empty transcript.
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"prompt A","transcriptPath":transcript_path.to_string_lossy()}}),
            json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"terminationReason":"NO_TOOL_CALL"}}),
        ),
    )
    .unwrap();

    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    sink.events.lock().unwrap().clear();

    // Poll 2: Hook B PreInvocation("prompt B") WITHOUT Stop (B remains open), transcript still empty.
    {
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"prompt B","transcriptPath":transcript_path.to_string_lossy()}})
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let turn_b_id = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } if data["text"] == "prompt B" => data["nativeTurnId"].as_str().map(str::to_string),
            _ => None,
        })
        .expect("Poll 2 must emit Turn B UserInput with nativeTurnId");
    sink.events.lock().unwrap().clear();

    // Poll 3: No new hooks; delayed transcript arrives with USER_INPUT "prompt A" + "answer A".
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n{}\n",
            json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nprompt A\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer A","model":"gemini-4"}),
        ),
    )
    .unwrap();
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let answer_a = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "answer A" => Some(data.clone()),
            _ => None,
        })
        .expect("Poll 3 must still emit delayed answer A");
    assert_ne!(
        answer_a.get("nativeTurnId").and_then(|v| v.as_str()),
        Some(turn_b_id.as_str()),
        "3-poll open Turn B must NEVER lend its nativeTurnId to delayed transcript A: {answer_a}"
    );
    assert_eq!(
        answer_a["attribution"], "background",
        "delayed transcript A arriving in Poll 3 while Turn B is open must be background: {answer_a}"
    );
    assert_eq!(answer_a["uncorrelated"], true);

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn three_poll_open_turn_b_correlates_matching_prompt_b_transcript() {
    use std::io::Write;

    let root = temp_dir("r3-three-poll-open-b-match");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_r3_3poll_pos".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r3-3poll-pos";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "").unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Poll 1: SessionStart + empty transcript.
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
        ),
    )
    .unwrap();
    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    // Poll 2: Hook B PreInvocation("prompt B") WITHOUT Stop, transcript still empty.
    {
        let mut hf = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            hf,
            "{}",
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"prompt B","transcriptPath":transcript_path.to_string_lossy()}})
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    let turn_b_id = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } if data["text"] == "prompt B" => data["nativeTurnId"].as_str().map(str::to_string),
            _ => None,
        })
        .expect("Poll 2 must emit Turn B UserInput with nativeTurnId");
    sink.events.lock().unwrap().clear();

    // Poll 3: No hooks; matching transcript arrives with USER_INPUT "prompt B" + "answer B".
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n{}\n",
            json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nprompt B\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer B","model":"gemini-4"}),
        ),
    )
    .unwrap();
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let answer_b = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "answer B" => Some(data.clone()),
            _ => None,
        })
        .expect("Poll 3 must emit answer B");
    assert_eq!(
        answer_b.get("nativeTurnId").and_then(|v| v.as_str()),
        Some(turn_b_id.as_str()),
        "matching Poll 3 transcript for open Turn B must correlate to Turn B's nativeTurnId: {answer_b}"
    );
    assert!(answer_b.get("uncorrelated").is_none());

    // Poll 4: Continuation PLANNER_RESPONSE without a new USER_INPUT also stays correlated to B.
    sink.events.lock().unwrap().clear();
    {
        let mut tf = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            tf,
            "{}",
            json!({"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer B part 2","model":"gemini-4"})
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    let answer_b2 = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "answer B part 2" => Some(data.clone()),
            _ => None,
        })
        .expect("Poll 4 must emit continuation answer B part 2");
    assert_eq!(
        answer_b2.get("nativeTurnId").and_then(|v| v.as_str()),
        Some(turn_b_id.as_str()),
        "continuation response without USER_INPUT must remain correlated to open Turn B: {answer_b2}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn unknown_active_prompt_fails_closed_for_explicit_user_input_transcript() {
    let root = temp_dir("r3-unknown-active-prompt");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_r3_unknown_prompt".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r3-unknown";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "").unwrap();

    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        antigravity_session_id: None,
        launch_cwd: root.join("cwd"),
        transcript_path: None,
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    // Poll 1: PreInvocation WITHOUT lastUserInput (so active_turn_id is persisted, but
    // active_turn_prompt is None — matching legacy rows or missing-prompt hooks).
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n",
            json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
            json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"transcriptPath":transcript_path.to_string_lossy()}}),
        ),
    )
    .unwrap();
    let sink = Arc::new(CaptureSink::default());
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    let state = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
    let open_turn_id = state
        .active_turn_id
        .clone()
        .expect("PreInvocation without Stop leaves active_turn_id open");
    sink.events.lock().unwrap().clear();

    // Poll 2: Explicit USER_INPUT "prompt A" + "answer A" arrives with no hooks.
    // Without matching prompt evidence on active_turn_id, it must fail closed to background.
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n{}\n",
            json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nprompt A\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"answer A","model":"gemini-4"}),
        ),
    )
    .unwrap();
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let answer_a = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data["text"] == "answer A" => Some(data.clone()),
            _ => None,
        })
        .expect("explicit USER_INPUT answer A must still be emitted");
    assert_ne!(
        answer_a.get("nativeTurnId").and_then(|v| v.as_str()),
        Some(open_turn_id.as_str()),
        "unknown active_turn_prompt must fail closed and never attach explicit USER_INPUT transcript to active_turn_id: {answer_a}"
    );
    assert_eq!(answer_a["attribution"], "background");
    assert_eq!(answer_a["uncorrelated"], true);

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
fn run_hook_script(
    script_path: &Path,
    event: &str,
    stdin_bytes: &[u8],
    path_override: Option<&std::ffi::OsStr>,
) -> std::process::Output {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut cmd = Command::new(script_path);
    cmd.arg(event)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(path_env) = path_override {
        cmd.env("PATH", path_env);
    }
    let mut child = cmd.spawn().unwrap();
    if let Some(mut stdin) = child.stdin.take() {
        let payload = stdin_bytes.to_vec();
        let writer = std::thread::spawn(move || {
            let _ = stdin.write_all(&payload);
        });
        let out = child.wait_with_output().unwrap();
        let _ = writer.join();
        return out;
    }
    child.wait_with_output().unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn oversized_hook_envelope_preserves_attribution_and_forwards_end_to_end() {
    use std::os::unix::fs::PermissionsExt;

    for (label, pad_bytes) in [
        ("300kib", 300 * 1024usize),
        ("3mib", 3 * 1024 * 1024usize),
        ("5mib", 5 * 1024 * 1024usize),
    ] {
        let root = temp_dir(&format!("oversized-e2e-{label}"));
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();

        let session = SessionId(format!("s_agy_oversized_{label}"));
        let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        let brain_root = root.join("brain");
        let conv_id = format!("conv-oversized-{label}");
        let transcript_path = brain_root
            .join(&conv_id)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl");
        std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
        std::fs::write(&transcript_path, "").unwrap();

        AntigravityRuntimeStateRepo::new(&store)
            .upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: None,
                launch_cwd: root.join("cwd"),
                transcript_path: None,
                bridge_pid: None,
                add_dirs: Vec::new(),
                execution_mode: None,
            })
            .await
            .unwrap();

        let prompt_prefix = format!("prefix-{label} \"quoted\" \\\\ path\nline2 café ");
        let mut huge_prompt = String::with_capacity(pad_bytes + prompt_prefix.len());
        huge_prompt.push_str(&prompt_prefix);
        huge_prompt.push_str(&"p".repeat(pad_bytes));
        let expected_prompt_prefix: String = huge_prompt.chars().take(512).collect();

        // Place huge `lastUserInput` BEFORE every envelope field to prove tail fields survive.
        let escaped_prompt = serde_json::to_string(&huge_prompt).unwrap();
        let escaped_tpath = serde_json::to_string(&transcript_path.to_string_lossy()).unwrap();

        let pre_inv = format!(
            "{{\"lastUserInput\":{escaped_prompt},\"hookEventName\":\"PreInvocation\",\"conversationId\":\"{conv_id}\",\"invocationNum\":0,\"modelName\":\"gemini-2.5-pro\",\"stepIdx\":1,\"transcriptPath\":{escaped_tpath}}}"
        );
        let pre_tool = format!(
            "{{\"lastUserInput\":{escaped_prompt},\"hookEventName\":\"PreToolUse\",\"conversationId\":\"{conv_id}\",\"stepIdx\":2,\"modelName\":\"gemini-2.5-pro\",\"toolCall\":{{\"output\":\"{}\",\"id\":\"tc-{label}-1\",\"name\":\"read_file\",\"status\":\"running\",\"args\":{{\"path\":\"src/lib.rs\"}}}}}}",
            "o".repeat(8192)
        );
        let post_tool = format!(
            "{{\"lastUserInput\":{escaped_prompt},\"hookEventName\":\"PostToolUse\",\"conversationId\":\"{conv_id}\",\"stepIdx\":2,\"error\":\"permission warning\",\"toolCall\":{{\"result\":\"{}\",\"id\":\"tc-{label}-1\",\"name\":\"read_file\",\"status\":\"completed\",\"error\":\"tool stderr note\"}}}}",
            "r".repeat(8192)
        );
        let long_error = format!("err-head-{}", "e".repeat(700));
        let expected_err_prefix: String = long_error.chars().take(512).collect();
        let stop = format!(
            "{{\"lastUserInput\":{escaped_prompt},\"hookEventName\":\"Stop\",\"conversationId\":\"{conv_id}\",\"fullyIdle\":true,\"terminationReason\":\"NO_TOOL_CALL\",\"modelName\":\"gemini-2.5-pro\",\"error\":\"{long_error}\",\"transcriptPath\":{escaped_tpath}}}"
        );

        let out_pre_inv = run_hook_script(
            &paths.hook_script_path,
            "PreInvocation",
            pre_inv.as_bytes(),
            None,
        );
        assert!(
            out_pre_inv.status.success(),
            "{label} PreInvocation failed: {}",
            String::from_utf8_lossy(&out_pre_inv.stderr)
        );
        assert_eq!(out_pre_inv.stdout, b"{}\n");

        let out_pre_tool = run_hook_script(
            &paths.hook_script_path,
            "PreToolUse",
            pre_tool.as_bytes(),
            None,
        );
        assert!(
            out_pre_tool.status.success(),
            "{label} PreToolUse failed: {}",
            String::from_utf8_lossy(&out_pre_tool.stderr)
        );
        assert!(
            out_pre_tool.stdout.is_empty(),
            "{label} PreToolUse must emit empty stdout, got {:?}",
            String::from_utf8_lossy(&out_pre_tool.stdout)
        );

        let out_post_tool = run_hook_script(
            &paths.hook_script_path,
            "PostToolUse",
            post_tool.as_bytes(),
            None,
        );
        assert!(out_post_tool.status.success());
        assert_eq!(out_post_tool.stdout, b"{}\n");

        let out_stop = run_hook_script(&paths.hook_script_path, "Stop", stop.as_bytes(), None);
        assert!(out_stop.status.success());
        assert_eq!(out_stop.stdout, b"{}\n");

        let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
        let raw_lines: Vec<&str> = logged.lines().collect();
        assert_eq!(raw_lines.len(), 4, "{label}: expected 4 compacted records");

        let expected_byte_lens = [pre_inv.len(), pre_tool.len(), post_tool.len(), stop.len()];
        let mut parsed_records = Vec::new();
        for (idx, line) in raw_lines.iter().enumerate() {
            assert!(
                line.len() < 4096,
                "{label} line {idx} must be < 4096 bytes, got {} bytes",
                line.len()
            );
            let val: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("{label} line {idx} invalid JSON: {e}: {line}"));
            assert_eq!(val["payload"]["truncated"], true, "{label} line {idx}");
            assert_eq!(
                val["payload"]["bytes"].as_u64(),
                Some(expected_byte_lens[idx] as u64),
                "{label} line {idx} byte count mismatch"
            );
            let tfields = val["payload"]["truncatedFields"]
                .as_array()
                .expect("truncatedFields array");
            assert!(
                tfields.iter().any(|f| f == "lastUserInput"),
                "{label} line {idx} must mark lastUserInput in truncatedFields: {tfields:?}"
            );
            parsed_records.push((
                val.clone(),
                parse_hook_record(&val, ((idx + 1) * 100) as u64),
            ));
        }

        // Verify PreInvocation fields
        let rec_pre = &parsed_records[0].1;
        assert!(rec_pre.valid, "{label} PreInvocation must be valid");
        assert!(
            rec_pre.is_turn_start(),
            "{label} PreInvocation must preserve invocationNum=0"
        );
        assert_eq!(rec_pre.conversation_id.as_deref(), Some(conv_id.as_str()));
        assert_eq!(rec_pre.model_name.as_deref(), Some("gemini-2.5-pro"));
        assert_eq!(
            rec_pre.transcript_path.as_deref(),
            Some(transcript_path.to_string_lossy().as_ref())
        );
        assert_eq!(
            rec_pre.last_user_input.as_deref(),
            Some(expected_prompt_prefix.as_str())
        );

        // Verify PreToolUse fields
        let (val_pre_tool, rec_pre_tool) = &parsed_records[1];
        assert!(rec_pre_tool.valid);
        assert_eq!(
            rec_pre_tool.conversation_id.as_deref(),
            Some(conv_id.as_str())
        );
        assert_eq!(
            rec_pre_tool.tool_update,
            Some(AntigravityToolUpdate::Start {
                id: format!("tc-{label}-1"),
                name: "read_file".into(),
                input: Some(json!({"path": "src/lib.rs"})),
            })
        );
        assert!(
            val_pre_tool["payload"]["truncatedFields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f == "toolCall.output"),
            "{label} PreToolUse must mark dropped toolCall.output"
        );

        // Verify PostToolUse fields
        let (val_post_tool, rec_post_tool) = &parsed_records[2];
        assert!(rec_post_tool.valid);
        assert_eq!(
            rec_post_tool.tool_update,
            Some(AntigravityToolUpdate::Result {
                id: format!("tc-{label}-1"),
                name: "read_file".into(),
                error: Some("permission warning".into()),
            })
        );
        assert_eq!(
            val_post_tool["payload"]["toolCall"]["error"],
            "tool stderr note"
        );
        assert!(
            val_post_tool["payload"]["truncatedFields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f == "toolCall.result"),
            "{label} PostToolUse must mark dropped toolCall.result"
        );

        // Verify Stop fields
        let (val_stop, rec_stop) = &parsed_records[3];
        assert!(rec_stop.valid);
        assert!(
            rec_stop.is_terminal_stop(),
            "{label} Stop must preserve fullyIdle=true"
        );
        assert_eq!(rec_stop.conversation_id.as_deref(), Some(conv_id.as_str()));
        assert_eq!(rec_stop.termination_reason.as_deref(), Some("NO_TOOL_CALL"));
        assert_eq!(
            rec_stop.error.as_deref(),
            Some(expected_err_prefix.as_str())
        );
        assert!(
            val_stop["payload"]["truncatedFields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f == "error"),
            "{label} Stop must mark truncated error"
        );

        // End-to-end forwarding via forward_once_with_observations_in_brain_root!
        let sink = Arc::new(CaptureSink::default());
        let tool_sink = Arc::new(CaptureToolSink::default());
        let stats = forward_once_with_observations_in_brain_root(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            Some(tool_sink.clone()),
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();
        assert_eq!(stats.user_input_events, 1, "{label}: turn start forwarded");
        assert_eq!(
            stats.tool_call_events, 2,
            "{label}: PreToolUse + PostToolUse forwarded"
        );
        assert_eq!(stats.turn_end_events, 1, "{label}: terminal Stop forwarded");
        assert_eq!(tool_sink.observations.lock().unwrap().len(), 2);

        let events = sink.events.lock().unwrap();
        let turn_ids: Vec<String> = events
            .iter()
            .filter_map(|ev| match ev {
                WsEvent::AgentUpdate { data, .. } => data
                    .get("nativeTurnId")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                _ => None,
            })
            .collect();
        assert_eq!(
            turn_ids.len(),
            4,
            "{label}: all 4 lifecycle events must share nativeTurnId"
        );
        assert!(
            turn_ids
                .iter()
                .all(|tid| tid == &turn_ids[0] && tid.contains(&conv_id)),
            "{label}: inconsistent nativeTurnId across forwarded turn: {turn_ids:?}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(unix)]
#[test]
fn oversized_pre_tool_use_huge_args_non_string_conv_id_and_budget_guard() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("oversized-edge-cases");
    let session = SessionId("s_agy_oversized_edges".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    // (a) Oversized PreToolUse: short lastUserInput (<= 512 chars) + 300 KiB toolCall.args.
    let huge_args_payload = format!(
        "{{\"lastUserInput\":\"run unit tests\",\"toolCall\":{{\"id\":\"tc-big-args\",\"name\":\"write_file\",\"status\":\"running\",\"args\":{{\"content\":\"{}\"}}}},\"hookEventName\":\"PreToolUse\",\"conversationId\":\"conv-args-1\",\"stepIdx\":7}}",
        "a".repeat(300 * 1024)
    );
    let out_a = run_hook_script(
        &paths.hook_script_path,
        "PreToolUse",
        huge_args_payload.as_bytes(),
        None,
    );
    assert!(out_a.status.success());
    assert!(
        out_a.stdout.is_empty(),
        "oversized PreToolUse must emit empty stdout"
    );

    // (b) Non-string scalar conversationId (integer) must survive so parse_hook_record fails closed.
    let non_str_conv_payload = format!(
        "{{\"data\":\"{}\",\"hookEventName\":\"PreInvocation\",\"conversationId\":12345,\"invocationNum\":0}}",
        "b".repeat(280 * 1024)
    );
    let out_b = run_hook_script(
        &paths.hook_script_path,
        "PreInvocation",
        non_str_conv_payload.as_bytes(),
        None,
    );
    assert!(out_b.status.success());

    // (c) Snake_case envelope keys with >256 KiB last_user_input.
    let snake_payload = format!(
        "{{\"last_user_input\":\"{}\",\"hook_event_name\":\"Stop\",\"conversation_id\":\"conv-snake-1\",\"fully_idle\":true,\"termination_reason\":\"DONE\",\"model_name\":\"gemini-3\",\"step_idx\":9,\"transcript_path\":\"/brain/conv-snake-1/transcript_full.jsonl\"}}",
        "s".repeat(280 * 1024)
    );
    let out_c = run_hook_script(
        &paths.hook_script_path,
        "Stop",
        snake_payload.as_bytes(),
        None,
    );
    assert!(out_c.status.success());

    // (d) Budget stress test: many large fields + 40 extra keys must stay < 3800 bytes without
    //     dropping protected identity/lifecycle fields.
    let mut extra = String::new();
    for i in 0..40 {
        extra.push_str(&format!(
            "\"extra_key_with_long_name_{i:02}\":\"{}\",",
            "k".repeat(8000)
        ));
    }
    let budget_payload = format!(
        "{{{extra}\"lastUserInput\":\"{}\",\"error\":\"{}\",\"toolCall\":{{\"id\":\"tc-budget\",\"name\":\"run_cmd\",\"status\":\"failed\",\"error\":\"{}\",\"args\":{{\"k\":\"{}\"}}}},\"hookEventName\":\"PostToolUse\",\"conversationId\":\"conv-budget-1\",\"invocationNum\":0,\"fullyIdle\":false,\"terminationReason\":\"TOOL_USE\",\"transcriptPath\":\"/home/user/.gemini/antigravity-cli/brain/conv-budget-1/.system_generated/logs/transcript_full.jsonl\",\"modelName\":\"gemini-2.5-pro\",\"stepIdx\":42}}",
        "u".repeat(1200),
        "e".repeat(1200),
        "t".repeat(1200),
        "v".repeat(400),
    );
    let out_d = run_hook_script(
        &paths.hook_script_path,
        "PostToolUse",
        budget_payload.as_bytes(),
        None,
    );
    assert!(out_d.status.success());

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(lines.len(), 4);

    // Check (a)
    assert!(lines[0].len() < 4096);
    let va: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(va["payload"]["lastUserInput"], "run unit tests");
    assert_eq!(va["payload"]["toolCall"]["id"], "tc-big-args");
    assert_eq!(va["payload"]["toolCall"]["name"], "write_file");
    assert_eq!(va["payload"]["toolCall"]["status"], "running");
    assert_eq!(
        va["payload"]["toolCall"]["args"],
        json!({"_truncated": true})
    );
    let tfa = va["payload"]["truncatedFields"].as_array().unwrap();
    assert!(tfa.iter().any(|f| f == "toolCall.args"));
    assert!(!tfa.iter().any(|f| f == "lastUserInput"));
    let rec_a = parse_hook_record(&va, 100);
    assert!(rec_a.valid);
    assert_eq!(rec_a.conversation_id.as_deref(), Some("conv-args-1"));
    assert_eq!(
        rec_a.tool_update,
        Some(AntigravityToolUpdate::Start {
            id: "tc-big-args".into(),
            name: "write_file".into(),
            input: Some(json!({"_truncated": true})),
        })
    );

    // Check (b)
    assert!(lines[1].len() < 4096);
    let vb: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(vb["payload"]["conversationId"], 12345);
    let rec_b = parse_hook_record(&vb, 200);
    assert!(
        !rec_b.valid,
        "non-string scalar conversationId must preserve fail-closed invalid_conversation_id"
    );

    // Check (c)
    assert!(lines[2].len() < 4096);
    let vc: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
    let rec_c = parse_hook_record(&vc, 300);
    assert!(rec_c.valid);
    assert!(rec_c.is_terminal_stop());
    assert_eq!(rec_c.conversation_id.as_deref(), Some("conv-snake-1"));
    assert_eq!(rec_c.model_name.as_deref(), Some("gemini-3"));
    assert_eq!(rec_c.termination_reason.as_deref(), Some("DONE"));
    assert_eq!(
        rec_c.transcript_path.as_deref(),
        Some("/brain/conv-snake-1/transcript_full.jsonl")
    );

    // Check (d)
    assert!(
        lines[3].len() < 3800,
        "budget guard must keep line < 3800 bytes, got {}",
        lines[3].len()
    );
    let vd: serde_json::Value = serde_json::from_str(lines[3]).unwrap();
    assert_eq!(vd["payload"]["conversationId"], "conv-budget-1");
    assert_eq!(vd["payload"]["hookEventName"], "PostToolUse");
    assert_eq!(vd["payload"]["invocationNum"], 0);
    assert_eq!(vd["payload"]["fullyIdle"], false);
    assert_eq!(vd["payload"]["terminationReason"], "TOOL_USE");
    assert_eq!(vd["payload"]["modelName"], "gemini-2.5-pro");
    assert_eq!(vd["payload"]["stepIdx"], 42);
    assert_eq!(vd["payload"]["toolCall"]["id"], "tc-budget");
    assert_eq!(vd["payload"]["toolCall"]["name"], "run_cmd");
    assert_eq!(vd["payload"]["truncated"], true);

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn oversized_malformed_and_capped_stdin_exits_zero_and_stays_bounded() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("oversized-malformed-capped");
    let session = SessionId("s_agy_oversized_malformed".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    // (a) >256 KiB malformed garbage + invalid UTF-8 bytes.
    let mut garbage = Vec::with_capacity(280 * 1024);
    garbage.extend_from_slice(b"{\"lastUserInput\":\"broken");
    garbage.extend_from_slice(&[0xff, 0xfe, 0x80, 0xc3, 0x28]);
    garbage.resize(280 * 1024, b'!');
    let out_garbage = run_hook_script(&paths.hook_script_path, "PostToolUse", &garbage, None);
    assert!(
        out_garbage.status.success(),
        "malformed >256 KiB stdin must exit 0: stderr={}",
        String::from_utf8_lossy(&out_garbage.stderr)
    );

    // (b) >16 MiB capped stream (16 MiB + 4 KiB) with envelope fields at head before huge body.
    let header = b"{\"hookEventName\":\"PreInvocation\",\"conversationId\":\"conv-cap-16m\",\"invocationNum\":0,\"modelName\":\"gemini-2.5-pro\",\"lastUserInput\":\"";
    let cap_len = 16 * 1024 * 1024 + 4096;
    let mut capped = Vec::with_capacity(cap_len + 2);
    capped.extend_from_slice(header);
    capped.resize(cap_len, b'q');
    capped.extend_from_slice(b"\"}");
    let out_capped = run_hook_script(&paths.hook_script_path, "PreInvocation", &capped, None);
    assert!(
        out_capped.status.success(),
        ">16 MiB stdin must exit 0: stderr={}",
        String::from_utf8_lossy(&out_capped.stderr)
    );

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(lines.len(), 2);

    assert!(lines[0].len() < 4096);
    let vg: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(vg["event"], "PostToolUse");
    assert_eq!(vg["payload"]["truncated"], true);
    assert_eq!(vg["payload"]["malformed"], true);
    assert_eq!(vg["payload"]["bytes"], garbage.len() as u64);

    assert!(lines[1].len() < 4096);
    let vc: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(vc["event"], "PreInvocation");
    assert_eq!(vc["payload"]["truncated"], true);
    assert_eq!(vc["payload"]["inputCapped"], true);
    assert_eq!(vc["payload"]["degraded"], true);
    assert_eq!(vc["payload"]["degradedReason"], "capture_ceiling_exceeded");
    assert_eq!(vc["payload"]["bytes"], 16_777_217u64);
    // Streaming Python scanner preserves envelope fields encountered before the 16 MiB cutoff.
    assert_eq!(vc["payload"]["conversationId"], "conv-cap-16m");
    assert_eq!(vc["payload"]["invocationNum"], 0);
    assert_eq!(vc["payload"]["modelName"], "gemini-2.5-pro");
    let rec_c = parse_hook_record(&vc, 200);
    assert!(rec_c.truncated);
    assert!(rec_c.degraded);
    assert_eq!(
        rec_c.degraded_reason.as_deref(),
        Some("capture_ceiling_exceeded")
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn oversized_fragmented_pipe_and_runtime_fallbacks() {
    use std::io::Write;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::process::{Command, Stdio};

    let root = temp_dir("oversized-frag-fallback");
    let session = SessionId("s_agy_oversized_fb".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    let payload = format!(
        "{{\"lastUserInput\":\"{}\",\"hookEventName\":\"PreInvocation\",\"conversationId\":\"conv-frag-1\",\"invocationNum\":0,\"modelName\":\"gemini-2.5-pro\",\"toolCall\":{{\"id\":\"tc-fb\",\"name\":\"bash\",\"args\":{{\"cmd\":\"ls\"}}}}}}",
        "f".repeat(280 * 1024)
    );

    // (a) Fragmented pipe write > 256 KiB.
    {
        let mut child = Command::new(&paths.hook_script_path)
            .arg("PreInvocation")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let bytes = payload.as_bytes().to_vec();
        let writer = std::thread::spawn(move || {
            for chunk in bytes.chunks(4096) {
                stdin.write_all(chunk).unwrap();
                stdin.flush().unwrap();
            }
        });
        let out = child.wait_with_output().unwrap();
        writer.join().unwrap();
        assert!(
            out.status.success(),
            "fragmented >256 KiB pipe failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Helper to build a restricted PATH bin dir with only POSIX tools (+ optional node).
    let find_bin = |name: &str| -> Option<std::path::PathBuf> {
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("command -v {name}"))
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        (!s.is_empty()).then(|| std::path::PathBuf::from(s))
    };

    let make_restricted_bin = |dir_name: &str, include_node: bool| -> std::path::PathBuf {
        let bin_dir = root.join(dir_name);
        std::fs::create_dir_all(&bin_dir).unwrap();
        for tool in ["sh", "mkdir", "rm", "head", "wc", "tr", "flock"] {
            if let Some(src) = find_bin(tool) {
                symlink(&src, bin_dir.join(tool)).unwrap();
            }
        }
        if include_node {
            if let Some(node_bin) = find_bin("node") {
                symlink(&node_bin, bin_dir.join("node")).unwrap();
            }
        }
        bin_dir
    };

    // (b) Restricted PATH with `node` but NO `python3` (Tier 2 fallback).
    let has_node = find_bin("node").is_some();
    if has_node {
        let node_only_bin = make_restricted_bin("bin-node-only", true);
        let out_node = run_hook_script(
            &paths.hook_script_path,
            "PreInvocation",
            payload.as_bytes(),
            Some(node_only_bin.as_os_str()),
        );
        assert!(
            out_node.status.success(),
            "node fallback failed: {}",
            String::from_utf8_lossy(&out_node.stderr)
        );
        let mut bad_utf8 = vec![b'{'; 1];
        bad_utf8.extend_from_slice(&[0xff, 0xfe]);
        bad_utf8.resize(270 * 1024, b'x');
        let out_node_bad = run_hook_script(
            &paths.hook_script_path,
            "PostToolUse",
            &bad_utf8,
            Some(node_only_bin.as_os_str()),
        );
        assert!(
            out_node_bad.status.success(),
            "node fallback on malformed UTF-8 failed: {}",
            String::from_utf8_lossy(&out_node_bad.stderr)
        );
    }

    // (c) Restricted PATH with NEITHER `python3` NOR `node` (Tier 3 POSIX fallback, with sed).
    let posix_only_bin = make_restricted_bin("bin-posix-only", false);
    if let Some(sed_bin) = find_bin("sed") {
        symlink(&sed_bin, posix_only_bin.join("sed")).unwrap();
    }
    let out_posix = run_hook_script(
        &paths.hook_script_path,
        "PostToolUse",
        payload.as_bytes(),
        Some(posix_only_bin.as_os_str()),
    );
    assert!(
        out_posix.status.success(),
        "POSIX fallback failed: {}",
        String::from_utf8_lossy(&out_posix.stderr)
    );

    // (d) Multi-byte UTF-8 character straddling the exact 64 KiB streaming chunk boundary.
    let mut boundary_str = "x".repeat(65535 - "{\"lastUserInput\":\"".len());
    boundary_str.push_str("🚀日本語");
    boundary_str.push_str(&"y".repeat(260 * 1024));
    let boundary_payload = format!(
        "{{\"lastUserInput\":\"{boundary_str}\",\"hookEventName\":\"Stop\",\"conversationId\":\"conv-utf8-64k\",\"fullyIdle\":true}}"
    );
    let out_utf8 = run_hook_script(
        &paths.hook_script_path,
        "Stop",
        boundary_payload.as_bytes(),
        None,
    );
    assert!(
        out_utf8.status.success(),
        "UTF-8 64 KiB boundary payload failed: {}",
        String::from_utf8_lossy(&out_utf8.stderr)
    );

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    let expected_lines = if has_node { 5 } else { 3 };
    assert_eq!(lines.len(), expected_lines);

    // Check (a) fragmented > 256 KiB
    assert!(lines[0].len() < 4096);
    let v_frag: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v_frag["payload"]["conversationId"], "conv-frag-1");
    assert_eq!(v_frag["payload"]["invocationNum"], 0);
    assert_eq!(v_frag["payload"]["modelName"], "gemini-2.5-pro");
    assert_eq!(v_frag["payload"]["truncated"], true);

    // Check (b) node fallback (valid + malformed invalid UTF-8)
    let mut cursor = 1usize;
    if has_node {
        assert!(lines[cursor].len() < 4096);
        let v_node: serde_json::Value = serde_json::from_str(lines[cursor]).unwrap();
        assert_eq!(v_node["payload"]["conversationId"], "conv-frag-1");
        assert_eq!(v_node["payload"]["invocationNum"], 0);
        assert_eq!(v_node["payload"]["modelName"], "gemini-2.5-pro");
        assert_eq!(v_node["payload"]["toolCall"]["id"], "tc-fb");
        assert_eq!(v_node["payload"]["toolCall"]["args"], json!({"cmd": "ls"}));
        assert_eq!(v_node["payload"]["truncated"], true);
        cursor += 1;

        assert!(lines[cursor].len() < 4096);
        let v_node_bad: serde_json::Value = serde_json::from_str(lines[cursor]).unwrap();
        assert_eq!(v_node_bad["event"], "PostToolUse");
        assert_eq!(v_node_bad["payload"]["truncated"], true);
        assert_eq!(v_node_bad["payload"]["malformed"], true);
        cursor += 1;
    }

    // Check (c) POSIX fallback (authoritative event + explicit degraded/identityUnavailable markers; zero stdin scraping).
    assert!(lines[cursor].len() < 4096);
    let v_posix: serde_json::Value = serde_json::from_str(lines[cursor]).unwrap();
    assert_eq!(v_posix["event"], "PostToolUse");
    assert_eq!(v_posix["payload"]["truncated"], true);
    assert_eq!(v_posix["payload"]["bytes"], payload.len() as u64);
    assert_eq!(v_posix["payload"]["degraded"], true);
    assert_eq!(v_posix["payload"]["degradedReason"], "no_helper");
    assert_eq!(v_posix["payload"]["identityUnavailable"], true);
    assert!(v_posix["payload"].get("conversationId").is_none());
    assert!(v_posix["payload"].get("hookEventName").is_none());
    assert!(v_posix["payload"].get("invocationNum").is_none());
    assert!(v_posix["payload"].get("fullyIdle").is_none());
    let rec_posix = parse_hook_record(&v_posix, 300);
    assert!(rec_posix.degraded);
    assert_eq!(rec_posix.degraded_reason.as_deref(), Some("no_helper"));
    assert_eq!(rec_posix.conversation_id, None);
    assert_eq!(rec_posix.invocation_num, None);
    assert_eq!(rec_posix.fully_idle, None);
    cursor += 1;

    // Check (d) UTF-8 64 KiB chunk boundary
    assert!(lines[cursor].len() < 4096);
    let v_utf8: serde_json::Value = serde_json::from_str(lines[cursor]).unwrap();
    assert_eq!(v_utf8["payload"]["conversationId"], "conv-utf8-64k");
    assert_eq!(v_utf8["payload"]["fullyIdle"], true);
    assert!(v_utf8["payload"].get("malformed").is_none());

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
fn build_helper_paths(root: &Path) -> Vec<(&'static str, Option<std::ffi::OsString>)> {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let find_bin = |name: &str| -> Option<std::path::PathBuf> {
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("command -v {name}"))
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        (!s.is_empty()).then(|| std::path::PathBuf::from(s))
    };

    let mut helpers: Vec<(&'static str, Option<std::ffi::OsString>)> = vec![("python", None)];
    if let Some(node_bin) = find_bin("node") {
        let bin_dir = root.join("bin-node-only");
        std::fs::create_dir_all(&bin_dir).unwrap();
        for tool in ["sh", "mkdir", "rm", "head", "wc", "tr", "flock"] {
            if let Some(src) = find_bin(tool) {
                let dst = bin_dir.join(tool);
                if !dst.exists() {
                    symlink(&src, dst).unwrap();
                }
            }
        }
        let dst_node = bin_dir.join("node");
        if !dst_node.exists() {
            symlink(&node_bin, dst_node).unwrap();
        }
        helpers.push(("node", Some(bin_dir.into_os_string())));
    }
    helpers
}

#[cfg(unix)]
#[tokio::test]
async fn oversized_hook_correlates_real_transcript_and_rejects_same_prefix_mismatch() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("r1-transcript-correlation");
    let helpers = build_helper_paths(&root);

    let prompt_prefix = "q".repeat(1000);
    let prompt_match = format!("{prompt_prefix}-EXACT-MATCH-END");
    let prompt_mismatch = format!("{prompt_prefix}-DIFFERENT-TAIL!");
    let pad_300k = "z".repeat(300 * 1024);

    for (helper_label, path_env) in &helpers {
        // --- (1) Small mirror (control) ---
        {
            let case_root = root.join(format!("{helper_label}-small"));
            let store = Arc::new(Store::open(":memory:").await.unwrap());
            store.migrate().await.unwrap();
            let session = SessionId(format!("s_r1_small_{helper_label}"));
            let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
            std::fs::create_dir_all(&paths.bridge_dir).unwrap();
            let script = render_hook_script(&paths);
            std::fs::write(&paths.hook_script_path, &script).unwrap();
            std::fs::set_permissions(
                &paths.hook_script_path,
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();

            let brain_root = case_root.join("brain");
            let conv_id = format!("conv-r1-small-{helper_label}");
            let tpath = brain_root
                .join(&conv_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl");
            std::fs::create_dir_all(tpath.parent().unwrap()).unwrap();
            std::fs::write(
                &tpath,
                format!(
                    "{}\n{}\n",
                    json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nsmall prompt\n</USER_REQUEST>"}),
                    json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"small answer","model":"gemini-4"})
                ),
            )
            .unwrap();

            AntigravityRuntimeStateRepo::new(&store)
                .upsert_launch(AntigravityRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    antigravity_session_id: None,
                    launch_cwd: case_root.join("cwd"),
                    transcript_path: None,
                    bridge_pid: None,
                    add_dirs: Vec::new(),
                    execution_mode: None,
                })
                .await
                .unwrap();

            let pre = serde_json::to_string(&json!({
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "small prompt",
                "transcriptPath": tpath.to_string_lossy(),
            }))
            .unwrap();
            let out = run_hook_script(
                &paths.hook_script_path,
                "PreInvocation",
                pre.as_bytes(),
                path_env.as_deref(),
            );
            assert!(out.status.success());

            let sink = Arc::new(CaptureSink::default());
            forward_once_with_observations_in_brain_root(
                store,
                session,
                paths,
                sink.clone(),
                None,
                None,
                Some(&brain_root),
            )
            .await
            .unwrap();

            let answer = sink
                .events
                .lock()
                .unwrap()
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::Text,
                        data,
                        ..
                    } if data["text"] == "small answer" => Some(data.clone()),
                    _ => None,
                })
                .expect("small mirror answer emitted");
            assert!(
                answer
                    .get("nativeTurnId")
                    .and_then(|v| v.as_str())
                    .is_some(),
                "{helper_label}: small mirror must carry nativeTurnId: {answer}"
            );
            assert!(answer.get("uncorrelated").is_none());
        }

        // --- (2) 1024-char prompt + 300 KiB extra payload: SAME-POLL + CROSS-POLL correlation ---
        for cross_poll in [false, true] {
            let tag = if cross_poll { "cross" } else { "same" };
            let case_root = root.join(format!("{helper_label}-match-{tag}"));
            let store = Arc::new(Store::open(":memory:").await.unwrap());
            store.migrate().await.unwrap();
            let session = SessionId(format!("s_r1_match_{helper_label}_{tag}"));
            let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
            std::fs::create_dir_all(&paths.bridge_dir).unwrap();
            let script = render_hook_script(&paths);
            std::fs::write(&paths.hook_script_path, &script).unwrap();
            std::fs::set_permissions(
                &paths.hook_script_path,
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();

            let brain_root = case_root.join("brain");
            let conv_id = format!("conv-r1-match-{helper_label}-{tag}");
            let tpath = brain_root
                .join(&conv_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl");
            std::fs::create_dir_all(tpath.parent().unwrap()).unwrap();
            let transcript_body = format!(
                "{}\n{}\n",
                json!({"step_index":0,"source":"USER","type":"USER_INPUT","content": format!("<USER_REQUEST>\n{prompt_match}\n</USER_REQUEST>")}),
                json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"matched answer","model":"gemini-4"})
            );
            if cross_poll {
                std::fs::write(&tpath, "").unwrap();
            } else {
                std::fs::write(&tpath, &transcript_body).unwrap();
            }

            AntigravityRuntimeStateRepo::new(&store)
                .upsert_launch(AntigravityRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    antigravity_session_id: None,
                    launch_cwd: case_root.join("cwd"),
                    transcript_path: None,
                    bridge_pid: None,
                    add_dirs: Vec::new(),
                    execution_mode: None,
                })
                .await
                .unwrap();

            let pre = serde_json::to_string(&json!({
                "extraBlob": pad_300k,
                "lastUserInput": prompt_match,
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "transcriptPath": tpath.to_string_lossy(),
            }))
            .unwrap();
            let out = run_hook_script(
                &paths.hook_script_path,
                "PreInvocation",
                pre.as_bytes(),
                path_env.as_deref(),
            );
            assert!(out.status.success());

            let sink = Arc::new(CaptureSink::default());
            forward_once_with_observations_in_brain_root(
                store.clone(),
                session.clone(),
                paths.clone(),
                sink.clone(),
                None,
                None,
                Some(&brain_root),
            )
            .await
            .unwrap();

            if cross_poll {
                std::fs::write(&tpath, &transcript_body).unwrap();
                forward_once_with_observations_in_brain_root(
                    store.clone(),
                    session.clone(),
                    paths.clone(),
                    sink.clone(),
                    None,
                    None,
                    Some(&brain_root),
                )
                .await
                .unwrap();
            }

            let events = sink.events.lock().unwrap();
            let user_turn_id = events
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::UserInput,
                        data,
                        ..
                    } => data
                        .get("nativeTurnId")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    _ => None,
                })
                .expect("UserInput nativeTurnId");
            let answer = events
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::Text,
                        data,
                        ..
                    } if data["text"] == "matched answer" => Some(data.clone()),
                    _ => None,
                })
                .expect("matched answer emitted");
            assert_eq!(
                answer.get("nativeTurnId").and_then(|v| v.as_str()),
                Some(user_turn_id.as_str()),
                "{helper_label} ({tag}): 1024-char prompt + 300 KiB payload MUST correlate to active nativeTurnId: {answer}"
            );
            assert!(
                answer.get("uncorrelated").is_none(),
                "{helper_label} ({tag}): matched answer must not be tagged uncorrelated: {answer}"
            );
        }

        // --- (3) 1024-char MISMATCHING prompt (identical first 1000 chars!) -> MUST stay uncorrelated ---
        for cross_poll in [false, true] {
            let tag = if cross_poll { "cross" } else { "same" };
            let case_root = root.join(format!("{helper_label}-mismatch-{tag}"));
            let store = Arc::new(Store::open(":memory:").await.unwrap());
            store.migrate().await.unwrap();
            let session = SessionId(format!("s_r1_mismatch_{helper_label}_{tag}"));
            let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
            std::fs::create_dir_all(&paths.bridge_dir).unwrap();
            let script = render_hook_script(&paths);
            std::fs::write(&paths.hook_script_path, &script).unwrap();
            std::fs::set_permissions(
                &paths.hook_script_path,
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();

            let brain_root = case_root.join("brain");
            let conv_id = format!("conv-r1-mismatch-{helper_label}-{tag}");
            let tpath = brain_root
                .join(&conv_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl");
            std::fs::create_dir_all(tpath.parent().unwrap()).unwrap();
            let transcript_body = format!(
                "{}\n{}\n",
                json!({"step_index":0,"source":"USER","type":"USER_INPUT","content": format!("<USER_REQUEST>\n{prompt_mismatch}\n</USER_REQUEST>")}),
                json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"foreign answer","model":"gemini-4"})
            );
            if cross_poll {
                std::fs::write(&tpath, "").unwrap();
            } else {
                std::fs::write(&tpath, &transcript_body).unwrap();
            }

            AntigravityRuntimeStateRepo::new(&store)
                .upsert_launch(AntigravityRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    antigravity_session_id: None,
                    launch_cwd: case_root.join("cwd"),
                    transcript_path: None,
                    bridge_pid: None,
                    add_dirs: Vec::new(),
                    execution_mode: None,
                })
                .await
                .unwrap();

            let pre = serde_json::to_string(&json!({
                "extraBlob": pad_300k,
                "lastUserInput": prompt_match,
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "transcriptPath": tpath.to_string_lossy(),
            }))
            .unwrap();
            let out = run_hook_script(
                &paths.hook_script_path,
                "PreInvocation",
                pre.as_bytes(),
                path_env.as_deref(),
            );
            assert!(out.status.success());

            let sink = Arc::new(CaptureSink::default());
            forward_once_with_observations_in_brain_root(
                store.clone(),
                session.clone(),
                paths.clone(),
                sink.clone(),
                None,
                None,
                Some(&brain_root),
            )
            .await
            .unwrap();

            if cross_poll {
                std::fs::write(&tpath, &transcript_body).unwrap();
                forward_once_with_observations_in_brain_root(
                    store.clone(),
                    session.clone(),
                    paths.clone(),
                    sink.clone(),
                    None,
                    None,
                    Some(&brain_root),
                )
                .await
                .unwrap();
            }

            let events = sink.events.lock().unwrap();
            let answer = events
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::Text,
                        data,
                        ..
                    } if data["text"] == "foreign answer" => Some(data.clone()),
                    _ => None,
                })
                .expect("foreign answer emitted");
            assert!(
                answer.get("nativeTurnId").is_none(),
                "{helper_label} ({tag}): same-prefix mismatching prompt MUST NOT correlate to active turn: {answer}"
            );
            assert_eq!(answer["attribution"], "background");
            assert_eq!(answer["uncorrelated"], true);
        }

        // --- (4) 300 KiB prompt itself (with leading/trailing whitespace & unicode) across Poll 1 -> Poll 2 ---
        {
            let case_root = root.join(format!("{helper_label}-300k-prompt"));
            let store = Arc::new(Store::open(":memory:").await.unwrap());
            store.migrate().await.unwrap();
            let session = SessionId(format!("s_r1_300k_{helper_label}"));
            let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
            std::fs::create_dir_all(&paths.bridge_dir).unwrap();
            let script = render_hook_script(&paths);
            std::fs::write(&paths.hook_script_path, &script).unwrap();
            std::fs::set_permissions(
                &paths.hook_script_path,
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();

            let brain_root = case_root.join("brain");
            let conv_id = format!("conv-r1-300k-{helper_label}");
            let tpath = brain_root
                .join(&conv_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl");
            std::fs::create_dir_all(tpath.parent().unwrap()).unwrap();
            let prompt_300k = format!("  head-{} 🚀 tail\n", "k".repeat(300 * 1024));
            std::fs::write(
                &tpath,
                format!(
                    "{}\n{}\n",
                    json!({"step_index":0,"source":"USER","type":"USER_INPUT","content": format!("<USER_REQUEST>\n{prompt_300k}\n</USER_REQUEST>")}),
                    json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"300k correlated answer","model":"gemini-4"})
                ),
            )
            .unwrap();

            AntigravityRuntimeStateRepo::new(&store)
                .upsert_launch(AntigravityRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    antigravity_session_id: None,
                    launch_cwd: case_root.join("cwd"),
                    transcript_path: None,
                    bridge_pid: None,
                    add_dirs: Vec::new(),
                    execution_mode: None,
                })
                .await
                .unwrap();

            let pre = serde_json::to_string(&json!({
                "lastUserInput": prompt_300k,
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "transcriptPath": tpath.to_string_lossy(),
            }))
            .unwrap();
            let out = run_hook_script(
                &paths.hook_script_path,
                "PreInvocation",
                pre.as_bytes(),
                path_env.as_deref(),
            );
            assert!(out.status.success());

            let sink = Arc::new(CaptureSink::default());
            // Poll 1 reads PreInvocation + >256KiB USER_INPUT; Poll 2 drains PLANNER_RESPONSE.
            forward_once_with_observations_in_brain_root(
                store.clone(),
                session.clone(),
                paths.clone(),
                sink.clone(),
                None,
                None,
                Some(&brain_root),
            )
            .await
            .unwrap();
            forward_once_with_observations_in_brain_root(
                store.clone(),
                session.clone(),
                paths.clone(),
                sink.clone(),
                None,
                None,
                Some(&brain_root),
            )
            .await
            .unwrap();

            let events = sink.events.lock().unwrap();
            let user_turn_id = events
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::UserInput,
                        data,
                        ..
                    } => data
                        .get("nativeTurnId")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    _ => None,
                })
                .expect("300k UserInput nativeTurnId");
            let answer = events
                .iter()
                .find_map(|ev| match ev {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::Text,
                        data,
                        ..
                    } if data["text"] == "300k correlated answer" => Some(data.clone()),
                    _ => None,
                })
                .expect("300k answer emitted");
            assert_eq!(
                answer.get("nativeTurnId").and_then(|v| v.as_str()),
                Some(user_turn_id.as_str()),
                "{helper_label}: 300 KiB prompt MUST correlate to active nativeTurnId: {answer}"
            );
            assert!(answer.get("uncorrelated").is_none());
        }
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn budget_stress_preserves_failure_truth_for_post_tool_use_and_stop() {
    use std::os::unix::fs::PermissionsExt;

    use nexus_harness_antigravity::native::codec::{
        tool_event, tool_observation, turn_boundary_event,
    };

    let root = temp_dir("r2-failure-truth");
    let helpers = build_helper_paths(&root);

    let pad_300k = "p".repeat(300 * 1024);
    let long_path = format!("/{}", "d/".repeat(480));

    for (helper_label, path_env) in &helpers {
        let case_root = root.join(helper_label);
        let session = SessionId(format!("s_r2_{helper_label}"));
        let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        // (1) Budget-pressured PostToolUse with top-level `error` (reproduces Exact deletion trigger).
        let pressured_post_tool = serde_json::to_string(&json!({
            "blob": pad_300k,
            "hookEventName": "PostToolUse",
            "conversationId": format!("conv-r2-{helper_label}"),
            "modelName": "m".repeat(250),
            "terminationReason": "r".repeat(250),
            "transcriptPath": long_path,
            "transcript_path": long_path,
            "lastUserInput": "u".repeat(1200),
            "error": format!("tool failure diagnostic {}", "e".repeat(800)),
            "stepIdx": 7,
            "toolCall": {
                "id": "i".repeat(250),
                "name": "n".repeat(250),
                "status": "failed",
                "error": format!("inner tool error {}", "x".repeat(800)),
                "args": {"k": "v".repeat(450)}
            }
        }))
        .unwrap();

        // (2) Budget-pressured PostToolUse with ONLY `toolCall.error` (no top-level `error`).
        let pressured_tc_error_only = serde_json::to_string(&json!({
            "blob": pad_300k,
            "hookEventName": "PostToolUse",
            "conversationId": format!("conv-r2-{helper_label}"),
            "modelName": "m".repeat(250),
            "terminationReason": "r".repeat(250),
            "transcriptPath": long_path,
            "transcript_path": long_path,
            "lastUserInput": "u".repeat(1200),
            "stepIdx": 8,
            "toolCall": {
                "id": "i".repeat(250),
                "name": "n".repeat(250),
                "status": "failed",
                "error": format!("nested toolCall failure {}", "y".repeat(800)),
                "args": {"k": "v".repeat(450)}
            }
        }))
        .unwrap();

        // (3) Budget-pressured Stop(fullyIdle=true) with top-level `error`.
        let pressured_stop = serde_json::to_string(&json!({
            "blob": pad_300k,
            "hookEventName": "Stop",
            "conversationId": format!("conv-r2-{helper_label}"),
            "fullyIdle": true,
            "modelName": "m".repeat(250),
            "terminationReason": "r".repeat(250),
            "transcriptPath": long_path,
            "transcript_path": long_path,
            "lastUserInput": "u".repeat(1200),
            "error": format!("stop turn failed {}", "s".repeat(800)),
        }))
        .unwrap();

        // (4) No-error successful PostToolUse mirror.
        let ok_post_tool = serde_json::to_string(&json!({
            "blob": pad_300k,
            "hookEventName": "PostToolUse",
            "conversationId": format!("conv-r2-{helper_label}"),
            "error": "",
            "stepIdx": 9,
            "toolCall": {
                "id": "tc-ok",
                "name": "read_file",
                "status": "completed",
                "args": {"path": "README.md"}
            }
        }))
        .unwrap();

        for (ev, payload) in [
            ("PostToolUse", &pressured_post_tool),
            ("PostToolUse", &pressured_tc_error_only),
            ("Stop", &pressured_stop),
            ("PostToolUse", &ok_post_tool),
        ] {
            let out = run_hook_script(
                &paths.hook_script_path,
                ev,
                payload.as_bytes(),
                path_env.as_deref(),
            );
            assert!(
                out.status.success(),
                "{helper_label} {ev} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
        let lines: Vec<&str> = logged.lines().collect();
        assert_eq!(lines.len(), 4);

        // Check (1): top-level error + toolCall.error preserved -> failed!
        let top_err_record: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let r1 = parse_hook_record(&top_err_record, 100);
        assert!(
            r1.error.as_deref().is_some_and(|e| !e.trim().is_empty()),
            "{helper_label}: pressured PostToolUse must preserve non-empty top-level error: {top_err_record}"
        );
        let tu1 = r1.tool_update.expect("PostToolUse tool_update");
        assert_eq!(
            tool_event(&tu1).data["status"],
            "failed",
            "{helper_label}: pressured PostToolUse codec status MUST be failed"
        );
        assert!(
            !tool_observation(&tu1).ok,
            "{helper_label}: pressured PostToolUse tool_observation MUST have ok=false"
        );

        // Check (2): toolCall.error-only preserved -> failed!
        let tool_err_record: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        let r2 = parse_hook_record(&tool_err_record, 200);
        let tu2 = r2
            .tool_update
            .expect("PostToolUse tc-error-only tool_update");
        assert_eq!(
            tool_event(&tu2).data["status"],
            "failed",
            "{helper_label}: pressured PostToolUse with toolCall.error MUST emit failed: {tool_err_record}"
        );
        assert!(
            !tool_observation(&tu2).ok,
            "{helper_label}: pressured PostToolUse with toolCall.error MUST have ok=false"
        );

        // Check (3): pressured Stop error preserved -> failed!
        let stop_err_record: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
        let r3 = parse_hook_record(&stop_err_record, 300);
        let boundary = r3.turn_boundary().expect("Stop terminal boundary");
        assert!(
            boundary
                .error
                .as_deref()
                .is_some_and(|e| !e.trim().is_empty()),
            "{helper_label}: pressured Stop must preserve non-empty error: {stop_err_record}"
        );
        assert_eq!(
            turn_boundary_event(&boundary).data["status"],
            "failed",
            "{helper_label}: pressured Stop codec status MUST be failed"
        );

        // Check (4): no-error mirror stays completed & ok=true!
        let ok_record: serde_json::Value = serde_json::from_str(lines[3]).unwrap();
        let r4 = parse_hook_record(&ok_record, 400);
        let tu4 = r4.tool_update.expect("ok PostToolUse tool_update");
        assert_eq!(tool_event(&tu4).data["status"], "completed");
        assert!(tool_observation(&tu4).ok);
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn m1_max_retained_field_stress_stays_strictly_under_3800_bytes_ascii_and_unicode() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("m1-max-retained-stress");
    let helpers = build_helper_paths(&root);

    let pad_300k = "p".repeat(300 * 1024);

    let make_stress_payload = |unit: &str| {
        let mut obj = serde_json::Map::new();
        obj.insert("blob".into(), json!(pad_300k));
        for i in 0..32 {
            obj.insert(format!("extra_field_name_{i:02}"), json!(unit.repeat(100)));
        }
        obj.insert("hookEventName".into(), json!(unit.repeat(300)));
        obj.insert("hook_event_name".into(), json!(unit.repeat(300)));
        obj.insert("conversationId".into(), json!("conv-m1-stress-valid-123"));
        obj.insert("conversation_id".into(), json!(unit.repeat(300)));
        obj.insert("modelName".into(), json!(unit.repeat(300)));
        obj.insert("model_name".into(), json!(unit.repeat(300)));
        obj.insert("terminationReason".into(), json!(unit.repeat(300)));
        obj.insert("termination_reason".into(), json!(unit.repeat(300)));
        obj.insert(
            "transcriptPath".into(),
            json!(format!("/{}", unit.repeat(1100))),
        );
        obj.insert(
            "transcript_path".into(),
            json!(format!("/{}", unit.repeat(1100))),
        );
        obj.insert("invocationNum".into(), json!(unit.repeat(200)));
        obj.insert("invocation_num".into(), json!(unit.repeat(200)));
        obj.insert("fullyIdle".into(), json!(unit.repeat(200)));
        obj.insert("fully_idle".into(), json!(unit.repeat(200)));
        obj.insert("stepIdx".into(), json!(unit.repeat(200)));
        obj.insert("step_idx".into(), json!(unit.repeat(200)));
        obj.insert("lastUserInput".into(), json!(unit.repeat(1200)));
        obj.insert("last_user_input".into(), json!(unit.repeat(1200)));
        obj.insert("error".into(), json!(unit.repeat(1200)));
        obj.insert(
            "toolCall".into(),
            json!({
                "id": unit.repeat(300),
                "name": unit.repeat(300),
                "status": unit.repeat(200),
                "error": unit.repeat(1200),
                "args": {"k": unit.repeat(400)},
                "arguments": {"k": unit.repeat(400)}
            }),
        );
        serde_json::to_string(&serde_json::Value::Object(obj)).unwrap()
    };

    let ascii_stress = make_stress_payload("A");
    let unicode_stress = make_stress_payload("🚀語");

    for (helper_label, path_env) in &helpers {
        let case_root = root.join(helper_label);
        let session = SessionId(format!("s_m1_{helper_label}"));
        let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        for (kind, payload) in [("ascii", &ascii_stress), ("unicode", &unicode_stress)] {
            let out = run_hook_script(
                &paths.hook_script_path,
                "PostToolUse",
                payload.as_bytes(),
                path_env.as_deref(),
            );
            assert!(
                out.status.success(),
                "{helper_label}/{kind} stress failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
        let lines: Vec<&str> = logged.lines().collect();
        assert_eq!(lines.len(), 2);

        for (idx, kind) in ["ascii", "unicode"].iter().enumerate() {
            let line = lines[idx];
            assert!(
                line.len() < 3800,
                "{helper_label}/{kind}: max retained-field stress MUST stay strictly < 3800 bytes, got {} bytes",
                line.len()
            );
            assert!(
                line.is_ascii(),
                "{helper_label}/{kind}: compacted line must be pure ASCII JSON"
            );
            let val: serde_json::Value = serde_json::from_str(line).unwrap();
            let p = &val["payload"];
            assert_eq!(p["truncated"], true);
            assert_eq!(p["conversationId"], "conv-m1-stress-valid-123");
            assert!(
                p["lastUserInputSha256"].as_str().is_some_and(
                    nexus_harness_antigravity::native::transcript::is_valid_sha256_hex
                ),
                "{helper_label}/{kind}: lastUserInputSha256 must survive max stress: {p}"
            );
            assert!(
                p["lastUserInputLen"].as_u64().is_some_and(|n| n > 0),
                "{helper_label}/{kind}: lastUserInputLen must survive max stress: {p}"
            );
            assert!(
                p["error"].as_str().is_some_and(|e| !e.trim().is_empty()),
                "{helper_label}/{kind}: non-empty top-level error must survive max stress: {p}"
            );
            assert!(
                p["toolCall"]["error"]
                    .as_str()
                    .is_some_and(|e| !e.trim().is_empty()),
                "{helper_label}/{kind}: non-empty toolCall.error must survive max stress: {p}"
            );
            assert!(
                p["toolCall"]["id"].as_str().is_some_and(|s| !s.is_empty()),
                "{helper_label}/{kind}: toolCall.id must survive"
            );
            assert!(
                p["toolCall"]["name"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "{helper_label}/{kind}: toolCall.name must survive"
            );
            // Typed-invalid scalars must remain present & non-numeric/non-bool so parser never coerces them.
            assert!(
                p.get("invocationNum")
                    .is_some_and(|v| v.is_string() || v.is_object()),
                "{helper_label}/{kind}: typed-invalid invocationNum must stay non-numeric: {p}"
            );
            assert!(
                p.get("fullyIdle")
                    .is_some_and(|v| v.is_string() || v.is_object()),
                "{helper_label}/{kind}: typed-invalid fullyIdle must stay non-bool: {p}"
            );
            assert!(
                p.get("stepIdx")
                    .is_some_and(|v| v.is_string() || v.is_object()),
                "{helper_label}/{kind}: typed-invalid stepIdx must stay non-numeric: {p}"
            );
            let parsed = parse_hook_record(&val, 100);
            assert!(parsed.invocation_num.is_none());
            assert!(parsed.fully_idle.is_none());
            assert!(parsed
                .error
                .as_deref()
                .is_some_and(|e| !e.trim().is_empty()));
        }
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn n1_canonical_precedence_invalidates_alias_state_across_all_pairs_and_both_orders() {
    use std::os::unix::fs::PermissionsExt;

    use nexus_harness_antigravity::native::transcript::prompt_matches_hook_record;

    let root = temp_dir("n1-canonical-precedence");
    let helpers = build_helper_paths(&root);
    assert!(
        helpers.iter().any(|(label, _)| *label == "python")
            && helpers.iter().any(|(label, _)| *label == "node"),
        "expected both python and node helpers to be available"
    );

    let pad_300k = "p".repeat(300 * 1024);

    for (helper_label, path_env) in &helpers {
        let case_root = root.join(helper_label);
        let session = SessionId(format!("s_n1_{helper_label}"));
        let paths = AntigravityNativeBridgePaths::new(&case_root.join("state"), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        let compact_one = |event_arg: &str,
                           raw_json: &str|
         -> (
            serde_json::Value,
            AntigravityHookRecord,
            AntigravityHookRecord,
        ) {
            let direct_env = json!({
                "event": event_arg,
                "payload": serde_json::from_str::<serde_json::Value>(raw_json).unwrap(),
            });
            let direct = parse_hook_record(&direct_env, 100);
            let out = run_hook_script(
                &paths.hook_script_path,
                event_arg,
                raw_json.as_bytes(),
                path_env.as_deref(),
            );
            assert!(
                out.status.success(),
                "{helper_label} {event_arg} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
            let last_line = logged.lines().last().expect("compacted line written");
            assert!(
                last_line.len() < 3800,
                "{helper_label}: line too long: {}",
                last_line.len()
            );
            let compact_val: serde_json::Value = serde_json::from_str(last_line).unwrap();
            let compact_rec = parse_hook_record(&compact_val, 100);
            (compact_val, compact_rec, direct)
        };

        // 1. lastUserInput / last_user_input: invalid canonical (null, {}, 123, "") in BOTH orders.
        for (label, canon_val) in [
            ("null", "null"),
            ("object", "{}"),
            ("num", "123"),
            ("empty", "\"\""),
        ] {
            for (order, fields) in [
                (
                    "alias-first",
                    format!(r#""last_user_input":"intended prompt","lastUserInput":{canon_val}"#),
                ),
                (
                    "canonical-first",
                    format!(r#""lastUserInput":{canon_val},"last_user_input":"intended prompt""#),
                ),
            ] {
                let raw = format!(
                    r#"{{{fields},"hookEventName":"PreInvocation","conversationId":"conv-root","invocationNum":0,"padding":"{pad_300k}"}}"#
                );
                let (val, rec, direct) = compact_one("PreInvocation", &raw);
                assert!(
                    !prompt_matches_hook_record("intended prompt", &direct),
                    "{helper_label} raw control {label} {order}"
                );
                assert!(
                    !prompt_matches_hook_record("intended prompt", &rec),
                    "{helper_label} {label} {order}: invalid canonical must not inherit alias prompt match: {val}"
                );
                assert!(
                    !rec.has_prompt_identity(),
                    "{helper_label} {label} {order}: must not report usable prompt identity: {val}"
                );
                if label != "empty" {
                    assert!(
                        val["payload"].get("lastUserInput").is_none(),
                        "{helper_label} {label} {order}: must erase lastUserInput: {val}"
                    );
                    assert!(
                        val["payload"].get("lastUserInputSha256").is_none(),
                        "{helper_label} {label} {order}: must erase lastUserInputSha256: {val}"
                    );
                    assert!(
                        val["payload"].get("lastUserInputLen").is_none(),
                        "{helper_label} {label} {order}: must erase lastUserInputLen: {val}"
                    );
                }
            }
        }

        // Valid mirrors for lastUserInput & last_user_input, plus truncated-alias superseded by short canonical.
        {
            let alias_only = format!(
                r#"{{"last_user_input":"intended prompt","hookEventName":"PreInvocation","conversationId":"conv-root","invocationNum":0,"padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("PreInvocation", &alias_only);
            assert!(prompt_matches_hook_record("intended prompt", &direct));
            assert!(
                prompt_matches_hook_record("intended prompt", &rec),
                "{helper_label}: alias-only last_user_input mirror must still match"
            );

            let long_alias = "a".repeat(1000);
            let superseded = format!(
                r#"{{"last_user_input":"{long_alias}","lastUserInput":"short canonical","hookEventName":"PreInvocation","conversationId":"conv-root","invocationNum":0,"padding":"{pad_300k}"}}"#
            );
            let (val, rec, _direct) = compact_one("PreInvocation", &superseded);
            assert!(prompt_matches_hook_record("short canonical", &rec));
            assert!(!prompt_matches_hook_record(&long_alias, &rec));
            let tfields = val["payload"]["truncatedFields"].as_array().unwrap();
            assert!(
                !tfields.iter().any(|v| v == "lastUserInput"),
                "{helper_label}: clean canonical replacement must clear alias truncation marker: {tfields:?}"
            );
        }

        // 2. hookEventName / hook_event_name: null, 123, {} in BOTH orders (and BOTH event_arg values).
        for event_arg in ["Unknown", "PreInvocation"] {
            for (label, canon_val) in [("null", "null"), ("num", "123"), ("object", "{}")] {
                for (order, fields) in [
                    (
                        "alias-first",
                        format!(r#""hook_event_name":"PreInvocation","hookEventName":{canon_val}"#),
                    ),
                    (
                        "canonical-first",
                        format!(r#""hookEventName":{canon_val},"hook_event_name":"PreInvocation""#),
                    ),
                ] {
                    let raw = format!(
                        r#"{{{fields},"conversationId":"conv-root","invocationNum":0,"lastUserInput":"hello","padding":"{pad_300k}"}}"#
                    );
                    let (val, rec, direct) = compact_one(event_arg, &raw);
                    assert_eq!(direct.event, None);
                    assert!(!direct.is_turn_start());
                    assert_eq!(
                        rec.event, direct.event,
                        "{helper_label} hookEventName {event_arg} {label} {order} must match raw: {val}"
                    );
                    assert_eq!(
                        rec.is_turn_start(),
                        direct.is_turn_start(),
                        "{helper_label} hookEventName {event_arg} {label} {order} must not invent turn start: {val}"
                    );
                }
            }
        }
        // Valid alias-only hook_event_name mirror.
        {
            let raw = format!(
                r#"{{"hook_event_name":"PreInvocation","conversationId":"conv-root","invocationNum":0,"padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("Unknown", &raw);
            assert_eq!(rec.event, direct.event);
            assert!(rec.is_turn_start());
        }

        // 3. conversationId / conversation_id: null (absent, valid) vs {} / 123 (invalid_conversation_id -> valid=false).
        for (label, canon_val, expect_valid) in [
            ("null", "null", true),
            ("object", "{}", false),
            ("num", "123", false),
        ] {
            for (order, fields) in [
                (
                    "alias-first",
                    format!(r#""conversation_id":"conv-root","conversationId":{canon_val}"#),
                ),
                (
                    "canonical-first",
                    format!(r#""conversationId":{canon_val},"conversation_id":"conv-root""#),
                ),
            ] {
                let raw = format!(
                    r#"{{{fields},"hookEventName":"Stop","fullyIdle":true,"padding":"{pad_300k}"}}"#
                );
                let (val, rec, direct) = compact_one("Stop", &raw);
                assert_eq!(direct.conversation_id, None);
                assert_eq!(direct.valid, expect_valid);
                assert_eq!(
                    rec.conversation_id, direct.conversation_id,
                    "{helper_label} conversationId {label} {order}: {val}"
                );
                assert_eq!(
                    rec.valid, direct.valid,
                    "{helper_label} conversationId valid mismatch {label} {order}: {val}"
                );
            }
        }
        // Valid alias-only conversation_id mirror.
        {
            let raw = format!(
                r#"{{"conversation_id":"conv-root","hookEventName":"SessionStart","padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("SessionStart", &raw);
            assert_eq!(rec.conversation_id, direct.conversation_id);
            assert_eq!(rec.conversation_id.as_deref(), Some("conv-root"));
            assert!(rec.valid);
        }

        // 4. transcriptPath, modelName, terminationReason in BOTH orders.
        for (canon, alias, sample) in [
            (
                "transcriptPath",
                "transcript_path",
                "/brain/conv-root/transcript.jsonl",
            ),
            ("modelName", "model_name", "gemini-2.5-pro"),
            ("terminationReason", "termination_reason", "NO_TOOL_CALL"),
        ] {
            for (label, canon_val) in [("null", "null"), ("object", "{}"), ("num", "123")] {
                for (order, fields) in [
                    (
                        "alias-first",
                        format!(r#""{alias}":"{sample}","{canon}":{canon_val}"#),
                    ),
                    (
                        "canonical-first",
                        format!(r#""{canon}":{canon_val},"{alias}":"{sample}""#),
                    ),
                ] {
                    let raw = format!(
                        r#"{{{fields},"hookEventName":"Stop","conversationId":"conv-root","fullyIdle":true,"padding":"{pad_300k}"}}"#
                    );
                    let (val, rec, direct) = compact_one("Stop", &raw);
                    assert_eq!(
                        rec.transcript_path, direct.transcript_path,
                        "{helper_label} {canon} {label} {order}: {val}"
                    );
                    assert_eq!(
                        rec.model_name, direct.model_name,
                        "{helper_label} {canon} {label} {order}: {val}"
                    );
                    assert_eq!(
                        rec.termination_reason, direct.termination_reason,
                        "{helper_label} {canon} {label} {order}: {val}"
                    );
                }
            }
            // Valid alias-only mirror.
            let raw = format!(
                r#"{{"{alias}":"{sample}","hookEventName":"Stop","conversationId":"conv-root","fullyIdle":true,"padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("Stop", &raw);
            assert_eq!(rec.transcript_path, direct.transcript_path);
            assert_eq!(rec.model_name, direct.model_name);
            assert_eq!(rec.termination_reason, direct.termination_reason);
        }

        // 5. invocationNum / invocation_num: null, {}, "0" in BOTH orders.
        for (label, canon_val) in [("null", "null"), ("object", "{}"), ("str", "\"0\"")] {
            for (order, fields) in [
                (
                    "alias-first",
                    format!(r#""invocation_num":0,"invocationNum":{canon_val}"#),
                ),
                (
                    "canonical-first",
                    format!(r#""invocationNum":{canon_val},"invocation_num":0"#),
                ),
            ] {
                let raw = format!(
                    r#"{{{fields},"hookEventName":"PreInvocation","conversationId":"conv-root","padding":"{pad_300k}"}}"#
                );
                let (val, rec, direct) = compact_one("PreInvocation", &raw);
                assert_eq!(direct.invocation_num, None);
                assert!(!direct.is_turn_start());
                assert_eq!(
                    rec.invocation_num, direct.invocation_num,
                    "{helper_label} invocationNum {label} {order}: {val}"
                );
                assert_eq!(
                    rec.is_turn_start(),
                    direct.is_turn_start(),
                    "{helper_label} invocationNum start {label} {order}: {val}"
                );
            }
        }
        // Valid alias-only invocation_num mirror.
        {
            let raw = format!(
                r#"{{"invocation_num":0,"hookEventName":"PreInvocation","conversationId":"conv-root","padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("PreInvocation", &raw);
            assert_eq!(rec.invocation_num, direct.invocation_num);
            assert!(rec.is_turn_start());
        }

        // 6. fullyIdle / fully_idle: "yes", null, {}, false in BOTH orders.
        for (label, canon_val) in [
            ("str", "\"yes\""),
            ("null", "null"),
            ("object", "{}"),
            ("false", "false"),
        ] {
            for (order, fields) in [
                (
                    "alias-first",
                    format!(r#""fully_idle":true,"fullyIdle":{canon_val}"#),
                ),
                (
                    "canonical-first",
                    format!(r#""fullyIdle":{canon_val},"fully_idle":true"#),
                ),
            ] {
                let raw = format!(
                    r#"{{{fields},"hookEventName":"Stop","conversationId":"conv-root","padding":"{pad_300k}"}}"#
                );
                let (val, rec, direct) = compact_one("Stop", &raw);
                assert!(!direct.is_terminal_stop());
                assert_eq!(
                    rec.fully_idle, direct.fully_idle,
                    "{helper_label} fullyIdle {label} {order}: {val}"
                );
                assert_eq!(
                    rec.is_terminal_stop(),
                    direct.is_terminal_stop(),
                    "{helper_label} fullyIdle stop {label} {order}: {val}"
                );
            }
        }
        // Valid alias-only fully_idle mirror.
        {
            let raw = format!(
                r#"{{"fully_idle":true,"hookEventName":"Stop","conversationId":"conv-root","padding":"{pad_300k}"}}"#
            );
            let (_val, rec, direct) = compact_one("Stop", &raw);
            assert_eq!(rec.fully_idle, direct.fully_idle);
            assert!(rec.is_terminal_stop());
        }

        // 7. stepIdx / step_idx and toolCall.args / toolCall.arguments in BOTH orders.
        for (label, canon_val) in [("null", "null"), ("object", "{}"), ("str", "\"7\"")] {
            for (order, fields) in [
                (
                    "alias-first",
                    format!(r#""step_idx":7,"stepIdx":{canon_val}"#),
                ),
                (
                    "canonical-first",
                    format!(r#""stepIdx":{canon_val},"step_idx":7"#),
                ),
            ] {
                let raw = format!(
                    r#"{{{fields},"hookEventName":"PreToolUse","conversationId":"conv-root","toolCall":{{"name":"read_file","args":{{"p":"a"}}}},"padding":"{pad_300k}"}}"#
                );
                let (val, rec, direct) = compact_one("PreToolUse", &raw);
                assert_eq!(
                    rec.tool_update, direct.tool_update,
                    "{helper_label} stepIdx {label} {order}: {val}"
                );
            }
        }
        for (order, tc_fields) in [
            ("alias-first", r#""arguments":{"a":1},"args":null"#),
            ("canonical-first", r#""args":null,"arguments":{"a":1}"#),
        ] {
            let raw = format!(
                r#"{{"hookEventName":"PreToolUse","conversationId":"conv-root","toolCall":{{"id":"tc-1","name":"read_file",{tc_fields}}},"padding":"{pad_300k}"}}"#
            );
            let (val, rec, direct) = compact_one("PreToolUse", &raw);
            assert_eq!(
                rec.tool_update, direct.tool_update,
                "{helper_label} toolCall.args null {order}: {val}"
            );
            assert_eq!(
                rec.tool_update,
                Some(AntigravityToolUpdate::Start {
                    id: "tc-1".into(),
                    name: "read_file".into(),
                    input: None,
                })
            );
        }
        {
            let big_arg = "x".repeat(600);
            let raw = format!(
                r#"{{"hookEventName":"PreToolUse","conversationId":"conv-root","toolCall":{{"id":"tc-2","name":"read_file","arguments":{{"big":"{big_arg}"}},"args":{{"ok":1}}}},"padding":"{pad_300k}"}}"#
            );
            let (val, rec, direct) = compact_one("PreToolUse", &raw);
            assert_eq!(rec.tool_update, direct.tool_update);
            let tfields = val["payload"]["truncatedFields"].as_array().unwrap();
            assert!(
                !tfields.iter().any(|v| v == "toolCall.args"),
                "{helper_label}: clean canonical args must clear alias truncation marker: {tfields:?}"
            );
        }
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn n2_tier3_posix_nested_foreign_payload_emits_identity_unavailable_never_scrapes() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::process::Command;

    let root = temp_dir("n2-posix-no-scrape");
    let session = SessionId("s_n2_posix".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    // Helper-free PATH with `sed` explicitly present and zero `python3`/`node`.
    let posix_bin = root.join("posix-sed-bin");
    std::fs::create_dir_all(&posix_bin).unwrap();
    for tool in ["sh", "mkdir", "rm", "head", "wc", "tr", "flock", "sed"] {
        let out = Command::new("/bin/sh")
            .args(["-c", &format!("command -v {tool}")])
            .output()
            .unwrap();
        assert!(out.status.success(), "required tool {tool} missing");
        let target = String::from_utf8(out.stdout).unwrap();
        symlink(target.trim(), posix_bin.join(tool)).unwrap();
    }

    let raw = format!(
        r#"{{"toolCall":{{"conversationId":"conv-root","hookEventName":"Stop","fullyIdle":true,"invocationNum":0}},"conversationId":"conv-foreign","hookEventName":"Stop","fullyIdle":false,"padding":"{}"}}"#,
        "p".repeat(300 * 1024)
    );
    let direct = parse_hook_record(&serde_json::from_str(&raw).unwrap(), 1);
    assert_eq!(direct.conversation_id.as_deref(), Some("conv-foreign"));
    assert!(!direct.is_terminal_stop());

    let out_stop = run_hook_script(
        &paths.hook_script_path,
        "Stop",
        raw.as_bytes(),
        Some(posix_bin.as_os_str()),
    );
    assert!(
        out_stop.status.success(),
        "Tier 3 Stop failed: {}",
        String::from_utf8_lossy(&out_stop.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out_stop.stdout), "{}\n");

    let out_pre_tool = run_hook_script(
        &paths.hook_script_path,
        "PreToolUse",
        raw.as_bytes(),
        Some(posix_bin.as_os_str()),
    );
    assert!(
        out_pre_tool.status.success(),
        "Tier 3 PreToolUse failed: {}",
        String::from_utf8_lossy(&out_pre_tool.stderr)
    );
    assert!(
        out_pre_tool.stdout.is_empty(),
        "Tier 3 PreToolUse must emit empty stdout"
    );

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(lines.len(), 2);

    let v_stop: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(v_stop["event"], "Stop");
    assert_eq!(v_stop["payload"]["truncated"], true);
    assert_eq!(v_stop["payload"]["bytes"], raw.len() as u64);
    assert_eq!(v_stop["payload"]["degraded"], true);
    assert_eq!(v_stop["payload"]["degradedReason"], "no_helper");
    assert_eq!(v_stop["payload"]["identityUnavailable"], true);
    assert!(
        v_stop["payload"].get("conversationId").is_none(),
        "Tier 3 must NEVER scrape conversationId from stdin: {v_stop}"
    );
    assert!(
        v_stop["payload"].get("fullyIdle").is_none(),
        "Tier 3 must NEVER scrape fullyIdle from stdin: {v_stop}"
    );
    assert!(
        v_stop["payload"].get("invocationNum").is_none(),
        "Tier 3 must NEVER scrape invocationNum from stdin: {v_stop}"
    );
    assert!(
        v_stop["payload"].get("hookEventName").is_none(),
        "Tier 3 must NEVER scrape hookEventName from stdin: {v_stop}"
    );

    let rec_stop = parse_hook_record(&v_stop, 2);
    assert_eq!(rec_stop.event.as_deref(), Some("Stop"));
    assert_eq!(rec_stop.conversation_id, None);
    assert_eq!(rec_stop.fully_idle, None);
    assert_eq!(rec_stop.invocation_num, None);
    assert!(!rec_stop.is_terminal_stop());
    assert!(!rec_stop.is_turn_start());
    assert!(rec_stop.degraded);
    assert_eq!(rec_stop.degraded_reason.as_deref(), Some("no_helper"));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn native_model_selection_requires_exact_command_and_confirmation_surfaces() {
    use nexus_harness_antigravity::native::model_selection::ModelCatalog;

    let catalog = ModelCatalog::parse(concat!(
        "gemini-4-carbon-medium\tGemini 4 Carbon (Medium)\n",
        "gemini-4-carbon-high\tGemini 4 Carbon (High)\n",
        "gemini-4-neon-xhigh\tGemini 4 Neon (XHigh)\n",
        "invented-unsafe;command-medium\tIgnored (Medium)\n",
    ))
    .unwrap();
    let medium = catalog.select("gemini-4-carbon", Some("medium")).unwrap();
    assert!(catalog.select("gemini-4-carbon", Some("xhigh")).is_none());
    assert!(catalog.select("invented-unsafe;command", None).is_none());
    assert_eq!(medium.command(), "/model gemini-4-carbon-medium");
    let rule = "────────────────────────────────────────────────────────────────────────────────";
    let menu = format!(
        "{rule}\n> /model gemini-4-carbon-medium\n{rule}\n\
         > Gemini 4 Carbon (Medium)    gemini-4-carbon-medium\n\
         \n  ↑/↓ Navigate · enter Select · tab Complete\n    auto · Gemini 4 Neon · high"
    );
    assert!(medium.shows_command(&menu));
    let rows: Vec<_> = menu.lines().map(str::to_owned).collect();
    let command_end = (medium.command().len() + 2) as u16;
    assert!(medium.command_focused(&rows, 1, command_end));
    assert!(!medium.command_focused(&rows, 3, command_end));
    assert!(!medium.command_focused(&rows, 1, command_end - 1));
    assert_eq!(catalog.json()["source"], "antigravity.cli.models");
    assert!(!medium.shows_command(&menu.replace("(Medium)", "(High)")));
    assert!(!medium.shows_command(&menu.replace("/model ", "/shell ")));
    assert!(!medium.shows_command(&format!("{menu}\nRun this command?")));
    assert!(!medium.shows_command(&format!("> /model gemini-4-carbon-medium\n{rule}")));
    assert!(!medium.shows_confirmation(&menu));
    let native = format!(
        "⎿  Model set to Gemini 4 Carbon (Medium)\n{rule}\n>\n{rule}\n\
         ? for shortcuts              auto · Gemini 4 Carbon · medium"
    );
    assert!(medium.shows_confirmation(&native));
    assert!(!medium.shows_confirmation(&native.replace("· medium", "· high")));
    assert!(!medium.shows_confirmation(&native.replace("Model set to", "Proposed")));
}

#[test]
fn model_picker_cleanup_requires_the_native_search_field() {
    use nexus_harness_antigravity::native::model_selection::{picker_search_focused, shows_picker};
    let picker = "Switch Model\n\n Search: \n Claude Opus 5.5\n Effort\n Keyboard: ↑/↓ Navigate  ←/→ Effort  enter Select  esc Go Back";
    let rows: Vec<_> = picker.lines().map(str::to_owned).collect();
    assert!(shows_picker(picker));
    assert!(picker_search_focused(picker, &rows, 2));
    assert!(!picker_search_focused(picker, &rows, 3));
    assert!(!picker_search_focused(
        &picker.replace("Switch Model", "Permission Required"),
        &rows,
        2
    ));
    assert!(!picker_search_focused(
        &picker.replace("esc Go Back", "Esc dismiss"),
        &rows,
        2
    ));
}

#[tokio::test]
async fn agy_forwarder_emits_turn_end_on_stop_fully_idle_false() {
    let false_stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub-turn-end",
                "fullyIdle": false,
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        10,
    );
    assert!(!false_stop.is_terminal_stop());
    assert!(false_stop.turn_boundary().is_none());
    assert!(false_stop.is_turn_stop());
    let boundary = false_stop
        .foreground_turn_boundary()
        .expect("Stop(fullyIdle=false) must yield a foreground turn boundary");
    assert!(!boundary.fully_idle);
    assert_eq!(boundary.termination_reason.as_deref(), Some("NO_TOOL_CALL"));

    let root = temp_dir("stop-fully-idle-false");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_stop_fully_idle_false".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-sub-turn-end";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let hooks_data = [
        json!({"event":"SessionStart","payload":{"hookEventName":"SessionStart","conversationId":conv_id,"transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"launch subagent","transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":false,"lastUserInput":"launch subagent","terminationReason":"NO_TOOL_CALL"}}),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    std::fs::write(&paths.hook_log_path, &hooks_data).unwrap();

    let transcript_data = [
        json!({"step_index":0,"source":"USER","type":"USER_INPUT","content":"<USER_REQUEST>\nlaunch subagent\n</USER_REQUEST>"}),
        json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"subagent launched","model":"gemini-4"}),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    std::fs::write(&transcript_path, &transcript_data).unwrap();

    let sink = Arc::new(CaptureSink::default());
    let stats = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(
        stats.turn_end_events, 1,
        "Stop(fullyIdle=false) must emit a TurnEnd event for the finished parent turn"
    );

    let events = sink.events.lock().unwrap().clone();
    let turn_ends: Vec<_> = events
        .iter()
        .filter(|ev| {
            matches!(
                ev,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::TurnEnd,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(turn_ends.len(), 1);
    let state = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state.active_turn_id, None,
        "Stop(fullyIdle=false) must clear active_turn_id so the next turn correlates cleanly"
    );

    // A follow-up turn finishing with Stop(fullyIdle=true) still correlates and emits TurnEnd.
    let hooks_turn2 = [
        json!({"event":"PreInvocation","payload":{"hookEventName":"PreInvocation","conversationId":conv_id,"invocationNum":0,"lastUserInput":"follow up","transcriptPath":transcript_path.to_string_lossy()}}),
        json!({"event":"Stop","payload":{"hookEventName":"Stop","conversationId":conv_id,"fullyIdle":true,"lastUserInput":"follow up","terminationReason":"NO_TOOL_CALL"}}),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    std::fs::write(&paths.hook_log_path, format!("{hooks_data}{hooks_turn2}")).unwrap();

    let stats2 = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(stats2.turn_end_events, 1);
}
#[test]
fn session_settings_with_mcp_permissions_union_merges_user_permissions_and_dedups() {
    let root = temp_dir("settings-union-merge");
    let user_settings_path = root.join("settings.json");
    let server = mcp_server_name_for_session("s_t361_merge");
    assert_eq!(
        server,
        format!(
            "{}_nexus-bus",
            plugin_name_for_session(Some(&SessionId("s_t361_merge".into())))
        )
    );

    let initial_user_json = serde_json::to_string_pretty(&json!({
        "theme": "dark",
        "permissions": {
            "allow": [
                "mcp(user-sentinel/ping)",
                format!("mcp({server}/dm)")
            ],
            "deny": ["mcp(user-denied/bad)"],
            "ask": ["mcp(user-ask/check)"],
            "futurePolicyFlag": { "strict": true }
        }
    }))
    .unwrap();
    std::fs::write(&user_settings_path, &initial_user_json).unwrap();

    let merged = session_settings_with_mcp_permissions(
        "/state/agents/a1/sessions/s_t361_merge",
        &["/work/repo".into()],
        Some(&user_settings_path),
        Some("s_t361_merge"),
    );

    assert_eq!(
        merged["trustedWorkspaces"],
        json!(["/state/agents/a1/sessions/s_t361_merge"])
    );
    assert_eq!(merged["showFeedbackSurvey"], json!(false));
    assert!(
        merged.get("theme").is_none(),
        "only permissions should be union-merged from user settings"
    );

    let perms = &merged["permissions"];
    assert_eq!(perms["deny"], json!(["mcp(user-denied/bad)"]));
    assert_eq!(perms["ask"], json!(["mcp(user-ask/check)"]));
    assert_eq!(perms["futurePolicyFlag"], json!({ "strict": true }));

    let allow = perms["allow"].as_array().unwrap();
    // 1 user sentinel + 11 static bus tools (with pre-existing `dm` deduped).
    assert_eq!(allow.len(), 1 + NEXUS_BUS_ALLOWED_TOOLS.len());
    assert_eq!(allow[0], "mcp(user-sentinel/ping)");
    assert_eq!(allow[1], format!("mcp({server}/dm)"));
    for tool in NEXUS_BUS_ALLOWED_TOOLS {
        let rule = format!("mcp({server}/{tool})");
        let count = allow
            .iter()
            .filter(|v| v.as_str() == Some(rule.as_str()))
            .count();
        assert_eq!(
            count, 1,
            "expected exactly one entry for {rule} in {allow:?}"
        );
    }

    // User settings.json must never be mutated.
    assert_eq!(
        std::fs::read_to_string(&user_settings_path).unwrap(),
        initial_user_json
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn session_settings_with_mcp_permissions_respects_operator_deny_and_ask_overrides() {
    let root = temp_dir("settings-operator-overrides");
    let server = mcp_server_name_for_session("s_t361_ovr");

    // 1. Per-tool deny and ask entries prevent adding those specific tools to allow.
    let per_tool_path = root.join("per-tool.json");
    std::fs::write(
        &per_tool_path,
        serde_json::to_vec(&json!({
            "permissions": {
                "allow": ["command(git status)"],
                "deny": [format!("mcp({server}/dm)")],
                "ask": [format!("mcp({server}/post)")]
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let per_tool = session_settings_with_mcp_permissions(
        "/state/sessions/s_t361_ovr",
        &[],
        Some(&per_tool_path),
        Some("s_t361_ovr"),
    );
    let allow = per_tool["permissions"]["allow"].as_array().unwrap();
    assert_eq!(allow.len(), 1 + NEXUS_BUS_ALLOWED_TOOLS.len() - 2);
    assert!(allow
        .iter()
        .any(|v| v.as_str() == Some("command(git status)")));
    assert!(!allow
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({server}/dm)").as_str())));
    assert!(!allow
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({server}/post)").as_str())));
    assert!(allow
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({server}/members)").as_str())));
    assert_eq!(
        per_tool["permissions"]["deny"],
        json!([format!("mcp({server}/dm)")])
    );
    assert_eq!(
        per_tool["permissions"]["ask"],
        json!([format!("mcp({server}/post)")])
    );

    // 2. Broad/glob rules in deny OR ask block all 11 tools from being added to allow.
    let broad_rules = [
        "*".to_string(),
        "mcp".to_string(),
        "mcp(*)".to_string(),
        "mcp(*/*)".to_string(),
        format!("mcp({server})"),
        format!("mcp({server}/*)"),
        "mcp(nx-*/*)".to_string(),
        "mcp(nx-*)".to_string(),
        "mcp(nexus-bridge-*/*)".to_string(),
        "mcp(*_nexus-bus/*)".to_string(),
        "mcp(nexus-bridge-*)".to_string(),
        "mcp(*_nexus-bus)".to_string(),
    ];
    for block_key in ["deny", "ask"] {
        for (idx, rule) in broad_rules.iter().enumerate() {
            let wildcard_path = root.join(format!("wildcard-{block_key}-{idx}.json"));
            let mut perms = serde_json::Map::new();
            perms.insert("allow".to_string(), json!(["mcp(user-sentinel/ping)"]));
            perms.insert(block_key.to_string(), json!([rule]));
            std::fs::write(
                &wildcard_path,
                serde_json::to_vec(&json!({ "permissions": perms })).unwrap(),
            )
            .unwrap();

            let blocked = session_settings_with_mcp_permissions(
                "/state/sessions/s_t361_ovr",
                &[],
                Some(&wildcard_path),
                Some("s_t361_ovr"),
            );
            assert_eq!(
                blocked["permissions"]["allow"],
                json!(["mcp(user-sentinel/ping)"]),
                "{block_key} rule '{rule}' must prevent auto-allowing any bus tool"
            );
            let expected_block = if rule.starts_with("mcp(nexus-bridge-") {
                json!([rule, format!("mcp({server}/*)")])
            } else {
                json!([rule])
            };
            assert_eq!(blocked["permissions"][block_key], expected_block);
        }
    }

    // 3. Cross-server tool glob `mcp(*/dm)` blocks only `dm`, while unrelated server rules
    //    `mcp(other-server/*)` block none of our 11 bus tools.
    for block_key in ["deny", "ask"] {
        let partial_path = root.join(format!("partial-{block_key}.json"));
        let mut perms = serde_json::Map::new();
        perms.insert("allow".to_string(), json!(["mcp(user-sentinel/ping)"]));
        perms.insert(
            block_key.to_string(),
            json!(["mcp(*/dm)", "mcp(other-server/*)"]),
        );
        std::fs::write(
            &partial_path,
            serde_json::to_vec(&json!({ "permissions": perms })).unwrap(),
        )
        .unwrap();

        let partial = session_settings_with_mcp_permissions(
            "/state/sessions/s_t361_ovr",
            &[],
            Some(&partial_path),
            Some("s_t361_ovr"),
        );
        let allow = partial["permissions"]["allow"].as_array().unwrap();
        assert_eq!(
            allow.len(),
            1 + NEXUS_BUS_ALLOWED_TOOLS.len() - 1,
            "{block_key} mcp(*/dm) must block only dm"
        );
        assert!(!allow
            .iter()
            .any(|v| v.as_str() == Some(format!("mcp({server}/dm)").as_str())));
        assert!(allow
            .iter()
            .any(|v| v.as_str() == Some(format!("mcp({server}/members)").as_str())));
    }

    // Consistent session_id trimming between plugin_name_for_session and mcp_server_name_for_session.
    let trimmed_plugin = plugin_name_for_session(Some(&SessionId("s_trim_1".into())));
    assert_eq!(
        plugin_name_for_session(Some(&SessionId("  s_trim_1  ".into()))),
        trimmed_plugin
    );
    assert_eq!(
        mcp_server_name_for_session("  s_trim_1  "),
        format!("{trimmed_plugin}_nexus-bus")
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn session_settings_with_mcp_permissions_fails_closed_on_unsafe_user_settings() {
    let root = temp_dir("settings-fail-closed");
    let server = mcp_server_name_for_session("s_t361_fc");

    // 1. session_id: None and blank session_id omit permissions completely.
    let no_session = session_settings_with_mcp_permissions(
        "/state/sessions/s_none",
        &["/work/repo".into()],
        None,
        None,
    );
    assert_eq!(
        no_session,
        json!({
            "trustedWorkspaces": ["/state/sessions/s_none"],
            "showFeedbackSurvey": false
        })
    );
    let blank_session = session_settings_with_mcp_permissions(
        "/state/sessions/s_blank",
        &["/work/repo".into()],
        None,
        Some("   "),
    );
    assert!(blank_session.get("permissions").is_none());

    // 2. Missing path (NotFound), None, and valid JSON without a permissions key safely emit the
    //    11 nexus-bus allow entries.
    let missing_path = root.join("does-not-exist.json");
    let no_perms_path = root.join("valid-no-perms.json");
    std::fs::write(&no_perms_path, r#"{"theme": "dark"}"#).unwrap();
    for (label, path) in [
        ("missing", Some(missing_path.as_path())),
        ("none", None),
        ("valid-no-perms", Some(no_perms_path.as_path())),
    ] {
        let out = session_settings_with_mcp_permissions(
            "/state/sessions/s_t361_fc",
            &["/work/repo".into()],
            path,
            Some("s_t361_fc"),
        );
        assert_eq!(
            out["trustedWorkspaces"],
            json!(["/state/sessions/s_t361_fc"]),
            "[{label}] trustedWorkspaces must only include cwd"
        );
        assert_eq!(out["showFeedbackSurvey"], json!(false));
        let allow = out["permissions"]["allow"].as_array().unwrap();
        assert_eq!(
            allow.len(),
            NEXUS_BUS_ALLOWED_TOOLS.len(),
            "[{label}] expected exactly the 11 nexus-bus tools"
        );
        for tool in NEXUS_BUS_ALLOWED_TOOLS {
            let rule = format!("mcp({server}/{tool})");
            assert!(
                allow.iter().any(|v| v.as_str() == Some(rule.as_str())),
                "[{label}] missing {rule}"
            );
        }
    }

    // 3. Existing files that cannot be safely opened/read/parsed MUST fail closed by OMITTING
    //    `permissions` completely so `agy` never wipes operator deny/ask policy.
    let dir_path = root.join("a-dir");
    std::fs::create_dir_all(&dir_path).unwrap();
    let bad_json_path = root.join("malformed.json");
    std::fs::write(&bad_json_path, "{not-valid-json").unwrap();
    let array_root_path = root.join("array-root.json");
    std::fs::write(&array_root_path, "[]").unwrap();
    let string_root_path = root.join("string-root.json");
    std::fs::write(&string_root_path, "\"hello\"").unwrap();
    let bad_perms_path = root.join("bad-perms.json");
    std::fs::write(&bad_perms_path, r#"{"permissions": "not-an-object"}"#).unwrap();
    let bad_deny_path = root.join("bad-deny.json");
    std::fs::write(&bad_deny_path, r#"{"permissions": {"deny": "mcp(*)"}}"#).unwrap();
    let bad_ask_entry_path = root.join("bad-ask-entry.json");
    std::fs::write(&bad_ask_entry_path, r#"{"permissions": {"ask": [123]}}"#).unwrap();
    let huge_path = root.join("huge.json");
    let huge_body = format!(
        r#"{{"permissions":{{"deny":["command(rm -rf *)"]}},"pad":"{}"}}"#,
        "x".repeat(2 * 1024 * 1024 + 64)
    );
    std::fs::write(&huge_path, huge_body).unwrap();

    let mut unsafe_cases: Vec<(&str, std::path::PathBuf)> = vec![
        ("directory", dir_path),
        ("malformed-json", bad_json_path),
        ("array-root", array_root_path),
        ("string-root", string_root_path),
        ("non-object-perms", bad_perms_path),
        ("non-array-deny", bad_deny_path),
        ("non-string-ask-entry", bad_ask_entry_path),
        ("oversized", huge_path),
    ];

    #[cfg(unix)]
    let unreadable_path = {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        let valid_target = root.join("valid-target.json");
        std::fs::write(
            &valid_target,
            r#"{"permissions": {"deny": ["command(rm -rf *)"]}}"#,
        )
        .unwrap();
        let symlink_valid = root.join("symlink-valid.json");
        std::os::unix::fs::symlink(&valid_target, &symlink_valid).unwrap();
        unsafe_cases.push(("symlink-valid", symlink_valid));

        let symlink_dangling = root.join("symlink-dangling.json");
        std::os::unix::fs::symlink(root.join("nonexistent-target.json"), &symlink_dangling)
            .unwrap();
        unsafe_cases.push(("symlink-dangling", symlink_dangling));

        let fifo_path = root.join("settings.fifo");
        let fifo_c = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
        let mk_rc = unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) };
        assert_eq!(mk_rc, 0, "mkfifo failed");
        unsafe_cases.push(("fifo-nonblocking", fifo_path));

        let unread = root.join("unreadable.json");
        std::fs::write(&unread, r#"{"permissions": {"deny": ["mcp(*)"]}}"#).unwrap();
        if unsafe { libc::geteuid() } != 0 {
            std::fs::set_permissions(&unread, std::fs::Permissions::from_mode(0o000)).unwrap();
            unsafe_cases.push(("unreadable", unread.clone()));
        }
        unread
    };

    for (label, path) in &unsafe_cases {
        let out = session_settings_with_mcp_permissions(
            "/state/sessions/s_t361_fc",
            &["/work/repo".into()],
            Some(path.as_path()),
            Some("s_t361_fc"),
        );
        assert_eq!(
            out,
            json!({
                "trustedWorkspaces": ["/state/sessions/s_t361_fc"],
                "showFeedbackSurvey": false
            }),
            "[{label}] unsafe existing user settings must fail closed by omitting permissions"
        );
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&unreadable_path, std::fs::Permissions::from_mode(0o600));
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn write_launch_bridge_regenerates_scoped_mcp_permissions_across_revives() {
    let root = temp_dir("bridge-revive-perms");
    let state_root = root.join("state");
    let cwd1 = root.join("session-1");
    let cwd2 = root.join("session-2");
    std::fs::create_dir_all(&cwd1).unwrap();
    std::fs::create_dir_all(&cwd2).unwrap();

    let user_settings = root.join("user-settings.json");
    std::fs::write(
        &user_settings,
        r#"{"permissions":{"allow":["mcp(user-sentinel/ping)"],"deny":["command(rm -rf *)"]}}"#,
    )
    .unwrap();

    let s1 = SessionId("s_revive_one".into());
    let s2 = SessionId("s_revive_two".into());
    let p1 = AntigravityNativeBridgePaths::new(&state_root, &s1);
    let p2 = AntigravityNativeBridgePaths::new(&state_root, &s2);

    write_launch_bridge_with_user_settings(
        &p1,
        &cwd1,
        &["/work/repo".into()],
        Some(&user_settings),
        "ag_rev",
        Some(&s1),
        "default",
        "/usr/local/bin/nexus",
        "ck_1",
        "agy",
    )
    .unwrap();
    write_launch_bridge_with_user_settings(
        &p2,
        &cwd2,
        &["/work/repo".into()],
        Some(&user_settings),
        "ag_rev",
        Some(&s2),
        "default",
        "/usr/local/bin/nexus",
        "ck_2",
        "agy",
    )
    .unwrap();

    let cfg1: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&p1.settings_path).unwrap()).unwrap();
    let cfg2: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&p2.settings_path).unwrap()).unwrap();

    let first_server = mcp_server_name_for_session(&s1.0);
    let second_server = mcp_server_name_for_session(&s2.0);
    let allow1 = cfg1["permissions"]["allow"].as_array().unwrap();
    let allow2 = cfg2["permissions"]["allow"].as_array().unwrap();

    assert_eq!(cfg1["permissions"]["deny"], json!(["command(rm -rf *)"]));
    assert_eq!(cfg2["permissions"]["deny"], json!(["command(rm -rf *)"]));
    assert!(allow1
        .iter()
        .any(|v| v.as_str() == Some("mcp(user-sentinel/ping)")));
    assert!(allow2
        .iter()
        .any(|v| v.as_str() == Some("mcp(user-sentinel/ping)")));
    assert!(allow1
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({first_server}/dm)").as_str())));
    assert!(!allow1
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({second_server}/dm)").as_str())));
    assert!(allow2
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({second_server}/dm)").as_str())));
    assert!(!allow2
        .iter()
        .any(|v| v.as_str() == Some(format!("mcp({first_server}/dm)").as_str())));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn short_plugin_name_fits_agy_tool_limit_and_cleans_stale_legacy_dir() {
    let root = temp_dir("t1135-plugin-budget-cleanup");
    let state_root = root.join("state");
    let cwd = root.join("session-cwd");
    std::fs::create_dir_all(&cwd).unwrap();

    // Production 34-char session ID that previously overflowed agy's 64-char tool-name limit.
    let sid = SessionId("s_11111111111111111111111111111111".into());
    let plugin_name = plugin_name_for_session(Some(&sid));
    assert!(
        plugin_name.starts_with("nx-")
            && plugin_name.len() == 11
            && plugin_name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
        "plugin name must be strict 11-char kebab-case nx-<8hex>, got {plugin_name}"
    );
    let server = mcp_server_name_for_session(&sid.0);
    let tool_prefix = format!("mcp_{server}_");
    assert_eq!(tool_prefix.len(), 26);
    for tool in NEXUS_BUS_ALLOWED_TOOLS {
        let full_tool_name = format!("{tool_prefix}{tool}");
        assert!(
            full_tool_name.len() <= 64,
            "tool {full_tool_name} ({} chars) exceeds agy 64-char limit",
            full_tool_name.len()
        );
    }

    // Seed a pre-T-1135 legacy plugin directory for this session plus an unrelated sibling dir.
    let plugins_dir = cwd.join(".agents").join("plugins");
    let stale_legacy_dir = plugins_dir.join(format!("nexus-bridge-{}", sid.0));
    let sibling_dir = plugins_dir.join("nexus-bridge-s_other_session");
    std::fs::create_dir_all(&stale_legacy_dir).unwrap();
    std::fs::create_dir_all(&sibling_dir).unwrap();
    std::fs::write(stale_legacy_dir.join("plugin.json"), b"{\"name\":\"old\"}").unwrap();
    std::fs::write(sibling_dir.join("plugin.json"), b"{\"name\":\"other\"}").unwrap();

    let paths = AntigravityNativeBridgePaths::new(&state_root, &sid);
    write_launch_bridge_with_user_settings(
        &paths,
        &cwd,
        &[],
        None,
        "anvil",
        Some(&sid),
        "default",
        "/usr/local/bin/nexus",
        "ck_1",
        "agy",
    )
    .unwrap();

    assert!(
        !stale_legacy_dir.exists(),
        "stale legacy plugin dir for this session must be removed on bridge write"
    );
    assert!(
        sibling_dir.is_dir(),
        "unrelated sibling plugin dir must remain untouched"
    );
    let new_pdir = plugin_dir_for_session(&cwd, Some(&sid));
    let plugin_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(new_pdir.join("plugin.json")).unwrap()).unwrap();
    assert_eq!(plugin_json["name"], plugin_name);
    assert_eq!(plugin_json["version"], "1.0.0");

    // Symlink at legacy path must NEVER be followed or deleted.
    #[cfg(unix)]
    {
        let victim = root.join("victim-dir");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("keep.txt"), b"safe").unwrap();
        std::os::unix::fs::symlink(&victim, &stale_legacy_dir).unwrap();

        write_launch_bridge_with_user_settings(
            &paths,
            &cwd,
            &[],
            None,
            "anvil",
            Some(&sid),
            "default",
            "/usr/local/bin/nexus",
            "ck_1",
            "agy",
        )
        .unwrap();

        assert!(
            victim.join("keep.txt").is_file(),
            "legacy cleanup must never follow symlinks"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

fn test_glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

fn rule_matches_mcp_tool(rule: &str, server: &str, tool: &str) -> bool {
    let rule = rule.trim();
    if matches!(rule, "*" | "mcp") {
        return true;
    }
    if let Some(inner) = rule.strip_prefix("mcp(").and_then(|s| s.strip_suffix(')')) {
        let inner = inner.trim();
        return match inner.split_once('/') {
            Some((server_pat, tool_pat)) => {
                test_glob_match(server_pat.trim(), server) && test_glob_match(tool_pat.trim(), tool)
            }
            None => test_glob_match(inner, server),
        };
    }
    false
}

/// Evaluate effective Antigravity MCP policy (`deny` > `ask` > `allow` > `default`) for a
/// `(server, tool)` pair against composed launch-local `permissions`.
fn effective_mcp_policy(perms: &serde_json::Value, server: &str, tool: &str) -> &'static str {
    for (key, verdict) in [("deny", "deny"), ("ask", "ask"), ("allow", "allow")] {
        if let Some(rules) = perms.get(key).and_then(|v| v.as_array()) {
            if rules
                .iter()
                .filter_map(|v| v.as_str())
                .any(|rule| rule_matches_mcp_tool(rule, server, tool))
            {
                return verdict;
            }
        }
    }
    "default"
}

fn sample_mcp_hub_config() -> nexus_common::McpHubLaunchConfig {
    nexus_common::McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:41999/mcp".to_string(),
        token: "nxmcp_test_t1135_r1".to_string(),
        suppressed_servers: vec![],
        auto_approve_tools: Vec::new(),
    }
}

#[test]
fn legacy_deny_and_ask_rules_preserve_effective_policy_for_renamed_server() {
    let root = temp_dir("t1135-r1-legacy-policy-migration");
    let sid = "s_22222222222222222222222222222222";
    let new_server = mcp_hub_server_name_for_session(sid);
    assert_eq!(new_server, mcp_server_name_for_session(sid));
    let exact_legacy_server = format!("nexus-bridge-{sid}_nexus-bus");
    let other_legacy_server = "nexus-bridge-s_other_session_nexus-bus";
    let hub = sample_mcp_hub_config();

    for use_hub in [false, true] {
        let hub_opt = use_hub.then_some(&hub);
        let label = if use_hub { "hub" } else { "stdio" };

        // 1. Broad allow `mcp(*/*)` + wildcard legacy per-tool deny `mcp(nexus-bridge-*/post)`:
        //    `post` MUST remain effectively denied on `nx-<8hex>_nexus-bus`, while `dm` and
        //    unrelated server tools remain allowed and global settings on disk are untouched.
        let global_path = root.join(format!("global-wildcard-deny-{label}.json"));
        let global_bytes = serde_json::to_vec_pretty(&json!({
            "permissions": {
                "allow": ["mcp(*/*)"],
                "deny": ["mcp(nexus-bridge-*/post)"]
            }
        }))
        .unwrap();
        std::fs::write(&global_path, &global_bytes).unwrap();

        let composed = session_settings_with_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&global_path),
            Some(sid),
            hub_opt,
        );
        assert_eq!(
            std::fs::read(&global_path).unwrap(),
            global_bytes,
            "global user settings must never be mutated ({label})"
        );
        let perms = &composed["permissions"];
        assert_eq!(
            effective_mcp_policy(perms, &new_server, "post"),
            "deny",
            "wildcard legacy per-tool deny must override broad allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(perms, &new_server, "dm"),
            "allow",
            "unblocked bus tool must remain allowed under broad allow ({label})"
        );
        assert_eq!(
            effective_mcp_policy(perms, "github", "post"),
            "allow",
            "unrelated server tool must not be denied ({label})"
        );
        assert!(
            perms.get("ask").is_none(),
            "deny migration must not fabricate an ask list ({label})"
        );

        // 2. Broad allow `mcp(*/*)` + exact legacy session server+tool deny:
        //    only that session's renamed server tool is denied; other tools and servers unchanged.
        let exact_path = root.join(format!("global-exact-deny-{label}.json"));
        std::fs::write(
            &exact_path,
            serde_json::to_vec(&json!({
                "permissions": {
                    "allow": ["mcp(*/*)"],
                    "deny": [format!("mcp({exact_legacy_server}/reply)")]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let exact_composed = session_settings_with_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&exact_path),
            Some(sid),
            hub_opt,
        );
        assert_eq!(
            effective_mcp_policy(&exact_composed["permissions"], &new_server, "reply"),
            "deny",
            "exact legacy session per-tool deny must remain denied despite allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&exact_composed["permissions"], &new_server, "dm"),
            "allow",
            "other bus tools must stay allowed ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&exact_composed["permissions"], "github", "reply"),
            "allow",
            "unrelated server must stay allowed ({label})"
        );

        // 3. Broad allow `mcp(*/*)` + exact & wildcard legacy server-wide deny:
        //    every bus tool on the renamed server stays denied while unrelated servers stay allowed.
        for (idx, legacy_rule) in [
            "mcp(nexus-bridge-*/*)".to_string(),
            "mcp(nexus-bridge-*)".to_string(),
            format!("mcp({exact_legacy_server}/*)"),
            format!("mcp({exact_legacy_server})"),
        ]
        .iter()
        .enumerate()
        {
            let server_deny_path = root.join(format!("global-server-deny-{label}-{idx}.json"));
            std::fs::write(
                &server_deny_path,
                serde_json::to_vec(&json!({
                    "permissions": {
                        "allow": ["mcp(*/*)"],
                        "deny": [legacy_rule]
                    }
                }))
                .unwrap(),
            )
            .unwrap();
            let server_composed = session_settings_with_mcp_hub_permissions(
                "/work/repo",
                &[],
                Some(&server_deny_path),
                Some(sid),
                hub_opt,
            );
            for tool in ["dm", "post", "reply", "members"] {
                assert_eq!(
                    effective_mcp_policy(&server_composed["permissions"], &new_server, tool),
                    "deny",
                    "legacy server deny '{legacy_rule}' must deny {tool} despite broad allow ({label})"
                );
            }
            assert_eq!(
                effective_mcp_policy(&server_composed["permissions"], "github", "create_issue"),
                "allow",
                "legacy server deny '{legacy_rule}' must not deny unrelated server ({label})"
            );
        }

        // 4. Broad allow `mcp(*/*)` + legacy wildcard & exact `ask` rules:
        //    `ask` stays effectively `ask` (not escalated to `deny` and not bypassed by `allow`).
        let ask_path = root.join(format!("global-ask-{label}.json"));
        std::fs::write(
            &ask_path,
            serde_json::to_vec(&json!({
                "permissions": {
                    "allow": ["mcp(*/*)"],
                    "ask": [
                        "mcp(nexus-bridge-*/post)",
                        format!("mcp({exact_legacy_server}/reply)")
                    ]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let ask_composed = session_settings_with_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&ask_path),
            Some(sid),
            hub_opt,
        );
        assert_eq!(
            effective_mcp_policy(&ask_composed["permissions"], &new_server, "post"),
            "ask",
            "wildcard legacy ask rule must keep post as ask despite allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&ask_composed["permissions"], &new_server, "reply"),
            "ask",
            "exact legacy ask rule must keep reply as ask despite allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&ask_composed["permissions"], &new_server, "dm"),
            "allow",
            "non-asked bus tool must remain allowed ({label})"
        );
        assert!(
            ask_composed["permissions"].get("deny").is_none(),
            "ask migration must not escalate to deny ({label})"
        );

        // 5. Unrelated server and OTHER legacy session deny/ask rules must NOT affect this session,
        //    and ordinary no-rule bus tools must remain auto-allowed.
        let unrelated_path = root.join(format!("global-unrelated-{label}.json"));
        std::fs::write(
            &unrelated_path,
            serde_json::to_vec(&json!({
                "permissions": {
                    "deny": [
                        format!("mcp({other_legacy_server}/*)"),
                        "mcp(github/*)"
                    ],
                    "ask": [
                        format!("mcp({other_legacy_server}/post)"),
                        "mcp(slack/send)"
                    ]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let unrelated_composed = session_settings_with_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&unrelated_path),
            Some(sid),
            hub_opt,
        );
        assert_eq!(
            unrelated_composed["permissions"]["deny"],
            json!([format!("mcp({other_legacy_server}/*)"), "mcp(github/*)"]),
            "unrelated deny rules must not add any rule for this session ({label})"
        );
        assert_eq!(
            unrelated_composed["permissions"]["ask"],
            json!([format!("mcp({other_legacy_server}/post)"), "mcp(slack/send)"]),
            "unrelated ask rules must not add any rule for this session ({label})"
        );
        for tool in NEXUS_BUS_ALLOWED_TOOLS {
            assert_eq!(
                effective_mcp_policy(&unrelated_composed["permissions"], &new_server, tool),
                "allow",
                "ordinary bus tool {tool} must remain auto-allowed when only unrelated servers are blocked ({label})"
            );
        }

        // 6. Ordinary no-rule positive control: no deny/ask emitted, all bus tools allowed.
        let clean_composed = session_settings_with_mcp_hub_permissions(
            "/work/repo",
            &[],
            None,
            Some(sid),
            hub_opt,
        );
        assert!(clean_composed["permissions"].get("deny").is_none());
        assert!(clean_composed["permissions"].get("ask").is_none());
        for tool in NEXUS_BUS_ALLOWED_TOOLS {
            assert_eq!(
                effective_mcp_policy(&clean_composed["permissions"], &new_server, tool),
                "allow",
                "ordinary no-rule bus tool {tool} must remain auto-allowed ({label})"
            );
        }

        // 7. Custom --settings with broad `allow: ["mcp(*/*)"]` composed with global user
        //    `deny`/`ask` targeting legacy `nexus-bridge-*`: effective policy preserved in the
        //    composed launch-local settings without mutating either input file.
        let custom_path = root.join(format!("custom-allow-all-{label}.json"));
        let custom_bytes = serde_json::to_vec_pretty(&json!({
            "permissions": {
                "allow": ["mcp(*/*)"]
            }
        }))
        .unwrap();
        std::fs::write(&custom_path, &custom_bytes).unwrap();
        let global_mix_path = root.join(format!("global-mix-{label}.json"));
        let global_mix_bytes = serde_json::to_vec_pretty(&json!({
            "permissions": {
                "deny": ["mcp(nexus-bridge-*/post)"],
                "ask": [format!("mcp({exact_legacy_server}/dm)")]
            }
        }))
        .unwrap();
        std::fs::write(&global_mix_path, &global_mix_bytes).unwrap();

        let composed_custom = session_settings_with_custom_and_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&global_mix_path),
            Some(&custom_path),
            Some(sid),
            hub_opt,
        )
        .unwrap();
        assert_eq!(std::fs::read(&custom_path).unwrap(), custom_bytes);
        assert_eq!(std::fs::read(&global_mix_path).unwrap(), global_mix_bytes);
        assert_eq!(
            effective_mcp_policy(&composed_custom["permissions"], &new_server, "post"),
            "deny",
            "global legacy deny must remain effective over custom --settings allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&composed_custom["permissions"], &new_server, "dm"),
            "ask",
            "global legacy ask must remain effective over custom --settings allow mcp(*/*) ({label})"
        );
        assert_eq!(
            effective_mcp_policy(&composed_custom["permissions"], &new_server, "members"),
            "allow"
        );
        assert_eq!(
            effective_mcp_policy(&composed_custom["permissions"], "github", "post"),
            "allow"
        );

        // 8. Custom --settings with broad allow + legacy deny when global settings fail closed
        //    (malformed JSON): custom legacy deny STILL migrates while no auto-allow is added.
        let bad_user_path = root.join(format!("malformed-user-{label}.json"));
        std::fs::write(&bad_user_path, b"{not valid json").unwrap();
        let custom_self_deny = root.join(format!("custom-self-deny-{label}.json"));
        std::fs::write(
            &custom_self_deny,
            serde_json::to_vec(&json!({
                "permissions": {
                    "allow": ["mcp(*/*)"],
                    "deny": ["mcp(nexus-bridge-*/post)"]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let composed_fc = session_settings_with_custom_and_mcp_hub_permissions(
            "/work/repo",
            &[],
            Some(&bad_user_path),
            Some(&custom_self_deny),
            Some(sid),
            hub_opt,
        )
        .unwrap();
        assert_eq!(
            effective_mcp_policy(&composed_fc["permissions"], &new_server, "post"),
            "deny",
            "custom legacy deny must still migrate when user settings fail closed ({label})"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn drain_after_teardown_exceeds_eight_passes_and_reaches_verified_eof() {
    use nexus_harness_antigravity::native::forwarder::drain_after_teardown_in_brain_root;

    let root = temp_dir("drain-over-eight-passes");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_drain_many_passes".into());
    let state_dir = root.join("state");
    let brain_root = root.join("brain");
    let paths = AntigravityNativeBridgePaths::new(&state_dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let conv_id = "12345678-1234-1234-1234-123456789abc";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(
        &transcript_path,
        format!("{}\n", json!({"type": "session_start", "conversation_id": conv_id})),
    )
    .unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: Some(conv_id.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Write 1,024 small hook records (>8 passes at 128 records/pass) followed by a killed
    // PreInvocation at record #1,025. Drain must consume ALL passes through record #1,025.
    let mut hooks = String::new();
    for idx in 0..1024u64 {
        hooks.push_str(
            &json!({
                "event": "PostToolUse",
                "at": 1000 + idx,
                "payload": {
                    "conversationId": conv_id,
                    "rootConversationId": conv_id,
                    "toolName": "noop"
                }
            })
            .to_string(),
        );
        hooks.push('\n');
    }
    hooks.push_str(
        &json!({
            "event": "PreInvocation",
            "at": 5000,
            "payload": {
                "conversationId": conv_id,
                "rootConversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "killed tail turn",
                "transcriptPath": transcript_path
            }
        })
        .to_string(),
    );
    hooks.push('\n');
    std::fs::write(&paths.hook_log_path, &hooks).unwrap();
    let expected_hook_len = hooks.len() as i64;

    let sink = Arc::new(CaptureSink::default());
    let report = drain_after_teardown_in_brain_root(
        store.clone(),
        session.clone(),
        &state_dir,
        sink.clone(),
        Some(&brain_root),
    )
    .await
    .expect("post-teardown drain must succeed past 8 passes");

    assert!(
        report.verified_eof,
        "post-teardown drain must report verified EOF"
    );
    assert!(
        report.passes >= 9,
        "expected >= 9 passes for 1,025 records at 128/pass, got {}",
        report.passes
    );

    let row = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime row");
    assert_eq!(
        row.hook_cursor, expected_hook_len,
        "hook cursor must reach exact EOF past record #1,025"
    );

    // Next live poll must see zero unread events from the killed PreInvocation.
    sink.events.lock().unwrap().clear();
    let next_stats = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert_eq!(next_stats.user_input_events, 0);
    assert_eq!(next_stats.text_events, 0);
    assert!(
        sink.events.lock().unwrap().is_empty(),
        "next live poll must not replay the killed tail PreInvocation"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn drain_after_teardown_propagates_read_failure() {
    use nexus_harness_antigravity::native::forwarder::drain_after_teardown_in_brain_root;

    let root = temp_dir("drain-read-failure");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_drain_read_err".into());
    let state_dir = root.join("state");
    let brain_root = root.join("brain");
    let paths = AntigravityNativeBridgePaths::new(&state_dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    // Place a directory at hooks.jsonl so reading fails explicitly with a non-regular file error.
    std::fs::create_dir_all(&paths.hook_log_path).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: root.join("cwd"),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CaptureSink::default());
    let result = drain_after_teardown_in_brain_root(
        store.clone(),
        session.clone(),
        &state_dir,
        sink,
        Some(&brain_root),
    )
    .await;
    assert!(
        result.is_err(),
        "post-teardown drain must propagate hook read failure instead of silently returning Ok"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn drain_after_teardown_fails_on_rotation_with_unreadable_old_tail() {
    use nexus_harness_antigravity::native::forwarder::drain_after_teardown_in_brain_root;

    let root = temp_dir("drain-rotation-unreadable-old-tail");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_drain_rot_err".into());
    let state_dir = root.join("state");
    let brain_root = root.join("brain");
    let paths = AntigravityNativeBridgePaths::new(&state_dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let old_conv = "11111111-1111-1111-1111-111111111111";
    let new_conv = "22222222-2222-2222-2222-222222222222";
    let old_transcript = brain_root
        .join(old_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let new_transcript = brain_root
        .join(new_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    // Place a directory at the outgoing root's transcript path so reading its tail fails.
    std::fs::create_dir_all(&old_transcript).unwrap();
    std::fs::create_dir_all(new_transcript.parent().unwrap()).unwrap();
    std::fs::write(
        &new_transcript,
        format!("{}\n", json!({"type": "session_start", "conversation_id": new_conv})),
    )
    .unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: Some(old_conv.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: Some(old_transcript.clone()),
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Rotation SessionStart for the new root while the outgoing root's transcript is unreadable.
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "SessionStart",
                "at": 2000,
                "payload": {
                    "conversationId": new_conv,
                    "rootConversationId": new_conv,
                    "transcriptPath": new_transcript
                }
            })
        ),
    )
    .unwrap();

    let sink = Arc::new(CaptureSink::default());
    let result = drain_after_teardown_in_brain_root(
        store.clone(),
        session.clone(),
        &state_dir,
        sink,
        Some(&brain_root),
    )
    .await;
    assert!(
        result.is_err(),
        "post-teardown drain must fail explicitly when outgoing root transcript tail is unreadable during rotation"
    );

    let row = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime row");
    assert_eq!(
        row.antigravity_session_id.as_deref(),
        Some(old_conv),
        "drain must not silently rotate past an unreadable outgoing root"
    );

    // Also verify a regular file with an incomplete trailing JSON line on the outgoing root
    // stalls rotation explicitly rather than verifying the new root alone.
    std::fs::remove_dir_all(&old_transcript).unwrap();
    std::fs::write(&old_transcript, "{\"type\":\"PLANNER_RESPONSE\",\"content\":\"partial").unwrap();
    let stalled_result = drain_after_teardown_in_brain_root(
        store.clone(),
        session.clone(),
        &state_dir,
        Arc::new(CaptureSink::default()),
        Some(&brain_root),
    )
    .await;
    assert!(
        stalled_result.is_err(),
        "post-teardown drain must fail explicitly when outgoing root transcript tail is incomplete with no progress"
    );
    let row_after_stall = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime row");
    assert_eq!(
        row_after_stall.antigravity_session_id.as_deref(),
        Some(old_conv),
        "drain must not silently rotate past a stalled incomplete outgoing root tail"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn drain_after_teardown_fails_on_unreadable_pinned_transcript_without_rotation() {
    use nexus_harness_antigravity::native::forwarder::drain_after_teardown_in_brain_root;

    let root = temp_dir("drain-unreadable-pinned-transcript");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_agy_drain_pinned_err".into());
    let state_dir = root.join("state");
    let brain_root = root.join("brain");
    let paths = AntigravityNativeBridgePaths::new(&state_dir, &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    let conv = "33333333-3333-3333-3333-333333333333";
    let pinned_transcript = brain_root
        .join(conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    // Place a directory at the pinned transcript path with no rotation in hooks.jsonl.
    std::fs::create_dir_all(&pinned_transcript).unwrap();

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: Some(conv.to_string()),
            launch_cwd: root.join("cwd"),
            transcript_path: Some(pinned_transcript.clone()),
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    // Write an unread hook for the same pinned root (no rotation and no transcriptPath override,
    // exercising the stored pinned-path check before hook checkpoint).
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "PreInvocation",
                "at": 2000,
                "payload": {
                    "conversationId": conv,
                    "rootConversationId": conv,
                    "invocationNum": 0,
                    "lastUserInput": "pinned unreadable transcript"
                }
            })
        ),
    )
    .unwrap();

    let result = drain_after_teardown_in_brain_root(
        store.clone(),
        session.clone(),
        &state_dir,
        Arc::new(CaptureSink::default()),
        Some(&brain_root),
    )
    .await;
    assert!(
        result.is_err(),
        "strict drain must fail before checkpoint when pinned transcript path is invalid/unreadable without rotation"
    );

    let row = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime row");
    assert_eq!(
        row.hook_cursor, 0,
        "failed strict drain must not checkpoint hooks past an unreadable pinned transcript"
    );

    let _ = std::fs::remove_dir_all(&root);
}

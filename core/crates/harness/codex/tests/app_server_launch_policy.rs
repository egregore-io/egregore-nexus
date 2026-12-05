#![cfg(unix)]

//! T-473 (paul HOLD 3e9c8d1, R1): the policy a headed Codex launch resolves must reach the
//! app-server thread the bridge itself starts or resumes, read from the Codex home the bridge
//! actually uses. Driven through `CodexBridge::launch_with_options` against the hermetic fake
//! app-server, asserting the native `thread/start` / `thread/resume` request it received.
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_launch_policy`

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_harness_codex::{BridgeLaunchOptions, CodexBridge, CodexPolicy, SupervisorOpts};
use serde_json::Value;

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

struct NullSink;

#[async_trait]
impl EventSink for NullSink {
    async fn emit(&self, _e: WsEvent) {}
}

fn tempdir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-t473-policy-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(dir.join("codex-home")).expect("create tempdir");
    dir
}

fn write_rollout(dir: &Path, thread_id: &str) {
    let rollout_dir = dir
        .join("codex-home")
        .join("sessions")
        .join("2026")
        .join("11");
    std::fs::create_dir_all(&rollout_dir).expect("create rollout dir");
    let first = serde_json::json!({ "type": "session_meta", "payload": { "id": thread_id } });
    std::fs::write(rollout_dir.join("rollout-t473.jsonl"), format!("{first}\n"))
        .expect("write rollout");
}

/// A stricter selected profile against a deliberately weaker top-level default.
const PROFILED_CONFIG: &str = "approval_policy = \"never\"\nsandbox_mode = \"danger-full-access\"\n\n[profiles.careful]\napproval_policy = \"untrusted\"\nsandbox_mode = \"read-only\"\n";

async fn launch(
    dir: &Path,
    config: Option<&str>,
    launch_args: &[&str],
    known_thread: Option<&str>,
) -> (CodexBridge, SessionId, Vec<Value>) {
    if let Some(config) = config {
        std::fs::write(dir.join("codex-home").join("config.toml"), config).unwrap();
    }
    let log = dir.join("requests.jsonl");
    let bridge = CodexBridge::new();
    let session = SessionId("s_t473_policy".into());
    bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.into(),
                session_dir: dir.to_path_buf(),
                codex_home: Some(dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![(
                    "FAKE_CODEX_REQUEST_LOG".into(),
                    log.to_string_lossy().into_owned(),
                )],
                proxy_openai_base_url: None,
            },
            Arc::new(NullSink),
            BridgeLaunchOptions {
                known_thread_id: known_thread.map(str::to_string),
                create_thread_if_missing: known_thread.is_none(),
                launch_args: launch_args.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            },
        )
        .await
        .expect("launch");
    let requests = std::fs::read_to_string(&log)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    (bridge, session, requests)
}

fn params_of<'a>(requests: &'a [Value], method: &str) -> &'a Value {
    &requests
        .iter()
        .find(|r| r["method"] == method)
        .unwrap_or_else(|| panic!("no {method} request in {requests:?}"))["params"]
}

#[tokio::test]
async fn selected_profile_reaches_the_precreated_thread_over_a_weaker_default() {
    let dir = tempdir("profile");
    let (bridge, session, requests) =
        launch(&dir, Some(PROFILED_CONFIG), &["--profile", "careful"], None).await;
    let start = params_of(&requests, "thread/start").clone();
    let policy = bridge.launch_policy(&session);
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(start["approvalPolicy"], "untrusted", "{start}");
    assert_eq!(start["sandbox"], "read-only", "{start}");
    assert_eq!(
        policy,
        Some(CodexPolicy::UserOwned {
            approval: Some("untrusted"),
            sandbox: Some("read-only"),
            granular: None,
        })
    );
}

#[tokio::test]
async fn unconfigured_launch_keeps_the_never_ask_thread() {
    let dir = tempdir("auto");
    let (bridge, session, requests) = launch(&dir, None, &[], None).await;
    let start = params_of(&requests, "thread/start").clone();
    let policy = bridge.launch_policy(&session);
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(start["approvalPolicy"], "never", "{start}");
    assert_eq!(start["sandbox"], "danger-full-access", "{start}");
    assert_eq!(policy, Some(CodexPolicy::Autonomous));
}

#[tokio::test]
async fn resume_reads_policy_from_the_resumed_codex_home() {
    let dir = tempdir("resume");
    let thread = "00000000-0000-4000-8000-000000000473";
    write_rollout(&dir, thread);
    let config = "profile = \"careful\"\n\n[profiles.careful]\napproval_policy = \"on-request\"\nsandbox_mode = \"workspace-write\"\n";
    let (bridge, session, requests) = launch(&dir, Some(config), &[], Some(thread)).await;
    let resume = params_of(&requests, "thread/resume").clone();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(resume["threadId"], thread);
    assert_eq!(resume["approvalPolicy"], "on-request", "{resume}");
    assert_eq!(resume["sandbox"], "workspace-write", "{resume}");
}

/// paul (d6e4608) residual R1: the exact selected granular policy reaches the native thread.
#[tokio::test]
async fn selected_granular_profile_reaches_the_thread_exactly() {
    let dir = tempdir("granular");
    let config = "approval_policy = \"never\"\n\n[profiles.g]\napproval_policy = { granular = { sandbox_approval = false, rules = false, mcp_elicitations = false, request_permissions = false } }\n";
    let (bridge, session, requests) = launch(&dir, Some(config), &["--profile", "g"], None).await;
    let start = params_of(&requests, "thread/start").clone();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        start["approvalPolicy"],
        serde_json::json!({ "granular": {
            "mcp_elicitations": false, "rules": false, "sandbox_approval": false,
            "request_permissions": false, "skill_approval": false
        }}),
        "{start}"
    );
    assert!(start.get("sandbox").is_none(), "{start}");
}

#[tokio::test]
async fn selected_granular_profile_reaches_the_resumed_thread_exactly() {
    let dir = tempdir("granular-resume");
    let thread = "00000000-0000-4000-8000-000000000474";
    write_rollout(&dir, thread);
    let config = "approval_policy = \"never\"\nprofile = \"g\"\n\n[profiles.g]\napproval_policy = { granular = { sandbox_approval = true, rules = false, mcp_elicitations = true } }\n";
    let (bridge, session, requests) = launch(&dir, Some(config), &[], Some(thread)).await;
    let resume = params_of(&requests, "thread/resume").clone();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        resume["approvalPolicy"],
        serde_json::json!({ "granular": {
            "mcp_elicitations": true, "rules": false, "sandbox_approval": true,
            "request_permissions": false, "skill_approval": false
        }}),
        "{resume}"
    );
}

/// paul (d6e4608) R1: an unsupported selected policy refuses the launch before any thread request.
#[tokio::test]
async fn unsupported_selected_policy_refuses_the_launch_before_any_thread() {
    let dir = tempdir("unsupported");
    let config = "[profiles.g]\napproval_policy = \"on-failure\"\n";
    std::fs::write(dir.join("codex-home").join("config.toml"), config).unwrap();
    let log = dir.join("requests.jsonl");
    let bridge = CodexBridge::new();
    let session = SessionId("s_t473_unsupported".into());
    let result = bridge
        .launch_with_options(
            session.clone(),
            SupervisorOpts {
                codex_exe: FAKE_BIN.into(),
                session_dir: dir.to_path_buf(),
                codex_home: Some(dir.join("codex-home")),
                model: None,
                bus_mcp: None,
                mcp_hub: None,
                cwd: None,
                env: vec![(
                    "FAKE_CODEX_REQUEST_LOG".into(),
                    log.to_string_lossy().into_owned(),
                )],
                proxy_openai_base_url: None,
            },
            Arc::new(NullSink),
            BridgeLaunchOptions {
                create_thread_if_missing: true,
                launch_args: vec!["--profile".into(), "g".into()],
                ..Default::default()
            },
        )
        .await;
    let requests = std::fs::read_to_string(&log).unwrap_or_default();
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(&dir);
    let err = result.expect_err("unsupported policy must refuse the launch");
    assert!(
        err.to_string().contains("refusing headed Codex launch"),
        "{err}"
    );
    assert!(
        !requests.contains("thread/start") && !requests.contains("thread/resume"),
        "no thread request may be sent: {requests}"
    );
}

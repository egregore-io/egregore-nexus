//! End-to-end daemon integration tests for T-1918:
//! - Headed `agy` `PreToolUse` hook (`hook.sh PreToolUse`) -> `hook-decisions.sock` ->
//!   `HookDecisionBroker` -> structured `{"decision": "auto_approve"}` / `{"decision": "deny"}` /
//!   empty-stdout TUI fallback.
//! - Auto-approve ON vs `ApprovalMode::Ask` Lens approval/denial vs explicit `settings.json`
//!   `permissions.deny` precedence vs `--mode plan` non-bypass vs oversized `write_file` compaction.
//! - `ScreenApprovalTracker` generic `"⚑ N needs you"` Lens card: never auto-approved, zero PTY
//!   writes on Lens acknowledgement, clean auto-dismiss when status bar clears.

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, DecisionReplyPayload, DecisionReplyResult, HeadedScreenSurface,
    HookDecisionBroker, ScreenApprovalTracker,
};
use nexus_contracts::{ApprovalMode, SessionId};
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_antigravity::native::bridge::{
    write_bridge_identity_with_metadata, write_launch_bridge_with_user_settings,
    AntigravityNativeBridgePaths,
};
use serde_json::{json, Value};

struct HoldingSurface {
    screen: Mutex<String>,
    writes: Mutex<Vec<Vec<u8>>>,
}

impl HoldingSurface {
    fn new(initial: &str) -> Arc<Self> {
        Arc::new(Self {
            screen: Mutex::new(initial.to_string()),
            writes: Mutex::new(Vec::new()),
        })
    }

    fn set_screen(&self, text: &str) {
        *self.screen.lock().unwrap() = text.to_string();
    }

    fn writes(&self) -> Vec<Vec<u8>> {
        self.writes.lock().unwrap().clone()
    }
}

impl HeadedScreenSurface for HoldingSurface {
    fn screen_contents(&self) -> String {
        self.screen.lock().unwrap().clone()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

fn run_hook_pretool(
    hook_script: &std::path::Path,
    name: &str,
    session_id: &str,
    agent_id: &str,
    endpoint_path: Option<&std::path::Path>,
    payload: &Value,
) -> std::process::Output {
    let mut cmd = Command::new(hook_script);
    cmd.arg("PreToolUse")
        .env("NEXUS_NAME", name)
        .env("NEXUS_SESSION_ID", session_id)
        .env("NEXUS_AGENT_ID", agent_id)
        .env_remove("NEXUS_STATE_DIR")
        .env_remove("NEXUS_HOME")
        .env_remove("NEXUS_AGY_EXECUTION_MODE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(ep) = endpoint_path {
        cmd.env("NEXUS_HOOK_DECISIONS_ENDPOINT", ep);
    } else {
        cmd.env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT");
    }
    let mut child = cmd.spawn().expect("spawn agy hook.sh");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .unwrap();
    child.wait_with_output().expect("wait agy hook.sh")
}

#[tokio::test]
async fn pretool_hook_auto_approves_lens_decides_respects_deny_plan_and_compacts_large_writes() {
    let state_dir = tempfile::Builder::new()
        .prefix("t19-")
        .tempdir_in("/tmp")
        .unwrap();
    let cwd = state_dir.path().join("workspace");
    std::fs::create_dir_all(&cwd).unwrap();

    let session = SessionId("s_t1918_e2e".into());
    let agent_id = "a_t1918_e2e";
    let name = "rover";
    let paths = AntigravityNativeBridgePaths::new(state_dir.path(), &session);

    // User settings explicitly deny `command(rm -rf)` so we verify deny precedence even when
    // `autoApprovePermissions` is ON.
    let user_settings = state_dir.path().join("user_settings.json");
    std::fs::write(
        &user_settings,
        serde_json::to_vec_pretty(&json!({
            "permissions": {
                "deny": ["command(rm -rf)"]
            }
        }))
        .unwrap(),
    )
    .unwrap();

    write_launch_bridge_with_user_settings(
        &paths,
        &cwd,
        &[],
        Some(&user_settings),
        name,
        Some(&session),
        "default",
        "/usr/local/bin/nexus",
        "ck_t1918",
        "agy",
    )
    .unwrap();
    write_bridge_identity_with_metadata(&paths, name, &session, Some(agent_id), Some("auto"))
        .unwrap();

    let broker = HookDecisionBroker::open(state_dir.path()).unwrap();
    let approval_mode = Arc::new(Mutex::new(ApprovalMode::Auto));
    let auto_approve = Arc::new(Mutex::new(true));
    {
        let mode_ref = approval_mode.clone();
        broker.attach_agent_approval_mode_lookup(Arc::new(move |_| Some(*mode_ref.lock().unwrap())));
        let aa_ref = auto_approve.clone();
        broker.attach_agent_auto_approve_lookup(Arc::new(move |_| Some(*aa_ref.lock().unwrap())));
    }

    let server_handle =
        spawn_hook_decision_server(broker.clone(), state_dir.path()).expect("spawn hook server");
    let ep_file = state_dir
        .path()
        .join("hook-decisions")
        .join("endpoint.json");
    assert!(ep_file.exists());

    // 1. autoApprovePermissions ON -> run_command returns {"decision":"auto_approve"} immediately.
    let cmd_payload = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_auto_1",
            "name": "run_command",
            "args": { "CommandLine": "python3 -c 'print(1)'" }
        }
    });
    let script_clone = paths.hook_script_path.clone();
    let ep_clone = ep_file.clone();
    let p_clone = cmd_payload.clone();
    let sid_clone = session.0.clone();
    let out = tokio::task::spawn_blocking(move || {
        run_hook_pretool(&script_clone, name, &sid_clone, agent_id, Some(&ep_clone), &p_clone)
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).expect("auto_approve JSON stdout");
    assert_eq!(parsed, json!({ "decision": "auto_approve" }));
    assert!(
        paths.hook_log_path.exists(),
        "PreToolUse must still append to hooks.jsonl"
    );

    // 2. Oversized write_file (> 64 KiB Content) still compacts args and returns auto_approve.
    let big_content = "x".repeat(120_000);
    let big_write = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_big_write",
            "name": "write_file",
            "args": { "Path": cwd.join("big.txt"), "Content": big_content }
        }
    });
    let script_clone = paths.hook_script_path.clone();
    let ep_clone = ep_file.clone();
    let sid_clone = session.0.clone();
    let out_big = tokio::task::spawn_blocking(move || {
        run_hook_pretool(&script_clone, name, &sid_clone, agent_id, Some(&ep_clone), &big_write)
    })
    .await
    .unwrap();
    assert!(out_big.status.success());
    let parsed_big: Value =
        serde_json::from_slice(&out_big.stdout).expect("compacted write_file JSON stdout");
    assert_eq!(parsed_big, json!({ "decision": "auto_approve" }));

    // 3. Explicit `permissions.deny` (`command(rm -rf)`) overrides autoApprovePermissions -> opens
    //    Lens card instead of auto-approving; operator Deny returns {"decision":"deny",...}.
    let denied_payload = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_deny_1",
            "name": "run_command",
            "args": { "CommandLine": "rm -rf /tmp/nonexistent-t1918" }
        }
    });
    let script_clone = paths.hook_script_path.clone();
    let ep_clone = ep_file.clone();
    let sid_clone = session.0.clone();
    let hook_task = tokio::task::spawn_blocking(move || {
        run_hook_pretool(
            &script_clone,
            name,
            &sid_clone,
            agent_id,
            Some(&ep_clone),
            &denied_payload,
        )
    });
    let req_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let open = broker.open_pending_for_session(&session.0);
            if let Some(first) = open.first() {
                break first.request_id.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "explicitly denied command must open a Lens card instead of auto-approving"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };
    let reply = broker
        .respond_from_lens(
            &session.0,
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: session.0.clone(),
                outcome: json!({
                    "outcome": "selected",
                    "optionId": "reject_once",
                }),
            },
        )
        .await;
    assert!(
        matches!(reply, DecisionReplyResult::Settled(_)),
        "expected Settled reply, got {reply:?}"
    );
    let deny_out = hook_task.await.unwrap();
    assert!(deny_out.status.success());
    let deny_json: Value = serde_json::from_slice(&deny_out.stdout).expect("deny JSON stdout");
    assert_eq!(deny_json["decision"], json!("deny"));

    // 4. ApprovalMode::Ask -> opens Lens card; operator Approve returns {"decision":"auto_approve"}.
    *approval_mode.lock().unwrap() = ApprovalMode::Ask;
    *auto_approve.lock().unwrap() = false;
    let script_clone = paths.hook_script_path.clone();
    let ep_clone = ep_file.clone();
    let p_clone = cmd_payload.clone();
    let sid_clone = session.0.clone();
    let ask_task = tokio::task::spawn_blocking(move || {
        run_hook_pretool(&script_clone, name, &sid_clone, agent_id, Some(&ep_clone), &p_clone)
    });
    let ask_req_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let open = broker.open_pending_for_session(&session.0);
            if let Some(first) = open.first() {
                assert_eq!(
                    first.params["toolCall"]["rawInput"]["CommandLine"],
                    json!("python3 -c 'print(1)'")
                );
                break first.request_id.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "ApprovalMode::Ask must open a structured Lens card"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };
    let approve_reply = broker
        .respond_from_lens(
            &session.0,
            &ask_req_id,
            DecisionReplyPayload::Permission {
                runtime_id: session.0.clone(),
                outcome: json!({
                    "outcome": "selected",
                    "optionId": "allow_once",
                }),
            },
        )
        .await;
    assert!(
        matches!(approve_reply, DecisionReplyResult::Settled(_)),
        "expected Settled reply, got {approve_reply:?}"
    );
    let ask_out = ask_task.await.unwrap();
    assert!(ask_out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&ask_out.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );

    // 5. `--mode plan` (`NEXUS_BRIDGE_EXECUTION_MODE=plan`): must emit EMPTY stdout (never bypass).
    *approval_mode.lock().unwrap() = ApprovalMode::Auto;
    *auto_approve.lock().unwrap() = true;
    write_bridge_identity_with_metadata(&paths, name, &session, Some(agent_id), Some("plan"))
        .unwrap();
    let script_clone = paths.hook_script_path.clone();
    let ep_clone = ep_file.clone();
    let p_clone = cmd_payload.clone();
    let sid_clone = session.0.clone();
    let plan_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool(&script_clone, name, &sid_clone, agent_id, Some(&ep_clone), &p_clone)
    })
    .await
    .unwrap();
    assert!(plan_out.status.success());
    assert!(
        plan_out.stdout.is_empty(),
        "plan mode must emit empty stdout, got: {:?}",
        String::from_utf8_lossy(&plan_out.stdout)
    );

    // 6. Broker down / missing endpoint -> empty stdout (exit 0) for native TUI fallback.
    server_handle.shutdown().await;
    let _ = std::fs::remove_file(&ep_file);
    write_bridge_identity_with_metadata(&paths, name, &session, Some(agent_id), Some("auto"))
        .unwrap();
    let script_clone = paths.hook_script_path.clone();
    let sid_clone = session.0.clone();
    let fallback_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool(&script_clone, name, &sid_clone, agent_id, None, &cmd_payload)
    })
    .await
    .unwrap();
    assert!(fallback_out.status.success());
    assert!(fallback_out.stdout.is_empty());
}

#[tokio::test]
async fn generic_needs_you_screen_opens_card_never_auto_approves_and_writes_zero_pty_bytes() {
    let state_dir = tempfile::Builder::new()
        .prefix("t19-")
        .tempdir_in("/tmp")
        .unwrap();
    let broker = HookDecisionBroker::open(state_dir.path()).unwrap();
    // Even with autoApprovePermissions ON + SkipAll, GenericNeedsYou MUST NEVER auto-approve!
    broker.attach_agent_approval_mode_lookup(Arc::new(|_| Some(ApprovalMode::SkipAll)));
    broker.attach_agent_auto_approve_lookup(Arc::new(|_| Some(true)));

    let needs_you_screen = concat!(
        "  Unrecognized interactive dialog\n",
        "────────────────────────────────────────────────\n",
        "auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n",
    );
    let cleared_screen = concat!(
        "  Done.\n",
        "────────────────────────────────────────────────\n",
        "auto · gemini-4-neon · high · alt+[ agents\n",
    );

    let surface = HoldingSurface::new(needs_you_screen);
    let mut tracker = ScreenApprovalTracker::new(
        broker.clone(),
        "a_needs_you".into(),
        "s_needs_you".into(),
        "s_needs_you".into(),
        surface.clone(),
        agy_screen_approval_detector(),
    );

    tracker.poll_once().await;
    let open = broker.open_pending_for_session("s_needs_you");
    assert_eq!(open.len(), 1, "GenericNeedsYou must open one Lens card");
    assert_eq!(
        open[0].params["toolCall"]["title"],
        json!("Agent needs you — open its terminal")
    );
    assert!(
        surface.writes().is_empty(),
        "GenericNeedsYou must never write PTY bytes automatically"
    );

    // Clicking "Open terminal / Dismiss" (`acknowledge`) settles cleanly with ZERO PTY writes.
    let reply = broker
        .respond_from_lens(
            "s_needs_you",
            &open[0].request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_needs_you".into(),
                outcome: json!({
                    "outcome": "selected",
                    "optionId": "acknowledge",
                }),
            },
        )
        .await;
    let DecisionReplyResult::Settled(body) = reply else {
        panic!("expected Settled reply for GenericNeedsYou acknowledge, got {reply:?}");
    };
    assert_eq!(body.state, "settled");
    assert!(
        surface.writes().is_empty(),
        "acknowledging GenericNeedsYou must write zero bytes to the PTY"
    );

    // Re-open on a fresh tracker, then clear `⚑ 1 needs you` from the terminal -> auto-dismisses.
    let mut tracker2 = ScreenApprovalTracker::new(
        broker.clone(),
        "a_needs_you_2".into(),
        "s_needs_you_2".into(),
        "s_needs_you_2".into(),
        surface.clone(),
        agy_screen_approval_detector(),
    );
    tracker2.poll_once().await;
    assert_eq!(broker.open_pending_for_session("s_needs_you_2").len(), 1);
    surface.set_screen(cleared_screen);
    tracker2.poll_once().await;
    assert!(broker.open_pending_for_session("s_needs_you_2").is_empty(),
        "clearing ⚑ 1 needs you must auto-dismiss the generic Lens card"
    );
}

fn run_hook_pretool_raw(
    hook_script: &std::path::Path,
    name: &str,
    session_id: &str,
    agent_id: &str,
    raw_stdin: &[u8],
) -> std::process::Output {
    let mut cmd = Command::new(hook_script);
    cmd.arg("PreToolUse")
        .env("NEXUS_NAME", name)
        .env("NEXUS_SESSION_ID", session_id)
        .env("NEXUS_AGENT_ID", agent_id)
        .env_remove("NEXUS_STATE_DIR")
        .env_remove("NEXUS_HOME")
        .env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
        .env_remove("NEXUS_AGY_EXECUTION_MODE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn agy hook.sh");
    child.stdin.take().unwrap().write_all(raw_stdin).unwrap();
    child.wait_with_output().expect("wait agy hook.sh")
}

#[tokio::test]
async fn pretool_hook_answers_2000_and_3000_char_commands_and_logs_failures_body_free() {
    let state_dir = tempfile::Builder::new()
        .prefix("t19l-")
        .tempdir_in("/tmp")
        .unwrap();
    let cwd = state_dir.path().join("workspace");
    std::fs::create_dir_all(&cwd).unwrap();

    let session = SessionId("s_long_pretool".into());
    let agent_id = "a_long_pretool";
    let name = "rover";
    let paths = AntigravityNativeBridgePaths::new(state_dir.path(), &session);

    write_launch_bridge_with_user_settings(
        &paths,
        &cwd,
        &[],
        None,
        name,
        Some(&session),
        "default",
        "/usr/local/bin/nexus",
        "ck_long",
        "agy",
    )
    .unwrap();
    write_bridge_identity_with_metadata(&paths, name, &session, Some(agent_id), Some("auto"))
        .unwrap();

    let broker = HookDecisionBroker::open(state_dir.path()).unwrap();
    let approval_mode = Arc::new(Mutex::new(ApprovalMode::Auto));
    let auto_approve = Arc::new(Mutex::new(true));
    {
        let mode_ref = approval_mode.clone();
        broker.attach_agent_approval_mode_lookup(Arc::new(move |_| Some(*mode_ref.lock().unwrap())));
        let aa_ref = auto_approve.clone();
        broker.attach_agent_auto_approve_lookup(Arc::new(move |_| Some(*aa_ref.lock().unwrap())));
    }

    let server_handle =
        spawn_hook_decision_server(broker.clone(), state_dir.path()).expect("spawn hook server");
    let ep_file = state_dir
        .path()
        .join("hook-decisions")
        .join("endpoint.json");
    let ep_json: Value = serde_json::from_slice(&std::fs::read(&ep_file).unwrap()).unwrap();
    let secret_token = ep_json["token"].as_str().unwrap().to_string();
    let err_log = paths.bridge_dir.join("pretool_hook_errors.log");

    // 1. 2000-character CommandLine answered via derived endpoint (no NEXUS_HOOK_DECISIONS_ENDPOINT).
    let secret_marker = "SECRET_CMD_MARKER_99";
    let cmd_2000 = format!(
        "python3 -c 'print(\"{}{}\")'",
        "x".repeat(2000 - "python3 -c 'print(\"\")'".len() - secret_marker.len()),
        secret_marker
    );
    assert_eq!(cmd_2000.len(), 2000);
    let payload_2000 = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_2000",
            "name": "run_command",
            "args": { "CommandLine": cmd_2000 }
        }
    });
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = payload_2000.to_string().into_bytes();
    let out_2000 = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    })
    .await
    .unwrap();
    assert!(out_2000.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out_2000.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );
    assert!(
        !err_log.exists(),
        "healthy hook path must not create pretool_hook_errors.log"
    );
    let audits = broker.read_audit_records().expect("read audit records");
    assert!(
        audits.iter().any(|a| {
            a.tool_call_id == "agy-pretool-call_2000"
                && a.answered_by == "policy:auto-approve"
                && a.state == nexus_harness_core::DecisionLifecycleState::WriteAuthorized
        }),
        "hook auto-approve must record WriteAuthorized (not ResponseWrittenLocally) in decision_audit.jsonl: {audits:?}"
    );

    // 1b. Routine safe in-workspace read_file and interactive ask_user_question bypasses stay quiet.
    let safe_read = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_safe_read",
            "name": "read_file",
            "args": { "Path": cwd.join("sample.txt") }
        }
    });
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = safe_read.to_string().into_bytes();
    let bypass_read_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    })
    .await
    .unwrap();
    assert!(bypass_read_out.status.success());
    assert!(bypass_read_out.stdout.is_empty());

    let interactive_bypass = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_ask_bypass",
            "name": "ask_user_question",
            "args": {}
        }
    });
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = interactive_bypass.to_string().into_bytes();
    let bypass_ask_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    })
    .await
    .unwrap();
    assert!(bypass_ask_out.status.success());
    assert!(bypass_ask_out.stdout.is_empty());
    assert!(
        !err_log.exists(),
        "routine translator bypasses must never write pretool_hook_errors.log"
    );

    // 1c. Raw client disconnect before reading reply must never claim ResponseWrittenLocally.
    #[cfg(unix)]
    {
        use tokio::io::AsyncWriteExt as _;
        let sock_path = ep_json["socketPath"].as_str().unwrap();
        let mut stream = tokio::net::UnixStream::connect(sock_path).await.unwrap();
        let frame = json!({
            "token": secret_token,
            "op": "hook_request",
            "harness": "agy",
            "event": "PreToolUse",
            "agentId": agent_id,
            "sessionId": session.0,
            "runtimeId": session.0,
            "payload": {
                "hookEventName": "PreToolUse",
                "cwd": cwd,
                "workspacePaths": [cwd],
                "toolCall": {
                    "id": "call_disconnect_audit",
                    "name": "run_command",
                    "args": { "CommandLine": "echo hi" }
                }
            }
        });
        let mut wire = serde_json::to_vec(&frame).unwrap();
        wire.push(b'\n');
        stream.write_all(&wire).await.unwrap();
        stream.flush().await.unwrap();
        drop(stream);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let audit = loop {
            let found = broker
                .read_audit_records()
                .expect("read audit records")
                .into_iter()
                .find(|a| a.tool_call_id == "agy-pretool-call_disconnect_audit");
            if let Some(rec) = found {
                break rec;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected audit record for disconnected auto-approved hook request"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        };
        assert_eq!(
            audit.state,
            nexus_harness_core::DecisionLifecycleState::WriteAuthorized,
            "disconnected client must never record ResponseWrittenLocally"
        );
    }

    // 2. 3000-character CommandLine in ApprovalMode::Ask reaches broker as a string (not _truncated).
    *approval_mode.lock().unwrap() = ApprovalMode::Ask;
    *auto_approve.lock().unwrap() = false;
    let cmd_3000 = format!(
        "python3 -c 'print(\"{}{}\")'",
        "y".repeat(3000 - "python3 -c 'print(\"\")'".len() - secret_marker.len()),
        secret_marker
    );
    assert_eq!(cmd_3000.len(), 3000);
    let payload_3000 = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_3000",
            "name": "run_command",
            "args": { "CommandLine": cmd_3000 }
        }
    });
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = payload_3000.to_string().into_bytes();
    let ask_task = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    });
    let req_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let open = broker.open_pending_for_session(&session.0);
            if let Some(first) = open.first() {
                let raw_cmd = first.params["toolCall"]["rawInput"]["CommandLine"]
                    .as_str()
                    .expect("3000-char CommandLine must not be dropped as truncated object");
                assert!(raw_cmd.starts_with("python3 -c 'print(\"yyy"));
                break first.request_id.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "3000-char PreToolUse must open a Lens card"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };
    let reply = broker
        .respond_from_lens(
            &session.0,
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: session.0.clone(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply, DecisionReplyResult::Settled(_)));
    let ask_out = ask_task.await.unwrap();
    assert!(ask_out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&ask_out.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );

    // 3. Invalid JSON payload logs body-free diagnostic without leaking raw bytes.
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let bad_payload = format!("{{bad {secret_marker}").into_bytes();
    let bad_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &bad_payload)
    })
    .await
    .unwrap();
    assert!(bad_out.status.success());
    assert!(bad_out.stdout.is_empty());

    // 4. Broker down with stale endpoint.json logs connection failure (no token leak).
    let ep_bytes = std::fs::read(&ep_file).unwrap();
    server_handle.shutdown().await;
    std::fs::write(&ep_file, &ep_bytes).unwrap();
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = payload_2000.to_string().into_bytes();
    let down_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    })
    .await
    .unwrap();
    assert!(down_out.status.success());
    assert!(down_out.stdout.is_empty());

    // 5. Missing endpoint.json logs missing_endpoint.
    let _ = std::fs::remove_file(&ep_file);
    let sc = paths.hook_script_path.clone();
    let sid = session.0.clone();
    let p_bytes = payload_2000.to_string().into_bytes();
    let miss_out = tokio::task::spawn_blocking(move || {
        run_hook_pretool_raw(&sc, name, &sid, agent_id, &p_bytes)
    })
    .await
    .unwrap();
    assert!(miss_out.status.success());
    assert!(miss_out.stdout.is_empty());

    let log_text = std::fs::read_to_string(&err_log).expect("pretool_hook_errors.log written");
    assert!(log_text.len() <= 64 * 1024);
    assert!(log_text.contains("\"stage\":\"payload_json\""), "log={log_text}");
    assert!(
        log_text.contains("connect:") || log_text.contains("ConnectionRefusedError") || log_text.contains("FileNotFoundError"),
        "log={log_text}"
    );
    assert!(log_text.contains("\"stage\":\"missing_endpoint\""), "log={log_text}");
    assert!(
        !log_text.contains(secret_marker),
        "error log must never leak command content: {log_text}"
    );
    assert!(
        !log_text.contains(&secret_token),
        "error log must never leak socket token: {log_text}"
    );
}

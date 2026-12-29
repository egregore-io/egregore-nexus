//! Integration tests for T-118 / T-341 Slice 2C r5:
//! Headed Claude Code synchronous request hooks (`PermissionRequest`, `AskUserQuestion`, and
//! `Elicitation`) -> record-first (`request_hooks.jsonl` + broker `hook_records.jsonl`) ->
//! durable pending store -> pinned Ezra/TH-163 standard ACP v1 wire contract
//! (`acp.requests.snapshot`, `acp.request`, `acp.request.settled`) -> exact Claude
//! `hookSpecificOutput` answer-back (including `AskUserQuestion` `updatedInput.answers`) ->
//! fail-closed empty-stdout timeout/disconnect/absent-socket fallback ->
//! TUI-first race dismissal (`409 already_settled`).

#![cfg(unix)]

use std::process::{Command, Stdio};
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, HookDecisionBroker, HookDecisionEndpoint,
};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::SessionId;
use nexus_harness_claude::native::bridge::{write_bridge_identity, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::hooks::{hook_command, request_hook_log_path};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t118-slice2c-r5-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

async fn subscribe_lens(
    endpoint: &HookDecisionEndpoint,
    session_id: Option<&str>,
) -> (
    BufReader<tokio::io::ReadHalf<UnixStream>>,
    tokio::io::WriteHalf<UnixStream>,
    Value,
) {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect hook decision socket");
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let req = json!({
        "token": endpoint.token,
        "op": "subscribe",
        "sessionId": session_id,
    });
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("snapshot timeout")
        .expect("read snapshot");
    let snapshot: Value = serde_json::from_str(&line).expect("parse snapshot JSON");
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    assert_eq!(snapshot["seq"], 0);
    (reader, write_half, snapshot)
}

async fn read_event(reader: &mut BufReader<tokio::io::ReadHalf<UnixStream>>) -> Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("event timeout")
        .expect("read event");
    serde_json::from_str(&line).expect("parse event JSON")
}

async fn send_socket_op(endpoint: &HookDecisionEndpoint, req: Value) -> Value {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect socket op");
    let (r_in, mut r_out) = tokio::io::split(stream);
    let mut r_reader = BufReader::new(r_in);
    r_out
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    r_out.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), r_reader.read_line(&mut line))
        .await
        .expect("socket op timeout")
        .expect("read socket op response");
    serde_json::from_str(&line).expect("parse socket op JSON")
}

fn spawn_hook_blocking(
    cmd_str: String,
    stdin_json: String,
    timeout_ms: Option<u64>,
) -> tokio::task::JoinHandle<std::process::Output> {
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new("sh");
        cmd.arg("-lc").arg(&cmd_str);
        cmd.env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
            .env_remove("NEXUS_STATE_DIR")
            .env_remove("NEXUS_HOME")
            .env_remove("NEXUS_HOOK_DECISION_TIMEOUT_MS");
        if let Some(ms) = timeout_ms {
            cmd.env("NEXUS_HOOK_DECISION_TIMEOUT_MS", ms.to_string());
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn Claude hook command");
        {
            use std::io::Write;
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(stdin_json.as_bytes())
                .unwrap();
        }
        child.wait_with_output().expect("wait Claude hook command")
    })
}

#[tokio::test]
async fn claude_permission_request_allow_once_records_first_and_returns_exact_hook_output() {
    let dir = temp_state_dir("perm-allow");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_allow".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_allow", &session_id).unwrap();

    let (mut lens_in, _lens_out, snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_allow")).await;
    assert_eq!(snap["items"].as_array().unwrap().len(), 0);

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = json!({
        "session_id": "claude-native-allow",
        "tool_name": "Bash",
        "tool_use_id": "toolu_allow_1",
        "tool_input": {
            "command": "echo SECRET_BASH_SENTINEL_118"
        }
    })
    .to_string();

    let hook_task = spawn_hook_blocking(cmd, stdin, Some(5_000));

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "session/request_permission");
    assert_eq!(open_ev["harness"], "claude");
    assert_eq!(open_ev["sessionId"], "s_claude_allow");
    assert_eq!(open_ev["runtimeId"], "s_claude_allow");
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/request_permission",
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap())
        .expect("Claude PermissionRequest must be valid standard ACP v1");

    // Record-first: BOTH bounded body-free request_hooks.jsonl AND broker hook_records.jsonl exist!
    let req_log = std::fs::read_to_string(request_hook_log_path(&paths.bridge_dir))
        .expect("request_hooks.jsonl exists");
    assert!(req_log.contains(r#""event":"PermissionRequest""#));
    assert!(!req_log.contains("SECRET_BASH_SENTINEL_118"));
    let broker_records = broker.read_hook_records().expect("broker hook records");
    assert_eq!(broker_records.len(), 1);
    assert!(!serde_json::to_string(&broker_records)
        .unwrap()
        .contains("SECRET_BASH_SENTINEL_118"));

    let resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_allow",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_claude_allow",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200);
    assert_eq!(resp["body"]["state"], "settled");
    assert_eq!(resp["body"]["resolvedBy"], "lens");
    assert_eq!(resp["body"]["selectedOptionId"], "allow_once");

    let output = hook_task.await.expect("join hook task");
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout_json: Value =
        serde_json::from_slice(&output.stdout).expect("parse hookSpecificOutput JSON");
    assert_eq!(
        stdout_json,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": { "behavior": "allow" }
            }
        })
    );

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");

    let audits = broker.read_audit_records().expect("read audits");
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        nexus_harness_core::DecisionLifecycleState::WriteAuthorized,
        "Claude hook waiter handoff must remain WriteAuthorized (distinct from native flush)"
    );
    assert!(!serde_json::to_string(&audits)
        .unwrap()
        .contains("SECRET_BASH_SENTINEL_118"));

    let pending_disk =
        std::fs::read_to_string(dir.path().join("hook-decisions/pending_decisions.jsonl")).unwrap();
    assert!(
        !pending_disk.contains("SECRET_BASH_SENTINEL_118"),
        "settled Claude PermissionRequest params must be retired from pending journal"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_permission_request_reject_once_returns_exact_deny_json() {
    let dir = temp_state_dir("perm-deny");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_deny".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_deny", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_deny")).await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = json!({
        "session_id": "claude-native-deny",
        "tool_name": "Edit",
        "tool_use_id": "toolu_deny_1",
        "tool_input": { "file_path": "/etc/hosts" }
    })
    .to_string();

    let hook_task = spawn_hook_blocking(cmd, stdin, Some(5_000));
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_deny",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_claude_deny",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "reject_once" }
            }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200);

    let output = hook_task.await.expect("join hook task");
    assert!(output.status.success());
    let stdout_json: Value = serde_json::from_slice(&output.stdout).expect("parse deny JSON");
    assert_eq!(
        stdout_json,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": {
                    "behavior": "deny",
                    "message": "Denied in Lens"
                }
            }
        })
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_ask_user_question_end_to_end_accept_decline_and_timeout() {
    let dir = temp_state_dir("ask-user");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_ask".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_ask", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_ask")).await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let ask_stdin = json!({
        "session_id": "claude-native-ask",
        "tool_name": "AskUserQuestion",
        "tool_input": {
            "title": "Deploy target",
            "questions": [
                {
                    "question": "Which region? (SECRET_ASK_SENTINEL)",
                    "header": "Region",
                    "multiSelect": false,
                    "options": [
                        { "label": "us-east-1", "description": "Primary US" },
                        { "label": "eu-west-1", "description": "Primary EU" }
                    ]
                },
                {
                    "question": "Enable checks?",
                    "header": "Checks",
                    "multiSelect": true,
                    "options": [
                        { "label": "Lint", "description": "Static lint" },
                        { "label": "Smoke", "description": "Smoke test" }
                    ]
                }
            ]
        }
    })
    .to_string();

    // 1. Accept with single choice + multi-select + free-text Other.
    let hook_task = spawn_hook_blocking(cmd.clone(), ask_stdin.clone(), Some(5_000));
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert_eq!(open_ev["harness"], "claude");
    assert_eq!(open_ev["params"]["mode"], "form");
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "elicitation/create",
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap())
        .expect("AskUserQuestion must emit valid standard ACP v1 elicitation/create");

    let accept_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_ask",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_claude_ask",
                "method": "elicitation/create",
                "action": "accept",
                "content": {
                    "question_0": "eu-west-1",
                    "question_1": ["Lint"],
                    "question_1_other": "Canary SECRET_ANSWER_BODY"
                }
            }
        }),
    )
    .await;
    assert_eq!(accept_resp["status"], 200);

    let output = hook_task.await.expect("join ask hook");
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout_json: Value = serde_json::from_slice(&output.stdout).expect("parse ask output");
    assert_eq!(
        stdout_json["hookSpecificOutput"]["hookEventName"],
        "PermissionRequest"
    );
    assert_eq!(
        stdout_json["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );
    let answers = &stdout_json["hookSpecificOutput"]["decision"]["updatedInput"]["answers"];
    assert_eq!(answers["Which region? (SECRET_ASK_SENTINEL)"], "eu-west-1");
    assert_eq!(answers["Enable checks?"], "Lint, Canary SECRET_ANSWER_BODY");
    let _settled = read_event(&mut lens_in).await;

    // Body-free invariant across request_hooks.jsonl, hook_records.jsonl, and decision_audit.jsonl.
    let req_log = std::fs::read_to_string(request_hook_log_path(&paths.bridge_dir)).unwrap();
    assert!(!req_log.contains("SECRET_ASK_SENTINEL"));
    assert!(!req_log.contains("SECRET_ANSWER_BODY"));
    let broker_records = serde_json::to_string(&broker.read_hook_records().unwrap()).unwrap();
    let broker_audits = serde_json::to_string(&broker.read_audit_records().unwrap()).unwrap();
    assert!(!broker_records.contains("SECRET_ASK_SENTINEL"));
    assert!(!broker_audits.contains("SECRET_ANSWER_BODY"));

    // 2. Decline -> returns PermissionRequest deny (never empty answers).
    let hook_task_2 = spawn_hook_blocking(cmd.clone(), ask_stdin.clone(), Some(5_000));
    let open_ev_2 = read_event(&mut lens_in).await;
    let request_id_2 = open_ev_2["requestId"].as_str().unwrap().to_string();
    let decline_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_ask",
            "requestId": request_id_2,
            "body": {
                "runtimeId": "s_claude_ask",
                "method": "elicitation/create",
                "action": "decline"
            }
        }),
    )
    .await;
    assert_eq!(decline_resp["status"], 200);
    let output_2 = hook_task_2.await.expect("join ask decline");
    assert!(output_2.status.success());
    let stdout_2: Value = serde_json::from_slice(&output_2.stdout).unwrap();
    assert_eq!(
        stdout_2,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": {
                    "behavior": "deny",
                    "message": "Cancelled in Lens"
                }
            }
        })
    );
    let _settled_2 = read_event(&mut lens_in).await;

    // 3. Timeout -> empty stdout and broker retires expired request.
    let hook_task_3 = spawn_hook_blocking(cmd, ask_stdin, Some(200));
    let open_ev_3 = read_event(&mut lens_in).await;
    let request_id_3 = open_ev_3["requestId"].as_str().unwrap().to_string();
    let output_3 = hook_task_3.await.expect("join ask timeout");
    assert!(output_3.status.success());
    assert!(output_3.stdout.is_empty());
    let settled_3 = read_event(&mut lens_in).await;
    assert_eq!(settled_3["requestId"], request_id_3);
    assert!(
        settled_3["state"] == "expired" || settled_3["state"] == "dismissed",
        "timed-out hook must retire broker ownership; got {settled_3}"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_permission_request_timeout_exits_zero_with_empty_stdout_never_allows() {
    let dir = temp_state_dir("perm-timeout");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_timeout".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_timeout", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_timeout")).await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = json!({
        "session_id": "claude-native-timeout",
        "tool_name": "Bash",
        "tool_use_id": "toolu_to_1",
        "tool_input": { "command": "rm -rf /tmp/fake" }
    })
    .to_string();

    let hook_task = spawn_hook_blocking(cmd, stdin, Some(250));
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let output = hook_task.await.expect("join hook task");
    assert!(
        output.status.success(),
        "timeout must exit 0 for terminal fallback; stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "timeout MUST produce empty stdout (NEVER allow on timeout!); got={:?}",
        String::from_utf8_lossy(&output.stdout)
    );

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert!(
        settled_ev["state"] == "expired" || settled_ev["state"] == "dismissed",
        "timed-out request must settle cleanly; got {settled_ev}"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_elicitation_form_accept_and_url_cancel_roundtrip() {
    let dir = temp_state_dir("elicitation");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_elicit".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_elicit", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_elicit")).await;

    // 1. Form-mode Elicitation -> Lens accepts with form content.
    let cmd = hook_command(&paths.bridge_dir, "Elicitation");
    let form_stdin = json!({
        "session_id": "claude-native-elicit",
        "mcp_server_name": "deploy-mcp",
        "mode": "form",
        "message": "Pick deployment region",
        "requested_schema": {
            "type": "object",
            "properties": {
                "region": { "type": "string" },
                "apiKey": { "type": "string" }
            },
            "required": ["region"]
        }
    })
    .to_string();

    let form_task = spawn_hook_blocking(cmd.clone(), form_stdin, Some(5_000));
    let open_form = read_event(&mut lens_in).await;
    assert_eq!(open_form["t"], "acp.request");
    assert_eq!(open_form["method"], "elicitation/create");
    assert_eq!(open_form["harness"], "claude");
    let form_req_id = open_form["requestId"].as_str().unwrap().to_string();

    let acp_form = json!({
        "jsonrpc": "2.0",
        "id": form_req_id,
        "method": "elicitation/create",
        "params": open_form["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_form).unwrap())
        .expect("form elicitation must be valid standard ACP v1");

    let accept_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_elicit",
            "requestId": form_req_id,
            "body": {
                "runtimeId": "s_claude_elicit",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "region": "us-east-1", "apiKey": "SECRET_FORM_ANSWER_77" }
            }
        }),
    )
    .await;
    assert_eq!(accept_resp["status"], 200);

    let form_out = form_task.await.expect("join form task");
    assert!(form_out.status.success());
    let form_stdout: Value = serde_json::from_slice(&form_out.stdout).expect("parse form output");
    assert_eq!(
        form_stdout,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "accept",
                "content": { "region": "us-east-1", "apiKey": "SECRET_FORM_ANSWER_77" }
            }
        })
    );
    let _settled_form = read_event(&mut lens_in).await;

    let audits = broker.read_audit_records().expect("read audits");
    assert_eq!(audits.len(), 1);
    assert!(!serde_json::to_string(&audits)
        .unwrap()
        .contains("SECRET_FORM_ANSWER_77"));

    // 2. URL-mode Elicitation -> Lens cancels.
    let url_stdin = json!({
        "session_id": "claude-native-elicit",
        "mcp_server_name": "oauth-mcp",
        "mode": "url",
        "message": "Authorize GitHub access",
        "url": "https://github.com/login/oauth/authorize",
        "elicitation_id": "elicit-gh-1"
    })
    .to_string();

    let url_task = spawn_hook_blocking(cmd, url_stdin, Some(5_000));
    let open_url = read_event(&mut lens_in).await;
    assert_eq!(open_url["t"], "acp.request");
    assert_eq!(open_url["method"], "elicitation/create");
    let url_req_id = open_url["requestId"].as_str().unwrap().to_string();

    let acp_url = json!({
        "jsonrpc": "2.0",
        "id": url_req_id,
        "method": "elicitation/create",
        "params": open_url["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_url).unwrap())
        .expect("url elicitation must be valid standard ACP v1");

    let cancel_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_elicit",
            "requestId": url_req_id,
            "body": {
                "runtimeId": "s_claude_elicit",
                "method": "elicitation/create",
                "action": "cancel"
            }
        }),
    )
    .await;
    assert_eq!(cancel_resp["status"], 200);

    let url_out = url_task.await.expect("join url task");
    assert!(url_out.status.success());
    let url_stdout: Value = serde_json::from_slice(&url_out.stdout).expect("parse cancel output");
    assert_eq!(
        url_stdout,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "cancel"
            }
        })
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_tui_first_dismissal_settles_once_and_rejects_late_lens_reply_with_409() {
    let dir = temp_state_dir("tui-race");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_race".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_race", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_race")).await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = json!({
        "session_id": "claude-native-race",
        "tool_name": "Write",
        "tool_use_id": "toolu_race_1",
        "tool_input": { "file_path": "README.md", "content": "SECRET_RACE_BODY" }
    })
    .to_string();

    let hook_task = spawn_hook_blocking(cmd, stdin, Some(5_000));
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // TUI wins the race (e.g. PostToolUse / Stop / dismiss_tui arrives).
    let dismissed = broker.dismiss_open_for_session("s_claude_race");
    assert_eq!(dismissed, 1);

    let output = hook_task.await.expect("join hook task");
    assert!(output.status.success());
    assert!(output.stdout.is_empty());

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "dismissed");
    assert_eq!(settled_ev["resolvedBy"], "tui");

    let late = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_race",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_claude_race",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(late["status"], 409);
    assert_eq!(late["body"]["error"], "already_settled");
    assert_eq!(late["body"]["state"], "dismissed");
    assert_eq!(late["body"]["resolvedBy"], "tui");

    let audits = broker.read_audit_records().expect("read audits");
    assert_eq!(audits.len(), 1);
    assert!(!serde_json::to_string(&audits)
        .unwrap()
        .contains("SECRET_RACE_BODY"));

    server.shutdown().await;
}

#[tokio::test]
async fn claude_untimed_hook_omits_deadline_survives_sweep_and_settles_on_late_reply() {
    let dir = temp_state_dir("untimed-late");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let session_id = SessionId("s_claude_untimed".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session_id);
    write_bridge_identity(&paths, "a_claude_untimed", &session_id).unwrap();

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_untimed")).await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = json!({
        "session_id": "claude-native-untimed",
        "tool_name": "Bash",
        "tool_use_id": "toolu_untimed_1",
        "tool_input": { "command": "echo untimed-ok" }
    })
    .to_string();

    // No NEXUS_HOOK_DECISION_TIMEOUT_MS -> untimed production default!
    let hook_task = spawn_hook_blocking(cmd, stdin, None);
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert!(open_ev["createdAtMs"].as_u64().is_some());
    assert!(
        open_ev.get("deadlineAtMs").is_none(),
        "untimed acp.request must omit deadlineAtMs: {open_ev}"
    );
    assert!(
        open_ev.get("deadlineMs").is_none(),
        "untimed acp.request must omit deadlineMs: {open_ev}"
    );
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Snapshot also omits deadlineAtMs / deadlineMs.
    let (_snap_in, _snap_out, snap2) =
        subscribe_lens(server.endpoint(), Some("s_claude_untimed")).await;
    let snap_item = &snap2["items"][0];
    assert_eq!(snap_item["requestId"], request_id);
    assert!(snap_item.get("deadlineAtMs").is_none());
    assert!(snap_item.get("deadlineMs").is_none());

    // Wait >120ms and sweep -> untimed request MUST stay open!
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(broker.sweep_expired(), 0);
    assert_eq!(broker.open_pending_for_session("s_claude_untimed").len(), 1);

    // Late Lens approve succeeds cleanly.
    let resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_claude_untimed",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_claude_untimed",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200);
    assert_eq!(resp["body"]["state"], "settled");

    let output = hook_task.await.expect("join untimed hook");
    assert!(output.status.success());
    let stdout_json: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        stdout_json["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn claude_untimed_hook_socket_disconnect_never_denies_and_dismisses_as_tui() {
    let dir = temp_state_dir("untimed-eof");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_claude_eof")).await;

    let stream = UnixStream::connect(&server.endpoint().socket_path)
        .await
        .expect("connect hook socket");
    let (r_in, mut w_out) = stream.into_split();
    let mut reader = BufReader::new(r_in);
    let hook_req = json!({
        "token": server.endpoint().token,
        "op": "hook_request",
        "harness": "claude",
        "event": "PermissionRequest",
        "agentId": "a_claude_eof",
        "sessionId": "s_claude_eof",
        "runtimeId": "s_claude_eof",
        "payload": {
            "session_id": "claude-native-eof",
            "tool_name": "Bash",
            "tool_input": { "command": "echo eof" }
        }
    });
    w_out
        .write_all(format!("{hook_req}\n").as_bytes())
        .await
        .unwrap();
    w_out.flush().await.unwrap();

    let open_ev = read_event(&mut lens_in).await;
    assert!(open_ev.get("deadlineMs").is_none());
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Simulate bridge disconnect / half-close EOF before answer -> server MUST emit zero deny
    // bytes and dismiss cleanly as terminal-authoritative (`dismissed` / `tui`).
    w_out.shutdown().await.unwrap();
    drop(w_out);
    let mut eof_buf = String::new();
    let n = tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut eof_buf))
        .await
        .expect("read eof")
        .expect("read ok");
    assert_eq!(n, 0, "server must not emit a deny JSON on disconnect");

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "dismissed");
    assert_eq!(settled_ev["resolvedBy"], "tui");

    server.shutdown().await;
}

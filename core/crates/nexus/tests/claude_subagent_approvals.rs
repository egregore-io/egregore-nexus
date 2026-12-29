//! T-476: a permission request raised inside a Claude Code subagent (Agent tool) reaches the
//! operator through the real request-hook script and broker with the subagent named, stays
//! answerable from Lens, and leaves main-agent requests unchanged.
//!
//! The hook input mirrors what Claude Code 2.1.328 sends for a subagent's PermissionRequest
//! (captured outside Nexus): the parent's `session_id` and `transcript_path`, plus `agent_id`
//! and `agent_type`, and no `tool_use_id`.
//!
//! Run: `cargo test -p egregore-nexus --test claude_subagent_approvals`

#![cfg(unix)]

use std::process::{Command, Stdio};
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, HookDecisionBroker, HookDecisionEndpoint,
};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::SessionId;
use nexus_harness_claude::native::bridge::{write_bridge_identity, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::hook_adapter::SUBAGENT_META_KEY;
use nexus_harness_claude::native::hooks::{hook_command, request_hook_log_path};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const SUB_ID: &str = "a5e1b57d6b24d300e";

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t476-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

type LensReader = BufReader<tokio::io::ReadHalf<UnixStream>>;

async fn subscribe_lens(
    endpoint: &HookDecisionEndpoint,
    session_id: &str,
) -> (LensReader, tokio::io::WriteHalf<UnixStream>) {
    let stream = UnixStream::connect(&endpoint.socket_path).await.unwrap();
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let req = json!({ "token": endpoint.token, "op": "subscribe", "sessionId": session_id });
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let snapshot = read_event(&mut reader).await;
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    (reader, write_half)
}

async fn read_event(reader: &mut LensReader) -> Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("event timeout")
        .expect("read event");
    serde_json::from_str(&line).expect("parse event JSON")
}

async fn send_socket_op(endpoint: &HookDecisionEndpoint, req: Value) -> Value {
    let stream = UnixStream::connect(&endpoint.socket_path).await.unwrap();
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
    serde_json::from_str(&line).unwrap()
}

fn spawn_hook(
    cmd_str: String,
    stdin_json: String,
) -> tokio::task::JoinHandle<std::process::Output> {
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new("sh");
        cmd.arg("-lc").arg(&cmd_str);
        cmd.env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
            .env_remove("NEXUS_STATE_DIR")
            .env_remove("NEXUS_HOME")
            .env("NEXUS_HOOK_DECISION_TIMEOUT_MS", "5000");
        // Hermetic identity: only the bridge identity file names the agent, never the caller's
        // own Nexus environment.
        for var in [
            "NEXUS_AGENT_ID",
            "NEXUS_SESSION_ID",
            "NEXUS_NAME",
            "NEXUS_AGENT",
            "NEXUS_CLIENT_KEY",
            "NEXUS_PROJECT",
        ] {
            cmd.env_remove(var);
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
        child.wait_with_output().unwrap()
    })
}

fn subagent_bash_payload() -> Value {
    json!({
        "session_id": "9f3ca2a9-b51c-4160-a9e3-a14f6cf3262e",
        "transcript_path": "/claude/projects/p/9f3ca2a9-b51c-4160-a9e3-a14f6cf3262e.jsonl",
        "cwd": "/work",
        "permission_mode": "default",
        "agent_id": SUB_ID,
        "agent_type": "general-purpose",
        "hook_event_name": "PermissionRequest",
        "tool_name": "Bash",
        "tool_input": {
            "command": "touch /work/marker-sub SUBAGENT_BODY_SENTINEL",
            "description": "Create marker file"
        },
        "permission_suggestions": []
    })
}

fn assert_valid_acp(open_ev: &Value) {
    let rpc = json!({
        "jsonrpc": "2.0",
        "id": open_ev["requestId"],
        "method": open_ev["method"],
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &rpc.to_string()).expect("offer must be valid standard ACP v1");
}

async fn lens_respond(
    endpoint: &HookDecisionEndpoint,
    session: &str,
    request_id: &str,
    body: Value,
) -> Value {
    send_socket_op(
        endpoint,
        json!({
            "token": endpoint.token,
            "op": "respond",
            "sessionId": session,
            "requestId": request_id,
            "body": body,
        }),
    )
    .await
}

#[tokio::test]
async fn subagent_permission_request_names_the_subagent_and_is_answerable_from_lens() {
    let dir = temp_state_dir("perm");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let sid = SessionId("s_t476_parent".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &sid);
    write_bridge_identity(&paths, "a_t476_parent", &sid).unwrap();
    let (mut lens, _w) = subscribe_lens(server.endpoint(), "s_t476_parent").await;

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let hook = spawn_hook(cmd, subagent_bash_payload().to_string());

    let open_ev = read_event(&mut lens).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "session/request_permission");
    // Routed under the parent agent and runtime, so Lens shows it on the parent's lane.
    assert_eq!(open_ev["sessionId"], "s_t476_parent");
    assert_eq!(open_ev["runtimeId"], "s_t476_parent");
    assert_eq!(open_ev["agentId"], "a_t476_parent");
    assert_valid_acp(&open_ev);

    // The subagent is named: in the title the operator reads, and as structured metadata.
    let title = open_ev["params"]["toolCall"]["title"].as_str().unwrap();
    assert!(
        title.starts_with("general-purpose subagent a5e1b57d: Bash: touch"),
        "{title}"
    );
    let meta = &open_ev["params"]["_meta"][SUBAGENT_META_KEY];
    assert_eq!(meta["id"], SUB_ID, "{open_ev}");
    assert_eq!(meta["type"], "general-purpose");
    assert_eq!(meta["label"], "general-purpose subagent a5e1b57d");

    // Body-free records carry the subagent ids but never the command.
    let bridge_log = std::fs::read_to_string(request_hook_log_path(&paths.bridge_dir)).unwrap();
    assert!(bridge_log.contains(SUB_ID), "{bridge_log}");
    assert!(!bridge_log.contains("SUBAGENT_BODY_SENTINEL"));
    let records = serde_json::to_string(&broker.read_hook_records().unwrap()).unwrap();
    assert!(
        records.contains(r#""subagentId":"a5e1b57d6b24d300e""#),
        "{records}"
    );
    assert!(
        records.contains(r#""subagentType":"general-purpose""#),
        "{records}"
    );
    assert!(!records.contains("SUBAGENT_BODY_SENTINEL"));

    let request_id = open_ev["requestId"].as_str().unwrap();
    let resp = lens_respond(
        server.endpoint(),
        "s_t476_parent",
        request_id,
        json!({
            "runtimeId": "s_t476_parent",
            "method": "session/request_permission",
            "outcome": { "outcome": "selected", "optionId": "reject_once" }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200, "{resp}");
    assert_eq!(resp["body"]["resolvedBy"], "lens");

    let output = hook.await.unwrap();
    let stdout: Value = serde_json::from_slice(&output.stdout).expect("hook output JSON");
    assert_eq!(
        stdout["hookSpecificOutput"]["decision"]["behavior"], "deny",
        "{stdout}"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn subagent_question_names_the_subagent_on_the_form() {
    let dir = temp_state_dir("ask");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let sid = SessionId("s_t476_ask".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &sid);
    write_bridge_identity(&paths, "a_t476_ask", &sid).unwrap();
    let (mut lens, _w) = subscribe_lens(server.endpoint(), "s_t476_ask").await;

    let payload = json!({
        "session_id": "parent-native",
        "agent_id": SUB_ID,
        "agent_type": "Explore",
        "tool_name": "AskUserQuestion",
        "tool_input": {
            "questions": [{
                "question": "Which region?",
                "header": "Region",
                "multiSelect": false,
                "options": [
                    { "label": "us-east-1", "description": "US" },
                    { "label": "eu-west-1", "description": "EU" }
                ]
            }]
        }
    });
    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let hook = spawn_hook(cmd, payload.to_string());

    let open_ev = read_event(&mut lens).await;
    assert_eq!(open_ev["method"], "elicitation/create");
    assert_valid_acp(&open_ev);
    let message = open_ev["params"]["message"].as_str().unwrap();
    assert!(
        message.starts_with("Explore subagent a5e1b57d: "),
        "{message}"
    );
    assert_eq!(
        open_ev["params"]["_meta"][SUBAGENT_META_KEY]["type"],
        "Explore"
    );

    let request_id = open_ev["requestId"].as_str().unwrap();
    let resp = lens_respond(
        server.endpoint(),
        "s_t476_ask",
        request_id,
        json!({
            "runtimeId": "s_t476_ask",
            "method": "elicitation/create",
            "action": "accept",
            "content": { "question_0": "eu-west-1" }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200, "{resp}");
    let output = hook.await.unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("eu-west-1"), "{stdout}");
    server.shutdown().await;
}

#[tokio::test]
async fn main_agent_request_is_not_marked_as_a_subagent() {
    let dir = temp_state_dir("main");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let sid = SessionId("s_t476_main".into());
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &sid);
    write_bridge_identity(&paths, "a_t476_main", &sid).unwrap();
    let (mut lens, _w) = subscribe_lens(server.endpoint(), "s_t476_main").await;

    let mut payload = subagent_bash_payload();
    let obj = payload.as_object_mut().unwrap();
    obj.remove("agent_id");
    obj.remove("agent_type");
    obj.insert("tool_use_id".into(), json!("toolu_main_1"));
    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let hook = spawn_hook(cmd, payload.to_string());

    let open_ev = read_event(&mut lens).await;
    let title = open_ev["params"]["toolCall"]["title"].as_str().unwrap();
    assert!(title.starts_with("Bash: touch"), "{title}");
    assert!(open_ev["params"].get("_meta").is_none(), "{open_ev}");
    let records = serde_json::to_string(&broker.read_hook_records().unwrap()).unwrap();
    assert!(!records.contains("subagentId"));

    let request_id = open_ev["requestId"].as_str().unwrap();
    let _ = lens_respond(
        server.endpoint(),
        "s_t476_main",
        request_id,
        json!({
            "runtimeId": "s_t476_main",
            "method": "session/request_permission",
            "outcome": { "outcome": "selected", "optionId": "allow_once" }
        }),
    )
    .await;
    let _ = hook.await;
    server.shutdown().await;
}

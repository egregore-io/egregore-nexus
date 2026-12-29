//! T-529 real-harness isolated-stack E2E tests (ignored by default; run with `--ignored`).
//!
//! Never touches `~/.nexus` or port 4100: uses in-memory Nexus `Store`, temporary working
//! directories, and dedicated temp Unix sockets for real `claude` and `codex app-server`.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routing_turn_exec::RoutingTurnExec;
use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::history_ops::SESSION_FORK;
use nexus_contracts::{Caller, Request, RequestId, SessionId, Tier};
use nexus_harness_claude::native::fork::find_claude_session_jsonl;
use nexus_harness_codex::app_server::CodexAppServerClient;
use nexus_harness_codex::CodexAppServerTransport;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};
use uuid::Uuid;

struct DummyAcp;

#[async_trait::async_trait]
impl nexus_contracts::AgentTurnExecutionPort for DummyAcp {
    async fn inject_turn(
        &self,
        _: &SessionId,
        _: &nexus_contracts::NexusBatch,
    ) -> nexus_contracts::PortResult<()> {
        unreachable!()
    }
    async fn launch(
        &self,
        _: nexus_contracts::SpawnRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::SpawnResponse> {
        unreachable!()
    }
    async fn remove(
        &self,
        _: nexus_contracts::RemoveRequest,
    ) -> nexus_contracts::PortResult<nexus_contracts::RemoveResponse> {
        unreachable!()
    }
}

fn rpc(method: &str, params: Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

async fn make_state(
    agent_id: &str,
    session_id: &str,
    harness: &str,
    transport: &str,
    cwd: &str,
    native_session_id: &str,
    port: Arc<dyn nexus_contracts::AgentTurnExecutionPort>,
) -> (AppState, Arc<Store>, Caller) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &Config::default());
    state.agent = port;
    state.wait_for_runtime_identity_ready().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "t529-e2e".into(),
            name: Some(format!("e2e-{harness}")),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(format!("e2e-{harness}")),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some(native_session_id.into()),
            client_key: Some(format!("ck-{session_id}")),
            cwd: Some(cwd.into()),
            project: "t529-e2e".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some(cwd.into()),
            transport: Some(transport.into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let caller = Caller {
        agent_id: None,
        session: SessionId("operator".into()),
        name: "operator".into(),
        project: "t529-e2e".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    (state, store, caller)
}

fn claude_projects_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("CLAUDE_CONFIG_DIR") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("projects");
        }
    }
    PathBuf::from(std::env::var("HOME").expect("HOME set"))
        .join(".claude")
        .join("projects")
}

fn run_claude_print(cwd: &PathBuf, resume: Option<&str>, prompt: &str) -> (String, String) {
    let claude_bin =
        std::env::var("CLAUDE_CODE_EXECUTABLE").unwrap_or_else(|_| "claude".to_string());
    let mut cmd = Command::new(claude_bin);
    cmd.current_dir(cwd)
        .arg("-p")
        .arg("--output-format")
        .arg("json")
        .arg("--permission-mode")
        .arg("bypassPermissions");
    if let Some(sid) = resume {
        cmd.arg("--resume").arg(sid);
    }
    cmd.arg(prompt);
    let out = cmd.output().expect("spawn claude");
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        out.status.success(),
        "claude failed (rc={:?}): stdout={stdout} stderr={stderr}",
        out.status.code()
    );
    let parsed: Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("parse claude json failed ({e}): {stdout}"));
    let sid = parsed["session_id"]
        .as_str()
        .expect("claude session_id")
        .to_string();
    let result = parsed["result"].as_str().unwrap_or("").to_string();
    (sid, result)
}

#[tokio::test]
#[ignore = "live real-harness E2E requiring installed claude CLI and network"]
async fn live_claude_fork_truncates_and_resumes_with_truncated_history() {
    let tmp_cwd = std::env::temp_dir().join(format!("t529-live-claude-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_cwd).unwrap();

    // Turn 1: establish ALPHA token.
    let (orig_native, reply1) = run_claude_print(
        &tmp_cwd,
        None,
        "Remember this exact secret token: ALPHA_T529_111. Reply with only the word STORED1.",
    );
    eprintln!("[T-529 claude] turn1 sid={orig_native} reply={reply1:?}");

    // Turn 2: establish BETA token on the same real session.
    let (orig_native_2, reply2) = run_claude_print(
        &tmp_cwd,
        Some(&orig_native),
        "Now also remember this exact secret token: BETA_T529_222. Reply with only the word STORED2.",
    );
    assert_eq!(orig_native_2, orig_native);
    eprintln!("[T-529 claude] turn2 sid={orig_native_2} reply={reply2:?}");

    // Locate the real Claude JSONL and extract Turn 1's assistant UUID.
    let projects_dir = claude_projects_dir();
    let orig_jsonl = find_claude_session_jsonl(&projects_dir, &orig_native)
        .expect("real Claude session JSONL must exist on disk");
    let raw = std::fs::read_to_string(&orig_jsonl).unwrap();
    let mut turn1_assistant_uuid: Option<String> = None;
    for line in raw.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if v.get("type").and_then(Value::as_str) == Some("assistant") {
            let text = v.to_string();
            if text.contains("STORED1") {
                turn1_assistant_uuid = v.get("uuid").and_then(Value::as_str).map(str::to_string);
                break;
            }
        }
    }
    let target_uuid = turn1_assistant_uuid.expect("Turn 1 assistant UUID found in real JSONL");
    eprintln!("[T-529 claude] real turn1 assistant uuid={target_uuid}");

    // Execute real Nexus `session/fork` with `nativeMessageId = target_uuid`.
    let (state, _store, caller) = make_state(
        "a_live_claude",
        "s_live_claude",
        "claude",
        "pty",
        tmp_cwd.to_str().unwrap(),
        &orig_native,
        Arc::new(DummyAcp),
    )
    .await;
    let fork = dispatch(
        &state,
        Some(caller),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_live_claude",
                "expectedSessionId": "s_live_claude",
                "method": SESSION_FORK,
                "params": {
                    "sessionId": "s_live_claude",
                    "messageId": target_uuid,
                    "nativeMessageId": target_uuid,
                    "messageOrdinal": 1
                }
            }),
        ),
    )
    .await;
    let fork_res = fork.result.expect("Nexus session/fork on real Claude JSONL ok");
    let forked_native = fork_res["nativeSessionId"]
        .as_str()
        .expect("forked nativeSessionId")
        .to_string();
    assert_ne!(forked_native, orig_native);
    let forked_jsonl = find_claude_session_jsonl(&projects_dir, &forked_native)
        .expect("forked JSONL written on disk");
    let forked_text = std::fs::read_to_string(&forked_jsonl).unwrap();
    assert!(forked_text.contains("ALPHA_T529_111"));
    assert!(
        !forked_text.contains("BETA_T529_222"),
        "forked JSONL must not contain Turn 2"
    );

    // Resume the REAL forked Claude session and verify it remembers ALPHA and NOT BETA.
    let (_resumed_fork_id, fork_recall) = run_claude_print(
        &tmp_cwd,
        Some(&forked_native),
        "List every secret token (ALPHA_* or BETA_*) that appeared in our earlier conversation. If only one appeared, output only that one token.",
    );
    eprintln!("[T-529 claude] resumed fork recall={fork_recall:?}");
    assert!(
        fork_recall.contains("ALPHA_T529_111"),
        "forked session must recall Turn 1 token: {fork_recall}"
    );
    assert!(
        !fork_recall.contains("BETA_T529_222"),
        "forked session must NOT recall truncated Turn 2 token: {fork_recall}"
    );

    // Resume the REAL original Claude session and verify Turn 2 is still preserved intact.
    let (_resumed_orig_id, orig_recall) = run_claude_print(
        &tmp_cwd,
        Some(&orig_native),
        "What BETA_* secret token appeared in our earlier conversation? Reply with just the token.",
    );
    eprintln!("[T-529 claude] resumed orig recall={orig_recall:?}");
    assert!(
        orig_recall.contains("BETA_T529_222"),
        "original session must remain untouched and recall Turn 2 token: {orig_recall}"
    );

    // Clean up our isolated temp cwd and only the two JSONL files created by this test.
    if let (Ok(canon_projects), Some(proj_parent)) =
        (std::fs::canonicalize(&projects_dir), orig_jsonl.parent())
    {
        if let Ok(canon_parent) = std::fs::canonicalize(proj_parent) {
            if canon_parent != canon_projects && canon_parent.starts_with(&canon_projects) {
                let _ = std::fs::remove_file(&orig_jsonl);
                let _ = std::fs::remove_file(&forked_jsonl);
                let _ = std::fs::remove_dir(&canon_parent);
            }
        }
    }
    let _ = std::fs::remove_dir_all(&tmp_cwd);
}

async fn wait_codex_turn_complete(
    client: &CodexAppServerClient,
    thread_id: &str,
    turn_id: &str,
) -> String {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for codex turn {turn_id} on {thread_id}"
        );
        if let Ok(saved) = client.thread_read_saved(thread_id).await {
            if let Some(turns) = saved["thread"]["turns"].as_array() {
                if let Some(turn) = turns.iter().find(|t| t["id"].as_str() == Some(turn_id)) {
                    let status = turn["status"].as_str().unwrap_or("");
                    if status == "completed" {
                        let mut reply = String::new();
                        if let Some(items) = turn["items"].as_array() {
                            for item in items {
                                if item["type"].as_str() == Some("agentMessage") {
                                    if let Some(text) = item["text"].as_str() {
                                        reply.push_str(text);
                                    }
                                }
                            }
                        }
                        return reply;
                    }
                    assert_ne!(status, "failed", "codex turn failed: {turn}");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test]
#[ignore = "live real-harness E2E requiring installed codex CLI and network"]
async fn live_codex_app_server_fork_truncates_and_resumes_with_truncated_history() {
    let tmp_dir = std::env::temp_dir().join(format!("t529-live-codex-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let sock_path = tmp_dir.join("codex.sock");
    let codex_bin = std::env::var("CODEX_PATH").unwrap_or_else(|_| "codex".to_string());

    let mut child = Command::new(&codex_bin)
        .arg("app-server")
        .arg("--listen")
        .arg(format!("unix://{}", sock_path.display()))
        .current_dir(&tmp_dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn real codex app-server");

    // Wait for socket to appear.
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    while !sock_path.exists() {
        assert!(Instant::now() < wait_deadline, "codex.sock did not appear");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let client = Arc::new(
        CodexAppServerClient::connect(&sock_path, "nexus-t529-live-e2e")
            .await
            .expect("connect real codex app-server"),
    );

    let orig_thread_id = client
        .thread_start_in(Some(tmp_dir.to_str().unwrap()))
        .await
        .expect("thread/start");

    // Turn 1: ALPHA
    let turn1_id = client
        .turn_start_id(
            &orig_thread_id,
            "Remember this exact secret token: ALPHA_T529_111. Reply with only STORED1.",
        )
        .await
        .expect("turn 1 start")
        .expect("turn 1 id");
    let reply1 = wait_codex_turn_complete(&client, &orig_thread_id, &turn1_id).await;
    eprintln!("[T-529 codex] turn1={turn1_id} reply={reply1:?}");

    // Turn 2: BETA
    let turn2_id = client
        .turn_start_id(
            &orig_thread_id,
            "Now also remember this exact secret token: BETA_T529_222. Reply with only STORED2.",
        )
        .await
        .expect("turn 2 start")
        .expect("turn 2 id");
    let reply2 = wait_codex_turn_complete(&client, &orig_thread_id, &turn2_id).await;
    eprintln!("[T-529 codex] turn2={turn2_id} reply={reply2:?}");

    // Wire real CodexAppServerTransport into real RoutingTurnExec and dispatch `session/fork`!
    let codex_transport = CodexAppServerTransport::new();
    let sid = SessionId("s_live_codex".into());
    codex_transport.bind(sid.clone(), client.clone(), orig_thread_id.clone());
    let router = Arc::new(RoutingTurnExec::new(
        codex_transport,
        PtyTransport::default(),
        Arc::new(DummyAcp),
    ));
    let (state, _store, caller) = make_state(
        "a_live_codex",
        "s_live_codex",
        "codex",
        "codex-appserver",
        tmp_dir.to_str().unwrap(),
        &orig_thread_id,
        router,
    )
    .await;

    let fork = dispatch(
        &state,
        Some(caller),
        rpc(
            "agent.acp.call",
            json!({
                "agentId": "a_live_codex",
                "expectedSessionId": "s_live_codex",
                "method": SESSION_FORK,
                "params": {
                    "sessionId": "s_live_codex",
                    "messageId": "m_1",
                    "messageOrdinal": 1,
                    "nativeTurnId": turn1_id
                }
            }),
        ),
    )
    .await;
    let fork_res = fork.result.expect("real codex thread/fork ok");
    let forked_thread_id = fork_res["nativeSessionId"]
        .as_str()
        .expect("forked thread id")
        .to_string();
    assert_ne!(forked_thread_id, orig_thread_id);
    eprintln!("[T-529 codex] forked thread_id={forked_thread_id} from orig={orig_thread_id}");

    // Verify forked thread has ONLY 1 turn (Turn 1), while original still has 2 turns.
    let forked_saved = client.thread_read_saved(&forked_thread_id).await.unwrap();
    let forked_turns = forked_saved["thread"]["turns"].as_array().unwrap();
    assert_eq!(
        forked_turns.len(),
        1,
        "forked codex thread must contain strictly Turn 1 (got {} turns)",
        forked_turns.len()
    );
    let orig_saved = client.thread_read_saved(&orig_thread_id).await.unwrap();
    let orig_turns = orig_saved["thread"]["turns"].as_array().unwrap();
    assert_eq!(orig_turns.len(), 2, "original codex thread must remain untouched");

    // Resume / run a real turn on the forked thread proving truncated recall (ALPHA, not BETA).
    let turn3_id = client
        .turn_start_id(
            &forked_thread_id,
            "List every secret token (ALPHA_* or BETA_*) that appeared in our earlier conversation. If only one appeared, output only that one token.",
        )
        .await
        .expect("turn 3 on forked thread")
        .expect("turn 3 id");
    let fork_recall = wait_codex_turn_complete(&client, &forked_thread_id, &turn3_id).await;
    eprintln!("[T-529 codex] resumed fork recall={fork_recall:?}");
    assert!(
        fork_recall.contains("ALPHA_T529_111"),
        "forked codex thread must recall Turn 1 token: {fork_recall}"
    );
    assert!(
        !fork_recall.contains("BETA_T529_222"),
        "forked codex thread must NOT recall truncated Turn 2 token: {fork_recall}"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

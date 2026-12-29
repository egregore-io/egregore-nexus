//! Headless native ACP receipt delivery and timer-wins delivery-uncertain immutability tests.

#![recursion_limit = "256"]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routing_turn_exec::RoutingTurnExec;
use nexus_agent::adapter::engine::HarnessCommand;
use nexus_agent::adapter::Adapter;
use nexus_agent::{AdapterRegistry, Agent};
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentTurnExecutionPort, HarnessId, Kind, Locality, RegisterRequest, SessionId, Tier,
};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::{CodexAdapter, CodexAppServerTransport};
use nexus_store::command_kinds;
use nexus_store::repos::{
    Agents, CommandIntents, NewAgent, NewAgentRuntime, NewCommandIntent, NewSession, Sessions,
};
use nexus_store::Store;
use serde_json::json;

#[path = "support/delivery.rs"]
mod delivery_case;

#[tokio::test]
async fn agent_bus_headless_native_acp_receipts() {
    for harness in ["claude", "codex", "agy"] {
        let dir = TempDir::new(harness);
        let log = dir.path().join("frames.jsonl");
        let command = py_command(dir.path(), &log, None, 0);
        let adapter: Arc<dyn Adapter> = match harness {
            "claude" => Arc::new(ClaudeAdapter::with_command(command)),
            "codex" => Arc::new(CodexAdapter::with_command(command)),
            "agy" => Arc::new(AntigravityAdapter::with_command(command)),
            _ => unreachable!(),
        };
        let (state, agent, _pty, sid, id, _) =
            setup_routed_state(adapter.clone(), harness, "acp").await;
        state.wait_for_runtime_identity_ready().await.unwrap();
        let message = delivery_case::deliver(&state, &id, &sid).await;
        agent.wait_for_turn_completion(&sid).await.unwrap();
        delivery_case::check(&logged_prompts(&log), &message);
        adapter.kill().await;
        state
            .freeze_background_presence_writers_for_shutdown()
            .await;
    }
}

const FAKE_ACP_DAEMON_PY: &str = r#"
import json, os, sys, time

log_path = os.environ.get("TEST_ACP_LOG")
gate_prefix = os.environ.get("TEST_ACP_GATE")
delay_ms = int(os.environ.get("TEST_ACP_DELAY_MS", "0"))
turn_idx = 0

def log_frame(msg):
    if log_path:
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(msg) + "\n")

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def wait_gate(name):
    if not gate_prefix:
        return
    entered = f"{gate_prefix}.{name}.entered"
    release = f"{gate_prefix}.{name}.release"
    with open(entered, "w", encoding="utf-8") as f:
        f.write("entered")
    while not os.path.exists(release):
        time.sleep(0.005)

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    log_frame(msg)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": 1,
                "agentCapabilities": {"loadSession": True},
                "agentInfo": {"name": "py-daemon-acp", "version": "1.0"}
            }
        })
    elif method == "session/new":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"sessionId": "daemon-acp-session-1"}
        })
    elif method == "session/prompt":
        turn_idx += 1
        sid = params.get("sessionId", "daemon-acp-session-1")
        blocks = params.get("prompt") or []
        text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        if gate_prefix:
            wait_gate(f"turn{turn_idx}")
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"echo:{text}"}
                }
            }
        })
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"stopReason": "end_turn"}
        })
"#;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "nexus-daemon-acp-accept-{label}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn py_command(
    dir: &Path,
    log_path: &Path,
    gate_prefix: Option<&Path>,
    delay_ms: u64,
) -> HarnessCommand {
    let script = dir.join("fake_acp_daemon.py");
    std::fs::write(&script, FAKE_ACP_DAEMON_PY).unwrap();
    let mut env = vec![
        (
            "TEST_ACP_LOG".into(),
            log_path.to_string_lossy().into_owned(),
        ),
        ("TEST_ACP_DELAY_MS".into(), delay_ms.to_string()),
    ];
    if let Some(gate) = gate_prefix {
        env.push(("TEST_ACP_GATE".into(), gate.to_string_lossy().into_owned()));
    }
    HarnessCommand {
        program: "python3".into(),
        args: vec!["-u".into(), script.to_string_lossy().into_owned()],
        cwd: Some(dir.to_string_lossy().into_owned()),
        env,
    }
}

fn logged_prompts(log_path: &Path) -> Vec<String> {
    let Ok(raw) = std::fs::read_to_string(log_path) else {
        return Vec::new();
    };
    raw.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|val| val.get("method").and_then(|m| m.as_str()) == Some("session/prompt"))
        .map(|val| {
            val["params"]["prompt"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|b| b.get("text").and_then(|t| t.as_str()))
                        .collect::<String>()
                })
                .unwrap_or_default()
        })
        .collect()
}

async fn setup_routed_state(
    adapter: Arc<dyn Adapter>,
    harness: &str,
    transport: &str,
) -> (
    AppState,
    Arc<Agent>,
    PtyTransport,
    SessionId,
    String,
    SessionId,
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let pty = PtyTransport::default();
    let codex = CodexAppServerTransport::new();

    let ws = nexus::daemon::app::WsSink::new(1024, Some(store.clone()));
    let events: Arc<dyn nexus_contracts::EventSink> = Arc::new(ws);
    let identity: Arc<dyn nexus_contracts::IdentityPort> = Arc::new(nexus_identity::Identity::new(
        store.clone(),
        events.clone(),
        &config,
    ));
    let agent_svc = Arc::new(Agent::new(AdapterRegistry::default(), identity, events));
    let router: Arc<dyn AgentTurnExecutionPort> =
        Arc::new(RoutingTurnExec::new(codex, pty.clone(), agent_svc.clone()));
    let state = AppState::wire_with_turn_exec(store.clone(), &config, router);

    let operator = state
        .identity
        .register(RegisterRequest {
            name: Some("operator".into()),
            agent_id: None,
            harness: HarnessId::new("human").unwrap(),
            harness_session_id: "h_op".into(),
            project: "default".into(),
            client_key: "ck_op".into(),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(Kind::Human),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();

    let agent_id = "a_target".to_string();
    let target_session = SessionId("s_target".into());
    adapter.open_session().await.unwrap();
    agent_svc.bind_session(target_session.clone(), "worker", "default", adapter, false);

    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: "default".into(),
            name: Some("worker".into()),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: target_session.clone(),
            name: Some("worker".into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&target_session, &agent_id)
        .await
        .unwrap();
    nexus_store::repos::AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: target_session.0.clone(),
            agent_id: agent_id.clone(),
            harness: harness.into(),
            cwd: None,
            transport: Some(transport.into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    (
        state,
        agent_svc,
        pty,
        target_session,
        agent_id,
        operator.session_id,
    )
}

fn make_prompt_intent(
    command_id: &str,
    operator_session: &SessionId,
    agent_id: &str,
    target_session: &SessionId,
    text: &str,
    client_message_id: &str,
    created_at: i64,
) -> NewCommandIntent {
    NewCommandIntent {
        command_id: command_id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator_session.0.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(operator_session.0.clone()),
        caller_client_key: Some("ck_op".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: Some(client_message_id.into()),
        request_json: json!({
            "name": "worker",
            "agentId": agent_id,
            "expectedSessionId": target_session.0,
            "text": text,
            "clientMessageId": client_message_id,
        })
        .to_string(),
        created_at,
    }
}

#[tokio::test]
async fn store_timer_wins_keeps_delivery_uncertain_immutable_after_late_write_and_output() {
    let tmp = TempDir::new("timer-wins");
    let log = tmp.path().join("frames.jsonl");
    let adapter = Arc::new(AntigravityAdapter::with_command(py_command(
        tmp.path(),
        &log,
        None,
        0,
    )));
    let (state, _agent_svc, _pty, target_session, agent_id, op_session) =
        setup_routed_state(adapter.clone(), "antigravity", "acp").await;

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(make_prompt_intent(
        "cmd_timer_wins",
        &op_session,
        &agent_id,
        &target_session,
        "delayed-by-write-lock",
        "cm_tw_1",
        1,
    ))
    .await
    .unwrap();

    let row_before = repo
        .claim_next_ready_harness_prompt(nexus_common::now(), 60_000, &[])
        .await
        .unwrap()
        .unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&row_before, nexus_common::now())
        .await
        .unwrap());
    assert!(repo
        .settle_prompt_claim(
            &row_before,
            nexus_store::repos::PromptCommandOutcome::Uncertain,
            nexus_common::now(),
        )
        .await
        .unwrap());
    let late_receipt = json!({
        "accepted": true,
        "receipt": "transport_written",
        "sessionId": target_session.0,
        "clientMessageId": "cm_tw_1",
    })
    .to_string();
    assert!(
        !repo
            .settle_prompt_claim(
                &row_before,
                nexus_store::repos::PromptCommandOutcome::AcceptedByTransport(&late_receipt),
                nexus_common::now(),
            )
            .await
            .unwrap(),
        "late AcceptedByTransport MUST NOT overwrite -32011 Uncertain row"
    );
    let final_row = repo.get("cmd_timer_wins").await.unwrap().unwrap();
    assert_eq!(final_row.status, "error");
    let err: serde_json::Value =
        serde_json::from_str(final_row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err["code"], codes::DELIVERY_UNCERTAIN);
    assert!(final_row.result_json.is_none());
    adapter.kill().await;
}

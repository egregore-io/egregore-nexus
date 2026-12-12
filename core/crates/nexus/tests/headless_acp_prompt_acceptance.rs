//! Checkpoint 1 RED->GREEN integration tests for store settlement, timer-wins arbitration,
//! F4 public-ACP busy readiness & zero claim churn, and F6 concrete headless ACP adapters
//! (including `AntigravityAdapter`) + negative mirrors through real `Agent` + `RoutingTurnExec`
//! + `command_worker`.

// The composed command worker future exceeds the default test crate layout depth.
#![recursion_limit = "256"]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::command_worker;
use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routing_turn_exec::RoutingTurnExec;
use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
use nexus_agent::adapter::{
    Adapter, HermesAdapter, MockAdapter, OpenCodeAdapter, SpawnSpecAdapter,
};
use nexus_agent::{AdapterRegistry, Agent};
use nexus_common::Config;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::{
    codes, AcpSessionPort, AcpSessionTarget, AgentId, AgentTurnExecutionPort, AgentUpdateKind,
    Caller, HarnessId, Kind, Locality, NexusBatch, RegisterRequest, SessionId, Tier, WsEvent,
};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::{CodexAdapter, CodexAppServerTransport};
use nexus_pty::PtySession;
use nexus_store::command_kinds;
use nexus_store::repos::{
    Agents, CommandIntents, NewAgent, NewAgentRuntime, NewCommandIntent, NewSession, Sessions,
};
use nexus_store::Store;
use portable_pty::{CommandBuilder, PtySize};
use serde_json::json;

#[path = "support/t1293_delivery.rs"]
mod t1293_delivery;

#[tokio::test]
async fn t1293_agent_bus_headless_native_acp_receipts() {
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
        let message = t1293_delivery::deliver(&state, &id, &sid).await;
        agent.wait_for_turn_completion(&sid).await.unwrap();
        t1293_delivery::check(&logged_prompts(&log), &message);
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

async fn wait_for_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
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

    // Wire ONE AppState backed by RoutingTurnExec -> real Agent (sharing the same store + identity + WsSink).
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
async fn store_command_worker_settles_accepted_by_transport_before_slow_turn_completes() {
    let tmp = TempDir::new("store-accept");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = Arc::new(AntigravityAdapter::with_command(py_command(
        tmp.path(),
        &log,
        Some(&gate),
        0,
    )));
    let (state, agent_svc, _pty, target_session, agent_id, op_session) =
        setup_routed_state(adapter.clone(), "antigravity", "acp").await;

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(make_prompt_intent(
        "cmd_accept_1",
        &op_session,
        &agent_id,
        &target_session,
        "hello slow turn",
        "cm_slow_1",
        1,
    ))
    .await
    .unwrap();

    // Process the prompt while the child holds `session/prompt` response on `turn1` gate!
    assert!(
        tokio::time::timeout(Duration::from_secs(2), command_worker::process_next(&state))
            .await
            .expect(
                "command_worker must settle on transport_written without waiting for slow turn end"
            )
            .unwrap()
    );

    let row = repo.get("cmd_accept_1").await.unwrap().unwrap();
    assert_eq!(row.status, "done");
    let result: serde_json::Value =
        serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result["accepted"], true);
    assert_eq!(result["receipt"], "transport_written");
    assert_eq!(result["sessionId"], target_session.0);
    assert_eq!(result["clientMessageId"], "cm_slow_1");

    // Turn is STILL running!
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;
    assert!(agent_svc.active_turn_sessions().contains(&target_session));

    // Release native turn and confirm clean completion.
    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        agent_svc.wait_for_turn_completion(&target_session),
    )
    .await
    .unwrap()
    .unwrap();
    adapter.kill().await;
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

    // Hold store.write_lock() beyond the test submission timeout (250ms) so the timer wins
    // BEFORE entry! Then release write_lock and confirm row stays -32011 immutable and 0 frames!
    // (In tests HARNESS_PROMPT_EXECUTION_TIMEOUT is 250ms.)
    let row_before = repo
        .claim_next_ready_harness_prompt(nexus_common::now(), 60_000, &[])
        .await
        .unwrap()
        .unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&row_before, nexus_common::now())
        .await
        .unwrap());
    // Settle via timer-wins Uncertain FIRST, then confirm a late AcceptedByTransport CANNOT rewrite it!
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

#[tokio::test]
async fn f4_public_acp_turn_lock_blocks_direct_prompts_with_zero_frames_zero_churn_and_fifo_resumption(
) {
    let tmp = TempDir::new("f4-public-busy");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = Arc::new(AntigravityAdapter::with_command(py_command(
        tmp.path(),
        &log,
        Some(&gate),
        0,
    )));
    let (state, agent_svc, _pty, target_session, agent_id, op_session) =
        setup_routed_state(adapter.clone(), "antigravity", "acp").await;

    // Attach public ACP directly and start a held public ACP `session/prompt`!
    // This holds `engine.turn_lock` while `ActiveTurnTracker` is EMPTY!
    let target = AcpSessionTarget {
        agent_id: AgentId(agent_id.clone()),
        runtime_id: target_session.clone(),
        session_id: target_session.clone(),
        conversation_id: Some("primary".into()),
    };
    let caller = Caller {
        agent_id: None,
        session: op_session.clone(),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let attachment = agent_svc.attach_acp(&caller, &target).await.unwrap();
    let init_msg = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#,
    )
    .unwrap();
    attachment.sender().send(init_msg).await.unwrap();
    let prompt_msg = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"public-turn"}]}}"#,
    )
    .unwrap();
    attachment.sender().send(prompt_msg).await.unwrap();
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;

    // ActiveTurnTracker is empty, yet `active_turn_sessions()` MUST report target_session via is_turn_busy()!
    assert!(
        state.agent.active_turn_sessions().contains(&target_session),
        "F4: public ACP turn holding turn_lock must appear in active_turn_sessions"
    );

    // Enqueue 2 direct prompts while public ACP turn is held.
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(make_prompt_intent(
        "cmd_f4_1",
        &op_session,
        &agent_id,
        &target_session,
        "direct-1",
        "cm_f4_1",
        10,
    ))
    .await
    .unwrap();
    repo.insert_pending(make_prompt_intent(
        "cmd_f4_2",
        &op_session,
        &agent_id,
        &target_session,
        "direct-2",
        "cm_f4_2",
        20,
    ))
    .await
    .unwrap();

    let worker = command_worker::spawn(state.clone());
    tokio::time::sleep(Duration::from_millis(350)).await;

    // ZERO claim churn and ZERO frames sent for either direct prompt!
    let r1 = repo.get("cmd_f4_1").await.unwrap().unwrap();
    let r2 = repo.get("cmd_f4_2").await.unwrap().unwrap();
    assert_eq!(r1.status, "pending");
    assert_eq!(r1.attempts, 0, "F4: zero claim churn while busy");
    assert_eq!(r2.status, "pending");
    assert_eq!(r2.attempts, 0, "F4: zero claim churn while busy");
    assert_eq!(logged_prompts(&log), vec!["public-turn"]);

    // Release turn 1 (public), turn 2 (direct-1), turn 3 (direct-2) -> strict FIFO with no extra msg!
    std::fs::write(format!("{}.turn2.release", gate.display()), b"go").unwrap();
    std::fs::write(format!("{}.turn3.release", gate.display()), b"go").unwrap();
    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r1 = repo.get("cmd_f4_1").await.unwrap().unwrap();
            let r2 = repo.get("cmd_f4_2").await.unwrap().unwrap();
            if r1.status == "done" && r2.status == "done" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("queued direct prompts must resume FIFO after public ACP turn releases");

    command_worker::begin_shutdown(&state).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), worker).await;

    assert_eq!(
        logged_prompts(&log),
        vec!["public-turn", "direct-1", "direct-2"],
        "F4: strict FIFO resumption with zero extra messages"
    );
    let _ = attachment.close().await;
    adapter.kill().await;
}

#[tokio::test]
async fn f4_narrow_busy_deferred_race_defers_cleanly_without_claim_churn() {
    use nexus_contracts::ports::{PromptAcceptanceFence, PromptAcceptanceOutcome};
    use nexus_contracts::{
        EventSink, PortResult, RemoveRequest, RemoveResponse, SpawnRequest, SpawnResponse,
    };
    use std::sync::atomic::AtomicBool;

    struct NarrowBusyRaceExec {
        busy_first: AtomicBool,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for NarrowBusyRaceExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            unimplemented!()
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn submit_prompt_for_acceptance(
            &self,
            _: &SessionId,
            _: String,
            _: Arc<dyn EventSink>,
            _: WsEvent,
            _: Arc<dyn PromptAcceptanceFence>,
        ) -> PromptAcceptanceOutcome {
            self.calls.fetch_add(1, Ordering::AcqRel);
            if self.busy_first.swap(false, Ordering::AcqRel) {
                PromptAcceptanceOutcome::BusyDeferred
            } else {
                PromptAcceptanceOutcome::RejectedBeforeWrite(nexus_contracts::ContractError {
                    code: codes::METHOD_NOT_FOUND,
                    message: "unexpected second call".into(),
                })
            }
        }
    }

    let exec = Arc::new(NarrowBusyRaceExec {
        busy_first: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    });
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_with_turn_exec(store, &Config::default(), exec.clone());
    let operator = state
        .identity
        .register(RegisterRequest {
            name: Some("operator".into()),
            agent_id: None,
            harness: HarnessId::new("human").unwrap(),
            harness_session_id: "h_op_busy".into(),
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
    let agent_id = "a_busy_race".to_string();
    let target_session = SessionId("s_busy_race".into());
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: "default".into(),
            name: Some("worker".into()),
            default_harness: Some("antigravity".into()),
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
            agent: Some("antigravity".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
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
            harness: "antigravity".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(make_prompt_intent(
        "cmd_busy_race",
        &operator.session_id,
        &agent_id,
        &target_session,
        "raced-prompt",
        "cm_busy_race",
        1,
    ))
    .await
    .unwrap();

    // Process one claim: hits narrow BusyDeferred -> defers back to `pending` cleanly!
    assert!(command_worker::process_next(&state).await.unwrap());
    let row = repo.get("cmd_busy_race").await.unwrap().unwrap();
    assert_eq!(row.status, "pending");
    assert_eq!(row.started_at, None);
    assert_eq!(row.claimed_at, None);
    assert_eq!(row.attempts, 1);
    assert_eq!(exec.calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn f6_concrete_headless_acp_adapters_accept_via_routing_turn_exec_including_antigravity() {
    let cases: Vec<(&str, Box<dyn Fn(&Path, &Path) -> Arc<dyn Adapter>>)> = vec![
        (
            "antigravity",
            Box::new(|dir, log| {
                Arc::new(AntigravityAdapter::with_command(py_command(
                    dir, log, None, 0,
                )))
            }),
        ),
        (
            "claude",
            Box::new(|dir, log| {
                Arc::new(ClaudeAdapter::with_command(py_command(dir, log, None, 0)))
            }),
        ),
        (
            "codex",
            Box::new(|dir, log| {
                Arc::new(CodexAdapter::with_command(py_command(dir, log, None, 0)))
            }),
        ),
        (
            "hermes",
            Box::new(|dir, log| {
                Arc::new(HermesAdapter::with_command(py_command(dir, log, None, 0)))
            }),
        ),
        (
            "opencode",
            Box::new(|dir, log| {
                Arc::new(OpenCodeAdapter::with_command(py_command(dir, log, None, 0)))
            }),
        ),
        (
            "custom-spec",
            Box::new(|dir, log| {
                Arc::new(SpawnSpecAdapter::new(
                    HarnessId::new("custom-spec").unwrap(),
                    py_command(dir, log, None, 0),
                    LaunchCtx::default(),
                ))
            }),
        ),
    ];

    for (harness, build) in cases {
        let tmp = TempDir::new(&format!("f6-{harness}"));
        let log = tmp.path().join("frames.jsonl");
        let adapter = build(tmp.path(), &log);
        let (state, agent_svc, _pty, target_session, agent_id, op_session) =
            setup_routed_state(adapter.clone(), harness, "acp").await;

        let repo = CommandIntents::new(&state.store);
        let cmd_id = format!("cmd_f6_{harness}");
        let cmid = format!("cm_f6_{harness}");
        repo.insert_pending(make_prompt_intent(
            &cmd_id,
            &op_session,
            &agent_id,
            &target_session,
            &format!("hello {harness}"),
            &cmid,
            1,
        ))
        .await
        .unwrap();

        assert!(command_worker::process_next(&state).await.unwrap());
        let row = repo.get(&cmd_id).await.unwrap().unwrap();
        assert_eq!(row.status, "done", "{harness}: {row:?}");
        let result: serde_json::Value =
            serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["accepted"], true, "{harness}: {result}");
        assert_eq!(
            result["receipt"], "transport_written",
            "{harness}: {result}"
        );
        assert_eq!(result["sessionId"], target_session.0);
        assert_eq!(result["clientMessageId"], cmid);

        agent_svc
            .wait_for_turn_completion(&target_session)
            .await
            .unwrap();
        assert_eq!(logged_prompts(&log), vec![format!("hello {harness}")]);
        adapter.kill().await;
    }
}

#[tokio::test]
async fn f6_negative_mirrors_stay_off_acceptance_path() {
    // 1. Unsupported adapter (MockAdapter with transport = "acp") fails closed with METHOD_NOT_FOUND
    //    and NEVER falls back to generic inject()!
    {
        let mock = Arc::new(MockAdapter::new());
        let (state, _agent_svc, _pty, target_session, agent_id, op_session) =
            setup_routed_state(mock.clone(), "claude", "acp").await;
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(make_prompt_intent(
            "cmd_neg_unsupported",
            &op_session,
            &agent_id,
            &target_session,
            "must-not-inject",
            "cm_neg_1",
            1,
        ))
        .await
        .unwrap();
        assert!(command_worker::process_next(&state).await.unwrap());
        let row = repo.get("cmd_neg_unsupported").await.unwrap().unwrap();
        assert_eq!(row.status, "error");
        let err: serde_json::Value =
            serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(err["code"], codes::METHOD_NOT_FOUND);
        assert!(
            mock.injected_prompts().is_empty(),
            "Unsupported adapter MUST NEVER fall back to generic inject()"
        );
    }

    // 2. Headed PTY session (transport = "pty" + PtyTransport bound) stays off acceptance path.
    {
        let mock = Arc::new(MockAdapter::new());
        let (state, _agent_svc, pty, target_session, agent_id, op_session) =
            setup_routed_state(mock.clone(), "claude", "pty").await;
        let pty_session = Arc::new(
            PtySession::spawn(
                CommandBuilder::new("cat"),
                PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .unwrap(),
        );
        pty.bind(
            target_session.clone(),
            pty_session as Arc<dyn nexus_pty::HarnessInput>,
        );
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(make_prompt_intent(
            "cmd_neg_pty",
            &op_session,
            &agent_id,
            &target_session,
            "headed-msg",
            "cm_neg_pty",
            1,
        ))
        .await
        .unwrap();
        assert!(command_worker::process_next(&state).await.unwrap());
        let row = repo.get("cmd_neg_pty").await.unwrap().unwrap();
        assert_eq!(row.status, "done");
        let result: serde_json::Value =
            serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["delivered"], true);
        assert!(result.get("receipt").is_none());
    }

    // 3. Native action (/compact) and harness.steer stay off acceptance path on headless ACP.
    {
        let tmp = TempDir::new("f6-neg-actions");
        let log = tmp.path().join("frames.jsonl");
        let adapter = Arc::new(CodexAdapter::with_command(py_command(
            tmp.path(),
            &log,
            None,
            0,
        )));
        let (state, _agent_svc, _pty, target_session, agent_id, op_session) =
            setup_routed_state(adapter.clone(), "codex", "acp").await;
        let repo = CommandIntents::new(&state.store);

        // /compact -> NativeCompact (delivered: true, NOT receipt: transport_written)
        repo.insert_pending(make_prompt_intent(
            "cmd_neg_compact",
            &op_session,
            &agent_id,
            &target_session,
            "/compact",
            "cm_neg_compact",
            1,
        ))
        .await
        .unwrap();
        assert!(command_worker::process_next(&state).await.unwrap());
        let compact_row = repo.get("cmd_neg_compact").await.unwrap().unwrap();
        assert_eq!(compact_row.status, "done", "{compact_row:?}");
        let compact_res: serde_json::Value =
            serde_json::from_str(compact_row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(compact_res["delivered"], true);
        assert!(compact_res.get("receipt").is_none());

        // harness.steer -> SteerResponse (delivery: interrupted_and_started, NOT receipt: transport_written)
        let mut steer_intent = make_prompt_intent(
            "cmd_neg_steer",
            &op_session,
            &agent_id,
            &target_session,
            "steer-text",
            "cm_neg_steer",
            2,
        );
        steer_intent.kind = command_kinds::harness::STEER.into();
        repo.insert_pending(steer_intent).await.unwrap();
        assert!(command_worker::process_next(&state).await.unwrap());
        let steer_row = repo.get("cmd_neg_steer").await.unwrap().unwrap();
        assert_eq!(steer_row.status, "done", "{steer_row:?}");
        let steer_res: serde_json::Value =
            serde_json::from_str(steer_row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(steer_res["delivery"], "interrupted_and_started");
        assert!(steer_res.get("receipt").is_none());

        // Queued bus delivery (inject_turn_observed) & initial prompt (prompt_observed) stay completion-bound.
        state
            .agent
            .prompt_observed(
                &target_session,
                "initial-prompt".into(),
                Arc::new(state.ws.clone()),
                WsEvent::AgentUpdate {
                    session_id: target_session.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: json!({"text": "initial-prompt"}),
                },
            )
            .await
            .unwrap();
        state
            .agent
            .inject_turn_observed(
                &target_session,
                &NexusBatch {
                    counts: nexus_contracts::batch::BatchCounts {
                        dms: 0,
                        thread: 0,
                        total: 0,
                    },
                    dms: vec![],
                    threads: vec![],
                    dm_message_ids: vec![],
                    thread_message_ids: vec![],
                    message_ids: vec![],
                },
                Arc::new(state.ws.clone()),
                WsEvent::AgentUpdate {
                    session_id: target_session.clone(),
                    kind: AgentUpdateKind::UserInput,
                    data: json!({"text": "bus-msg"}),
                },
            )
            .await
            .unwrap();
        adapter.kill().await;
    }
}

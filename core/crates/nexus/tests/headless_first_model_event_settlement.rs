//! T-1183: Headless ACP `AntigravityAdapter` and `CodexAdapter` must settle durable bus DMs on the
//! turn's first model event (matching `ClaudeAdapter`, `OpenCodeAdapter`, and `SpawnSpecAdapter`),
//! so a long-running turn (with or without mid-turn `T-1168` steers) that outlives `EventLoop`'s
//! `completion_timeout` is NEVER falsely dead-lettered as `completion_timeout` ("not delivered"),
//! while a genuinely silent/wedged turn still fails with `completion_timeout`.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
use nexus_agent::adapter::opencode::OpenCodeAdapter;
use nexus_agent::{Adapter, AdapterRegistry, Agent, HermesAdapter};
use nexus_common::Config;
use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::ports::{
    AgentTurnExecutionPort, Caller, ContractError, DispatchPort, EventSink, IdentityPort,
};
use nexus_contracts::{
    codes, AssignProjectResponse, HeartbeatResponse, MemberListRequest, MemberListResponse,
    RegisterRequest, RegisterResponse, StatusRequest, StatusResponse, SteerCapability, Whoami,
};
use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::CodexAdapter;
use nexus_store::repos::Messages;
use nexus_store::Store;

const PROJECT: &str = "Nexus";

struct StubIdentity;

#[async_trait]
impl IdentityPort for StubIdentity {
    async fn register(&self, _req: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }
    async fn whoami(&self, _caller: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }
    async fn resolve(&self, _project: &str, name: &str) -> Result<Caller, ContractError> {
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("no such name: {name}"),
        })
    }
    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }
    async fn status(
        &self,
        _caller: &Caller,
        _req: StatusRequest,
    ) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }
    async fn heartbeat(&self, _caller: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}

#[derive(Clone, Default)]
struct RecordingSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn dm(id: &str, from: &str, body: &str) -> Message {
    Message {
        id: MessageId(id.into()),
        project: ProjectId(PROJECT.into()),
        from: from.into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: body.into(),
        summary: None,
        provenance: Provenance {
            from: from.into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 0,
        auto_reply: false,
        relay: None,
    }
}

async fn in_flight_state_and_error(
    store: &Store,
    message_id: &str,
) -> Option<(String, Option<String>)> {
    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code FROM in_flight WHERE message_id = ?1",
            [message_id],
        )
        .await
        .unwrap();
    rows.next().await.unwrap().map(|row| {
        (
            row.get::<String>(0).unwrap(),
            row.get::<Option<String>>(1).unwrap(),
        )
    })
}

fn write_fake_agy_acp_script(
    dir: &Path,
    mode: &str,
    events_log: &Path,
    release_gate: &Path,
) -> PathBuf {
    let script = dir.join(format!("fake-agy-acp-{mode}.py"));
    let body = format!(
        r#"#!/usr/bin/env python3
import json, os, sys, threading, time

MODE = {mode:?}
LOG_PATH = {log_path:?}
GATE_PATH = {gate_path:?}
SID = "11831183-1111-4222-8333-000000000001"
WRITE_LOCK = threading.Lock()

def send(obj):
    with WRITE_LOCK:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def record(entry):
    with WRITE_LOCK:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")
            f.flush()

def finish_after_gate(req_id, chunk_text):
    send({{
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {{
            "sessionId": SID,
            "update": {{
                "sessionUpdate": "agent_message_chunk",
                "content": {{"type": "text", "text": chunk_text}}
            }}
        }}
    }})
    while not os.path.exists(GATE_PATH):
        time.sleep(0.02)
    send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})

prompt_idx = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {{}}
    if method == "initialize":
        send({{
            "jsonrpc": "2.0",
            "id": mid,
            "result": {{
                "protocolVersion": 1,
                "agentCapabilities": {{"loadSession": True}},
                "agentInfo": {{"name": "agy", "version": "1.6.0"}}
            }}
        }})
    elif method == "session/new":
        send({{"jsonrpc": "2.0", "id": mid, "result": {{"sessionId": SID}}}})
    elif method == "session/set_mode":
        send({{"jsonrpc": "2.0", "id": mid, "result": {{}}}})
    elif method == "session/cancel":
        record({{"kind": "cancel"}})
    elif method == "session/prompt":
        prompt_idx += 1
        blocks = params.get("prompt") or []
        text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        record({{"kind": "prompt", "index": prompt_idx, "text": text}})
        if MODE == "silent":
            continue
        t = threading.Thread(
            target=finish_after_gate,
            args=(mid, f"ack turn {{prompt_idx}}"),
            daemon=True,
        )
        t.start()
    elif mid is not None:
        send({{"jsonrpc": "2.0", "id": mid, "result": {{}}}})
"#,
        mode = mode,
        log_path = events_log.to_string_lossy(),
        gate_path = release_gate.to_string_lossy(),
    );
    std::fs::write(&script, body).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script
}

/// Real `AntigravityAdapter` + `EventLoop` repro of T-1183:
/// Turn 1 emits its first model event immediately, then stays active past `completion_timeout`
/// while a 2nd DM arrives mid-turn (steered via `T-1168` concurrent `session/prompt`, zero cancels).
/// Neither DM may ever be dead-lettered as `completion_timeout`.
#[tokio::test]
async fn real_agy_acp_long_turn_and_mid_turn_steer_settle_before_completion_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let events_log = dir.path().join("acp-events.jsonl");
    let release_gate = dir.path().join("release.gate");
    let fake_agy =
        write_fake_agy_acp_script(dir.path(), "long_with_steer", &events_log, &release_gate);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config::default();
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let sink = Arc::new(RecordingSink::default());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        sink.clone(),
    ));

    let adapter = Arc::new(AntigravityAdapter::with_command(HarnessCommand {
        program: fake_agy.to_string_lossy().into_owned(),
        args: Vec::new(),
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        env: Vec::new(),
    }));
    adapter
        .open_session()
        .await
        .expect("fake agy ACP open_session must succeed");

    let session = SessionId("s_settle_nimbus_agy".into());
    agent.bind_session(session.clone(), "nimbus", PROJECT, adapter.clone(), false);
    assert_eq!(
        agent.steer_capability(&session),
        SteerCapability::NativeSteer,
        "agy >= 1.5.0 must expose NativeSteer for mid-turn bus DMs"
    );

    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: PROJECT.into(),
        drain_limit: cfg.drain_limit,
        preview_chars: cfg.msg_preview_chars,
    });
    let _loop = EventLoop::spawn(
        session.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: agent.clone(),
            events: sink.clone(),
            project: PROJECT.into(),
            drain_limit: cfg.drain_limit,
            preview_chars: cfg.msg_preview_chars,
            // Short outer completion_timeout (400ms) reproduces the 660s production timeout
            // when Turn 1 + steers stay active past completion_timeout.
            completion_timeout: Duration::from_millis(400),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    // 1. Primary DM starts Turn 1 and must settle to `delivered` on the first model event.
    let first = dm("m_t1183_turn1", "triage", "live check failed for owner");
    Messages::new(&store).insert(&first).await.unwrap();
    service.enqueue(&session, &first.id).await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some((state, err)) = in_flight_state_and_error(&store, "m_t1183_turn1").await {
                if state == "delivered" {
                    break;
                }
                assert_ne!(
                    state, "error",
                    "Turn 1 DM must settle on first model event, NOT dead-letter (error_code={err:?})"
                );
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("Turn 1 DM must settle to delivered while Turn 1 keeps running");

    // 2. Sleep well past completion_timeout (550ms > 400ms) while Turn 1 is still active.
    tokio::time::sleep(Duration::from_millis(550)).await;
    assert_eq!(
        in_flight_state_and_error(&store, "m_t1183_turn1").await,
        Some(("delivered".into(), None)),
        "long-running headless agy turn past completion_timeout must NEVER dead-letter"
    );

    // 3. Mid-turn DM arrives while Turn 1 is still active -> steered without cancel & delivered.
    let mid = dm(
        "m_t1183_steer",
        "triage",
        "Good RCA. Unblock: hand vector SHAs",
    );
    Messages::new(&store).insert(&mid).await.unwrap();
    service.enqueue(&session, &mid.id).await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some((state, err)) = in_flight_state_and_error(&store, "m_t1183_steer").await {
                if state == "delivered" {
                    break;
                }
                assert_ne!(
                    state, "error",
                    "mid-turn DM must deliver via NativeSteer without failing (error_code={err:?})"
                );
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("mid-turn DM must settle to delivered via NativeSteer");

    // Release both in-flight prompts and verify zero cancels + both prompts received.
    std::fs::write(&release_gate, "go").unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        agent.wait_for_turn_completion(&session),
    )
    .await
    .expect("Turn 1 + steered prompt must finish cleanly after release")
    .unwrap();

    let logged: Vec<serde_json::Value> = std::fs::read_to_string(&events_log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let prompts: Vec<&serde_json::Value> = logged
        .iter()
        .filter(|e| e["kind"].as_str() == Some("prompt"))
        .collect();
    let cancels = logged
        .iter()
        .filter(|e| e["kind"].as_str() == Some("cancel"))
        .count();
    assert_eq!(cancels, 0, "mid-turn steer must never send session/cancel");
    assert_eq!(
        prompts.len(),
        2,
        "both Turn 1 and mid-turn steer must reach agy"
    );
    assert!(prompts[0]["text"]
        .as_str()
        .unwrap()
        .contains("live check failed"));
    assert!(prompts[1]["text"]
        .as_str()
        .unwrap()
        .contains("Unblock: hand vector"));

    adapter.kill().await;
}

/// Negative control: when headless `agy` accepts `session/prompt` but emits ZERO model events and
/// never responds (truly wedged), `EventLoop` MUST still dead-letter with `completion_timeout`.
#[tokio::test]
async fn real_agy_acp_silent_wedged_turn_still_fails_with_completion_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let events_log = dir.path().join("acp-silent.jsonl");
    let release_gate = dir.path().join("never.gate");
    let fake_agy = write_fake_agy_acp_script(dir.path(), "silent", &events_log, &release_gate);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config::default();
    let bell = Bell::new();
    let registry = AgentRegistry::new();
    let sink = Arc::new(RecordingSink::default());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        sink.clone(),
    ));

    let adapter = Arc::new(AntigravityAdapter::with_command(HarnessCommand {
        program: fake_agy.to_string_lossy().into_owned(),
        args: Vec::new(),
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        env: Vec::new(),
    }));
    adapter.open_session().await.unwrap();

    let session = SessionId("s_settle_nimbus_silent".into());
    agent.bind_session(
        session.clone(),
        "nimbus-silent",
        PROJECT,
        adapter.clone(),
        false,
    );

    let service = DispatchService::new(ServiceDeps {
        store: store.clone(),
        bell: bell.clone(),
        registry: registry.clone(),
        project: PROJECT.into(),
        drain_limit: cfg.drain_limit,
        preview_chars: cfg.msg_preview_chars,
    });
    let _loop = EventLoop::spawn(
        session.clone(),
        LoopDeps {
            store: store.clone(),
            bell,
            registry,
            turn_exec: agent.clone(),
            events: sink,
            project: PROJECT.into(),
            drain_limit: cfg.drain_limit,
            preview_chars: cfg.msg_preview_chars,
            completion_timeout: Duration::from_millis(300),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    let msg = dm("m_t1183_wedged", "triage", "ping wedged agent");
    Messages::new(&store).insert(&msg).await.unwrap();
    service.enqueue(&session, &msg.id).await.unwrap();

    let settled = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some((state, err)) = in_flight_state_and_error(&store, "m_t1183_wedged").await {
                if state == "error" || state == "delivered" {
                    break (state, err);
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("silent wedged turn must settle to completion_timeout");
    assert_eq!(
        settled,
        ("error".into(), Some("completion_timeout".into())),
        "genuinely silent/wedged headless agy turn must still report completion_timeout"
    );

    adapter.kill().await;
}

/// Direct adapter contract check: single-turn ACP adapters (`AntigravityAdapter`, `CodexAdapter`,
/// `ClaudeAdapter`, `OpenCodeAdapter`) settle bus DMs on the first model event, while queue-backed
/// `HermesAdapter` retains completion-bound settlement.
#[test]
fn agy_and_codex_adapters_settle_bus_at_first_model_event_hermes_stays_false() {
    assert!(
        AntigravityAdapter::new(LaunchCtx::default()).settles_bus_at_first_model_event(),
        "AntigravityAdapter must settle bus DMs at first model event"
    );
    assert!(
        CodexAdapter::new(LaunchCtx::default()).settles_bus_at_first_model_event(),
        "CodexAdapter must settle bus DMs at first model event"
    );
    assert!(
        ClaudeAdapter::new(LaunchCtx::default()).settles_bus_at_first_model_event(),
        "ClaudeAdapter settles bus DMs at first model event"
    );
    assert!(
        OpenCodeAdapter::new(LaunchCtx::default()).settles_bus_at_first_model_event(),
        "OpenCodeAdapter settles bus DMs at first model event"
    );
    assert!(
        !HermesAdapter::new(LaunchCtx::default()).settles_bus_at_first_model_event(),
        "HermesAdapter (private busy queue) must stay completion-bound"
    );
}

//! Checkpoint 1 RED->GREEN tests for the headless ACP prompt acceptance path (`AcpEngine`,
//! `Bridge`, `Agent`, `SessionEntry`, and `projection_tail` ordering).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{oneshot, Mutex as AsyncMutex, Notify};

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand};
use nexus_agent::adapter::{Adapter, MockAdapter};
use nexus_agent::{AdapterRegistry, Agent};
use nexus_contracts::ports::{
    PromptAcceptanceFence, PromptAcceptanceOutcome, PromptEntryFenceGuard, PromptFenceDecision,
    PromptTransportReceipt,
};
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, Caller, EventSink, HeartbeatResponse, IdentityPort,
    MemberListRequest, MemberListResponse, PortResult, RegisterRequest, RegisterResponse,
    SessionId, StatusRequest, StatusResponse, Whoami, WsEvent,
};

const FAKE_ACP_PY: &str = r#"
import json, os, sys, time

log_path = os.environ.get("TEST_ACP_LOG")
mode = os.environ.get("TEST_ACP_MODE", "normal")
gate_prefix = os.environ.get("TEST_ACP_GATE")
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
                "agentInfo": {"name": "py-fake-acp", "version": "1.0"}
            }
        })
    elif method == "session/new":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"sessionId": "py-session-1"}
        })
    elif method == "session/cancel":
        if mode != "stop_terminal_gate":
            wait_gate("cancel")
    elif method == "session/prompt":
        turn_idx += 1
        sid = params.get("sessionId", "py-session-1")
        blocks = params.get("prompt") or []
        text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        if mode == "gate_each_turn" or (mode == "stop_terminal_gate" and turn_idx == 1):
            wait_gate(f"turn{turn_idx}")
        if mode == "error_native":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32042, "message": "provider rejected prompt"}
            })
            continue
        if mode == "disconnect_mid_turn":
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"partial:{text}"}
                    }
                }
            })
            sys.exit(0)
        if mode == "hang_forever":
            wait_gate("hang")
            continue
        if mode == "exit_after_turn1" and turn_idx == 1:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": f"reply:{text}"}
                    }
                }
            })
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"}
            })
            sys.stdin.close()
            sys.exit(0)
        if mode == "burst_chunks":
            for i in range(20):
                send({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {"type": "text", "text": f"w{i} "}
                        }
                    }
                })
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"}
            })
            continue
        if mode == "delayed_cancel_settle":
            if gate_prefix:
                with open(f"{gate_prefix}.prompt1.entered", "w", encoding="utf-8") as f:
                    f.write("entered")
            for raw_next in sys.stdin:
                ln = raw_next.strip()
                if not ln:
                    continue
                m2 = json.loads(ln)
                log_frame(m2)
                if m2.get("method") == "session/cancel":
                    time.sleep(0.18)
                    if gate_prefix:
                        with open(f"{gate_prefix}.cancel.settled", "w", encoding="utf-8") as f:
                            f.write("settled")
                    send({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"stopReason": "cancelled"}
                    })
                    break
            continue
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"reply:{text}"}
                }
            }
        })
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"stopReason": "cancelled" if mode == "stop_terminal_gate" and turn_idx == 1 else "end_turn"}
        })
"#;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "nexus-acp-accept-{label}-{}-{n}",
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

fn write_py_acp_script(dir: &Path) -> PathBuf {
    let script = dir.join("fake_acp.py");
    std::fs::write(&script, FAKE_ACP_PY).unwrap();
    script
}

fn py_acp_command(
    dir: &Path,
    mode: &str,
    log_path: &Path,
    gate_prefix: Option<&Path>,
) -> HarnessCommand {
    let script = write_py_acp_script(dir);
    let mut env = vec![
        ("TEST_ACP_MODE".into(), mode.into()),
        (
            "TEST_ACP_LOG".into(),
            log_path.to_string_lossy().into_owned(),
        ),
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

fn logged_prompt_frames(log_path: &Path) -> Vec<serde_json::Value> {
    let Ok(raw) = std::fs::read_to_string(log_path) else {
        return Vec::new();
    };
    raw.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|val| val.get("method").and_then(|m| m.as_str()) == Some("session/prompt"))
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

#[derive(Default)]
struct StubIdentity;

#[async_trait]
impl IdentityPort for StubIdentity {
    async fn register(&self, _: RegisterRequest) -> PortResult<RegisterResponse> {
        unimplemented!()
    }
    async fn whoami(&self, _: &Caller) -> PortResult<Whoami> {
        unimplemented!()
    }
    async fn resolve(&self, _: &str, _: &str) -> PortResult<Caller> {
        unimplemented!()
    }
    async fn members(&self, _: &Caller, _: MemberListRequest) -> PortResult<MemberListResponse> {
        unimplemented!()
    }
    async fn status(&self, _: &Caller, _: StatusRequest) -> PortResult<StatusResponse> {
        unimplemented!()
    }
    async fn heartbeat(&self, _: &Caller) -> PortResult<HeartbeatResponse> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _: &str,
        _: &str,
    ) -> PortResult<nexus_contracts::AssignProjectResponse> {
        unimplemented!()
    }
}

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<WsEvent>>,
    notify: Notify,
}

impl RecordingSink {
    fn snapshot(&self) -> Vec<WsEvent> {
        self.events.lock().unwrap().clone()
    }

    async fn wait_for_count(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = self.notify.notified();
                if self.events.lock().unwrap().len() >= count {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for {count} events; got {:?}",
                self.snapshot()
            )
        });
    }
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
        self.notify.notify_waiters();
    }
}

struct GatedCallerSink {
    shared: Arc<RecordingSink>,
    gate_rx: AsyncMutex<Option<oneshot::Receiver<()>>>,
    entered_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl GatedCallerSink {
    fn new(shared: Arc<RecordingSink>) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        (
            Arc::new(Self {
                shared,
                gate_rx: AsyncMutex::new(Some(release_rx)),
                entered_tx: Mutex::new(Some(entered_tx)),
            }),
            entered_rx,
            release_tx,
        )
    }
}

#[async_trait]
impl EventSink for GatedCallerSink {
    async fn emit(&self, event: WsEvent) {
        if let Some(tx) = self.entered_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        if let Some(rx) = self.gate_rx.lock().await.take() {
            let _ = rx.await;
        }
        self.shared.emit(event).await;
    }
}

struct TestFence {
    write_lock: Arc<AsyncMutex<()>>,
    shutting_down: Arc<AtomicBool>,
    allow_enter: Arc<AtomicBool>,
    entered_count: Arc<AtomicUsize>,
    released_count: Arc<AtomicUsize>,
    before_arm_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl TestFence {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            write_lock: Arc::new(AsyncMutex::new(())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            allow_enter: Arc::new(AtomicBool::new(true)),
            entered_count: Arc::new(AtomicUsize::new(0)),
            released_count: Arc::new(AtomicUsize::new(0)),
            before_arm_hook: None,
        })
    }

    fn with_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Arc<Self> {
        self.before_arm_hook = Some(Arc::new(hook));
        Arc::new(self)
    }
}

struct TestFenceGuard {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    allow_enter: Arc<AtomicBool>,
    entered_count: Arc<AtomicUsize>,
}

impl PromptEntryFenceGuard for TestFenceGuard {
    fn try_enter(&self) -> bool {
        if self.allow_enter.load(Ordering::Acquire) {
            self.entered_count.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }
}

#[async_trait]
impl PromptAcceptanceFence for TestFence {
    async fn acquire_before_shutdown(&self) -> PromptFenceDecision {
        let guard = self.write_lock.clone().lock_owned().await;
        if let Some(hook) = &self.before_arm_hook {
            hook();
        }
        if self.shutting_down.load(Ordering::Acquire) {
            return PromptFenceDecision::DeferredForShutdown;
        }
        PromptFenceDecision::Armed(Box::new(TestFenceGuard {
            _guard: guard,
            allow_enter: self.allow_enter.clone(),
            entered_count: self.entered_count.clone(),
        }))
    }

    fn notify_turn_released(&self) {
        self.released_count.fetch_add(1, Ordering::AcqRel);
    }
}

struct DirectEngineAdapter {
    command: HarnessCommand,
    engine: Arc<AcpEngine>,
}

impl DirectEngineAdapter {
    fn new(command: HarnessCommand, engine: AcpEngine) -> Arc<Self> {
        Arc::new(Self {
            command,
            engine: Arc::new(engine),
        })
    }
}

#[async_trait]
impl Adapter for DirectEngineAdapter {
    async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .new_session(self.command.cwd.as_deref(), &Default::default())
            .await
    }
    async fn resume(&self, _: &str) -> Result<(), nexus_common::NexusError> {
        unimplemented!()
    }
    async fn inject(&self, prompt: String) -> Result<(), nexus_agent::AdapterInjectError> {
        self.engine.inject(prompt).await
    }
    async fn inject_with_accepted_event(
        &self,
        prompt: String,
        accepted_event: Option<nexus_agent::StreamEvent>,
    ) -> Result<(), nexus_agent::AdapterInjectError> {
        self.engine
            .inject_with_accepted_event(prompt, accepted_event)
            .await
    }
    async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<nexus_agent::StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<nexus_agent::StreamEvent>>)
                + Send,
        >,
    ) -> Result<nexus_contracts::BusTurnOutcome, nexus_agent::AdapterInjectError> {
        self.engine
            .inject_with_owned_live_relay(prompt, accepted_event, on_turn_owned)
            .await
    }
    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_agent::AdapterInjectError> {
        self.engine.inject_completion_observed(prompt).await
    }
    async fn stream_updates(
        &self,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
        Ok(self.engine.take_updates())
    }
    async fn interrupt_active_turn(&self) -> Result<(), nexus_common::NexusError> {
        self.engine.cancel_active_turn().await
    }
    async fn stop_active_turn(&self) -> Result<(), nexus_common::NexusError> {
        self.engine.stop_active_turn_native().await
    }
    fn install_live(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<nexus_agent::StreamEvent>> {
        Some(self.engine.install_live())
    }
    fn clear_live(&self) {
        self.engine.clear_live()
    }
    async fn kill(&self) {
        self.engine.kill().await
    }
    fn is_turn_busy(&self) -> bool {
        self.engine.is_turn_busy()
    }
    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        self.engine
            .try_lock_turn_owned()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }
    fn is_idle_for_teardown(&self) -> bool {
        self.engine.is_idle_for_teardown()
    }
    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        self.engine.observe_turn()
    }
    async fn wait_for_turn_idle(&self) {
        self.engine.wait_for_turn_idle().await
    }
    async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: Arc<dyn PromptAcceptanceFence>,
        session_scope: Box<dyn nexus_agent::adapter::SessionAcceptanceScope>,
    ) -> PromptAcceptanceOutcome {
        self.engine
            .submit_prompt_for_acceptance(prompt, fence, session_scope)
            .await
    }
}

fn user_input_event(session: &SessionId, text: &str, cmid: &str) -> WsEvent {
    WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": text,
            "clientMessageId": cmid,
            "name": "operator",
            "kind": "local.human",
        }),
    }
}

fn summarize_events(events: &[WsEvent]) -> Vec<(AgentUpdateKind, String)> {
    events
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate { kind, data, .. } => {
                let label = match kind {
                    AgentUpdateKind::UserInput | AgentUpdateKind::Text => {
                        data["text"].as_str().unwrap_or_default().to_string()
                    }
                    AgentUpdateKind::TurnEnd => data
                        .get("reason")
                        .and_then(|v| v.as_str())
                        .map(|r| format!("error:{r}"))
                        .unwrap_or_else(|| "ok".into()),
                    _ => data.to_string(),
                };
                Some((*kind, label))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn cancel_active_turn_vs_admission_race_zero_deadlock_and_zero_frames() {
    let tmp = TempDir::new("r1-m1-conn-busy");
    let log = tmp.path().join("frames.jsonl");
    let cmd = py_acp_command(tmp.path(), "normal", &log, None);
    let adapter = DirectEngineAdapter::new(cmd, AcpEngine::new());
    adapter.open_session().await.unwrap();

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_m1".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Hold `engine.conn` (exact same lock held by `cancel_active_turn` / disconnect).
    // Admission MUST refuse via nonblocking `conn.try_lock()` without deadlocking or emitting frames.
    let conn_guard = adapter.engine.lock_conn_for_test().await;
    let fence = TestFence::new();
    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        agent.submit_prompt_for_acceptance(
            &sid,
            "should-not-write".into(),
            sink.clone(),
            user_input_event(&sid, "should-not-write", "cm_1"),
            fence.clone(),
        ),
    )
    .await
    .expect("M1: conn.try_lock must never block or deadlock");

    match outcome {
        PromptAcceptanceOutcome::RejectedBeforeWrite(_) => {}
        other => panic!("expected RejectedBeforeWrite when conn is busy, got {other:?}"),
    }
    drop(conn_guard);
    assert_eq!(fence.entered_count.load(Ordering::Acquire), 0);
    assert!(
        logged_prompt_frames(&log).is_empty(),
        "0 frames must be written when conn.try_lock() fails"
    );

    // Also run concurrent `cancel_active_turn` vs `submit_prompt_for_acceptance` race: zero deadlock.
    let cancel_task = {
        let adapter = adapter.clone();
        tokio::spawn(async move { adapter.interrupt_active_turn().await })
    };
    let submit_outcome = tokio::time::timeout(
        Duration::from_secs(2),
        agent.submit_prompt_for_acceptance(
            &sid,
            "race-msg".into(),
            sink.clone(),
            user_input_event(&sid, "race-msg", "cm_race"),
            TestFence::new(),
        ),
    )
    .await
    .expect("concurrent cancel vs admission must never deadlock");
    let _ = cancel_task.await.unwrap();
    if let PromptAcceptanceOutcome::Submitted(receipt) = submit_outcome {
        let _ = receipt.wait().await;
        agent.wait_for_turn_completion(&sid).await.unwrap();
    }
    adapter.kill().await;
}

#[tokio::test]
async fn shutdown_before_fence_returns_deferred_with_zero_frames() {
    let tmp = TempDir::new("r1-shutdown-before");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_shut".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let fence = TestFence::new();
    fence.shutting_down.store(true, Ordering::Release);
    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "blocked-by-shutdown".into(),
            sink.clone(),
            user_input_event(&sid, "blocked-by-shutdown", "cm_shut"),
            fence.clone(),
        )
        .await;
    assert!(matches!(
        outcome,
        PromptAcceptanceOutcome::DeferredForShutdown
    ));
    assert_eq!(fence.entered_count.load(Ordering::Acquire), 0);
    assert!(logged_prompt_frames(&log).is_empty());
    adapter.kill().await;
}

#[tokio::test]
async fn entry_wins_before_shutdown_registers_active_turn_and_drains_cleanly() {
    let tmp = TempDir::new("r1-entry-wins");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_win".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let fence = TestFence::new();
    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "in-flight".into(),
            sink.clone(),
            user_input_event(&sid, "in-flight", "cm_win"),
            fence.clone(),
        )
        .await;
    // ActiveTurnGuard MUST ALREADY be registered synchronously before submit returns!
    assert!(
        agent.active_turn_sessions().contains(&sid),
        "entry winning before shutdown must have ActiveTurnGuard registered before returning"
    );
    let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // Shutdown begins now and waits for active turns; it MUST wait until gate releases.
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;
    let drain = tokio::spawn({
        let agent = agent.clone();
        let sid = sid.clone();
        async move {
            agent.wait_for_turn_completion(&sid).await.unwrap();
            agent
                .flush_pending_projections(Duration::from_secs(2))
                .await;
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !drain.is_finished(),
        "shutdown drain must wait for entered turn"
    );

    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .expect("drain must complete once turn finishes")
        .unwrap();
    assert!(!agent.active_turn_sessions().contains(&sid));
    assert_eq!(
        summarize_events(&sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "in-flight".into()),
            (AgentUpdateKind::Text, "reply:in-flight".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter.kill().await;
}

#[tokio::test]
async fn replaced_session_entry_rejected_before_write_with_zero_frames() {
    let tmp = TempDir::new("r1-replaced-entry");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_rep".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Replace SessionEntry between initial adapter lookup and the synchronous fence!
    let agent_for_hook = agent.clone();
    let sid_for_hook = sid.clone();
    let fence = TestFence {
        write_lock: Arc::new(AsyncMutex::new(())),
        shutting_down: Arc::new(AtomicBool::new(false)),
        allow_enter: Arc::new(AtomicBool::new(true)),
        entered_count: Arc::new(AtomicUsize::new(0)),
        released_count: Arc::new(AtomicUsize::new(0)),
        before_arm_hook: None,
    }
    .with_hook(move || {
        agent_for_hook.bind_session(
            sid_for_hook.clone(),
            "a",
            "p",
            Arc::new(MockAdapter::new()),
            false,
        );
    });

    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "stale-binding".into(),
            sink.clone(),
            user_input_event(&sid, "stale-binding", "cm_rep"),
            fence.clone(),
        )
        .await;
    assert!(matches!(
        outcome,
        PromptAcceptanceOutcome::RejectedBeforeWrite(_)
    ));
    assert_eq!(fence.entered_count.load(Ordering::Acquire), 0);
    assert!(logged_prompt_frames(&log).is_empty());
    adapter.kill().await;
}

#[tokio::test]
async fn wrong_bridge_root_rejected_before_write_with_zero_frames() {
    let tmp = TempDir::new("r1-wrong-root");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    adapter
        .engine
        .rebind_bridge_root_for_test("other-root")
        .await;

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_root".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let fence = TestFence::new();
    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "wrong-root".into(),
            sink.clone(),
            user_input_event(&sid, "wrong-root", "cm_root"),
            fence.clone(),
        )
        .await;
    assert!(matches!(
        outcome,
        PromptAcceptanceOutcome::RejectedBeforeWrite(_)
    ));
    assert_eq!(fence.entered_count.load(Ordering::Acquire), 0);
    assert!(logged_prompt_frames(&log).is_empty());
    adapter.kill().await;
}

#[tokio::test]
async fn expired_attempt_deadline_rejected_before_write_with_zero_frames() {
    let tmp = TempDir::new("r1-expired");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r1_exp".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let before_obs = adapter.engine.observe_turn();
    let fence = TestFence::new();
    fence.allow_enter.store(false, Ordering::Release);
    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "expired-attempt".into(),
            sink.clone(),
            user_input_event(&sid, "expired-attempt", "cm_exp"),
            fence.clone(),
        )
        .await;
    assert!(matches!(
        outcome,
        PromptAcceptanceOutcome::RejectedBeforeWrite(_)
    ));
    assert_eq!(fence.entered_count.load(Ordering::Acquire), 0);
    assert!(logged_prompt_frames(&log).is_empty());
    assert_eq!(
        adapter.engine.observe_turn(),
        before_obs,
        "expired try_enter must perform zero mutations to prompt_evidence"
    );
    adapter.kill().await;
}

#[tokio::test]
async fn cp1_1_postponed_first_poll_preserves_strict_two_turn_projection_order() {
    let tmp = TempDir::new("r2-cp1-first-poll");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r2_fp".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Postpone ProjectionTask1's VERY FIRST POLL via the deterministic start gate!
    let (p1_gate_tx, p1_gate_rx) = oneshot::channel();
    agent.set_next_projection_start_gate(&sid, p1_gate_rx);

    // Turn 1: settles AcceptedWritten AND finishes native work while ProjectionTask1 hasn't polled!
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "turn-one".into(),
            shared_sink.clone(),
            user_input_event(&sid, "turn-one", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("Turn 1 expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    agent.wait_for_turn_completion(&sid).await.unwrap();
    assert!(
        !adapter.is_turn_busy(),
        "Turn 1 must release turn_lock even while ProjectionTask1's first poll is postponed"
    );

    // Turn 2: runs and finishes native work completely while ProjectionTask1 STILL hasn't polled!
    let PromptAcceptanceOutcome::Submitted(r2) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "turn-two".into(),
            shared_sink.clone(),
            user_input_event(&sid, "turn-two", "cm_2"),
            TestFence::new(),
        )
        .await
    else {
        panic!("Turn 2 expected Submitted");
    };
    assert_eq!(r2.wait().await, PromptTransportReceipt::AcceptedWritten);
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // Give ProjectionTask2 plenty of polls — it MUST stay parked behind Turn 1's projection_tail!
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "ProjectionTask2 MUST NOT overtake postponed ProjectionTask1; got {:?}",
        shared_sink.snapshot()
    );

    // Release ProjectionTask1's first poll -> strict FIFO stream order!
    let _ = p1_gate_tx.send(());
    shared_sink.wait_for_count(6).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "turn-one".into()),
            (AgentUpdateKind::Text, "reply:turn-one".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::UserInput, "turn-two".into()),
            (AgentUpdateKind::Text, "reply:turn-two".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter.kill().await;
}

#[tokio::test]
async fn held_caller_sink_settles_accepted_written_early_and_gates_output_behind_user_input() {
    let tmp = TempDir::new("r2-held-sink");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r2_sink".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let (caller_sink, entered_rx, release_tx) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "held-sink-msg".into(),
            caller_sink,
            user_input_event(&sid, "held-sink-msg", "cm_sink"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };

    // AcceptedWritten settles immediately even though caller sink is held!
    let settled = tokio::time::timeout(Duration::from_secs(2), receipt.wait())
        .await
        .expect("AcceptedWritten must not block on caller sink");
    assert_eq!(settled, PromptTransportReceipt::AcceptedWritten);

    // Wait for ProjectionTask1 to enter caller_sink and native work to finish.
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // ZERO assistant chunks or TurnEnd may be emitted before UserInput completes!
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "assistant output must stay gated behind UserInput"
    );

    let _ = release_tx.send(());
    shared_sink.wait_for_count(3).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "held-sink-msg".into()),
            (AgentUpdateKind::Text, "reply:held-sink-msg".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter.kill().await;
}

#[tokio::test]
async fn cp1_2_write_uncertain_behind_held_turn1_never_emits_fake_user_input_never_bypasses_and_never_blocks_supervisor(
) {
    let tmp = TempDir::new("r2-cp1-write-uncertain");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "exit_after_turn1", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r2_wu".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Turn 1: hold its caller sink, let Turn 1 native complete (child exits right after Turn 1!).
    let (caller_sink_1, entered_rx_1, release_tx_1) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "turn-one".into(),
            caller_sink_1,
            user_input_event(&sid, "turn-one", "cm_wu_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("Turn 1 expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), entered_rx_1)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // Now the child closes stdin/exits; wait briefly or submit Turn 2 to hit WriteUncertain (or
    // force broken pipe if bridge disconnect hasn't raced ahead yet).
    // If child already disconnected `Bridge.state.connected == false`, re-test with a fresh child
    // that closes stdin right after Turn 1 without disconnecting before handoff — wait: in
    // `exit_after_turn1`, if `read()` sees EOF before Turn 2 enters fence, Turn 2 gets
    // RejectedBeforeWrite. So instead, use a child that stays alive (`normal` or `hang_forever`)
    // and test with a child that closes stdin ONLY (keeps stdout open so `Bridge` stays connected,
    // making `stdin.write_all` return BrokenPipe = guaranteed `WriteUncertain`!).
    let _ = release_tx_1.send(());
    adapter.kill().await;

    // Fresh deterministic WriteUncertain child: keeps stdout open while closing stdin after Turn 1!
    let script_path = tmp.path().join("close_stdin_after_t1.py");
    std::fs::write(
        &script_path,
        r#"
import json, os, sys, time

for raw in sys.stdin:
    msg = json.loads(raw.strip())
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req_id,"result":{"protocolVersion":1,"agentCapabilities":{},"agentInfo":{"name":"wu","version":"1"}}}) + "\n")
        sys.stdout.flush()
    elif method == "session/new":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req_id,"result":{"sessionId":"wu-sess-1"}}) + "\n")
        sys.stdout.flush()
    elif method == "session/prompt":
        sid = msg["params"]["sessionId"]
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"reply:t1"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req_id,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        # Close stdin FD (fd 0) so the next write from Bridge gets BrokenPipe (WriteUncertain),
        # while keeping stdout open so Bridge.state.connected stays true through pre-entry fence!
        os.close(0)
        time.sleep(30)
"#,
    )
    .unwrap();
    let wu_adapter = DirectEngineAdapter::new(
        HarnessCommand {
            program: "python3".into(),
            args: vec!["-u".into(), script_path.to_string_lossy().into_owned()],
            cwd: Some(tmp.path().to_string_lossy().into_owned()),
            env: vec![],
        },
        AcpEngine::new(),
    );
    wu_adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r2_wu_2".into());
    agent.bind_session(sid.clone(), "a", "p", wu_adapter.clone(), false);

    let (caller_sink_1, entered_rx_1, release_tx_1) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "t1".into(),
            caller_sink_1,
            user_input_event(&sid, "t1", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("Turn 1 expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), entered_rx_1)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();
    // Wait briefly so child has executed os.close(0) while keeping stdout open.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Submit Turn 2 while Turn 1's projection is STILL held!
    let fence2 = TestFence::new();
    let PromptAcceptanceOutcome::Submitted(r2) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "t2-will-fail-write".into(),
            shared_sink.clone(),
            user_input_event(&sid, "t2-will-fail-write", "cm_2"),
            fence2.clone(),
        )
        .await
    else {
        panic!("Turn 2 expected Submitted (stdout still open, stdin closed -> WriteUncertain)");
    };
    let receipt2 = tokio::time::timeout(Duration::from_secs(2), r2.wait())
        .await
        .expect("Turn 2 WriteUncertain must settle immediately without waiting on Turn 1 sink");
    assert!(
        matches!(receipt2, PromptTransportReceipt::WriteUncertain { .. }),
        "expected WriteUncertain, got {receipt2:?}"
    );
    // Native Turn Supervisor 2 MUST release turn_lock and ActiveTurnGuard IMMEDIATELY!
    tokio::time::timeout(Duration::from_secs(2), agent.wait_for_turn_completion(&sid))
        .await
        .expect("Turn 2 supervisor must release ActiveTurnGuard without blocking on Turn 1 sink")
        .unwrap();
    assert!(!wu_adapter.is_turn_busy());
    assert!(fence2.released_count.load(Ordering::Acquire) >= 1);

    // While Turn 1 is STILL held, Turn 2's error TurnEnd MUST NOT have bypassed Turn 1!
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "Turn 2 WriteUncertain error TurnEnd must wait behind held Turn 1; got {:?}",
        shared_sink.snapshot()
    );

    // Release Turn 1 -> Turn 1 completes cleanly, THEN Turn 2 emits ONLY structured error TurnEnd (ZERO fake UserInput!).
    let _ = release_tx_1.send(());
    shared_sink.wait_for_count(4).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "t1".into()),
            (AgentUpdateKind::Text, "reply:t1".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::TurnEnd, "error:disconnected".into()),
        ]
    );
    wu_adapter.kill().await;
}

#[tokio::test]
async fn existing_prompt_observed_stays_completion_bound_and_respects_projection_tail_ordering() {
    let tmp = TempDir::new("r2-prompt-observed");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r2_po".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Turn 1: acceptance turn with held caller sink.
    let (caller_sink_1, entered_rx_1, release_tx_1) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "accept-1".into(),
            caller_sink_1,
            user_input_event(&sid, "accept-1", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;
    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered_rx_1)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // Turn 2: existing completion-bound `Agent::prompt_observed`!
    // Must NOT return before native Turn 2 completes, AND its projection must wait behind Turn 1!
    let po_task = {
        let agent = agent.clone();
        let sid = sid.clone();
        let sink = shared_sink.clone();
        tokio::spawn(async move {
            agent
                .prompt_observed(
                    &sid,
                    "observed-2".into(),
                    sink,
                    user_input_event(&sid, "observed-2", "cm_2"),
                )
                .await
        })
    };
    wait_for_file(&PathBuf::from(format!("{}.turn2.entered", gate.display()))).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !po_task.is_finished(),
        "prompt_observed must stay strictly completion-bound"
    );

    // Complete native Turn 2 while Turn 1's projection is STILL held!
    std::fs::write(format!("{}.turn2.release", gate.display()), b"go").unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "prompt_observed projection must wait behind Turn 1's projection_tail; got {:?}",
        shared_sink.snapshot()
    );

    // Release Turn 1 -> strict ordering: Turn 1 then Turn 2, then prompt_observed finishes!
    let _ = release_tx_1.send(());
    tokio::time::timeout(Duration::from_secs(5), po_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "accept-1".into()),
            (AgentUpdateKind::Text, "reply:accept-1".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::UserInput, "observed-2".into()),
            (AgentUpdateKind::Text, "reply:observed-2".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter.kill().await;
}

#[tokio::test]
async fn post_acceptance_native_error_disconnect_timeout_cancel_emit_structured_turn_end() {
    // 1. native_error (preserves exact source code -32042 and message)
    {
        let tmp = TempDir::new("r2-err-native");
        let log = tmp.path().join("frames.jsonl");
        let adapter = DirectEngineAdapter::new(
            py_acp_command(tmp.path(), "error_native", &log, None),
            AcpEngine::new(),
        );
        adapter.open_session().await.unwrap();
        let sink = Arc::new(RecordingSink::default());
        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(StubIdentity),
            sink.clone(),
        );
        let sid = SessionId("s_err_native".into());
        agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);
        let PromptAcceptanceOutcome::Submitted(r) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "boom".into(),
                sink.clone(),
                user_input_event(&sid, "boom", "cm_1"),
                TestFence::new(),
            )
            .await
        else {
            panic!("expected Submitted");
        };
        assert_eq!(r.wait().await, PromptTransportReceipt::AcceptedWritten);
        sink.wait_for_count(2).await;
        let events = sink.snapshot();
        match &events[1] {
            WsEvent::AgentUpdate { kind, data, .. } => {
                assert_eq!(*kind, AgentUpdateKind::TurnEnd);
                assert_eq!(data["outcome"], "error");
                assert_eq!(data["reason"], "native_error");
                assert_eq!(data["code"], -32042);
                assert!(
                    data["message"]
                        .as_str()
                        .unwrap()
                        .contains("provider rejected prompt"),
                    "got {data}"
                );
            }
            other => panic!("unexpected event {other:?}"),
        }
        adapter.kill().await;
    }

    // 2. disconnected mid-turn (retains partial output, emits structured TurnEnd disconnected)
    {
        let tmp = TempDir::new("r2-err-disc");
        let log = tmp.path().join("frames.jsonl");
        let adapter = DirectEngineAdapter::new(
            py_acp_command(tmp.path(), "disconnect_mid_turn", &log, None),
            AcpEngine::new(),
        );
        adapter.open_session().await.unwrap();
        let sink = Arc::new(RecordingSink::default());
        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(StubIdentity),
            sink.clone(),
        );
        let sid = SessionId("s_err_disc".into());
        agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);
        let PromptAcceptanceOutcome::Submitted(r) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "cut".into(),
                sink.clone(),
                user_input_event(&sid, "cut", "cm_2"),
                TestFence::new(),
            )
            .await
        else {
            panic!("expected Submitted");
        };
        assert_eq!(r.wait().await, PromptTransportReceipt::AcceptedWritten);
        sink.wait_for_count(3).await;
        assert_eq!(
            summarize_events(&sink.snapshot()),
            vec![
                (AgentUpdateKind::UserInput, "cut".into()),
                (AgentUpdateKind::Text, "partial:cut".into()),
                (AgentUpdateKind::TurnEnd, "error:disconnected".into()),
            ]
        );
        adapter.kill().await;
    }

    // 3. timeout (bounded per-engine turn timeout -> structured TurnEnd timeout)
    {
        let tmp = TempDir::new("r2-err-timeout");
        let log = tmp.path().join("frames.jsonl");
        let gate = tmp.path().join("gate");
        let adapter = DirectEngineAdapter::new(
            py_acp_command(tmp.path(), "hang_forever", &log, Some(&gate)),
            AcpEngine::new().with_turn_timeout(Duration::from_millis(120)),
        );
        adapter.open_session().await.unwrap();
        let sink = Arc::new(RecordingSink::default());
        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(StubIdentity),
            sink.clone(),
        );
        let sid = SessionId("s_err_to".into());
        agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);
        let PromptAcceptanceOutcome::Submitted(r) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "slow".into(),
                sink.clone(),
                user_input_event(&sid, "slow", "cm_3"),
                TestFence::new(),
            )
            .await
        else {
            panic!("expected Submitted");
        };
        assert_eq!(r.wait().await, PromptTransportReceipt::AcceptedWritten);
        sink.wait_for_count(2).await;
        assert_eq!(
            summarize_events(&sink.snapshot()),
            vec![
                (AgentUpdateKind::UserInput, "slow".into()),
                (AgentUpdateKind::TurnEnd, "error:timeout".into()),
            ]
        );
        adapter.kill().await;
    }

    // 4. cancelled mid-turn (session/cancel -> structured TurnEnd cancelled)
    {
        let tmp = TempDir::new("r2-err-cancel");
        let log = tmp.path().join("frames.jsonl");
        let gate = tmp.path().join("gate");
        let adapter = DirectEngineAdapter::new(
            py_acp_command(tmp.path(), "hang_forever", &log, Some(&gate)),
            AcpEngine::new(),
        );
        adapter.open_session().await.unwrap();
        let sink = Arc::new(RecordingSink::default());
        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(StubIdentity),
            sink.clone(),
        );
        let sid = SessionId("s_err_cancel".into());
        agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);
        let PromptAcceptanceOutcome::Submitted(r) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "cancel-me".into(),
                sink.clone(),
                user_input_event(&sid, "cancel-me", "cm_4"),
                TestFence::new(),
            )
            .await
        else {
            panic!("expected Submitted");
        };
        assert_eq!(r.wait().await, PromptTransportReceipt::AcceptedWritten);
        wait_for_file(&PathBuf::from(format!("{}.hang.entered", gate.display()))).await;
        agent.interrupt_active_turn(&sid).await.unwrap();
        sink.wait_for_count(2).await;
        assert_eq!(
            summarize_events(&sink.snapshot()),
            vec![
                (AgentUpdateKind::UserInput, "cancel-me".into()),
                (AgentUpdateKind::TurnEnd, "error:cancelled".into()),
            ]
        );
        adapter.kill().await;
    }
}

#[tokio::test]
async fn dropped_receipt_receiver_keeps_turn_serialized_and_cleans_up() {
    let tmp = TempDir::new("r2-drop-receipt");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_r2_drop".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "drop-caller".into(),
            sink.clone(),
            user_input_event(&sid, "drop-caller", "cm_drop"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    // Drop the receipt receiver immediately (simulating caller timeout/cancel).
    drop(receipt);

    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;
    assert!(
        adapter.is_turn_busy(),
        "turn_lock must stay held even after receipt receiver is dropped"
    );
    assert!(agent.active_turn_sessions().contains(&sid));

    // A second submission right now must see BusyDeferred (0 frames!).
    let busy = agent
        .submit_prompt_for_acceptance(
            &sid,
            "second".into(),
            sink.clone(),
            user_input_event(&sid, "second", "cm_2"),
            TestFence::new(),
        )
        .await;
    assert!(matches!(busy, PromptAcceptanceOutcome::BusyDeferred));
    assert_eq!(logged_prompt_frames(&log).len(), 1);

    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();
    assert!(!adapter.is_turn_busy());
    sink.wait_for_count(3).await;
    adapter.kill().await;
}

#[tokio::test]
async fn exact_relay_token_cleanup_never_clears_replacement_relay() {
    let engine = AcpEngine::new();
    let (token1, mut rx1) = engine.install_live_owned_for_test();
    let (token2, mut rx2) = engine.install_live_owned_for_test();
    assert_ne!(token1, token2);

    // Clearing old token1 MUST NOT clear token2's active relay!
    engine.clear_live_owned_for_test(token1);
    assert!(rx1.try_recv().is_err());

    // Push an event through the engine; replacement rx2 must still receive it!
    engine.push_test_event_for_test(nexus_agent::StreamEvent::text("still-alive"));
    let ev = tokio::time::timeout(Duration::from_secs(1), rx2.recv())
        .await
        .unwrap()
        .expect("replacement relay must still be active after stale token clear");
    assert_eq!(ev.data["text"], "still-alive");

    // Clearing exact token2 closes rx2 cleanly.
    engine.clear_live_owned_for_test(token2);
    assert!(rx2.recv().await.is_none());
}

#[tokio::test]
async fn legacy_prompt_overlap_with_accepted_turn_never_steals_live_output() {
    let tmp = TempDir::new("r1-legacy-overlap");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r1_legacy_overlap".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Hold accepted Turn 1 inside the native peer.
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "T1".into(),
            shared_sink.clone(),
            user_input_event(&sid, "T1", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted for T1");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;

    // Submit legacy fire-and-forget Agent::prompt Turn 2 while Turn 1 is still executing.
    // Give its spawned relay_turn plenty of time to park on turn_lock before releasing T1.
    agent.prompt(&sid, "T2".into()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Release Turn 1, wait for Turn 2 to enter, then release Turn 2.
    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    wait_for_file(&PathBuf::from(format!("{}.turn2.entered", gate.display()))).await;
    std::fs::write(format!("{}.turn2.release", gate.display()), b"go").unwrap();

    shared_sink.wait_for_count(6).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "T1".into()),
            (AgentUpdateKind::Text, "reply:T1".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::UserInput, "T2".into()),
            (AgentUpdateKind::Text, "reply:T2".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ],
        "legacy Agent::prompt waiting behind an active accepted turn must never steal T1's live relay"
    );
    adapter.kill().await;
}

#[tokio::test]
async fn queued_bus_overlap_with_accepted_turn_never_steals_live_output() {
    use nexus_contracts::batch::{BatchCounts, BatchMessage};
    use nexus_contracts::{Kind, MessageId, NexusBatch, Scope};

    let tmp = TempDir::new("r1-bus-overlap");
    let log = tmp.path().join("frames.jsonl");
    let gate = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    ));
    let sid = SessionId("s_r1_bus_overlap".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Hold accepted Turn 1 inside the native peer.
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "T1".into(),
            shared_sink.clone(),
            user_input_event(&sid, "T1", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted for T1");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;

    // Overlap a queued-bus observed turn (inject_turn_observed) while T1 is executing.
    let mid = MessageId("m_bus_t2".into());
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: mid.clone(),
            from: "owner".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "BUS_T2".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![mid.clone()],
        thread_message_ids: vec![],
        message_ids: vec![mid],
    };
    let bus_handle = tokio::spawn({
        let agent = Arc::clone(&agent);
        let sid = sid.clone();
        let sink = shared_sink.clone();
        async move {
            agent
                .inject_turn_observed(
                    &sid,
                    &batch,
                    sink,
                    user_input_event(&sid, "BUS_T2", "cm_bus_2"),
                )
                .await
                .unwrap();
        }
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Release Turn 1, wait for bus Turn 2 to enter, then release Turn 2.
    std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
    wait_for_file(&PathBuf::from(format!("{}.turn2.entered", gate.display()))).await;
    std::fs::write(format!("{}.turn2.release", gate.display()), b"go").unwrap();
    bus_handle.await.unwrap();

    shared_sink.wait_for_count(6).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "T1".into()),
            (AgentUpdateKind::Text, "reply:T1".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::UserInput, "BUS_T2".into()),
            (AgentUpdateKind::Text, "reply:BUS_T2".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ],
        "queued-bus inject_turn_observed waiting behind an active accepted turn must never steal T1's live relay"
    );
    adapter.kill().await;
}

#[tokio::test]
async fn aborted_middle_prompt_observed_preserves_transitive_fifo_order() {
    let tmp = TempDir::new("r2-abort-middle");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    ));
    let sid = SessionId("s_r2_abort_middle".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // Turn 1: accepted turn with held caller sink.
    let (t1_caller_sink, t1_entered_rx, t1_release_tx) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "T1".into(),
            t1_caller_sink,
            user_input_event(&sid, "T1", "cm_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted for T1");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), t1_entered_rx)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // Turn 2: completion-bound prompt_observed completes native work and parks on T1's projection slot.
    let t2_handle = tokio::spawn({
        let agent = Arc::clone(&agent);
        let sid = sid.clone();
        let sink = shared_sink.clone();
        async move {
            let _ = agent
                .prompt_observed(
                    &sid,
                    "T2".into(),
                    sink,
                    user_input_event(&sid, "T2", "cm_2"),
                )
                .await;
        }
    });
    // Wait until T2's native prompt has completed and released turn_lock/active_turn.
    tokio::time::timeout(Duration::from_secs(2), async {
        while logged_prompt_frames(&log).len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();
    // Give T2 a moment to park on prev_proj_rx behind held T1, then abort T2!
    tokio::time::sleep(Duration::from_millis(30)).await;
    t2_handle.abort();
    let _ = t2_handle.await;

    // Turn 3: accepted turn completes native work while T1's caller sink is STILL held!
    let PromptAcceptanceOutcome::Submitted(r3) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "T3".into(),
            shared_sink.clone(),
            user_input_event(&sid, "T3", "cm_3"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted for T3");
    };
    assert_eq!(r3.wait().await, PromptTransportReceipt::AcceptedWritten);
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // T3 MUST NOT overtake held T1 even though middle T2 was aborted!
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "aborting middle prompt_observed T2 must preserve transitive FIFO behind held T1; got {:?}",
        summarize_events(&shared_sink.snapshot())
    );

    // Release T1 -> T1 emits completely, then T3 wakes and emits completely (zero deadlock!).
    let _ = t1_release_tx.send(());
    shared_sink.wait_for_count(6).await;
    assert_eq!(
        summarize_events(&shared_sink.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "T1".into()),
            (AgentUpdateKind::Text, "reply:T1".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
            (AgentUpdateKind::UserInput, "T3".into()),
            (AgentUpdateKind::Text, "reply:T3".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter.kill().await;
}

#[tokio::test]
async fn flush_pending_projections_timeout_aborts_and_joins_held_emitter() {
    // Part A: timeout branch — held caller sink stays blocked past flush budget; flush MUST
    // abort + join the task so releasing the sink afterward emits ZERO post-flush events.
    let tmp = TempDir::new("r3-flush-timeout");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r3_timeout".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let (held_sink, entered_rx, release_tx) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "held-flush".into(),
            held_sink,
            user_input_event(&sid, "held-flush", "cm_f1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // First flush times out and must abort + join the blocked emitter.
    agent
        .flush_pending_projections(Duration::from_millis(40))
        .await;
    // Second flush is a clean no-op.
    agent
        .flush_pending_projections(Duration::from_millis(40))
        .await;

    // Release the held sink: ZERO post-flush events may emit!
    let _ = release_tx.send(());
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "timed-out flush_pending_projections must abort+join blocked emitter, not detach it; got {:?}",
        summarize_events(&shared_sink.snapshot())
    );
    adapter.kill().await;

    // Part B: normal mirror — releasing sink before flush completes all 3 events before flush returns.
    let tmp2 = TempDir::new("r3-flush-normal");
    let log2 = tmp2.path().join("frames.jsonl");
    let adapter2 = DirectEngineAdapter::new(
        py_acp_command(tmp2.path(), "normal", &log2, None),
        AcpEngine::new(),
    );
    adapter2.open_session().await.unwrap();
    let shared_sink2 = Arc::new(RecordingSink::default());
    let agent2 = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink2.clone(),
    );
    let sid2 = SessionId("s_r3_normal".into());
    agent2.bind_session(sid2.clone(), "a", "p", adapter2.clone(), false);

    let (held_sink2, entered_rx2, release_tx2) = GatedCallerSink::new(shared_sink2.clone());
    let PromptAcceptanceOutcome::Submitted(r2) = agent2
        .submit_prompt_for_acceptance(
            &sid2,
            "normal-flush".into(),
            held_sink2,
            user_input_event(&sid2, "normal-flush", "cm_f2"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(r2.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), entered_rx2)
        .await
        .unwrap()
        .unwrap();
    agent2.wait_for_turn_completion(&sid2).await.unwrap();

    let _ = release_tx2.send(());
    agent2
        .flush_pending_projections(Duration::from_secs(2))
        .await;
    assert_eq!(
        summarize_events(&shared_sink2.snapshot()),
        vec![
            (AgentUpdateKind::UserInput, "normal-flush".into()),
            (AgentUpdateKind::Text, "reply:normal-flush".into()),
            (AgentUpdateKind::TurnEnd, "ok".into()),
        ]
    );
    adapter2.kill().await;
}

#[tokio::test]
async fn aborted_bus_caller_while_service_sink_held_never_leaks_orphan_drain_without_turn_end() {
    use nexus_contracts::batch::{BatchCounts, BatchMessage};
    use nexus_contracts::{Kind, MessageId, NexusBatch, Scope};

    let tmp = TempDir::new("r1-bus-abort-drain");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let (gated_service_sink, sink_entered_rx, sink_release_tx) =
        GatedCallerSink::new(shared_sink.clone());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        gated_service_sink,
    ));
    let sid = SessionId("s_r1_bus_abort_drain".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let mid = MessageId("m_bus_abort".into());
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: mid.clone(),
            from: "owner".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "BUS_ABORT".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![mid.clone()],
        thread_message_ids: vec![],
        message_ids: vec![mid],
    };

    let bus_handle = tokio::spawn({
        let agent = Arc::clone(&agent);
        let sid = sid.clone();
        let sink = shared_sink.clone();
        async move {
            let _ = agent
                .inject_turn_observed(
                    &sid,
                    &batch,
                    sink,
                    user_input_event(&sid, "BUS_ABORT", "cm_bus_abort"),
                )
                .await;
        }
    });

    // Wait until the drain task has entered the held service sink AND native prompt completed
    // (so relay_turn has passed inject_with_owned_live_relay and is now awaiting the drain handle).
    tokio::time::timeout(Duration::from_secs(2), sink_entered_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), adapter.wait_for_turn_idle())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Abort the bus caller while relay_turn is parked at drain.await.
    bus_handle.abort();
    let _ = bus_handle.await;

    // Release the held service sink: the aborted drain task MUST NOT emit orphan UserInput/reply
    // events without a matching TurnEnd!
    let _ = sink_release_tx.send(());
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "aborting inject_turn_observed during drain.await must abort the drain task instead of leaking orphan events without TurnEnd; got {:?}",
        summarize_events(&shared_sink.snapshot())
    );
    adapter.kill().await;
}

#[tokio::test]
async fn outer_timeout_cancelling_flush_pending_projections_aborts_and_retains_handles() {
    let tmp = TempDir::new("r3-outer-cancel");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let shared_sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        shared_sink.clone(),
    );
    let sid = SessionId("s_r3_outer_cancel".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let (held_sink, entered_rx, release_tx) = GatedCallerSink::new(shared_sink.clone());
    let PromptAcceptanceOutcome::Submitted(r1) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "outer-cancel".into(),
            held_sink,
            user_input_event(&sid, "outer-cancel", "cm_oc1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(r1.wait().await, PromptTransportReceipt::AcceptedWritten);
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();

    // Simulate main.rs outer graceful_drain timeout firing before the inner flush timeout.
    let outer = tokio::time::timeout(
        Duration::from_millis(15),
        agent.flush_pending_projections(Duration::from_secs(1)),
    )
    .await;
    assert!(outer.is_err(), "outer timeout must cancel inner flush");

    // Second flush deterministically joins any retained aborted handles.
    agent
        .flush_pending_projections(Duration::from_millis(100))
        .await;

    // Releasing the held sink after outer cancellation MUST emit ZERO events!
    let _ = release_tx.send(());
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        shared_sink.snapshot().is_empty(),
        "outer cancellation of flush_pending_projections must abort unfinished emitters instead of detaching them; got {:?}",
        summarize_events(&shared_sink.snapshot())
    );
    adapter.kill().await;
}

#[tokio::test]
async fn acp_cancel_waits_for_prompt_settlement_before_returning() {
    let tmp = TempDir::new("t1168-cancel-settle");
    let log = tmp.path().join("frames.jsonl");
    let gate_prefix = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(
            tmp.path(),
            "delayed_cancel_settle",
            &log,
            Some(&gate_prefix),
        ),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1168_cancel_settle".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "long-turn".into(),
            sink.clone(),
            user_input_event(&sid, "long-turn", "cm_c1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    let entered = PathBuf::from(format!("{}.prompt1.entered", gate_prefix.display()));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "prompt1 never entered"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let start = tokio::time::Instant::now();
    agent.interrupt_active_turn(&sid).await.unwrap();
    let elapsed = start.elapsed();
    let settled = PathBuf::from(format!("{}.cancel.settled", gate_prefix.display()));
    assert!(
        settled.exists() && elapsed >= Duration::from_millis(120),
        "cancel_active_turn must wait for active session/prompt to settle StopReason::Cancelled before returning (settled={}, elapsed={elapsed:?})",
        settled.exists()
    );
    adapter.kill().await;
}

#[tokio::test]
async fn acp_streaming_coalesces_burst_text_deltas() {
    let tmp = TempDir::new("t1168-burst-coalesce");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "burst_chunks", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1168_burst".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "burst".into(),
            sink.clone(),
            user_input_event(&sid, "burst", "cm_b1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );
    agent.wait_for_turn_completion(&sid).await.unwrap();
    agent
        .flush_pending_projections(Duration::from_secs(2))
        .await;

    let events = sink.snapshot();
    let text_chunks: Vec<&str> = events
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => data.get("text").and_then(|v| v.as_str()),
            _ => None,
        })
        .collect();
    let combined: String = text_chunks.iter().copied().collect();
    let expected: String = (0..20).map(|i| format!("w{i} ")).collect();
    assert_eq!(
        combined, expected,
        "all 20 burst words must arrive intact in order"
    );
    assert!(
        text_chunks.len() < 10,
        "20 rapid burst text deltas must coalesce into fewer emitted frames, got {} frames: {text_chunks:?}",
        text_chunks.len()
    );
    adapter.kill().await;
}

#[tokio::test]
async fn steer_via_prompt_keeps_stream_and_turn_lock_open_when_first_request_finishes_first() {
    use nexus_agent::NativeSteerOutcome;
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new("t1168-r2-steer-fifo");
    let script = tmp.path().join("fifo_steer_acp.py");
    let log = tmp.path().join("frames.jsonl");
    let req1_seen = tmp.path().join("req1.seen");
    let req1_done = tmp.path().join("req1.done");
    let req2_release = tmp.path().join("req2.release");
    let py = r#"#!/usr/bin/env python3
import json, os, sys, threading, time

log_path = os.environ["TEST_FRAME_LOG"]
req1_seen = os.environ["TEST_REQ1_SEEN"]
req1_done = os.environ["TEST_REQ1_DONE"]
req2_release = os.environ["TEST_REQ2_RELEASE"]
lock = threading.Lock()
prompts = []

def send(obj):
    with lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def finish_fifo(req1_id, req2_id):
    # Answer req1 FIRST (FIFO), then stream steered output, then wait for gate before answering req2.
    send({"jsonrpc": "2.0", "id": req1_id, "result": {"stopReason": "end_turn"}})
    open(req1_done, "w").write("done")
    time.sleep(0.08)
    for chunk in ("steered-a ", "steered-b"):
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "s_fifo_1",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": chunk},
                },
            },
        })
    deadline = time.time() + 5.0
    while not os.path.exists(req2_release) and time.time() < deadline:
        time.sleep(0.01)
    send({"jsonrpc": "2.0", "id": req2_id, "result": {"stopReason": "end_turn"}})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    with open(log_path, "a") as f:
        f.write(json.dumps(msg) + "\n")
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "Antigravity ACP Server", "version": "1.5.14"},
                "agentCapabilities": {"loadSession": True},
            },
        })
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": "s_fifo_1"}})
    elif method == "session/prompt":
        prompts.append(req_id)
        if len(prompts) == 1:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "s_fifo_1",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "req1-part "},
                    },
                },
            })
            open(req1_seen, "w").write("1")
        elif len(prompts) == 2:
            threading.Thread(target=finish_fifo, args=(prompts[0], prompts[1]), daemon=True).start()
"#;
    std::fs::write(&script, py).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();

    let cmd = HarnessCommand {
        program: "python3".into(),
        args: vec![script.display().to_string()],
        cwd: Some(tmp.path().display().to_string()),
        env: vec![
            ("TEST_FRAME_LOG".into(), log.display().to_string()),
            ("TEST_REQ1_SEEN".into(), req1_seen.display().to_string()),
            ("TEST_REQ1_DONE".into(), req1_done.display().to_string()),
            (
                "TEST_REQ2_RELEASE".into(),
                req2_release.display().to_string(),
            ),
        ],
    };
    let adapter = DirectEngineAdapter::new(cmd, AcpEngine::new());
    adapter.open_session().await.unwrap();

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1168_r2_fifo".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "turn 1".into(),
            sink.clone(),
            user_input_event(&sid, "turn 1", "cm_r2_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // Wait until req1 is active inside the bridge.
    let wait_seen = tokio::time::timeout(Duration::from_secs(3), async {
        while !req1_seen.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(wait_seen.is_ok(), "req1 never reached bridge");

    // Inject concurrent mid-turn steer via steer_via_prompt.
    let steer_res = adapter
        .engine
        .steer_via_prompt("redirect in place".into())
        .await
        .expect("mid-turn steer_via_prompt must succeed");
    assert_eq!(steer_res, NativeSteerOutcome::Injected);

    // Wait until req1 has ALREADY been answered by the bridge while req2 is still in flight.
    let wait_req1_done = tokio::time::timeout(Duration::from_secs(3), async {
        while !req1_done.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(wait_req1_done.is_ok(), "req1 never answered");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Even AFTER req1 answered end_turn, turn_lock MUST stay held and TurnEnd MUST NOT have
    // emitted while req2 is still running!
    assert!(
        adapter.is_turn_busy(),
        "turn_lock must remain held after req1 answers until tracked req2 settles"
    );
    assert!(
        !sink.snapshot().iter().any(|ev| matches!(
            ev,
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::TurnEnd,
                ..
            }
        )),
        "TurnEnd must not emit while tracked steer req2 is still in flight"
    );

    // Release req2 -> turn completes cleanly and all steered text arrived BEFORE TurnEnd.
    std::fs::write(&req2_release, "go").unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();
    agent
        .flush_pending_projections(Duration::from_secs(2))
        .await;

    let events = sink.snapshot();
    let turn_end_idx = events
        .iter()
        .position(|ev| {
            matches!(
                ev,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::TurnEnd,
                    ..
                }
            )
        })
        .expect("TurnEnd must emit once req2 completes");
    let text_before_end: String = events[..turn_end_idx]
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => data.get("text").and_then(|v| v.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        text_before_end, "req1-part steered-a steered-b",
        "all post-req1 steered chunks must stream before TurnEnd; got {text_before_end:?}"
    );

    // After turn completion, steer_via_prompt must return PromptRequired with 0 extra frames.
    let frames_before = logged_prompt_frames(&log).len();
    assert_eq!(frames_before, 2);
    let after_idle = adapter
        .engine
        .steer_via_prompt("too late".into())
        .await
        .expect("idle steer_via_prompt must return PromptRequired");
    assert_eq!(after_idle, NativeSteerOutcome::PromptRequired);
    assert_eq!(
        logged_prompt_frames(&log).len(),
        2,
        "idle steer_via_prompt must write 0 frames"
    );

    adapter.kill().await;
}

#[tokio::test]
async fn freshly_opened_acp_engine_is_idle_for_mode_switch_without_prior_prompt() {
    let tmp = TempDir::new("t1167-fresh-acp-idle");
    let log = tmp.path().join("frames.jsonl");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "normal", &log, None),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1167_fresh_idle".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    // A freshly opened/resumed ACP session has observe_turn() == Unknown (no prior prompt)
    // yet zero active or unresolved prompt requests — mode-switch teardown MUST accept it as idle!
    assert_eq!(
        adapter.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );
    let guard = agent.try_acquire_idle_teardown_guard(&sid).expect(
        "freshly opened/resumed ACP session with zero active or unresolved requests must be idle for mode switch",
    );
    drop(guard);

    adapter.kill().await;
}

/// T-1178 Item 1 (Core): when a mid-turn steer (`steer_observed`) arrives while the assistant is
/// mid-sentence on headless `agy acp`, the active turn's delta coalescer MUST flush pre-steer
/// chunks BEFORE `UserInput` and `AcpBlockIdTracker` MUST rotate `itemId` so post-steer assistant
/// text never reuses the pre-steer `itemId` across the interleaved `UserInput` boundary.
#[tokio::test]
async fn mid_turn_steer_flushes_coalescer_and_rotates_item_id() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new("t1178-mid-turn-steer-itemid");
    let script = tmp.path().join("fake-agy-mid-sentence.py");
    let chunk1_sent = tmp.path().join("chunk1.sent");
    let steer_seen = tmp.path().join("steer.seen");
    let py = r#"#!/usr/bin/env python3
import json, os, sys, threading, time

chunk1_sent = os.environ["TEST_CHUNK1_SENT"]
steer_seen = os.environ["TEST_STEER_SEEN"]
write_lock = threading.Lock()
prompts = []
session_id = "sess-t1178-mid-sentence"

def send(obj):
    with write_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def finish_turn(req1, req2):
    time.sleep(0.06)
    send({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": " should have worked out of the box"},
            },
        },
    })
    send({"jsonrpc": "2.0", "id": req1, "result": {"stopReason": "end_turn"}})
    send({"jsonrpc": "2.0", "id": req2, "result": {"stopReason": "end_turn"}})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "Antigravity ACP Server", "version": "1.5.27"},
                "agentCapabilities": {"loadSession": True},
            },
        })
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": mid, "result": {"sessionId": session_id}})
    elif method == "session/prompt":
        prompts.append(mid)
        if len(prompts) == 1:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "Right — nexus-bus MCP itself"},
                    },
                },
            })
            open(chunk1_sent, "w").write("1")
        elif len(prompts) == 2:
            open(steer_seen, "w").write("1")
            threading.Thread(target=finish_turn, args=(prompts[0], prompts[1]), daemon=True).start()
"#;
    std::fs::write(&script, py).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();

    let cmd = HarnessCommand {
        program: "python3".into(),
        args: vec![script.display().to_string()],
        cwd: Some(tmp.path().display().to_string()),
        env: vec![
            ("TEST_CHUNK1_SENT".into(), chunk1_sent.display().to_string()),
            ("TEST_STEER_SEEN".into(), steer_seen.display().to_string()),
        ],
    };
    use nexus_agent::adapter::{NativeSteerError, NativeSteerOutcome};
    use nexus_agent::{AdapterInjectError, StreamEvent};
    struct PromptSteerAdapter(Arc<DirectEngineAdapter>);
    #[async_trait::async_trait]
    impl Adapter for PromptSteerAdapter {
        async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
            self.0.open_session().await
        }
        async fn resume(&self, key: &str) -> Result<(), nexus_common::NexusError> {
            self.0.resume(key).await
        }
        async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
            self.0.inject(prompt).await
        }
        async fn stream_updates(&self) -> Result<Vec<StreamEvent>, nexus_common::NexusError> {
            self.0.stream_updates().await
        }
        async fn kill(&self) {
            self.0.kill().await
        }
        fn install_live(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>> {
            self.0.install_live()
        }
        fn clear_live(&self) {
            self.0.clear_live()
        }
        fn steer_capability(&self) -> nexus_contracts::SteerCapability {
            nexus_contracts::SteerCapability::NativeSteer
        }
        fn relay_mid_turn_user_input(&self, event: StreamEvent) -> bool {
            self.0.engine.relay_mid_turn_user_input(event)
        }
        async fn steer_active_turn(
            &self,
            prompt: String,
        ) -> Result<NativeSteerOutcome, NativeSteerError> {
            self.0.engine.steer_via_prompt(prompt).await
        }
        async fn submit_prompt_for_acceptance(
            &self,
            prompt: String,
            fence: Arc<dyn PromptAcceptanceFence>,
            scope: Box<dyn nexus_agent::adapter::SessionAcceptanceScope>,
        ) -> PromptAcceptanceOutcome {
            self.0
                .engine
                .submit_prompt_for_acceptance(prompt, fence, scope)
                .await
        }
        fn observe_turn(&self) -> nexus_contracts::TurnObservation {
            self.0.engine.observe_turn()
        }
    }

    let inner = DirectEngineAdapter::new(cmd, AcpEngine::new());
    let adapter = Arc::new(PromptSteerAdapter(inner));
    adapter.open_session().await.unwrap();

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1178_mid_sentence".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "no we should have fixed the nexus bus for mcp".into(),
            sink.clone(),
            user_input_event(
                &sid,
                "no we should have fixed the nexus bus for mcp",
                "cm_1",
            ),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // Wait until chunk 1 has been emitted by the fake agy bridge.
    tokio::time::timeout(Duration::from_secs(3), async {
        while !chunk1_sent.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("chunk1 never sent");
    // Give chunk 1 a brief moment to enter the daemon's 35ms coalescer, then steer immediately!
    tokio::time::sleep(Duration::from_millis(10)).await;

    let steer_res = agent
        .steer_observed(
            &sid,
            "can you check".into(),
            sink.clone(),
            user_input_event(&sid, "can you check", "cm_steer_2"),
        )
        .await
        .expect("mid-turn steer_observed must succeed");
    assert!(steer_res.accepted);

    agent.wait_for_turn_completion(&sid).await.unwrap();
    agent
        .flush_pending_projections(Duration::from_secs(2))
        .await;

    let events = sink.snapshot();
    let mut pre_idx = None;
    let mut pre_item_id = None;
    let mut steer_idx = None;
    let mut post_idx = None;
    let mut post_item_id = None;
    for (idx, ev) in events.iter().enumerate() {
        match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => {
                let text = data.get("text").and_then(|v| v.as_str()).unwrap_or("");
                let item_id = data
                    .get("itemId")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                if text.contains("Right — nexus-bus MCP itself") {
                    pre_idx = Some(idx);
                    pre_item_id = item_id.clone();
                }
                if text.contains("should have worked out of the box") {
                    post_idx = Some(idx);
                    post_item_id = item_id;
                }
            }
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } if data.get("text").and_then(|v| v.as_str()) == Some("can you check") => {
                steer_idx = Some(idx);
            }
            _ => {}
        }
    }
    let pre_idx = pre_idx.expect("pre-steer text must be emitted");
    let steer_idx = steer_idx.expect("steer UserInput must be emitted");
    let post_idx = post_idx.expect("post-steer text must be emitted");
    assert!(
        pre_idx < steer_idx && steer_idx < post_idx,
        "pre-steer text must flush before steer UserInput and post-steer text after: pre={pre_idx}, steer={steer_idx}, post={post_idx}; events={events:?}"
    );
    assert!(
        pre_item_id.is_some() && post_item_id.is_some() && pre_item_id != post_item_id,
        "post-steer text MUST rotate to a fresh itemId instead of reusing pre-steer itemId: pre={pre_item_id:?}, post={post_item_id:?}"
    );

    adapter.kill().await;
}

/// T-1178 Item 4 (Core): as soon as `submit_prompt_for_acceptance` confirms `AcceptedWritten`
/// on headless ACP (BEFORE the agent streams its first thinking/text token), `observe_turn()`
/// MUST immediately report `TurnState::NativeOpen` so Gateway/Lens displays the working indicator
/// without 5-9s of silence, and transition back to `TurnState::VerifiedIdle` once `PromptResponse`
/// settles.
#[tokio::test]
async fn submit_prompt_for_acceptance_marks_turn_native_open_immediately_before_first_token() {
    let tmp = TempDir::new("t1178-native-open-immediate");
    let log = tmp.path().join("frames.jsonl");
    let gate_prefix = tmp.path().join("gate");
    let adapter = DirectEngineAdapter::new(
        py_acp_command(tmp.path(), "gate_each_turn", &log, Some(&gate_prefix)),
        AcpEngine::new(),
    );
    adapter.open_session().await.unwrap();

    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let sid = SessionId("s_t1178_native_open".into());
    agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);

    let PromptAcceptanceOutcome::Submitted(receipt) = agent
        .submit_prompt_for_acceptance(
            &sid,
            "working indicator test".into(),
            sink.clone(),
            user_input_event(&sid, "working indicator test", "cm_working_1"),
            TestFence::new(),
        )
        .await
    else {
        panic!("expected Submitted");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // BEFORE the fake ACP agent emits a single token (gate is still closed), observe_turn()
    // MUST already be TurnState::NativeOpen!
    assert_eq!(
        agent.observe_turn(&sid).state,
        nexus_contracts::TurnState::NativeOpen,
        "accepted headless ACP prompt must immediately transition observe_turn() to NativeOpen before first token"
    );

    // Release gate -> turn finishes -> observe_turn() transitions cleanly to VerifiedIdle.
    std::fs::write(format!("{}.turn1.release", gate_prefix.display()), "go").unwrap();
    agent.wait_for_turn_completion(&sid).await.unwrap();
    assert_eq!(
        agent.observe_turn(&sid).state,
        nexus_contracts::TurnState::VerifiedIdle
    );

    adapter.kill().await;
}

/// T-963: Stop admission and supervisor timeout cannot release acceptance serialization. Only
/// the matching native terminal wakes the durable command worker, even after the parent exited.
#[tokio::test]
async fn explicit_stop_native_terminal_releases_acceptance_fence_after_parent_timeout() {
    for stop_after_parent in [false, true] {
        let tmp = TempDir::new("t963-stop-native-terminal");
        let log = tmp.path().join("frames.jsonl");
        let gate = tmp.path().join("gate");
        let adapter = DirectEngineAdapter::new(
            py_acp_command(tmp.path(), "stop_terminal_gate", &log, Some(&gate)),
            AcpEngine::new().with_turn_timeout(Duration::from_millis(120)),
        );
        adapter.open_session().await.unwrap();
        let sink = Arc::new(RecordingSink::default());
        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(StubIdentity),
            sink.clone(),
        );
        let sid = SessionId("s_t963_stop".into());
        agent.bind_session(sid.clone(), "a", "p", adapter.clone(), false);
        // An unsent start has no request identity: fail before writing any cancellation.
        assert!(agent
            .stop_active_turn(&sid, nexus_contracts::ports::StopMode::DeliverQueued)
            .await
            .is_err());
        assert!(!std::fs::read_to_string(&log)
            .unwrap()
            .contains("session/cancel"));
        let fence = TestFence::new();
        let PromptAcceptanceOutcome::Submitted(receipt) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "A".into(),
                sink.clone(),
                user_input_event(&sid, "A", "cm_stop_a"),
                fence.clone(),
            )
            .await
        else {
            panic!("expected A admission")
        };
        assert_eq!(
            receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        );
        wait_for_file(&PathBuf::from(format!("{}.turn1.entered", gate.display()))).await;
        if stop_after_parent {
            sink.wait_for_count(2).await;
            assert_eq!(
                summarize_events(&sink.snapshot()),
                vec![
                    (AgentUpdateKind::UserInput, "A".into()),
                    (AgentUpdateKind::TurnEnd, "error:timeout".into()),
                ],
                "the local supervisor must time out while A's native terminal is still gated"
            );
            // With no Stop pending yet, the supervisor's exact release callback proves its
            // local guards have retired. Stop must subsequently reclaim native admission.
            tokio::time::timeout(Duration::from_secs(3), async {
                while fence.released_count.load(Ordering::Acquire) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(fence.released_count.load(Ordering::Acquire), 1);
            assert!(!agent.active_turn_sessions().contains(&sid));
        }
        tokio::time::timeout(
            Duration::from_secs(1),
            agent.stop_active_turn(&sid, nexus_contracts::ports::StopMode::DeliverQueued),
        )
        .await
        .unwrap()
        .unwrap();
        let deferred = agent
            .submit_prompt_for_acceptance(
                &sid,
                "B".into(),
                sink.clone(),
                user_input_event(&sid, "B", "cm_stop_b"),
                TestFence::new(),
            )
            .await;
        assert!(matches!(deferred, PromptAcceptanceOutcome::BusyDeferred));
        sink.wait_for_count(2).await;
        // This exact projection is the causal local-supervisor timeout witness. Aggregate
        // activity also includes adapter.is_turn_busy(), so it must remain active while
        // explicit Stop retains the unresolved native request's admission mutex.
        assert_eq!(
            summarize_events(&sink.snapshot()),
            vec![
                (AgentUpdateKind::UserInput, "A".into()),
                (AgentUpdateKind::TurnEnd, "error:timeout".into()),
            ],
            "local timeout must be observed independently of native Stop settlement"
        );
        let deferred_after_timeout = agent
            .submit_prompt_for_acceptance(
                &sid,
                "B".into(),
                sink.clone(),
                user_input_event(&sid, "B", "cm_stop_b"),
                TestFence::new(),
            )
            .await;
        assert!(
            matches!(
                deferred_after_timeout,
                PromptAcceptanceOutcome::BusyDeferred
            ),
            "local supervisor timeout cannot admit B before A's native terminal"
        );
        let held_count = logged_prompt_frames(&log).len();
        let held_busy = adapter.is_turn_busy();
        let held_active = agent.active_turn_sessions().contains(&sid);
        let held_state = adapter.engine.observe_turn().state;
        let held_notifications = fence.released_count.load(Ordering::Acquire);
        std::fs::write(format!("{}.turn1.release", gate.display()), b"go").unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while fence.released_count.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while fence.released_count.load(Ordering::Acquire) == usize::from(stop_after_parent) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let terminal_notifications = fence.released_count.load(Ordering::Acquire);
        let PromptAcceptanceOutcome::Submitted(receipt) = agent
            .submit_prompt_for_acceptance(
                &sid,
                "B".into(),
                sink.clone(),
                user_input_event(&sid, "B", "cm_stop_b"),
                TestFence::new(),
            )
            .await
        else {
            panic!("native terminal must admit B")
        };
        assert_eq!(
            receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        );
        agent.wait_for_turn_completion(&sid).await.unwrap();
        let final_count = logged_prompt_frames(&log).len();
        let final_state = adapter.engine.observe_turn().state;
        adapter.kill().await;
        assert_eq!(held_count, 1);
        assert!(held_busy);
        assert!(
            held_active,
            "native Stop admission must keep aggregate activity present"
        );
        assert_eq!(held_state, nexus_contracts::TurnState::Unknown);
        assert_eq!(
            held_notifications,
            usize::from(stop_after_parent),
            "pending Stop cannot publish a release on local timeout"
        );
        assert_eq!(
            terminal_notifications,
            usize::from(stop_after_parent) + 1,
            "actual native settlement wakes durable work after either parent order"
        );
        assert_eq!(final_count, 2);
        assert_eq!(final_state, nexus_contracts::TurnState::VerifiedIdle);
    }
}

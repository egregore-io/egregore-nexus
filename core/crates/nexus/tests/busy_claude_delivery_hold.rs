//! Regression tests for busy Claude bus-message delivery.
//!
//! Covers the incident where a default-timing (`DeliveryTiming::Interrupt`) bus DM delivered to a
//! busy headless ACP Claude agent (such as Indigo) emitted ACP `session/cancel` via
//! `DeliveryAction::InterruptAndSend`, cancelling the in-flight tool call and killing background
//! subagents. Bus delivery must wait for the running turn boundary instead of interrupting, while
//! explicit operator Steer and Stop continue to work.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, Agent, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::ports::{
    AgentTurnExecutionPort, Caller, ContractError, DispatchPort, EventSink, IdentityPort,
};
use nexus_contracts::{
    codes, AgentUpdateKind, AssignProjectResponse, HeartbeatResponse, MemberListRequest,
    MemberListResponse, RegisterRequest, RegisterResponse, StatusRequest, StatusResponse,
    SteerCapability, SteerDelivery, Whoami,
};
use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
use nexus_store::repos::Messages;
use nexus_store::Store;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore};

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

/// Models a headless ACP Claude adapter (`ClaudeHarness`): exposes `InterruptAndSend` for explicit
/// operator steer/cancel, serializes turns under `turn_lock`, and gates the first turn on a
/// semaphore so tests can simulate a long-running tool call + background subagents.
struct BusyInterruptibleAcpAdapter {
    settles_early: bool,
    turn_lock: AsyncMutex<()>,
    release_first_turn: Semaphore,
    first_started: Notify,
    second_started: Notify,
    prompts: Mutex<Vec<String>>,
    interrupts: AtomicUsize,
}

impl BusyInterruptibleAcpAdapter {
    fn new(settles_early: bool) -> Self {
        Self {
            settles_early,
            turn_lock: AsyncMutex::new(()),
            release_first_turn: Semaphore::new(0),
            first_started: Notify::new(),
            second_started: Notify::new(),
            prompts: Mutex::new(Vec::new()),
            interrupts: AtomicUsize::new(0),
        }
    }

    fn interrupts(&self) -> usize {
        self.interrupts.load(Ordering::SeqCst)
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }
}

#[async_trait]
impl Adapter for BusyInterruptibleAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        let _guard = self.turn_lock.lock().await;
        let idx = {
            let mut prompts = self.prompts.lock().unwrap();
            prompts.push(prompt);
            prompts.len()
        };
        if idx == 1 {
            self.first_started.notify_waiters();
            self.release_first_turn
                .acquire()
                .await
                .expect("release semaphore remains open")
                .forget();
        } else if idx == 2 {
            self.second_started.notify_waiters();
        }
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    fn steer_capability(&self) -> SteerCapability {
        SteerCapability::InterruptAndSend
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn is_turn_busy(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    async fn wait_for_turn_idle(&self) {
        let _ = self.turn_lock.lock().await;
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        self.settles_early
    }

    async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<nexus_contracts::BusTurnOutcome, AdapterInjectError> {
        let _guard = self.turn_lock.lock().await;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        on_turn_owned(Some(rx));
        if let Some(event) = accepted_event {
            let _ = tx.send(event);
        }
        let idx = {
            let mut prompts = self.prompts.lock().unwrap();
            prompts.push(prompt);
            prompts.len()
        };
        let _ = tx.send(StreamEvent::text(format!("turn {idx} started")));
        if idx == 1 {
            self.first_started.notify_waiters();
            self.release_first_turn
                .acquire()
                .await
                .expect("release semaphore remains open")
                .forget();
        } else if idx == 2 {
            self.second_started.notify_waiters();
        }
        Ok(nexus_contracts::BusTurnOutcome::Completed)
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
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 0,
        auto_reply: false,
    }
}

async fn in_flight_state(store: &Store, message_id: &str) -> Option<String> {
    let mut rows = store
        .conn
        .query(
            "SELECT state FROM in_flight WHERE message_id = ?1",
            [message_id],
        )
        .await
        .unwrap();
    rows.next()
        .await
        .unwrap()
        .map(|row| row.get::<String>(0).unwrap())
}

#[tokio::test]
async fn busy_acp_claude_bus_dm_waits_for_turn_boundary_without_interrupt() {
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
    let adapter = Arc::new(BusyInterruptibleAcpAdapter::new(false));
    let session = SessionId("s_indigo_busy_acp".into());
    agent.bind_session(session.clone(), "Indigo", PROJECT, adapter.clone(), false);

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
            completion_timeout: Duration::from_secs(45),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    // Turn 1: long-running tool call / background subagents.
    let first = dm("m_long_tool_turn", "triage", "run long tool call");
    Messages::new(&store).insert(&first).await.unwrap();
    service.enqueue(&session, &first.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
        .await
        .expect("first turn must start");

    // Turn 2 DM arrives while Turn 1 is actively busy (default DeliveryTiming::Interrupt).
    let followup = dm("m_mid_turn_dm", "triage", "noted, carry on");
    Messages::new(&store).insert(&followup).await.unwrap();
    service.enqueue(&session, &followup.id).await.unwrap();

    // Give the event loop ample time to wake on the bell and evaluate mid-turn handoff.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        adapter.interrupts(),
        0,
        "incoming bus DM must NEVER cancel/interrupt a busy ACP Claude turn"
    );
    assert_eq!(
        adapter.prompts().len(),
        1,
        "follow-up DM must remain queued until the active turn finishes"
    );
    assert_eq!(
        in_flight_state(&store, "m_mid_turn_dm").await.as_deref(),
        Some("notified"),
        "queued DM must remain durably notified while waiting for turn boundary"
    );

    // Complete Turn 1 -> queued DM must be delivered automatically with zero interrupts.
    adapter.release_first_turn.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), adapter.second_started.notified())
        .await
        .expect("queued DM must deliver once the active turn completes");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_mid_turn_dm").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("follow-up DM must settle as delivered");

    assert_eq!(
        adapter.interrupts(),
        0,
        "full busy-to-idle delivery must never invoke interrupt_active_turn"
    );
    let prompts = adapter.prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("noted, carry on"));
}

#[tokio::test]
async fn busy_acp_early_settled_turn_waits_for_boundary_without_interrupt() {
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
    let adapter = Arc::new(BusyInterruptibleAcpAdapter::new(true));
    let session = SessionId("s_acp_early_busy".into());
    agent.bind_session(session.clone(), "Indigo", PROJECT, adapter.clone(), false);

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
            completion_timeout: Duration::from_secs(45),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    let first = dm("m_early_first", "triage", "start background work");
    Messages::new(&store).insert(&first).await.unwrap();
    service.enqueue(&session, &first.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
        .await
        .expect("first turn must start");

    // Wait for Turn 1's first-model-event receipt to settle while Turn 1 still holds turn_lock.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_early_first").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first turn settles at first model event");
    assert_eq!(agent.active_turn_sessions(), vec![session.clone()]);

    // Enqueue a second DM while Turn 1 is still running in the background: drain loop sees
    // `has_active_turn == true` and must wait for turn completion instead of calling `steer_observed`.
    let second = dm("m_early_second", "triage", "second message after settle");
    Messages::new(&store).insert(&second).await.unwrap();
    service.enqueue(&session, &second.id).await.unwrap();

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        adapter.interrupts(),
        0,
        "drain-time busy ACP session must wait for turn boundary instead of calling steer_observed/cancel"
    );
    assert_eq!(adapter.prompts().len(), 1);

    adapter.release_first_turn.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), adapter.second_started.notified())
        .await
        .expect("second DM must deliver once the background turn releases turn_lock");
    assert_eq!(adapter.interrupts(), 0);
}

#[tokio::test]
async fn explicit_operator_steer_and_stop_remain_available_on_acp_claude() {
    let sink = Arc::new(RecordingSink::default());
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        sink.clone(),
    );
    let adapter = Arc::new(BusyInterruptibleAcpAdapter::new(false));
    let session = SessionId("s_acp_explicit_steer".into());
    agent.bind_session(session.clone(), "Indigo", PROJECT, adapter.clone(), false);

    // Bus dispatch sees SteerCapability::None (never auto-interrupts bus mail), while
    // `observe_turn` still advertises the adapter's explicit operator steer capability.
    assert_eq!(agent.steer_capability(&session), SteerCapability::None);
    assert_eq!(
        agent.observe_turn(&session).steer_capability,
        SteerCapability::InterruptAndSend
    );

    // Explicit Stop still dispatches cancel to the adapter.
    agent.interrupt_active_turn(&session).await.unwrap();
    assert_eq!(adapter.interrupts(), 1);

    // Explicit operator Steer still dispatches interrupt + replacement prompt.
    adapter.release_first_turn.add_permits(1);
    let steer = agent
        .steer_observed(
            &session,
            "operator explicit redirect".into(),
            sink,
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": "operator explicit redirect"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(steer.delivery, SteerDelivery::InterruptedAndStarted);
    assert_eq!(adapter.interrupts(), 2);
}

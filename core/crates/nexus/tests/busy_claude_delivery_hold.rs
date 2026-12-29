//! Regression tests for busy Claude bus-message delivery.
//!
//! Covers the incident where a default-timing (`DeliveryTiming::Interrupt`) bus DM delivered to a
//! busy headless ACP Claude agent (such as a headless worker) emitted ACP `session/cancel` via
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

struct NativeSteerAcpAdapter {
    prompts: Mutex<Vec<String>>,
    steers: Mutex<Vec<String>>,
    interrupts: AtomicUsize,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    first_started: Arc<Notify>,
    second_started: Arc<Notify>,
    release_first_turn: Arc<Semaphore>,
    steer_supported: std::sync::atomic::AtomicBool,
    scripted_outcomes: Mutex<
        std::collections::VecDeque<
            Result<nexus_agent::NativeSteerOutcome, nexus_agent::NativeSteerError>,
        >,
    >,
}

impl NativeSteerAcpAdapter {
    fn new(
        scripted_outcomes: Vec<
            Result<nexus_agent::NativeSteerOutcome, nexus_agent::NativeSteerError>,
        >,
    ) -> Self {
        Self {
            prompts: Mutex::new(Vec::new()),
            steers: Mutex::new(Vec::new()),
            interrupts: AtomicUsize::new(0),
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            first_started: Arc::new(Notify::new()),
            second_started: Arc::new(Notify::new()),
            release_first_turn: Arc::new(Semaphore::new(0)),
            steer_supported: std::sync::atomic::AtomicBool::new(true),
            scripted_outcomes: Mutex::new(scripted_outcomes.into()),
        }
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }

    fn steers(&self) -> Vec<String> {
        self.steers.lock().unwrap().clone()
    }

    fn interrupts(&self) -> usize {
        self.interrupts.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Adapter for NativeSteerAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        let _guard = self.turn_lock.lock().await;
        let index = {
            let mut prompts = self.prompts.lock().unwrap();
            prompts.push(prompt);
            prompts.len()
        };
        if index == 1 {
            self.first_started.notify_waiters();
            let _ = self.release_first_turn.acquire().await.unwrap();
        } else {
            self.second_started.notify_waiters();
        }
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(vec![StreamEvent::text("done")])
    }

    fn steer_capability(&self) -> SteerCapability {
        if self.steer_supported.load(Ordering::SeqCst) {
            SteerCapability::NativeSteer
        } else {
            SteerCapability::InterruptAndSend
        }
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn steer_active_turn(
        &self,
        prompt: String,
    ) -> Result<nexus_agent::NativeSteerOutcome, nexus_agent::NativeSteerError> {
        self.steers.lock().unwrap().push(prompt);
        let next = self
            .scripted_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(nexus_agent::NativeSteerOutcome::Injected));
        if matches!(next, Err(nexus_agent::NativeSteerError::Unsupported)) {
            self.steer_supported.store(false, Ordering::SeqCst);
        }
        next
    }

    fn is_turn_busy(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    async fn wait_for_turn_idle(&self) {
        let _ = self.turn_lock.lock().await;
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        true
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
        let index = {
            let mut prompts = self.prompts.lock().unwrap();
            prompts.push(prompt);
            prompts.len()
        };
        let _ = tx.send(StreamEvent::text(format!("started turn {index}")));
        if index == 1 {
            self.first_started.notify_waiters();
            let _ = self.release_first_turn.acquire().await.unwrap();
        } else {
            self.second_started.notify_waiters();
        }
        let _ = tx.send(StreamEvent::text(format!("finished turn {index}")));
        Ok(nexus_contracts::BusTurnOutcome::Completed)
    }
}

#[tokio::test]
async fn native_steer_acp_settles_on_first_event_and_delivers_mid_turn_without_interrupt() {
    use nexus_agent::NativeSteerOutcome;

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
    // 1st steer (mid-turn DM) -> Injected; 2nd steer (operator) -> Injected;
    // 3rd steer (race with turn end) -> PromptRequired (restores & runs as idle Turn 2).
    let adapter = Arc::new(NativeSteerAcpAdapter::new(vec![
        Ok(NativeSteerOutcome::Injected),
        Ok(NativeSteerOutcome::Injected),
        Ok(NativeSteerOutcome::PromptRequired),
    ]));
    let session = SessionId("s_claude_native_steer".into());
    agent.bind_session(session.clone(), "Box", PROJECT, adapter.clone(), false);

    assert_eq!(
        agent.steer_capability(&session),
        SteerCapability::NativeSteer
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
            // Short completion_timeout proves Turn 1 outliving it never dead-letters after first model event.
            completion_timeout: Duration::from_millis(200),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    // Turn 1: long-running turn settles immediately on first model event and outlives completion_timeout.
    let mut first = dm(
        "m_t1085_first",
        "Operator User@workstation",
        "start long build",
    );
    first.provenance.kind = Kind::Human;
    Messages::new(&store).insert(&first).await.unwrap();
    service.enqueue(&session, &first.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_t1085_first").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 1 DM must settle on first model event while turn keeps running");

    // Verify single remote human DM retained full <nexus-batch> envelope.
    let prompts = adapter.prompts();
    assert_eq!(prompts.len(), 1);
    assert!(
        prompts[0].contains("<nexus-batch")
            && prompts[0].contains("from=\"Operator User@workstation\""),
        "remote human DM must keep <nexus-batch> envelope: {}",
        prompts[0]
    );

    // Sleep past completion_timeout (200ms) while Turn 1 is still active: must stay delivered!
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        in_flight_state(&store, "m_t1085_first").await.as_deref(),
        Some("delivered"),
        "long live turn past completion_timeout must NEVER dead-letter"
    );

    // Mid-turn DM arrives while Turn 1 is still active -> delivered immediately via _session/steering.
    let mut mid = dm(
        "m_t1085_mid",
        "Operator User@workstation",
        "urgent mid-turn note",
    );
    mid.provenance.kind = Kind::Human;
    Messages::new(&store).insert(&mid).await.unwrap();
    service.enqueue(&session, &mid.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_t1085_mid").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("mid-turn DM must be delivered immediately via NativeSteer");
    assert_eq!(adapter.interrupts(), 0, "mid-turn steer must never cancel");
    assert_eq!(adapter.steers().len(), 1);
    assert!(adapter.steers()[0].contains("urgent mid-turn note"));

    // Explicit operator steer also uses NativeSteer -> SteerDelivery::Steered with 0 interrupts.
    let op_steer = agent
        .steer_observed(
            &session,
            "operator native steer".into(),
            sink,
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text": "operator native steer"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(op_steer.delivery, SteerDelivery::Steered);
    assert_eq!(adapter.interrupts(), 0);

    // Third DM hits PromptRequired (race with Turn 1 finishing) -> restored cleanly and delivered as Turn 2.
    let race = dm("m_t1085_race", "triage", "race with turn end");
    Messages::new(&store).insert(&race).await.unwrap();
    service.enqueue(&session, &race.id).await.unwrap();
    // Wait until the PromptRequired steer attempt runs, then release Turn 1.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if adapter.steers().len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("race DM must attempt steer and receive PromptRequired");
    adapter.release_first_turn.add_permits(1);

    tokio::time::timeout(Duration::from_secs(2), adapter.second_started.notified())
        .await
        .expect("PromptRequired DM must fall back to idle Turn 2 cleanly");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_t1085_race").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("PromptRequired fallback DM must settle delivered");
    assert_eq!(adapter.prompts().len(), 2);
    assert!(adapter.prompts()[1].contains("race with turn end"));
    assert_eq!(adapter.interrupts(), 0);
}

#[tokio::test]
async fn native_steer_unsupported_falls_back_and_uncertain_fails_closed() {
    use nexus_agent::NativeSteerError;

    // Part A: -32601 Unsupported latches fallback to turn-boundary wait with zero message loss.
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
    let adapter = Arc::new(NativeSteerAcpAdapter::new(vec![Err(
        NativeSteerError::Unsupported,
    )]));
    let session = SessionId("s_claude_steer_unsup".into());
    agent.bind_session(session.clone(), "Box", PROJECT, adapter.clone(), false);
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
            completion_timeout: Duration::from_secs(5),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    let first = dm("m_unsup_1", "triage", "turn 1");
    Messages::new(&store).insert(&first).await.unwrap();
    service.enqueue(&session, &first.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
        .await
        .unwrap();

    let second = dm("m_unsup_2", "triage", "fallback after -32601");
    Messages::new(&store).insert(&second).await.unwrap();
    service.enqueue(&session, &second.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !adapter.steer_supported.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("-32601 must latch steer_supported=false");

    // Release Turn 1 -> DM 2 must deliver cleanly at turn boundary without being lost or dead-lettered.
    adapter.release_first_turn.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store, "m_unsup_2").await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("DM after -32601 fallback must deliver on turn boundary");

    // Part B: Uncertain steer fails closed (never auto-retried; marked failed/unknown).
    let store2 = Arc::new(Store::open(":memory:").await.unwrap());
    store2.migrate().await.unwrap();
    let bell2 = Bell::new();
    let registry2 = AgentRegistry::new();
    let sink2 = Arc::new(RecordingSink::default());
    let agent2 = Arc::new(Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        sink2.clone(),
    ));
    let adapter2 = Arc::new(NativeSteerAcpAdapter::new(vec![Err(
        NativeSteerError::Uncertain("transport dropped after _session/steering send".into()),
    )]));
    let session2 = SessionId("s_claude_steer_uncertain".into());
    agent2.bind_session(session2.clone(), "Box2", PROJECT, adapter2.clone(), false);
    let service2 = DispatchService::new(ServiceDeps {
        store: store2.clone(),
        bell: bell2.clone(),
        registry: registry2.clone(),
        project: PROJECT.into(),
        drain_limit: cfg.drain_limit,
        preview_chars: cfg.msg_preview_chars,
    });
    let _loop2 = EventLoop::spawn(
        session2.clone(),
        LoopDeps {
            store: store2.clone(),
            bell: bell2,
            registry: registry2,
            turn_exec: agent2.clone(),
            events: sink2,
            project: PROJECT.into(),
            drain_limit: cfg.drain_limit,
            preview_chars: cfg.msg_preview_chars,
            completion_timeout: Duration::from_secs(5),
            provider_limit_default_cooldown: Duration::from_millis(50),
        },
    );

    let first2 = dm("m_unc_1", "triage", "turn 1");
    Messages::new(&store2).insert(&first2).await.unwrap();
    service2.enqueue(&session2, &first2.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), adapter2.first_started.notified())
        .await
        .unwrap();

    let second2 = dm("m_unc_2", "triage", "uncertain steer");
    Messages::new(&store2).insert(&second2).await.unwrap();
    service2.enqueue(&session2, &second2.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if in_flight_state(&store2, "m_unc_2").await.as_deref() == Some("error") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("uncertain steer must fail closed to error (never auto-retry)");
    let mut rows = store2
        .conn
        .query(
            "SELECT error_code FROM in_flight WHERE message_id = 'm_unc_2'",
            (),
        )
        .await
        .unwrap();
    let error_code = rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<Option<String>>(0)
        .unwrap();
    assert_eq!(
        error_code.as_deref(),
        Some("delivery_outcome_unknown"),
        "uncertain steer must record delivery_outcome_unknown error code"
    );
    adapter2.release_first_turn.add_permits(1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        adapter2.steers().len(),
        1,
        "uncertain steer must never be retried"
    );
    assert_eq!(
        adapter2.prompts().len(),
        1,
        "uncertain steer must never be replayed as a fresh turn"
    );
}

//! T-1919 Slice 1: Daemon prompt & bus dispatch routes headed terminal harnesses
//! (`headed_acp`: Claude, agy, Hermes) through `RoutedAcpSessionPort` with admission-level
//! settlement, bus-priority preservation, and sequenced steer, while refusing non-ACP PTY
//! owners with zero raw PTY fallback.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::headed_acp::HeadedAcpPolicy;
use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routed_acp_sessions::RoutedAcpSessionPort;
use nexus::daemon::routing_turn_exec::RoutingTurnExec;
use nexus_contracts::batch::{BatchCounts, NexusBatch};
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::ports::{
    AgentTurnExecutionPort, ContractError, EventSink, InjectError, PortResult,
};
use nexus_contracts::{
    AcpAttachment, AcpPortResult, AcpSessionPort, AcpSessionTarget, AgentUpdateKind,
    BusPromptAdmission, Caller, Locality, OperatorPromptAdmission, RemoveRequest, RemoveResponse,
    SpawnRequest, SpawnResponse, Tier, WsEvent,
};
use nexus_harness_codex::CodexAppServerTransport;
use nexus_pty::bus_paste::BusTurnContext;
use nexus_pty::{HarnessInput, TurnAcceptanceObserver};
use tokio::sync::Notify;

#[derive(Default)]
struct NeverHeadlessAcp;

#[async_trait]
impl AcpSessionPort for NeverHeadlessAcp {
    async fn attach_acp(
        &self,
        _caller: &Caller,
        _target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        panic!("bound PTY session must never fall back to headless ACP")
    }
}

#[async_trait]
impl AgentTurnExecutionPort for NeverHeadlessAcp {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        panic!("bound PTY session must never fall back to headless AgentTurnExecutionPort")
    }
    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        Err(ContractError {
            code: -32601,
            message: "unused".into(),
        })
    }
    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        Err(ContractError {
            code: -32601,
            message: "unused".into(),
        })
    }
}

#[derive(Default)]
struct RecordingEvents(Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecordingEvents {
    async fn emit(&self, event: WsEvent) {
        self.0.lock().unwrap().push(event);
    }
}

/// Fake headed terminal (like Claude/agy) opting into `headed_acp_turns() == true` and
/// `accepts_prompt_while_busy() == true`. Tracks exact call lanes to verify bus vs operator vs
/// steer isolation.
struct FakeHeadedHarness {
    bus_turns: Mutex<Vec<String>>,
    bus_queued_prompts: Mutex<Vec<String>>,
    operator_prompts: Mutex<Vec<String>>,
    steers: Mutex<Vec<(String, bool)>>,
    queue_mode: AtomicBool,
    delay_submitted_accept: AtomicBool,
    release_queued: Arc<Notify>,
}

impl FakeHeadedHarness {
    fn new(queue_mode: bool) -> Arc<Self> {
        Arc::new(Self {
            bus_turns: Mutex::new(Vec::new()),
            bus_queued_prompts: Mutex::new(Vec::new()),
            operator_prompts: Mutex::new(Vec::new()),
            steers: Mutex::new(Vec::new()),
            queue_mode: AtomicBool::new(queue_mode),
            delay_submitted_accept: AtomicBool::new(false),
            release_queued: Arc::new(Notify::new()),
        })
    }
}

#[async_trait]
impl HarnessInput for FakeHeadedHarness {
    fn is_alive(&self) -> bool {
        true
    }
    fn headed_acp_turns(&self) -> bool {
        true
    }
    fn accepts_prompt_while_busy(&self) -> bool {
        true
    }
    fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
        nexus_pty::TurnCompletionEvidence::ContextAccepted
    }
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        panic!("headed ACP harness must not be dispatched via raw send_turn")
    }
    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        _context: &BusTurnContext,
    ) -> Result<(), String> {
        self.bus_turns.lock().unwrap().push(text.to_string());
        observer.accepted().await;
        Ok(())
    }
    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<BusPromptAdmission, String> {
        self.bus_queued_prompts.lock().unwrap().push(text.to_string());
        if self.queue_mode.load(Ordering::Acquire) {
            let release = self.release_queued.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                release.notified().await;
                observer.accepted().await;
                let _ = tx.send(Ok(()));
            });
            Ok(BusPromptAdmission::NativeQueued(Box::pin(async move {
                rx.await.unwrap_or(Ok(()))
            })))
        } else {
            observer.accepted().await;
            Ok(BusPromptAdmission::Submitted)
        }
    }
    async fn admit_operator_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<OperatorPromptAdmission, String> {
        self.operator_prompts.lock().unwrap().push(text.to_string());
        if self.queue_mode.load(Ordering::Acquire) {
            let release = self.release_queued.clone();
            tokio::spawn(async move {
                release.notified().await;
                observer.accepted().await;
            });
            Ok(OperatorPromptAdmission::NativeQueued)
        } else if self.delay_submitted_accept.load(Ordering::Acquire) {
            // Returns Submitted BEFORE observer.accepted() fires; caller must wait for
            // api_accepted before returning Ok(Submitted).
            let release = self.release_queued.clone();
            tokio::spawn(async move {
                release.notified().await;
                observer.accepted().await;
            });
            Ok(OperatorPromptAdmission::Submitted)
        } else {
            observer.accepted().await;
            Ok(OperatorPromptAdmission::Submitted)
        }
    }
    async fn submit_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        interrupt: bool,
    ) -> Result<(), String> {
        self.steers
            .lock()
            .unwrap()
            .push((text.to_string(), interrupt));
        observer.accepted().await;
        Ok(())
    }
}

/// Fake single-lane headed terminal (`accepts_prompt_while_busy() == false`, like Hermes)
/// that verifies `steer_observed` awaits `interrupt_active_turn()` BEFORE starting the prompt.
struct FakeSingleLaneHeadedHarness {
    events: Mutex<Vec<&'static str>>,
}

impl FakeSingleLaneHeadedHarness {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl HarnessInput for FakeSingleLaneHeadedHarness {
    fn is_alive(&self) -> bool {
        true
    }
    fn headed_acp_turns(&self) -> bool {
        true
    }
    fn accepts_prompt_while_busy(&self) -> bool {
        false
    }
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        panic!("single-lane headed ACP harness must not be dispatched via raw send_turn")
    }
    async fn interrupt_active_turn(&self) -> Result<(), String> {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        self.events.lock().unwrap().push("interrupt_done");
        Ok(())
    }
    async fn send_turn_observed(
        &self,
        _text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.events.lock().unwrap().push("prompt_start");
        observer.accepted().await;
        Ok(())
    }
}

/// Non-ACP PTY binding (`headed_acp_turns() == false`, `attach_acp` -> `Unsupported`).
#[derive(Default)]
struct RawNonAcpPty {
    raw_writes: AtomicUsize,
}

#[async_trait]
impl HarnessInput for RawNonAcpPty {
    fn is_alive(&self) -> bool {
        true
    }
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.raw_writes.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
    async fn send_turn_observed(
        &self,
        _text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.raw_writes.fetch_add(1, Ordering::AcqRel);
        observer.accepted().await;
        Ok(())
    }
}

fn sample_batch() -> NexusBatch {
    NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![],
        threads: vec![],
        dm_message_ids: vec![],
        thread_message_ids: vec![],
        message_ids: vec![],
    }
}

fn user_input_event(session: &SessionId, text: &str) -> WsEvent {
    WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({ "text": text }),
    }
}

fn build_routed_exec(
    pty: PtyTransport,
    updates: GatewayStreamPublisher,
) -> (RoutingTurnExec, Arc<RoutedAcpSessionPort>) {
    let codex = CodexAppServerTransport::new();
    let headless = Arc::new(NeverHeadlessAcp);
    let priority = codex.clone();
    let codex_acp = codex
        .acp_session_port_from_setting(Some("existing-unattended"))
        .expect("valid internal codex ACP setting");
    let internal_port = Arc::new(
        RoutedAcpSessionPort::new(pty.clone(), headless.clone(), move |s| {
            priority.is_bound(s) || priority.is_app_server_live(s)
        })
        .with_priority_port(codex_acp)
        .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(updates.clone()))
        .with_internal_headed_dispatch(),
    );
    let exec = RoutingTurnExec::new(codex.clone(), pty.clone(), headless)
        .with_acp_session_port(internal_port);

    let priority_ext = codex.clone();
    let external_port = Arc::new(
        RoutedAcpSessionPort::new(pty, Arc::new(NeverHeadlessAcp), move |s| {
            priority_ext.is_bound(s) || priority_ext.is_app_server_live(s)
        })
        .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(updates)),
    );
    (exec, external_port)
}

#[tokio::test]
async fn headed_acp_owner_routes_all_dispatch_paths_preserving_bus_priority_and_external_client() {
    let pty = PtyTransport::default();
    let session = SessionId("s_headed_claude".into());
    let harness = FakeHeadedHarness::new(false);
    pty.bind(session.clone(), harness.clone());
    let updates = GatewayStreamPublisher::new(64);
    let (exec, external_port) = build_routed_exec(pty, updates);

    // Open an external ACP client attachment first; internal dispatch must NOT revoke it.
    let ext_caller = Caller {
        agent_id: None,
        session: session.clone(),
        name: "lens".into(),
        project: String::new(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("operator".into()),
        principal_id: None,
    };
    let target = AcpSessionTarget {
        agent_id: AgentId("a_headed_claude".into()),
        runtime_id: session.clone(),
        session_id: session.clone(),
        conversation_id: Some("primary".into()),
    };
    let ext_attachment = external_port
        .attach_acp(&ext_caller, &target)
        .await
        .expect("external headed ACP attach succeeds");
    assert!(!ext_attachment.is_revoked());

    // 1. inject_turn_observed -> routes through headed_acp on the BUS lane (not operator lane).
    let events = Arc::new(RecordingEvents::default());
    exec.inject_turn_observed(
        &session,
        &sample_batch(),
        events.clone(),
        user_input_event(&session, "bus-batch"),
    )
    .await
    .expect("inject_turn_observed via headed_acp succeeds");
    assert_eq!(events.0.lock().unwrap().len(), 1);
    assert_eq!(harness.bus_turns.lock().unwrap().len(), 1);
    assert!(harness.bus_turns.lock().unwrap()[0].contains("nexus-batch"));
    assert!(
        harness.operator_prompts.lock().unwrap().is_empty(),
        "bus delivery must never be elevated to operator priority"
    );
    assert!(
        !ext_attachment.is_revoked(),
        "daemon-internal ACP dispatch must not evict an active external ACP attachment"
    );

    // 2. admit_operator_prompt with delayed api_accepted -> must NOT return Submitted early.
    harness.delay_submitted_accept.store(true, Ordering::Release);
    let events_sub = Arc::new(RecordingEvents::default());
    let exec_arc = Arc::new(exec);
    let exec_bg = exec_arc.clone();
    let sess_bg = session.clone();
    let events_bg = events_sub.clone();
    let mut admit_handle = tokio::spawn(async move {
        exec_bg
            .admit_operator_prompt(
                &sess_bg,
                "delayed submit".into(),
                events_bg,
                user_input_event(&sess_bg, "delayed submit"),
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    assert!(
        !admit_handle.is_finished(),
        "admit_operator_prompt must not return Ok(Submitted) before api_accepted"
    );
    harness.release_queued.notify_one();
    let sub_adm = tokio::time::timeout(std::time::Duration::from_secs(2), &mut admit_handle)
        .await
        .expect("admit completes after api_accepted")
        .expect("join ok")
        .expect("admit ok");
    assert_eq!(sub_adm, OperatorPromptAdmission::Submitted);
    assert_eq!(events_sub.0.lock().unwrap().len(), 1);
    harness.delay_submitted_accept.store(false, Ordering::Release);

    // 3. admit_operator_prompt in NativeQueued mode -> returns NativeQueued immediately,
    //    then emits accepted_event once the harness submits the queued prompt.
    harness.queue_mode.store(true, Ordering::Release);
    let events_q = Arc::new(RecordingEvents::default());
    let admission = exec_arc
        .admit_operator_prompt(
            &session,
            "queued operator prompt".into(),
            events_q.clone(),
            user_input_event(&session, "queued operator prompt"),
        )
        .await
        .expect("admit_operator_prompt via headed_acp succeeds");
    assert_eq!(admission, OperatorPromptAdmission::NativeQueued);
    assert_eq!(events_q.0.lock().unwrap().len(), 0);
    harness.release_queued.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if events_q.0.lock().unwrap().len() == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("queued operator prompt must emit accepted_event on api_accepted");

    // 4. queue_prompt_observed in NativeQueued mode -> uses submit_bus_prompt_observed (bus lane)
    //    and resolves settlement + emits accepted_event when api_accepted fires.
    let events_bus_q = Arc::new(RecordingEvents::default());
    let bus_adm = exec_arc
        .queue_prompt_observed(
            &session,
            "queued bus prompt".into(),
            events_bus_q.clone(),
            user_input_event(&session, "queued bus prompt"),
        )
        .await
        .expect("queue_prompt_observed via headed_acp succeeds");
    assert_eq!(harness.bus_queued_prompts.lock().unwrap().len(), 1);
    let BusPromptAdmission::NativeQueued(settlement) = bus_adm else {
        panic!("expected BusPromptAdmission::NativeQueued");
    };
    harness.release_queued.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), settlement)
        .await
        .expect("settlement resolves")
        .expect("native submit ok");
    assert_eq!(events_bus_q.0.lock().unwrap().len(), 1);

    // 5. steer_observed -> routes through sequenced steer lane (submit_prompt_observed interrupt=true).
    harness.queue_mode.store(false, Ordering::Release);
    let events_steer = Arc::new(RecordingEvents::default());
    let steer = exec_arc
        .steer_observed(
            &session,
            "steer now".into(),
            events_steer.clone(),
            user_input_event(&session, "steer now"),
        )
        .await
        .expect("steer_observed via headed_acp succeeds");
    assert!(steer.accepted);
    assert_eq!(events_steer.0.lock().unwrap().len(), 1);
    assert_eq!(
        *harness.steers.lock().unwrap(),
        vec![("steer now".to_string(), true)]
    );

    let _ = ext_attachment.close().await;
}

#[tokio::test]
async fn steer_observed_on_single_lane_headed_harness_awaits_interrupt_before_prompt() {
    let pty = PtyTransport::default();
    let session = SessionId("s_headed_hermes".into());
    let harness = FakeSingleLaneHeadedHarness::new();
    pty.bind(session.clone(), harness.clone());
    let updates = GatewayStreamPublisher::new(64);
    let (exec, _) = build_routed_exec(pty, updates);

    let events = Arc::new(RecordingEvents::default());
    let steer = exec
        .steer_observed(
            &session,
            "redirect".into(),
            events.clone(),
            user_input_event(&session, "redirect"),
        )
        .await
        .expect("sequenced steer succeeds");
    assert!(steer.accepted);
    assert_eq!(events.0.lock().unwrap().len(), 1);
    assert_eq!(
        *harness.events.lock().unwrap(),
        vec!["interrupt_done", "prompt_start"],
        "interrupt must finish BEFORE prompt starts (zero race)"
    );
}

#[tokio::test]
async fn non_acp_pty_owner_is_refused_with_zero_fallback() {
    let pty = PtyTransport::default();
    let session = SessionId("s_raw_pty".into());
    let raw = Arc::new(RawNonAcpPty::default());
    pty.bind(session.clone(), raw.clone());
    let updates = GatewayStreamPublisher::new(64);
    let (exec, _) = build_routed_exec(pty, updates);
    let events = Arc::new(RecordingEvents::default());

    let err_inject = exec
        .inject_turn(&session, &sample_batch())
        .await
        .expect_err("non-ACP PTY must be refused on inject_turn");
    assert_eq!(err_inject.code, nexus_contracts::codes::METHOD_NOT_FOUND);

    let err_obs = exec
        .inject_turn_observed(
            &session,
            &sample_batch(),
            events.clone(),
            user_input_event(&session, "batch"),
        )
        .await
        .expect_err("non-ACP PTY must be refused on inject_turn_observed");
    assert!(matches!(
        err_obs,
        InjectError::Contract(ref c) if c.code == nexus_contracts::codes::METHOD_NOT_FOUND
    ));

    let err_prompt = exec
        .prompt(&session, "hello".into())
        .await
        .expect_err("non-ACP PTY must be refused on prompt");
    assert_eq!(err_prompt.code, nexus_contracts::codes::METHOD_NOT_FOUND);

    let err_admit = exec
        .admit_operator_prompt(
            &session,
            "hello".into(),
            events.clone(),
            user_input_event(&session, "hello"),
        )
        .await
        .expect_err("non-ACP PTY must be refused on admit_operator_prompt");
    assert_eq!(err_admit.code, nexus_contracts::codes::METHOD_NOT_FOUND);

    let err_queue = exec
        .queue_prompt_observed(
            &session,
            "hello".into(),
            events.clone(),
            user_input_event(&session, "hello"),
        )
        .await
        .expect_err("non-ACP PTY must be refused on queue_prompt_observed");
    assert_eq!(err_queue.code, nexus_contracts::codes::METHOD_NOT_FOUND);

    let err_steer = exec
        .steer_observed(
            &session,
            "steer".into(),
            events.clone(),
            user_input_event(&session, "steer"),
        )
        .await
        .expect_err("non-ACP PTY must be refused on steer_observed");
    assert_eq!(err_steer.code, nexus_contracts::codes::METHOD_NOT_FOUND);

    assert_eq!(
        raw.raw_writes.load(Ordering::Acquire),
        0,
        "refused non-ACP PTY must receive zero raw PTY writes"
    );
    assert!(events.0.lock().unwrap().is_empty());
}

#[test]
fn production_routing_turn_exec_mounts_daemon_acp_sessions() {
    let source = include_str!("../src/daemon/app.rs");
    let (_, rest) = source
        .split_once("pub fn wire_pty_with_gateway_stream(")
        .expect("production headed constructor");
    let (assembly, _) = rest
        .split_once("/// The shared assembly of")
        .expect("end of headed constructor");
    assert!(
        assembly.contains(".with_daemon_acp_sessions("),
        "production RoutingTurnExec must mount daemon-internal RoutedAcpSessionPort"
    );
}

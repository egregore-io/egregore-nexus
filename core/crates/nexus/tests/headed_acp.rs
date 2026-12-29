//! Harness-neutral headed ACP bridge: evidence comes only from the binding's own receipt
//! observer and the agent.update projection; nothing is inferred, retried or replayed.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::headed_acp::{
    self, HeadedAcpPolicy, HeadedTurnPort, HeadedUpdateFeed, HeadedUpdateSource,
    HeadedUpdateStreamError,
};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::{
    AcpAttachment, AcpPortError, AcpSessionBackend, AcpSessionTarget, AgentId, AgentUpdateKind,
    OperatorPromptAdmission, SessionId,
};
use nexus_pty::TurnAcceptanceObserver;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify};

#[derive(Default)]
struct Fake {
    stale: AtomicBool,
    uses_native_result: AtomicBool,
    prompts: Mutex<Vec<String>>,
    observers: Mutex<Vec<Arc<dyn TurnAcceptanceObserver>>>,
    admit: Mutex<VecDeque<Result<OperatorPromptAdmission, String>>>,
    send_now: Mutex<VecDeque<Result<bool, String>>>,
    supports_background_task: AtomicBool,
    background_task: Mutex<VecDeque<Result<bool, String>>>,
    interrupts: AtomicUsize,
}

#[async_trait]
impl HeadedTurnPort for Fake {
    fn is_current(&self) -> bool {
        !self.stale.load(Ordering::SeqCst)
    }
    fn uses_native_result(&self) -> bool {
        self.uses_native_result.load(Ordering::SeqCst)
    }
    async fn admit_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<OperatorPromptAdmission, String> {
        self.prompts.lock().unwrap().push(text.into());
        self.observers.lock().unwrap().push(observer);
        self.admit
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(OperatorPromptAdmission::Submitted))
    }
    async fn interrupt(&self) -> Result<(), String> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn send_queued_now(&self) -> Result<bool, String> {
        self.send_now
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(true))
    }
    fn supports_background_active_task(&self) -> bool {
        self.supports_background_task.load(Ordering::SeqCst)
    }
    async fn background_active_task(&self) -> Result<bool, String> {
        if !self.supports_background_active_task() {
            return Err("this terminal backend does not support backgrounding active tasks".into());
        }
        self.background_task
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(true))
    }
}

fn target(conversation: Option<&str>) -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: AgentId("a_headed".into()),
        runtime_id: SessionId("s_headed".into()),
        session_id: SessionId("s_headed".into()),
        conversation_id: conversation.map(Into::into),
    }
}

fn rpc(raw: &str) -> AcpMessage {
    AcpMessage::parse(1, raw).unwrap()
}

static NEXT_EVENT_ID: AtomicI64 = AtomicI64::new(1);

fn update(
    publisher: &GatewayStreamPublisher,
    session: &str,
    kind: AgentUpdateKind,
    data: Value,
) -> i64 {
    let id = NEXT_EVENT_ID.fetch_add(1, Ordering::Relaxed);
    publisher.publish_agent_update(&SessionId(session.into()), id, kind, data);
    id
}

struct Rig {
    fake: Arc<Fake>,
    tx: GatewayStreamPublisher,
    attachment: AcpAttachment,
}

fn rig() -> Rig {
    let fake = Arc::new(Fake::default());
    let tx = GatewayStreamPublisher::new(16);
    let tgt = target(None);
    let attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::from_publisher(&tx, &tgt.session_id.0),
    )
    .unwrap();
    Rig {
        fake,
        tx,
        attachment,
    }
}

impl Rig {
    async fn next(&mut self) -> AcpMessage {
        tokio::time::timeout(Duration::from_secs(5), self.attachment.recv())
            .await
            .expect("frame in time")
            .unwrap()
            .expect("not EOF")
            .into_parts()
            .0
    }
    async fn quiet(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), self.attachment.recv())
                .await
                .is_err(),
            "no frame expected"
        );
    }
    async fn send(&self, raw: &str) {
        self.attachment.sender().send(rpc(raw)).await.unwrap();
    }
    async fn observer(&self) -> Arc<dyn TurnAcceptanceObserver> {
        for _ in 0..200 {
            if let Some(observer) = self.fake.observers.lock().unwrap().last().cloned() {
                return observer;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("prompt was not admitted");
    }
}

const PROMPT: &str = r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"hello"},{"type":"text","text":"world"}]}}"#;

#[test]
fn policy_defaults_to_deny_and_rejects_unknown_values() {
    assert_eq!(
        HeadedAcpPolicy::from_setting(None),
        Ok(HeadedAcpPolicy::Deny)
    );
    assert_eq!(
        HeadedAcpPolicy::from_setting(Some("deny")),
        Ok(HeadedAcpPolicy::Deny)
    );
    assert_eq!(
        HeadedAcpPolicy::from_setting(Some("existing-native-policy")),
        Ok(HeadedAcpPolicy::ExistingNativePolicy)
    );
    assert!(HeadedAcpPolicy::from_setting(Some("yes")).is_err());
}

#[tokio::test]
async fn initialize_is_local_and_profile_is_truthful() {
    let mut rig = rig();
    let profile = rig.attachment.profile();
    assert_eq!(profile.backend, AcpSessionBackend::StructuredBridge);
    assert!(profile.send_methods.contains("session/prompt"));
    assert!(profile.send_methods.contains(headed_acp::SEND_QUEUED_NOW));
    assert!(!profile.send_methods.contains("session/new"));
    rig.send(r#"{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#).await;
    let reply = rig.next().await;
    let value = reply.value();
    assert_eq!(value["id"], 7);
    assert_eq!(value["result"]["authMethods"], json!([]));
    assert_eq!(
        value["result"]["agentCapabilities"]["promptCapabilities"]["image"],
        false
    );
    assert!(rig.fake.prompts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn result_waits_for_own_receipt_then_first_native_turn_end() {
    let mut rig = rig();
    // Earlier native work ends before this prompt exists: never a result.
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    rig.send(PROMPT).await;
    let received = rig.next().await;
    assert_eq!(received.value()["method"], headed_acp::RECEPTION);
    assert_eq!(received.value()["params"]["stage"], "terminal_received");
    assert_eq!(received.value()["params"]["admission"], "submitted");
    assert_eq!(
        rig.fake.prompts.lock().unwrap().as_slice(),
        ["hello\nworld"]
    );

    // A turn end before the harness's own receipt is earlier work, not this prompt's result.
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    rig.quiet().await;

    rig.observer().await.accepted().await;
    let accepted = rig.next().await;
    assert_eq!(accepted.value()["params"]["stage"], "api_accepted");

    update(
        &rig.tx,
        "s_other",
        AgentUpdateKind::Text,
        json!({"text": "not mine"}),
    );
    update(
        &rig.tx,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "hi"}),
    );
    let chunk = rig.next().await;
    assert_eq!(chunk.value()["method"], "session/update");
    assert_eq!(chunk.value()["params"]["sessionId"], "primary");
    assert_eq!(
        chunk.value()["params"]["update"]["sessionUpdate"],
        "agent_message_chunk"
    );
    assert_eq!(chunk.value()["params"]["update"]["content"]["text"], "hi");

    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    let result = rig.next().await;
    assert!(
        result.raw_json().contains(r#""id":1e0"#),
        "raw id lexeme preserved"
    );
    assert_eq!(result.value()["result"]["stopReason"], "end_turn");

    // A later turn end with no pending prompt produces nothing.
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    rig.quiet().await;
}

#[tokio::test]
async fn unknown_receipt_and_failed_delivery_are_errors_never_results() {
    let mut rig = rig();
    rig.send(PROMPT).await;
    rig.next().await; // terminal_received
    rig.observer()
        .await
        .delivery_unknown("no native record")
        .await;
    let error = rig.next().await;
    assert!(error.value()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("outcome unknown"));
    // A late acceptance from the settled prompt cannot revive it.
    rig.observer().await.accepted().await;
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    rig.quiet().await;

    rig.fake
        .admit
        .lock()
        .unwrap()
        .push_back(Err("native turn is already open".into()));
    rig.send(&PROMPT.replace("1e0", "2")).await;
    let failed = rig.next().await;
    assert_eq!(failed.value()["id"], 2);
    assert_eq!(
        failed.value()["error"]["data"]["reason"],
        "native turn is already open"
    );
}

#[tokio::test]
async fn one_pending_prompt_and_text_only_without_native_effects() {
    let mut rig = rig();
    rig.send(r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"image","mimeType":"image/png","data":"AA=="}]}}"#).await;
    let refused = rig.next().await;
    assert_eq!(refused.value()["id"], 3);
    assert!(refused.value()["error"].is_object());
    rig.send(r#"{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"elsewhere","prompt":[{"type":"text","text":"x"}]}}"#).await;
    assert!(rig.next().await.value()["error"].is_object());
    assert!(
        rig.fake.prompts.lock().unwrap().is_empty(),
        "refused before any native effect"
    );

    rig.send(PROMPT).await;
    rig.next().await; // terminal_received
    rig.send(&PROMPT.replace("1e0", "5")).await;
    let busy = rig.next().await;
    assert_eq!(busy.value()["id"], 5);
    assert!(busy.value()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("already pending"));
    assert_eq!(rig.fake.prompts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn cancel_interrupts_and_reports_cancelled_only_on_native_turn_end() {
    let mut rig = rig();
    rig.send(PROMPT).await;
    rig.next().await;
    rig.observer().await.accepted().await;
    rig.next().await;
    rig.send(r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#)
        .await;
    for _ in 0..200 {
        if rig.fake.interrupts.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(rig.fake.interrupts.load(Ordering::SeqCst), 1);
    rig.quiet().await;
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    assert_eq!(
        rig.next().await.value()["result"]["stopReason"],
        "cancelled"
    );
}

/// T-1050 (Nexus 7.3 real binary): an interrupted headed Claude turn has no `Stop` hook and so no
/// `TurnEnd`; its native evidence is the transcript's structured interrupted record, which the
/// daemon settles through `TurnAcceptanceObserver::input_interrupted`. The ACP prompt must resolve
/// `cancelled` from that evidence instead of hanging forever.
#[tokio::test]
async fn cancel_settles_cancelled_on_native_interrupted_record_without_turn_end() {
    let mut rig = rig();
    rig.send(PROMPT).await;
    rig.next().await;
    let observer = rig.observer().await;
    observer.accepted().await;
    rig.next().await;
    rig.send(r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#)
        .await;
    for _ in 0..200 {
        if rig.fake.interrupts.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(rig.fake.interrupts.load(Ordering::SeqCst), 1);
    rig.quiet().await;
    observer
        .input_interrupted("prompt interrupted before reply", true)
        .await
        .unwrap();
    let result = rig.next().await;
    assert_eq!(result.value()["result"]["stopReason"], "cancelled");
    assert_eq!(
        result.value()["result"]["_meta"]["nexus"]["evidence"],
        "native-interrupted-record"
    );
    // A late TurnEnd (or a repeated settlement) never produces a second result.
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    observer
        .input_interrupted("prompt interrupted before reply", true)
        .await
        .unwrap();
    rig.quiet().await;
}

/// An interrupt that did not come through ACP (Esc in the terminal, Lens Stop) still ends this
/// prompt: the turn is over and the client must not wait forever.
#[tokio::test]
async fn native_interrupt_without_acp_cancel_settles_the_prompt_cancelled() {
    let mut rig = rig();
    rig.send(PROMPT).await;
    rig.next().await;
    let observer = rig.observer().await;
    observer.accepted().await;
    rig.next().await;
    observer
        .input_interrupted("prompt interrupted before reply", true)
        .await
        .unwrap();
    assert_eq!(
        rig.next().await.value()["result"]["stopReason"],
        "cancelled"
    );
    assert_eq!(rig.fake.interrupts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn send_queued_now_reports_sent_not_sent_and_failure() {
    let mut rig = rig();
    rig.fake.send_now.lock().unwrap().extend([
        Ok(true),
        Ok(false),
        Err("this terminal backend has no native input queue".into()),
    ]);
    let call = |id: u32| {
        format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"{}","params":{{"sessionId":"primary"}}}}"#,
            headed_acp::SEND_QUEUED_NOW
        )
    };
    rig.send(&call(1)).await;
    assert_eq!(rig.next().await.value()["result"]["outcome"], "sent");
    rig.send(&call(2)).await;
    assert_eq!(rig.next().await.value()["result"]["outcome"], "not_sent");
    rig.send(&call(3)).await;
    let failed = rig.next().await;
    assert_eq!(failed.value()["error"]["data"]["outcome"], "not_sent");
}

#[tokio::test]
async fn updates_map_thinking_user_input_and_tool_calls() {
    let mut rig = rig();
    update(
        &rig.tx,
        "s_headed",
        AgentUpdateKind::Thinking,
        json!({"text": "hmm"}),
    );
    assert_eq!(
        rig.next().await.value()["params"]["update"]["sessionUpdate"],
        "agent_thought_chunk"
    );
    update(
        &rig.tx,
        "s_headed",
        AgentUpdateKind::UserInput,
        json!({"text": "typed"}),
    );
    assert_eq!(
        rig.next().await.value()["params"]["update"]["sessionUpdate"],
        "user_message_chunk"
    );
    update(
        &rig.tx,
        "s_headed",
        AgentUpdateKind::ToolCall,
        json!({"id": "t1", "name": "Bash", "status": "running", "input": {"command": "ls"}}),
    );
    let tool = rig.next().await;
    let tool = &tool.value()["params"]["update"];
    assert_eq!(tool["sessionUpdate"], "tool_call_update");
    assert_eq!(tool["toolCallId"], "t1");
    assert_eq!(tool["status"], "in_progress");
    assert_eq!(tool["rawInput"]["command"], "ls");
}

#[tokio::test]
async fn lagged_projection_fails_instead_of_dropping() {
    let fake = Arc::new(Fake::default());
    let publisher = GatewayStreamPublisher::new(1);
    let tgt = target(None);
    let source = HeadedUpdateSource::from_publisher(&publisher, &tgt.session_id.0);
    // Overfill before the pump reads: the subscription lags.
    update(
        &publisher,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "a"}),
    );
    update(
        &publisher,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "b"}),
    );
    update(
        &publisher,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "c"}),
    );
    let mut attachment = headed_acp::attach(fake, &tgt, source).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match attachment.recv().await {
                Ok(Some(_)) => continue,
                other => return other.map(|m| m.is_some()),
            }
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(outcome, Err(AcpPortError::StreamGap)),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn stale_or_foreign_targets_are_refused_and_retirement_ends_the_stream() {
    let fake = Arc::new(Fake::default());
    let publisher = GatewayStreamPublisher::new(4);
    assert!(matches!(
        headed_acp::attach(
            fake.clone(),
            &target(Some("ctx-1")),
            HeadedUpdateSource::from_publisher(&publisher, "s_headed"),
        ),
        Err(AcpPortError::InvalidTarget)
    ));
    fake.stale.store(true, Ordering::SeqCst);
    assert!(matches!(
        headed_acp::attach(
            fake.clone(),
            &target(None),
            HeadedUpdateSource::from_publisher(&publisher, "s_headed"),
        ),
        Err(AcpPortError::StaleBinding)
    ));

    let rig = rig();
    rig.fake.stale.store(true, Ordering::SeqCst);
    assert!(matches!(
        rig.attachment.sender().send(rpc(PROMPT)).await,
        Err(AcpPortError::StaleBinding)
    ));
    assert!(rig.fake.prompts.lock().unwrap().is_empty());
}

// ---- Routing: the granted bridge serves only an opted-in headed registration ----

use nexus::daemon::pty_transport::PtyTransport;
use nexus::daemon::routed_acp_sessions::RoutedAcpSessionPort;
use nexus_contracts::{AcpPortResult, AcpSessionPort, Caller, Tier};
use nexus_pty::HarnessInput;

#[derive(Default)]
struct NeverHeadless(AtomicUsize);
#[async_trait]
impl AcpSessionPort for NeverHeadless {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(AcpPortError::Unsupported)
    }
}

/// A headed input whose own receipt fires on submit; opt-in is configurable.
struct ReceiptInput {
    opted_in: bool,
    background_supported: bool,
    background_calls: AtomicUsize,
    submitted: Mutex<Vec<String>>,
}
#[async_trait]
impl HarnessInput for ReceiptInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("headed ACP must use the observed path");
    }
    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.submitted.lock().unwrap().push(text.into());
        observer.accepted().await;
        Ok(())
    }
    fn headed_acp_turns(&self) -> bool {
        self.opted_in
    }
    fn supports_background_active_task(&self) -> bool {
        self.background_supported
    }
    async fn background_active_task(&self) -> Result<bool, String> {
        if !self.background_supported {
            return Err("this terminal backend does not support backgrounding active tasks".into());
        }
        self.background_calls.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }
}

fn routed_target() -> AcpSessionTarget {
    target(Some("primary"))
}
fn operator() -> Caller {
    Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}
fn bound(opted_in: bool) -> (PtyTransport, Arc<ReceiptInput>) {
    bound_with_bg(opted_in, false)
}
fn bound_with_bg(opted_in: bool, background_supported: bool) -> (PtyTransport, Arc<ReceiptInput>) {
    let pty = PtyTransport::default();
    let input = Arc::new(ReceiptInput {
        opted_in,
        background_supported,
        background_calls: AtomicUsize::new(0),
        submitted: Mutex::default(),
    });
    pty.bind(routed_target().session_id, input.clone());
    (pty, input)
}

#[tokio::test]
async fn bridge_needs_grant_projection_and_opt_in_and_never_falls_to_headless() {
    let publisher = GatewayStreamPublisher::new(16);
    for (opted_in, policy, projection) in [
        (true, HeadedAcpPolicy::Deny, Some(publisher.clone())),
        (true, HeadedAcpPolicy::ExistingNativePolicy, None),
        (
            false,
            HeadedAcpPolicy::ExistingNativePolicy,
            Some(publisher.clone()),
        ),
    ] {
        let (pty, input) = bound(opted_in);
        let headless = Arc::new(NeverHeadless::default());
        let routed = RoutedAcpSessionPort::new(pty, headless.clone(), |_| false)
            .with_headed_terminal(policy, projection);
        assert!(matches!(
            routed.attach_acp(&operator(), &routed_target()).await,
            Err(AcpPortError::Unsupported)
        ));
        assert_eq!(
            headless.0.load(Ordering::SeqCst),
            0,
            "bound headed never goes headless"
        );
        assert!(input.submitted.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn granted_opted_in_binding_round_trips_on_its_own_records() {
    let publisher = GatewayStreamPublisher::new(16);
    let (pty, input) = bound(true);
    let routed =
        RoutedAcpSessionPort::new(pty.clone(), Arc::new(NeverHeadless::default()), |_| false)
            .with_headed_terminal(
                HeadedAcpPolicy::ExistingNativePolicy,
                Some(publisher.clone()),
            );
    let mut attachment = routed
        .attach_acp(&operator(), &routed_target())
        .await
        .unwrap();
    assert_eq!(
        attachment.profile().backend,
        AcpSessionBackend::StructuredBridge
    );
    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let mut stages = Vec::new();
    let result = loop {
        let message = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_parts()
            .0;
        if message.value()["method"] == headed_acp::RECEPTION {
            stages.push(
                message.value()["params"]["stage"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
            if stages.contains(&"api_accepted".to_owned()) {
                publisher.publish_agent_update(
                    &routed_target().session_id,
                    9,
                    AgentUpdateKind::TurnEnd,
                    json!({}),
                );
            }
            continue;
        }
        break message;
    };
    assert_eq!(input.submitted.lock().unwrap().as_slice(), ["hello\nworld"]);
    assert!(stages.contains(&"api_accepted".to_owned()), "{stages:?}");
    assert_eq!(result.value()["result"]["stopReason"], "end_turn");

    // Replacing the registration revokes the bridge attachment; it never adopts the successor.
    pty.bind(
        routed_target().session_id,
        Arc::new(ReceiptInput {
            opted_in: true,
            background_supported: false,
            background_calls: AtomicUsize::new(0),
            submitted: Mutex::default(),
        }),
    );
    let after = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap();
    assert!(
        !matches!(after, Ok(Some(_))),
        "retired registration must not keep delivering"
    );
}

fn permission_request_record(
    request_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> nexus_harness_core::PermissionRequestRecord {
    nexus_harness_core::PermissionRequestRecord {
        request_id: request_id.into(),
        session_id: session_id.into(),
        runtime_id: runtime_id.into(),
        harness: "test-harness".into(),
        mode: nexus_harness_core::HarnessMode::Headed,
        tool_call_id: "call_1".into(),
        tool_title: Some("Run command".into()),
        options: vec![
            nexus_harness_core::PermissionOptionSpec {
                option_id: "allow_once".into(),
                name: "Allow once".into(),
                kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
            },
            nexus_harness_core::PermissionOptionSpec {
                option_id: "reject_once".into(),
                name: "Reject".into(),
                kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
            },
        ],
        deadline_ms: Some(10_000),
        raw_input: Some(json!({"cmd": "echo hi"})),
    }
}

fn elicitation_request_record(
    request_id: &str,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> nexus_harness_core::ElicitationRequestRecord {
    nexus_harness_core::ElicitationRequestRecord {
        hook_record: nexus_harness_core::HarnessHookRecord {
            schema_version: 1,
            occurrence_id: format!("occ_{request_id}"),
            harness: "test-harness".into(),
            mode: nexus_harness_core::HarnessMode::Headed,
            kind: nexus_harness_core::HookKind::Request,
            event: "Elicitation".into(),
            session_id: session_id.into(),
            runtime_id: runtime_id.into(),
            recorded_at_ms: 1,
            acp_mapping: nexus_harness_core::AcpMapping::ElicitationCreate,
            payload: json!({}),
        },
        permission_record: nexus_harness_core::PermissionRequestRecord {
            request_id: request_id.into(),
            session_id: session_id.into(),
            runtime_id: runtime_id.into(),
            harness: "test-harness".into(),
            mode: nexus_harness_core::HarnessMode::Headed,
            tool_call_id: "elicit_1".into(),
            tool_title: Some("Confirm target".into()),
            options: vec![
                nexus_harness_core::PermissionOptionSpec {
                    option_id: "accept".into(),
                    name: "Accept".into(),
                    kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
                },
                nexus_harness_core::PermissionOptionSpec {
                    option_id: "decline".into(),
                    name: "Decline".into(),
                    kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
                },
                nexus_harness_core::PermissionOptionSpec {
                    option_id: "cancel".into(),
                    name: "Cancel".into(),
                    kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
                },
            ],
            deadline_ms: Some(10_000),
            raw_input: None,
        },
        acp_params: json!({
            "sessionId": session_id,
            "mode": "form",
            "message": "Pick a target",
            "requestedSchema": {
                "type": "object",
                "properties": { "choice": { "type": "string" } }
            }
        }),
        agent_id: agent_id.into(),
    }
}

#[tokio::test]
async fn permission_request_round_trips_with_primary_session_id_and_real_broker() {
    let dir = tempfile::tempdir().unwrap();
    let broker = nexus::daemon::hook_decisions::HookDecisionBroker::open(dir.path()).unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (pty, _) = bound(true);
    let routed = RoutedAcpSessionPort::new(pty, Arc::new(NeverHeadless::default()), |_| false)
        .with_headed_terminal(
            HeadedAcpPolicy::ExistingNativePolicy,
            Some(publisher.clone()),
        )
        .with_headed_requests(broker.clone());
    let tgt = routed_target();
    let mut attachment = routed.attach_acp(&operator(), &tgt).await.unwrap();

    // Spawn a real blocking broker permission request.
    let broker_for_req = broker.clone();
    let req_agent = tgt.agent_id.0.clone();
    let req_sid = tgt.session_id.0.clone();
    let waiter = tokio::spawn(async move {
        broker_for_req
            .request_permission_for_agent(
                &req_agent,
                permission_request_record("req_perm_1", &req_sid, &req_sid),
                None,
            )
            .await
    });

    // Attachment receives standard ACP session/request_permission with sessionId rewritten to "primary".
    let (outbound, ticket) = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(outbound.value()["method"], "session/request_permission");
    assert_eq!(outbound.value()["id"], "req_perm_1");
    assert_eq!(outbound.value()["params"]["sessionId"], "primary");
    assert_eq!(
        outbound.value()["params"]["toolCall"]["toolCallId"],
        "call_1"
    );

    // Client replies with a standard ACP JSON-RPC response using the exact request ticket.
    attachment
        .sender()
        .answer(
            ticket.expect("permission request must carry a responder ticket"),
            rpc(
                r#"{"jsonrpc":"2.0","id":"req_perm_1","result":{"outcome":{"outcome":"selected","optionId":"allow_once"}}}"#,
            ),
        )
        .await
        .unwrap();

    let outcome = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        outcome,
        nexus_harness_core::PermissionDecisionOutcome::Selected { ref option_id, .. }
            if option_id == "allow_once"
    ));

    // Attachment observes authoritative settlement notification.
    let settled = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(settled.value()["method"], headed_acp::REQUEST_SETTLED);
    assert_eq!(settled.value()["params"]["requestId"], "req_perm_1");
    assert_eq!(settled.value()["params"]["state"], "settled");
}

#[tokio::test]
async fn elicitation_request_round_trips_over_real_broker_and_client_error_cancels() {
    let dir = tempfile::tempdir().unwrap();
    let broker = nexus::daemon::hook_decisions::HookDecisionBroker::open(dir.path()).unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (pty, _) = bound(true);
    let routed = RoutedAcpSessionPort::new(pty, Arc::new(NeverHeadless::default()), |_| false)
        .with_headed_terminal(
            HeadedAcpPolicy::ExistingNativePolicy,
            Some(publisher.clone()),
        )
        .with_headed_requests(broker.clone());
    let tgt = routed_target();
    let mut attachment = routed.attach_acp(&operator(), &tgt).await.unwrap();

    // 1. Accept with content.
    let broker_1 = broker.clone();
    let rec_1 = elicitation_request_record(
        "req_elicit_1",
        &tgt.agent_id.0,
        &tgt.session_id.0,
        &tgt.runtime_id.0,
    );
    let waiter_1 =
        tokio::spawn(async move { broker_1.request_elicitation_for_agent(rec_1, None).await });

    let (frame_1, ticket_1) = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame_1.value()["method"], "elicitation/create");
    assert_eq!(frame_1.value()["id"], "req_elicit_1");
    assert_eq!(frame_1.value()["params"]["sessionId"], "primary");

    attachment
        .sender()
        .answer(
            ticket_1.expect("elicitation request must carry a responder ticket"),
            rpc(
                r#"{"jsonrpc":"2.0","id":"req_elicit_1","result":{"action":"accept","content":{"choice":"yes"}}}"#,
            ),
        )
        .await
        .unwrap();
    let reply_1 = tokio::time::timeout(Duration::from_secs(5), waiter_1)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply_1,
        nexus_harness_core::ElicitationDecisionOutcome::Answered {
            ref action,
            ref content,
            ..
        } if action == "accept" && *content == Some(json!({"choice": "yes"}))
    ));
    // Drain settlement notification.
    let settled_1 = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(settled_1.value()["method"], headed_acp::REQUEST_SETTLED);

    // 2. Client JSON-RPC error cancels safely without hanging the broker or closing the attachment.
    let broker_2 = broker.clone();
    let rec_2 = elicitation_request_record(
        "req_elicit_2",
        &tgt.agent_id.0,
        &tgt.session_id.0,
        &tgt.runtime_id.0,
    );
    let waiter_2 =
        tokio::spawn(async move { broker_2.request_elicitation_for_agent(rec_2, None).await });
    let (frame_2, ticket_2) = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame_2.value()["id"], "req_elicit_2");
    attachment
        .sender()
        .answer(
            ticket_2.expect("elicitation request must carry a responder ticket"),
            rpc(
                r#"{"jsonrpc":"2.0","id":"req_elicit_2","error":{"code":-32601,"message":"unsupported"}}"#,
            ),
        )
        .await
        .unwrap();
    let reply_2 = tokio::time::timeout(Duration::from_secs(5), waiter_2)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply_2,
        nexus_harness_core::ElicitationDecisionOutcome::Answered { ref action, .. }
            if action == "cancel"
    ));
}

#[tokio::test]
async fn snapshot_open_request_is_delivered_once_and_external_settlement_wins_race() {
    let dir = tempfile::tempdir().unwrap();
    let broker = nexus::daemon::hook_decisions::HookDecisionBroker::open(dir.path()).unwrap();
    let tgt = routed_target();

    // Open a pending request BEFORE attaching.
    let broker_req = broker.clone();
    let req_agent = tgt.agent_id.0.clone();
    let req_sid = tgt.session_id.0.clone();
    let waiter = tokio::spawn(async move {
        broker_req
            .request_permission_for_agent(
                &req_agent,
                permission_request_record("req_pre_attach", &req_sid, &req_sid),
                None,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while broker
            .open_pending_for_session(&tgt.session_id.0)
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let (pty, _) = bound(true);
    let routed = RoutedAcpSessionPort::new(pty, Arc::new(NeverHeadless::default()), |_| false)
        .with_headed_terminal(
            HeadedAcpPolicy::ExistingNativePolicy,
            Some(publisher.clone()),
        )
        .with_headed_requests(broker.clone());
    let mut attachment = routed.attach_acp(&operator(), &tgt).await.unwrap();

    // Already-open request arrives immediately on attach.
    let (frame, ticket) = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame.value()["id"], "req_pre_attach");

    // Human settles it in the terminal before the ACP client replies.
    assert!(broker.dismiss_by_tui("req_pre_attach"));
    let outcome = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        outcome,
        nexus_harness_core::PermissionDecisionOutcome::Cancelled { .. }
    ));

    let settled = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(settled.value()["method"], headed_acp::REQUEST_SETTLED);
    assert_eq!(settled.value()["params"]["requestId"], "req_pre_attach");
    assert_eq!(settled.value()["params"]["resolvedBy"], "tui");

    // Late client response for the already-settled request is ignored cleanly; channel stays open.
    attachment
        .sender()
        .answer(
            ticket.expect("snapshot permission request must carry a responder ticket"),
            rpc(
                r#"{"jsonrpc":"2.0","id":"req_pre_attach","result":{"outcome":{"outcome":"selected","optionId":"allow_once"}}}"#,
            ),
        )
        .await
        .unwrap();
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":77,"method":"initialize","params":{"protocolVersion":1}}"#,
        ))
        .await
        .unwrap();
    let init = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(init.value()["id"], 77);
    let exts = init.value()["result"]["_meta"]["nexus"]["extensions"]
        .as_array()
        .unwrap();
    assert!(exts.iter().any(|v| v == headed_acp::REQUEST_SETTLED));
}

struct FakeRequestStream {
    events: Mutex<
        VecDeque<Result<headed_acp::HeadedRequestEvent, headed_acp::HeadedRequestStreamError>>,
    >,
}

#[async_trait]
impl headed_acp::HeadedRequestStream for FakeRequestStream {
    async fn recv(
        &mut self,
    ) -> Result<headed_acp::HeadedRequestEvent, headed_acp::HeadedRequestStreamError> {
        if let Some(next) = self.events.lock().unwrap().pop_front() {
            return next;
        }
        std::future::pending().await
    }
}

struct FakeRequestPort {
    initial: Vec<headed_acp::HeadedPendingRequest>,
    events: Mutex<
        VecDeque<Result<headed_acp::HeadedRequestEvent, headed_acp::HeadedRequestStreamError>>,
    >,
    respond_outcome: Mutex<Option<headed_acp::HeadedRequestReplyOutcome>>,
}

#[async_trait]
impl headed_acp::HeadedRequestPort for FakeRequestPort {
    fn subscribe(
        &self,
        _session_id: &str,
    ) -> (
        Vec<headed_acp::HeadedPendingRequest>,
        Box<dyn headed_acp::HeadedRequestStream>,
    ) {
        let mut taken = VecDeque::new();
        std::mem::swap(&mut *self.events.lock().unwrap(), &mut taken);
        (
            self.initial.clone(),
            Box::new(FakeRequestStream {
                events: Mutex::new(taken),
            }),
        )
    }
    async fn respond(
        &self,
        _session_id: &str,
        _request_id: &str,
        _reply: headed_acp::HeadedRequestReply,
    ) -> headed_acp::HeadedRequestReplyOutcome {
        self.respond_outcome
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(headed_acp::HeadedRequestReplyOutcome::SettledOrGone)
    }
}

#[tokio::test]
async fn broker_persistence_failure_returns_stream_gap_distinct_from_invalid() {
    let fake = Arc::new(Fake::default());
    let tgt = target(Some("primary"));
    let req_port = Arc::new(FakeRequestPort {
        initial: vec![headed_acp::HeadedPendingRequest {
            request_id: "req_persist_fail".into(),
            method: "session/request_permission".into(),
            session_id: tgt.session_id.0.clone(),
            runtime_id: tgt.runtime_id.0.clone(),
            params: json!({
                "sessionId": tgt.session_id.0,
                "toolCall": {"toolCallId": "c1"},
                "options": [{"optionId": "allow_once", "name": "Allow", "kind": "allow_once"}],
            }),
        }],
        events: Mutex::default(),
        respond_outcome: Mutex::new(Some(headed_acp::HeadedRequestReplyOutcome::Failed(
            "journal write failed".into(),
        ))),
    });
    let publisher = GatewayStreamPublisher::new(16);
    let mut attachment = headed_acp::attach_with_requests(
        fake,
        &tgt,
        HeadedUpdateSource::from_publisher(&publisher, &tgt.session_id.0),
        Some(req_port),
    )
    .unwrap();
    let (frame, ticket) = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame.value()["id"], "req_persist_fail");
    let err = attachment
        .sender()
        .answer(
            ticket.unwrap(),
            rpc(
                r#"{"jsonrpc":"2.0","id":"req_persist_fail","result":{"outcome":{"outcome":"selected","optionId":"allow_once"}}}"#,
            ),
        )
        .await;
    assert!(
        matches!(err, Err(AcpPortError::StreamGap)),
        "uncertain persistence failure must surface as StreamGap, got {err:?}"
    );
    let after = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap();
    assert!(matches!(after, Err(AcpPortError::StreamGap)));
}

#[tokio::test]
async fn schema_invalid_elicitation_reply_fails_channel_and_reconnect_recovers_open_offer() {
    let dir = tempfile::tempdir().unwrap();
    let broker = nexus::daemon::hook_decisions::HookDecisionBroker::open(dir.path()).unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (pty, _) = bound(true);
    let routed = RoutedAcpSessionPort::new(pty, Arc::new(NeverHeadless::default()), |_| false)
        .with_headed_terminal(
            HeadedAcpPolicy::ExistingNativePolicy,
            Some(publisher.clone()),
        )
        .with_headed_requests(broker.clone());
    let tgt = routed_target();

    let mut att1 = routed.attach_acp(&operator(), &tgt).await.unwrap();
    let broker_req = broker.clone();
    let rec = elicitation_request_record(
        "req_elicit_schema",
        &tgt.agent_id.0,
        &tgt.session_id.0,
        &tgt.runtime_id.0,
    );
    let waiter =
        tokio::spawn(async move { broker_req.request_elicitation_for_agent(rec, None).await });

    let (frame1, ticket1) = tokio::time::timeout(Duration::from_secs(5), att1.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame1.value()["method"], "elicitation/create");
    assert_eq!(frame1.value()["id"], "req_elicit_schema");

    // Valid correlated JSON-RPC envelope, but numeric `choice: 42` violates `type: "string"`.
    let refused = att1
        .sender()
        .answer(
            ticket1.expect("elicitation request must carry a responder ticket"),
            rpc(r#"{"jsonrpc":"2.0","id":"req_elicit_schema","result":{"action":"accept","content":{"choice":42}}}"#),
        )
        .await;
    assert!(
        matches!(refused, Err(AcpPortError::InvalidMessageKind)),
        "schema refusal must fail closed instead of returning Ok: {refused:?}"
    );
    // Attachment itself is failed closed (no fabricated settlement).
    let after_fail = tokio::time::timeout(Duration::from_secs(5), att1.recv())
        .await
        .unwrap();
    assert!(matches!(after_fail, Err(AcpPortError::InvalidMessageKind)));
    // Broker offer stays open and unwritten; waiter is NOT cancelled.
    assert!(
        !waiter.is_finished(),
        "schema refusal must not cancel the native elicitation"
    );
    assert_eq!(
        broker.open_pending_for_session(&tgt.session_id.0).len(),
        1,
        "offer must remain open for reconnect/terminal/HTTP recovery"
    );

    // Reconnecting a fresh attachment resnapshots the still-open offer with a fresh ticket.
    let mut att2 = routed.attach_acp(&operator(), &tgt).await.unwrap();
    let (frame2, ticket2) = tokio::time::timeout(Duration::from_secs(5), att2.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(frame2.value()["id"], "req_elicit_schema");
    att2.sender()
        .answer(
            ticket2.expect("reconnected elicitation request must carry a fresh ticket"),
            rpc(r#"{"jsonrpc":"2.0","id":"req_elicit_schema","result":{"action":"accept","content":{"choice":"recovered"}}}"#),
        )
        .await
        .unwrap();

    let settled_outcome = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        settled_outcome,
        nexus_harness_core::ElicitationDecisionOutcome::Answered {
            ref action,
            ref content,
            ..
        } if action == "accept" && *content == Some(json!({"choice": "recovered"}))
    ));
    let settled = tokio::time::timeout(Duration::from_secs(5), att2.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(settled.value()["method"], headed_acp::REQUEST_SETTLED);
    assert_eq!(settled.value()["params"]["requestId"], "req_elicit_schema");
}

#[tokio::test]
async fn foreign_requests_are_filtered_and_request_stream_lag_fails_closed() {
    let fake = Arc::new(Fake::default());
    let tgt = target(Some("primary"));
    let req_port = Arc::new(FakeRequestPort {
        initial: vec![
            headed_acp::HeadedPendingRequest {
                request_id: "foreign_session".into(),
                method: "session/request_permission".into(),
                session_id: "s_other".into(),
                runtime_id: "s_other".into(),
                params: json!({"sessionId": "s_other", "toolCall": {"toolCallId": "c"}, "options": []}),
            },
            headed_acp::HeadedPendingRequest {
                request_id: "foreign_runtime".into(),
                method: "session/request_permission".into(),
                session_id: tgt.session_id.0.clone(),
                runtime_id: "s_other".into(),
                params: json!({"sessionId": tgt.session_id.0, "toolCall": {"toolCallId": "c"}, "options": []}),
            },
            headed_acp::HeadedPendingRequest {
                request_id: "bad_method".into(),
                method: "session/prompt".into(),
                session_id: tgt.session_id.0.clone(),
                runtime_id: tgt.runtime_id.0.clone(),
                params: json!({}),
            },
            headed_acp::HeadedPendingRequest {
                request_id: "matching_req".into(),
                method: "session/request_permission".into(),
                session_id: tgt.session_id.0.clone(),
                runtime_id: tgt.runtime_id.0.clone(),
                params: json!({"sessionId": tgt.session_id.0, "toolCall": {"toolCallId": "c1"}, "options": []}),
            },
        ],
        events: Mutex::new(VecDeque::from([Err(
            headed_acp::HeadedRequestStreamError::Lagged,
        )])),
        respond_outcome: Mutex::default(),
    });
    let publisher = GatewayStreamPublisher::new(16);
    let mut attachment = headed_acp::attach_with_requests(
        fake,
        &tgt,
        HeadedUpdateSource::from_publisher(&publisher, &tgt.session_id.0),
        Some(req_port),
    )
    .unwrap();
    // Lag fails closed with StreamGap (or after draining matching_req, never delivering foreign items).
    let mut saw_gap = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(5), attachment.recv())
            .await
            .unwrap()
        {
            Ok(Some(msg)) => {
                let id = msg.into_parts().0.value()["id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                assert_eq!(
                    id, "matching_req",
                    "foreign/unsupported request leaked: {id}"
                );
            }
            Err(AcpPortError::StreamGap) => {
                saw_gap = true;
                break;
            }
            other => panic!("unexpected recv result: {other:?}"),
        }
    }
    assert!(
        saw_gap,
        "lagged request stream must fail closed with StreamGap"
    );
}

#[tokio::test]
async fn background_task_advertised_when_supported_reports_sent_not_sent_failure_and_bad_session() {
    let fake = Arc::new(Fake::default());
    fake.supports_background_task.store(true, Ordering::SeqCst);
    fake.background_task.lock().unwrap().extend([
        Ok(true),
        Ok(false),
        Err("input lane busy".into()),
    ]);
    let publisher = GatewayStreamPublisher::new(16);
    let tgt = target(None);
    let mut attachment = headed_acp::attach(
        fake,
        &tgt,
        HeadedUpdateSource::from_publisher(&publisher, &tgt.session_id.0),
    )
    .unwrap();
    assert!(attachment
        .profile()
        .send_methods
        .contains(&headed_acp::BACKGROUND_TASK.to_string()));

    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#,
        ))
        .await
        .unwrap();
    let init = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    let exts = init.value()["result"]["_meta"]["nexus"]["extensions"]
        .as_array()
        .unwrap();
    assert!(exts
        .iter()
        .any(|v| v.as_str() == Some(headed_acp::BACKGROUND_TASK)));

    let call = |id: u32, sid: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"{}","params":{{"sessionId":"{sid}"}}}}"#,
            headed_acp::BACKGROUND_TASK
        )
    };
    attachment
        .sender()
        .send(rpc(&call(2, "primary")))
        .await
        .unwrap();
    let r1 = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(r1.value()["result"]["outcome"], "sent");

    attachment
        .sender()
        .send(rpc(&call(3, "primary")))
        .await
        .unwrap();
    let r2 = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(r2.value()["result"]["outcome"], "not_sent");
    assert_eq!(r2.value()["result"]["reason"], "no active turn is running");

    attachment
        .sender()
        .send(rpc(&call(4, "primary")))
        .await
        .unwrap();
    let r3 = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(r3.value()["error"]["code"], -32000);
    assert_eq!(r3.value()["error"]["data"]["outcome"], "not_sent");

    attachment
        .sender()
        .send(rpc(&call(5, "other")))
        .await
        .unwrap();
    let r4 = tokio::time::timeout(Duration::from_secs(5), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(r4.value()["error"]["code"], -32000);
    assert_eq!(r4.value()["error"]["message"], "unknown sessionId");

    drop(publisher);
}

#[tokio::test]
async fn background_task_not_advertised_and_refused_when_unsupported() {
    let mut rig = rig();
    assert!(!rig
        .attachment
        .profile()
        .send_methods
        .contains(&headed_acp::BACKGROUND_TASK.to_string()));
    rig.send(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#)
        .await;
    let init = rig.next().await;
    let exts = init.value()["result"]["_meta"]["nexus"]["extensions"]
        .as_array()
        .unwrap();
    assert!(!exts
        .iter()
        .any(|v| v.as_str() == Some(headed_acp::BACKGROUND_TASK)));

    let err = rig
        .attachment
        .sender()
        .send(rpc(&format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"{}","params":{{"sessionId":"primary"}}}}"#,
            headed_acp::BACKGROUND_TASK
        )))
        .await
        .unwrap_err();
    assert_eq!(err, AcpPortError::UnsupportedMethod);
}

#[tokio::test]
async fn routed_headed_acp_propagates_background_task_support_from_pty_binding() {
    let publisher = GatewayStreamPublisher::new(16);

    // Background-capable headed binding advertises and executes the background-task path.
    let (pty_bg, input_bg) = bound_with_bg(true, true);
    let routed_bg =
        RoutedAcpSessionPort::new(pty_bg, Arc::new(NeverHeadless::default()), |_| false)
            .with_headed_terminal(
                HeadedAcpPolicy::ExistingNativePolicy,
                Some(publisher.clone()),
            );
    let mut att_bg = routed_bg
        .attach_acp(&operator(), &routed_target())
        .await
        .unwrap();
    assert!(att_bg
        .profile()
        .send_methods
        .contains(&headed_acp::BACKGROUND_TASK.to_string()));
    att_bg
        .sender()
        .send(rpc(&format!(
            r#"{{"jsonrpc":"2.0","id":"bg1","method":"{}","params":{{"sessionId":"primary"}}}}"#,
            headed_acp::BACKGROUND_TASK
        )))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(5), att_bg.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(reply.value()["result"]["outcome"], "sent");
    assert_eq!(input_bg.background_calls.load(Ordering::SeqCst), 1);

    // Non-background-capable headed binding omits background_task and refuses it.
    let (pty_no_bg, _input_no_bg) = bound_with_bg(true, false);
    let routed_no_bg =
        RoutedAcpSessionPort::new(pty_no_bg, Arc::new(NeverHeadless::default()), |_| false)
            .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(publisher));
    let att_no_bg = routed_no_bg
        .attach_acp(&operator(), &routed_target())
        .await
        .unwrap();
    assert!(!att_no_bg
        .profile()
        .send_methods
        .contains(&headed_acp::BACKGROUND_TASK.to_string()));
    assert_eq!(
        att_no_bg
            .sender()
            .send(rpc(&format!(
                r#"{{"jsonrpc":"2.0","id":"bg2","method":"{}","params":{{"sessionId":"primary"}}}}"#,
                headed_acp::BACKGROUND_TASK
            )))
            .await
            .unwrap_err(),
        AcpPortError::UnsupportedMethod
    );
}

struct GatedUpdateFeed {
    rx: broadcast::Receiver<GatewayStreamFrame>,
    gate_before_recv: Arc<AtomicBool>,
    gate_after_recv: Arc<AtomicBool>,
    parked: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl HeadedUpdateFeed for GatedUpdateFeed {
    async fn recv(&mut self) -> Result<GatewayStreamFrame, HeadedUpdateStreamError> {
        if self.gate_before_recv.load(Ordering::SeqCst) {
            self.parked.notify_one();
            self.release.notified().await;
        }
        let frame = match self.rx.recv().await {
            Ok(frame) => frame,
            Err(broadcast::error::RecvError::Lagged(_)) => {
                return Err(HeadedUpdateStreamError::Lagged);
            }
            Err(broadcast::error::RecvError::Closed) => {
                return Err(HeadedUpdateStreamError::Closed);
            }
        };
        if self.gate_after_recv.load(Ordering::SeqCst) {
            self.parked.notify_one();
            self.release.notified().await;
        }
        Ok(frame)
    }
}

#[tokio::test]
async fn correlated_terminal_follows_already_published_text() {
    let fake = Arc::new(Fake::default());
    fake.uses_native_result.store(true, Ordering::SeqCst);
    let publisher = GatewayStreamPublisher::new(16);
    let tgt = target(None);
    let gate = Arc::new(AtomicBool::new(true));
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let feed = Box::new(GatedUpdateFeed {
        rx: publisher.subscribe(),
        gate_before_recv: gate.clone(),
        gate_after_recv: Arc::new(AtomicBool::new(false)),
        parked: parked.clone(),
        release: release.clone(),
    });
    let attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::from_publisher_with_feed(&publisher, &tgt.session_id.0, feed),
    )
    .unwrap();
    let mut rig = Rig {
        fake,
        tx: publisher,
        attachment,
    };
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .unwrap();
    rig.send(PROMPT).await;
    assert_eq!(
        rig.next().await.value()["params"]["stage"],
        "terminal_received"
    );
    let observer = rig.observer().await;
    observer.accepted().await;
    assert_eq!(rig.next().await.value()["params"]["stage"], "api_accepted");

    update(
        &rig.tx,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text":"final text"}),
    );
    observer
        .native_result(nexus_pty::NativeTurnResult::Completed)
        .await;
    gate.store(false, Ordering::SeqCst);
    release.notify_one();
    assert_eq!(
        rig.next().await.value()["params"]["update"]["content"]["text"],
        "final text"
    );
    assert_eq!(rig.next().await.value()["result"]["stopReason"], "end_turn");
}

#[tokio::test]
async fn held_pump_queued_pre_receipt_turn_end_does_not_complete_new_prompt() {
    let fake = Arc::new(Fake::default());
    let publisher = GatewayStreamPublisher::new(16);
    let tgt = target(None);
    let gate_before_recv = Arc::new(AtomicBool::new(true));
    let gate_after_recv = Arc::new(AtomicBool::new(false));
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let feed = Box::new(GatedUpdateFeed {
        rx: publisher.subscribe(),
        gate_before_recv: gate_before_recv.clone(),
        gate_after_recv: gate_after_recv.clone(),
        parked: parked.clone(),
        release: release.clone(),
    });
    let pub_for_wm = publisher.clone();
    let sid = tgt.session_id.0.clone();
    let mut attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::new(
            feed,
            Arc::new(move || pub_for_wm.latest_agent_update_id(&sid)),
        ),
    )
    .unwrap();

    // Wait until the pump is deterministically held BEFORE reading from the broadcast queue.
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .expect("pump parked before recv");

    // Case 1: old TurnEnd queued unread in broadcast::Receiver before observer.accepted().
    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let rx_term = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_term.value()["params"]["stage"], "terminal_received");
    let observer1 = fake.observers.lock().unwrap().remove(0);

    // Publish earlier turn's TurnEnd while pump is held, then accept the new prompt.
    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    observer1.accepted().await;
    let rx_acc = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_acc.value()["params"]["stage"], "api_accepted");

    // Release the held pump: the queued pre-receipt TurnEnd must NOT complete the new prompt.
    gate_before_recv.store(false, Ordering::SeqCst);
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_millis(120), attachment.recv())
            .await
            .is_err(),
        "pre-receipt queued TurnEnd must leave the new prompt pending"
    );

    // A genuine post-receipt TurnEnd completes the prompt cleanly.
    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    let done1 = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(done1.value()["result"]["stopReason"], "end_turn");

    // Case 2: old TurnEnd ALREADY dequeued from broadcast::Receiver and held right before
    // pump hands it to Scope::on_agent_update when observer.accepted() runs.
    gate_after_recv.store(true, Ordering::SeqCst);
    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let rx_term2 = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_term2.value()["params"]["stage"], "terminal_received");
    let observer2 = fake.observers.lock().unwrap().remove(0);

    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .expect("pump dequeued pre-receipt TurnEnd and parked before processing");
    observer2.accepted().await;
    let rx_acc2 = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_acc2.value()["params"]["stage"], "api_accepted");

    gate_after_recv.store(false, Ordering::SeqCst);
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_millis(120), attachment.recv())
            .await
            .is_err(),
        "already-dequeued pre-receipt TurnEnd must leave the new prompt pending"
    );

    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    let done2 = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(done2.value()["result"]["stopReason"], "end_turn");
}

#[tokio::test]
async fn native_queued_shared_turn_excludes_prior_turn_end_and_completes_on_post_receipt_end() {
    let fake = Arc::new(Fake::default());
    fake.admit
        .lock()
        .unwrap()
        .push_back(Ok(OperatorPromptAdmission::NativeQueued));
    let publisher = GatewayStreamPublisher::new(16);
    let tgt = target(None);
    let gate_before_recv = Arc::new(AtomicBool::new(true));
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let feed = Box::new(GatedUpdateFeed {
        rx: publisher.subscribe(),
        gate_before_recv: gate_before_recv.clone(),
        gate_after_recv: Arc::new(AtomicBool::new(false)),
        parked: parked.clone(),
        release: release.clone(),
    });
    let pub_for_wm = publisher.clone();
    let sid = tgt.session_id.0.clone();
    let mut attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::new(
            feed,
            Arc::new(move || pub_for_wm.latest_agent_update_id(&sid)),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .expect("pump parked");

    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let queued = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(queued.value()["params"]["stage"], "terminal_received");
    assert_eq!(queued.value()["params"]["admission"], "native_queued");
    let observer = fake.observers.lock().unwrap().remove(0);

    // Earlier turn ends while this prompt is natively queued; then harness accepts this prompt.
    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    observer.accepted().await;
    let accepted = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(accepted.value()["params"]["stage"], "api_accepted");

    gate_before_recv.store(false, Ordering::SeqCst);
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_millis(120), attachment.recv())
            .await
            .is_err(),
        "prior turn end must not complete natively queued prompt"
    );

    // Subsequent shared/dequeued turn end completes the prompt.
    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    let done = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(done.value()["result"]["stopReason"], "end_turn");
}

#[tokio::test]
async fn held_pump_lag_and_rebind_never_manufacture_completion_from_silence() {
    // 1. Lag while an accepted prompt is pending fails closed with StreamGap, never end_turn.
    let fake = Arc::new(Fake::default());
    let publisher = GatewayStreamPublisher::new(1);
    let tgt = target(None);
    let gate_before_recv = Arc::new(AtomicBool::new(true));
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let feed = Box::new(GatedUpdateFeed {
        rx: publisher.subscribe(),
        gate_before_recv: gate_before_recv.clone(),
        gate_after_recv: Arc::new(AtomicBool::new(false)),
        parked: parked.clone(),
        release: release.clone(),
    });
    let pub_for_wm = publisher.clone();
    let sid = tgt.session_id.0.clone();
    let mut attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::new(
            feed,
            Arc::new(move || pub_for_wm.latest_agent_update_id(&sid)),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .expect("pump parked");

    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap();
    let observer = fake.observers.lock().unwrap().remove(0);
    observer.accepted().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap();

    // Overflow the 1-slot broadcast buffer while pump is held, then release.
    update(
        &publisher,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "1"}),
    );
    update(
        &publisher,
        "s_headed",
        AgentUpdateKind::Text,
        json!({"text": "2"}),
    );
    update(&publisher, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    gate_before_recv.store(false, Ordering::SeqCst);
    release.notify_one();

    let lag_outcome = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap();
    assert!(
        matches!(lag_outcome, Err(AcpPortError::StreamGap)),
        "lag must fail closed with StreamGap, never fabricate completion: {lag_outcome:?}"
    );

    // 2. Rebind/retirement while an accepted prompt is pending refuses new TurnEnd and fails closed.
    let mut rig = rig();
    rig.send(PROMPT).await;
    let _ = rig.next().await;
    let obs = rig.fake.observers.lock().unwrap().remove(0);
    obs.accepted().await;
    let _ = rig.next().await;
    rig.fake.stale.store(true, Ordering::SeqCst);
    update(&rig.tx, "s_headed", AgentUpdateKind::TurnEnd, json!({}));
    // Let the pump observe the post-retirement TurnEnd and verify it is dropped while sends fail
    // closed with StaleBinding before recv() observes EOF.
    tokio::task::yield_now().await;
    assert!(matches!(
        rig.attachment
            .sender()
            .send(rpc(&PROMPT.replace("1e0", "2")))
            .await,
        Err(AcpPortError::StaleBinding)
    ));
    assert_eq!(rig.fake.prompts.lock().unwrap().len(), 1);
    let stale_outcome = tokio::time::timeout(Duration::from_secs(2), rig.attachment.recv())
        .await
        .unwrap();
    assert!(
        matches!(stale_outcome, Ok(None)),
        "retired binding must end stream (EOF) and never complete prompt on subsequent TurnEnd: {stale_outcome:?}"
    );
}

#[tokio::test]
async fn held_feed_quiet_active_session_preserves_watermark_past_publisher_cap() {
    let fake = Arc::new(Fake::default());
    // Broadcast capacity exceeds churn count so the held feed does not lag before testing the
    // causal watermark floor.
    let publisher = GatewayStreamPublisher::new(2_048);
    let tgt = target(None);
    let gate_before_recv = Arc::new(AtomicBool::new(true));
    let gate_after_recv = Arc::new(AtomicBool::new(false));
    let parked = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let feed = Box::new(GatedUpdateFeed {
        rx: publisher.subscribe(),
        gate_before_recv: gate_before_recv.clone(),
        gate_after_recv: gate_after_recv.clone(),
        parked: parked.clone(),
        release: release.clone(),
    });
    let mut attachment = headed_acp::attach(
        fake.clone(),
        &tgt,
        HeadedUpdateSource::from_publisher_with_feed(&publisher, &tgt.session_id.0, feed),
    )
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), parked.notified())
        .await
        .expect("pump parked before recv");

    // 1. Quiet active session publishes an earlier TurnEnd (low stream_event_id) while the feed
    // is held, then >1,024 other sessions churn past MAX_LATEST_AGENT_UPDATE_SESSIONS with higher
    // stream_event_ids.
    publisher.publish_agent_update(&tgt.session_id, 1, AgentUpdateKind::TurnEnd, json!({}));
    for i in 0..1_050 {
        let other = SessionId(format!("s_other_churn_{i}"));
        publisher.publish_agent_update(&other, (i + 100) as i64, AgentUpdateKind::Text, json!({}));
    }
    assert_eq!(
        publisher.latest_agent_update_id(&tgt.session_id.0),
        1,
        "active headed ACP attachment must pin its publisher watermark past the 1,024-session cap"
    );

    // 2. Accept the next prompt on the quiet active session and release the held feed: the old
    // TurnEnd (id=1) must NOT prematurely settle the newly accepted prompt.
    attachment.sender().send(rpc(PROMPT)).await.unwrap();
    let rx_term = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_term.value()["params"]["stage"], "terminal_received");
    let observer = fake.observers.lock().unwrap().remove(0);
    observer.accepted().await;
    let rx_acc = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(rx_acc.value()["params"]["stage"], "api_accepted");

    gate_before_recv.store(false, Ordering::SeqCst);
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_millis(120), attachment.recv())
            .await
            .is_err(),
        "old pre-receipt TurnEnd must not settle the next accepted prompt after cap churn"
    );

    // 3. A genuine post-receipt TurnEnd settles the prompt cleanly.
    publisher.publish_agent_update(&tgt.session_id, 5_000, AgentUpdateKind::TurnEnd, json!({}));
    let done = tokio::time::timeout(Duration::from_secs(2), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(done.value()["result"]["stopReason"], "end_turn");
}

//! Contract wrapper witnesses using in-process transport doubles, not native execution.
use async_trait::async_trait;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::acp_ports::*;
use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::task::{Context, Poll, Wake, Waker};

fn block_on<F: Future>(future: F) -> F::Output {
    struct ThreadWake(std::thread::Thread);
    impl Wake for ThreadWake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = Box::pin(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::park(),
        }
    }
}
fn message(wire: &str) -> AcpMessage {
    AcpMessage::parse(1, wire).unwrap()
}
fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "a_public".into(),
        runtime_id: "r_public".into(),
        session_id: "s_public".into(),
        conversation_id: Some("acp_public".into()),
    }
}
fn profile() -> AcpCapabilityProfile {
    AcpCapabilityProfile {
        protocol_version: 1,
        backend: AcpSessionBackend::StructuredBridge,
        send_methods: ["session/prompt".to_owned(), "session/cancel".to_owned()]
            .into_iter()
            .collect(),
        limitations: vec!["synthetic transport only".into()],
        live_buffer_capacity: NonZeroUsize::new(4).unwrap(),
    }
}
#[derive(Default)]
struct Driver {
    sent: Mutex<Vec<String>>,
    revoked: AtomicBool,
    revocations: AtomicUsize,
    joins: AtomicUsize,
    waiter: Mutex<Option<Waker>>,
}
#[async_trait]
impl AcpMessageSender for Driver {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.sent.lock().unwrap().push(message.raw_json().into());
        Ok(())
    }
    fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
        self.revocations.fetch_add(1, Ordering::SeqCst);
        if let Some(waker) = self.waiter.lock().unwrap().take() {
            waker.wake();
        }
    }
    async fn close(&self) -> AcpPortResult<()> {
        assert!(self.revoked.load(Ordering::SeqCst));
        self.joins.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Receiver(VecDeque<AcpDriverMessage>);
#[async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        Ok(self.0.pop_front())
    }
}
#[test]
fn attachment_preserves_mixed_content_and_exact_native_result_on_separate_live_receive() {
    let wire = r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/prompt","params":{"sessionId":"acp_public","prompt":[{"type":"text","text":"Inspect this"},{"type":"image","data":"iVBORw0KGgo=","mimeType":"image/png"}]}}"#;
    let result = r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"stopReason":"cancelled","_meta":{"opaque":[null,0.123456789012345678901234567890]}}}"#;
    let driver = Arc::new(Driver::default());
    let mut attachment = AcpAttachment::new(
        target(),
        profile(),
        driver.clone(),
        Box::new(Receiver(
            [AcpDriverMessage::Message(message(result))]
                .into_iter()
                .collect(),
        )),
    )
    .unwrap();
    block_on(attachment.sender().send(message(wire))).expect("request admission");
    assert_eq!(driver.sent.lock().unwrap().as_slice(), [wire]);
    let received = block_on(attachment.recv()).unwrap().unwrap();
    assert_eq!(received.message().raw_json(), result);
    assert!(received.request_ticket().is_none());
}
fn attachment(driver: Arc<Driver>, messages: Vec<AcpDriverMessage>) -> AcpAttachment {
    AcpAttachment::new(
        target(),
        profile(),
        driver,
        Box::new(Receiver(messages.into())),
    )
    .unwrap()
}
const PROMPT: &str = r#"{"jsonrpc":"2.0","id":"p","method":"session/prompt","params":{"sessionId":"acp_public","prompt":[]}}"#;
const PERMISSION: &str = r#"{"jsonrpc":"2.0","id":null,"method":"session/request_permission","params":{"sessionId":"acp_public","toolCall":{"toolCallId":"t"},"options":[]}}"#;
const ANSWER: &str = r#"{"jsonrpc":"2.0","id":null,"result":{"outcome":{"outcome":"cancelled"},"_meta":{"fixture":"exact"}}}"#;

#[test]
fn acquired_revoked_attachment_exposes_scope_state_without_claiming_cleanup_join() {
    let driver = Arc::new(Driver::default());
    let attached = attachment(driver.clone(), vec![]);
    assert!(!attached.is_revoked());
    attached.sender().revoke();
    assert!(attached.is_revoked());
    assert_eq!(driver.joins.load(Ordering::SeqCst), 0);
    block_on(attached.close()).unwrap();
    assert_eq!(driver.joins.load(Ordering::SeqCst), 1);
}
#[derive(Default)]
struct Responder {
    answers: Mutex<Vec<String>>,
}
#[async_trait]
impl AcpRequestResponder for Responder {
    async fn answer(&self, response: AcpMessage) -> AcpPortResult<()> {
        self.answers
            .lock()
            .unwrap()
            .push(response.raw_json().into());
        Ok(())
    }
}
fn incoming(responder: Arc<Responder>) -> AcpDriverMessage {
    AcpDriverMessage::Request {
        message: message(PERMISSION),
        responder,
    }
}
#[test]
fn notification_send_has_no_synthetic_reply_and_unsolicited_response_send_is_rejected() {
    let driver = Arc::new(Driver::default());
    let mut attached = attachment(driver.clone(), vec![]);
    let cancel =
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"acp_public"}}"#;
    block_on(attached.sender().send(message(cancel))).unwrap();
    assert!(matches!(
        block_on(attached.sender().send(message(ANSWER))),
        Err(AcpPortError::InvalidMessageKind)
    ));
    assert!(block_on(attached.recv()).unwrap().is_none());
    assert!(matches!(
        block_on(attached.sender().send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
    assert_eq!(driver.sent.lock().unwrap().as_slice(), [cancel]);
}
#[test]
fn tickets_are_scope_bound_one_shot_and_validate_before_consumption() {
    let driver = Arc::new(Driver::default());
    let responder = Arc::new(Responder::default());
    let fresh_responder = Arc::new(Responder::default());
    let mut first = attachment(
        driver.clone(),
        vec![
            incoming(responder.clone()),
            incoming(fresh_responder.clone()),
        ],
    );
    let received = block_on(first.recv()).unwrap().unwrap();
    let ticket = received.request_ticket().unwrap().clone();
    let second = attachment(Arc::new(Driver::default()), vec![]);
    assert!(matches!(
        block_on(second.sender().answer(ticket.clone(), message(ANSWER))),
        Err(AcpPortError::ForeignRequest)
    ));
    let bad = message(r#"{"jsonrpc":"2.0","id":null,"result":{"notPermission":true}}"#);
    assert!(block_on(first.sender().answer(ticket.clone(), bad)).is_err());
    let bad_id =
        message(r#"{"jsonrpc":"2.0","id":"null","result":{"outcome":{"outcome":"cancelled"}}}"#);
    assert!(block_on(first.sender().answer(ticket.clone(), bad_id)).is_err());
    assert!(responder.answers.lock().unwrap().is_empty());
    block_on(first.sender().answer(ticket.clone(), message(ANSWER))).unwrap();
    assert!(matches!(
        block_on(first.sender().answer(ticket.clone(), message(ANSWER))),
        Err(AcpPortError::RequestAlreadyAnswered)
    ));
    // A later request with the same wire ID has its own exact instance ticket.
    let fresh = block_on(first.recv()).unwrap().unwrap();
    assert!(matches!(
        block_on(first.sender().answer(ticket, message(ANSWER))),
        Err(AcpPortError::RequestAlreadyAnswered)
    ));
    assert!(fresh_responder.answers.lock().unwrap().is_empty());
    block_on(
        first
            .sender()
            .answer(fresh.request_ticket().unwrap().clone(), message(ANSWER)),
    )
    .unwrap();
    assert_eq!(responder.answers.lock().unwrap().as_slice(), [ANSWER]);
    assert_eq!(fresh_responder.answers.lock().unwrap().as_slice(), [ANSWER]);
}
#[test]
fn drop_revokes_cloned_senders_and_request_tickets_without_joining_or_native_cancellation() {
    let driver = Arc::new(Driver::default());
    let responder = Arc::new(Responder::default());
    let mut attached = attachment(driver.clone(), vec![incoming(responder.clone())]);
    let sender = attached.sender();
    let ticket = block_on(attached.recv())
        .unwrap()
        .unwrap()
        .request_ticket()
        .unwrap()
        .clone();
    drop(attached);
    assert!(matches!(
        block_on(sender.send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
    assert!(matches!(
        block_on(sender.answer(ticket, message(ANSWER))),
        Err(AcpPortError::Closed)
    ));
    assert_eq!(driver.revocations.load(Ordering::SeqCst), 1);
    assert_eq!(driver.joins.load(Ordering::SeqCst), 0);
    assert!(driver.sent.lock().unwrap().is_empty());
    assert!(responder.answers.lock().unwrap().is_empty());
}
#[test]
fn explicit_close_revokes_once_and_awaits_driver_join() {
    let driver = Arc::new(Driver::default());
    let attached = attachment(driver.clone(), vec![]);
    let sender = attached.sender();
    block_on(attached.close()).unwrap();
    sender.revoke();
    assert_eq!(driver.revocations.load(Ordering::SeqCst), 1);
    assert_eq!(driver.joins.load(Ordering::SeqCst), 1);
    assert!(matches!(
        block_on(sender.send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
}
#[test]
fn unsupported_default_and_objects_are_send_sync_without_changing_legacy_text_port() {
    struct Unsupported;
    #[async_trait]
    impl AcpSessionPort for Unsupported {}
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AcpAttachment>();
    assert_send_sync::<AcpSender>();
    assert_send_sync::<AcpRequestTicket>();
    let port: Box<dyn AcpSessionPort> = Box::new(Unsupported);
    let caller = nexus_contracts::Caller {
        agent_id: None,
        session: "caller".into(),
        name: "caller".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Agent,
        locality: nexus_contracts::enums::Locality::Local,
        access: None,
        principal_id: None,
    };
    assert!(matches!(
        block_on(port.attach_acp(&caller, &target())),
        Err(AcpPortError::Unsupported)
    ));
}

#[test]
fn local_rpc_details_survive_without_diagnostics_echo_and_native_errors_stay_envelopes() {
    let validation =
        AcpPortError::InvalidResponse(nexus_contracts::acp::AcpValidationError::InvalidSchema {
            definition: "private diagnostic".into(),
        });
    assert!(!validation.to_string().contains("private"));
    assert!(!format!("{validation:?}").contains("private"));
    let rpc = nexus_contracts::RpcError {
        code: -32602,
        message: "private diagnostic".into(),
        data: Some(
            serde_json::json!({"provider":{"reason":"private detail","opaque":[null,false]}}),
        ),
    };
    let local = AcpPortError::from(rpc.clone());
    assert!(!format!("{local:?}").contains("private"));
    assert!(!local.to_string().contains("private"));
    match local {
        AcpPortError::Rpc(retained) => assert_eq!(retained, rpc),
        _ => panic!("structured error collapsed"),
    }
    let wire = r#"{"jsonrpc":"2.0","id":"p","error":{"code":-32602,"message":"native rejection","data":{"reason":"opaque","nested":[null,false]}}}"#;
    let update = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp_public","update":{"sessionUpdate":"tool_call_update","toolCallId":"t","status":"failed","rawOutput":null}}}"#;
    let driver = Arc::new(Driver::default());
    let mut attached = attachment(
        driver,
        vec![
            AcpDriverMessage::Message(message(update)),
            AcpDriverMessage::Message(message(wire)),
        ],
    );
    for raw in [update, wire] {
        let received = block_on(attached.recv()).unwrap().unwrap();
        assert_eq!(received.message().raw_json(), raw);
        assert!(received.request_ticket().is_none());
    }
}
#[test]
fn profiles_and_targets_are_exact_but_never_infer_executable_support_from_schema_parsing() {
    let driver = Arc::new(Driver::default());
    let attached = attachment(driver.clone(), vec![]);
    assert_eq!(attached.target(), &target());
    assert_eq!(attached.profile(), &profile());
    let unknown =
        message(r#"{"jsonrpc":"2.0","id":"u","method":"_future","params":{"opaque":true}}"#);
    assert!(matches!(
        block_on(attached.sender().send(unknown)),
        Err(AcpPortError::UnsupportedMethod)
    ));
    assert!(driver.sent.lock().unwrap().is_empty());
    let mut foreign = profile();
    foreign.protocol_version = 2;
    assert!(matches!(
        AcpAttachment::new(
            target(),
            foreign,
            driver.clone(),
            Box::new(Receiver(VecDeque::new()))
        ),
        Err(AcpPortError::InvalidProfile)
    ));
    let mut unavailable = profile();
    unavailable.backend = AcpSessionBackend::Unsupported;
    assert!(matches!(
        AcpAttachment::new(
            target(),
            unavailable,
            driver.clone(),
            Box::new(Receiver(VecDeque::new()))
        ),
        Err(AcpPortError::Unsupported)
    ));
    let mut invalid = target();
    invalid.conversation_id = Some("".into());
    assert!(matches!(
        AcpAttachment::new(
            invalid,
            profile(),
            driver.clone(),
            Box::new(Receiver(VecDeque::new()))
        ),
        Err(AcpPortError::InvalidTarget)
    ));
}
#[test]
fn uncertain_answer_outcome_cannot_rearm_a_consumed_request_instance() {
    struct FailingResponder(AtomicUsize);
    #[async_trait]
    impl AcpRequestResponder for FailingResponder {
        async fn answer(&self, _response: AcpMessage) -> AcpPortResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(nexus_contracts::RpcError {
                code: -32603,
                message: "uncertain".into(),
                data: Some(serde_json::json!({"uncertain":true})),
            }
            .into())
        }
    }
    let responder = Arc::new(FailingResponder(AtomicUsize::new(0)));
    let mut attached = attachment(
        Arc::new(Driver::default()),
        vec![AcpDriverMessage::Request {
            message: message(PERMISSION),
            responder: responder.clone(),
        }],
    );
    let ticket = block_on(attached.recv())
        .unwrap()
        .unwrap()
        .request_ticket()
        .unwrap()
        .clone();
    assert!(matches!(
        block_on(attached.sender().answer(ticket.clone(), message(ANSWER))),
        Err(AcpPortError::Rpc(_))
    ));
    assert!(matches!(
        block_on(attached.sender().answer(ticket, message(ANSWER))),
        Err(AcpPortError::RequestAlreadyAnswered)
    ));
    assert_eq!(responder.0.load(Ordering::SeqCst), 1);
}
#[test]
fn concurrent_clones_cannot_answer_one_instance_twice() {
    let responder = Arc::new(Responder::default());
    let mut attached = attachment(
        Arc::new(Driver::default()),
        vec![incoming(responder.clone())],
    );
    let ticket = block_on(attached.recv())
        .unwrap()
        .unwrap()
        .request_ticket()
        .unwrap()
        .clone();
    let mut workers = Vec::new();
    for _ in 0..2 {
        let sender = attached.sender();
        let ticket = ticket.clone();
        workers.push(std::thread::spawn(move || {
            block_on(sender.answer(ticket, message(ANSWER)))
        }));
    }
    let results: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(AcpPortError::RequestAlreadyAnswered)))
            .count(),
        1
    );
    assert_eq!(responder.answers.lock().unwrap().len(), 1);
}
#[test]
fn dropping_an_unpolled_close_future_still_revokes_but_does_not_claim_join() {
    let driver = Arc::new(Driver::default());
    let attached = attachment(driver.clone(), vec![]);
    let sender = attached.sender();
    drop(attached.close());
    assert!(matches!(
        block_on(sender.send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
    assert_eq!(driver.revocations.load(Ordering::SeqCst), 1);
    assert_eq!(driver.joins.load(Ordering::SeqCst), 0);
}
#[test]
fn revoke_wakes_pending_receive_and_overflow_or_invalid_driver_direction_fail_closed() {
    struct WaitingReceiver(Arc<Driver>);
    #[async_trait]
    impl AcpMessageReceiver for WaitingReceiver {
        async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
            std::future::poll_fn(|cx| {
                let mut waiter = self.0.waiter.lock().unwrap();
                if self.0.revoked.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(None))
                } else {
                    *waiter = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await
        }
    }
    struct CountWake(AtomicUsize);
    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let driver = Arc::new(Driver::default());
    let mut attached = AcpAttachment::new(
        target(),
        profile(),
        driver.clone(),
        Box::new(WaitingReceiver(driver.clone())),
    )
    .unwrap();
    let sender = attached.sender();
    let wake = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(attached.recv());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    sender.revoke();
    assert_eq!(wake.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        pending.as_mut().poll(&mut cx),
        Poll::Ready(Ok(None))
    ));
    drop(pending);
    struct GappedReceiver;
    #[async_trait]
    impl AcpMessageReceiver for GappedReceiver {
        async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
            Err(AcpPortError::StreamGap)
        }
    }
    let mut attached = AcpAttachment::new(
        target(),
        profile(),
        Arc::new(Driver::default()),
        Box::new(GappedReceiver),
    )
    .unwrap();
    assert!(matches!(
        block_on(attached.recv()),
        Err(AcpPortError::StreamGap)
    ));
    assert!(matches!(
        block_on(attached.sender().send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
    for invalid in [
        AcpDriverMessage::Message(message(PERMISSION)),
        AcpDriverMessage::Request {
            message: message(ANSWER),
            responder: Arc::new(Responder::default()),
        },
    ] {
        let mut attached = attachment(Arc::new(Driver::default()), vec![invalid]);
        assert!(matches!(
            block_on(attached.recv()),
            Err(AcpPortError::InvalidMessageKind)
        ));
        assert!(matches!(
            block_on(attached.sender().send(message(PROMPT))),
            Err(AcpPortError::Closed)
        ));
    }
}

#[test]
fn cancellation_after_answer_driver_begins_does_not_rearm_ticket() {
    struct PendingResponder(AtomicUsize);
    #[async_trait]
    impl AcpRequestResponder for PendingResponder {
        async fn answer(&self, _response: AcpMessage) -> AcpPortResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::future::pending().await
        }
    }
    let responder = Arc::new(PendingResponder(AtomicUsize::new(0)));
    let mut attached = attachment(
        Arc::new(Driver::default()),
        vec![AcpDriverMessage::Request {
            message: message(PERMISSION),
            responder: responder.clone(),
        }],
    );
    let ticket = block_on(attached.recv())
        .unwrap()
        .unwrap()
        .request_ticket()
        .unwrap()
        .clone();
    let sender = attached.sender();
    let mut answer = Box::pin(sender.answer(ticket.clone(), message(ANSWER)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(answer.as_mut().poll(&mut cx).is_pending());
    assert_eq!(responder.0.load(Ordering::SeqCst), 1);
    drop(answer);
    assert!(matches!(
        block_on(sender.answer(ticket, message(ANSWER))),
        Err(AcpPortError::RequestAlreadyAnswered)
    ));
    assert_eq!(responder.0.load(Ordering::SeqCst), 1);
}
#[test]
fn exact_numeric_and_string_request_ids_remain_correlated_on_instance_answers() {
    for id in ["9007199254740993", "\"provider-r1\""] {
        let responder = Arc::new(Responder::default());
        let wire = PERMISSION.replace("\"id\":null", &format!("\"id\":{id}"));
        let answer = ANSWER.replace("\"id\":null", &format!("\"id\":{id}"));
        let mut attached = attachment(
            Arc::new(Driver::default()),
            vec![AcpDriverMessage::Request {
                message: message(&wire),
                responder: responder.clone(),
            }],
        );
        let received = block_on(attached.recv()).unwrap().unwrap();
        assert_eq!(received.message().raw_json(), wire);
        let ticket = received.request_ticket().unwrap().clone();
        let mismatch = ANSWER.replace("\"id\":null", "\"id\":9007199254740992");
        assert!(block_on(attached.sender().answer(ticket.clone(), message(&mismatch))).is_err());
        assert!(responder.answers.lock().unwrap().is_empty());
        block_on(attached.sender().answer(ticket, message(&answer))).unwrap();
        assert_eq!(responder.answers.lock().unwrap().as_slice(), [answer]);
    }
}
#[test]
fn legacy_text_turn_trait_still_implements_without_any_raw_attachment_requirement() {
    use nexus_contracts::{
        AgentTurnExecutionPort, NexusBatch, PortResult, RemoveRequest, RemoveResponse, SessionId,
        SpawnRequest, SpawnResponse,
    };
    struct Legacy;
    #[async_trait]
    impl AgentTurnExecutionPort for Legacy {
        async fn inject_turn(&self, _target: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
            panic!("not invoked")
        }
        async fn launch(&self, _request: SpawnRequest) -> PortResult<SpawnResponse> {
            panic!("not invoked")
        }
        async fn remove(&self, _request: RemoveRequest) -> PortResult<RemoveResponse> {
            panic!("not invoked")
        }
    }
    let legacy: &dyn AgentTurnExecutionPort = &Legacy;
    // Exercise the unchanged real default, not a double's text implementation.
    block_on(legacy.prompt(&"public".into(), "legacy text".into())).unwrap();
    let config = block_on(legacy.acp_state(&"public".into())).unwrap();
    assert_eq!(config["backend"], "unsupported");
    assert!(config["methods"].as_array().unwrap().is_empty());
}

#[test]
fn close_revokes_immediately_but_remains_pending_until_owned_driver_join_completes() {
    struct PendingJoin {
        revoked: AtomicBool,
        release_join: AtomicBool,
        joined: AtomicBool,
        waiter: Mutex<Option<Waker>>,
    }
    #[async_trait]
    impl AcpMessageSender for PendingJoin {
        async fn send(&self, _message: AcpMessage) -> AcpPortResult<()> {
            Ok(())
        }
        fn revoke(&self) {
            self.revoked.store(true, Ordering::SeqCst);
        }
        async fn close(&self) -> AcpPortResult<()> {
            assert!(self.revoked.load(Ordering::SeqCst));
            std::future::poll_fn(|cx| {
                let mut waiter = self.waiter.lock().unwrap();
                if self.release_join.load(Ordering::SeqCst) {
                    self.joined.store(true, Ordering::SeqCst);
                    Poll::Ready(Ok(()))
                } else {
                    *waiter = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await
        }
    }
    let driver = Arc::new(PendingJoin {
        revoked: AtomicBool::new(false),
        release_join: AtomicBool::new(false),
        joined: AtomicBool::new(false),
        waiter: Mutex::new(None),
    });
    let attached = AcpAttachment::new(
        target(),
        profile(),
        driver.clone(),
        Box::new(Receiver(VecDeque::new())),
    )
    .unwrap();
    let sender = attached.sender();
    let mut close = Box::pin(attached.close());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(close.as_mut().poll(&mut cx).is_pending());
    assert!(driver.revoked.load(Ordering::SeqCst));
    assert!(!driver.joined.load(Ordering::SeqCst));
    assert!(matches!(
        block_on(sender.send(message(PROMPT))),
        Err(AcpPortError::Closed)
    ));
    driver.release_join.store(true, Ordering::SeqCst);
    driver.waiter.lock().unwrap().take().unwrap().wake();
    assert!(matches!(close.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
    assert!(driver.joined.load(Ordering::SeqCst));
}

const CREATED: &str = r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"sessionId":"context-public","_meta":{"n":1e30}}}"#;

#[test]
fn context_descriptor_binds_the_exact_public_success_response_and_never_prints_identifiers() {
    let descriptor =
        AcpContextDescriptor::new(&message(CREATED), "native-root", "connection-1", "backend")
            .unwrap();
    assert_eq!(descriptor.public_session_id(), "context-public");
    assert_eq!(descriptor.response_id(), "9007199254740993");
    assert_eq!(descriptor.native_context_id(), "native-root");
    assert_eq!(descriptor.native_connection(), "connection-1");
    assert_eq!(descriptor.backend_id(), "backend");
    assert_eq!(descriptor.provenance(), "native-session-new");
    let printed = format!("{descriptor:?}");
    for identifier in [
        "native-root",
        "connection-1",
        "context-public",
        "9007199254740993",
    ] {
        assert!(!printed.contains(identifier), "{printed}");
    }
    for (id, token) in [
        ("1e0", "1e0"),
        ("-0", "-0"),
        ("\"s\"", "\"s\""),
        ("null", "null"),
    ] {
        let wire = format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"sessionId":"context-x"}}}}"#);
        assert_eq!(
            AcpContextDescriptor::new(&message(&wire), "r", "c", "b")
                .unwrap()
                .response_id(),
            token,
            "raw id lexeme, never a numeric round-trip"
        );
    }
    for (wire, root, connection, backend) in [
        (
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"refused"}}"#,
            "r",
            "c",
            "b",
        ),
        (r#"{"jsonrpc":"2.0","id":1,"result":{}}"#, "r", "c", "b"),
        (
            r#"{"jsonrpc":"2.0","id":1,"result":{"sessionId":7}}"#,
            "r",
            "c",
            "b",
        ),
        (
            r#"{"jsonrpc":"2.0","method":"_fixture/created","params":{"sessionId":"context-x"}}"#,
            "r",
            "c",
            "b",
        ),
        (CREATED, "", "c", "b"),
        (CREATED, "r", "c\n", "b"),
        (CREATED, "r", "c", " "),
    ] {
        assert!(
            AcpContextDescriptor::new(&message(wire), root, connection, backend).is_none(),
            "{wire} {root:?} {connection:?} {backend:?}"
        );
    }
}

/// The ordinary double plus driver support for the server-only descriptor seam.
#[derive(Default)]
struct Seam(Driver);
#[async_trait]
impl AcpMessageSender for Seam {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.0.send(message).await
    }
    fn revoke(&self) {
        self.0.revoke()
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.0.close().await
    }
    fn accept_context_descriptors(&self) -> Option<AcpContextSeam> {
        AcpContextSeam::new("connection-1", "backend")
    }
}
fn seam(messages: Vec<AcpDriverMessage>) -> AcpAttachment {
    AcpAttachment::new(
        target(),
        profile(),
        Arc::new(Seam::default()),
        Box::new(Receiver(messages.into())),
    )
    .unwrap()
}

#[test]
fn context_descriptors_surface_only_on_recv_event_after_an_accepted_opt_in() {
    let descriptor =
        AcpContextDescriptor::new(&message(CREATED), "native-root", "connection-1", "backend")
            .unwrap();
    let produced = || AcpDriverMessage::ContextDescriptor(descriptor.clone());
    let unsupported = attachment(Arc::new(Driver::default()), vec![produced()]);
    assert_eq!(unsupported.accept_context_descriptors(), None);
    for mut refused in [unsupported, seam(vec![produced()])] {
        assert!(matches!(
            block_on(refused.recv_event()),
            Err(AcpPortError::InvalidMessageKind)
        ));
        assert!(
            refused.is_revoked(),
            "an unaccepted descriptor fails closed"
        );
    }
    let mut accepted = seam(vec![
        produced(),
        AcpDriverMessage::Message(message(CREATED)),
        produced(),
    ]);
    let certified = accepted.accept_context_descriptors().unwrap();
    assert_eq!(
        (certified.native_connection(), certified.backend_id()),
        ("connection-1", "backend"),
        "the accepted seam carries the captured connection and backend together"
    );
    assert!(!format!("{certified:?}").contains("connection-1"));
    for (connection, backend) in [
        ("", "backend"),
        ("connection-1", ""),
        ("connection-1", "b\n"),
    ] {
        assert_eq!(AcpContextSeam::new(connection, backend), None);
    }
    match block_on(accepted.recv_event()).unwrap().unwrap() {
        AcpInboundEvent::ContextDescriptor(received) => assert_eq!(received, descriptor),
        AcpInboundEvent::Message(other) => panic!("{other:?}"),
    }
    match block_on(accepted.recv_event()).unwrap().unwrap() {
        AcpInboundEvent::Message(received) => {
            assert_eq!(received.message().raw_json(), CREATED);
            assert!(received.request_ticket().is_none());
        }
        AcpInboundEvent::ContextDescriptor(_) => panic!("public response expected"),
    }
    assert!(
        matches!(
            block_on(accepted.recv()),
            Err(AcpPortError::InvalidMessageKind)
        ),
        "plain recv never yields a server-only descriptor"
    );
    assert!(accepted.is_revoked());
    let revoked = seam(vec![]);
    revoked.revoke();
    assert_eq!(revoked.accept_context_descriptors(), None);
}

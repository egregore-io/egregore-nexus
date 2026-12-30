use super::*;
use nexus_contracts::{
    DispatchPort, Kind, Message, MessageId, ProjectId, Provenance, Scope, WsEvent,
};
use nexus_dispatch::{AgentRegistry, Bell, DispatchService, EventLoop, LoopDeps, ServiceDeps};
use nexus_store::{repos::Messages, Store};
use std::sync::atomic::{AtomicBool, AtomicU64};
use tokio::sync::oneshot;

#[derive(Default)]
struct QueueEvents(Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for QueueEvents {
    async fn emit(&self, event: WsEvent) {
        self.0.lock().unwrap().push(event);
    }
}

struct WriterGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    returned: oneshot::Sender<()>,
}

struct HeldWriter {
    entered: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    returned: oneshot::Receiver<()>,
}

struct NativeQueueInput {
    completion: Arc<ClaudeTurnCompletion>,
    offset: AtomicU64,
    submitted: Mutex<Vec<ClaudeHookRecord>>,
    interrupts: AtomicUsize,
    hold_receipt: AtomicBool,
    reject: AtomicBool,
    writer_gate: Mutex<Option<WriterGate>>,
}

#[async_trait]
impl HarnessInput for NativeQueueInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        if self.reject.load(Ordering::SeqCst) {
            return Err("fixture rejected input before acceptance".into());
        }
        let offset = self.offset.fetch_add(1, Ordering::SeqCst) + 1;
        let submit = parse_hook_record(
            &serde_json::json!({
                "event":"UserPromptSubmit", "session_id":"native", "prompt_id":format!("p{offset}"),
                "prompt":format!("{text}\n")
            }),
            offset,
        );
        self.submitted.lock().unwrap().push(submit.clone());
        if self.hold_receipt.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.completion
            .observe_hooks(&[submit.clone()], Some(offset), true);
        assert!(self.completion.accept_native_user_input(&submit).await);
        assert!(!self.completion.accept_native_user_input(&submit).await);
        self.completion
            .accept_transcript_inputs(&[
                nexus_harness_claude::native::transcript::TranscriptUserInput {
                    session_id: None,
                    text: format!("{text}\n"),
                    at_ms: None,
                    end_offset: offset,
                },
            ])
            .await;
        let gate = self.writer_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            // The real ClaudeNativeHarness still owns its input mutex until this
            // inner write returns, even though the native receipt already arrived.
            gate.entered.send(()).unwrap();
            gate.release.await.unwrap();
            gate.returned.send(()).unwrap();
        }
        Ok(())
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        // Native Ctrl-C does not manufacture the missing normal Stop hook.
        Ok(())
    }
}

struct Fixture {
    store: Arc<Store>,
    completion: Arc<ClaudeTurnCompletion>,
    input: Arc<NativeQueueInput>,
    events: Arc<QueueEvents>,
    service: DispatchService,
    session: SessionId,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Fixture {
    async fn new(already_active: bool) -> Self {
        Self::with_timeout(already_active, Duration::from_secs(60)).await
    }

    async fn with_timeout(already_active: bool, completion_timeout: Duration) -> Self {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        if already_active {
            completion.observe_hooks(
                &[native_hook("UserPromptSubmit", "existing work", 1)],
                Some(1),
                true,
            );
        }
        let input = Arc::new(NativeQueueInput {
            completion: completion.clone(),
            offset: AtomicU64::new(1),
            submitted: Mutex::new(Vec::new()),
            interrupts: AtomicUsize::new(0),
            hold_receipt: AtomicBool::new(false),
            reject: AtomicBool::new(false),
            writer_gate: Mutex::new(None),
        });
        let transport = Arc::new(PtyTransport::default());
        let session = SessionId("s_native_queue".into());
        transport.bind(
            session.clone(),
            Arc::new(ClaudeNativeHarness {
                input: input.clone(),
                completion: completion.clone(),
            }),
        );
        let events = Arc::new(QueueEvents::default());
        let bell = Bell::new();
        let registry = AgentRegistry::new();
        let service = DispatchService::new(ServiceDeps {
            store: store.clone(),
            bell: bell.clone(),
            registry: registry.clone(),
            project: "queue-test".into(),
            drain_limit: 100,
            preview_chars: 100,
        });
        let task = EventLoop::spawn(
            session.clone(),
            LoopDeps {
                store: store.clone(),
                bell,
                registry,
                turn_exec: transport,
                events: events.clone(),
                project: "queue-test".into(),
                drain_limit: 100,
                preview_chars: 100,
                completion_timeout,
                provider_limit_default_cooldown: Duration::from_secs(60),
            },
        );
        Self {
            store,
            completion,
            input,
            events,
            service,
            session,
            task,
        }
    }

    async fn enqueue(&self, id: &str) {
        Messages::new(&self.store)
            .insert(&Message {
                id: MessageId(id.into()),
                project: ProjectId("queue-test".into()),
                from: "sender".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "same intentional message".into(),
                summary: None,
                provenance: Provenance {
                    from: "sender".into(),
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
            })
            .await
            .unwrap();
        self.service
            .enqueue(&self.session, &MessageId(id.into()))
            .await
            .unwrap();
    }

    async fn state(&self, id: &str) -> String {
        let mut rows = self
            .store
            .conn
            .query("SELECT state FROM in_flight WHERE message_id=?1", [id])
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    }

    async fn attempts(&self, id: &str) -> i64 {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT attempt_count FROM in_flight WHERE message_id=?1",
                [id],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    }

    fn hold_next_writer(&self) -> HeldWriter {
        let (entered_tx, entered) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let (returned_tx, returned) = oneshot::channel();
        assert!(self
            .input
            .writer_gate
            .lock()
            .unwrap()
            .replace(WriterGate {
                entered: entered_tx,
                release: release_rx,
                returned: returned_tx,
            })
            .is_none());
        HeldWriter {
            entered,
            release,
            returned,
        }
    }

    async fn wait_claimed_once(&self, id: &str) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                // Query only this fixture's in-memory Store, independently of dispatch.
                let mut rows = self
                    .store
                    .conn
                    .query(
                        "SELECT state, attempt_count FROM in_flight WHERE message_id=?1",
                        [id],
                    )
                    .await
                    .unwrap();
                let row = rows.next().await.unwrap().unwrap();
                let state: String = row.get(0).unwrap();
                let attempts: i64 = row.get(1).unwrap();
                assert!(attempts <= 1, "a queued message must not be replayed");
                if (state.as_str(), attempts) == ("injecting", 1) {
                    return;
                }
                drop(rows);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("mid-turn queue handler must claim followup as injecting/attempt1 before release");
    }

    async fn abort_loop(&mut self) {
        self.task.abort();
        let error = tokio::time::timeout(Duration::from_secs(2), &mut self.task)
            .await
            .expect("test teardown must not hang")
            .expect_err("event loop must stop through explicit test cancellation");
        assert!(error.is_cancelled());
    }

    async fn wait_state(&self, id: &str, state: &str) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.state(id).await != state {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native queue delivery must settle without waiting for Stop");
    }

    async fn wait_submissions(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.input.submitted.lock().unwrap().len() < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("pending mail must reach native input during the original turn");
    }

    fn echoes(&self) -> usize {
        self.events
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    WsEvent::AgentUpdate {
                        kind: nexus_contracts::AgentUpdateKind::UserInput,
                        ..
                    }
                )
            })
            .count()
    }

    fn stop(&self, prompt_id: String) {
        let offset = self.input.offset.fetch_add(1, Ordering::SeqCst) + 1;
        let mut stop = native_hook("Stop", "", offset);
        stop.prompt_id = Some(prompt_id);
        self.completion.observe_hooks(&[stop], Some(offset), true);
    }
}

#[tokio::test]
async fn already_active_native_turn_queues_bus_input_without_ctrl_c() {
    let f = Fixture::new(true).await;
    for (index, id) in ["m_one", "m_two"].iter().enumerate() {
        f.enqueue(id).await;
        f.wait_state(id, "delivered").await;
        assert_eq!(
            f.input.interrupts.load(Ordering::SeqCst),
            0,
            "bus delivery must not send Ctrl-C"
        );
        assert_eq!(f.echoes(), index + 1);
        assert!(
            f.completion.has_open_turn(),
            "receipt is not a terminal fact"
        );
    }
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn bus_owned_turn_accepts_more_mail_without_interrupt_or_completing_original() {
    let f = Fixture::new(false).await;
    f.enqueue("m_original").await;
    f.wait_submissions(1).await;
    f.enqueue("m_followup").await;
    f.wait_state("m_followup", "delivered").await;
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    // T-539 round 3 (P0-3): an idle Claude's bus input is delivered at its own receipt, not at
    // the Stop of the turn it starts.
    assert_eq!(f.state("m_original").await, "delivered");
    assert_eq!(f.echoes(), 2);
    assert!(f.completion.has_open_turn());
    let first = f.input.submitted.lock().unwrap()[0]
        .prompt_id
        .clone()
        .unwrap();
    f.stop(first);
    assert_eq!(f.state("m_original").await, "delivered");
    assert!(
        f.completion.has_open_turn(),
        "original Stop must not finish the queued turn"
    );
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn held_bus_owned_writer_resumes_without_followup_and_settles_on_own_stop() {
    let mut f = Fixture::new(false).await;
    let held = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), held.entered)
        .await
        .expect("original inner writer must enter while the real input mutex is held")
        .unwrap();
    assert_eq!(
        f.echoes(),
        1,
        "native receipt must emit exactly one accepted echo"
    );
    assert_eq!(f.state("m_original").await, "injecting");
    assert!(f.completion.has_open_turn());
    held.release.send(()).unwrap();
    let returned = tokio::time::timeout(Duration::from_secs(2), held.returned).await;
    if returned.is_err() {
        f.abort_loop().await;
    }
    returned
        .expect("released original writer must return when no second mail is queued")
        .unwrap();
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    // Delivered at its receipt once the write returns (round 3, P0-3), before its Stop.
    f.wait_state("m_original", "delivered").await;
    assert!(f.completion.has_open_turn());
    let original = f.input.submitted.lock().unwrap()[0]
        .prompt_id
        .clone()
        .unwrap();
    f.stop(original);
    assert!(!f.completion.has_open_turn());
    assert_eq!(f.echoes(), 1);
    assert_eq!(f.input.submitted.lock().unwrap().len(), 1);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    f.abort_loop().await;
}

#[tokio::test]
async fn mid_turn_native_queue_keeps_polling_original_writer_holding_input_lock() {
    let mut f = Fixture::new(false).await;
    let held = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), held.entered)
        .await
        .expect("original inner writer must enter while the real input mutex is held")
        .unwrap();
    f.enqueue("m_followup").await;
    // Round 3 (P0-3): the original is written through the queue path, which holds the lane
    // through its receipt; the followup is not attempted until that write returns.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(f.attempts("m_followup").await, 0);
    assert_eq!(f.state("m_original").await, "injecting");
    assert_eq!(f.input.submitted.lock().unwrap().len(), 1);
    assert_eq!(f.echoes(), 1);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);

    held.release.send(()).unwrap();
    let returned = tokio::time::timeout(Duration::from_secs(2), held.returned).await;
    if returned.is_err() {
        f.abort_loop().await;
    }
    returned
        .expect("released original writer must return")
        .unwrap();
    f.wait_state("m_original", "delivered").await;
    f.wait_state("m_followup", "delivered").await;
    assert_eq!(f.attempts("m_followup").await, 1);
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
    assert_eq!(f.echoes(), 2);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    let original = f.input.submitted.lock().unwrap()[0]
        .prompt_id
        .clone()
        .unwrap();
    f.stop(original);
    assert!(
        f.completion.has_open_turn(),
        "original Stop must not finish followup"
    );
    f.abort_loop().await;
}

#[tokio::test]
async fn original_stop_settles_while_queued_write_remains_owned() {
    let mut f = Fixture::new(false).await;
    let original_write = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), original_write.entered)
        .await
        .unwrap()
        .unwrap();
    original_write.release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), original_write.returned)
        .await
        .unwrap()
        .unwrap();
    let original = f.input.submitted.lock().unwrap()[0]
        .prompt_id
        .clone()
        .unwrap();

    let followup_write = f.hold_next_writer();
    f.enqueue("m_followup").await;
    tokio::time::timeout(Duration::from_secs(2), followup_write.entered)
        .await
        .unwrap()
        .unwrap();
    f.stop(original);
    f.wait_state("m_original", "delivered").await;
    assert_eq!(f.state("m_followup").await, "injecting");
    followup_write.release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), followup_write.returned)
        .await
        .unwrap()
        .unwrap();
    f.wait_state("m_followup", "delivered").await;
    assert_eq!(f.echoes(), 2);
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    assert!(f.completion.has_open_turn());
    f.abort_loop().await;
}

#[tokio::test]
async fn queue_wait_does_not_disable_original_timeout_or_fabricate_acceptance() {
    let mut f = Fixture::with_timeout(false, Duration::from_millis(250)).await;
    let held = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), held.entered)
        .await
        .unwrap()
        .unwrap();
    // The followup may write after the original times out, but has no native receipt.
    f.input.hold_receipt.store(true, Ordering::SeqCst);
    f.enqueue("m_followup").await;
    f.wait_claimed_once("m_followup").await;
    f.wait_state("m_original", "error").await;
    f.wait_submissions(2).await;
    f.wait_state("m_followup", "error").await;
    let mut rows = f
        .store
        .conn
        .query(
            "SELECT error_code FROM in_flight WHERE message_id='m_followup'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        nexus_store::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
    );
    drop(rows);
    assert!(
        held.release.send(()).is_err(),
        "timed-out original writer must be dropped"
    );
    assert!(tokio::time::timeout(Duration::from_secs(2), held.returned)
        .await
        .unwrap()
        .is_err());
    assert_eq!(
        f.echoes(),
        1,
        "followup cannot get an accepted echo without a receipt"
    );
    assert_eq!(f.attempts("m_original").await, 1);
    assert_eq!(f.attempts("m_followup").await, 1);
    f.service.deps().bell.ring(&f.session);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), f.wait_submissions(3))
            .await
            .is_err()
    );
    assert_eq!(f.attempts("m_followup").await, 1);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    f.abort_loop().await;
}

#[tokio::test]
async fn aborting_loop_drops_held_writer_and_waiting_handoff_without_orphan_submission() {
    let mut f = Fixture::new(false).await;
    let held = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), held.entered)
        .await
        .unwrap()
        .unwrap();
    f.enqueue("m_followup").await;
    // Round 3: the original's write holds the lane; the followup is not attempted yet.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(f.attempts("m_followup").await, 0);
    f.abort_loop().await;
    assert!(
        held.release.send(()).is_err(),
        "no writer task may survive loop teardown"
    );
    assert!(tokio::time::timeout(Duration::from_secs(2), held.returned)
        .await
        .unwrap()
        .is_err());
    assert_eq!(f.input.submitted.lock().unwrap().len(), 1);
    assert_eq!(f.echoes(), 1);
    assert_eq!(f.state("m_original").await, "injecting");
    assert_ne!(f.state("m_followup").await, "injecting", "never claimed");
    assert_eq!(f.attempts("m_followup").await, 0);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn aborting_loop_drops_an_actively_writing_queued_handoff() {
    let mut f = Fixture::new(false).await;
    let original_write = f.hold_next_writer();
    f.enqueue("m_original").await;
    tokio::time::timeout(Duration::from_secs(2), original_write.entered)
        .await
        .unwrap()
        .unwrap();
    original_write.release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), original_write.returned)
        .await
        .unwrap()
        .unwrap();
    let followup_write = f.hold_next_writer();
    f.enqueue("m_followup").await;
    tokio::time::timeout(Duration::from_secs(2), followup_write.entered)
        .await
        .unwrap()
        .unwrap();
    f.abort_loop().await;
    assert!(followup_write.release.send(()).is_err());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), followup_write.returned)
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
    assert_eq!(f.echoes(), 2);
    // Round 3 (P0-3): the original was delivered at its receipt.
    assert_eq!(f.state("m_original").await, "delivered");
    assert_eq!(f.state("m_followup").await, "injecting");
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn native_queue_settlement_requires_receipt_and_failure_never_replays() {
    let f = Fixture::new(true).await;
    f.input.hold_receipt.store(true, Ordering::SeqCst);
    f.enqueue("m_waiting_receipt").await;
    f.wait_submissions(1).await;
    // The fixture write has returned. Only a later native receipt may settle delivery.
    assert!(tokio::time::timeout(
        Duration::from_millis(30),
        f.wait_state("m_waiting_receipt", "delivered")
    )
    .await
    .is_err());
    assert_ne!(f.state("m_waiting_receipt").await, "delivered");
    assert_eq!(f.echoes(), 0);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
    let receipt = f.input.submitted.lock().unwrap()[0].clone();
    f.completion
        .observe_hooks(&[receipt.clone()], Some(receipt.end_offset), true);
    assert!(f.completion.accept_native_user_input(&receipt).await);
    assert_eq!(f.echoes(), 0, "hook alone must not confirm delivery");
    f.completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: None,
                text: receipt.prompt.clone().unwrap_or_default(),
                at_ms: None,
                end_offset: receipt.end_offset,
            },
        ])
        .await;
    f.wait_state("m_waiting_receipt", "delivered").await;
    assert_eq!(f.echoes(), 1);
    f.input.hold_receipt.store(false, Ordering::SeqCst);
    f.input.reject.store(true, Ordering::SeqCst);
    f.enqueue("m_rejected").await;
    f.wait_state("m_rejected", "error").await;
    assert_eq!(f.echoes(), 1);
    f.input.reject.store(false, Ordering::SeqCst);
    f.enqueue("m_next").await;
    f.wait_state("m_next", "delivered").await;
    assert_eq!(f.state("m_rejected").await, "error");
    assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
    assert_eq!(f.echoes(), 2);
    assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn native_queue_holds_leave_mail_unattempted_until_resume_despite_old_bells() {
    use nexus_dispatch::AgentState;
    for hold in [
        AgentState::Paused,
        AgentState::Offline,
        AgentState::ProviderLimited,
    ] {
        let f = Fixture::new(false).await;
        f.enqueue("m_original").await;
        f.wait_submissions(1).await;
        f.service.deps().registry.set(&f.session, hold);
        f.enqueue("m_held").await;
        f.service.deps().bell.ring(&f.session);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), f.wait_submissions(2))
                .await
                .is_err(),
            "old bell must not bypass hold {hold:?}"
        );
        assert_eq!(f.state("m_held").await, "pending");
        let mut rows = f
            .store
            .conn
            .query(
                "SELECT attempt_count FROM in_flight WHERE message_id='m_held'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        drop(rows);
        // Round 3 (P0-3): delivered at its receipt, not at its Stop.
        f.wait_state("m_original", "delivered").await;
        f.service.deps().registry.set(&f.session, AgentState::Busy);
        f.service.deps().bell.ring(&f.session);
        f.wait_state("m_held", "delivered").await;
        assert_eq!(f.input.interrupts.load(Ordering::SeqCst), 0);
        let first = f.input.submitted.lock().unwrap()[0]
            .prompt_id
            .clone()
            .unwrap();
        f.stop(first);
        assert_eq!(f.state("m_original").await, "delivered");
        assert_eq!(f.input.submitted.lock().unwrap().len(), 2);
    }
}

/// T-1098 repro (`m_809d9b82`): modern headed Claude fires `UserPromptSubmit` immediately on
/// mid-turn native enqueue (setting `receipt_bound = true`, so the composer driver returns
/// `Admission::Submitted`), while deferring the `.jsonl` `attachment: queued_command` write until
/// the active turn finishes (often >30s). `settle_claude_bus_admission` must retain that bound
/// input on the unbounded bus-queue settlement path instead of timing out after 30s with a false
/// `headed_delivery_uncertain: native input receipt timed out`.
#[tokio::test]
async fn claude_bus_submitted_with_bound_hook_retains_until_late_transcript() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    // Active turn is in flight on Claude.
    completion.observe_hooks(
        &[native_hook("UserPromptSubmit", "existing busy turn", 1)],
        Some(1),
        true,
    );
    let bus_prompt = "<nexus-batch>  <nexus id=\"m_66666666666666666666666666666666\" from=\"pulse\" kind=\"agent\" scope=\"dm\" target=\"dm:s_triage\" receiver=\"s_triage\">audit posted</nexus>\n</nexus-batch>\n";
    let accepted = completion.register_bus_accepted_input(
        bus_prompt.to_string(),
        Arc::new(NoopBusAcceptance),
    );
    // Claude fires UserPromptSubmit immediately on enqueue (binding the hook receipt),
    // WITHOUT writing a `.jsonl` `user` or `attachment: queued_command` row yet.
    let submit_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native",
            "prompt_id": "p_queued_1",
            "prompt": bus_prompt
        }),
        2,
    );
    completion.observe_hooks(&[submit_hook.clone()], Some(2), true);
    assert!(
        accepted.receipt_probe()(),
        "UserPromptSubmit hook binds receipt_probe immediately"
    );
    assert!(
        !accepted.was_accepted(),
        "transcript row has not arrived yet while Claude's active turn is still running"
    );

    // Must return `Ok(Some(settlement))` promptly (not block 30s and fail uncertainly).
    let settlement = tokio::time::timeout(
        Duration::from_secs(2),
        settle_claude_bus_admission(
            nexus_contracts::OperatorPromptAdmission::Submitted,
            accepted,
        ),
    )
    .await
    .expect("settle_claude_bus_admission must not stall for 30s when hook is bound")
    .expect("bound hook must retain on native queue settlement instead of failing uncertainly")
    .expect("unflushed bound hook must return a background settlement future");

    // Simulate Claude finishing its active turn later and appending `attachment: queued_command`.
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: Some("native".into()),
                text: bus_prompt.to_string(),
                at_ms: None,
                end_offset: 2048,
            },
        ])
        .await;

    tokio::time::timeout(Duration::from_secs(2), settlement)
        .await
        .expect("late transcript row must resolve retained settlement")
        .expect("retained settlement must succeed when transcript row arrives");
}

#[tokio::test]
async fn claude_operator_and_bus_share_mid_turn_admission_without_short_idle_timeout() {
    use crate::daemon::interrupted_prompt::{try_retain_operator_queued, OperatorQueueRetain};
    use nexus_harness_claude::native::transcript::{
        TranscriptQueueOperation, TranscriptQueueOperationKind,
    };

    // 1. Mid-turn active turn: operator prompt with a bound `UserPromptSubmit` hook (reusing the
    //    active turn's `prompt_id`, before `.jsonl` `attachment: queued_command` exists) must
    //    resolve immediately as `NativeQueued` through the SAME `resolve_claude_admission` rule
    //    as bus input — never waiting 30s — and settle cleanly when absorbed later.
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let open_turn = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native",
            "prompt_id": "active-turn-pid",
            "prompt": "running tool task"
        }),
        10,
    );
    completion.observe_hooks(&[open_turn], Some(10), true);

    let accepted_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    struct CountingObserver(Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait]
    impl TurnAcceptanceObserver for CountingObserver {
        async fn accepted(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let observer: Arc<dyn TurnAcceptanceObserver> = Arc::new(CountingObserver(accepted_count.clone()));
    let op_prompt = "follow-up while tool is running";
    let reg = completion.register_accepted_input(op_prompt.to_string(), observer.clone());
    let mid_turn_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native",
            "prompt_id": "active-turn-pid",
            "prompt": op_prompt
        }),
        20,
    );
    completion.observe_hooks(&[mid_turn_hook], Some(20), true);
    assert!(reg.is_queued_in_active_turn());
    assert!(!reg.was_accepted());

    let started = std::time::Instant::now();
    let resolution = tokio::time::timeout(
        Duration::from_millis(500),
        resolve_claude_admission(
            nexus_contracts::OperatorPromptAdmission::Submitted,
            reg,
            ClaudeAdmissionWait::Operator {
                wait: Duration::from_secs(30),
                interrupt_grace: STOP_INTERRUPT_ACCEPTANCE_GRACE,
                retain_on_timeout: true,
            },
        ),
    )
    .await
    .expect("mid-turn operator admission must not block for 30s")
    .expect("mid-turn operator admission must succeed");
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "mid-turn operator admission must settle immediately without a fallback timer, took {:?}",
        started.elapsed()
    );
    let ClaudeAdmissionResolution::NativeQueued(reg) = resolution else {
        panic!("expected NativeQueued for mid-turn bound hook before transcript write");
    };
    assert!(matches!(
        try_retain_operator_queued(reg, observer),
        Ok(OperatorQueueRetain::Retained)
    ));
    assert_eq!(accepted_count.load(Ordering::SeqCst), 0);

    // Later Claude absorbs the queued command into `.jsonl` with a same-ms timestamp.
    let now_ns = nexus_common::time::now_ns();
    let same_ms = u64::try_from(now_ns.div_euclid(1_000_000)).unwrap();
    completion
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: Some("native".into()),
                text: op_prompt.to_string(),
                at_ms: Some(same_ms),
                end_offset: 1024,
            },
        ])
        .await;
    assert_eq!(
        accepted_count.load(Ordering::SeqCst),
        1,
        "retained mid-turn operator prompt must credit observer on late transcript row"
    );

    // 2. Idle turn (no active turn open): neither operator nor bus uses a shorter timer in place
    //    of the 30s wait. Both stay waiting until either `.jsonl` confirms or a fresh
    //    `queue-operation: enqueue` proves native queueing.
    let idle_completion = Arc::new(ClaudeTurnCompletion::new(Some("native-idle".into()), None));
    let idle_prompt = "idle foreground prompt";
    let idle_reg = idle_completion.register_accepted_input(
        idle_prompt.to_string(),
        Arc::new(NoopBusAcceptance),
    );
    let idle_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native-idle",
            "prompt_id": "fresh-turn-pid",
            "prompt": idle_prompt
        }),
        30,
    );
    idle_completion.observe_hooks(&[idle_hook], Some(30), true);
    assert!(!idle_reg.is_queued_in_active_turn());

    let wait_task = tokio::spawn(resolve_claude_admission(
        nexus_contracts::OperatorPromptAdmission::Submitted,
        idle_reg,
        ClaudeAdmissionWait::Operator {
            wait: Duration::from_secs(30),
            interrupt_grace: STOP_INTERRUPT_ACCEPTANCE_GRACE,
            retain_on_timeout: true,
        },
    ));
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !wait_task.is_finished(),
        "idle foreground submit must NOT resolve on a short timer before transcript arrives"
    );
    // Delivering a fresh `queue-operation: enqueue` wakes the waiter immediately as NativeQueued.
    let enq_ms = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();
    idle_completion.observe_queue_operations(&[TranscriptQueueOperation {
        kind: TranscriptQueueOperationKind::Enqueue,
        content: Some(idle_prompt.to_string()),
        session_id: Some("native-idle".into()),
        at_ms: Some(enq_ms),
        end_offset: 512,
    }]);
    let late_queued = tokio::time::timeout(Duration::from_millis(500), wait_task)
        .await
        .expect("fresh queue-operation enqueue must wake waiter promptly")
        .unwrap()
        .unwrap();
    assert!(matches!(
        late_queued,
        ClaudeAdmissionResolution::NativeQueued(_)
    ));

    // 3. Bus idle turn also keeps waiting past 250ms (no 250ms shortcut) until `.jsonl` lands.
    let bus_idle = Arc::new(ClaudeTurnCompletion::new(Some("native-bus-idle".into()), None));
    let bus_text = "<nexus-batch>  <nexus id=\"m_77777777777777777777777777777777\" from=\"sender\" kind=\"agent\" scope=\"dm\" target=\"dm:s_peer\" receiver=\"s_peer\">idle check</nexus>\n</nexus-batch>\n";
    let bus_reg = bus_idle.register_bus_accepted_input(
        bus_text.to_string(),
        Arc::new(NoopBusAcceptance),
    );
    let bus_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native-bus-idle",
            "prompt_id": "bus-idle-pid",
            "prompt": bus_text
        }),
        40,
    );
    bus_idle.observe_hooks(&[bus_hook], Some(40), true);
    assert!(!bus_reg.is_queued_in_active_turn());
    let bus_wait = tokio::spawn(settle_claude_bus_admission(
        nexus_contracts::OperatorPromptAdmission::Submitted,
        bus_reg,
    ));
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        !bus_wait.is_finished(),
        "idle bus submit must NOT short-circuit at 250ms without active turn or queue op"
    );
    bus_idle
        .accept_transcript_inputs(&[
            nexus_harness_claude::native::transcript::TranscriptUserInput {
                session_id: Some("native-bus-idle".into()),
                text: bus_text.to_string(),
                at_ms: None,
                end_offset: 1024,
            },
        ])
        .await;
    let bus_res = tokio::time::timeout(Duration::from_millis(500), bus_wait)
        .await
        .expect("idle bus submit must complete promptly once transcript row lands")
        .unwrap()
        .unwrap();
    assert!(
        bus_res.is_none(),
        "idle bus submit confirmed by transcript must return Submitted (None), not NativeQueued"
    );
}

#[tokio::test]
async fn claude_enter_boundary_refreshes_transcript_eof_blocking_pre_enter_same_ms_rows() {
    use nexus_harness_claude::native::forwarder::{file_identity, ClaudeHookObservationSink};
    use nexus_harness_claude::native::transcript::{
        TranscriptQueueOperation, TranscriptQueueOperationKind, TranscriptUserInput,
    };
    use std::io::Write as _;

    let tmp = tempfile::tempdir().unwrap();
    let transcript_path = tmp.path().join("session.jsonl");
    std::fs::write(&transcript_path, "{\"type\":\"user\",\"seed\":1}\n").unwrap();
    let meta0 = std::fs::symlink_metadata(&transcript_path).unwrap();
    let fid = file_identity(&meta0);
    let initial_len = meta0.len();

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    ClaudeHookObservationSink::observe_transcript_source(
        &*completion,
        &transcript_path,
        Some(&fid),
        initial_len,
    );

    let prompt = "same millisecond fence check";
    let reg = completion.register_accepted_input(prompt.to_string(), Arc::new(NoopBusAcceptance));
    completion.hold_receipts_until_enter(prompt, Arc::new(|| false));

    // Append matching pre-Enter content during paste before Enter is pressed.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{{\"type\":\"user\",\"pre_enter\":\"{prompt}\"}}").unwrap();
        f.flush().unwrap();
    }
    let pre_enter_eof = std::fs::symlink_metadata(&transcript_path).unwrap().len();
    assert!(pre_enter_eof > initial_len);

    // Release at the Enter boundary: refreshes transcript EOF to `pre_enter_eof` and captures
    // `now_ns`. Grab the same millisecond immediately after Enter.
    completion.release_receipts_after_enter(prompt);
    let enter_ms = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();

    // Pre-Enter matching enqueue and user rows at `pre_enter_eof` in the same millisecond must be
    // rejected because `end_offset <= refreshed_after_offset`.
    completion.observe_queue_operations(&[TranscriptQueueOperation {
        kind: TranscriptQueueOperationKind::Enqueue,
        content: Some(prompt.to_string()),
        session_id: Some("native".into()),
        at_ms: Some(enter_ms),
        end_offset: pre_enter_eof,
    }]);
    assert!(
        !reg.is_queued_in_active_turn(),
        "pre-Enter same-ms queue-operation enqueue must be rejected after Enter EOF refresh"
    );
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: Some("native".into()),
            text: prompt.to_string(),
            at_ms: Some(enter_ms),
            end_offset: pre_enter_eof,
        }])
        .await;
    assert!(
        !reg.was_accepted(),
        "pre-Enter same-ms transcript input must be rejected after Enter EOF refresh"
    );

    // A genuine post-Enter append strictly past `pre_enter_eof` in the same millisecond must be
    // accepted.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{{\"type\":\"user\",\"post_enter\":\"{prompt}\"}}").unwrap();
        f.flush().unwrap();
    }
    let post_enter_eof = std::fs::symlink_metadata(&transcript_path).unwrap().len();
    assert!(post_enter_eof > pre_enter_eof);
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: Some("native".into()),
            text: prompt.to_string(),
            at_ms: Some(enter_ms),
            end_offset: post_enter_eof,
        }])
        .await;
    assert!(
        reg.was_accepted(),
        "post-Enter same-ms same-file append must be accepted"
    );
}

#[tokio::test]
async fn claude_transcript_credit_dominates_late_submit_hook_driver_return_and_preserves_reply_stop()
{
    use nexus_harness_claude::native::transcript::parse_hook_record;
    use nexus_harness_claude::native::transcript::TranscriptUserInput;

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));

    // Seed an active foreground turn so `active_turn_before_hook` is true when late hooks arrive.
    let active_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "session_id": "native",
            "prompt_id": "active-pid",
            "prompt": "initial running work"
        }),
        20,
    );
    completion.observe_hooks(&[active_hook], Some(20), true);
    assert!(completion.has_open_turn());

    let prompt = "credited before late submit hook";
    let reg = completion.register_accepted_input(prompt.to_string(), Arc::new(NoopBusAcceptance));
    completion.hold_receipts_until_enter(prompt, Arc::new(|| false));
    completion.release_receipts_after_enter(prompt);

    // Transcript credits the prompt before the submit hook or driver return lands.
    let credit_ms = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: Some("native".into()),
            text: prompt.to_string(),
            at_ms: Some(credit_ms),
            end_offset: 512,
        }])
        .await;
    assert!(reg.was_accepted());
    assert!(
        !reg.is_queued_in_active_turn(),
        "transcript credit must clear queued_in_active_turn"
    );

    // Late UserPromptSubmit arrives while the turn is still open: registration stays alive for
    // hook absorption, binds `prompt_id`, and MUST NOT re-assert either queue flag.
    let late_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "at": credit_ms + 5,
            "session_id": "native",
            "prompt_id": "late-credited-pid",
            "prompt": prompt
        }),
        60,
    );
    completion.observe_hooks(std::slice::from_ref(&late_hook), Some(60), true);
    assert!(
        !reg.is_queued_in_active_turn(),
        "late submit hook after transcript credit must not re-assert queued_in_active_turn"
    );
    assert!(
        completion.accept_native_user_input(&late_hook).await,
        "late submit hook absorption must remain preserved after transcript credit"
    );

    // Late driver return attempting to mark native-queued must not override transcript credit.
    reg.mark_delivered_to_tui(true);
    {
        let state = completion.activity.lock().unwrap();
        let tracked = state
            .interrupted
            .prompts
            .iter()
            .rev()
            .find(|t| t.pending_id == reg.id)
            .expect("tracked prompt present");
        assert!(tracked.transcript_credited);
        assert!(
            !tracked.was_native_queued,
            "credit must dominate tracked.was_native_queued across late hook and driver return"
        );
        assert_eq!(tracked.prompt_id.as_deref(), Some("late-credited-pid"));
    }

    // Subsequent tool activity must attribute reply (`interrupted_prompt.rs:643`) and Stop must
    // keep the replied prompt un-interrupted (`interrupted_prompt.rs:750`).
    let reply_hook = parse_hook_record(
        &serde_json::json!({
            "event": "PreToolUse",
            "at": credit_ms + 10,
            "session_id": "native",
            "prompt_id": "late-credited-pid",
            "tool_name": "Read"
        }),
        90,
    );
    completion.observe_hooks(&[reply_hook], Some(90), true);
    let stop_hook = parse_hook_record(
        &serde_json::json!({
            "event": "Stop",
            "at": credit_ms + 20,
            "session_id": "native",
            "prompt_id": "late-credited-pid"
        }),
        120,
    );
    completion.observe_hooks(&[stop_hook], Some(120), true);
    {
        let state = completion.activity.lock().unwrap();
        let tracked = state
            .interrupted
            .prompts
            .iter()
            .rev()
            .find(|t| t.pending_id == reg.id)
            .expect("tracked prompt still recorded");
        assert!(
            tracked.replied,
            "credited prompt must receive reply attribution"
        );
        assert!(
            !tracked.interrupted,
            "replied credited prompt must not be marked interrupted on Stop"
        );
    }

    // Also prove Stop without a reply attributes interruption (`interrupted_prompt.rs:750`) to a
    // credited prompt even after a late submit hook during an open turn and late driver return.
    let active_hook2 = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "at": credit_ms + 30,
            "session_id": "native",
            "prompt_id": "active-pid-2",
            "prompt": "second running work"
        }),
        150,
    );
    completion.observe_hooks(&[active_hook2], Some(150), true);
    assert!(completion.has_open_turn());

    let prompt2 = "credited before late submit hook then stopped without reply";
    let reg2 =
        completion.register_accepted_input(prompt2.to_string(), Arc::new(NoopBusAcceptance));
    completion.hold_receipts_until_enter(prompt2, Arc::new(|| false));
    completion.release_receipts_after_enter(prompt2);

    let credit_ms2 = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: Some("native".into()),
            text: prompt2.to_string(),
            at_ms: Some(credit_ms2),
            end_offset: 1024,
        }])
        .await;
    assert!(reg2.was_accepted());
    assert!(!reg2.is_queued_in_active_turn());

    let late_hook2 = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "at": credit_ms2 + 5,
            "session_id": "native",
            "prompt_id": "late-stopped-pid",
            "prompt": prompt2
        }),
        190,
    );
    completion.observe_hooks(std::slice::from_ref(&late_hook2), Some(190), true);
    assert!(completion.accept_native_user_input(&late_hook2).await);
    reg2.mark_delivered_to_tui(true);

    let stop_hook2 = parse_hook_record(
        &serde_json::json!({
            "event": "Stop",
            "at": credit_ms2 + 15,
            "session_id": "native",
            "prompt_id": "late-stopped-pid"
        }),
        220,
    );
    completion.observe_hooks(&[stop_hook2], Some(220), true);
    let state = completion.activity.lock().unwrap();
    let tracked2 = state
        .interrupted
        .prompts
        .iter()
        .rev()
        .find(|t| t.pending_id == reg2.id)
        .expect("second tracked prompt recorded");
    assert!(tracked2.transcript_credited);
    assert!(!tracked2.was_native_queued);
    assert!(!tracked2.replied);
    assert!(
        tracked2.interrupted,
        "Stop without reply must attribute interruption to the credited prompt rather than skipping it"
    );
}

#[tokio::test]
async fn claude_fresh_enqueue_evidence_survives_idle_submit_hook_until_credit() {
    use nexus_harness_claude::native::transcript::parse_hook_record;
    use nexus_harness_claude::native::transcript::{
        TranscriptQueueOperation, TranscriptQueueOperationKind, TranscriptUserInput,
    };

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    assert!(!completion.has_open_turn());

    let prompt = "enqueue arrives before idle hook";
    let reg = completion.register_accepted_input(prompt.to_string(), Arc::new(NoopBusAcceptance));
    completion.hold_receipts_until_enter(prompt, Arc::new(|| false));
    completion.release_receipts_after_enter(prompt);

    let now_ms = u64::try_from(nexus_common::time::now_ns().div_euclid(1_000_000)).unwrap();
    completion.observe_queue_operations(&[TranscriptQueueOperation {
        kind: TranscriptQueueOperationKind::Enqueue,
        content: Some(prompt.to_string()),
        session_id: Some("native".into()),
        at_ms: Some(now_ms),
        end_offset: 256,
    }]);
    assert!(reg.is_queued_in_active_turn());
    {
        let state = completion.activity.lock().unwrap();
        let tracked = state
            .interrupted
            .prompts
            .iter()
            .rev()
            .find(|t| t.pending_id == reg.id)
            .unwrap();
        assert!(tracked.was_native_queued);
    }

    // An idle UserPromptSubmit hook (`active_turn_before_hook == false`) arrives before credit:
    // fresh enqueue evidence must remain preserved until transcript credit.
    let idle_hook = parse_hook_record(
        &serde_json::json!({
            "event": "UserPromptSubmit",
            "at": now_ms + 5,
            "session_id": "native",
            "prompt_id": "idle-after-enqueue-pid",
            "prompt": prompt
        }),
        40,
    );
    completion.observe_hooks(&[idle_hook], Some(40), true);
    assert!(
        reg.is_queued_in_active_turn(),
        "idle submit hook must preserve fresh enqueue evidence until credit"
    );
    {
        let state = completion.activity.lock().unwrap();
        let tracked = state
            .interrupted
            .prompts
            .iter()
            .rev()
            .find(|t| t.pending_id == reg.id)
            .unwrap();
        assert!(
            tracked.was_native_queued,
            "idle submit hook must not clear tracked.was_native_queued before credit"
        );
    }

    // Transcript credit clears both queue flags cleanly.
    completion
        .accept_transcript_inputs(&[TranscriptUserInput {
            session_id: Some("native".into()),
            text: prompt.to_string(),
            at_ms: Some(now_ms + 10),
            end_offset: 512,
        }])
        .await;
    assert!(reg.was_accepted());
    assert!(!reg.is_queued_in_active_turn());
    let state = completion.activity.lock().unwrap();
    let tracked = state
        .interrupted
        .prompts
        .iter()
        .rev()
        .find(|t| t.pending_id == reg.id)
        .unwrap();
    assert!(tracked.transcript_credited);
    assert!(!tracked.was_native_queued);
}

#[tokio::test]
async fn claude_receipt_attribution_is_invariant_to_timestamps_across_same_file_repeats_and_rotation()
{
    use nexus_harness_claude::native::forwarder::{file_identity, ClaudeHookObservationSink};
    use nexus_harness_claude::native::transcript::{
        TranscriptQueueOperation, TranscriptQueueOperationKind, TranscriptUserInput,
    };
    use std::io::Write as _;

    // Vary ONLY row timestamps across earlier (-60s), equal (0), and later (+60s): every single
    // attribution decision (same-file post-fence admit, same-file pre-fence reject, repeated send
    // send-order credit, rotated plain-text replay -> unknown, rotated embedded bus ID -> admit
    // once + fence replay, and queue-operation enqueue) must be 100% invariant.
    for delta_ms in [-60_000_i64, 0_i64, 60_000_i64] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("session.jsonl");
        std::fs::write(&path, "{\"seed\":1}\n").unwrap();
        let meta0 = std::fs::symlink_metadata(&path).unwrap();
        let fid1 = file_identity(&meta0);
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        ClaudeHookObservationSink::observe_transcript_source(
            &*completion,
            &path,
            Some(&fid1),
            meta0.len(),
        );

        // 1. Repeated identical sends ("ok", "ok") on the same file:
        //    - Pre-Enter row at or before refreshed EOF is rejected regardless of timestamp.
        //    - First post-Enter row credits send 1 only (never send 2), regardless of timestamp.
        //    - Second post-Enter row credits send 2, regardless of timestamp.
        let reg1 = completion.register_accepted_input("ok", Arc::new(NoopBusAcceptance));
        completion.hold_receipts_until_enter("ok", Arc::new(|| false));
        {
            let mut f = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
            writeln!(f, "{{\"pre\":\"ok\"}}").unwrap();
            f.flush().unwrap();
        }
        let pre_eof = std::fs::symlink_metadata(&path).unwrap().len();
        completion.release_receipts_after_enter("ok");

        let reg2 = completion.register_accepted_input("ok", Arc::new(NoopBusAcceptance));
        completion.hold_receipts_until_enter("ok", Arc::new(|| false));
        completion.release_receipts_after_enter("ok");

        let base_ms = nexus_common::now();
        let stamped_ms = u64::try_from((base_ms + delta_ms).max(1)).unwrap();

        // Pre-Enter enqueue and user row must be rejected even with +60s timestamp.
        completion.observe_queue_operations(&[TranscriptQueueOperation {
            kind: TranscriptQueueOperationKind::Enqueue,
            content: Some("ok".into()),
            session_id: Some("native".into()),
            at_ms: Some(stamped_ms),
            end_offset: pre_eof,
        }]);
        assert!(
            !reg1.is_queued_in_active_turn(),
            "delta={delta_ms}: pre-Enter enqueue must be rejected"
        );
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "ok".into(),
                at_ms: Some(stamped_ms),
                end_offset: pre_eof,
            }])
            .await;
        assert!(
            !reg1.was_accepted() && !reg2.was_accepted(),
            "delta={delta_ms}: pre-Enter row must be rejected"
        );

        // Post-Enter enqueue at post_eof1 binds send 1 regardless of earlier/equal/later clock.
        let post_eof1 = pre_eof + 64;
        completion.observe_queue_operations(&[TranscriptQueueOperation {
            kind: TranscriptQueueOperationKind::Enqueue,
            content: Some("ok".into()),
            session_id: Some("native".into()),
            at_ms: Some(stamped_ms),
            end_offset: post_eof1,
        }]);
        assert!(
            reg1.is_queued_in_active_turn(),
            "delta={delta_ms}: post-Enter same-file enqueue must bind oldest send"
        );
        assert!(
            !reg2.is_queued_in_active_turn(),
            "delta={delta_ms}: single enqueue must not bind second identical send"
        );

        // First post-Enter transcript row credits send 1 only.
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "ok".into(),
                at_ms: Some(stamped_ms),
                end_offset: post_eof1,
            }])
            .await;
        assert!(
            reg1.was_accepted(),
            "delta={delta_ms}: first post-Enter row must credit send 1"
        );
        assert!(
            !reg2.was_accepted(),
            "delta={delta_ms}: first post-Enter row must not credit send 2"
        );

        // Replaying the same offset row never credits send 2.
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "ok".into(),
                at_ms: Some(stamped_ms),
                end_offset: post_eof1,
            }])
            .await;
        assert!(!reg2.was_accepted());

        // Second post-Enter transcript row credits send 2.
        let post_eof2 = post_eof1 + 64;
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "ok".into(),
                at_ms: Some(stamped_ms),
                end_offset: post_eof2,
            }])
            .await;
        assert!(
            reg2.was_accepted(),
            "delta={delta_ms}: second post-Enter row must credit send 2"
        );

        // 2. Rotation to a different file identity (`fid1` -> `fid2`):
        //    - Plain text without embedded ID or independent continuity MUST remain unknown even
        //      with a +60s future timestamp (prevents copied/replayed rows admitting on rotation).
        //    - Embedded bus ID MUST be admitted across rotation regardless of earlier/equal/later
        //      timestamp, and a replay of that same row is fenced.
        let reg_rot_plain =
            completion.register_accepted_input("copied on rotate", Arc::new(NoopBusAcceptance));
        let bus_text = "<nexus-batch>  <nexus id=\"m_88888888888888888888888888888888\" from=\"sender\" kind=\"agent\" scope=\"dm\" target=\"dm:s_peer\" receiver=\"s_peer\">rotated bus</nexus>\n</nexus-batch>\n";
        let reg_rot_bus =
            completion.register_bus_accepted_input(bus_text, Arc::new(NoopBusAcceptance));

        let rot_path = tmp.path().join("session.rot.jsonl");
        std::fs::write(&rot_path, "{\"rotated\":true}\n").unwrap();
        std::fs::rename(&rot_path, &path).unwrap();
        let meta_rot = std::fs::symlink_metadata(&path).unwrap();
        let fid2 = file_identity(&meta_rot);
        assert_ne!(fid1, fid2);
        ClaudeHookObservationSink::observe_transcript_source(
            &*completion,
            &path,
            Some(&fid2),
            meta_rot.len(),
        );

        completion.observe_queue_operations(&[TranscriptQueueOperation {
            kind: TranscriptQueueOperationKind::Enqueue,
            content: Some("copied on rotate".into()),
            session_id: Some("native".into()),
            at_ms: Some(stamped_ms),
            end_offset: 512,
        }]);
        assert!(
            !reg_rot_plain.is_queued_in_active_turn(),
            "delta={delta_ms}: rotated plain-text enqueue without continuity must not bind"
        );
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: "copied on rotate".into(),
                at_ms: Some(stamped_ms),
                end_offset: 512,
            }])
            .await;
        assert!(
            !reg_rot_plain.was_accepted(),
            "delta={delta_ms}: plain-text row on rotation without continuity must stay unknown"
        );

        // Embedded bus ID on rotation IS admitted regardless of clock.
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: bus_text.into(),
                at_ms: Some(stamped_ms),
                end_offset: 768,
            }])
            .await;
        assert!(
            reg_rot_bus.was_accepted(),
            "delta={delta_ms}: embedded bus ID on rotation must be admitted regardless of clock"
        );

        // Replay of the exact same rotated bus row for a second registration is fenced.
        let reg_rot_bus_dup =
            completion.register_bus_accepted_input(bus_text, Arc::new(NoopBusAcceptance));
        completion
            .accept_transcript_inputs(&[TranscriptUserInput {
                session_id: Some("native".into()),
                text: bus_text.into(),
                at_ms: Some(stamped_ms),
                end_offset: 768,
            }])
            .await;
        assert!(
            !reg_rot_bus_dup.was_accepted(),
            "delta={delta_ms}: replayed rotated bus row must remain fenced"
        );
    }
}

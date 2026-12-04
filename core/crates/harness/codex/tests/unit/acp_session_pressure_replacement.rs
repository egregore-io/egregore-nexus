//! Causal controls over real published app-server clients. The pressure tests
//! retain the private driver's output queue so a slow consumer can be paced by
//! positive queue-state evidence, without sleeps, a mock protocol, replacement
//! budgets, or a production test-only accessor. Replacement uses the public port.
use super::*;
use crate::app_server::{client::CodexAppServerClient, turn_completion::CodexTurnTracker};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const DEADLINE: Duration = Duration::from_secs(15); // Disposable fixture only.

#[tokio::test]
async fn public_terminal_only_arm_ignores_update_volume_before_and_after_start_proof() {
    use crate::app_server::raw_terminal::{
        CapturedOwner, NativeOutcome, TerminalLimits, TerminalObserver, TerminalStatus,
    };
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let arm = observer.arm_start(&owner, "thread", r#"{"id":1,"method":"turn/start","params":{"threadId":"thread","input":[{"type":"text","text":"test"}]}}"#).unwrap();
    for before_ack in [true, false] {
        if !before_ack {
            observer.observe_raw(&owner, r#"{"id":1,"result":{"turn":{"id":"owned"}}}"#);
        }
        for index in 0..96 {
            observer.observe_raw(&owner, r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread","turnId":"owned","itemId":"text","delta":"ordinary progress"}}"#);
            for (method, status) in [
                ("item/started", "inProgress"),
                ("item/completed", "completed"),
            ] {
                observer.observe_raw(&owner, &json!({"method":method,"params":{"threadId":"thread","turnId":"owned","item":{"id":format!("tool-{before_ack}-{index}"),"type":"commandExecution","command":"pwd","status":status}}}).to_string());
            }
        }
    }
    let actual = r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"completed"}}}"#;
    observer.observe_raw(&owner, actual);
    let NativeOutcome::Terminal {
        status: TerminalStatus::Completed,
        terminal,
        ..
    } = arm
        .wait()
        .await
        .expect("terminal-only arm must not retain inaccessible update frames")
    else {
        panic!("actual terminal")
    };
    assert_eq!(terminal.raw(), actual);
}
fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "fixture-agent".into(),
        runtime_id: "runtime".into(),
        session_id: "runtime".into(),
        conversation_id: Some("primary".into()),
    }
}
fn caller() -> Caller {
    Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "fixture".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}
fn message(raw: &str) -> AcpMessage {
    AcpMessage::parse(1, raw).unwrap()
}
fn initialize() -> AcpMessage {
    message(r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}"#)
}
fn prompt() -> AcpMessage {
    message(
        r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"owned"}]}}"#,
    )
}

struct Peer {
    client: Arc<CodexAppServerClient>,
    owner: CodexTurnTracker,
    thread: String,
    incoming: mpsc::Sender<String>,
    seen: mpsc::Receiver<String>,
    task: tokio::task::JoinHandle<()>,
}
impl Peer {
    async fn published(transport: &CodexAppServerTransport, thread: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "nexus-acp-correction-{}.sock",
            nexus_common::new_binding_id()
        ));
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let server_path = path.clone();
        let native_thread = thread.to_owned();
        let (incoming, mut outgoing) = mpsc::channel::<String>(2);
        let (sent, seen) = mpsc::channel(16);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            loop {
                tokio::select! {
                    frame = outgoing.recv() => match frame {
                        Some(frame) => if socket.send(Message::Text(frame.into())).await.is_err() { break; },
                        None => { let _ = socket.close(None).await; break; },
                    },
                    frame = socket.next() => match frame {
                        Some(Ok(Message::Text(text))) => {
                            let value: Value = serde_json::from_str(&text).unwrap();
                            let result = match value["method"].as_str() {
                                Some("initialize") => Some(json!({"userAgent":"fixture"})),
                                Some("initialized") => continue,
                                Some("thread/start") => Some(json!({"thread":{"id":native_thread}})),
                                _ => None,
                            };
                            if let Some(result) = result {
                                socket.send(Message::Text(json!({"id":value["id"],"result":result}).to_string().into())).await.unwrap();
                            } else if sent.send(text.to_string()).await.is_err() { break; }
                        },
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                        _ => {},
                    }
                }
            }
            let _ = std::fs::remove_file(server_path);
        });
        // This is the same candidate -> connected native owner -> published
        // registration boundary as the real transport, not a fake generation.
        let owner = transport.begin_binding(&target().session_id, None);
        let client = Arc::new(
            CodexAppServerClient::connect_with_tracker(&path, "fixture", owner.clone())
                .await
                .unwrap(),
        );
        assert_eq!(client.thread_start().await.unwrap(), thread);
        assert!(transport.publish_binding(
            &target().session_id,
            &owner,
            client.clone(),
            thread.into()
        ));
        Self {
            client,
            owner,
            thread: thread.into(),
            incoming,
            seen,
            task,
        }
    }
    async fn written_start(&mut self) -> u64 {
        let wire = tokio::time::timeout(DEADLINE, self.seen.recv())
            .await
            .unwrap()
            .unwrap();
        let request: Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(request["method"], "turn/start");
        assert_eq!(request["params"]["threadId"], self.thread);
        request["id"].as_u64().unwrap()
    }
    async fn ack(&self, id: u64, turn: &str) {
        self.incoming
            .send(json!({"id":id,"result":{"turn":{"id":turn,"status":"inProgress"}}}).to_string())
            .await
            .unwrap();
    }
    async fn complete(&self, turn: &str) {
        self.incoming.send(json!({"method":"turn/completed","params":{"threadId":self.thread,"turn":{"id":turn,"status":"completed"}}}).to_string()).await.unwrap();
    }
    fn delta(&self, turn: &str, text: &str) -> String {
        json!({"method":"item/agentMessage/delta","params":{"threadId":self.thread,"turnId":turn,"itemId":"item","delta":text}}).to_string()
    }
    async fn finish(self) {
        drop(self.incoming);
        self.task.await.unwrap();
    }
}
async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(DEADLINE, async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("positive private/native state barrier");
}
async fn next(attachment: &mut AcpAttachment) -> AcpMessage {
    tokio::time::timeout(DEADLINE, attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0
}
async fn attach(transport: &CodexAppServerTransport) -> AcpAttachment {
    let mut attachment = transport
        .acp_session_port_from_setting(Some("existing-unattended"))
        .unwrap()
        .attach_acp(&caller(), &target())
        .await
        .unwrap();
    attachment.sender().send(initialize()).await.unwrap();
    next(&mut attachment).await;
    attachment
}
fn private_state(transport: &CodexAppServerTransport) -> Arc<State> {
    // Same real captured native registration and default shared RawBudget. Only
    // the private output receiver is held here to observe admission causally.
    let binding = transport.capture_acp_binding(&target().session_id).unwrap();
    let budget = binding.raw.budget().unwrap();
    Arc::new(State {
        binding,
        budget,
        queue: Mutex::new(Queue::default()),
        changed: Notify::new(),
        cancelled: CancellationToken::new(),
        initialized: AtomicBool::new(false),
        busy: AtomicBool::new(false),
        task: Mutex::new(None),
    })
}
fn available_operations(budget: &RawBudget) -> usize {
    let mut probes = Vec::new();
    while let Ok(lease) = budget.operation() {
        probes.push(lease);
    }
    probes.len() // All read-only probe leases drop together on return.
}
fn available_frames(budget: &RawBudget) -> usize {
    let mut probes = Vec::new();
    while let Ok(charge) = budget.charge(0) {
        probes.push(charge);
    }
    probes.len() // Zero-byte frame probes also all drop on return.
}

#[derive(Debug, Clone, Copy)]
enum Pressure {
    Frames,
    AggregateBytes,
    EscapedFrame,
    ConservativeReservation,
}
async fn owned_mapped_pressure(pressure: Pressure) {
    let transport = CodexAppServerTransport::new();
    let mut peer = Peer::published(&transport, "native-thread").await;
    let state = private_state(&transport);
    let sender = Sender(state.clone());
    let mut receiver = Receiver(state.clone());
    sender.send(initialize()).await.unwrap();
    receiver.recv().await.unwrap().unwrap();
    sender.send(prompt()).await.unwrap();
    let id = peer.written_start().await;
    peer.ack(id, "owned").await;
    until(|| {
        state
            .binding
            .tracker
            .active_turn_id(&peer.thread)
            .as_deref()
            == Some("owned")
            && state.binding.start_lock.try_lock().is_ok()
    })
    .await;
    assert_eq!(
        available_operations(&state.budget),
        7,
        "native operation remains spent after ACK"
    );
    assert!(state.queue.lock().unwrap().frames.is_empty());
    let frames_before_backlog = available_frames(&state.budget);

    let text = match pressure {
        Pressure::Frames => "mapped".into(),
        Pressure::AggregateBytes => "x".repeat(256 << 10),
        Pressure::EscapedFrame => "\u{0001}".repeat(3 << 19),
        Pressure::ConservativeReservation => "x".repeat(3 << 20),
    };
    let raw = peer.delta("owned", &text);
    let native_bytes = raw.len();
    let mapped_bound = native_bytes + text.len() * 6 + 2 + 256;
    let escaped_content_bytes = serde_json::to_string(&text).unwrap().len();
    assert!(
        native_bytes < 16 << 20,
        "the native observer's frame bound must NOT be the failure"
    );
    match pressure {
        Pressure::EscapedFrame => assert!(
            native_bytes + escaped_content_bytes > 16 << 20,
            "actual escaped mapped payload exceeds 16 MiB"
        ),
        Pressure::ConservativeReservation => {
            assert!(mapped_bound > 16 << 20);
            assert!(native_bytes + escaped_content_bytes + 1024 < 16 << 20, "actual encoded payload fits: this is specifically conservative preallocation refusal");
        }
        _ => assert!(mapped_bound < 16 << 20),
    }
    let mut retained = 0;
    let mut encoded_backlog = 0;
    loop {
        peer.incoming.send(raw.clone()).await.unwrap();
        // Positive mapped-queue admission is the producer barrier. Never pace
        // this with native ACK guesses or by draining the slow consumer.
        until(|| {
            let queue = state.queue.lock().unwrap();
            queue.failure.is_some() || queue.frames.len() == retained + 1
        })
        .await;
        let queue = state.queue.lock().unwrap();
        if matches!(
            pressure,
            Pressure::EscapedFrame | Pressure::ConservativeReservation
        ) {
            assert_eq!(
                queue.failure,
                Some(AcpPortError::StreamGap),
                "the first mapped reservation must fail before queueing its output"
            );
        }
        if queue.failure.is_some() {
            assert_eq!(queue.failure, Some(AcpPortError::StreamGap));
            break;
        }
        retained = queue.frames.len();
        encoded_backlog = queue
            .frames
            .iter()
            .map(|frame| frame.raw.len())
            .sum::<usize>();
        assert!(
            retained < 64,
            "default shared frame budget must refuse before growing an unbounded queue"
        );
        drop(queue);
        // Queue insertion precedes the mapping loop dropping its native frame.
        // Wait for that actual charged frame release too, so the next native
        // input cannot race the prior transient and overflow the raw collector.
        until(|| available_frames(&state.budget) == frames_before_backlog - retained).await;
    }
    match pressure {
        Pressure::Frames => assert!(
            retained >= 50,
            "actual owned mapped backlog, not early candidates"
        ),
        Pressure::AggregateBytes => {
            assert!(
                (2..32).contains(&retained),
                "bytes, not 64-frame count, must bind first"
            );
            assert!(retained * mapped_bound < 32 << 20);
            assert!((retained + 1) * mapped_bound > 32 << 20);
            assert!(
                encoded_backlog < 32 << 20,
                "charged conservative reservations, not a claim of 32 MiB encoded backlog"
            );
        }
        _ => assert_eq!(retained, 0),
    }
    assert_eq!(
        receiver.recv().await.err().unwrap(),
        AcpPortError::StreamGap
    );
    assert_eq!(sender.send(prompt()).await, Err(AcpPortError::StreamGap));
    assert_eq!(
        available_operations(&state.budget),
        7,
        "mapper failure must NOT retire admitted native correlation"
    );
    assert!(
        peer.seen.try_recv().is_err(),
        "no retry, successor input or native interrupt"
    );
    tokio::time::timeout(DEADLINE, sender.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        available_operations(&state.budget),
        7,
        "attachment join does not free a live native operation"
    );
    peer.complete("owned").await;
    until(|| available_operations(&state.budget) == 8).await;
    // Release at actual settlement (not just EOF) also proves the raw collector
    // stayed healthy: its own capacity failure would retain the slot until EOF.
    assert_eq!(
        state.queue.lock().unwrap().failure,
        Some(AcpPortError::StreamGap)
    );
    assert!(
        state.queue.lock().unwrap().frames.is_empty(),
        "late real success cannot become a public result after stream loss"
    );
    assert!(peer.seen.try_recv().is_err());
    peer.finish().await;
}
#[tokio::test]
async fn owned_post_ack_slow_consumer_mapped_frame_backlog_is_bounded() {
    owned_mapped_pressure(Pressure::Frames).await;
}
#[tokio::test]
async fn owned_post_ack_slow_consumer_mapped_aggregate_reservations_are_bounded() {
    owned_mapped_pressure(Pressure::AggregateBytes).await;
}
#[tokio::test]
async fn owned_post_ack_native_under_limit_can_exceed_mapped_frame_after_escaping() {
    owned_mapped_pressure(Pressure::EscapedFrame).await;
}
#[tokio::test]
async fn owned_post_ack_conservative_mapping_reservation_can_refuse_a_fitting_encoded_frame() {
    owned_mapped_pressure(Pressure::ConservativeReservation).await;
}

#[tokio::test]
async fn actual_codex_registration_replacement_fences_old_clients_and_close_leaves_successor_live()
{
    let transport = CodexAppServerTransport::new();
    let mut old = Peer::published(&transport, "old-native-thread").await;
    let old_pre_emit = attach(&transport).await;
    let mut old_pending = attach(&transport).await;
    old_pending.sender().send(prompt()).await.unwrap();
    let old_id = old.written_start().await;
    let old_budget = old.client.capture_raw_turn().unwrap().budget().unwrap();
    assert_eq!(available_operations(&old_budget), 7);

    // Publish a DIFFERENT real connected client, private native thread and
    // origin tracker under the SAME public runtime/session registration key.
    let mut successor = Peer::published(&transport, "successor-native-thread").await;
    assert!(!Arc::ptr_eq(&old.client, &successor.client));
    assert!(!old.owner.same_owner(&successor.owner));
    assert!(old.owner.is_revoked());
    assert!(!successor.owner.is_revoked());
    assert_eq!(
        transport.bound_thread_id(&target().session_id).as_deref(),
        Some("successor-native-thread")
    );
    assert_eq!(
        old_pre_emit.sender().send(prompt()).await,
        Err(AcpPortError::StaleBinding)
    );
    assert!(
        old.seen.try_recv().is_err(),
        "old pre-emission scope writes to neither retired client nor successor"
    );
    assert!(successor.seen.try_recv().is_err());
    assert_eq!(
        old_pending.recv().await.unwrap_err(),
        AcpPortError::StaleBinding
    );
    tokio::time::timeout(DEADLINE, old_pre_emit.close())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(DEADLINE, old_pending.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        available_operations(&old_budget),
        7,
        "revoked old scope joins while its real emitted operation remains private"
    );

    // Reusing the current or retired Arc is not a fresh native registration:
    // install_tracker refuses a different occurrence and leaves successor intact.
    for (client, thread) in [
        (&successor.client, &successor.thread),
        (&old.client, &old.thread),
    ] {
        transport.bind(target().session_id, client.clone(), thread.clone());
        let still_current = transport.capture_acp_binding(&target().session_id).unwrap();
        assert!(still_current.tracker.same_owner(&successor.owner));
        assert_eq!(still_current.raw.thread(), successor.thread);
    }
    let mut new_scope = attach(&transport).await;
    new_scope.sender().send(prompt()).await.unwrap();
    let successor_id = successor.written_start().await;
    // Deliberately reuse the native turn spelling across different actual owners.
    old.ack(old_id, "reused-turn").await;
    old.incoming
        .send(old.delta("reused-turn", "OLD PAYLOAD MUST NOT LEAK"))
        .await
        .unwrap();
    old.complete("reused-turn").await;
    until(|| available_operations(&old_budget) == 8).await;
    successor.ack(successor_id, "reused-turn").await;
    successor
        .incoming
        .send(successor.delta("reused-turn", "successor-only"))
        .await
        .unwrap();
    let update = next(&mut new_scope).await;
    assert_eq!(
        update.value()["params"]["update"]["content"]["text"],
        "successor-only"
    );
    assert!(!update.raw_json().contains("OLD PAYLOAD"));
    assert!(!update.raw_json().contains("old-native-thread"));
    // A real write/read on the still-owned native connection proves closing the
    // retired ACP scopes did not disconnect it; this is only a fixture barrier.
    old.client
        .respond(json!("fixture-close-barrier"), json!({}))
        .await
        .unwrap();
    let barrier: Value = serde_json::from_str(&old.seen.recv().await.unwrap()).unwrap();
    assert_eq!(barrier["id"], "fixture-close-barrier");
    assert!(barrier.get("method").is_none());
    assert!(
        successor.seen.try_recv().is_err(),
        "old close does not touch successor or interrupt either native turn"
    );
    successor
        .incoming
        .send(successor.delta("reused-turn", "still-live-after-old-close"))
        .await
        .unwrap();
    assert_eq!(
        next(&mut new_scope).await.value()["params"]["update"]["content"]["text"],
        "still-live-after-old-close"
    );
    let mut pending = Box::pin(new_scope.recv());
    assert!(
        futures::poll!(&mut pending).is_pending(),
        "no adopted old terminal or start ACK response"
    );
    drop(pending);
    successor.complete("reused-turn").await;
    let completed = next(&mut new_scope).await;
    completed.validate_response_to(&prompt()).unwrap();
    assert_eq!(completed.value()["result"]["stopReason"], "end_turn");
    assert!(completed.raw_json().contains("successor-native-thread"));
    assert!(!completed.raw_json().contains("old-native-thread"));
    new_scope.close().await.unwrap();
    assert!(old.seen.try_recv().is_err());
    assert!(successor.seen.try_recv().is_err());
    old.finish().await;
    successor.finish().await;
}

#[tokio::test]
async fn queued_owned_payload_is_suppressed_after_actual_codex_registration_replacement() {
    let transport = CodexAppServerTransport::new();
    let mut old = Peer::published(&transport, "queued-old-native-thread").await;
    let old_state = private_state(&transport);
    let old_sender = Sender(old_state.clone());
    let mut old_receiver = Receiver(old_state.clone());
    old_sender.send(initialize()).await.unwrap();
    old_receiver.recv().await.unwrap().unwrap();
    assert!(old_state.queue.lock().unwrap().frames.is_empty());
    old_sender.send(prompt()).await.unwrap();
    let old_id = old.written_start().await;
    old.ack(old_id, "reused-owned-turn").await;
    old.incoming
        .send(old.delta(
            "reused-owned-turn",
            "BUFFERED OLD PAYLOAD MUST NOT DISCLOSE",
        ))
        .await
        .unwrap();
    // Establish a real ACK-correlated mapped update already waiting for the old
    // consumer. Do not call old recv or replace the registration before this.
    until(|| old_state.queue.lock().unwrap().frames.len() == 1).await;
    {
        let queue = old_state.queue.lock().unwrap();
        let queued = message(&queue.frames.front().unwrap().raw);
        assert_eq!(queued.method(), Some("session/update"));
        assert_eq!(
            queued.value()["params"]["update"]["content"]["text"],
            "BUFFERED OLD PAYLOAD MUST NOT DISCLOSE"
        );
        assert_eq!(
            queued.value()["params"]["update"]["_meta"]["nexus"]["codexNative"]["params"]["turnId"],
            "reused-owned-turn"
        );
    }
    assert_eq!(
        old.owner.active_turn_id(&old.thread).as_deref(),
        Some("reused-owned-turn")
    );
    assert_eq!(available_operations(&old_state.budget), 7);

    let mut successor = Peer::published(&transport, "queued-successor-native-thread").await;
    assert!(!Arc::ptr_eq(&old.client, &successor.client));
    assert!(!old.owner.same_owner(&successor.owner));
    assert!(old.owner.is_revoked());
    assert!(!successor.owner.is_revoked());
    assert_eq!(
        transport.bound_thread_id(&target().session_id).as_deref(),
        Some("queued-successor-native-thread")
    );
    assert_eq!(
        old_receiver.recv().await.err().unwrap(),
        AcpPortError::StaleBinding,
        "a real queued old payload must yield only stale, never a driver message"
    );
    assert_eq!(
        old_sender.send(prompt()).await,
        Err(AcpPortError::StaleBinding)
    );
    assert!(old.seen.try_recv().is_err());
    assert!(successor.seen.try_recv().is_err());

    let mut new_scope = attach(&transport).await;
    new_scope.sender().send(prompt()).await.unwrap();
    let successor_id = successor.written_start().await;
    successor.ack(successor_id, "reused-owned-turn").await;
    successor
        .incoming
        .send(successor.delta("reused-owned-turn", "successor-before-old-close"))
        .await
        .unwrap();
    assert_eq!(
        next(&mut new_scope).await.value()["params"]["update"]["content"]["text"],
        "successor-before-old-close"
    );
    tokio::time::timeout(DEADLINE, old_sender.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        old_state.queue.lock().unwrap().frames.is_empty(),
        "explicit old join releases its buffered payload"
    );
    assert_eq!(
        available_operations(&old_state.budget),
        7,
        "old native work remains private after attachment close"
    );
    assert!(
        old.seen.try_recv().is_err(),
        "old close neither retries nor interrupts"
    );
    assert!(
        successor.seen.try_recv().is_err(),
        "old close does not write to the successor"
    );
    successor
        .incoming
        .send(successor.delta("reused-owned-turn", "successor-after-old-close"))
        .await
        .unwrap();
    assert_eq!(
        next(&mut new_scope).await.value()["params"]["update"]["content"]["text"],
        "successor-after-old-close"
    );
    old.complete("reused-owned-turn").await;
    until(|| available_operations(&old_state.budget) == 8).await;
    let mut pending = Box::pin(new_scope.recv());
    assert!(
        futures::poll!(&mut pending).is_pending(),
        "neither old buffered payload nor old terminal is adopted by successor"
    );
    drop(pending);
    successor.complete("reused-owned-turn").await;
    let completed = next(&mut new_scope).await;
    completed.validate_response_to(&prompt()).unwrap();
    assert_eq!(completed.value()["result"]["stopReason"], "end_turn");
    assert!(completed
        .raw_json()
        .contains("queued-successor-native-thread"));
    assert!(!completed.raw_json().contains("BUFFERED OLD PAYLOAD"));
    assert!(!completed.raw_json().contains("queued-old-native-thread"));
    new_scope.close().await.unwrap();
    assert!(old.seen.try_recv().is_err());
    assert!(successor.seen.try_recv().is_err());
    old.finish().await;
    successor.finish().await;
}

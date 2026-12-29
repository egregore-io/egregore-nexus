//! Integration tests for T-118 / T-341 Slice 2A+2B + r3/r4 hardening (R1–R5):
//! - Active approval chrome vs historical scrollback above composer (R1)
//! - Advertised headed deadline enforcement & checkpoint-barrier expiry before write/handoff (R2)
//! - Unified state/journal/in-flight transactions across concurrent open-vs-settle & settle-vs-settle
//!   compactions, pre/post-write persistence errors, Detached refusal & verified reattachment, and
//!   Waiter handoff vs confirmed local PTY flush distinction (R3)
//! - Atomic `max_open = 1` admission, fail-closed over-cap reload, bounded JSONL line reading,
//!   strict single-record byte caps, retired `Opened` params, and bounded settled cache (R4)
//! - Bounded socket framing before allocation, broadcast lag resync, and authenticated slow-subscriber
//!   bounded shutdown (R5)
//! - Cross-layer `outcome: "cancelled"` -> `200 OK` with `resolvedBy: "lens"` alignment

#![cfg(unix)]

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, spawn_hook_decision_server_with_config, BrokerCheckpoint,
    DecisionReplyPayload, DecisionReplyResult, HeadedScreenSurface, HookDecisionBroker,
    HookDecisionBrokerConfig, HookDecisionEndpoint, HookDecisionServerConfig,
    PendingAcpRequestItem, ScreenApprovalTracker,
};
use nexus_contracts::acp::AcpMessage;
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_core::{
    DecisionCancelReason, DecisionLifecycleState, DetectedScreenApproval, HarnessMode,
    HookDecisionPort, HookPortError, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const APPROVAL_SCREEN_BASH: &str = r#"
  • Bash(cargo test --offline --token=SECRET_CMD_BODY_42)
    Command requires approval

  self needs approval for Bash
  ctrl+k approve · alt+j manage
"#;

const APPROVAL_SCREEN_EDIT: &str = r#"
  • Edit(src/main.rs)
    File edit requires approval

  pulse needs approval for Edit
  ctrl+k approve · alt+j manage
"#;

const IDLE_SCREEN: &str = concat!(
    "\n",
    "  Done.\n",
    "────────────────────────────────────────\n",
    "> \n",
    "────────────────────────────────────────\n",
);

struct MockAgySurface {
    screen: Mutex<String>,
    writes: Mutex<Vec<Vec<u8>>>,
}

impl MockAgySurface {
    fn new(initial: &str) -> Arc<Self> {
        Arc::new(Self {
            screen: Mutex::new(initial.to_string()),
            writes: Mutex::new(Vec::new()),
        })
    }

    fn set_screen(&self, text: &str) {
        *self.screen.lock().unwrap() = text.to_string();
    }

    fn take_writes(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.writes.lock().unwrap())
    }
}

impl HeadedScreenSurface for MockAgySurface {
    fn screen_contents(&self) -> String {
        self.screen.lock().unwrap().clone()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

fn detect_agy_approval_screen(screen: &str) -> Option<DetectedScreenApproval> {
    agy_screen_approval_detector().detect_screen_approval(screen)
}

fn new_agy_tracker(
    broker: Arc<HookDecisionBroker>,
    agent_id: String,
    session_id: String,
    runtime_id: String,
    surface: Arc<dyn HeadedScreenSurface>,
) -> ScreenApprovalTracker {
    ScreenApprovalTracker::new(
        broker,
        agent_id,
        session_id,
        runtime_id,
        surface,
        agy_screen_approval_detector(),
    )
}

trait AgyBrokerTestExt {
    async fn open_agy_screen_approval(
        &self,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenApproval,
        surface: Arc<dyn HeadedScreenSurface>,
        deadline_ms: Option<u64>,
    ) -> Result<PendingAcpRequestItem, HookPortError>;
}

impl AgyBrokerTestExt for HookDecisionBroker {
    async fn open_agy_screen_approval(
        &self,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenApproval,
        surface: Arc<dyn HeadedScreenSurface>,
        deadline_ms: Option<u64>,
    ) -> Result<PendingAcpRequestItem, HookPortError> {
        self.open_headed_screen_approval(
            agent_id,
            session_id,
            runtime_id,
            detected,
            surface,
            agy_screen_approval_detector(),
            deadline_ms,
        )
        .await
    }
}

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t118-slice2a-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

async fn subscribe_lens(
    endpoint: &HookDecisionEndpoint,
    session_id: Option<&str>,
) -> (
    BufReader<tokio::io::ReadHalf<UnixStream>>,
    tokio::io::WriteHalf<UnixStream>,
    Value,
) {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect hook decision socket");
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let req = json!({
        "token": endpoint.token,
        "op": "subscribe",
        "sessionId": session_id,
    });
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("snapshot timeout")
        .expect("read snapshot");
    let snapshot: Value = serde_json::from_str(&line).expect("parse snapshot JSON");
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    assert_eq!(snapshot["seq"], 0);
    (reader, write_half, snapshot)
}

async fn read_event(reader: &mut BufReader<tokio::io::ReadHalf<UnixStream>>) -> Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("event timeout")
        .expect("read event");
    serde_json::from_str(&line).expect("parse event JSON")
}

async fn send_socket_json(endpoint: &HookDecisionEndpoint, req: &Value) -> Value {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect socket");
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("response timeout")
        .expect("read response");
    serde_json::from_str(&line).expect("parse response JSON")
}

#[tokio::test]
async fn agy_approval_detects_once_records_first_emits_pinned_wire_and_applies_ctrl_k() {
    let dir = temp_state_dir("allow");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, snapshot) =
        subscribe_lens(server.endpoint(), Some("s_pulse")).await;
    assert_eq!(snapshot["items"].as_array().unwrap().len(), 0);

    // Poll 3 times on the exact same approval screen -> MUST emit EXACTLY ONCE and write ZERO PTY bytes.
    tracker.poll_once().await;
    tracker.poll_once().await;
    tracker.poll_once().await;
    assert!(
        surface.take_writes().is_empty(),
        "detection must NEVER auto-answer or write to PTY"
    );
    assert_eq!(broker.open_pending_for_session("s_pulse").len(), 1);

    // Record-first invariant: hook record must already be persisted and body-free.
    let records = broker.read_hook_records().expect("read hook records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event, "session/request_permission");
    assert!(!serde_json::to_string(&records)
        .unwrap()
        .contains("SECRET_CMD_BODY_42"));

    // Verify exact pinned Ezra/TH-163 `acp.request` wire envelope.
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "session/request_permission");
    assert_eq!(open_ev["agentId"], "a_pulse");
    assert_eq!(open_ev["sessionId"], "s_pulse");
    assert_eq!(open_ev["runtimeId"], "s_pulse");
    assert_eq!(open_ev["harness"], "agy");
    assert!(open_ev["streamIncarnation"].is_string());
    assert!(open_ev["seq"].as_u64().unwrap() >= 1);
    assert!(open_ev["createdAtMs"].as_u64().is_some());
    assert!(
        open_ev.get("deadlineAtMs").is_none(),
        "default agy ScreenApprovalTracker must be untimed (omit deadlineAtMs): {open_ev}"
    );
    assert!(
        open_ev.get("deadlineMs").is_none(),
        "default agy ScreenApprovalTracker must be untimed (omit deadlineMs): {open_ev}"
    );
    assert_eq!(broker.sweep_expired(), 0);
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // `params` must validate as 100% standard ACP v1 `session/request_permission`.
    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/request_permission",
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap())
        .expect("params must be valid standard ACP v1");

    // Lens clicks Approve (`allow_once`).
    let reply = broker
        .respond_from_lens(
            "s_pulse",
            &request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(settled) => {
            assert_eq!(settled.request_id, request_id);
            assert_eq!(settled.state, "settled");
            assert_eq!(settled.resolved_by, "lens");
            assert_eq!(settled.selected_option_id.as_deref(), Some("allow_once"));
        }
        other => panic!("expected Settled, got {other:?}"),
    }

    // Re-verified terminal write sent exactly Ctrl+K (0x0b) once!
    assert_eq!(surface.take_writes(), vec![vec![0x0b]]);

    // Live WS settlement event matches pinned contract.
    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");
    assert_eq!(settled_ev["selectedOptionId"], "allow_once");
    assert!(settled_ev["settledAtMs"].as_u64().is_some());

    // Body-free audit recorded exactly once with ResponseWrittenLocally for confirmed PTY write.
    let audits = broker.read_audit_records().expect("read audits");
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        DecisionLifecycleState::ResponseWrittenLocally
    );
    assert!(!serde_json::to_string(&audits)
        .unwrap()
        .contains("SECRET_CMD_BODY_42"));

    // R4: Settled `Opened` entry (and its command summary) is retired from pending_decisions.jsonl!
    let pending_disk =
        std::fs::read_to_string(dir.path().join("hook-decisions/pending_decisions.jsonl")).unwrap();
    assert!(
        !pending_disk.contains("SECRET_CMD_BODY_42"),
        "settled Opened params must be retired from pending journal: {pending_disk}"
    );

    // Prompt clears and a new distinct prompt appears -> re-arms!
    surface.set_screen(IDLE_SCREEN);
    tracker.poll_once().await;
    surface.set_screen(APPROVAL_SCREEN_EDIT);
    tracker.poll_once().await;
    let open_second_event = read_event(&mut lens_in).await;
    assert_eq!(open_second_event["t"], "acp.request");
    assert_ne!(open_second_event["requestId"], request_id);

    // Reject writes Esc (0x1b) once.
    let req2 = open_second_event["requestId"].as_str().unwrap().to_string();
    let reply2 = broker
        .respond_from_lens(
            "s_pulse",
            &req2,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "reject_once" }),
            },
        )
        .await;
    assert!(matches!(reply2, DecisionReplyResult::Settled(_)));
    assert_eq!(surface.take_writes(), vec![vec![0x1b]]);

    server.shutdown().await;
}

#[tokio::test]
async fn lens_cancelled_outcome_returns_200_with_resolved_by_lens_and_cancelled_audit() {
    let dir = temp_state_dir("lens-cancel-align");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some("s_pulse")).await;
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Lens submits `outcome: "cancelled"` over the Unix socket.
    let resp = send_socket_json(
        server.endpoint(),
        &json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_pulse",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_pulse",
                "method": "session/request_permission",
                "outcome": { "outcome": "cancelled" }
            }
        }),
    )
    .await;
    assert_eq!(resp["status"], 200);
    assert_eq!(resp["body"]["state"], "settled");
    assert_eq!(
        resp["body"]["resolvedBy"], "lens",
        "Lens-submitted cancelled outcome must return resolvedBy=\"lens\" matching Lens transport"
    );
    assert!(resp["body"].get("selectedOptionId").is_none());
    assert_eq!(surface.take_writes(), vec![vec![0x1b]]);

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");

    let audits = broker.read_audit_records().expect("read audits");
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].outcome_kind, "cancelled");
    assert_eq!(audits[0].cancel_reason, Some(DecisionCancelReason::Refused));
    assert_eq!(audits[0].answered_by, "lens");

    server.shutdown().await;
}

#[tokio::test]
async fn tui_first_answer_dismisses_pending_and_late_lens_reply_writes_zero_pty_bytes() {
    let dir = temp_state_dir("race");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some("s_pulse")).await;
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // TUI answers first: historical approval banner remains above ordinary composer (R1 counterexample).
    let historical_above_idle = format!("{APPROVAL_SCREEN_BASH}\n{IDLE_SCREEN}");
    surface.set_screen(&historical_above_idle);
    tracker.poll_once().await;

    let dismissed_ev = read_event(&mut lens_in).await;
    assert_eq!(dismissed_ev["t"], "acp.request.settled");
    assert_eq!(dismissed_ev["requestId"], request_id);
    assert_eq!(dismissed_ev["state"], "dismissed");
    assert_eq!(dismissed_ev["resolvedBy"], "tui");

    // Late Lens click gets AlreadySettled (409 Conflict equivalent) and writes ZERO bytes to PTY!
    let late = broker
        .respond_from_lens(
            "s_pulse",
            &request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match late {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.error, "already_settled");
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "tui");
        }
        other => panic!("expected AlreadySettled, got {other:?}"),
    }
    assert!(
        surface.take_writes().is_empty(),
        "late Lens click must NEVER write bytes to PTY after TUI answered"
    );
    assert_eq!(broker.read_audit_records().unwrap().len(), 1);

    // Pre-write check catches historical-above-composer even if tracker hasn't polled yet!
    surface.set_screen(APPROVAL_SCREEN_EDIT);
    tracker.poll_once().await;
    let open_second_event = read_event(&mut lens_in).await;
    let req2 = open_second_event["requestId"].as_str().unwrap().to_string();
    surface.set_screen(&format!("{APPROVAL_SCREEN_EDIT}\n{IDLE_SCREEN}"));
    let micro_race = broker
        .respond_from_lens(
            "s_pulse",
            &req2,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(micro_race, DecisionReplyResult::AlreadySettled(_)),
        "pre-write verification must reject historical approval above composer: {micro_race:?}"
    );
    assert!(
        surface.take_writes().is_empty(),
        "pre-write verification failure must write ZERO bytes to PTY"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn headed_deadline_expires_and_rejects_late_lens_reply_with_zero_pty_bytes() {
    let dir = temp_state_dir("r2-deadline");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server_with_config(
        broker.clone(),
        dir.path(),
        HookDecisionServerConfig {
            expiry_sweep_interval: Duration::from_millis(20),
            ..HookDecisionServerConfig::default()
        },
    )
    .expect("spawn server");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface.clone(),
    )
    .with_deadline_ms(30);

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some("s_pulse")).await;
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();
    assert_eq!(open_ev["deadlineMs"], 30);

    // Wait past the 30ms deadline while the exact same screen remains visible.
    let expired_ev = read_event(&mut lens_in).await;
    assert_eq!(expired_ev["t"], "acp.request.settled");
    assert_eq!(expired_ev["requestId"], request_id);
    assert_eq!(expired_ev["state"], "expired");
    assert_eq!(expired_ev["resolvedBy"], "timeout");
    assert!(broker.open_pending_for_session("s_pulse").is_empty());

    // Polling again on the unchanged screen MUST NOT immediately re-open the expired prompt.
    tracker.poll_once().await;
    assert!(broker.open_pending_for_session("s_pulse").is_empty());

    // Late Lens reply MUST be rejected with 409 already_settled (expired/timeout) and 0 PTY bytes.
    let resp = send_socket_json(
        server.endpoint(),
        &json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_pulse",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_pulse",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(resp["status"], 409);
    assert_eq!(resp["body"]["error"], "already_settled");
    assert_eq!(resp["body"]["state"], "expired");
    assert_eq!(resp["body"]["resolvedBy"], "timeout");
    assert!(
        surface.take_writes().is_empty(),
        "expired headed request must write ZERO PTY bytes"
    );

    // Also test immediate reply right after a 1ms budget without waiting for background sweep.
    let detected = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();
    let item2 = broker
        .open_agy_screen_approval(
            "a_pulse",
            "s_pulse",
            "s_pulse",
            &detected,
            surface.clone(),
            Some(1),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let late2 = broker
        .respond_from_lens(
            "s_pulse",
            &item2.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match late2 {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.state, "expired");
            assert_eq!(conflict.resolved_by, "timeout");
        }
        other => panic!("expected expired AlreadySettled, got {other:?}"),
    }
    assert!(surface.take_writes().is_empty());

    server.shutdown().await;
}

/// Bounded two-sided test checkpoint gate (never deadlocks even under heavy CPU contention).
struct CheckpointGate {
    arrived_tx: Mutex<Option<mpsc::Sender<()>>>,
    arrived_rx: Mutex<mpsc::Receiver<()>>,
    release_tx: Mutex<Option<mpsc::Sender<()>>>,
    release_rx: Mutex<mpsc::Receiver<()>>,
}

impl CheckpointGate {
    fn new() -> Arc<Self> {
        let (arrived_tx, arrived_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        Arc::new(Self {
            arrived_tx: Mutex::new(Some(arrived_tx)),
            arrived_rx: Mutex::new(arrived_rx),
            release_tx: Mutex::new(Some(release_tx)),
            release_rx: Mutex::new(release_rx),
        })
    }

    /// Called by the broker checkpoint hook: signals arrival and waits boundedly for release.
    fn pause(&self) {
        if let Some(tx) = self.arrived_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let _ = self
            .release_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5));
    }

    fn wait_arrived(&self, label: &str) {
        self.arrived_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("timed out waiting for checkpoint `{label}`: {e}"));
    }

    fn release(&self) {
        if let Some(tx) = self.release_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkpoint_barrier_expiry_across_write_intended_produces_zero_pty_and_zero_selected_waiter_handoffs(
) {
    // 1. Headed agy: reply enters BEFORE deadline, pauses AFTER durable WriteIntended fsync,
    //    deadline elapses while waiting, then resumes -> ZERO PTY bytes, AlreadySettled(expired).
    {
        let dir = temp_state_dir("r2-barrier-pty-after");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let det = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let item = broker
            .open_agy_screen_approval(
                "a_pulse",
                "s_pulse",
                "s_pulse",
                &det,
                surface.clone(),
                Some(300),
            )
            .await
            .unwrap();

        let gate = CheckpointGate::new();
        let target_id = item.request_id.clone();
        let gate_c = gate.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite
                && req_id == target_id
            {
                gate_c.pause();
            }
        })));

        let b_reply = broker.clone();
        let req_id = item.request_id.clone();
        let reply_handle = tokio::spawn(async move {
            b_reply
                .respond_from_lens(
                    "s_pulse",
                    &req_id,
                    DecisionReplyPayload::Permission {
                        runtime_id: "s_pulse".to_string(),
                        outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                    },
                )
                .await
        });

        // Wait until reply has fsynced WriteIntended and is parked right before external write.
        gate.wait_arrived("pty AfterWriteIntendedBeforeExternalWrite");
        // Cross advertised 300ms deadline while parked.
        tokio::time::sleep(Duration::from_millis(360)).await;
        gate.release();

        let res = reply_handle.await.unwrap();
        broker.set_checkpoint_hook(None);
        match res {
            DecisionReplyResult::AlreadySettled(conflict) => {
                assert_eq!(conflict.state, "expired");
                assert_eq!(conflict.resolved_by, "timeout");
            }
            other => panic!("expected expired AlreadySettled after checkpoint wait, got {other:?}"),
        }
        assert!(
            surface.take_writes().is_empty(),
            "expiry across WriteIntended checkpoint MUST write ZERO PTY bytes"
        );
    }

    // 2. Headed agy: reply pauses at BeforeWriteIntendedLock while periodic sweep expires the
    //    in-flight pre-write entry -> ZERO PTY bytes, AlreadySettled(expired).
    {
        let dir = temp_state_dir("r2-barrier-pty-sweep");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let det = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let item = broker
            .open_agy_screen_approval(
                "a_pulse",
                "s_pulse",
                "s_pulse",
                &det,
                surface.clone(),
                Some(300),
            )
            .await
            .unwrap();

        let gate = CheckpointGate::new();
        let target_id = item.request_id.clone();
        let gate_c = gate.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::BeforeWriteIntendedLock && req_id == target_id {
                gate_c.pause();
            }
        })));

        let b_reply = broker.clone();
        let req_id = item.request_id.clone();
        let reply_handle = tokio::spawn(async move {
            b_reply
                .respond_from_lens(
                    "s_pulse",
                    &req_id,
                    DecisionReplyPayload::Permission {
                        runtime_id: "s_pulse".to_string(),
                        outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                    },
                )
                .await
        });

        gate.wait_arrived("pty BeforeWriteIntendedLock");
        tokio::time::sleep(Duration::from_millis(360)).await;
        // Sweep safely cancels the pre-write in-flight entry while reply is waiting on io_lock!
        assert_eq!(broker.sweep_expired(), 1);
        gate.release();

        let res = reply_handle.await.unwrap();
        broker.set_checkpoint_hook(None);
        match res {
            DecisionReplyResult::AlreadySettled(conflict) => {
                assert_eq!(conflict.state, "expired");
                assert_eq!(conflict.resolved_by, "timeout");
            }
            other => panic!("expected expired AlreadySettled via sweep, got {other:?}"),
        }
        assert!(surface.take_writes().is_empty());
    }

    // 3. Blocking Waiter (`HookDecisionPort::request_permission`): deadline crosses while reply is
    //    parked after WriteIntended -> ZERO selected waiter handoffs!
    {
        let dir = temp_state_dir("r2-barrier-waiter");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let req = PermissionRequestRecord {
            request_id: "req_r2_waiter".to_string(),
            session_id: "s_waiter_r2".to_string(),
            runtime_id: "s_waiter_r2".to_string(),
            harness: "agy".to_string(),
            mode: HarnessMode::HeadlessAcp,
            tool_call_id: "tc_r2".to_string(),
            tool_title: Some("Bash".to_string()),
            options: vec![PermissionOptionSpec {
                option_id: "allow_once".to_string(),
                name: "Allow".to_string(),
                kind: PermissionOptionKindSpec::AllowOnce,
            }],
            deadline_ms: Some(300),
            raw_input: None,
        };

        let gate = CheckpointGate::new();
        let gate_c = gate.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite
                && req_id == "req_r2_waiter"
            {
                gate_c.pause();
            }
        })));

        let bw = broker.clone();
        let waiter_task = tokio::spawn(async move { bw.request_permission(req).await });
        let wait_open = tokio::time::Instant::now() + Duration::from_secs(2);
        while broker.open_pending_for_session("s_waiter_r2").is_empty() {
            assert!(tokio::time::Instant::now() < wait_open);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let br = broker.clone();
        let reply_task = tokio::spawn(async move {
            br.respond_from_lens(
                "s_waiter_r2",
                "req_r2_waiter",
                DecisionReplyPayload::Permission {
                    runtime_id: "s_waiter_r2".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await
        });

        gate.wait_arrived("waiter AfterWriteIntendedBeforeExternalWrite");
        tokio::time::sleep(Duration::from_millis(360)).await;
        gate.release();

        let reply_res = reply_task.await.unwrap();
        let waiter_res = waiter_task.await.unwrap();
        broker.set_checkpoint_hook(None);

        match reply_res {
            DecisionReplyResult::AlreadySettled(conflict) => {
                assert_eq!(conflict.state, "expired");
                assert_eq!(conflict.resolved_by, "timeout");
            }
            other => panic!("expected expired AlreadySettled on waiter reply, got {other:?}"),
        }
        assert!(
            !matches!(waiter_res, Ok(PermissionDecisionOutcome::Selected { .. })),
            "expired waiter request MUST produce ZERO selected waiter handoffs; got {waiter_res:?}"
        );
    }
}

#[tokio::test]
async fn pending_agy_request_survives_daemon_restart_refuses_detached_and_reattaches_verified_live()
{
    let dir = temp_state_dir("restart");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);

    // Boot 1: detect & persist pending request, then drop broker (simulating daemon restart).
    let request_id = {
        let broker1 = HookDecisionBroker::open(dir.path()).expect("open broker 1");
        let mut tracker1 = new_agy_tracker(
            broker1.clone(),
            "a_pulse".to_string(),
            "s_pulse".to_string(),
            "s_pulse".to_string(),
            surface.clone(),
        );
        tracker1.poll_once().await;
        let open = broker1.open_pending_for_session("s_pulse");
        assert_eq!(open.len(), 1);
        open[0].request_id.clone()
    };

    // Boot 2: reload broker from durable store (daemon restart).
    let broker2 = HookDecisionBroker::open(dir.path()).expect("reload broker 2");
    assert_eq!(broker2.open_pending_for_session("s_pulse").len(), 1);
    let server2 = spawn_hook_decision_server(broker2.clone(), dir.path()).expect("spawn server 2");

    // Fresh Lens subscriber connects (Lens restart) -> receives `acp.requests.snapshot` with item!
    let (_lens_in, _lens_out, snapshot) = subscribe_lens(server2.endpoint(), Some("s_pulse")).await;
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    assert_eq!(snapshot["seq"], 0);
    let items = snapshot["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["requestId"], request_id);
    assert_eq!(items[0]["harness"], "agy");
    assert_eq!(items[0]["method"], "session/request_permission");

    // R3: Replying while STILL Detached MUST NOT falsely return 200/settled!
    let detached_resp = send_socket_json(
        server2.endpoint(),
        &json!({
            "token": server2.endpoint().token,
            "op": "respond",
            "sessionId": "s_pulse",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_pulse",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(
        detached_resp["status"], 503,
        "Detached restored request must never claim 200/settled: {detached_resp}"
    );
    assert_eq!(detached_resp["body"]["error"], "request_detached");
    assert_eq!(detached_resp["body"]["state"], "dismissed");
    assert_eq!(detached_resp["body"]["resolvedBy"], "cancelled");
    assert!(surface.take_writes().is_empty());
    server2.shutdown().await;

    // Boot 3: verify live tracker reattachment rebinds the exact restored UUID instead of
    // duplicating it, and THEN allows real PTY answer-back.
    let dir_rebind = temp_state_dir("rebind");
    let surface_rebind = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let req_rebind = {
        let b1 = HookDecisionBroker::open(dir_rebind.path()).unwrap();
        let mut t1 = new_agy_tracker(
            b1.clone(),
            "a_pulse".to_string(),
            "s_pulse".to_string(),
            "s_pulse".to_string(),
            surface_rebind.clone(),
        );
        t1.poll_once().await;
        b1.open_pending_for_session("s_pulse")[0].request_id.clone()
    };
    let b2 = HookDecisionBroker::open(dir_rebind.path()).unwrap();
    let mut t2 = new_agy_tracker(
        b2.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface_rebind.clone(),
    );
    t2.poll_once().await;
    let open_after_rebind = b2.open_pending_for_session("s_pulse");
    assert_eq!(
        open_after_rebind.len(),
        1,
        "rebind must NOT open a duplicate UUID"
    );
    assert_eq!(open_after_rebind[0].request_id, req_rebind);

    let reply = b2
        .respond_from_lens(
            "s_pulse",
            &req_rebind,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply, DecisionReplyResult::Settled(_)));
    assert_eq!(surface_rebind.take_writes(), vec![vec![0x0b]]);
}

#[cfg(unix)]
#[tokio::test]
async fn persistence_errors_fail_visibly_and_waiter_handoff_stays_write_authorized() {
    use std::os::unix::fs::PermissionsExt as _;

    // 1. Pre-write persistence failure (read-only pending_decisions.jsonl) -> ZERO PTY bytes,
    //    returns PersistenceFailed (never 200/settled), AND preserves B's ownership in `open`
    //    across storage recovery, another request A's compaction, unchanged tracker polls,
    //    broker replacement, and subsequent single-write settlement (N1 regression).
    let dir_pre = temp_state_dir("r3-pre-write-fail");
    let broker_pre = HookDecisionBroker::open(dir_pre.path()).unwrap();
    let surface_a = MockAgySurface::new(APPROVAL_SCREEN_EDIT);
    let det_a = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();
    let item_a = broker_pre
        .open_agy_screen_approval(
            "a_other",
            "s_other",
            "s_other",
            &det_a,
            surface_a.clone(),
            Some(60_000),
        )
        .await
        .unwrap();

    let surface_pre = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker_pre = new_agy_tracker(
        broker_pre.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface_pre.clone(),
    );
    tracker_pre.poll_once().await;
    let req_pre = broker_pre.open_pending_for_session("s_pulse")[0]
        .request_id
        .clone();

    let pending_file_pre = dir_pre
        .path()
        .join("hook-decisions/pending_decisions.jsonl");
    std::fs::set_permissions(&pending_file_pre, std::fs::Permissions::from_mode(0o400)).unwrap();
    let res_pre = broker_pre
        .respond_from_lens(
            "s_pulse",
            &req_pre,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    std::fs::set_permissions(&pending_file_pre, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        matches!(res_pre, DecisionReplyResult::PersistenceFailed { .. }),
        "unwritable pre-write journal must fail visibly: {res_pre:?}"
    );
    assert!(
        surface_pre.take_writes().is_empty(),
        "failed pre-write journal MUST write ZERO PTY bytes"
    );

    // Storage recovered -> settle A (forcing atomic compaction of pending_decisions.jsonl).
    let res_a = broker_pre
        .respond_from_lens(
            "s_other",
            &item_a.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_other".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(res_a, DecisionReplyResult::Settled(_)));
    assert_eq!(surface_a.take_writes(), vec![vec![0x0b]]);

    // N1: B MUST still be owned in `open_pending_all()` AND retained in `pending_decisions.jsonl`!
    let open_after_a = broker_pre.open_pending_all();
    assert_eq!(
        open_after_a.len(),
        1,
        "N1: failed pre-write checkpoint must keep B owned across A's compaction; open={open_after_a:?}"
    );
    assert_eq!(open_after_a[0].request_id, req_pre);
    let pending_after_a = std::fs::read_to_string(&pending_file_pre).unwrap();
    assert!(
        pending_after_a.contains(&req_pre) && pending_after_a.contains(r#""kind":"opened""#),
        "N1: B's durable Opened row must survive A's compaction: {pending_after_a}"
    );

    // Poll B's unchanged tracker -> no duplicate open, B stays tracked & actionable.
    tracker_pre.poll_once().await;
    assert_eq!(broker_pre.open_pending_for_session("s_pulse").len(), 1);
    assert_eq!(
        broker_pre.open_pending_for_session("s_pulse")[0].request_id,
        req_pre
    );
    assert!(surface_pre.take_writes().is_empty());

    // Broker replacement against a snapshot of the state dir -> B reloads as actionable pending!
    let reload_dir = temp_state_dir("r3-pre-write-reload-copy");
    std::fs::create_dir_all(reload_dir.path().join("hook-decisions")).unwrap();
    for name in [
        "hook_records.jsonl",
        "pending_decisions.jsonl",
        "decision_audit.jsonl",
    ] {
        let src = dir_pre.path().join("hook-decisions").join(name);
        if src.exists() {
            std::fs::copy(&src, reload_dir.path().join("hook-decisions").join(name)).unwrap();
        }
    }
    let reloaded_pre = HookDecisionBroker::open(reload_dir.path()).unwrap();
    let reloaded_open = reloaded_pre.open_pending_for_session("s_pulse");
    assert_eq!(
        reloaded_open.len(),
        1,
        "N1: B must reload as an actionable pending request after broker replacement"
    );
    assert_eq!(reloaded_open[0].request_id, req_pre);

    // Answering B on the live broker after recovery writes Ctrl+K ONCE, settles with 1 audit for B,
    // and rejects any duplicate second reply with 409 already_settled (zero duplicate writes).
    let res_b_ok = broker_pre
        .respond_from_lens(
            "s_pulse",
            &req_pre,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(res_b_ok, DecisionReplyResult::Settled(_)),
        "recovered B must settle cleanly after storage recovers: {res_b_ok:?}"
    );
    assert_eq!(surface_pre.take_writes(), vec![vec![0x0b]]);
    let b_audits: Vec<_> = broker_pre
        .read_audit_records()
        .unwrap()
        .into_iter()
        .filter(|a| a.request_id == req_pre)
        .collect();
    assert_eq!(b_audits.len(), 1);
    let res_b_dup = broker_pre
        .respond_from_lens(
            "s_pulse",
            &req_pre,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(res_b_dup, DecisionReplyResult::AlreadySettled(_)));
    assert!(surface_pre.take_writes().is_empty());

    // 2. Post-write persistence failure (dir 0500 so WriteIntended appends to writable file,
    //    PTY writes 0x0b, then post-write persistence fails) -> returns PersistenceFailed with
    //    state="delivery_unknown" (NEVER 200/settled), and restart reloads as delivery_unknown!
    let dir_post = temp_state_dir("r3-post-write-fail");
    let broker_post = HookDecisionBroker::open(dir_post.path()).unwrap();
    let surface_post = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker_post = new_agy_tracker(
        broker_post.clone(),
        "a_pulse".to_string(),
        "s_pulse".to_string(),
        "s_pulse".to_string(),
        surface_post.clone(),
    );
    tracker_post.poll_once().await;
    let req_post = broker_post.open_pending_for_session("s_pulse")[0]
        .request_id
        .clone();

    let hook_dir_post = dir_post.path().join("hook-decisions");
    std::fs::set_permissions(&hook_dir_post, std::fs::Permissions::from_mode(0o500)).unwrap();
    let res_post = broker_post
        .respond_from_lens(
            "s_pulse",
            &req_post,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    std::fs::set_permissions(&hook_dir_post, std::fs::Permissions::from_mode(0o700)).unwrap();
    match res_post {
        DecisionReplyResult::PersistenceFailed { state, .. } => {
            assert_eq!(state, "delivery_unknown");
        }
        other => panic!("expected post-write PersistenceFailed(delivery_unknown), got {other:?}"),
    }
    assert_eq!(surface_post.take_writes(), vec![vec![0x0b]]);

    // Reopen after crash/post-write failure: WriteIntended guarantees it is NOT resurrected as open!
    let reopened = HookDecisionBroker::open(dir_post.path()).unwrap();
    assert!(
        reopened.open_pending_for_session("s_pulse").is_empty(),
        "unfinished WriteIntended transition must NEVER be replayed as open on restart"
    );
    let retry = reopened
        .respond_from_lens(
            "s_pulse",
            &req_post,
            DecisionReplyPayload::Permission {
                runtime_id: "s_pulse".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match retry {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.state, "delivery_unknown");
        }
        other => panic!("expected AlreadySettled(delivery_unknown) on reopen, got {other:?}"),
    }

    // 3. Waiter handoff vs confirmed local PTY flush distinction (R3).
    let dir_waiter = temp_state_dir("r3-waiter-handoff");
    let broker_w = HookDecisionBroker::open(dir_waiter.path()).unwrap();
    let req_w = PermissionRequestRecord {
        request_id: "req_waiter_1".to_string(),
        session_id: "s_waiter".to_string(),
        runtime_id: "s_waiter".to_string(),
        harness: "agy".to_string(),
        mode: HarnessMode::HeadlessAcp,
        tool_call_id: "tc_1".to_string(),
        tool_title: Some("Bash".to_string()),
        options: vec![PermissionOptionSpec {
            option_id: "allow_once".to_string(),
            name: "Allow".to_string(),
            kind: PermissionOptionKindSpec::AllowOnce,
        }],
        deadline_ms: Some(5_000),
        raw_input: None,
    };
    let bw = broker_w.clone();
    let waiter_task = tokio::spawn(async move { bw.request_permission(req_w).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while broker_w.open_pending_for_session("s_waiter").is_empty() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let reply_w = broker_w
        .respond_from_lens(
            "s_waiter",
            "req_waiter_1",
            DecisionReplyPayload::Permission {
                runtime_id: "s_waiter".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply_w, DecisionReplyResult::Settled(_)));
    let outcome_w = waiter_task.await.unwrap().expect("waiter receives outcome");
    assert!(matches!(
        outcome_w,
        PermissionDecisionOutcome::Selected { .. }
    ));
    let audits_w = broker_w.read_audit_records().unwrap();
    assert_eq!(audits_w.len(), 1);
    assert_eq!(
        audits_w[0].state,
        DecisionLifecycleState::WriteAuthorized,
        "oneshot waiter handoff must NOT claim ResponseWrittenLocally before native transport flush"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_open_vs_settle_and_settle_vs_settle_preserve_durable_state_across_restart() {
    // Part 1: Concurrent `open(C)` vs `settle(A)` synchronized via deterministic barrier right
    // before acquiring `io_lock`, followed by broker replacement: EVERY accepted open survives!
    {
        let dir = temp_state_dir("r3-open-vs-settle");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surf_a = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let surf_c = MockAgySurface::new(APPROVAL_SCREEN_EDIT);
        let det_a = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let det_c = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();

        let item_a = broker
            .open_agy_screen_approval("a_1", "s_a", "s_a", &det_a, surf_a.clone(), Some(10_000))
            .await
            .unwrap();

        let settle_gate = CheckpointGate::new();
        let open_gate = CheckpointGate::new();
        let req_a_id = item_a.request_id.clone();
        let sg = settle_gate.clone();
        let og = open_gate.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::BeforeFinalSettlementLock && req_id == req_a_id {
                sg.pause();
            } else if point == BrokerCheckpoint::BeforeOpenLock {
                og.pause();
            }
        })));

        let b1 = broker.clone();
        let req_a = item_a.request_id.clone();
        let settle_a = tokio::spawn(async move {
            b1.respond_from_lens(
                "s_a",
                &req_a,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_a".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await
        });

        let b2 = broker.clone();
        let open_c = tokio::spawn(async move {
            b2.open_agy_screen_approval("a_2", "s_c", "s_c", &det_c, surf_c.clone(), Some(10_000))
                .await
        });

        settle_gate.wait_arrived("settle A BeforeFinalSettlementLock");
        open_gate.wait_arrived("open C BeforeOpenLock");
        settle_gate.release();
        open_gate.release();

        let res_a = settle_a.await.unwrap();
        let item_c = open_c.await.unwrap().expect("concurrent open C succeeds");
        broker.set_checkpoint_hook(None);
        assert!(matches!(res_a, DecisionReplyResult::Settled(_)));
        assert_eq!(surf_a.take_writes(), vec![vec![0x0b]]);

        // Broker replacement: C MUST still be durably open and A MUST remain settled!
        drop(broker);
        let reloaded = HookDecisionBroker::open(dir.path()).unwrap();
        let open_c_reloaded = reloaded.open_pending_for_session("s_c");
        assert_eq!(
            open_c_reloaded.len(),
            1,
            "accepted open C must survive concurrent settlement compaction across daemon restart"
        );
        assert_eq!(open_c_reloaded[0].request_id, item_c.request_id);
        let retry_a = reloaded
            .respond_from_lens(
                "s_a",
                &item_a.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_a".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        assert!(matches!(retry_a, DecisionReplyResult::AlreadySettled(_)));
    }

    // Part 2: Concurrent `settle(B)` (holds durable `WriteIntended` in-flight after PTY write)
    // while `settle(A)` runs atomic journal compaction, followed by crash/broker replacement:
    // B's `WriteIntended` unknown disposition MUST survive A's compaction with ZERO duplicate writes!
    {
        let dir = temp_state_dir("r3-settle-vs-settle");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surf_a = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let surf_b = MockAgySurface::new(APPROVAL_SCREEN_EDIT);
        let det_a = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let det_b = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();

        let item_a = broker
            .open_agy_screen_approval("a_1", "s_a", "s_a", &det_a, surf_a.clone(), Some(10_000))
            .await
            .unwrap();
        let item_b = broker
            .open_agy_screen_approval("a_2", "s_b", "s_b", &det_b, surf_b.clone(), Some(10_000))
            .await
            .unwrap();

        let gate_b = CheckpointGate::new();
        let req_b_id = item_b.request_id.clone();
        let gate_b_c = gate_b.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::BeforeFinalSettlementLock && req_id == req_b_id {
                gate_b_c.pause();
            }
        })));

        let br_b = broker.clone();
        let req_b = item_b.request_id.clone();
        let settle_b = tokio::spawn(async move {
            br_b.respond_from_lens(
                "s_b",
                &req_b,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_b".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await
        });

        // Wait until Reply B has fsynced `WriteIntended`, written its single Ctrl+K to surf_b,
        // and parked right before final settlement compaction!
        gate_b.wait_arrived("settle B BeforeFinalSettlementLock");
        assert_eq!(surf_b.take_writes(), vec![vec![0x0b]]);

        // While B is in-flight, settle A (triggering full atomic pending journal compaction!).
        let res_a = broker
            .respond_from_lens(
                "s_a",
                &item_a.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_a".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        assert!(matches!(res_a, DecisionReplyResult::Settled(_)));
        assert_eq!(surf_a.take_writes(), vec![vec![0x0b]]);

        // Snapshot disk state RIGHT NOW (simulating daemon crash immediately after A compacted
        // and BEFORE B runs final settlement!).
        let crash_dir = temp_state_dir("r3-settle-crash-copy");
        std::fs::create_dir_all(crash_dir.path().join("hook-decisions")).unwrap();
        for name in [
            "hook_records.jsonl",
            "pending_decisions.jsonl",
            "decision_audit.jsonl",
        ] {
            let src = dir.path().join("hook-decisions").join(name);
            if src.exists() {
                std::fs::copy(&src, crash_dir.path().join("hook-decisions").join(name)).unwrap();
            }
        }
        let pending_after_a = std::fs::read_to_string(
            crash_dir
                .path()
                .join("hook-decisions/pending_decisions.jsonl"),
        )
        .unwrap();
        assert!(
            pending_after_a.contains("write_intended")
                && pending_after_a.contains(&item_b.request_id),
            "A's compaction MUST preserve in-flight B's WriteIntended marker: {pending_after_a}"
        );

        // Reload from crash snapshot: B MUST recover truthfully as `delivery_unknown` (NOT open),
        // and A MUST recover as `settled`, with ZERO duplicate writes!
        let crashed_reloaded = HookDecisionBroker::open(crash_dir.path()).unwrap();
        assert!(
            crashed_reloaded.open_pending_all().is_empty(),
            "in-flight B with WriteIntended must NOT reopen as pending after crash"
        );
        let retry_b = crashed_reloaded
            .respond_from_lens(
                "s_b",
                &item_b.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_b".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        match retry_b {
            DecisionReplyResult::AlreadySettled(conflict) => {
                assert_eq!(conflict.state, "delivery_unknown");
            }
            other => panic!("expected delivery_unknown on crash reload of B, got {other:?}"),
        }

        // Now release B on the live broker and verify normal completion writes ZERO extra bytes.
        gate_b.release();
        let res_b = settle_b.await.unwrap();
        broker.set_checkpoint_hook(None);
        assert!(matches!(res_b, DecisionReplyResult::Settled(_)));
        assert!(
            surf_b.take_writes().is_empty(),
            "B must NEVER perform a duplicate terminal write"
        );
    }
}

#[tokio::test]
async fn journals_and_settled_cache_stay_strictly_bounded() {
    let dir = temp_state_dir("r4-bounded");
    let cfg = HookDecisionBrokerConfig {
        max_settled_entries: 6,
        max_open_entries: 16,
        max_hook_records_entries: 6,
        max_hook_records_bytes: 64 * 1024,
        max_audit_records_entries: 6,
        max_audit_records_bytes: 64 * 1024,
        broadcast_capacity: 32,
    };
    let broker = HookDecisionBroker::open_with_config(dir.path(), cfg).expect("open broker");
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);

    for i in 0..15 {
        let screen = format!(
            "  • Bash(echo bounded-{i} --secret=SECRET_BOUNDED_{i})\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n"
        );
        surface.set_screen(&screen);
        let detected = detect_agy_approval_screen(&screen).unwrap();
        let item = broker
            .open_agy_screen_approval(
                "a_pulse",
                "s_pulse",
                "s_pulse",
                &detected,
                surface.clone(),
                Some(5_000),
            )
            .await
            .unwrap();
        let reply = broker
            .respond_from_lens(
                "s_pulse",
                &item.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: "s_pulse".to_string(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        assert!(matches!(reply, DecisionReplyResult::Settled(_)));
    }

    assert!(broker.settled_cache_len() <= 6);
    assert!(broker.read_hook_records().unwrap().len() <= 6);
    assert!(broker.read_audit_records().unwrap().len() <= 6);

    let pending_raw =
        std::fs::read_to_string(dir.path().join("hook-decisions/pending_decisions.jsonl")).unwrap();
    let pending_lines: Vec<&str> = pending_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    assert!(
        pending_lines.len() <= 6,
        "compacted pending journal must stay bounded (got {} lines)",
        pending_lines.len()
    );
    assert!(
        !pending_raw.contains("SECRET_BOUNDED_"),
        "settled Opened params must be purged from pending_decisions.jsonl"
    );

    // Reloading with the same bounds preserves strict caps.
    let reloaded = HookDecisionBroker::open_with_config(dir.path(), cfg).unwrap();
    assert!(reloaded.settled_cache_len() <= 6);
    assert!(reloaded.read_hook_records().unwrap().len() <= 6);
    assert!(reloaded.read_audit_records().unwrap().len() <= 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_max_open_one_over_cap_reload_bounded_line_and_strict_single_record_byte_cap() {
    // 1. Concurrent `max_open = 1`: two simultaneous valid admissions -> strictly 1 succeeds,
    //    1 rejected, AND in-flight entry still counts toward `max_open = 1`.
    {
        let dir = temp_state_dir("r4-max-open-1");
        let cfg = HookDecisionBrokerConfig {
            max_open_entries: 1,
            ..HookDecisionBrokerConfig::default()
        };
        let broker = HookDecisionBroker::open_with_config(dir.path(), cfg).unwrap();
        let surf1 = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let surf2 = MockAgySurface::new(APPROVAL_SCREEN_EDIT);
        let det1 = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let det2 = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();

        let gate1 = CheckpointGate::new();
        let gate2 = CheckpointGate::new();
        let g1_c = gate1.clone();
        let g2_c = gate2.clone();
        let seen_first = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sf = seen_first.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, _| {
            if point == BrokerCheckpoint::BeforeOpenLock {
                if !sf.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    g1_c.pause();
                } else {
                    g2_c.pause();
                }
            }
        })));

        let br1 = broker.clone();
        let br2 = broker.clone();
        let t1 = tokio::spawn(async move {
            br1.open_agy_screen_approval("a1", "s1", "s1", &det1, surf1, Some(10_000))
                .await
        });
        let t2 = tokio::spawn(async move {
            br2.open_agy_screen_approval("a2", "s2", "s2", &det2, surf2, Some(10_000))
                .await
        });
        gate1.wait_arrived("concurrent max_open=1 thread 1");
        gate2.wait_arrived("concurrent max_open=1 thread 2");
        gate1.release();
        gate2.release();
        let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
        broker.set_checkpoint_hook(None);

        let ok_count = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
        let err_count = usize::from(matches!(r1, Err(HookPortError::DecisionUnavailable(_))))
            + usize::from(matches!(r2, Err(HookPortError::DecisionUnavailable(_))));
        assert_eq!(ok_count, 1, "max_open=1 must admit strictly 1 request");
        assert_eq!(
            err_count, 1,
            "max_open=1 must reject the concurrent 2nd request"
        );
        assert_eq!(broker.open_pending_all().len(), 1);

        // While the admitted request is in-flight (not yet settled), a new open MUST STILL be rejected!
        let admitted = r1.or(r2).unwrap();
        let inflight_gate = CheckpointGate::new();
        let ig_c = inflight_gate.clone();
        let target_id = admitted.request_id.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |point, req_id| {
            if point == BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite
                && req_id == target_id
            {
                ig_c.pause();
            }
        })));

        let br_reply = broker.clone();
        let sid = admitted.session_id.clone();
        let rid = admitted.request_id.clone();
        let reply_task = tokio::spawn(async move {
            br_reply
                .respond_from_lens(
                    &sid,
                    &rid,
                    DecisionReplyPayload::Permission {
                        runtime_id: sid.clone(),
                        outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                    },
                )
                .await
        });

        inflight_gate.wait_arrived("in-flight max_open=1");
        let det3 = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let surf3 = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let while_inflight = broker
            .open_agy_screen_approval("a3", "s3", "s3", &det3, surf3, Some(10_000))
            .await;
        assert!(
            matches!(while_inflight, Err(HookPortError::DecisionUnavailable(_))),
            "in-flight obligation must stay counted against max_open_entries: {while_inflight:?}"
        );
        inflight_gate.release();
        let _ = reply_task.await.unwrap();
        broker.set_checkpoint_hook(None);
    }

    // 2. Fail-closed over-cap reload without silently dropping accepted obligations.
    {
        let dir = temp_state_dir("r4-over-cap-reload");
        let wide_cfg = HookDecisionBrokerConfig {
            max_open_entries: 4,
            ..HookDecisionBrokerConfig::default()
        };
        let broker = HookDecisionBroker::open_with_config(dir.path(), wide_cfg).unwrap();
        let surf = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let det1 = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let det2 = detect_agy_approval_screen(APPROVAL_SCREEN_EDIT).unwrap();
        broker
            .open_agy_screen_approval("a1", "s1", "s1", &det1, surf.clone(), Some(60_000))
            .await
            .unwrap();
        broker
            .open_agy_screen_approval("a2", "s2", "s2", &det2, surf.clone(), Some(60_000))
            .await
            .unwrap();
        drop(broker);

        let pending_path = dir.path().join("hook-decisions/pending_decisions.jsonl");
        let bytes_before = std::fs::read(&pending_path).unwrap();

        let tight_cfg = HookDecisionBrokerConfig {
            max_open_entries: 1,
            ..HookDecisionBrokerConfig::default()
        };
        let err = HookDecisionBroker::open_with_config(dir.path(), tight_cfg)
            .err()
            .expect("over-cap reload with 2 unexpired obligations MUST fail closed");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let bytes_after = std::fs::read(&pending_path).unwrap();
        assert_eq!(
            bytes_before, bytes_after,
            "fail-closed over-cap reload must leave pending journal untouched on disk"
        );
    }

    // 3. Oversized JSONL line in pending_decisions.jsonl rejected on reload before unbounded read.
    {
        let dir = temp_state_dir("r4-oversized-reload-line");
        let hook_dir = dir.path().join("hook-decisions");
        std::fs::create_dir_all(&hook_dir).unwrap();
        let huge_line = format!("{{\"kind\":\"{}\"}}\n", "X".repeat(70 * 1024));
        std::fs::write(hook_dir.join("pending_decisions.jsonl"), &huge_line).unwrap();
        let err = HookDecisionBroker::open(dir.path())
            .err()
            .expect("oversized JSONL line must fail closed on startup reload");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    // 4. Strict single-record byte cap: NO record exceeding `max_*_bytes` may be persisted.
    {
        let dir = temp_state_dir("r4-strict-record-cap");
        let cfg = HookDecisionBrokerConfig {
            max_hook_records_bytes: 80,
            ..HookDecisionBrokerConfig::default()
        };
        let broker = HookDecisionBroker::open_with_config(dir.path(), cfg).unwrap();
        let surf = MockAgySurface::new(APPROVAL_SCREEN_BASH);
        let det = detect_agy_approval_screen(APPROVAL_SCREEN_BASH).unwrap();
        let err = broker
            .open_agy_screen_approval("a1", "s1", "s1", &det, surf, Some(5_000))
            .await
            .expect_err("single hook record exceeding strict byte cap must fail closed");
        assert!(matches!(err, HookPortError::RecordAppendFailed(_)));
        assert!(
            !dir.path()
                .join("hook-decisions/hook_records.jsonl")
                .exists(),
            "oversized single hook record must NOT be written to disk"
        );
    }
}

#[tokio::test]
async fn socket_bounds_oversized_frame_lag_resync_and_slow_subscriber_shutdown() {
    let dir = temp_state_dir("r5-socket-bounds");
    let broker_cfg = HookDecisionBrokerConfig {
        broadcast_capacity: 16,
        ..HookDecisionBrokerConfig::default()
    };
    let broker = HookDecisionBroker::open_with_config(dir.path(), broker_cfg).unwrap();
    let server_cfg = HookDecisionServerConfig {
        max_line_bytes: 512,
        read_timeout: Duration::from_millis(400),
        write_timeout: Duration::from_millis(250),
        shutdown_grace: Duration::from_millis(300),
        ..HookDecisionServerConfig::default()
    };
    let server = spawn_hook_decision_server_with_config(broker.clone(), dir.path(), server_cfg)
        .expect("spawn bounded server");

    // 1. Oversized newline-free frame (> 512 bytes) is rejected BEFORE unbounded allocation.
    {
        let stream = UnixStream::connect(&server.endpoint().socket_path)
            .await
            .unwrap();
        let (r, mut w) = tokio::io::split(stream);
        let mut reader = BufReader::new(r);
        let payload = vec![b'A'; 4096];
        let _ = w.write_all(&payload).await;
        let _ = w.flush().await;
        let mut resp_line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut resp_line))
            .await
            .expect("oversized reply timeout")
            .expect("read oversized reply");
        assert!(n > 0);
        let resp: Value = serde_json::from_str(&resp_line).unwrap();
        assert_eq!(resp["error"], "line_too_large");
    }

    // 2. Broadcast lag triggers an authoritative `acp.requests.snapshot` resync (never silent drop).
    let (mut lag_in, _lag_out, _initial_snap) =
        subscribe_lens(server.endpoint(), Some("s_lag")).await;
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut last_open_id = String::new();
    for i in 0..24 {
        let screen = format!(
            "  • Bash(echo lag-{i})\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n"
        );
        surface.set_screen(&screen);
        let det = detect_agy_approval_screen(&screen).unwrap();
        let item = broker
            .open_agy_screen_approval(
                "a_lag",
                "s_lag",
                "s_lag",
                &det,
                surface.clone(),
                Some(10_000),
            )
            .await
            .unwrap();
        if i < 23 {
            assert!(broker.dismiss_by_tui(&item.request_id));
        } else {
            last_open_id = item.request_id;
        }
    }
    let mut saw_resync_snapshot = false;
    let resync_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < resync_deadline {
        let ev = read_event(&mut lag_in).await;
        if ev["t"] == "acp.requests.snapshot" && ev["seq"] == 0 {
            let items = ev["items"].as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["requestId"], last_open_id);
            saw_resync_snapshot = true;
            break;
        }
    }
    assert!(
        saw_resync_snapshot,
        "lagged subscriber must receive authoritative acp.requests.snapshot resync"
    );

    // 3. Authenticated slow subscriber that never drains outbound frames MUST NOT block shutdown.
    let mut slow_sub = UnixStream::connect(&server.endpoint().socket_path)
        .await
        .unwrap();
    let sub_req = json!({
        "token": server.endpoint().token,
        "op": "subscribe",
    });
    slow_sub
        .write_all(format!("{sub_req}\n").as_bytes())
        .await
        .unwrap();
    slow_sub.flush().await.unwrap();
    // Push live events toward the authenticated subscriber without reading from `slow_sub`.
    for i in 0..8 {
        let screen = format!(
            "  • Bash(echo backpressure-{i})\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n"
        );
        surface.set_screen(&screen);
        let det = detect_agy_approval_screen(&screen).unwrap();
        let item = broker
            .open_agy_screen_approval("a_bp", "s_bp", "s_bp", &det, surface.clone(), Some(10_000))
            .await
            .unwrap();
        let _ = broker.dismiss_by_tui(&item.request_id);
    }
    let shutdown_start = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), server.shutdown())
        .await
        .expect("server shutdown must remain bounded even with authenticated slow subscribers");
    assert!(shutdown_start.elapsed() < Duration::from_secs(2));
    drop(slow_sub);
}

#[tokio::test]
async fn real_pty_screen_model_detects_agy_approval_and_delivers_ctrl_k_over_unix_socket() {
    use nexus_pty::{PtySession, ScreenModelBackend};

    let dir = temp_state_dir("real-pty");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    // Spawn a real PTY child that renders the exact `agy` approval screen, waits for raw 0x0b
    // (Ctrl+K) on stdin, then clears the prompt and prints `APPROVED_VIA_CTRL_K`.
    let script = r#"
stty raw -echo 2>/dev/null || true
printf '\033[2J\033[H  • Bash(echo real-pty-proof)\r\n\r\n  self needs approval for Bash\r\n  ctrl+k approve · alt+j manage\r\n'
byte=$(dd bs=1 count=1 2>/dev/null | od -An -tu1 | tr -d ' \n')
if [ "$byte" = "11" ]; then
  printf '\033[2J\033[HAPPROVED_VIA_CTRL_K\r\n> \r\n'
else
  printf '\033[2J\033[HUNEXPECTED_BYTE_%s\r\n' "$byte"
fi
sleep 1
"#;
    let mut cmd = portable_pty::CommandBuilder::new("sh");
    cmd.args(["-c", script]);
    let size = portable_pty::PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let pty = Arc::new(PtySession::spawn(cmd, size).expect("spawn real PTY"));
    let screen = ScreenModelBackend::wrap(pty.clone());
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_pulse_pty".to_string(),
        "s_pulse_pty".to_string(),
        "s_pulse_pty".to_string(),
        screen.clone(),
    );

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_pulse_pty")).await;

    // Poll until the real PTY renders the approval screen.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while broker.open_pending_for_session("s_pulse_pty").is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for real PTY approval screen; screen={:?}",
            screen.contents()
        );
        tracker.poll_once().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["harness"], "agy");
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Answer via the authenticated Unix socket `respond` op (exactly what Gateway POST calls).
    let resp_json = send_socket_json(
        server.endpoint(),
        &json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_pulse_pty",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_pulse_pty",
                "method": "session/request_permission",
                "outcome": { "outcome": "selected", "optionId": "allow_once" }
            }
        }),
    )
    .await;
    assert_eq!(resp_json["status"], 200);
    assert_eq!(resp_json["body"]["state"], "settled");
    assert_eq!(resp_json["body"]["resolvedBy"], "lens");

    // Verify the live PTY child received 0x0b (Ctrl+K) and transitioned to APPROVED_VIA_CTRL_K!
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !screen.contents().contains("APPROVED_VIA_CTRL_K") {
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "real PTY child did not receive Ctrl+K; screen={:?}",
            screen.contents()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");
    assert_eq!(broker.read_audit_records().unwrap().len(), 1);

    let _ = pty.kill();
    server.shutdown().await;
}

const AGY_1518_DIRECT_MENU_OPT1: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST\n",
    "\n",
    "Run this command?\n",
    "> 1. Yes, run command\n",
    "  2. Yes, and always allow in this conversation for commands that start with 'echo'\n",
    "  3. Yes, and always allow for commands that start with 'echo' (Persist to settings.json)\n",
    "  4. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
);

const AGY_1518_DIRECT_MENU_OPT2: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST\n",
    "\n",
    "Run this command?\n",
    "  1. Yes, run command\n",
    "> 2. Yes, and always allow in this conversation for commands that start with 'echo'\n",
    "  3. Yes, and always allow for commands that start with 'echo' (Persist to settings.json)\n",
    "  4. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
);

const AGY_1518_BORDERED_SUBAGENT_5S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(echo SUB_TEST)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "> Accept-edits mode: file edits auto-approved (shift+tab to cycle)\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Shell Runner) · Gemini 4 Neon  Blocked · Bash · 5s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "esc to cancel                                                        accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

const AGY_1518_BORDERED_SUBAGENT_6S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(echo SUB_TEST)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "> Accept-edits mode: file edits auto-approved (shift+tab to cycle)\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Shell Runner) · Gemini 4 Neon  Blocked · Bash · 6s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "esc to cancel                                                        accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

#[tokio::test]
async fn agy_1518_direct_menu_sends_enter_on_allow_esc_on_reject_and_refuses_non_option1_focus() {
    let dir = temp_state_dir("agy1518-direct-menu");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(AGY_1518_DIRECT_MENU_OPT1);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_direct".to_string(),
        "s_direct".to_string(),
        "s_direct".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some("s_direct")).await;

    // 1. Poll DirectMenu with `> 1.` focused -> opens once, `allow_once` writes `\r` (Enter, NOT 0x0b!).
    tracker.poll_once().await;
    tracker.poll_once().await;
    assert_eq!(broker.open_pending_for_session("s_direct").len(), 1);
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "session/request_permission");
    let req1 = open_ev["requestId"].as_str().unwrap().to_string();

    let reply1 = broker
        .respond_from_lens(
            "s_direct",
            &req1,
            DecisionReplyPayload::Permission {
                runtime_id: "s_direct".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply1, DecisionReplyResult::Settled(_)));
    assert_eq!(
        surface.take_writes(),
        vec![b"\r".to_vec()],
        "DirectMenu allow_once MUST send Enter (\\r), NOT Ctrl+K (0x0b)"
    );
    let settled1 = read_event(&mut lens_in).await;
    assert_eq!(settled1["t"], "acp.request.settled");
    assert_eq!(settled1["state"], "settled");

    // 2. Clear and re-open -> `reject_once` sends Esc (0x1b).
    surface.set_screen(IDLE_SCREEN);
    tracker.poll_once().await;
    surface.set_screen(AGY_1518_DIRECT_MENU_OPT1);
    tracker.poll_once().await;
    let open_second_event = read_event(&mut lens_in).await;
    let req2 = open_second_event["requestId"].as_str().unwrap().to_string();
    let reply2 = broker
        .respond_from_lens(
            "s_direct",
            &req2,
            DecisionReplyPayload::Permission {
                runtime_id: "s_direct".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "reject_once" }),
            },
        )
        .await;
    assert!(matches!(reply2, DecisionReplyResult::Settled(_)));
    assert_eq!(surface.take_writes(), vec![vec![0x1b]]);
    let _ = read_event(&mut lens_in).await;

    // 3. Micro-race: user moves focus to `> 2.` BEFORE Lens clicks `allow_once` ->
    //    pre-write re-verification MUST fail closed with ZERO PTY bytes!
    surface.set_screen(IDLE_SCREEN);
    tracker.poll_once().await;
    surface.set_screen(AGY_1518_DIRECT_MENU_OPT1);
    tracker.poll_once().await;
    let open_third_event = read_event(&mut lens_in).await;
    let req3 = open_third_event["requestId"].as_str().unwrap().to_string();
    surface.set_screen(AGY_1518_DIRECT_MENU_OPT2);
    let reply3 = broker
        .respond_from_lens(
            "s_direct",
            &req3,
            DecisionReplyPayload::Permission {
                runtime_id: "s_direct".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(reply3, DecisionReplyResult::AlreadySettled(_)),
        "focus shift to option 2 must fail closed pre-write: {reply3:?}"
    );
    assert!(
        surface.take_writes().is_empty(),
        "MUST write ZERO PTY bytes when option 2 is focused"
    );
    let _ = read_event(&mut lens_in).await;

    // 4. Tracker polling directly on `> 2.` MUST NOT open a new approval request.
    tracker.poll_once().await;
    assert!(
        broker.open_pending_for_session("s_direct").is_empty(),
        "tracker must not open DirectMenu when option 1 is not focused"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn agy_1518_bordered_subagent_card_is_timer_stable_and_sends_ctrl_k() {
    let dir = temp_state_dir("agy1518-bordered-subagent");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(AGY_1518_BORDERED_SUBAGENT_5S);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_sub".to_string(),
        "s_sub".to_string(),
        "s_sub".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some("s_sub")).await;

    // Poll at 5s -> opens once.
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    let req_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Screen ticks from 5s -> 6s -> MUST NOT dismiss or open a second request!
    surface.set_screen(AGY_1518_BORDERED_SUBAGENT_6S);
    tracker.poll_once().await;
    let open_items = broker.open_pending_for_session("s_sub");
    assert_eq!(open_items.len(), 1);
    assert_eq!(open_items[0].request_id, req_id);

    // Lens approves while screen shows 6s -> pre-write re-verification succeeds and writes 0x0b!
    let reply = broker
        .respond_from_lens(
            "s_sub",
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_sub".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply, DecisionReplyResult::Settled(_)));
    assert_eq!(
        surface.take_writes(),
        vec![vec![0x0b]],
        "SubagentCard allow_once MUST send Ctrl+K (0x0b)"
    );

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], req_id);
    assert_eq!(settled_ev["state"], "settled");

    server.shutdown().await;
}

const AGY_1518_STALE_BORDERED_ABOVE_ORDINARY_COMPOSER: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(echo SUB_TEST)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "> human draft still being edited\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "? for shortcuts\n",
);

#[tokio::test]
async fn agy_1518_bordered_card_losing_blocked_chrome_vetoes_pre_write_with_zero_pty_bytes() {
    let dir = temp_state_dir("agy1518-stale-bordered-veto");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(AGY_1518_BORDERED_SUBAGENT_5S);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_sub_stale".to_string(),
        "s_sub_stale".to_string(),
        "s_sub_stale".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_sub_stale")).await;

    // 1. Open on real live 5s blocked screen.
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    let req_id = open_ev["requestId"].as_str().unwrap().to_string();

    // 2. Before Lens replies, live Blocked chrome disappears and only the historical bordered card
    //    above an ordinary drafted composer + `? for shortcuts` remains (same card lines!).
    surface.set_screen(AGY_1518_STALE_BORDERED_ABOVE_ORDINARY_COMPOSER);

    // Lens clicks Approve (`allow_once`) before tracker re-polls -> pre-write recheck MUST veto
    // with ZERO PTY bytes written and settle as dismissed/tui (NOT 200 settled)!
    let reply = broker
        .respond_from_lens(
            "s_sub_stale",
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_sub_stale".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.error, "already_settled");
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "tui");
        }
        other => {
            panic!("expected AlreadySettled veto when Blocked chrome disappears, got {other:?}")
        }
    }
    assert!(
        surface.take_writes().is_empty(),
        "loss of live Blocked chrome MUST write ZERO PTY bytes into ordinary composer"
    );

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], req_id);
    assert_eq!(settled_ev["state"], "dismissed");
    assert_eq!(settled_ev["resolvedBy"], "tui");

    // 3. Polling on the stale screen clears tracker active state without opening a new request;
    //    then re-opening on live 5s screen and losing Blocked chrome before `reject_once` must
    //    also write ZERO PTY bytes (no stray Esc into composer).
    tracker.poll_once().await;
    assert!(broker.open_pending_for_session("s_sub_stale").is_empty());
    surface.set_screen(AGY_1518_BORDERED_SUBAGENT_5S);
    tracker.poll_once().await;
    let open_second_event = read_event(&mut lens_in).await;
    let req_id2 = open_second_event["requestId"].as_str().unwrap().to_string();
    surface.set_screen(AGY_1518_STALE_BORDERED_ABOVE_ORDINARY_COMPOSER);
    let reply2 = broker
        .respond_from_lens(
            "s_sub_stale",
            &req_id2,
            DecisionReplyPayload::Permission {
                runtime_id: "s_sub_stale".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "reject_once" }),
            },
        )
        .await;
    assert!(matches!(reply2, DecisionReplyResult::AlreadySettled(_)));
    assert!(
        surface.take_writes().is_empty(),
        "reject_once after loss of live Blocked chrome MUST write ZERO PTY bytes"
    );

    server.shutdown().await;
}

const AGY_1518_IDLE_PARENT_BLOCKED_13S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(touch /tmp/t118-r8-e2e/SUBAGENT_APPROVE_OK && echo T118_SUBAGENT_APPROVE_OK)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    ">\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Bash Approver) · Gemini 4 Neon  Blocked · Bash · 13s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "? for shortcuts                                         accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

const AGY_1518_IDLE_PARENT_WORKING_14S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(touch /tmp/t118-r8-e2e/SUBAGENT_APPROVE_OK && echo T118_SUBAGENT_APPROVE_OK)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    ">\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Bash Approver) · Gemini 4 Neon  Working · 14s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "? for shortcuts                                         accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

#[tokio::test]
async fn agy_1518_idle_parent_blocked_subagent_sends_ctrl_k_and_working_transition_vetoes_zero_bytes(
) {
    let dir = temp_state_dir("agy1518-idle-parent-subagent");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");
    let surface = MockAgySurface::new(AGY_1518_IDLE_PARENT_BLOCKED_13S);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_idle_sub".to_string(),
        "s_idle_sub".to_string(),
        "s_idle_sub".to_string(),
        surface.clone(),
    );

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_idle_sub")).await;

    // 1. Open on idle-parent `? for shortcuts ... 1 subagent(s)` + `Blocked · Bash · 13s` ->
    //    `allow_once` sends Ctrl+K (0x0b).
    tracker.poll_once().await;
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    let req1 = open_ev["requestId"].as_str().unwrap().to_string();

    let reply1 = broker
        .respond_from_lens(
            "s_idle_sub",
            &req1,
            DecisionReplyPayload::Permission {
                runtime_id: "s_idle_sub".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(matches!(reply1, DecisionReplyResult::Settled(_)));
    assert_eq!(
        surface.take_writes(),
        vec![vec![0x0b]],
        "idle-parent blocked subagent allow_once MUST send Ctrl+K (0x0b)"
    );
    let _ = read_event(&mut lens_in).await;

    // 2. Re-open on idle-parent blocked screen, then transition `Blocked · Bash · 13s` ->
    //    `Working · 14s` while keeping `? for shortcuts ... 1 subagent(s)` -> pre-write check
    //    MUST veto with ZERO PTY bytes!
    surface.set_screen(IDLE_SCREEN);
    tracker.poll_once().await;
    surface.set_screen(AGY_1518_IDLE_PARENT_BLOCKED_13S);
    tracker.poll_once().await;
    let open_second_event = read_event(&mut lens_in).await;
    let req2 = open_second_event["requestId"].as_str().unwrap().to_string();

    surface.set_screen(AGY_1518_IDLE_PARENT_WORKING_14S);
    let reply2 = broker
        .respond_from_lens(
            "s_idle_sub",
            &req2,
            DecisionReplyPayload::Permission {
                runtime_id: "s_idle_sub".to_string(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    match reply2 {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "tui");
        }
        other => panic!("expected AlreadySettled veto on Working transition, got {other:?}"),
    }
    assert!(
        surface.take_writes().is_empty(),
        "transition from Blocked to Working MUST write ZERO PTY bytes"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn untimed_agy_approval_survives_sweep_and_legacy_integer_journal_reloads() {
    let dir = temp_state_dir("untimed-agy-legacy");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAgySurface::new(APPROVAL_SCREEN_BASH);
    let mut tracker = new_agy_tracker(
        broker.clone(),
        "a_untimed_agy".to_string(),
        "s_untimed_agy".to_string(),
        "s_untimed_agy".to_string(),
        surface.clone(),
    );

    tracker.poll_once().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(broker.sweep_expired(), 0);
    let pending = broker.open_pending_for_session("s_untimed_agy");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].deadline_at_ms, None);
    assert_eq!(pending[0].deadline_ms, None);

    // Untimed request survives broker reload across restart cleanly.
    drop(broker);
    let reloaded = HookDecisionBroker::open(dir.path()).unwrap();
    let pending2 = reloaded.open_pending_for_session("s_untimed_agy");
    assert_eq!(pending2.len(), 1);
    assert_eq!(pending2[0].request_id, pending[0].request_id);

    // Legacy journal entry with integer `deadlineAtMs`/`deadlineMs` (future) also reloads cleanly.
    let legacy_dir = temp_state_dir("legacy-int-journal");
    let hook_dir = legacy_dir.path().join("hook-decisions");
    std::fs::create_dir_all(&hook_dir).unwrap();
    let future_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 600_000;
    let legacy_line = json!({
        "kind": "opened",
        "item": {
            "requestId": "req_legacy_int",
            "method": "session/request_permission",
            "agentId": "a_leg",
            "sessionId": "s_leg",
            "runtimeId": "s_leg",
            "harness": "agy",
            "createdAtMs": future_ms - 600_000,
            "deadlineAtMs": future_ms,
            "deadlineMs": 600_000,
            "params": {
                "sessionId": "s_leg",
                "toolCall": { "toolCallId": "tc_leg" },
                "options": []
            }
        },
        "permission": {
            "requestId": "req_legacy_int",
            "sessionId": "s_leg",
            "runtimeId": "s_leg",
            "harness": "agy",
            "mode": "headed",
            "toolCallId": "tc_leg",
            "toolTitle": "Bash",
            "options": [],
            "deadlineMs": 600_000
        }
    });
    std::fs::write(
        hook_dir.join("pending_decisions.jsonl"),
        format!("{legacy_line}\n"),
    )
    .unwrap();
    let legacy_broker = HookDecisionBroker::open(legacy_dir.path()).unwrap();
    let leg_open = legacy_broker.open_pending_for_session("s_leg");
    assert_eq!(leg_open.len(), 1);
    assert_eq!(leg_open[0].deadline_ms, Some(600_000));
    assert_eq!(leg_open[0].deadline_at_ms, Some(future_ms));
}

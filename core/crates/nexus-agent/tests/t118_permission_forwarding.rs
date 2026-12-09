//! Hermetic end-to-end tests for T-118 / T-341 standard ACP v1 `session/request_permission`
//! forwarding through [`AcpEngine::with_permission_port`] and [`AcpEngine::with_hook_record_port`].

use std::path::Path;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use async_trait::async_trait;
use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand};
use nexus_agent::LaunchCtx;
use nexus_contracts::HarnessId;
use nexus_harness_core::{
    DecisionCancelReason, HarnessHookRecord, HookDecisionPort, HookPortError, HookRecordPort,
    PermissionDecisionOutcome, PermissionRequestRecord, RecordReceipt,
};
use serde_json::{json, Value};

fn fake_acp_bin() -> String {
    env!("CARGO_BIN_EXE_fake_acp_agent").to_string()
}

fn permission_spec_json() -> String {
    json!({
        "toolCallId": "tool-perm-1",
        "title": "SECRET_TOOL_TITLE_SENTINEL_777",
        "options": [
            {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
            {"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"}
        ]
    })
    .to_string()
}

fn make_cmd(outcome_path: &Path) -> HarnessCommand {
    HarnessCommand {
        program: fake_acp_bin(),
        args: Vec::new(),
        cwd: None,
        env: vec![
            ("FAKE_ACP_PERMISSION".to_string(), permission_spec_json()),
            (
                "FAKE_ACP_PERMISSION_OUTCOME_PATH".to_string(),
                outcome_path.display().to_string(),
            ),
        ],
    }
}

struct RecordingPort {
    fail_on_event: Option<&'static str>,
    seq: AtomicU64,
    records: Mutex<Vec<HarnessHookRecord>>,
}

impl RecordingPort {
    fn new(fail_on_permission_observed: bool) -> Arc<Self> {
        Arc::new(Self {
            fail_on_event: fail_on_permission_observed.then_some("session/request_permission"),
            seq: AtomicU64::new(0),
            records: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl HookRecordPort for RecordingPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        if self.fail_on_event == Some(record.event.as_str()) {
            return Err(HookPortError::RecordAppendFailed(
                "injected append failure".into(),
            ));
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

enum PortBehavior {
    Select(&'static str),
    Sleep(Duration),
    Error,
}

struct MockDecisionPort {
    behavior: PortBehavior,
    calls: AtomicUsize,
}

impl MockDecisionPort {
    fn new(behavior: PortBehavior) -> Arc<Self> {
        Arc::new(Self {
            behavior,
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl HookDecisionPort for MockDecisionPort {
    async fn request_permission(
        &self,
        _request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.behavior {
            PortBehavior::Select(opt) => Ok(PermissionDecisionOutcome::Selected {
                option_id: opt.to_string(),
                answered_by: "operator:earl".to_string(),
            }),
            PortBehavior::Sleep(dur) => {
                tokio::time::sleep(dur).await;
                Ok(PermissionDecisionOutcome::Selected {
                    option_id: "allow-once".to_string(),
                    answered_by: "operator:late".to_string(),
                })
            }
            PortBehavior::Error => {
                Err(HookPortError::DecisionUnavailable("client detached".into()))
            }
        }
    }
}

async fn run_permission_turn(engine: &AcpEngine, outcome_path: &Path) -> Value {
    let cmd = make_cmd(outcome_path);
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");
    engine
        .inject_completion_observed("trigger permission".to_string())
        .await
        .expect("inject turn completes");
    engine.kill().await;
    let raw = std::fs::read_to_string(outcome_path).expect("permission outcome written");
    serde_json::from_str(&raw).expect("valid JSON RequestPermissionResponse")
}

fn temp_outcome_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "t118-perm-{tag}-{}-{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

#[tokio::test]
async fn forwarded_permission_selects_offered_reject_option_and_records_body_free_audit() {
    let path = temp_outcome_path("reject");
    let rec_port = RecordingPort::new(false);
    let dec_port = MockDecisionPort::new(PortBehavior::Select("reject-once"));
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port.clone())
        .with_hook_record_port(rec_port.clone());

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(dec_port.calls.load(Ordering::SeqCst), 1);
    assert_eq!(response["outcome"]["outcome"], "selected");
    assert_eq!(response["outcome"]["optionId"], "reject-once");

    let records = rec_port.records.lock().unwrap();
    let perm_records: Vec<&HarnessHookRecord> = records
        .iter()
        .filter(|r| r.event.starts_with("session/request_permission"))
        .collect();
    assert_eq!(
        perm_records.len(),
        2,
        "expected observed + settled permission audit records: {records:?}"
    );
    assert_eq!(perm_records[0].event, "session/request_permission");
    assert_eq!(perm_records[1].event, "session/request_permission.settled");
    assert_eq!(
        perm_records[1].payload["state"], "response_written_locally",
        "confirmed local flush must record response_written_locally"
    );
    let all_json = serde_json::to_string(&*records).unwrap();
    assert!(
        !all_json.contains("SECRET_TOOL_TITLE_SENTINEL_777"),
        "hook records must stay body-free: {all_json}"
    );
}

#[tokio::test]
async fn forwarded_permission_unoffered_option_fails_closed_to_cancelled() {
    let path = temp_outcome_path("invalid-opt");
    let dec_port = MockDecisionPort::new(PortBehavior::Select("unoffered-allow-all"));
    let engine =
        AcpEngine::for_harness(HarnessId::new("claude").unwrap()).with_permission_port(dec_port);

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn forwarded_permission_timeout_fails_closed_to_cancelled_never_allows() {
    let path = temp_outcome_path("timeout");
    let dec_port = MockDecisionPort::new(PortBehavior::Sleep(Duration::from_secs(5)));
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port)
        .with_permission_deadline(Duration::from_millis(120));

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn forwarded_permission_port_error_fails_closed_to_cancelled() {
    let path = temp_outcome_path("error");
    let dec_port = MockDecisionPort::new(PortBehavior::Error);
    let engine =
        AcpEngine::for_harness(HarnessId::new("claude").unwrap()).with_permission_port(dec_port);

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn forwarded_permission_record_append_failure_cancels_before_calling_decision_port() {
    let path = temp_outcome_path("record-fail");
    let rec_port = RecordingPort::new(true);
    let dec_port = MockDecisionPort::new(PortBehavior::Select("allow-once"));
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port.clone())
        .with_hook_record_port(rec_port.clone());

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "cancelled");
    assert_eq!(
        dec_port.calls.load(Ordering::SeqCst),
        0,
        "decision port must not be invoked when record-first append fails"
    );
    let _ = DecisionCancelReason::RecordWriteFailed;
}

#[tokio::test]
async fn unattached_engine_fails_closed_to_cancelled_never_auto_selects() {
    let path = temp_outcome_path("unattached");
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap());

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(
        response["outcome"]["outcome"], "cancelled",
        "unattached AcpEngine must fail closed to Cancelled, never auto-select options[0] or allow_once"
    );
}

struct DropWitness(Arc<std::sync::atomic::AtomicBool>);

impl Drop for DropWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct HungRecordPort {
    hang_on_event: &'static str,
    started_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
    seq: AtomicU64,
    records: Mutex<Vec<HarnessHookRecord>>,
}

impl HungRecordPort {
    fn new(
        hang_on_event: &'static str,
    ) -> (
        Arc<Self>,
        tokio::sync::oneshot::Receiver<()>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let port = Arc::new(Self {
            hang_on_event,
            started_tx: Mutex::new(Some(tx)),
            dropped: dropped.clone(),
            seq: AtomicU64::new(0),
            records: Mutex::new(Vec::new()),
        });
        (port, rx, dropped)
    }
}

#[async_trait]
impl HookRecordPort for HungRecordPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        if record.event == self.hang_on_event {
            let _witness = DropWitness(self.dropped.clone());
            if let Some(tx) = self.started_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            std::future::pending::<()>().await;
            unreachable!();
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

struct HungDecisionPort {
    started_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
    calls: AtomicUsize,
}

impl HungDecisionPort {
    fn new() -> (
        Arc<Self>,
        tokio::sync::oneshot::Receiver<()>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let port = Arc::new(Self {
            started_tx: Mutex::new(Some(tx)),
            dropped: dropped.clone(),
            calls: AtomicUsize::new(0),
        });
        (port, rx, dropped)
    }
}

#[async_trait]
impl HookDecisionPort for HungDecisionPort {
    async fn request_permission(
        &self,
        _request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let _witness = DropWitness(self.dropped.clone());
        if let Some(tx) = self.started_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        std::future::pending::<()>().await;
        unreachable!();
    }
}

#[tokio::test]
async fn forwarded_permission_hung_observed_record_append_bounded_by_deadline() {
    let path = temp_outcome_path("hung-observed");
    let (rec_port, _started_rx, dropped) = HungRecordPort::new("session/request_permission");
    let dec_port = MockDecisionPort::new(PortBehavior::Select("allow-once"));
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port.clone())
        .with_hook_record_port(rec_port.clone())
        .with_permission_deadline(Duration::from_millis(120));

    let response =
        tokio::time::timeout(Duration::from_secs(5), run_permission_turn(&engine, &path))
            .await
            .expect("hung observed record append must be bounded by permission deadline");
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "cancelled");
    assert_eq!(
        dec_port.calls.load(Ordering::SeqCst),
        0,
        "decision port must never be invoked when observed record append times out"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "hung observed record future must be dropped on deadline expiry"
    );
}

#[tokio::test]
async fn forwarded_permission_hung_settled_record_append_is_bounded() {
    let path = temp_outcome_path("hung-settled");
    let (rec_port, _started_rx, dropped) =
        HungRecordPort::new("session/request_permission.settled");
    let dec_port = MockDecisionPort::new(PortBehavior::Select("reject-once"));
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port.clone())
        .with_hook_record_port(rec_port.clone())
        .with_permission_deadline(Duration::from_millis(120));

    let response =
        tokio::time::timeout(Duration::from_secs(5), run_permission_turn(&engine, &path))
            .await
            .expect("hung settled record append must be bounded");
    let _ = std::fs::remove_file(&path);

    assert_eq!(response["outcome"]["outcome"], "selected");
    assert_eq!(response["outcome"]["optionId"], "reject-once");
    assert!(
        dropped.load(Ordering::SeqCst),
        "hung settled record future must be dropped after bounded timeout"
    );
}

#[tokio::test]
async fn forwarded_permission_kill_while_pending_retires_before_write_and_drops_evaluator() {
    let path = temp_outcome_path("kill-pending-decision");
    let rec_port = RecordingPort::new(false);
    let (dec_port, started_rx, dropped) = HungDecisionPort::new();
    let engine = Arc::new(
        AcpEngine::for_harness(HarnessId::new("claude").unwrap())
            .with_permission_port(dec_port.clone())
            .with_hook_record_port(rec_port.clone())
            .with_permission_deadline(Duration::from_secs(30)),
    );

    let cmd = make_cmd(&path);
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    let turn_engine = engine.clone();
    let turn_handle = tokio::spawn(async move {
        let _ = turn_engine
            .inject_completion_observed("trigger permission".to_string())
            .await;
    });

    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("decision port should be entered")
        .expect("started channel");

    tokio::time::timeout(Duration::from_secs(5), engine.kill())
        .await
        .expect("engine.kill must complete promptly while permission task is pending");
    let _ = tokio::time::timeout(Duration::from_secs(5), turn_handle).await;

    assert!(
        dropped.load(Ordering::SeqCst),
        "pending decision evaluator future must be dropped on engine.kill()"
    );
    assert!(
        !path.exists(),
        "killing engine before write must send zero permission responses"
    );
    let records = rec_port.records.lock().unwrap();
    let settled = records
        .iter()
        .find(|r| r.event == "session/request_permission.settled")
        .expect("settled audit record expected on pre-write retirement");
    assert_eq!(settled.payload["state"], "retired_unattributed");
}

#[tokio::test]
async fn forwarded_permission_kill_while_observed_record_pending_retires_before_write() {
    let path = temp_outcome_path("kill-pending-record");
    let (rec_port, started_rx, dropped) = HungRecordPort::new("session/request_permission");
    let dec_port = MockDecisionPort::new(PortBehavior::Select("allow-once"));
    let engine = Arc::new(
        AcpEngine::for_harness(HarnessId::new("claude").unwrap())
            .with_permission_port(dec_port.clone())
            .with_hook_record_port(rec_port.clone())
            .with_permission_deadline(Duration::from_secs(30)),
    );

    let cmd = make_cmd(&path);
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    let turn_engine = engine.clone();
    let turn_handle = tokio::spawn(async move {
        let _ = turn_engine
            .inject_completion_observed("trigger permission".to_string())
            .await;
    });

    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("observed record port should be entered")
        .expect("started channel");

    tokio::time::timeout(Duration::from_secs(5), engine.kill())
        .await
        .expect("engine.kill must complete promptly while observed record append is pending");
    let _ = tokio::time::timeout(Duration::from_secs(5), turn_handle).await;

    assert!(
        dropped.load(Ordering::SeqCst),
        "pending observed record future must be dropped on engine.kill()"
    );
    assert_eq!(
        dec_port.calls.load(Ordering::SeqCst),
        0,
        "decision port must never be invoked when killed during observed record append"
    );
    assert!(
        !path.exists(),
        "killing engine during observed record append must send zero permission responses"
    );
}

struct GateDecisionPort {
    marker_path: PathBuf,
    option_id: &'static str,
}

#[async_trait]
impl HookDecisionPort for GateDecisionPort {
    async fn request_permission(
        &self,
        _request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !self.marker_path.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for peer to close stdin"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(PermissionDecisionOutcome::Selected {
            option_id: self.option_id.to_string(),
            answered_by: "operator:earl".to_string(),
        })
    }
}

#[tokio::test]
async fn forwarded_permission_post_write_attempt_broken_pipe_reports_delivery_unknown() {
    let marker_path = temp_outcome_path("stdin-closed-marker");
    let _ = std::fs::remove_file(&marker_path);
    let script = r#"
import json, os, sys, time

marker = sys.argv[1]
while True:
    line = sys.stdin.readline()
    if not line:
        break
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": False}}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "session/new":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": "fake-session-1"}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "session/prompt":
        perm = {
            "jsonrpc": "2.0",
            "id": 99,
            "method": "session/request_permission",
            "params": {
                "sessionId": "fake-session-1",
                "toolCall": {"toolCallId": "tool-perm-pipe"},
                "options": [
                    {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"}
                ]
            }
        }
        sys.stdout.write(json.dumps(perm) + "\n")
        sys.stdout.flush()
        os.close(0)
        with open(marker, "w") as f:
            f.write("closed")
        time.sleep(10)
        break
"#;

    let rec_port = RecordingPort::new(false);
    let dec_port = Arc::new(GateDecisionPort {
        marker_path: marker_path.clone(),
        option_id: "allow-once",
    });
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port)
        .with_hook_record_port(rec_port.clone())
        .with_permission_deadline(Duration::from_secs(5));

    let cmd = HarnessCommand {
        program: "python3".to_string(),
        args: vec![
            "-u".to_string(),
            "-c".to_string(),
            script.to_string(),
            marker_path.display().to_string(),
        ],
        cwd: None,
        env: Vec::new(),
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    let turn_res = tokio::time::timeout(
        Duration::from_secs(5),
        engine.inject_completion_observed("trigger broken pipe".to_string()),
    )
    .await
    .expect("turn must fail promptly when stdin write hits broken pipe");
    assert!(
        turn_res.is_err(),
        "broken pipe during permission response write must fail the turn"
    );

    engine.kill().await;
    let _ = std::fs::remove_file(&marker_path);

    let records = rec_port.records.lock().unwrap();
    let settled = records
        .iter()
        .find(|r| r.event == "session/request_permission.settled")
        .expect("settled audit record expected after broken-pipe write failure");
    assert_eq!(
        settled.payload["state"], "delivery_unknown",
        "post-write-attempt stdin failure must record delivery_unknown, not response_written_locally or retired_unattributed"
    );
}

#[tokio::test]
async fn default_engine_permission_wait_is_untimed_and_accepts_delayed_decision() {
    struct InspectUntimedPort {
        seen_deadline: Mutex<Option<Option<u64>>>,
    }

    #[async_trait]
    impl HookDecisionPort for InspectUntimedPort {
        async fn request_permission(
            &self,
            request: PermissionRequestRecord,
        ) -> Result<PermissionDecisionOutcome, HookPortError> {
            *self.seen_deadline.lock().unwrap() = Some(request.deadline_ms);
            tokio::time::sleep(Duration::from_millis(120)).await;
            Ok(PermissionDecisionOutcome::Selected {
                option_id: "allow-once".to_string(),
                answered_by: "operator:earl".to_string(),
            })
        }
    }

    let path = temp_outcome_path("untimed-default");
    let dec_port = Arc::new(InspectUntimedPort {
        seen_deadline: Mutex::new(None),
    });
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(dec_port.clone());

    let response = run_permission_turn(&engine, &path).await;
    let _ = std::fs::remove_file(&path);

    assert_eq!(*dec_port.seen_deadline.lock().unwrap(), Some(None));
    assert_eq!(response["outcome"]["outcome"], "selected");
    assert_eq!(response["outcome"]["optionId"], "allow-once");
}

// --- T-1050 step 1 (T-771 port): incomplete disclosure never offers an affirmative allow ---

struct CapturingDecisionPort {
    offered: Mutex<Vec<PermissionRequestRecord>>,
    select: &'static str,
}

#[async_trait]
impl HookDecisionPort for CapturingDecisionPort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.offered.lock().unwrap().push(request);
        Ok(PermissionDecisionOutcome::Selected {
            option_id: self.select.to_string(),
            answered_by: "operator:earl".to_string(),
        })
    }
}

fn disclosure_cmd(outcome_path: &Path, spec: Value) -> HarnessCommand {
    HarnessCommand {
        env: vec![
            ("FAKE_ACP_PERMISSION".to_string(), spec.to_string()),
            (
                "FAKE_ACP_PERMISSION_OUTCOME_PATH".to_string(),
                outcome_path.display().to_string(),
            ),
        ],
        ..make_cmd(outcome_path)
    }
}

async fn run_disclosure_turn(
    spec: Value,
    select: &'static str,
) -> (Value, Vec<PermissionRequestRecord>) {
    let path = temp_outcome_path("disclosure");
    let port = Arc::new(CapturingDecisionPort {
        offered: Mutex::new(Vec::new()),
        select,
    });
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap())
        .with_permission_port(port.clone());
    engine
        .spawn_and_initialize(&disclosure_cmd(&path, spec))
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");
    engine
        .inject_completion_observed("trigger permission".to_string())
        .await
        .expect("inject turn completes");
    engine.kill().await;
    let raw = std::fs::read_to_string(&path).expect("permission outcome written");
    let _ = std::fs::remove_file(&path);
    let offered = port.offered.lock().unwrap().clone();
    (serde_json::from_str(&raw).expect("valid response"), offered)
}

fn oversized_raw_input() -> Value {
    json!({ "command": "echo ok", "content": "x".repeat(64 * 1024) })
}

fn option_ids(record: &PermissionRequestRecord) -> Vec<String> {
    record.options.iter().map(|o| o.option_id.clone()).collect()
}

#[tokio::test]
async fn t1050_oversized_raw_input_offers_only_reject_options() {
    let (response, offered) = run_disclosure_turn(
        json!({
            "toolCallId": "tool-big-1",
            "title": "Run a big command",
            "rawInput": oversized_raw_input(),
            "options": [
                {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "allow-always", "name": "Always allow", "kind": "allow_always"},
                {"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"}
            ]
        }),
        "reject-once",
    )
    .await;
    assert_eq!(offered.len(), 1, "one broker offer");
    assert_eq!(
        option_ids(&offered[0]),
        vec!["reject-once".to_string()],
        "truncated disclosure must never offer an allow option"
    );
    assert_eq!(offered[0].raw_input.as_ref().unwrap()["truncated"], true);
    assert_eq!(response["outcome"]["outcome"], "selected");
    assert_eq!(response["outcome"]["optionId"], "reject-once");
}

#[tokio::test]
async fn t1050_oversized_raw_input_with_only_allow_options_cancels_without_an_offer() {
    let (response, offered) = run_disclosure_turn(
        json!({
            "toolCallId": "tool-big-2",
            "rawInput": oversized_raw_input(),
            "options": [
                {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"}
            ]
        }),
        "allow-once",
    )
    .await;
    assert!(offered.is_empty(), "no broker offer: {offered:?}");
    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn t1050_duplicate_option_ids_fail_closed_before_disclosure_filtering() {
    let (response, offered) = run_disclosure_turn(
        json!({
            "toolCallId": "tool-dup-1",
            "rawInput": oversized_raw_input(),
            "options": [
                {"optionId": "same", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "same", "name": "Reject once", "kind": "reject_once"}
            ]
        }),
        "same",
    )
    .await;
    assert!(
        offered.is_empty(),
        "malformed options never reach the broker: {offered:?}"
    );
    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn t1050_in_budget_raw_input_is_disclosed_faithfully_with_all_options() {
    let raw = json!({ "command": "ls -la", "cwd": "/tmp", "nested": { "n": 1 } });
    let (response, offered) = run_disclosure_turn(
        json!({
            "toolCallId": "tool-small-1",
            "rawInput": raw.clone(),
            "options": [
                {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"}
            ]
        }),
        "allow-once",
    )
    .await;
    assert_eq!(offered.len(), 1);
    assert_eq!(
        option_ids(&offered[0]),
        vec!["allow-once".to_string(), "reject-once".to_string()]
    );
    assert_eq!(offered[0].raw_input.as_ref(), Some(&raw));
    assert_eq!(response["outcome"]["optionId"], "allow-once");
}

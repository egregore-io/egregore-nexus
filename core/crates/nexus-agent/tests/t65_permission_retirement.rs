//! A dropped decision future is not a retired remote offer. Exercise genuine pending
//! evaluations through a disposable ACP peer and the production captured-context path.

use async_trait::async_trait;
use nexus_agent::adapter::engine::{AcpEngine, AcpHookContext, HarnessCommand};
use nexus_agent::LaunchCtx;
use nexus_contracts::{AgentId, HarnessId, SessionId};
use nexus_harness_core::{
    ElicitationBrokerPort, ElicitationDecisionOutcome, ElicitationRequestRecord, HarnessHookRecord,
    HookDecisionPort, HookPortError, HookRecordPort, PermissionDecisionOutcome,
    PermissionRequestRecord, RecordReceipt,
};
use serde_json::Value;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

// Test-local stdlib peer: the witness is written on receipt of EACH permission response,
// including duplicates, and causally samples the synchronous retirement marker at that point.
// No provider binary, live daemon, hook installation or MCP process is involved.
const PEER: &str = r#"
import json, pathlib, sys
marker, witness = map(pathlib.Path, sys.argv[1:3])
permission_id = 'native-permission-1'
prompt_id = None

def emit(frame):
    print(json.dumps(dict(jsonrpc='2.0', **frame)), flush=True)

for line in sys.stdin:
    frame = json.loads(line)
    method = frame.get('method')
    if method == 'initialize':
        emit(dict(id=frame['id'], result=dict(protocolVersion=1, agentCapabilities={})))
    elif method == 'session/new':
        emit(dict(id=frame['id'], result=dict(sessionId='retirement-native-root')))
    elif method == 'session/prompt':
        prompt_id = frame['id']
        emit(dict(id=permission_id, method='session/request_permission', params=dict(
            sessionId='retirement-native-root', toolCall=dict(
                toolCallId='pending-tool', title='fixture permission', rawInput=dict(command='fixture')),
            options=[dict(optionId='allow', name='Allow once', kind='allow_once'),
                     dict(optionId='deny', name='Reject once', kind='reject_once')])) )
    elif method is None and frame.get('id') == permission_id:
        with witness.open('a', encoding='utf-8') as out:
            out.write(json.dumps(dict(frame=frame, retiredAtReceive=marker.exists())) + '\n')
            out.flush()
        if prompt_id is not None:
            emit(dict(id=prompt_id, result=dict(stopReason='end_turn')))
            prompt_id = None
"#;

#[derive(Default)]
struct BrokerState {
    open: HashSet<String>,
    request_ids: Vec<String>,
    dropped_evaluations: usize,
    retire_calls: usize,
    effective_retirements: usize,
    audits: Vec<(Value, bool, bool)>,
}

struct BrokerLikePort {
    state: Arc<Mutex<BrokerState>>,
    opened: Notify,
    retired_marker: PathBuf,
}

struct EvaluationDrop(Arc<Mutex<BrokerState>>);
impl Drop for EvaluationDrop {
    fn drop(&mut self) {
        // Deliberately leave the durable/remote offer open, as a real broker may do.
        // Only retire_offer owns removal; dropping this future is insufficient.
        self.0.lock().unwrap().dropped_evaluations += 1;
    }
}

#[async_trait]
impl HookDecisionPort for BrokerLikePort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        let _evaluation = EvaluationDrop(self.state.clone());
        {
            let mut state = self.state.lock().unwrap();
            assert!(state.open.insert(request.request_id.clone()));
            state.request_ids.push(request.request_id);
        }
        self.opened.notify_waiters();
        // This never returns DecisionTimeout itself: the adapter must actually cancel/drop it.
        std::future::pending().await
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        state.retire_calls += 1;
        let removed = state.open.remove(request_id);
        if removed {
            state.effective_retirements += 1;
            // Native receipt of this marker proves removal already happened, independent of
            // scheduler interleavings between the adapter and the separate peer process.
            std::fs::write(&self.retired_marker, b"retired").unwrap();
        }
        removed
    }
}

#[async_trait]
impl HookRecordPort for BrokerLikePort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        if record.event == "session/request_permission.settled" {
            let mut state = self.state.lock().unwrap();
            let open_at_audit = !state.open.is_empty();
            let evaluation_dropped = state.dropped_evaluations == 1;
            state
                .audits
                .push((record.payload, open_at_audit, evaluation_dropped));
        }
        Ok(RecordReceipt {
            sequence: 1,
            occurrence_id: record.occurrence_id,
        })
    }
}

#[async_trait]
impl ElicitationBrokerPort for BrokerLikePort {
    async fn request_elicitation(
        &self,
        _request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        panic!("permission retirement fixture must not invoke elicitation")
    }
}

struct Fixture {
    root: PathBuf,
    port: Arc<BrokerLikePort>,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "t65-retirement-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("peer.py"), PEER).unwrap();
        let port = Arc::new(BrokerLikePort {
            state: Arc::default(),
            opened: Notify::new(),
            retired_marker: root.join("retired"),
        });
        Self { root, port }
    }

    fn command(&self) -> HarnessCommand {
        HarnessCommand {
            program: "/usr/bin/python3".into(),
            args: vec![
                "-I".into(),
                "-S".into(),
                "-u".into(),
                self.root.join("peer.py").display().to_string(),
                self.port.retired_marker.display().to_string(),
                self.root.join("responses.jsonl").display().to_string(),
            ],
            cwd: Some(self.root.display().to_string()),
            env: vec![],
        }
    }

    fn engine(&self, deadline: Duration) -> Arc<AcpEngine> {
        Arc::new(
            AcpEngine::for_harness(HarnessId::new("codex").unwrap())
                .with_hook_context(Some(AcpHookContext {
                    agent_id: AgentId::from("a_retirement_fixture"),
                    runtime_id: SessionId::from("s_retirement_fixture"),
                    permission_port: self.port.clone(),
                    record_port: self.port.clone(),
                    elicitation_port: self.port.clone(),
                }))
                .with_permission_deadline(deadline),
        )
    }

    async fn await_open_offer(&self) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let notified = self.port.opened.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !self.port.state.lock().unwrap().open.is_empty() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("genuine pending broker evaluation must open");
    }

    fn native_responses(&self) -> Vec<Value> {
        match std::fs::read_to_string(self.root.join("responses.jsonl")) {
            Ok(lines) => lines
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => vec![],
            Err(error) => panic!("read native response witness: {error}"),
        }
    }

    fn assert_retired_before_audit(&self, reason: &str) {
        let state = self.port.state.lock().unwrap();
        assert_eq!(state.request_ids.len(), 1);
        assert_eq!(
            state.dropped_evaluations, 1,
            "pending decision future was not dropped"
        );
        assert!(
            state.open.is_empty(),
            "dropping a future left the remote offer actionable"
        );
        assert_eq!(
            state.effective_retirements, 1,
            "adapter did not explicitly retire its offer"
        );
        assert_eq!(
            state.retire_calls, 1,
            "one request must have one owned retirement"
        );
        assert_eq!(state.audits.len(), 1, "one terminal audit per request");
        let (audit, open_at_audit, evaluation_dropped) = &state.audits[0];
        assert!(
            !open_at_audit,
            "settlement was published before offer retirement"
        );
        assert!(
            *evaluation_dropped,
            "settlement preceded cancellation of the decision future"
        );
        assert_eq!(audit["cancelReason"], reason);
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn real_timeout_retires_dropped_evaluation_before_cancelled_reply_and_audit() {
    let fixture = Fixture::new();
    let engine = fixture.engine(Duration::from_millis(400));
    engine
        .spawn_and_initialize(&fixture.command())
        .await
        .unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let turn_engine = engine.clone();
    let mut turn = tokio::spawn(async move {
        turn_engine
            .inject_completion_observed("fixture permission".into())
            .await
    });
    fixture.await_open_offer().await;
    let result = tokio::time::timeout(Duration::from_secs(5), &mut turn).await;
    engine.kill().await;
    if result.is_err() {
        turn.abort();
        let _ = turn.await;
    }
    result
        .expect("deadline must settle native prompt")
        .unwrap()
        .unwrap();
    fixture.assert_retired_before_audit("timeout");
    let responses = fixture.native_responses();
    assert_eq!(
        responses.len(),
        1,
        "permission must produce exactly one native reply"
    );
    assert_eq!(
        responses[0]["frame"]["result"]["outcome"]["outcome"],
        "cancelled"
    );
    assert_eq!(
        responses[0]["retiredAtReceive"], true,
        "native cancellation arrived while the remote offer was still actionable"
    );
}

#[tokio::test]
async fn disconnect_retires_dropped_evaluation_before_audit_without_native_reply() {
    let fixture = Fixture::new();
    let engine = fixture.engine(Duration::from_secs(30));
    engine
        .spawn_and_initialize(&fixture.command())
        .await
        .unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let turn_engine = engine.clone();
    let mut turn = tokio::spawn(async move {
        turn_engine
            .inject_completion_observed("fixture permission".into())
            .await
    });
    fixture.await_open_offer().await;
    tokio::time::timeout(Duration::from_secs(5), engine.kill())
        .await
        .expect("shutdown must cancel and join the pending evaluation");
    let result = tokio::time::timeout(Duration::from_secs(2), &mut turn).await;
    if result.is_err() {
        turn.abort();
        let _ = turn.await;
    }
    let _disconnected_turn_result = result
        .expect("disconnected turn must finish")
        .expect("turn task must not panic");
    fixture.assert_retired_before_audit("disconnected");
    assert!(
        fixture.native_responses().is_empty(),
        "closed runtime must receive zero replies"
    );
}

//! Hermetic ACP primary-question routing. No provider, daemon, operator HOME or live state.
use async_trait::async_trait;
use nexus_agent::adapter::engine::{AcpEngine, AcpHookContext, HarnessCommand, LaunchCtx};
use nexus_contracts::{acp::AcpMessage, acp_ports::AcpSessionTarget, HarnessId};
use nexus_harness_core::{
    AcpMapping, ElicitationBrokerPort, ElicitationDecisionOutcome, ElicitationRequestRecord,
    HarnessHookRecord, HarnessMode, HookDecisionPort, HookKind, HookPortError, HookRecordPort,
    PermissionDecisionOutcome, PermissionRequestRecord, RecordReceipt,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const PEER: &str = r#"
import json, os, sys
root = None
generation = 0
prompt = None
def emit(v):
    print(json.dumps(v), flush=True)
for line in sys.stdin:
    v = json.loads(line)
    method = v.get('method')
    if method == 'initialize':
        emit({'jsonrpc':'2.0','id':v['id'],'result':{'protocolVersion':1,'agentCapabilities':{}}})
    elif method == 'session/new':
        generation += 1
        root = 'native-root-' + str(generation)
        emit({'jsonrpc':'2.0','id':v['id'],'result':{'sessionId':root}})
    elif method == 'session/prompt':
        prompt = v['id']
        params = json.loads(os.environ['QUESTION_PARAMS'])
        if params.get('sessionId') == '$ROOT':
            params['sessionId'] = root
        emit({'jsonrpc':'2.0','id':731,'method':'elicitation/create','params':params})
    elif method is None and v.get('id') == 731:
        with open(os.environ['QUESTION_RESULT'], 'w') as f:
            json.dump(v, f)
        emit({'jsonrpc':'2.0','id':prompt,'result':{'stopReason':'end_turn'}})
"#;

#[derive(Default)]
struct Records(Mutex<Vec<HarnessHookRecord>>);
#[async_trait]
impl HookRecordPort for Records {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let occurrence_id = record.occurrence_id.clone();
        let mut records = self.0.lock().unwrap();
        records.push(record);
        Ok(RecordReceipt {
            sequence: records.len() as u64,
            occurrence_id,
        })
    }
}
// A shared captured port carries both the exact question audit and independent T341 listeners.
// Check every record before selecting the per-request pair, including unexpected request IDs.
fn elicitation_audits<'a>(
    records: &'a [HarnessHookRecord],
    requests: &[ElicitationRequestRecord],
) -> Vec<&'a HarnessHookRecord> {
    let mut audits = Vec::new();
    for record in records {
        assert_eq!(record.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(record.harness, "claude");
        assert_eq!(record.mode, HarnessMode::HeadlessAcp);
        assert_eq!(record.runtime_id, "host-runtime");
        assert_eq!(record.session_id, "native-root-1");
        if matches!(
            record.event.as_str(),
            "elicitation/create" | "elicitation/create.settled"
        ) {
            let request_id = record.payload["requestId"]
                .as_str()
                .expect("audit request ID");
            let request = requests
                .iter()
                .find(|request| request.permission_record.request_id == request_id)
                .expect("no foreign elicitation audit may be ignored");
            assert_eq!(record.session_id, request.permission_record.session_id);
            assert_eq!(record.runtime_id, request.permission_record.runtime_id);
            audits.push(record);
        } else {
            assert_eq!(record.kind, HookKind::Listener);
            assert_eq!(record.acp_mapping, AcpMapping::SessionUpdate);
            let keys: &[&str] = match record.event.as_str() {
                "session/opened" => &["nativeSessionId", "openKind"],
                "turn/started" => &["nativeSessionId", "strict"],
                "turn/completed" => &["nativeSessionId", "reason", "modelEvents"],
                "turn/error" => &["nativeSessionId", "errorKind"],
                event => panic!("unexpected record family: {event}"),
            };
            assert_eq!(record.payload["nativeSessionId"], record.session_id);
            assert!(
                record
                    .payload
                    .as_object()
                    .unwrap()
                    .keys()
                    .all(|key| keys.contains(&key.as_str())),
                "lifecycle listeners must contain only body-free coarse metadata"
            );
        }
    }
    assert_eq!(audits.len(), requests.len() * 2);
    for request in requests {
        let request_id = &request.permission_record.request_id;
        let pair: Vec<_> = audits
            .iter()
            .copied()
            .filter(|record| record.payload["requestId"] == *request_id)
            .collect();
        assert_eq!(
            pair.iter()
                .map(|record| record.event.as_str())
                .collect::<Vec<_>>(),
            ["elicitation/create", "elicitation/create.settled"]
        );
        assert_eq!(pair[0], &request.hook_record);
        assert_eq!(pair[0].kind, HookKind::Request);
        assert_eq!(pair[0].acp_mapping, AcpMapping::ElicitationCreate);
        assert_eq!(pair[1].kind, HookKind::Listener);
        assert_eq!(pair[1].acp_mapping, AcpMapping::None);
        assert_eq!(pair[0].occurrence_id, format!("{request_id}:observed"));
        assert_eq!(pair[1].occurrence_id, format!("{request_id}:settled"));
    }
    let audit = serde_json::to_string(records).unwrap();
    assert!(!audit.contains("QUESTION_SECRET") && !audit.contains("ANSWER_SECRET"));
    assert!(!audit.contains("forged-agent") && !audit.contains("forged-runtime"));
    audits
}

struct NoPermission;
#[async_trait]
impl HookDecisionPort for NoPermission {
    async fn request_permission(
        &self,
        _: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        panic!("a native elicitation must not be recast as session/request_permission")
    }
}
struct DropWitness(Arc<AtomicBool>);
impl Drop for DropWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
struct Questions {
    requests: Mutex<Vec<ElicitationRequestRecord>>,
    records: Arc<Records>,
    hang: bool,
    invalid: bool,
    dropped: Arc<AtomicBool>,
    retired: AtomicUsize,
}
#[async_trait]
impl ElicitationBrokerPort for Questions {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        // Match real ElicitationBrokerPort: observed audit precedes the actionable offer.
        self.records
            .append_record(request.hook_record.clone())
            .await?;
        let url = request.acp_params["mode"] == "url";
        self.requests.lock().unwrap().push(request);
        let _drop = DropWitness(self.dropped.clone());
        if self.hang {
            std::future::pending::<()>().await;
        }
        Ok(ElicitationDecisionOutcome::Answered {
            action: "accept".into(),
            content: if url {
                None
            } else {
                Some(if self.invalid {
                    json!(["invalid-shape"])
                } else {
                    json!({"answer":"ANSWER_SECRET"})
                })
            },
            answered_by: "operator:fixture".into(),
        })
    }
    fn retire_offer(&self, _: &str) -> bool {
        self.retired.fetch_add(1, Ordering::SeqCst);
        true
    }
}
struct Fixture {
    directory: PathBuf,
    records: Arc<Records>,
    questions: Arc<Questions>,
}
impl Fixture {
    fn new(hang: bool, invalid: bool) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "nexus-t65-question-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let records = Arc::new(Records::default());
        let questions = Arc::new(Questions {
            requests: Mutex::new(Vec::new()),
            records: records.clone(),
            hang,
            invalid,
            dropped: Arc::new(AtomicBool::new(false)),
            retired: AtomicUsize::new(0),
        });
        Self {
            directory,
            records,
            questions,
        }
    }
    async fn engine(&self, params: Value, enrolled: bool, deadline: Duration) -> Arc<AcpEngine> {
        let context = enrolled.then(|| AcpHookContext {
            agent_id: "host-agent".into(),
            runtime_id: "host-runtime".into(),
            permission_port: Arc::new(NoPermission),
            record_port: self.records.clone(),
            elicitation_port: self.questions.clone(),
        });
        let engine = Arc::new(
            AcpEngine::for_harness(HarnessId::new("claude").unwrap())
                .with_hook_context(context)
                .with_permission_deadline(deadline),
        );
        engine
            .spawn_and_initialize(&HarnessCommand {
                program: "python3".into(),
                args: vec!["-u".into(), "-c".into(), PEER.into()],
                cwd: Some(self.directory.display().to_string()),
                env: vec![
                    ("QUESTION_PARAMS".into(), params.to_string()),
                    (
                        "QUESTION_RESULT".into(),
                        self.directory.join("response.json").display().to_string(),
                    ),
                ],
            })
            .await
            .unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        engine
    }
    fn result(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.directory.join("response.json")).unwrap())
            .unwrap()
    }
    async fn opened(&self) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while self.questions.requests.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("question reaches broker");
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
fn form() -> Value {
    json!({"sessionId":"$ROOT", "mode":"form", "message":"QUESTION_SECRET", "toolCallId":"tool-1",
        "requestedSchema":{"type":"object","properties":{"answer":{"type":"string"}}},
        "_meta":{"agentId":"forged-agent","runtimeId":"forged-runtime"}})
}
async fn prompt(engine: &AcpEngine) {
    tokio::time::timeout(
        Duration::from_secs(3),
        engine.inject_completion_observed("fixture prompt".into()),
    )
    .await
    .expect("bounded prompt")
    .unwrap();
}

#[tokio::test]
async fn primary_elicitation_captures_host_identity_and_native_root_without_body_audit() {
    let fixture = Fixture::new(false, false);
    let engine = fixture.engine(form(), true, Duration::from_secs(2)).await;
    prompt(&engine).await;
    engine.kill().await;
    let requests = fixture.questions.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].agent_id, "host-agent");
    assert_eq!(requests[0].permission_record.runtime_id, "host-runtime");
    assert_eq!(requests[0].permission_record.session_id, "native-root-1");
    assert_eq!(requests[0].acp_params["sessionId"], "native-root-1");
    assert_eq!(
        requests[0].hook_record.session_id, "native-root-1",
        "native source provenance is retained outside Lens routing identity"
    );
    assert_eq!(
        requests[0].acp_params["requestedSchema"],
        form()["requestedSchema"]
    );
    assert_eq!(requests[0].acp_params["message"], "QUESTION_SECRET");
    assert_eq!(fixture.result()["id"], 731);
    assert_eq!(
        fixture.result()["result"],
        json!({"action":"accept","content":{"answer":"ANSWER_SECRET"}})
    );
    let records = fixture.records.0.lock().unwrap();
    let audits = elicitation_audits(&records, &requests);
    assert_eq!(audits.len(), 2);
    assert_eq!(audits[1].event, "elicitation/create.settled");
    assert_eq!(audits[1].payload["state"], "response_written_locally");
    let audit = serde_json::to_string(&*records).unwrap();
    assert!(!audit.contains("QUESTION_SECRET") && !audit.contains("ANSWER_SECRET"));
    assert!(!audit.contains("forged-agent") && !audit.contains("forged-runtime"));
}

#[tokio::test]
async fn primary_url_elicitation_preserves_url_mode_instead_of_fabricating_a_form() {
    let fixture = Fixture::new(false, false);
    let params = json!({"sessionId":"$ROOT","mode":"url","message":"Authorize", "url":"https://example.invalid/auth","elicitationId":"native-offer"});
    let engine = fixture.engine(params, true, Duration::from_secs(2)).await;
    prompt(&engine).await;
    engine.kill().await;
    let requests = fixture.questions.requests.lock().unwrap();
    assert_eq!(requests[0].acp_params["mode"], "url");
    assert!(requests[0].acp_params.get("requestedSchema").is_none());
    assert_eq!(fixture.result()["result"], json!({"action":"accept"}));
}

#[tokio::test]
async fn unowned_foreign_pre_session_and_unknown_mode_questions_never_reach_broker() {
    let mut foreign = form();
    foreign["sessionId"] = json!("foreign-root");
    let mut request_scoped = form();
    request_scoped.as_object_mut().unwrap().remove("sessionId");
    request_scoped["requestId"] = json!("outside-primary");
    let mut future_mode = form();
    future_mode["mode"] = json!("_vendor_future_question");
    for (label, enrolled, params) in [
        ("unowned", false, form()),
        ("foreign root", true, foreign),
        ("request scoped", true, request_scoped),
        ("unknown mode", true, future_mode),
    ] {
        let fixture = Fixture::new(false, false);
        let engine = fixture
            .engine(params, enrolled, Duration::from_secs(2))
            .await;
        prompt(&engine).await;
        engine.kill().await;
        assert_eq!(fixture.result()["error"]["code"], -32601, "{label}");
        assert!(
            fixture.questions.requests.lock().unwrap().is_empty(),
            "{label}"
        );
    }
}

#[tokio::test]
async fn primary_elicitation_timeout_and_invalid_broker_result_fail_closed_once() {
    for (hang, invalid) in [(true, false), (false, true)] {
        let fixture = Fixture::new(hang, invalid);
        let engine = fixture
            .engine(form(), true, Duration::from_millis(120))
            .await;
        prompt(&engine).await;
        engine.kill().await;
        assert_eq!(fixture.result()["result"], json!({"action":"cancel"}));
        assert_eq!(fixture.questions.requests.lock().unwrap().len(), 1);
        assert!(fixture.questions.dropped.load(Ordering::SeqCst));
        assert!(fixture.questions.retired.load(Ordering::SeqCst) > 0);
    }
}

#[tokio::test]
async fn malformed_native_elicitation_schema_never_opens_an_offer() {
    let fixture = Fixture::new(false, false);
    let mut params = form();
    params["requestedSchema"] = json!(["not-a-form-schema"]);
    let engine = fixture.engine(params, true, Duration::from_secs(2)).await;
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        engine.inject_completion_observed("fixture prompt".into()),
    )
    .await;
    engine.kill().await;
    assert!(
        matches!(result, Ok(Err(_))),
        "malformed native schema closes the transport"
    );
    assert!(fixture.questions.requests.lock().unwrap().is_empty());
    assert!(elicitation_audits(&fixture.records.0.lock().unwrap(), &[]).is_empty());
}

#[tokio::test]
async fn primary_elicitation_disconnect_drops_waiter_and_retires_offer() {
    let fixture = Fixture::new(true, false);
    let engine = fixture.engine(form(), true, Duration::from_secs(60)).await;
    let pending_engine = engine.clone();
    let task = tokio::spawn(async move {
        pending_engine
            .inject_completion_observed("fixture prompt".into())
            .await
    });
    fixture.opened().await;
    engine.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap();
    assert!(fixture.questions.dropped.load(Ordering::SeqCst));
    assert!(fixture.questions.retired.load(Ordering::SeqCst) > 0);
    assert!(!fixture.directory.join("response.json").exists());
}

#[tokio::test]
async fn primary_elicitation_root_replacement_retires_without_answering_successor() {
    let fixture = Fixture::new(true, false);
    let engine = fixture.engine(form(), true, Duration::from_secs(60)).await;
    let pending_engine = engine.clone();
    let task = tokio::spawn(async move {
        pending_engine
            .inject_completion_observed("fixture prompt".into())
            .await
    });
    fixture.opened().await;
    tokio::time::timeout(
        Duration::from_secs(3),
        engine.new_session(None, &LaunchCtx::default()),
    )
    .await
    .expect("bounded root replacement")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fixture.questions.dropped.load(Ordering::SeqCst)
            || fixture.questions.retired.load(Ordering::SeqCst) == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old-root offer retires promptly");
    assert!(!fixture.directory.join("response.json").exists());
    engine.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap();
}

#[tokio::test]
async fn primary_elicitation_public_attachment_keeps_its_exact_request_ticket() {
    let fixture = Fixture::new(false, false);
    let engine = fixture.engine(form(), true, Duration::from_secs(2)).await;
    let mut attachment = engine
        .attach_acp(&AcpSessionTarget {
            agent_id: "host-agent".into(),
            runtime_id: "host-runtime".into(),
            session_id: "host-runtime".into(),
            conversation_id: Some("primary".into()),
        })
        .await
        .unwrap();
    let pending_engine = engine.clone();
    let task = tokio::spawn(async move {
        pending_engine
            .inject_completion_observed("fixture prompt".into())
            .await
    });
    let inbound = tokio::time::timeout(Duration::from_secs(3), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (message, ticket) = inbound.into_parts();
    assert_eq!(message.method(), Some("elicitation/create"));
    assert_eq!(message.value()["params"]["sessionId"], "primary");
    attachment
        .sender()
        .answer(
            ticket.unwrap(),
            AcpMessage::parse(
                1,
                &json!({
                    "jsonrpc":"2.0","id":message.id().unwrap(),"result":{"action":"decline"},
                })
                .to_string(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    attachment.close().await.unwrap();
    engine.kill().await;
    assert!(fixture.questions.requests.lock().unwrap().is_empty());
    assert_eq!(fixture.result()["result"]["action"], "decline");
}

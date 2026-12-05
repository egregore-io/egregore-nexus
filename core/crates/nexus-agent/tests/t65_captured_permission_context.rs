//! Runtime authority and faithful disclosure at the actual ACP adapter boundary.
//! All children are the hermetic fake peer, never provider binaries or a live broker.

use async_trait::async_trait;
use nexus_agent::adapter::engine::{AcpEngine, AcpHookContext, HarnessCommand};
use nexus_agent::adapter::{HermesAdapter, OpenCodeAdapter, SpawnSpecAdapter};
use nexus_agent::{Adapter, LaunchCtx};
use nexus_contracts::{AgentId, HarnessId, SessionId};
use nexus_harness_core::{
    AcpMapping, ElicitationBrokerPort, ElicitationDecisionOutcome, ElicitationRequestRecord,
    HarnessHookRecord, HarnessMode, HookDecisionPort, HookKind, HookPortError, HookRecordPort,
    PermissionDecisionOutcome, PermissionRequestRecord, RecordReceipt,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Ports {
    permissions: Mutex<Vec<PermissionRequestRecord>>,
    records: Mutex<Vec<HarnessHookRecord>>,
}

#[async_trait]
impl HookDecisionPort for Ports {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.permissions.lock().unwrap().push(request);
        Ok(PermissionDecisionOutcome::Selected {
            option_id: "native.allow.session".into(),
            answered_by: "operator:fixture".into(),
        })
    }
}

#[async_trait]
impl HookRecordPort for Ports {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let mut records = self.records.lock().unwrap();
        let occurrence_id = record.occurrence_id.clone();
        records.push(record);
        Ok(RecordReceipt {
            sequence: records.len() as u64,
            occurrence_id,
        })
    }
}

#[async_trait]
impl ElicitationBrokerPort for Ports {
    async fn request_elicitation(
        &self,
        _request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        panic!("a permission request cannot be reclassified as an elicitation")
    }
}

fn context(ports: &Arc<Ports>) -> AcpHookContext {
    AcpHookContext {
        agent_id: AgentId::from("a_captured_owner"),
        runtime_id: SessionId::from("s_captured_runtime"),
        permission_port: ports.clone(),
        record_port: ports.clone(),
        elicitation_port: ports.clone(),
    }
}

// The captured record port also receives independent T341 lifecycle listeners. Validate those
// separately without letting unrelated request families or request IDs disappear in a filter.
fn assert_permission_records(
    records: &[HarnessHookRecord],
    requests: &[PermissionRequestRecord],
    harness: &str,
) {
    let mut audits = Vec::new();
    for record in records {
        assert_eq!(record.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(record.harness, harness);
        assert_eq!(record.mode, HarnessMode::HeadlessAcp);
        assert_eq!(record.runtime_id, "s_captured_runtime");
        assert_eq!(record.session_id, "fake-session-1");
        if matches!(
            record.event.as_str(),
            "session/request_permission" | "session/request_permission.settled"
        ) {
            let request_id = record.payload["requestId"]
                .as_str()
                .expect("audit request ID");
            let request = requests
                .iter()
                .find(|request| request.request_id == request_id)
                .expect("no foreign permission audit may be ignored");
            assert_eq!(record.session_id, request.session_id);
            assert_eq!(record.runtime_id, request.runtime_id);
            assert_eq!(record.payload["toolCallId"], request.tool_call_id);
            audits.push(record);
        } else {
            assert_eq!(record.kind, HookKind::Listener);
            assert_eq!(record.acp_mapping, AcpMapping::SessionUpdate);
            let keys: &[&str] = match record.event.as_str() {
                "session/opened" => &["nativeSessionId", "openKind"],
                "turn/started" => &["nativeSessionId", "strict"],
                "session/update.plan" => &["nativeSessionId", "updateKind", "entryCount"],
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
        let pair: Vec<_> = audits
            .iter()
            .copied()
            .filter(|record| record.payload["requestId"] == request.request_id)
            .collect();
        assert_eq!(
            pair.iter()
                .map(|record| record.event.as_str())
                .collect::<Vec<_>>(),
            [
                "session/request_permission",
                "session/request_permission.settled"
            ]
        );
        assert_eq!(pair[0].kind, HookKind::Request);
        assert_eq!(pair[0].acp_mapping, AcpMapping::SessionRequestPermission);
        assert_eq!(pair[1].kind, HookKind::Listener);
        assert_eq!(pair[1].acp_mapping, AcpMapping::None);
        assert_eq!(
            pair[0].occurrence_id,
            format!("acp:{}:{}:observed", request.runtime_id, request.request_id)
        );
        assert_eq!(
            pair[1].occurrence_id,
            format!("acp:{}:{}:settled", request.runtime_id, request.request_id)
        );
        assert_eq!(pair[1].payload["state"], "response_written_locally");
    }
    let audit = serde_json::to_string(records).unwrap();
    assert!(!audit.contains("a_forged_child") && !audit.contains("s_forged_child"));
    assert!(!audit.contains("native tool disclosure") && !audit.contains("exact disclosure"));
}

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "t65-permission-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn outcome(&self, label: &str) -> PathBuf {
        self.0.join(format!("{label}.json"))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn command(path: &Path, raw_input: Option<Value>) -> HarnessCommand {
    let mut spec = json!({
        "toolCallId": "native-tool-1",
        "title": "native tool disclosure",
        "options": [
            {"optionId":"native.deny.once", "name":"Reject this", "kind":"reject_once"},
            {"optionId":"native.allow.session", "name":"Allow this session", "kind":"allow_always"}
        ]
    });
    if let Some(input) = raw_input {
        spec["rawInput"] = input;
    }
    HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_PERMISSION".into(), spec.to_string()),
            (
                "FAKE_ACP_PERMISSION_OUTCOME_PATH".into(),
                path.display().to_string(),
            ),
            // Neither native configuration nor the child identity environment can replace the
            // runtime authority captured by the daemon.
            ("NEXUS_AGENT".into(), "a_forged_child".into()),
            ("NEXUS_SESSION_ID".into(), "s_forged_child".into()),
        ],
    }
}

async fn run_engine(engine: &AcpEngine, command: &HarnessCommand, path: &Path) -> Value {
    engine.spawn_and_initialize(command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        engine.inject_completion_observed("fixture".into()),
    )
    .await;
    engine.kill().await;
    result
        .expect("fake permission must settle promptly")
        .unwrap();
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn captured_context_debug_never_discloses_identity_or_ports() {
    let ports = Arc::new(Ports::default());
    assert_eq!(format!("{:?}", context(&ports)), "AcpHookContext { .. }");
}

#[tokio::test]
async fn captured_runtime_and_ports_override_child_identity_and_lowlevel_port() {
    let fixture = Fixture::new();
    let path = fixture.outcome("captured");
    let ports = Arc::new(Ports::default());
    let unrelated = Arc::new(Ports::default());
    let input = json!({"toolName":"Bash", "command":"printf 'exact disclosure'", "cwd":"/fixture"});
    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap())
        .with_hook_context(Some(context(&ports)))
        .with_permission_port(unrelated.clone())
        .with_hook_record_port(unrelated.clone());
    let response = run_engine(&engine, &command(&path, Some(input.clone())), &path).await;
    assert_eq!(response["outcome"]["optionId"], "native.allow.session");
    assert!(unrelated.permissions.lock().unwrap().is_empty());
    assert!(unrelated.records.lock().unwrap().is_empty());
    let permissions = ports.permissions.lock().unwrap();
    assert_eq!(permissions.len(), 1);
    let permission = &permissions[0];
    assert_eq!(permission.runtime_id, "s_captured_runtime");
    assert_eq!(permission.deadline_ms, Some(300_000));
    assert_ne!(
        permission.session_id, permission.runtime_id,
        "native record provenance remains distinct until the host broker boundary"
    );
    assert_eq!(permission.raw_input.as_ref(), Some(&input));
    assert_eq!(permission.options.len(), 2);
    assert_eq!(permission.options[0].option_id, "native.deny.once");
    assert_eq!(permission.options[0].name, "Reject this");
    assert_eq!(permission.options[1].option_id, "native.allow.session");
    assert_eq!(permission.options[1].name, "Allow this session");
    let records = ports.records.lock().unwrap();
    assert_permission_records(&records, &permissions, "codex");
    assert!(records
        .iter()
        .all(|record| record.runtime_id == "s_captured_runtime"));
    let audit = serde_json::to_string(&*records).unwrap();
    assert!(
        !audit.contains("exact disclosure"),
        "audit must remain body-free"
    );
}

#[tokio::test]
async fn all_generic_builtin_adapter_assemblies_propagate_captured_context() {
    let fixture = Fixture::new();
    for label in ["spawn", "hermes", "opencode"] {
        let path = fixture.outcome(label);
        let ports = Arc::new(Ports::default());
        let ctx = LaunchCtx {
            hook_context: Some(context(&ports)),
            ..Default::default()
        };
        let cmd = command(&path, Some(json!({"path":"/fixture/edit"})));
        let adapter: Box<dyn Adapter> = match label {
            "spawn" => Box::new(SpawnSpecAdapter::new(
                HarnessId::new("fixture").unwrap(),
                cmd,
                ctx,
            )),
            "hermes" => Box::new(HermesAdapter::with_command_and_context(cmd, ctx)),
            "opencode" => Box::new(OpenCodeAdapter::with_command_and_context(cmd, ctx)),
            _ => unreachable!(),
        };
        adapter.open_session().await.unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            adapter.inject_completion_observed("fixture".into()),
        )
        .await;
        adapter.kill().await;
        result
            .expect("fake adapter permission must settle promptly")
            .unwrap();
        let permissions = ports.permissions.lock().unwrap();
        assert_eq!(
            permissions.len(),
            1,
            "{label} dropped its enrolled permission port"
        );
        assert_eq!(permissions[0].runtime_id, "s_captured_runtime", "{label}");
    }
}

#[tokio::test]
async fn native_input_without_trusted_or_explicit_enrollment_cannot_grant() {
    let fixture = Fixture::new();
    let path = fixture.outcome("unenrolled");
    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap());
    let response = run_engine(
        &engine,
        &command(&path, Some(json!({"command":"fixture"}))),
        &path,
    )
    .await;
    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn oversized_native_disclosure_never_reaches_allow_policy() {
    let fixture = Fixture::new();
    let path = fixture.outcome("oversized");
    let ports = Arc::new(Ports::default());
    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap())
        .with_hook_context(Some(context(&ports)));
    let input = json!({"command": "x".repeat(65_537)});
    let response = run_engine(&engine, &command(&path, Some(input)), &path).await;
    assert_eq!(response["outcome"]["outcome"], "cancelled");
    assert!(ports.permissions.lock().unwrap().is_empty());
    assert_permission_records(&ports.records.lock().unwrap(), &[], "codex");
}

#[tokio::test]
async fn missing_raw_input_discloses_complete_available_tool_call() {
    let fixture = Fixture::new();
    let path = fixture.outcome("tool-details");
    let ports = Arc::new(Ports::default());
    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap())
        .with_hook_context(Some(context(&ports)));
    run_engine(&engine, &command(&path, None), &path).await;
    let permissions = ports.permissions.lock().unwrap();
    let details = permissions[0].raw_input.as_ref().unwrap();
    assert_eq!(details["toolCallId"], "native-tool-1");
    assert_eq!(details["title"], "native tool disclosure");
}

#[tokio::test]
async fn elicitation_capabilities_require_nonempty_captured_authority() {
    let fixture = Fixture::new();
    for label in ["enrolled", "unenrolled", "empty-runtime"] {
        let witness = fixture.outcome(label);
        let ports = Arc::new(Ports::default());
        let captured = match label {
            "enrolled" => Some(context(&ports)),
            "empty-runtime" => {
                let mut invalid = context(&ports);
                invalid.runtime_id = SessionId::from("");
                Some(invalid)
            }
            _ => None,
        };
        let engine =
            AcpEngine::for_harness(HarnessId::new("codex").unwrap()).with_hook_context(captured);
        let cmd = HarnessCommand {
            program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
            args: vec![],
            cwd: None,
            env: vec![
                ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
                (
                    "FAKE_ACP_PROTOCOL_INITIALIZE_WITNESS".into(),
                    witness.display().to_string(),
                ),
            ],
        };
        engine.spawn_and_initialize(&cmd).await.unwrap();
        engine.kill().await;
        let request: Value = serde_json::from_slice(&std::fs::read(&witness).unwrap()).unwrap();
        let capabilities = &request["params"]["clientCapabilities"]["elicitation"];
        if label == "enrolled" {
            assert_eq!(capabilities["form"], json!({}));
            assert_eq!(capabilities["url"], json!({}));
        } else {
            assert!(
                capabilities.is_null(),
                "{label} advertised unowned question handling"
            );
        }
    }
}

#[tokio::test]
async fn invalid_captured_authority_cannot_fall_back_to_lowlevel_allow_port() {
    let fixture = Fixture::new();
    let path = fixture.outcome("invalid-owner");
    let ports = Arc::new(Ports::default());
    let mut invalid = context(&ports);
    invalid.agent_id = AgentId::from("");
    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap())
        .with_permission_port(ports.clone())
        .with_hook_context(Some(invalid));
    let response = run_engine(
        &engine,
        &command(&path, Some(json!({"command":"fixture"}))),
        &path,
    )
    .await;
    assert_eq!(response["outcome"]["outcome"], "cancelled");
    assert!(ports.permissions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn independent_native_connections_cannot_reuse_operator_offer_identity() {
    let fixture = Fixture::new();
    let ports = Arc::new(Ports::default());
    for label in ["first", "second"] {
        let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap())
            .with_hook_context(Some(context(&ports)));
        let path = fixture.outcome(label);
        let response = run_engine(
            &engine,
            &command(&path, Some(json!({"command":"printf parity"}))),
            &path,
        )
        .await;
        assert_eq!(response["outcome"]["optionId"], "native.allow.session");
    }
    let requests = ports.permissions.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].runtime_id, requests[1].runtime_id);
    assert_eq!(requests[0].session_id, requests[1].session_id);
    assert_eq!(requests[0].tool_call_id, requests[1].tool_call_id);
    assert_ne!(
        requests[0].request_id, requests[1].request_id,
        "reused native callback IDs must not collide or revive stale operator offers"
    );
}

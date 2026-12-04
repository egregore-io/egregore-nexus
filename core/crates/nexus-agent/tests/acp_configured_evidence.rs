//! Actual ACP response routing and captured observer; no provider process or credentials.
use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile, MockAdapter};
use nexus_agent::AdapterRegistry;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::model_report::{
    ModelEvidenceField, ModelEvidenceValue, ModelObservationSink, ModelProfileIdentity,
    NativeModelUpdate,
};
use nexus_contracts::{
    HarnessId, ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

#[allow(dead_code)]
#[path = "../src/adapter/session_config.rs"]
mod session_config;

#[test]
fn reviewer_setter_must_not_relabel_explicit_other_or_invalid_native_session() {
    for claimed in [json!("foreign-root"), Value::Null, json!("")] {
        let mut state = session_config::NativeSessionState::default();
        state.begin("owner");
        state.session = Some(
            json!({"sessionId":"native-root","configOptions":result("opaque-A")["configOptions"]}),
        );
        state.register_config("owner", &json!(1), &json!("native-root"));
        let mut response = result("opaque-C");
        response["sessionId"] = claimed;
        assert!(state
            .config_response("owner", &json!(1), Some(&response))
            .is_none());
        assert_eq!(
            state.session.as_ref().unwrap()["configOptions"][0]["currentValue"],
            "opaque-A"
        );
    }
}

#[test]
fn forwarded_config_fact_requires_exact_owner_request_and_current_root() {
    let mut state = session_config::NativeSessionState::default();
    state.begin("owner-A");
    state.session = Some(json!({"sessionId":"native-root"}));
    state.register_config("owner-A", &json!(1), &json!("native-root"));
    let response = result("opaque-C");
    assert!(state
        .config_response("owner-B", &json!(1), Some(&response))
        .is_none());
    assert!(state
        .config_response("owner-A", &json!(999), Some(&response))
        .is_none());
    let accepted = state
        .config_response("owner-A", &json!(1), Some(&response))
        .unwrap();
    assert_eq!(accepted, ("native-root".into(), response.clone()));
    assert!(
        state
            .config_response("owner-A", &json!(1), Some(&response))
            .is_none(),
        "duplicate native result cannot republish"
    );
    state.register_config("owner-A", &json!(2), &json!("native-root"));
    state.session = Some(json!({"sessionId":"replacement-root"}));
    assert!(state
        .config_response("owner-A", &json!(2), Some(&response))
        .is_none());
    assert!(state
        .session
        .as_ref()
        .unwrap()
        .get("configOptions")
        .is_none());
}

#[test]
fn retired_or_failed_native_requests_cannot_forward_configuration() {
    let mut state = session_config::NativeSessionState::default();
    state.begin("owner-A");
    state.session = Some(json!({"sessionId":"native-root"}));
    for (id, payload) in [
        (1, None),
        (2, Some(json!({}))),
        (3, Some(json!({"configOptions":null}))),
    ] {
        state.register_config("owner-A", &json!(id), &json!("native-root"));
        assert!(state
            .config_response("owner-A", &json!(id), payload.as_ref())
            .is_none());
        assert!(state
            .config_response("owner-A", &json!(id), Some(&result("opaque-B")))
            .is_none());
    }
    state.register_config("owner-A", &json!(4), &json!("native-root"));
    state.close("owner-A");
    state.begin("owner-B");
    state.session = Some(json!({"sessionId":"native-root"}));
    assert!(state
        .config_response("owner-A", &json!(4), Some(&result("opaque-B")))
        .is_none());
    assert!(state
        .config_response("owner-B", &json!(4), Some(&result("opaque-B")))
        .is_none());
}

struct Sink {
    identity: ModelProfileIdentity,
    updates: Mutex<Vec<NativeModelUpdate>>,
}
impl ModelObservationSink for Sink {
    fn accepts_profile(&self, profile: &ModelProfileIdentity) -> bool {
        self.identity.matches(profile)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "fake-session-1"
    }
    fn observe(&self, update: NativeModelUpdate) -> bool {
        self.updates.lock().unwrap().push(update);
        true
    }
    fn revoke(&self) {}
}
impl Sink {
    fn models(&self) -> Vec<String> {
        self.updates
            .lock()
            .unwrap()
            .iter()
            .map(|update| {
                assert_eq!(
                    update.field,
                    ModelEvidenceField::Configured,
                    "configured replies never establish turn or response model use"
                );
                assert_eq!(update.native_session_id, "fake-session-1");
                let ModelEvidenceValue::Observed(value) = &update.value else {
                    panic!("expected actual configured model, got {:?}", update.value)
                };
                assert_eq!(value.source.as_str(), "fixture.acp.config_options");
                value.model_id.clone()
            })
            .collect()
    }
}

fn option(id: &str, category: &str, value: &str) -> Value {
    json!({"id":id,"name":id,"category":category,"type":"select","currentValue":value,
        "options":[{"value":"opaque-A","name":"A"},{"value":"opaque-B","name":"B"},
                   {"value":"opaque-C","name":"C"},{"value":"opaque-D","name":"D"}]})
}
fn result(value: &str) -> Value {
    json!({"configOptions":[option("native-model-selector", "model", value)]})
}
async fn fixture(flags: Vec<(&str, String)>) -> (AcpEngine, Arc<Sink>) {
    let profile = AdapterModelReportingProfile::new(
        ModelReportBackend::new("fixture.acp").unwrap(),
        ModelEvidenceCapability::Supported,
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Unverified,
        AcpModelMetadataDialect::ConfigOptions {
            source: ModelObservationSource::new("fixture.acp.config_options").unwrap(),
        },
    )
    .unwrap();
    let sink = Arc::new(Sink {
        identity: profile.identity().clone(),
        updates: Mutex::new(vec![]),
    });
    // Obtain the real profile-bound carrier through the existing prepared factory contract.
    let captured = Arc::new(Mutex::new(None));
    let captured_ctx = captured.clone();
    let mut registry = AdapterRegistry::new();
    let harness = HarnessId::new("evidence-fixture").unwrap();
    registry.register_observed(
        &harness,
        Arc::new(move |ctx| {
            *captured_ctx.lock().unwrap() = ctx.model_reporting;
            Arc::new(MockAdapter::new())
        }),
        profile,
    );
    registry
        .select(&harness)
        .unwrap()
        .instantiate_observed(LaunchCtx::default(), sink.clone())
        .unwrap();
    let engine = AcpEngine::new().with_reporting(captured.lock().unwrap().take());
    let mut initial = result("opaque-A");
    initial["sessionId"] = json!("fake-session-1");
    let mut command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        args: vec![],
        cwd: Some("/tmp".into()),
        env: vec![
            ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
            (
                "FAKE_ACP_PROTOCOL_PRIMARY_RESULT".into(),
                initial.to_string(),
            ),
        ],
    };
    command
        .env
        .extend(flags.into_iter().map(|(k, v)| (k.into(), v)));
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_eq!(sink.models(), ["opaque-A"]);
    (engine, sink)
}
fn target() -> nexus_contracts::AcpSessionTarget {
    nexus_contracts::AcpSessionTarget {
        agent_id: "evidence-agent".into(),
        runtime_id: "evidence-runtime".into(),
        session_id: "evidence-runtime".into(),
        conversation_id: Some("primary".into()),
    }
}
fn request(id: u64, value: &str) -> AcpMessage {
    AcpMessage::parse(
        1,
        &json!({"jsonrpc":"2.0","id":id,"method":"session/set_config_option",
        "params":{"sessionId":"primary","configId":"native-model-selector","value":value}})
        .to_string(),
    )
    .unwrap()
}
async fn receive(attached: &mut nexus_contracts::AcpAttachment) -> Value {
    tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .message()
        .value()
        .clone()
}
async fn catalog_model(engine: &AcpEngine) -> String {
    engine.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"]
        .as_str()
        .unwrap()
        .into()
}

#[tokio::test]
async fn raw_setter_response_publishes_native_model_without_notification_or_request_echo() {
    let (engine, sink) = fixture(vec![(
        "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
        result("opaque-C").to_string(),
    )])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    let response = receive(&mut attached).await;
    assert_eq!(
        response["result"]["configOptions"][0]["currentValue"],
        "opaque-C"
    );
    assert_eq!(catalog_model(&engine).await, "opaque-C");
    let models = sink.models();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(models, ["opaque-A", "opaque-C"]);
}

#[tokio::test]
async fn facade_setter_response_publishes_actual_model_without_notification() {
    let (engine, sink) = fixture(vec![(
        "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
        result("opaque-C").to_string(),
    )])
    .await;
    engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId":"fake-session-1",
        "configId":"native-model-selector","value":"opaque-B"}),
        )
        .await
        .unwrap();
    assert_eq!(catalog_model(&engine).await, "opaque-C");
    let models = sink.models();
    engine.kill().await;
    assert_eq!(models, ["opaque-A", "opaque-C"]);
}

async fn ordered(reverse: bool) {
    let (engine, sink) = fixture(vec![
        (
            "FAKE_ACP_PROTOCOL_CONFIG_REPLY_BY_VALUE",
            json!({"opaque-B":result("opaque-C"),"opaque-C":result("opaque-D")}).to_string(),
        ),
        (
            "FAKE_ACP_PROTOCOL_REVERSE_SETTERS",
            if reverse { "1" } else { "0" }.into(),
        ),
    ])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    attached
        .sender()
        .send(request(2, "opaque-C"))
        .await
        .unwrap();
    let first = receive(&mut attached).await;
    let second = receive(&mut attached).await;
    let expected = if reverse {
        ["opaque-A", "opaque-D", "opaque-C"]
    } else {
        ["opaque-A", "opaque-C", "opaque-D"]
    };
    assert_eq!(first["id"], if reverse { 2 } else { 1 });
    assert_eq!(second["id"], if reverse { 1 } else { 2 });
    assert_eq!(catalog_model(&engine).await, expected[2]);
    let models = sink.models();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        models, expected,
        "publication follows native response order, not request order"
    );
}
#[tokio::test]
async fn concurrent_setter_evidence_follows_native_response_order() {
    ordered(false).await;
}
#[tokio::test]
async fn reversed_concurrent_setter_evidence_follows_native_response_order() {
    ordered(true).await;
}

#[tokio::test]
async fn later_native_notification_wins_over_setter_model_evidence() {
    let update = json!([{"sessionId":"fake-session-1","update":{"sessionUpdate":"config_option_update","configOptions":result("opaque-D")["configOptions"]}}]);
    let (engine, sink) = fixture(vec![
        (
            "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
            result("opaque-C").to_string(),
        ),
        ("FAKE_ACP_PROTOCOL_SETTER_UPDATES", update.to_string()),
    ])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    receive(&mut attached).await;
    receive(&mut attached).await;
    // Delivery to the public queue precedes observer dispatch; a round-trip on the
    // same reader is a deterministic barrier, rather than a timing sleep.
    attached.sender().send(AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#).unwrap()).await.unwrap();
    receive(&mut attached).await;
    let models = sink.models();
    let catalog = catalog_model(&engine).await;
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(catalog, "opaque-D");
    assert_eq!(models, ["opaque-A", "opaque-C", "opaque-D"]);
}

#[tokio::test]
async fn native_setter_error_does_not_publish_requested_model() {
    let (engine, sink) = fixture(vec![(
        "FAKE_ACP_PROTOCOL_SETTER_ERROR",
        json!({"code":-32000,"message":"refused"}).to_string(),
    )])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    assert!(receive(&mut attached).await.get("error").is_some());
    let models = sink.models();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(models, ["opaque-A"]);
}

#[tokio::test]
async fn effort_only_response_is_not_a_model_selection() {
    let response = json!({"configOptions":[option("model","thought_level","opaque-B")]});
    let (engine, sink) = fixture(vec![(
        "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
        response.to_string(),
    )])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    receive(&mut attached).await;
    let models = sink.models();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        models,
        ["opaque-A"],
        "id named model is not model-category native evidence"
    );
}

#[tokio::test]
async fn contradictory_explicit_native_identity_never_yields_raw_configured_ack() {
    for claimed in [json!("foreign-root"), Value::Null, json!("")] {
        let mut response = result("opaque-C");
        response["sessionId"] = claimed;
        let (engine, sink) = fixture(vec![(
            "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
            response.to_string(),
        )])
        .await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        attached
            .sender()
            .send(request(1, "opaque-B"))
            .await
            .unwrap();
        let reply = receive(&mut attached).await;
        let models = sink.models();
        let catalog = catalog_model(&engine).await;
        attached.close().await.unwrap();
        engine.kill().await;
        assert!(
            reply.get("result").is_none(),
            "contradictory response cannot become own configured proof"
        );
        assert_eq!(reply["error"]["code"], -32602);
        assert_eq!(models, ["opaque-A"]);
        assert_eq!(catalog, "opaque-A");
    }
}

#[tokio::test]
async fn contradictory_explicit_native_identity_never_yields_facade_configured_ack() {
    for claimed in [json!("foreign-root"), Value::Null, json!("")] {
        let mut response = result("opaque-C");
        response["sessionId"] = claimed;
        let (engine, sink) = fixture(vec![(
            "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
            response.to_string(),
        )])
        .await;
        let reply = engine
            .acp_call(
                "session/set_config_option",
                json!({"sessionId":"fake-session-1",
            "configId":"native-model-selector","value":"opaque-B"}),
            )
            .await;
        let models = sink.models();
        let catalog = catalog_model(&engine).await;
        engine.kill().await;
        assert!(
            reply.is_err(),
            "validate original native identity before SDK drops extension fields"
        );
        assert_eq!(reply.unwrap_err().code, -32602);
        assert_eq!(models, ["opaque-A"]);
        assert_eq!(catalog, "opaque-A");
    }
}

#[tokio::test]
async fn matching_explicit_native_identity_remains_actual_configured_proof() {
    let mut response = result("opaque-C");
    response["sessionId"] = json!("fake-session-1");
    let (engine, sink) = fixture(vec![(
        "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
        response.to_string(),
    )])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached
        .sender()
        .send(request(1, "opaque-B"))
        .await
        .unwrap();
    let reply = receive(&mut attached).await;
    let models = sink.models();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        reply["result"]["configOptions"][0]["currentValue"],
        "opaque-C"
    );
    assert_eq!(models, ["opaque-A", "opaque-C"]);
}

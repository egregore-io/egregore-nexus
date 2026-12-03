//! Disposable raw-peer native auth/continuation witnesses, not provider login qualification.
use nexus_agent::adapter::engine::{
    AcpAwaitingAuthentication, AcpBootstrapPhase, AcpBridgeLimits, AcpEngine, AcpNativeAuthPolicy,
    HarnessCommand, LaunchCtx, NativeBootstrapState,
};
use nexus_contracts::{acp::AcpMessage, AcpAttachment, AcpSessionTarget};
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

const AUTH_ERROR: &str = r#"{"code":-32000,"message":"fixture auth required","data":null}"#;
const INIT: &str = r#"{"protocolVersion":1,"agentCapabilities":{"auth":{"logout":{}}},"authMethods":[{"id":"good","name":"Good"}],"_meta":{"exact":9007199254740993}}"#;
const CREATED: &str = r#"{"sessionId":"private-created-native-root","configOptions":[],"_meta":{"native":true,"exp":1e0,"exact":9007199254740993}}"#;

#[tokio::test]
async fn promotion_reader_lease_releases_on_deadline_owner_loss_scope_overflow_and_shutdown() {
    for cause in [
        "deadline",
        "receipt_drop",
        "scope_close",
        "overflow",
        "shutdown",
    ] {
        let files = Files::new();
        let log = files.path("wire");
        let after = files.path("after");
        let engine = AcpEngine::new()
            .with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods)
            .with_session_open_timeout(Duration::from_millis(500))
            .with_bridge_limits(AcpBridgeLimits {
                public_frame_bytes: 512,
                public_queued_bytes: 1024,
                receive_frames: 2,
                receive_bytes: 1024,
                native_frame_bytes: 16 * 1024,
                native_buffer_bytes: 64 * 1024,
                native_inflight: 16,
                ..Default::default()
            })
            .unwrap();
        let (engine, proof) = start_with_engine(
            engine,
            &[(
                "FAKE_ACP_PROTOCOL_CREATION_AFTER_REPLY_WITNESS",
                after.to_str().unwrap(),
            )],
            &log,
        )
        .await;
        let mut channel = open(&engine, &proof).await;
        authenticate(&mut channel).await;
        if cause == "overflow" {
            for id in ["2", "3"] {
                channel
                    .sender()
                    .send(request(
                        id,
                        "initialize",
                        r#"{"protocolVersion":1,"clientCapabilities":{}}"#,
                    ))
                    .await
                    .unwrap();
            }
        }
        channel.sender().send(create("4")).await.unwrap();
        if cause == "overflow" {
            tokio::time::timeout(Duration::from_millis(250), wait_file(&after))
                .await
                .unwrap();
            assert!(channel.recv().await.is_err());
        } else {
            assert_eq!(
                next(&mut channel).await.value()["result"]["promotionRequired"],
                true
            );
        }
        let receipt = engine
            .take_initial_launch_completion(&proof)
            .await
            .unwrap()
            .unwrap();
        if cause != "overflow" {
            assert!(
                !after.exists(),
                "reader must hold following native callback before promotion"
            );
        }
        match cause {
            "receipt_drop" => {
                drop(receipt);
                wait_file(&after).await;
            }
            "scope_close" => {
                channel.close().await.unwrap();
                wait_file(&after).await;
                assert!(engine
                    .adopt_initial_launch_completion(std::sync::Arc::new(receipt))
                    .await
                    .is_err());
                engine.kill().await;
                continue;
            }
            "shutdown" => {
                tokio::time::timeout(Duration::from_secs(2), engine.kill())
                    .await
                    .unwrap();
                assert!(engine
                    .adopt_initial_launch_completion(std::sync::Arc::new(receipt))
                    .await
                    .is_err());
            }
            _ => {
                wait_file(&after).await;
                assert!(engine
                    .adopt_initial_launch_completion(std::sync::Arc::new(receipt))
                    .await
                    .is_err());
            }
        }
        assert!(engine.acp_session_id().await.is_none());
        assert!(engine.acp_state().await.unwrap()["session"].is_null());
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn prepared_native_adoption_is_not_a_primary_attachment_until_final_commit() {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[], &log).await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    channel.sender().send(create("2")).await.unwrap();
    next(&mut channel).await;
    let receipt = std::sync::Arc::new(
        engine
            .take_initial_launch_completion(&proof)
            .await
            .unwrap()
            .unwrap(),
    );
    let adoption = engine
        .adopt_initial_launch_completion(receipt)
        .await
        .unwrap();
    assert!(
        engine.attach_acp(&target()).await.is_err(),
        "staged adoption is not Ready"
    );
    assert!(engine.acp_session_id().await.is_none());
    drop(adoption);
    assert!(engine.attach_acp(&target()).await.is_err());
    assert!(engine.acp_state().await.unwrap()["session"].is_null());
    channel.close().await.unwrap();
    engine.kill().await;
}

async fn staged_config_witness() -> (bool, bool) {
    let files = Files::new();
    let log = files.path("wire");
    let setter_log = files.path("setter");
    let result = r#"{"sessionId":"private-created-native-root","configOptions":[{"id":"model","name":"Model","type":"select","currentValue":"before","options":[{"value":"before","name":"Before"},{"value":"after","name":"After"}]}]}"#;
    let (engine, proof) = start(
        &[
            ("FAKE_ACP_PROTOCOL_CREATION_RESULT", result),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                setter_log.to_str().unwrap(),
            ),
        ],
        &log,
    )
    .await;
    let engine = std::sync::Arc::new(engine);
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    channel.sender().send(create("2")).await.unwrap();
    next(&mut channel).await;
    let receipt = std::sync::Arc::new(
        engine
            .take_initial_launch_completion(&proof)
            .await
            .unwrap()
            .unwrap(),
    );
    let adoption = engine
        .adopt_initial_launch_completion(receipt)
        .await
        .unwrap();
    assert!(engine.attach_acp(&target()).await.is_err());
    assert!(engine.acp_session_id().await.is_none());
    let state = engine.acp_state().await.unwrap();
    assert!(
        state["initialize"].is_object(),
        "cached initialize remains available"
    );
    let exposed =
        state["session"].is_object() || state["methods"].as_array().is_some_and(|m| !m.is_empty());
    let call_engine = engine.clone();
    let call =
        tokio::spawn(async move {
            call_engine.acp_call("session/set_config_option", serde_json::json!({
            "sessionId":"private-created-native-root", "configId":"model", "value":"after"
        })).await
        });
    // The sole reader is deliberately paused: inspect actual peer receipt,
    // not whether a setter response can complete through the paused reader.
    let emitted = tokio::time::timeout(Duration::from_millis(250), wait_file(&setter_log))
        .await
        .is_ok();
    call.abort();
    let outcome = call.await;
    if !emitted {
        assert!(
            matches!(outcome, Ok(Err(_))),
            "setter must be refused locally, not merely blocked behind the reader"
        );
    }
    drop(adoption);
    channel.close().await.unwrap();
    engine.kill().await;
    (exposed, emitted)
}

#[tokio::test]
async fn staged_catalog_is_not_disclosed_as_a_ready_session() {
    let (exposed, _) = staged_config_witness().await;
    assert!(
        !exposed,
        "uncommitted adoption disclosed session/config methods"
    );
}

#[tokio::test]
async fn staged_setter_has_zero_native_effect() {
    let (_, emitted) = staged_config_witness().await;
    assert!(
        !emitted,
        "uncommitted adoption emitted session/set_config_option to actual peer"
    );
}

#[tokio::test]
async fn catalog_is_published_only_after_infallible_commit_and_then_accepts_native_setter() {
    let files = Files::new();
    let log = files.path("wire");
    let setter_log = files.path("setter");
    let result = r#"{"sessionId":"private-created-native-root","configOptions":[{"id":"model","name":"Model","type":"select","currentValue":"before","options":[{"value":"before","name":"Before"},{"value":"after","name":"After"}]}]}"#;
    let (engine, proof) = start(
        &[
            ("FAKE_ACP_PROTOCOL_CREATION_RESULT", result),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                setter_log.to_str().unwrap(),
            ),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", r#"{"configOptions":[]}"#),
        ],
        &log,
    )
    .await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    channel.sender().send(create("2")).await.unwrap();
    next(&mut channel).await;
    let receipt = std::sync::Arc::new(
        engine
            .take_initial_launch_completion(&proof)
            .await
            .unwrap()
            .unwrap(),
    );
    let mut adoption = engine
        .adopt_initial_launch_completion(receipt)
        .await
        .unwrap();
    adoption
        .finish_with(|| {
            // Commit callbacks cannot reenter the connection/Bridge; this immediate
            // catalog-only read witnesses visibility without a task or native call.
            let snapshot = futures::executor::block_on(engine.acp_state()).unwrap();
            assert!(snapshot["session"].is_null());
            assert!(snapshot["methods"].as_array().unwrap().is_empty());
        })
        .unwrap();
    let snapshot = engine.acp_state().await.unwrap();
    assert_eq!(
        snapshot["session"]["sessionId"],
        "private-created-native-root"
    );
    assert_eq!(
        engine.acp_session_id().await.as_deref(),
        Some("private-created-native-root")
    );
    tokio::time::timeout(
        Duration::from_secs(2),
        engine.acp_call(
            "session/set_config_option",
            serde_json::json!({
                "sessionId":"private-created-native-root", "configId":"model", "value":"after"
            }),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        setter_log.exists(),
        "committed primary sends the actual native setter"
    );
    drop(adoption);
    channel.close().await.unwrap();
    engine.kill().await;
}

struct Files(PathBuf);
impl Files {
    fn new() -> Self {
        let path = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "fixture-agent".into(),
        runtime_id: "fixture-runtime".into(),
        session_id: "fixture-runtime".into(),
        conversation_id: None,
    }
}
fn request(id: &str, method: &str, params: &str) -> AcpMessage {
    AcpMessage::parse(
        1,
        &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{params}}}"#),
    )
    .unwrap()
}
fn auth(id: &str, method: &str) -> AcpMessage {
    request(
        id,
        "authenticate",
        &format!(
            r#"{{"methodId":{}}}"#,
            serde_json::to_string(method).unwrap()
        ),
    )
}
fn create(id: &str) -> AcpMessage {
    request(id, "_nexus/resume_initial_launch", "{}")
}
fn witness(path: &Path) -> Vec<AcpMessage> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|raw| AcpMessage::parse(1, raw).unwrap())
        .collect()
}
fn count(path: &Path, method: &str) -> usize {
    witness(path)
        .iter()
        .filter(|m| m.method() == Some(method))
        .count()
}
async fn wait_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}
async fn next(channel: &mut AcpAttachment) -> AcpMessage {
    let delivery = tokio::time::timeout(Duration::from_secs(3), channel.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    delivery.message().clone()
}

async fn start(env: &[(&str, &str)], witness: &Path) -> (AcpEngine, AcpAwaitingAuthentication) {
    let engine =
        AcpEngine::new().with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods);
    start_with_engine(engine, env, witness).await
}
async fn start_with_engine(
    engine: AcpEngine,
    env: &[(&str, &str)],
    witness: &Path,
) -> (AcpEngine, AcpAwaitingAuthentication) {
    let mut command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        cwd: Some("/tmp".into()),
        env: vec![
            ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
            ("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT".into(), INIT.into()),
            (
                "FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR".into(),
                AUTH_ERROR.into(),
            ),
            ("FAKE_ACP_PROTOCOL_CREATION_RESULT".into(), CREATED.into()),
            (
                "FAKE_ACP_PROTOCOL_BOOTSTRAP_WITNESS".into(),
                witness.to_str().unwrap().into(),
            ),
        ],
        ..Default::default()
    };
    command
        .env
        .extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    engine.spawn_and_initialize(&command).await.unwrap();
    let ctx = LaunchCtx {
        cwd: Some("/tmp".into()),
        bus_name: Some("fixture".into()),
        bus_project: Some("fixture".into()),
        bus_client_key: Some("private-fixture-key-never-expose".into()),
        session_meta: Some(
            serde_json::json!({"private":"bootstrap-original"})
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    assert!(engine.new_session(Some("/tmp"), &ctx).await.is_err());
    let NativeBootstrapState::AwaitingAuthentication(proof) = engine.native_bootstrap_state().await
    else {
        panic!("original native error proof");
    };
    (engine, proof)
}
async fn open(engine: &AcpEngine, proof: &AcpAwaitingAuthentication) -> AcpAttachment {
    let mut channel = engine.attach_acp_bootstrap(&target(), proof).await.unwrap();
    let init = request(
        "\"initialize\"",
        "initialize",
        r#"{"protocolVersion":1,"clientCapabilities":{}}"#,
    );
    channel.sender().send(init.clone()).await.unwrap();
    next(&mut channel)
        .await
        .validate_response_to(&init)
        .unwrap();
    channel
}
async fn authenticate(channel: &mut AcpAttachment) {
    let req = auth("1e0", "good");
    channel.sender().send(req.clone()).await.unwrap();
    let response = next(channel).await;
    response.validate_response_to(&req).unwrap();
    assert!(response.value().get("result").unwrap().is_object());
    assert!(response.raw_json().contains("9007199254740993"));
    assert!(response.raw_json().contains("1e0"));
    assert_eq!(
        response.value()["result"]["_meta"]["$serde_json::private::Number"],
        "ordinary"
    );
}

#[tokio::test]
async fn explicit_auth_does_not_create_and_helper_reuses_exact_private_original_intent_without_ready_installation(
) {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[], &log).await;
    let mut channel = open(&engine, &proof).await;
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::AwaitingAuthentication
    );
    assert!(channel.sender().send(create("2")).await.is_err());
    authenticate(&mut channel).await;
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::AuthenticatedNoSession
    );
    assert_eq!(
        count(&log, "initialize"),
        1,
        "cached public initialize never renegotiates native"
    );
    assert_eq!(count(&log, "session/new"), 1, "authenticate never creates");
    assert!(channel
        .sender()
        .send(request(
            "3",
            "session/new",
            r#"{"cwd":"/tmp","mcpServers":[]}"#
        ))
        .await
        .is_err());
    for params in [r#"{"cwd":"/tmp"}"#, r#"{"_meta":{}}"#, "null", "[]"] {
        assert!(channel
            .sender()
            .send(request("4", "_nexus/resume_initial_launch", params))
            .await
            .is_err());
    }
    let helper = create("9007199254740993");
    channel.sender().send(helper.clone()).await.unwrap();
    let response = next(&mut channel).await;
    response.validate_response_to(&helper).unwrap();
    assert_eq!(
        response.value()["result"],
        serde_json::json!({"nativeSessionCreated":true,"promotionRequired":true})
    );
    assert!(!response.raw_json().contains("private-created-native-root"));
    assert!(!response.raw_json().contains("private-fixture-key"));
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::NativeSessionCreated
    );
    let receipt = engine
        .take_initial_launch_completion(&proof)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.native_root(), "private-created-native-root");
    assert_eq!(receipt.process_ids(), engine.runtime_process_ids());
    engine
        .validate_initial_launch_completion(&receipt)
        .await
        .unwrap();
    assert!(!format!("{receipt:?}").contains("private-created-native-root"));
    assert!(engine
        .take_initial_launch_completion(&proof)
        .await
        .unwrap()
        .is_none());
    assert!(engine.acp_session_id().await.is_none());
    assert!(engine.acp_state().await.unwrap()["session"].is_null());
    assert!(engine.attach_acp(&target()).await.is_err());
    assert!(channel.sender().send(create("5")).await.is_err());
    assert!(channel.sender().send(auth("6", "good")).await.is_err());
    assert!(channel
        .sender()
        .send(request("7", "logout", "{}"))
        .await
        .is_err());
    let requests = witness(&log);
    let news: Vec<_> = requests
        .iter()
        .filter(|m| m.method() == Some("session/new"))
        .collect();
    assert_eq!(news.len(), 2);
    let fields = |m: &AcpMessage| {
        let mut value: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(m.raw_json()).unwrap();
        value.remove("id");
        serde_json::to_string(&value).unwrap()
    };
    assert!(
        fields(news[0]) == fields(news[1]),
        "reuse exact original token stream excluding correlation, no MCP/key reconstruction"
    );
    assert_ne!(news[0].id(), news[1].id());
    assert!(news[1]
        .raw_json()
        .contains("private-fixture-key-never-expose"));
    channel.close().await.unwrap();
    engine.kill().await;
    assert!(engine
        .validate_initial_launch_completion(&receipt)
        .await
        .is_err());
}

#[tokio::test]
async fn raw_auth_selection_rejects_terminal_unknown_duplicate_and_nonexact_ids_before_native_effects(
) {
    for extra in [
        r#"{"type":"terminal","id":"bad","name":"Bad","args":[]}"#,
        r#"{"type":"unknown","id":"bad","name":"Bad"}"#,
        r#"{"type":null,"id":"bad","name":"Bad"}"#,
        r#"{"type":"agent","id":"bad","name":"Bad"},{"id":"bad","name":"Duplicate"}"#,
    ] {
        let files = Files::new();
        let log = files.path("wire");
        let init = format!(
            r#"{{"protocolVersion":1,"agentCapabilities":{{}},"authMethods":[{{"id":"good","name":"Good"}},{extra}]}}"#
        );
        let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", &init)], &log).await;
        let mut channel = open(&engine, &proof).await;
        for id in ["bad", "unoffered", "GOOD"] {
            assert!(channel.sender().send(auth("1", id)).await.is_err());
        }
        assert_eq!(count(&log, "authenticate"), 0);
        authenticate(&mut channel).await;
        assert_eq!(count(&log, "authenticate"), 1);
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn offered_agent_and_default_ids_are_unicode_exact_and_native_errors_remain_lossless() {
    for method_type in ["", r#", "type":"agent""#] {
        let files = Files::new();
        let log = files.path("wire");
        let init = format!(
            r#"{{"protocolVersion":1,"authMethods":[{{"id":"é-🔒","name":"Native"{method_type}}}]}}"#
        );
        let error = r#"{"code":-3.2e4,"message":"native refusal","data":{"n":9007199254740993,"x":1e0,"$serde_json::private::RawValue":"ordinary"}}"#;
        let (engine, proof) = start(
            &[
                ("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", &init),
                ("FAKE_ACP_PROTOCOL_AUTH_ERROR", error),
            ],
            &log,
        )
        .await;
        let mut channel = open(&engine, &proof).await;
        assert!(channel.sender().send(auth("1", "é-🔒")).await.is_err());
        let req = auth("1e0", "é-🔒");
        channel.sender().send(req.clone()).await.unwrap();
        let response = next(&mut channel).await;
        response.validate_response_to(&req).unwrap();
        assert!(response.raw_json().contains(error));
        assert_eq!(
            engine.bootstrap_phase(&proof).await.unwrap(),
            AcpBootstrapPhase::AwaitingAuthentication
        );
        assert!(channel.sender().send(create("2")).await.is_err());
        assert_eq!(count(&log, "session/new"), 1);
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn nonobject_auth_results_never_authorize_creation() {
    for result in ["true", "null", "[]", "1"] {
        let files = Files::new();
        let log = files.path("wire");
        let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_AUTH_RESULT", result)], &log).await;
        let mut channel = open(&engine, &proof).await;
        channel.sender().send(auth("1", "good")).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(3), channel.recv())
            .await
            .unwrap();
        assert!(channel.sender().send(create("2")).await.is_err());
        let completion = engine.take_initial_launch_completion(&proof).await;
        assert!(completion.is_err() || completion.unwrap().is_none());
        assert_eq!(count(&log, "session/new"), 1);
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn only_actual_object_logout_capability_is_offered() {
    for capability in ["null", "false", "true", "[]", r#"{}"#] {
        let files = Files::new();
        let log = files.path("wire");
        let init = format!(
            r#"{{"protocolVersion":1,"agentCapabilities":{{"auth":{{"logout":{capability}}}}},"authMethods":[{{"id":"good","name":"Good"}}]}}"#
        );
        let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", &init)], &log).await;
        let channel = engine
            .attach_acp_bootstrap(&target(), &proof)
            .await
            .unwrap();
        assert_eq!(
            channel.profile().send_methods.contains("logout"),
            capability == "{}"
        );
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn only_unambiguous_offered_agent_methods_advertise_authenticate() {
    for (methods, offered) in [
        ("[]", false),
        (
            r#"[{"type":"terminal","id":"native","name":"Native","args":[]}]"#,
            false,
        ),
        (
            r#"[{"id":"native","name":"Native"},{"type":"agent","id":"native","name":"Duplicate"}]"#,
            false,
        ),
        (r#"[{"type":"agent","id":"native","name":"Native"}]"#, true),
        (r#"[{"id":"native","name":"Native"}]"#, true),
    ] {
        let files = Files::new();
        let log = files.path("wire");
        let init = format!(r#"{{"protocolVersion":1,"authMethods":{methods}}}"#);
        let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", &init)], &log).await;
        let channel = engine
            .attach_acp_bootstrap(&target(), &proof)
            .await
            .unwrap();
        assert_eq!(
            channel.profile().send_methods.contains("authenticate"),
            offered
        );
        assert_eq!(count(&log, "authenticate"), 0);
        channel.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn rootless_initialize_retains_native_auth_advertisement_and_executable_methods() {
    let files = Files::new();
    let log = files.path("wire");
    let native = r#"{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"fork":{}},"mcpCapabilities":{"http":true},"auth":{"logout":{"_meta":{"x":1e0}},"futureAuth":{"huge":1e400}}},"authMethods":[{"id":"good","name":"Good","_meta":{"x":1e0}}],"_meta":{"exact":9007199254740993,"huge":1e400,"$serde_json::private::RawValue":"ordinary"}}"#;
    let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", native)], &log).await;
    let state = engine.acp_state().await.unwrap();
    let mut channel = engine
        .attach_acp_bootstrap(&target(), &proof)
        .await
        .unwrap();
    assert!(channel.profile().send_methods.contains("authenticate"));
    assert!(channel.profile().send_methods.contains("logout"));
    let initialize = request("1e0", "initialize", r#"{"protocolVersion":1}"#);
    channel.sender().send(initialize.clone()).await.unwrap();
    let response = next(&mut channel).await;
    response.validate_response_to(&initialize).unwrap();
    assert_eq!(
        count(&log, "initialize"),
        1,
        "bootstrap read reuses native snapshot"
    );
    let original = AcpMessage::parse(
        1,
        &format!(r#"{{"jsonrpc":"2.0","id":0,"result":{native}}}"#),
    )
    .unwrap();
    assert_eq!(
        response.value()["result"]["authMethods"],
        original.value()["result"]["authMethods"]
    );
    assert_eq!(
        response.value()["result"]["agentCapabilities"]["auth"],
        original.value()["result"]["agentCapabilities"]["auth"]
    );
    assert_eq!(
        response.value()["result"]["agentCapabilities"]["loadSession"],
        false
    );
    assert!(response.value()["result"]["agentCapabilities"]
        .get("mcpCapabilities")
        .is_none());
    assert!(response.value()["result"]["agentCapabilities"]
        .get("sessionCapabilities")
        .is_none());
    for raw in [
        r#""authMethods":[{"id":"good","name":"Good","_meta":{"x":1e0}}]"#,
        r#""logout":{"_meta":{"x":1e0}}"#,
        r#""futureAuth":{"huge":1e400}"#,
        r#""exact":9007199254740993"#,
        r#""huge":1e400"#,
        r#""$serde_json::private::RawValue":"ordinary"#,
    ] {
        assert!(
            response.raw_json().contains(raw),
            "lost native auth/extension token: {raw}"
        );
    }
    authenticate(&mut channel).await;
    let logout = request("2", "logout", "{}");
    channel.sender().send(logout.clone()).await.unwrap();
    let response = next(&mut channel).await;
    response.validate_response_to(&logout).unwrap();
    assert!(response.value()["result"].is_object());
    assert_eq!(count(&log, "authenticate"), 1);
    assert_eq!(count(&log, "logout"), 1);
    assert_eq!(count(&log, "session/new"), 1);
    assert_eq!(engine.acp_state().await.unwrap(), state);
    assert!(engine.acp_session_id().await.is_none());
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn logout_invalidates_auth_success_without_creating_or_installing_a_root() {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[], &log).await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    let logout = request("2", "logout", "{}");
    channel.sender().send(logout.clone()).await.unwrap();
    let response = next(&mut channel).await;
    response.validate_response_to(&logout).unwrap();
    assert!(response.raw_json().contains("9007199254740993"));
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::AwaitingAuthentication
    );
    assert!(channel.sender().send(create("3")).await.is_err());
    assert_eq!(count(&log, "session/new"), 1);
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn exact_native_creation_error_spends_the_single_continuation_without_rearming_original_proof(
) {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_CREATION_ERROR", "1")], &log).await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    let req = create("2");
    channel.sender().send(req.clone()).await.unwrap();
    let response = next(&mut channel).await;
    response.validate_response_to(&req).unwrap();
    assert_eq!(response.value()["error"]["code"], -32000);
    assert!(response.value()["error"]["data"].is_null());
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::InitialCreationFailed
    );
    assert!(channel.sender().send(create("3")).await.is_err());
    assert_eq!(count(&log, "session/new"), 2);
    assert!(engine
        .take_initial_launch_completion(&proof)
        .await
        .unwrap()
        .is_none());
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn close_during_emitted_creation_joins_scope_but_never_retries_or_borrows_a_successor_scope()
{
    let files = Files::new();
    let log = files.path("wire");
    let gate = files.path("creation-gate");
    let (engine, proof) = start(
        &[("FAKE_ACP_PROTOCOL_CREATION_GATE", gate.to_str().unwrap())],
        &log,
    )
    .await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    channel.sender().send(create("2")).await.unwrap();
    wait_file(&gate).await;
    tokio::time::timeout(Duration::from_secs(1), channel.close())
        .await
        .unwrap()
        .unwrap();
    let mut successor = open(&engine, &proof).await;
    assert!(successor.sender().send(create("3")).await.is_err());
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while engine.bootstrap_phase(&proof).await.unwrap()
            != AcpBootstrapPhase::NativeSessionCreated
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), successor.recv())
            .await
            .is_err(),
        "old response cannot be rebound to successor"
    );
    assert!(engine
        .take_initial_launch_completion(&proof)
        .await
        .unwrap()
        .is_some());
    assert_eq!(count(&log, "session/new"), 2);
    successor.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn uncertainty_and_retired_owner_never_offer_a_second_creation_or_current_receipt() {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_CREATION_EOF", "1")], &log).await;
    let mut channel = open(&engine, &proof).await;
    authenticate(&mut channel).await;
    channel.sender().send(create("2")).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), channel.recv())
        .await
        .unwrap();
    assert!(channel.sender().send(create("3")).await.is_err());
    assert!(engine
        .attach_acp_bootstrap(&target(), &proof)
        .await
        .is_err());
    assert_eq!(count(&log, "session/new"), 2);
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn stale_proof_foreign_engine_and_nonrootless_target_cannot_open_bootstrap_scope() {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[], &log).await;
    assert!(AcpEngine::new()
        .attach_acp_bootstrap(&target(), &proof)
        .await
        .is_err());
    let mut primary = target();
    primary.conversation_id = Some("primary".into());
    assert!(engine.attach_acp_bootstrap(&primary, &proof).await.is_err());
    engine.kill().await;
    assert!(engine
        .attach_acp_bootstrap(&target(), &proof)
        .await
        .is_err());
    assert!(engine.bootstrap_phase(&proof).await.is_err());
}

#[tokio::test]
async fn auth_control_lifetime_cap_survives_close_reopen() {
    let files = Files::new();
    let log = files.path("wire");
    let (engine, proof) = start(&[], &log).await;
    for _ in 0..8 {
        let mut channel = open(&engine, &proof).await;
        authenticate(&mut channel).await;
        channel.close().await.unwrap();
    }
    let channel = open(&engine, &proof).await;
    assert!(channel.sender().send(auth("2", "good")).await.is_err());
    assert_eq!(count(&log, "authenticate"), 8);
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn auth_and_logout_share_the_same_lifetime_control_ceiling_and_raw_native_errors() {
    let files = Files::new();
    let log = files.path("wire");
    let error = r#"{"code":-32042,"message":"native logout refusal","data":{"n":9007199254740993,"x":1e0}}"#;
    let (engine, proof) = start(&[("FAKE_ACP_PROTOCOL_LOGOUT_ERROR", error)], &log).await;
    let mut channel = open(&engine, &proof).await;
    for _ in 0..4 {
        authenticate(&mut channel).await;
        let req = request("2", "logout", "{}");
        channel.sender().send(req.clone()).await.unwrap();
        let response = next(&mut channel).await;
        response.validate_response_to(&req).unwrap();
        assert!(response.raw_json().contains(error));
        assert_eq!(
            engine.bootstrap_phase(&proof).await.unwrap(),
            AcpBootstrapPhase::AwaitingAuthentication
        );
        assert!(channel.sender().send(create("3")).await.is_err());
    }
    assert!(channel.sender().send(auth("4", "good")).await.is_err());
    assert!(channel
        .sender()
        .send(request("5", "logout", "{}"))
        .await
        .is_err());
    assert_eq!(count(&log, "authenticate"), 4);
    assert_eq!(count(&log, "logout"), 4);
    assert_eq!(count(&log, "session/new"), 1);
    channel.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn emitted_auth_remains_the_only_active_control_after_its_scope_closes() {
    let files = Files::new();
    let log = files.path("wire");
    let gate = files.path("auth-gate");
    let (engine, proof) = start(
        &[("FAKE_ACP_PROTOCOL_AUTH_GATE", gate.to_str().unwrap())],
        &log,
    )
    .await;
    let channel = open(&engine, &proof).await;
    channel.sender().send(auth("1", "good")).await.unwrap();
    wait_file(&gate).await;
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::Authenticating
    );
    assert!(channel.sender().send(auth("2", "good")).await.is_err());
    assert!(channel
        .sender()
        .send(request("3", "logout", "{}"))
        .await
        .is_err());
    tokio::time::timeout(Duration::from_secs(1), channel.close())
        .await
        .unwrap()
        .unwrap();
    let mut successor = open(&engine, &proof).await;
    assert!(successor.sender().send(auth("4", "good")).await.is_err());
    assert!(successor.sender().send(create("5")).await.is_err());
    assert_eq!(count(&log, "authenticate"), 1);
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while engine.bootstrap_phase(&proof).await.unwrap()
            != AcpBootstrapPhase::AuthenticatedNoSession
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), successor.recv())
            .await
            .is_err(),
        "an old auth reply cannot be rebound to a successor scope"
    );
    assert_eq!(count(&log, "session/new"), 1);
    successor.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn native_auth_success_is_not_reclassified_as_uncertain_when_only_public_delivery_overflows()
{
    let files = Files::new();
    let log = files.path("wire");
    let engine = AcpEngine::new()
        .with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods)
        .with_bridge_limits(AcpBridgeLimits {
            public_frame_bytes: 512,
            public_queued_bytes: 1024,
            receive_frames: 4,
            receive_bytes: 1024,
            native_frame_bytes: 16 * 1024,
            native_buffer_bytes: 64 * 1024,
            native_inflight: 16,
            ..Default::default()
        })
        .unwrap();
    let result = format!(r#"{{"_meta":{{"native":"{}"}}}}"#, "x".repeat(2048));
    let (engine, proof) =
        start_with_engine(engine, &[("FAKE_ACP_PROTOCOL_AUTH_RESULT", &result)], &log).await;
    let mut channel = open(&engine, &proof).await;
    channel.sender().send(auth("1", "good")).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(3), channel.recv())
        .await
        .unwrap()
        .is_err());
    assert_eq!(
        engine.bootstrap_phase(&proof).await.unwrap(),
        AcpBootstrapPhase::AuthenticatedNoSession
    );
    channel.close().await.unwrap();
    let mut successor = open(&engine, &proof).await;
    successor.sender().send(create("2")).await.unwrap();
    assert_eq!(
        next(&mut successor).await.value()["result"]["promotionRequired"],
        true
    );
    assert_eq!(count(&log, "authenticate"), 1);
    assert_eq!(count(&log, "session/new"), 2);
    successor.close().await.unwrap();
    engine.kill().await;
}

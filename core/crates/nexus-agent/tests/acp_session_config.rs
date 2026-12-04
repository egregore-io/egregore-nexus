use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_contracts::acp::AcpMessage;
use serde_json::json;
#[allow(dead_code)]
#[path = "../src/adapter/raw_transport.rs"]
mod raw_transport;
#[allow(dead_code)]
#[path = "../src/adapter/session_config.rs"]
mod session_config;

const PRIMARY_CONFIG: &str = r#"{"sessionId":"fake-session-1","configOptions":[{"id":"effort","name":"Effort","type":"select","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]}],"modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"},{"id":"code","name":"Code"}]}}"#;
const CONFIG_RESULT: &str = r#"{"configOptions":[{"id":"dependent","name":"Dependent","type":"select","currentValue":"new","options":[{"value":"new","name":"New"}],"_meta":{"exact":9007199254740993,"spelling":1e0}}],"_meta":{"nullable":null,"exact":9007199254740993,"spelling":1e0,"$serde_json::private::Number":"ordinary"}}"#;
const BOOLEAN_PRIMARY: &str = r#"{"sessionId":"fake-session-1","configOptions":[{"id":"toggle","name":"Toggle","type":"boolean","currentValue":false,"_meta":{"nullable":null,"exact":9007199254740993}},{"id":"dependent","name":"Dependent","type":"select","currentValue":"old","options":[{"group":"g","name":"Group","options":[{"value":"old","name":"Old"}]}]}]}"#;
const BOOLEAN_RESULT: &str = r#"{"configOptions":[{"id":"toggle","name":"Toggle","type":"boolean","currentValue":"__BOOLEAN_VALUE__","_meta":{"nullable":null,"spelling":1e0,"exact":9007199254740993}},{"id":"dependent","name":"Dependent","type":"select","currentValue":"new","options":[{"group":"g","name":"Group","options":[{"value":"new","name":"New"}]}],"_meta":{"changed":true}}],"_meta":{"nullable":null,"spelling":1e0,"exact":9007199254740993}}"#;

async fn public_boolean_initialize(attached: &mut nexus_contracts::AcpAttachment) {
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).unwrap()).await.unwrap();
    assert_eq!(
        channel_message(attached).await.message().value()["result"]["protocolVersion"],
        1
    );
}

#[tokio::test]
async fn public_boolean_opt_out_rejects_every_full_catalog_setter_before_native_effect() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    for capabilities in [
        None,
        Some(json!({})),
        Some(json!({"session":null})),
        Some(json!({"session":{"configOptions":null}})),
        Some(json!({"session":{"configOptions":{"boolean":null}}})),
    ] {
        let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
        if let Some(capabilities) = capabilities {
            let request = json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":capabilities}});
            attached
                .sender()
                .send(AcpMessage::parse(1, &request.to_string()).unwrap())
                .await
                .unwrap();
            channel_message(&mut attached).await;
        }
        for params in [
            json!({"sessionId":"primary","configId":"toggle","type":"boolean","value":false}),
            json!({"sessionId":"primary","configId":"dependent","value":"old"}),
        ] {
            let request = json!({"jsonrpc":"2.0","id":1,"method":"session/set_config_option","params":params});
            assert!(
                attached
                    .sender()
                    .send(AcpMessage::parse(1, &request.to_string()).unwrap())
                    .await
                    .is_err(),
                "even select mutation returns a full boolean-bearing catalog"
            );
        }
        attached.close().await.unwrap();
    }
    engine.kill().await;
    assert!(!witness.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn public_boolean_opt_out_closes_unsolicited_config_without_stripping_native_state() {
    let update = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"toggle","name":"Toggle","type":"boolean","currentValue":true}]}}]"#;
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            ("FAKE_ACP_PROTOCOL_UPDATES", update),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#).unwrap()).await.unwrap();
    let delivery = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap();
    assert!(
        delivery.is_err(),
        "unnegotiated boolean config must fail visibly, not disclose or strip full state"
    );
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"],
        true
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn public_boolean_opt_out_blocks_session_creation_before_native_effect() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("creations");
    let engine = protocol_engine(
        &[(
            "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
            witness.to_str().unwrap(),
        )],
        LaunchCtx {
            cwd: Some("/tmp".into()),
            acp_session_creation:
                nexus_agent::adapter::engine::AcpSessionCreation::RestrictedWorkspace,
            ..Default::default()
        },
    )
    .await;
    let attached = engine.attach_acp(&channel_target()).await.unwrap();
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap();
    assert!(attached.sender().send(request).await.is_err());
    attached.close().await.unwrap();
    engine.kill().await;
    let calls: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(witness).unwrap()).unwrap();
    assert_eq!(calls["count"], 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn public_boolean_duplicate_initialize_cannot_switch_the_captured_scope_contract() {
    let engine = protocol_engine(&[], LaunchCtx::default()).await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    public_boolean_initialize(&mut attached).await;
    let optout = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#).unwrap();
    assert!(attached.sender().send(optout).await.is_err());
    public_boolean_initialize(&mut attached).await;
    attached.close().await.unwrap();
    let mut opted_out = engine.attach_acp(&channel_target()).await.unwrap();
    let initialize = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#).unwrap();
    opted_out.sender().send(initialize).await.unwrap();
    channel_message(&mut opted_out).await;
    let upgrade = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":4,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).unwrap();
    assert!(opted_out.sender().send(upgrade).await.is_err());
    opted_out.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn public_boolean_guard_does_not_reinterpret_prompt_or_nonconfig_update_extensions() {
    let update = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ordinary"},"configOptions":[{"type":"boolean","currentValue":true,"_meta":{"exact":1e0}}]}}]"#;
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_EXTENSION_CONFIG", "1"),
            ("FAKE_ACP_PROTOCOL_UPDATES", update),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let initialize = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#).unwrap();
    attached.sender().send(initialize).await.unwrap();
    assert_eq!(
        channel_message(&mut attached).await.message().value()["result"]["configOptions"][0]
            ["currentValue"],
        true,
        "initialize's unrelated extension field is not session configuration"
    );
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[],"_meta":{"configOptions":[{"type":"boolean","currentValue":false}]}}}"#).unwrap()).await.unwrap();
    let update = channel_message(&mut attached).await;
    assert!(update.message().raw_json().contains(r#""exact":1e0"#));
    assert_eq!(
        update.message().value()["params"]["update"]["sessionUpdate"],
        "agent_message_chunk"
    );
    let extension = channel_message(&mut attached).await;
    assert_eq!(extension.message().method(), Some("_fixture/config_update"));
    assert!(extension.message().raw_json().contains(r#""exact":1e0"#));
    let response = channel_message(&mut attached).await;
    assert_eq!(
        response.message().value()["result"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        response.message().value()["result"]["configOptions"][0]["type"],
        "boolean"
    );
    assert_eq!(
        response.message().value()["result"]["_meta"]["_meta"]["configOptions"][0]["currentValue"],
        false
    );
    assert!(response.message().raw_json().contains(r#""exact":1e0"#));
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn unexpected_boolean_full_setter_result_closes_scope_but_retains_actual_native_state() {
    let result = BOOLEAN_RESULT.replace("\"__BOOLEAN_VALUE__\"", "true");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", &result),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    attached.sender().send(setter_request("1e0")).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"],
        true,
        "already emitted mutation is not rolled back or called no-effect"
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[test]
fn boolean_initialize_overlay_preserves_other_tokens_and_refuses_foreign_containers() {
    let raw = r#"{"jsonrpc":"2.0","id":1e0,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"fs":{"readTextFile":false},"terminal":false,"session":{"configOptions":{"_meta":{"exact":1e400},"boolean":{"_meta":{"nil":null}}},"_meta":{"huge":9007199254740993}}},"_meta":{"absentContrast":null}},"_meta":{"raw":1e0}}"#;
    let augmented = raw_transport::initialize_boolean_config(raw).unwrap();
    for token in [
        r#""id":1e0"#,
        r#""exact":1e400"#,
        r#""huge":9007199254740993"#,
        r#""nil":null"#,
        r#""raw":1e0"#,
    ] {
        assert!(augmented.contains(token), "token changed: {token}");
    }
    assert_eq!(
        AcpMessage::parse(1, raw).unwrap().value(),
        AcpMessage::parse(1, &augmented).unwrap().value()
    );
    for capabilities in [
        "null",
        "[]",
        "false",
        r#"{"session":null}"#,
        r#"{"session":{"configOptions":null}}"#,
        r#"{"session":{"configOptions":{"boolean":null}}}"#,
        r#"{"session":{"configOptions":{"boolean":true}}}"#,
    ] {
        let raw = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":1,"clientCapabilities":{capabilities}}}}}"#
        );
        assert!(raw_transport::initialize_boolean_config(&raw).is_err());
    }
    let missing =
        r#"{"jsonrpc":"2.0","id":null,"method":"initialize","params":{"protocolVersion":1}}"#;
    let amended = AcpMessage::parse(
        1,
        &raw_transport::initialize_boolean_config(missing).unwrap(),
    )
    .unwrap();
    assert_eq!(
        amended.value()["params"]["clientCapabilities"]["session"]["configOptions"]["boolean"],
        json!({})
    );
    assert!(amended.value()["params"]["clientCapabilities"]
        .get("terminal")
        .is_none());
    assert!(amended.value()["params"]["clientCapabilities"]
        .get("fs")
        .is_none());
}

#[tokio::test]
async fn boolean_malformed_wrong_type_and_unoffered_values_never_emit_native_setters() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_BOOLEAN_CONFIG", "1"),
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    public_boolean_initialize(&mut attached).await;
    let before = engine.acp_state().await.unwrap();
    for (kind, value, config) in [
        (None, json!(false), "toggle"),
        (Some("boolean"), json!("false"), "toggle"),
        (Some("boolean"), json!("true"), "toggle"),
        (Some("boolean"), json!(0), "toggle"),
        (Some("boolean"), json!(1), "toggle"),
        (Some("boolean"), json!(null), "toggle"),
        (Some("boolean"), json!({}), "toggle"),
        (Some("value_id"), json!(false), "toggle"),
        (Some("boolean"), json!(false), "dependent"),
        (Some("boolean"), json!(true), "missing"),
    ] {
        let mut params = json!({"sessionId":"primary","configId":config,"value":value});
        if let Some(kind) = kind {
            params["type"] = json!(kind);
        }
        let wire =
            json!({"jsonrpc":"2.0","id":1,"method":"session/set_config_option","params":params});
        if let Ok(message) = AcpMessage::parse(1, &wire.to_string()) {
            assert!(attached.sender().send(message).await.is_err());
        }
        params["sessionId"] = json!("fake-session-1");
        assert!(engine
            .acp_call("session/set_config_option", params)
            .await
            .is_err());
    }
    assert_eq!(engine.acp_state().await.unwrap(), before);
    attached.close().await.unwrap();
    engine.kill().await;
    assert!(
        !witness.exists(),
        "no invalid boolean can reach native enqueue"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn boolean_configuration_requires_successful_native_acp_not_just_an_option() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_VERSION_TWO", "1"),
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    assert!(engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId":"fake-session-1","configId":"toggle","type":"boolean","value":false})
        )
        .await
        .is_err());
    assert!(engine.attach_acp(&channel_target()).await.is_err());
    engine.kill().await;
    assert!(!witness.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn boolean_update_is_authoritative_before_public_delivery_and_permission_can_cancel_pending_prompt(
) {
    let update = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"toggle","name":"Native replacement","type":"boolean","currentValue":true,"_meta":{"exact":9007199254740993,"nullable":null,"spelling":1e0}}]}}]"#;
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_BOOLEAN_CONFIG", "1"),
            ("FAKE_ACP_PROTOCOL_BOOLEAN_ECHO", "1"),
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", BOOLEAN_RESULT),
            ("FAKE_ACP_PROTOCOL_SETTER_UPDATES", update),
            ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    public_boolean_initialize(&mut attached).await;
    let sender = attached.sender();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"prompt","method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#).unwrap()).await.unwrap();
    let callback = channel_message(&mut attached).await;
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":-0,"method":"session/set_config_option","params":{"sessionId":"primary","configId":"toggle","type":"boolean","value":false}}"#).unwrap()).await.unwrap();
    let response = channel_message(&mut attached).await;
    assert_eq!(
        response.message().value()["result"]["configOptions"][0]["currentValue"],
        false
    );
    let update = channel_message(&mut attached).await;
    assert!(update.message().raw_json().contains(r#""spelling":1e0"#));
    assert_eq!(update.message().value()["params"]["sessionId"], "primary");
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"],
        update.message().value()["params"]["update"]["configOptions"]
    );
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"],
        true,
        "later native evidence, not requested false, is current"
    );
    let answer = AcpMessage::parse(
        1,
        &format!(
            r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"cancelled"}}}}}}"#,
            callback.message().id().unwrap()
        ),
    )
    .unwrap();
    sender
        .answer(callback.request_ticket().unwrap().clone(), answer)
        .await
        .unwrap();
    let completed = channel_message(&mut attached).await;
    assert_eq!(
        completed.message().value()["result"]["stopReason"],
        "cancelled"
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn boolean_initialize_augmented_frame_is_charged_before_native_enqueue() {
    use agent_client_protocol::{
        schema::{
            v1::{InitializeRequest, RequestId},
            ProtocolVersion,
        },
        JsonRpcMessage, RawJsonRpcMessage,
    };
    let untyped = InitializeRequest::new(ProtocolVersion::LATEST)
        .to_untyped_message()
        .unwrap();
    let preview = RawJsonRpcMessage::request(
        untyped.method,
        untyped.params,
        RequestId::Str("00000000-0000-0000-0000-000000000000".into()),
    )
    .unwrap();
    let original = serde_json::to_string(&preview).unwrap();
    let augmented = raw_transport::initialize_boolean_config(&original).unwrap();
    assert!(augmented.len() > original.len());
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("initialize");
    let engine = AcpEngine::new()
        .with_bridge_limits(nexus_agent::adapter::engine::AcpBridgeLimits {
            public_frame_bytes: 1,
            public_queued_bytes: 2,
            native_frame_bytes: original.len(),
            native_buffer_bytes: 4096,
            ..Default::default()
        })
        .unwrap();
    let mut cmd = command();
    cmd.env.extend([
        ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
        (
            "FAKE_ACP_PROTOCOL_INITIALIZE_WITNESS".into(),
            witness.to_str().unwrap().into(),
        ),
    ]);
    assert!(engine.spawn_and_initialize(&cmd).await.is_err());
    engine.kill().await;
    assert!(
        !witness.exists(),
        "old preview fits but actual augmented frame must refuse BEFORE native enqueue"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pinned_typed_boolean_request_matches_stable_wire_without_string_coercion() {
    use agent_client_protocol::schema::v1::SetSessionConfigOptionRequest;
    for value in [false, true] {
        let wire =
            json!({"sessionId":"primary","configId":"toggle","type":"boolean","value":value});
        let typed: SetSessionConfigOptionRequest = serde_json::from_value(wire.clone())
            .expect("the pinned native SDK must decode the actual boolean variant");
        assert_eq!(serde_json::to_value(typed).unwrap(), wire);
    }
}

#[tokio::test]
async fn boolean_native_initialize_advertises_only_the_actual_opt_in_on_wire() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("initialize");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_BOOLEAN_CONFIG", "1"),
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            (
                "FAKE_ACP_PROTOCOL_INITIALIZE_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let raw = std::fs::read_to_string(witness).unwrap();
    let initialize = AcpMessage::parse(1, &raw).unwrap();
    assert_eq!(
        initialize.value()["params"]["clientCapabilities"]["session"]["configOptions"]["boolean"],
        json!({})
    );
    assert_eq!(
        initialize.value()["params"]["clientCapabilities"]["terminal"],
        false
    );
    assert_ne!(
        initialize.value()["params"]["clientCapabilities"]["fs"]["readTextFile"],
        true
    );
    assert_ne!(
        initialize.value()["params"]["clientCapabilities"]["fs"]["writeTextFile"],
        true
    );
    assert!(initialize.value()["id"].is_string());
    assert_eq!(
        engine.acp_state().await.unwrap()["session"],
        serde_json::from_str::<serde_json::Value>(BOOLEAN_PRIMARY).unwrap()
    );
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn boolean_raw_and_existing_facade_preserve_false_true_and_full_native_catalog() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_BOOLEAN_CONFIG", "1"),
            ("FAKE_ACP_PROTOCOL_BOOLEAN_ECHO", "1"),
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", BOOLEAN_PRIMARY),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", BOOLEAN_RESULT),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    public_boolean_initialize(&mut attached).await;
    for value in [false, true] {
        let raw = format!(
            r#"{{"jsonrpc":"2.0","id":1e0,"method":"session/set_config_option","params":{{"sessionId":"primary","configId":"toggle","type":"boolean","value":{value},"_meta":{{"spelling":1e0,"exact":9007199254740993,"nullable":null}}}}}}"#
        );
        let request = AcpMessage::parse(1, &raw).unwrap();
        attached
            .sender()
            .send(request.clone())
            .await
            .expect("negotiated boolean raw setter");
        let response = channel_message(&mut attached).await;
        response.message().validate_response_to(&request).unwrap();
        let expected_raw = BOOLEAN_RESULT.replace(
            "\"__BOOLEAN_VALUE__\"",
            if value { "true" } else { "false" },
        );
        assert!(response.message().raw_json().contains(&expected_raw));
        assert!(response.message().raw_json().contains(r#""id":1e0"#));
        assert_eq!(
            engine.acp_state().await.unwrap()["session"]["configOptions"],
            response.message().value()["result"]["configOptions"]
        );
        let facade = engine.acp_call("session/set_config_option", json!({"sessionId":"fake-session-1","configId":"toggle","type":"boolean","value":value})).await.expect("same negotiated boolean facade setter");
        assert_eq!(facade["configOptions"][0]["currentValue"], value);
        assert_eq!(
            facade["configOptions"][1]["options"][0]["options"][0]["value"],
            "new"
        );
        assert_eq!(facade["_meta"]["exact"].to_string(), "9007199254740993");
        assert!(facade["_meta"]["nullable"].is_null());
        assert_eq!(
            engine.acp_state().await.unwrap()["session"]["configOptions"],
            facade["configOptions"]
        );
    }
    attached.close().await.unwrap();
    engine.kill().await;
    let requests: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(witness).unwrap()).unwrap();
    assert_eq!(requests.len(), 4);
    for (raw, expected) in requests.iter().zip([false, false, true, true]) {
        let request = AcpMessage::parse(1, raw).unwrap();
        assert_eq!(request.value()["params"]["type"], "boolean");
        assert_eq!(request.value()["params"]["value"].as_bool(), Some(expected));
        assert_eq!(request.value()["params"]["sessionId"], "fake-session-1");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn initialize_snapshot_precedes_native_state_guard_in_the_active_handshake() {
    // Deterministic lock-order regression, not a claim to force a runtime interleaving.
    // The reader acquires BridgeState -> NativeSessionState; startup must never invert it.
    let engine = include_str!("../src/adapter/engine.rs");
    let handshake = engine
        .split_once("match init {")
        .unwrap()
        .1
        .split_once("// Step 2")
        .unwrap()
        .0;
    let bridge_snapshot = handshake.find("protocol.initialize()").unwrap();
    let collector_guard = handshake
        .find("let mut state = native_state.lock().unwrap();")
        .unwrap();
    assert!(bridge_snapshot < collector_guard,
        "initialize must capture its Bridge snapshot before holding NativeSessionState; immediate native updates otherwise form a lock cycle");
}

#[tokio::test]
async fn immediate_post_initialize_update_keeps_handshake_and_primary_configuration_live() {
    // Integration control: the native peer emits the update immediately after initialize.
    // The source-order regression above deterministically guards the prohibited lock cycle.
    let engine = tokio::time::timeout(std::time::Duration::from_secs(3), protocol_engine(&[
        ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
        ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", CONFIG_RESULT),
        ("FAKE_ACP_PROTOCOL_POST_INITIALIZE_UPDATES", r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"config_option_update","configOptions":[]}}]"#),
    ], LaunchCtx::default())).await.expect("immediate native update must not deadlock initialize");
    let state = engine.acp_state().await.unwrap();
    assert_eq!(state["initialize"]["protocolVersion"], 1);
    assert_eq!(
        state["session"],
        serde_json::from_str::<serde_json::Value>(PRIMARY_CONFIG).unwrap()
    );
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    attached.sender().send(setter_request("1")).await.unwrap();
    let response = channel_message(&mut attached).await;
    assert!(response.message().raw_json().contains(CONFIG_RESULT));
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"],
        serde_json::from_str::<serde_json::Value>(CONFIG_RESULT).unwrap()["configOptions"]
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

async fn protocol_engine(flags: &[(&str, &str)], ctx: LaunchCtx) -> AcpEngine {
    protocol_engine_with(AcpEngine::new(), flags, ctx).await
}

async fn protocol_engine_with(
    engine: AcpEngine,
    flags: &[(&str, &str)],
    ctx: LaunchCtx,
) -> AcpEngine {
    let mut cmd = command();
    cmd.cwd = Some("/tmp".into());
    cmd.env
        .push(("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()));
    cmd.env.extend(
        flags
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into())),
    );
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine.new_session(None, &ctx).await.unwrap();
    engine
}

async fn channel_message(
    attached: &mut nexus_contracts::AcpAttachment,
) -> nexus_contracts::AcpInboundMessage {
    tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

fn setter_request(id: &str) -> AcpMessage {
    AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/set_config_option","params":{{"sessionId":"primary","configId":"effort","value":"high","_meta":{{"nullable":null,"exact":9007199254740993,"spelling":1e0}}}}}}"#)).unwrap()
}

#[tokio::test]
async fn raw_setter_result_and_following_updates_are_lossless_and_receive_ordered() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"config_option_update","configOptions":[],"_meta":{"spelling":1e0,"exact":9007199254740993}}},{"sessionId":"fake-session-1","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}]"#;
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", CONFIG_RESULT),
            ("FAKE_ACP_PROTOCOL_SETTER_UPDATES", updates),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let request = setter_request("1e0");
    attached.sender().send(request.clone()).await.unwrap();
    let response = channel_message(&mut attached).await;
    response.message().validate_response_to(&request).unwrap();
    assert!(response.message().raw_json().contains(r#""id":1e0"#));
    assert!(response.message().raw_json().contains(CONFIG_RESULT));
    for _ in 0..2 {
        let update = channel_message(&mut attached).await;
        assert_eq!(update.message().value()["params"]["sessionId"], "primary");
        if update.message().value()["params"]["update"]["sessionUpdate"] == "config_option_update" {
            assert!(update.message().raw_json().contains(r#""spelling":1e0"#));
        }
    }
    let state = engine.acp_state().await.unwrap();
    assert_eq!(
        state["session"]["configOptions"],
        json!([]),
        "a later wire update wins over the setter response"
    );
    assert_eq!(state["session"]["modes"]["currentModeId"], "code");
    let requests: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(witness).unwrap()).unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].contains(r#""spelling":1e0"#));
    assert!(requests[0].contains(r#""exact":9007199254740993"#));
    assert!(requests[0].contains(r#""nullable":null"#));
    assert!(requests[0].contains(r#""sessionId":"fake-session-1"#));
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn raw_setter_and_facade_reply_correlations_do_not_displace_each_other() {
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", CONFIG_RESULT),
            (
                "FAKE_ACP_PROTOCOL_MODE_REPLY",
                r#"{"_meta":{"facade":true}}"#,
            ),
            ("FAKE_ACP_PROTOCOL_REVERSE_SETTERS", "1"),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    attached
        .sender()
        .send(setter_request(r#""raw""#))
        .await
        .unwrap();
    let (facade, response) = tokio::join!(
        engine.acp_call(
            "session/set_mode",
            json!({"sessionId":"fake-session-1","modeId":"code"})
        ),
        channel_message(&mut attached),
    );
    assert_eq!(facade.unwrap(), json!({"_meta":{"facade":true}}));
    assert_eq!(response.message().id().unwrap(), "raw");
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"],
        serde_json::from_str::<serde_json::Value>(CONFIG_RESULT).unwrap()["configOptions"]
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn raw_configuration_and_permission_answer_progress_while_prompt_is_pending() {
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", CONFIG_RESULT),
            ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let sender = attached.sender();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"prompt","method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"pending"}]}}"#).unwrap()).await.unwrap();
    let callback = channel_message(&mut attached).await;
    let ticket = callback.request_ticket().unwrap();
    sender.send(setter_request("-0")).await.unwrap();
    let result = channel_message(&mut attached).await;
    assert_eq!(result.message().id(), Some(&json!(0)));
    assert!(result.message().raw_json().contains(r#""id":-0"#));
    let answer = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, callback.message().id().unwrap())).unwrap();
    sender.answer(ticket.clone(), answer).await.unwrap();
    assert_eq!(
        channel_message(&mut attached).await.message().id(),
        Some(&json!("prompt"))
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn absent_inventory_invalid_values_and_foreign_contexts_have_zero_native_setter_effects() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    for catalog in [None, Some(PRIMARY_CONFIG)] {
        let mut flags = vec![(
            "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
            witness.to_str().unwrap(),
        )];
        if let Some(catalog) = catalog {
            flags.push(("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", catalog));
        }
        let engine = protocol_engine(&flags, LaunchCtx::default()).await;
        let attached = engine.attach_acp(&channel_target()).await.unwrap();
        let before = engine.acp_state().await.unwrap();
        if catalog.is_none() {
            assert!(!attached
                .profile()
                .send_methods
                .contains("session/set_config_option"));
            assert!(!attached.profile().send_methods.contains("session/set_mode"));
            assert!(attached.sender().send(setter_request("1")).await.is_err());
        } else {
            for params in [
                json!({"sessionId":"primary","configId":"missing","value":"low"}),
                json!({"sessionId":"primary","configId":"effort","value":"missing"}),
                json!({"sessionId":"primary","configId":"effort","value":false}),
                json!({"sessionId":"fake-session-1","configId":"effort","value":"low"}),
            ] {
                let raw = format!(
                    r#"{{"jsonrpc":"2.0","id":1,"method":"session/set_config_option","params":{params}}}"#
                );
                if let Ok(request) = AcpMessage::parse(1, &raw) {
                    assert!(attached.sender().send(request).await.is_err());
                }
            }
            let wrong_mode = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":null,"method":"session/set_mode","params":{"sessionId":"primary","modeId":"missing"}}"#).unwrap();
            assert!(attached.sender().send(wrong_mode).await.is_err());
        }
        assert_eq!(engine.acp_state().await.unwrap(), before);
        attached.close().await.unwrap();
        engine.kill().await;
        assert!(!witness.exists());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn secondary_context_configuration_is_rejected_without_changing_primary_state() {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx {
            cwd: Some("/tmp".into()),
            acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
            ..Default::default()
        },
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    public_boolean_initialize(&mut attached).await;
    let sender = attached.sender();
    let before = engine.acp_state().await.unwrap();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"create","method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap()).await.unwrap();
    let created = channel_message(&mut attached).await;
    let child = created.message().value()["result"]["sessionId"]
        .as_str()
        .unwrap();
    for (method, fields) in [
        (
            "session/set_config_option",
            r#""configId":"effort","value":"high""#,
        ),
        ("session/set_mode", r#""modeId":"code""#),
    ] {
        let request = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{{"sessionId":"{child}",{fields}}}}}"#)).unwrap();
        assert_eq!(
            sender.send(request).await.unwrap_err(),
            nexus_contracts::AcpPortError::Unsupported
        );
    }
    assert_eq!(engine.acp_state().await.unwrap(), before);
    attached.close().await.unwrap();
    engine.kill().await;
    assert!(!witness.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn raw_setter_errors_preserve_native_data_without_mutating_catalog() {
    let error = r#"{"code":-32042,"message":"fixture denied","data":{"exact":9007199254740993,"spelling":1e0,"nullable":null}}"#;
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_SETTER_ERROR", error),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let before = engine.acp_state().await.unwrap();
    attached
        .sender()
        .send(setter_request("null"))
        .await
        .unwrap();
    let response = channel_message(&mut attached).await;
    assert!(response.message().raw_json().contains(error));
    assert_eq!(engine.acp_state().await.unwrap(), before);
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn raw_mode_result_and_current_mode_update_are_native_not_echoed() {
    let result = r#"{"_meta":{"mode":null,"spelling":1e0,"exact":9007199254740993}}"#;
    let engine = protocol_engine(&[
        ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
        ("FAKE_ACP_PROTOCOL_MODE_REPLY", result),
        ("FAKE_ACP_PROTOCOL_SETTER_UPDATES", r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"current_mode_update","currentModeId":"code","_meta":{"native":null}}}]"#),
    ], LaunchCtx::default()).await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"mode","method":"session/set_mode","params":{"sessionId":"primary","modeId":"ask","_meta":{}}}"#).unwrap();
    attached.sender().send(request.clone()).await.unwrap();
    let response = channel_message(&mut attached).await;
    response.message().validate_response_to(&request).unwrap();
    assert!(response.message().raw_json().contains(result));
    let update = channel_message(&mut attached).await;
    assert_eq!(update.message().value()["params"]["sessionId"], "primary");
    assert_eq!(
        update.message().value()["params"]["update"]["currentModeId"],
        "code"
    );
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["modes"]["currentModeId"],
        "code"
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn setter_admission_preserves_the_callback_answer_reserve_at_the_count_limit() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let engine = AcpEngine::new()
        .with_bridge_limits(nexus_agent::adapter::engine::AcpBridgeLimits {
            public_inflight: 3,
            ..Default::default()
        })
        .unwrap();
    let engine = protocol_engine_with(
        engine,
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
            ("FAKE_ACP_PROTOCOL_REVERSE_SETTERS", "1"),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let sender = attached.sender();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"pending","method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"pending"}]}}"#).unwrap()).await.unwrap();
    let callback = channel_message(&mut attached).await;
    sender.send(setter_request("1")).await.unwrap();
    assert_eq!(
        sender.send(setter_request("2")).await.unwrap_err(),
        nexus_contracts::AcpPortError::StreamGap
    );
    let answer = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, callback.message().id().unwrap())).unwrap();
    sender
        .answer(callback.request_ticket().unwrap().clone(), answer)
        .await
        .unwrap();
    assert_eq!(
        channel_message(&mut attached).await.message().id(),
        Some(&json!("pending"))
    );
    // Close joins owned writes, not the deliberately unanswered native setter result.
    tokio::time::timeout(std::time::Duration::from_secs(3), attached.close())
        .await
        .unwrap()
        .unwrap();
    engine.kill().await;
    let requests: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(witness).unwrap()).unwrap();
    assert_eq!(
        requests.len(),
        1,
        "the reserve refusal must precede native enqueue"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn malformed_native_setter_result_cannot_install_a_catalog_or_escape_as_success() {
    let engine = protocol_engine(
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", PRIMARY_CONFIG),
            (
                "FAKE_ACP_PROTOCOL_CONFIG_REPLY",
                r#"{"configOptions":[{"notAnOption":true}]}"#,
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let before = engine.acp_state().await.unwrap();
    attached.sender().send(setter_request("1")).await.unwrap();
    let rejected = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap();
    assert!(
        rejected.is_err(),
        "invalid native config must close, not disclose a successful response"
    );
    assert_eq!(engine.acp_state().await.unwrap(), before);
    attached.close().await.unwrap();
    engine.kill().await;
}

fn command() -> HarnessCommand {
    HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        args: vec![],
        env: vec![],
        cwd: None,
    }
}

fn channel_target() -> nexus_contracts::AcpSessionTarget {
    nexus_contracts::AcpSessionTarget {
        agent_id: "config-fixture".into(),
        runtime_id: "config-runtime".into(),
        session_id: "config-runtime".into(),
        conversation_id: Some("primary".into()),
    }
}

#[tokio::test]
async fn live_primary_channel_setter_updates_the_existing_authoritative_catalog() {
    use nexus_contracts::acp::AcpMessage;
    let engine = AcpEngine::new();
    let mut cmd = command();
    let initial = json!({"sessionId":"config-primary","configOptions":[{"id":"effort","name":"Effort","type":"select","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]}]});
    let result = json!({"configOptions":[{"id":"effort","name":"Effort","type":"select","currentValue":"high","options":[{"value":"high","name":"High"}]}],"_meta":{"dependent":true,"exact":9007199254740993_u64,"nullable":null}});
    cmd.env.extend([
        ("FAKE_ACP_RAW_NEW".into(), initial.to_string()),
        ("FAKE_ACP_RAW_CONFIG_REPLY".into(), result.to_string()),
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/set_config_option","params":{"sessionId":"primary","configId":"effort","value":"high","_meta":{"nullable":null,"exact":9007199254740993}}}"#).unwrap();
    let admitted = attached.sender().send(request.clone()).await;
    assert!(
        admitted.is_ok(),
        "the actually offered native setter must be admitted: {admitted:?}"
    );
    let response = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    response.message().validate_response_to(&request).unwrap();
    assert_eq!(response.message().value()["result"], result);
    assert!(response.message().raw_json().contains("9007199254740993"));
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["configOptions"],
        result["configOptions"]
    );
    assert!(attached
        .profile()
        .send_methods
        .contains("session/set_config_option"));
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn live_primary_mode_uses_native_updates_not_the_requested_mode_as_evidence() {
    use nexus_contracts::acp::AcpMessage;
    let engine = AcpEngine::new();
    let mut cmd = command();
    let initial = json!({"sessionId":"config-primary","modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"},{"id":"code","name":"Code"}]}});
    cmd.env.extend([
        ("FAKE_ACP_RAW_NEW".into(), initial.to_string()),
        (
            "FAKE_ACP_RAW_MODE_REPLY".into(),
            r#"{"_meta":{"native":null,"exact":9007199254740993}}"#.into(),
        ),
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":null,"method":"session/set_mode","params":{"sessionId":"primary","modeId":"code"}}"#).unwrap();
    attached.sender().send(request.clone()).await.unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    response.message().validate_response_to(&request).unwrap();
    assert!(response.message().value()["result"]["_meta"]["native"].is_null());
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["modes"]["currentModeId"],
        "ask",
        "an empty native mode result must not fabricate a current-mode update"
    );
    assert!(attached.profile().send_methods.contains("session/set_mode"));
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn native_catalog_is_full_and_foreign_updates_are_ignored() {
    let engine = AcpEngine::new();
    let catalog = json!({"sessionId":"native-config", "configOptions":[{
        "id":"flavor", "name":"Flavor", "type":"select", "currentValue":"a",
        "options":[{"group":"g", "name":"Group", "options":[{"value":"a","name":"A"},{"value":"b","name":"B"}]}],
        "_meta":{"arbitrary":[1,2]}
    }], "models":{"currentModelId":"legacy","availableModels":[]}, "_meta":{"open":true}});
    let mut cmd = command();
    cmd.env
        .push(("FAKE_ACP_RAW_NEW".into(), catalog.to_string()));
    cmd.env.push(("FAKE_ACP_RAW_MODEL_UPDATES".into(), json!([
        {"sessionId":"foreign", "update":{"sessionUpdate":"config_option_update","configOptions":[]}}
    ]).to_string()));
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let before = engine.acp_state().await.unwrap();
    assert_eq!(before["session"], catalog);
    assert!(before["initialize"]["agentCapabilities"]["loadSession"]
        .as_bool()
        .unwrap());
    assert!(before["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("session/set_config_option")));
    assert!(!before["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("session/set_model")));
    engine.inject("test".into()).await.unwrap();
    assert_eq!(engine.acp_state().await.unwrap()["session"], catalog);
    for params in [
        json!({"sessionId":"native-config","configId":"missing","value":"a"}),
        json!({"sessionId":"native-config","configId":"flavor","value":"missing"}),
        json!({"sessionId":"native-config","configId":"flavor"}),
        json!({"sessionId":"native-config","configId":"flavor","value":false}),
    ] {
        assert!(engine
            .acp_call("session/set_config_option", params)
            .await
            .is_err());
    }
    engine.kill().await;
}

#[tokio::test]
async fn setter_preserves_complete_dependent_response_and_load_catalog() {
    let engine = AcpEngine::new();
    let initial = json!({"configOptions":[{"id":"effort","name":"Effort","type":"select","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]}],"modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"},{"id":"code","name":"Code"}]},"models":{"currentModelId":"read-only"}});
    let response = json!({"configOptions":[{"id":"effort","name":"Effort","type":"select","currentValue":"high","options":[{"value":"high","name":"High"}]}],"_meta":{"dependent":true}});
    let mut cmd = command();
    cmd.env.extend([
        ("FAKE_ACP_RAW_LOAD".into(),initial.to_string()),
        ("FAKE_ACP_RAW_CONFIG_REPLY".into(),response.to_string()),
        ("FAKE_ACP_RAW_MODE_REPLY".into(),json!({"_meta":{"mode":true}}).to_string()),
        ("FAKE_ACP_SETTER_UPDATES".into(),json!([{"sessionId":"loaded","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}]).to_string()),
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .load_session("loaded", None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_eq!(
        engine.acp_state().await.unwrap()["session"]["models"],
        initial["models"]
    );
    assert_eq!(
        engine
            .acp_call(
                "session/set_config_option",
                json!({"sessionId":"loaded","configId":"effort","value":"high"})
            )
            .await
            .unwrap(),
        response
    );
    let state = engine.acp_state().await.unwrap();
    assert_eq!(state["session"]["configOptions"], response["configOptions"]);
    assert_eq!(state["session"]["modes"]["currentModeId"], "code");
    assert_eq!(
        engine
            .acp_call(
                "session/set_mode",
                json!({"sessionId":"loaded","modeId":"ask"})
            )
            .await
            .unwrap(),
        json!({"_meta":{"mode":true}})
    );
    assert!(engine
        .acp_call(
            "session/set_mode",
            json!({"sessionId":"loaded","modeId":"missing"})
        )
        .await
        .is_err());
    assert!(engine
        .acp_call(
            "session/set_model",
            json!({"sessionId":"loaded","modelId":"read-only"})
        )
        .await
        .is_err());
    assert!(engine
        .acp_call("session/prompt", json!({"sessionId":"loaded"}))
        .await
        .is_err());
    engine.kill().await;
    let closed = engine.acp_state().await.unwrap();
    assert!(closed["session"].is_null());
    assert!(closed["initialize"].is_null());
}

#[tokio::test]
async fn native_rejection_preserves_catalog_and_error_code() {
    let engine = AcpEngine::new();
    let mut cmd = command();
    cmd.env.extend([
        ("FAKE_ACP_RAW_NEW".into(),json!({"sessionId":"rejected","configOptions":[{"id":"x","name":"X","type":"select","currentValue":"a","options":[{"value":"a","name":"A"}]}]}).to_string()),
        ("FAKE_ACP_RAW_CONFIG_REPLY".into(),json!({"configOptions":[]}).to_string()),
        ("FAKE_ACP_SETTER_ERROR".into(),"provider denied configuration".into()),
        ("FAKE_ACP_SETTER_ERROR_DATA".into(),json!({"nativeReason":"policy"}).to_string())
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let before = engine.acp_state().await.unwrap();
    let error = engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId":"rejected","configId":"x","value":"a"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, -32042);
    assert_eq!(error.message, "provider denied configuration");
    assert_eq!(error.data, Some(json!({"nativeReason":"policy"})));
    assert_eq!(engine.acp_state().await.unwrap(), before);
    engine.kill().await;
}

#[tokio::test]
async fn setter_can_complete_while_native_prompt_is_busy() {
    let engine = AcpEngine::new();
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let gate = dir.join("prompt");
    let mut cmd = command();
    cmd.env.extend([
        ("FAKE_ACP_BUSY_PROMPT".into(),"1".into()),
        ("FAKE_ACP_PROMPT_GATE".into(),gate.display().to_string()),
        ("FAKE_ACP_RAW_NEW".into(),json!({"sessionId":"busy","configOptions":[{"id":"x","name":"X","type":"select","currentValue":"a","options":[{"value":"a","name":"A"}]}]}).to_string()),
        ("FAKE_ACP_RAW_CONFIG_REPLY".into(),json!({"configOptions":[]}).to_string()),
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let mut prompt = Box::pin(engine.inject("busy prompt".into()));
    tokio::select! {
        result = &mut prompt => panic!("prompt should remain gated: {result:?}"),
        _ = tokio::time::timeout(std::time::Duration::from_secs(3),async {
            while !dir.join("prompt.entered").exists() { tokio::time::sleep(std::time::Duration::from_millis(1)).await; }
        }) => {}
    }
    let setter = engine.acp_call(
        "session/set_config_option",
        json!({"sessionId":"busy","configId":"x","value":"a"}),
    );
    tokio::select! {
        result = &mut prompt => panic!("setter must not wait for prompt: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(3),setter) => { assert_eq!(result.unwrap().unwrap(),json!({"configOptions":[]})); }
    }
    std::fs::write(dir.join("prompt.release"), b"release").unwrap();
    prompt.await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn mock_defaults_are_explicit_unsupported_without_opening() {
    use nexus_agent::adapter::{Adapter, MockAdapter};
    let adapter = MockAdapter::default();
    let state = adapter.acp_state().await.unwrap();
    assert_eq!(state["backend"], "unsupported");
    assert_eq!(state["methods"], json!([]));
    assert!(state["session"].is_null());
    let error = adapter
        .acp_call("session/cancel", json!({"sessionId":"unopened"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, nexus_contracts::codes::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn foreign_load_root_cannot_launder_configuration_into_requested_session() {
    let engine = AcpEngine::new();
    let mut cmd = command();
    cmd.env.push((
        "FAKE_ACP_RAW_LOAD".into(),
        json!({"sessionId":"foreign","configOptions":[],"models":{"currentModelId":"foreign"}})
            .to_string(),
    ));
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .load_session("requested", None, &LaunchCtx::default())
        .await
        .unwrap();
    let state = engine.acp_state().await.unwrap();
    assert!(state["session"].is_null());
    assert_eq!(state["methods"], json!([]));
    engine.kill().await;
}

#[tokio::test]
async fn initialize_retains_complete_typed_capabilities_and_auth_metadata() {
    let engine = AcpEngine::new();
    let mut cmd = command();
    cmd.env.push(("FAKE_ACP_RAW_INITIALIZE".into(),json!({"protocolVersion":1,"agentCapabilities":{"loadSession":true,"promptCapabilities":{"image":true,"audio":true,"embeddedContext":true,"_meta":{"prompt":true}},"mcpCapabilities":{"http":true,"sse":true},"_meta":{"capability":true}},"authMethods":[{"id":"opaque-auth","name":"Authenticate","description":"Provider-owned","_meta":{"auth":true}}],"agentInfo":{"name":"fake","version":"1","_meta":{"agent":true}},"_meta":{"initialize":true}}).to_string()));
    engine.spawn_and_initialize(&cmd).await.unwrap();
    let state = engine.acp_state().await.unwrap();
    let init = &state["initialize"];
    assert_eq!(
        init["agentCapabilities"]["promptCapabilities"],
        json!({"image":true,"audio":true,"embeddedContext":true,"_meta":{"prompt":true}})
    );
    assert_eq!(init["agentCapabilities"]["mcpCapabilities"]["http"], true);
    assert_eq!(init["agentCapabilities"]["mcpCapabilities"]["sse"], true);
    assert_eq!(
        init["agentCapabilities"]["_meta"],
        json!({"capability":true})
    );
    assert_eq!(init["authMethods"][0]["_meta"], json!({"auth":true}));
    assert_eq!(init["agentInfo"]["_meta"], json!({"agent":true}));
    assert_eq!(init["_meta"], json!({"initialize":true}));
    assert!(state["session"].is_null());
    engine.kill().await;
}

#[tokio::test]
async fn immediate_open_updates_survive_new_same_root_load_and_different_root_load() {
    let engine = AcpEngine::new();
    let modes = json!({"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"},{"id":"code","name":"Code"}]});
    let initial = json!([{"id":"initial","name":"Initial","type":"select","currentValue":"a","options":[{"value":"a","name":"A"}]}]);
    let latest = json!([{"id":"latest","name":"Latest","type":"select","currentValue":"b","options":[{"group":"g","name":"Group","options":[{"value":"b","name":"B"}]}],"_meta":{"order":"latest"}}]);
    let mut cmd = command();
    cmd.env.extend([
        ("FAKE_ACP_RAW_NEW".into(),json!({"sessionId":"root","configOptions":initial,"modes":modes,"models":{"currentModelId":"legacy"}}).to_string()),
        ("FAKE_ACP_RAW_LOAD".into(),json!({"configOptions":initial,"modes":modes,"models":{"currentModelId":"legacy"}}).to_string()),
        ("FAKE_ACP_OPEN_UPDATES".into(),json!([
            {"sessionId":"root","update":{"sessionUpdate":"config_option_update","configOptions":latest}},
            {"sessionId":"root","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}
        ]).to_string()),
        ("FAKE_ACP_MODEL_RESPONSE_WITNESS".into(),"open-updates-received".into())
    ]);
    engine.spawn_and_initialize(&cmd).await.unwrap();
    for operation in ["new", "same-root-load", "different-root-load"] {
        match operation {
            "new" => engine
                .new_session(None, &LaunchCtx::default())
                .await
                .unwrap(),
            "same-root-load" => engine
                .load_session("root", None, &LaunchCtx::default())
                .await
                .unwrap(),
            _ => {
                engine
                    .load_session("previous", None, &LaunchCtx::default())
                    .await
                    .unwrap();
                wait_open_witness(&engine).await;
                engine
                    .load_session("root", None, &LaunchCtx::default())
                    .await
                    .unwrap();
            }
        }
        wait_open_witness(&engine).await;
        let state = engine.acp_state().await.unwrap();
        assert_eq!(
            state["session"]["configOptions"], latest,
            "{operation} must retain later full config update"
        );
        assert_eq!(
            state["session"]["modes"]["currentModeId"], "code",
            "{operation} must retain later mode update"
        );
        assert_eq!(state["session"]["models"]["currentModelId"], "legacy");
    }
    engine.kill().await;
}

async fn wait_open_witness(engine: &AcpEngine) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if engine
                .take_updates()
                .iter()
                .any(|event| event.data["text"] == "open-updates-received")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ordinary typed witness follows both native state notifications");
}

#[tokio::test]
async fn unverified_model_configuration_blocks_facade_and_live_writes_only_for_model() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("setters");
    let primary = json!({"sessionId":"fake-session-1","configOptions":[
        {"id":"model","name":"Model","category":"model","type":"select","currentValue":"m/a","options":[{"value":"m/a","name":"A"},{"value":"m/b","name":"B"}]},
        {"id":"effort","name":"Effort","type":"select","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]}
    ],"modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"},{"id":"code","name":"Code"}]}});
    let reply = json!({"configOptions":primary["configOptions"]}).to_string();
    let initial = primary.to_string();
    let engine = protocol_engine_with(
        AcpEngine::new().with_model_configuration_verified(false),
        &[
            ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT", &initial),
            ("FAKE_ACP_PROTOCOL_CONFIG_REPLY", &reply),
            (
                "FAKE_ACP_PROTOCOL_SETTER_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        LaunchCtx::default(),
    )
    .await;
    let mut attached = engine.attach_acp(&channel_target()).await.unwrap();
    let before = engine.acp_state().await.unwrap();
    assert_eq!(before["reason"], "native_model_configuration_unverified");
    assert_eq!(before["session"]["configOptions"], primary["configOptions"]);
    assert!(before["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("session/set_config_option")));
    let error = engine
        .acp_call(
            "session/set_config_option",
            json!({
                "sessionId":"fake-session-1","configId":"model","value":"m/b"
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, -32602);
    assert_eq!(error.message, "native_model_configuration_unverified");
    let model = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"blocked-model","method":"session/set_config_option","params":{"sessionId":"primary","configId":"model","value":"m/b"}}"#).unwrap();
    assert!(attached.sender().send(model).await.is_err());
    assert_eq!(engine.acp_state().await.unwrap(), before);
    assert!(
        !witness.exists(),
        "neither model request reached native dispatch"
    );

    engine
        .acp_call(
            "session/set_config_option",
            json!({
                "sessionId":"fake-session-1","configId":"effort","value":"high"
            }),
        )
        .await
        .unwrap();
    attached
        .sender()
        .send(setter_request(r#""allowed-effort""#))
        .await
        .unwrap();
    assert_eq!(
        channel_message(&mut attached).await.message().id(),
        Some(&json!("allowed-effort"))
    );
    engine
        .acp_call(
            "session/set_mode",
            json!({"sessionId":"fake-session-1","modeId":"code"}),
        )
        .await
        .unwrap();
    let requests: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&witness).unwrap()).unwrap();
    assert_eq!(
        requests.len(),
        3,
        "only non-model configuration and mode setters reached native"
    );
    assert!(requests
        .iter()
        .all(|request| !request.contains("blocked-model")
            && !request.contains(r#""configId":"model""#)));
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        engine.acp_state().await.unwrap()["reason"],
        "native_model_configuration_unverified"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

use session_config::NativeSessionState;

#[test]
fn model_configuration_deferral_survives_connection_begin_close_and_rebegin() {
    let mut state = NativeSessionState::default();
    assert!(state.snapshot().get("reason").is_none());
    state.set_model_configuration_verified(false);
    for owner in ["first", "revived"] {
        state.begin(owner);
        assert_eq!(
            state.snapshot()["reason"],
            "native_model_configuration_unverified"
        );
        state.close(owner);
        assert_eq!(
            state.snapshot()["reason"],
            "native_model_configuration_unverified"
        );
    }
}

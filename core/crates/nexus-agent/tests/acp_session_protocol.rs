//! Disposable native-process witnesses for the lossless ACP attachment lane.
use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::acp_ports::AcpSessionTarget;
#[allow(dead_code)]
#[path = "../src/adapter/raw_transport.rs"]
mod raw_transport;

#[test]
fn sdk_error_copy_preserves_absent_and_null_data() {
    for (suffix, expected) in [
        ("", None),
        (",\"data\":null", Some(serde_json::Value::Null)),
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":null,"error":{{"code":-32603,"message":"error"{suffix}}}}}"#
        );
        let message = AcpMessage::parse(1, &wire).unwrap();
        let agent_client_protocol::RawJsonRpcMessage::Response(
            agent_client_protocol::schema::v1::Response::Error { error, .. },
        ) = raw_transport::sdk_message(&message).unwrap()
        else {
            panic!("error envelope")
        };
        assert_eq!(error.data, expected);
    }
}
#[test]
fn sdk_copy_accepts_schema_integer_spellings_without_floating_point() {
    for (wire, expected) in [("-3.2603e4", -32603), ("-32603.0", -32603), ("-0e100", 0)] {
        let message = AcpMessage::parse(
            1,
            &format!(
                r#"{{"jsonrpc":"2.0","id":null,"error":{{"code":{wire},"message":"error"}}}}"#
            ),
        )
        .unwrap();
        let agent_client_protocol::RawJsonRpcMessage::Response(
            agent_client_protocol::schema::v1::Response::Error { error, .. },
        ) = raw_transport::sdk_message(&message).unwrap()
        else {
            panic!("error envelope")
        };
        assert_eq!(error.code, expected.into());
    }
}

#[test]
fn session_bound_extensions_are_definitively_claimed_before_sdk_retry_fallback() {
    let message = agent_client_protocol::UntypedMessage {
        method: "_fixture/native_notice".into(),
        params: serde_json::json!({"sessionId":"fake-session-1","payload":"opaque"}),
    };
    assert!(
        matches!(
            raw_transport::notification_disposition(message),
            agent_client_protocol::Handled::Yes
        ),
        "No/retry:false still reaches SDK role fallback's retry:true retention"
    );
    let known = agent_client_protocol::UntypedMessage {
        method: "session/update".into(),
        params: serde_json::json!({"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"legacy projection"}}}),
    };
    assert!(
        matches!(
            raw_transport::notification_disposition(known),
            agent_client_protocol::Handled::No { retry: false, .. }
        ),
        "known typed projection must remain active"
    );
}

#[tokio::test]
async fn repeated_session_extensions_are_drained_losslessly_without_a_hidden_sdk_backlog() {
    let notifications: Vec<_> = (0..256).map(|sequence| serde_json::json!({"jsonrpc":"2.0","method":"_fixture/native_notice","params":{"sessionId":"fake-session-1","sequence":sequence,"nested":{"$serde_json::private::RawValue":"ordinary"}}})).collect();
    let frames = serde_json::to_string(&notifications).unwrap();
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_NOTIFICATIONS", &frames)]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    let drain = async {
        for sequence in 0..256 {
            let message = next(&mut attached).await;
            assert_eq!(message.message().method(), Some("_fixture/native_notice"));
            assert_eq!(message.message().value()["params"]["sequence"], sequence);
            assert_eq!(message.message().value()["params"]["sessionId"], "primary");
            assert_eq!(
                message.message().value()["params"]["nested"]["$serde_json::private::RawValue"],
                "ordinary"
            );
        }
        assert_eq!(
            next(&mut attached).await.message().value()["result"]["stopReason"],
            "end_turn"
        );
    };
    let (sent, ()) = tokio::join!(sender.send(prompt("1")), drain);
    sent.unwrap();
    engine.kill().await;
}
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn expanded_private_root_is_charged_before_public_sdk_submission() {
    let root = "r".repeat(10_000);
    let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
        public_frame_bytes: 512,
        public_queued_bytes: 2048,
        native_frame_bytes: 16384,
        native_buffer_bytes: 32768,
        ..Default::default()
    };
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[
            ("FAKE_ACP_PROTOCOL_ROOT", &root),
            ("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1"),
        ],
    )
    .await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("1")).await.unwrap();
    let cancel = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .unwrap();
    let refused = sender.send(cancel).await;
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        refused.unwrap_err(),
        nexus_contracts::AcpPortError::StreamGap,
        "a second expanded frame cannot fit beside the charged native prompt"
    );
}

#[tokio::test]
async fn generated_sdk_id_width_is_reserved_before_enqueue_for_short_and_long_public_ids() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let witness = directory.join("prompt");
    let root = "r".repeat(1000);
    let short = prompt("1");
    let before_id = raw_transport::edit(short.raw_json(), None, Some(&root)).unwrap();
    let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
        public_frame_bytes: 512,
        public_queued_bytes: 2048,
        native_frame_bytes: 2048,
        // Enough for the rewritten root with id1, but NOT SDK's UUID string.
        native_buffer_bytes: (before_id.len() + short.raw_json().len()) * 3 + 512 * 3 + 1,
        ..Default::default()
    };
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[
            ("FAKE_ACP_PROTOCOL_ROOT", &root),
            (
                "FAKE_ACP_PROTOCOL_PROMPT_WITNESS",
                &witness.display().to_string(),
            ),
        ],
    )
    .await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    let max_id = 512 - short.raw_json().len() - 1;
    let largest = prompt(&serde_json::to_string(&"i".repeat(max_id)).unwrap());
    assert_eq!(largest.raw_json().len(), 512);
    for request in [short, largest] {
        let result = attached.sender().send(request).await;
        assert_eq!(
            result.unwrap_err(),
            nexus_contracts::AcpPortError::StreamGap
        );
    }
    let oversized = prompt(&serde_json::to_string(&"i".repeat(max_id + 1)).unwrap());
    assert!(matches!(attached.sender().send(oversized).await,
        Err(nexus_contracts::AcpPortError::Rpc(ref error)) if error.message == "public ACP ingress frame limit"));
    assert!(
        !witness.exists(),
        "refusal must precede SDK enqueue/native side effects"
    );
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn rewritten_native_frame_limit_refuses_before_sdk_or_native_effects() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let witness = directory.join("prompt");
    let root = "r".repeat(1000);
    let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
        public_frame_bytes: 512,
        public_queued_bytes: 2048,
        native_frame_bytes: 1100,
        native_buffer_bytes: 8192,
        ..Default::default()
    };
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[
            ("FAKE_ACP_PROTOCOL_ROOT", &root),
            (
                "FAKE_ACP_PROTOCOL_PROMPT_WITNESS",
                &witness.display().to_string(),
            ),
        ],
    )
    .await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    let refused = attached.sender().send(prompt("1")).await;
    assert!(
        matches!(refused, Err(nexus_contracts::AcpPortError::Rpc(ref error))
        if error.message == "native ACP transport frame limit")
    );
    assert!(!witness.exists());
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn retained_callback_tickets_keep_receive_bytes_charged_after_dequeue() {
    for (retain, answer) in [(false, false), (true, false), (false, true), (true, true)] {
        let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&directory).unwrap();
        let trigger = directory.join("emit");
        let drained = directory.join("drained");
        let callbacks: Vec<_> = (0..20)
            .map(|id| {
                serde_json::json!({
                    "jsonrpc":"2.0","id":id,"method":"_fixture/callback",
                    "params":{"sessionId":"fake-session-1","payload":"x".repeat(2000)}
                })
            })
            .collect();
        let frames = serde_json::to_string(&callbacks).unwrap();
        let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
            public_frame_bytes: 512,
            public_queued_bytes: 2048,
            native_frame_bytes: 16384,
            native_buffer_bytes: 32768,
            ..Default::default()
        };
        let engine = engine_configured(
            AcpEngine::new().with_bridge_limits(limits).unwrap(),
            &[
                ("FAKE_ACP_PROTOCOL_GATED_CALLBACKS", &frames),
                (
                    "FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER",
                    &trigger.display().to_string(),
                ),
                (
                    "FAKE_ACP_PROTOCOL_CALLBACK_DRAIN_GATE",
                    &drained.display().to_string(),
                ),
            ],
        )
        .await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        std::fs::write(&trigger, b"emit").unwrap();
        let mut tickets = Vec::new();
        let mut retained_bytes = 0;
        let mut overflow = false;
        for index in 0..20 {
            match tokio::time::timeout(std::time::Duration::from_secs(2), attached.recv())
                .await
                .unwrap()
            {
                Ok(Some(request)) => {
                    let (message, ticket) = request.into_parts();
                    let ticket = ticket.unwrap();
                    if answer {
                        let response = AcpMessage::parse(
                            1,
                            &format!(
                                r#"{{"jsonrpc":"2.0","id":{},"result":{{}}}}"#,
                                message.id().unwrap()
                            ),
                        )
                        .unwrap();
                        attached
                            .sender()
                            .answer(ticket.clone(), response)
                            .await
                            .unwrap();
                    }
                    if retain {
                        retained_bytes += message.raw_json().len();
                        tickets.push(ticket);
                    } else {
                        drop(ticket);
                    }
                    // Deliberately retain only the ticket, not the public message.
                    drop(message);
                    std::fs::write(drained.with_extension(index.to_string()), b"drained").unwrap();
                }
                Err(nexus_contracts::AcpPortError::StreamGap) => {
                    overflow = true;
                    break;
                }
                other => panic!("expected callback or explicit capacity failure: {other:?}"),
            }
        }
        attached.close().await.unwrap();
        engine.kill().await;
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!(
            overflow, retain,
            "dequeue must retain ticket-owned reservations; dropping tickets must release them"
        );
        assert!(
            retained_bytes <= 32768,
            "ticket-only retention must stay inside the encoded native budget"
        );
        drop(tickets);
    }
}

#[derive(Clone)]
struct CapturedTrace(std::sync::Arc<std::sync::Mutex<String>>);
impl tracing::Subscriber for CapturedTrace {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut CaptureFields(self.0.clone()));
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut CaptureFields(self.0.clone()));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
struct CaptureFields(std::sync::Arc<std::sync::Mutex<String>>);
impl tracing::field::Visit for CaptureFields {
    fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.0.lock().unwrap(), "{value:?}\n");
    }
}
fn trace_capture() -> std::sync::Arc<std::sync::Mutex<String>> {
    static TRACE: std::sync::OnceLock<std::sync::Arc<std::sync::Mutex<String>>> =
        std::sync::OnceLock::new();
    TRACE
        .get_or_init(|| {
            let trace = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
            tracing::subscriber::set_global_default(CapturedTrace(trace.clone())).unwrap();
            trace
        })
        .clone()
}

#[tokio::test]
async fn captured_trace_never_records_native_or_public_payloads_across_spawned_polls() {
    let trace = trace_capture();
    tracing::debug!("ACP_PRIVACY_CONTROL_DEBUG");
    tracing::trace!("ACP_PRIVACY_CONTROL_TRACE");
    let secret = "ACP_PRIVACY_PROBE_129839_CONTENT";
    let updates = format!(
        r#"[{{"sessionId":"fake-session-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"{secret}"}}}}}}]"#
    );
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_UPDATES", &updates)]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    engine.inject(secret.into()).await.unwrap();
    let _ = next(&mut attached).await;
    let request = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":"privacy","method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{secret}"}}],"_meta":{{"secret":"{secret}"}}}}}}"#)).unwrap();
    attached.sender().send(request).await.unwrap();
    let _ = next(&mut attached).await;
    let _ = next(&mut attached).await;
    engine
        .acp_call(
            "session/cancel",
            serde_json::json!({"sessionId":"fake-session-1", "_meta":{"secret":secret}}),
        )
        .await
        .unwrap();
    engine.kill().await;
    assert!(
        trace.lock().unwrap().contains("ACP_PRIVACY_CONTROL_DEBUG"),
        "DEBUG capture control"
    );
    assert!(
        trace.lock().unwrap().contains("ACP_PRIVACY_CONTROL_TRACE"),
        "TRACE capture control"
    );
    assert!(
        !trace.lock().unwrap().contains(secret),
        "captured trace contains raw payload"
    );
}

fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "fixture-agent".into(),
        runtime_id: "fixture-runtime".into(),
        session_id: "fixture-runtime".into(),
        conversation_id: Some("primary".into()),
    }
}

#[test]
fn session_creation_setting_is_explicit_and_default_denied() {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    assert_eq!(
        AcpSessionCreation::parse_setting(None).unwrap(),
        AcpSessionCreation::Deny
    );
    assert_eq!(
        AcpSessionCreation::parse_setting(Some("deny")).unwrap(),
        AcpSessionCreation::Deny
    );
    assert_eq!(
        AcpSessionCreation::parse_setting(Some("restricted-workspace")).unwrap(),
        AcpSessionCreation::RestrictedWorkspace
    );
    for value in ["", "true", "1", "restricted-workspace ", "all"] {
        assert!(AcpSessionCreation::parse_setting(Some(value)).is_err());
    }
}

async fn creation_engine(env: &[(&str, &str)]) -> AcpEngine {
    creation_engine_for(AcpEngine::new(), env).await
}
async fn creation_engine_for(engine: AcpEngine, env: &[(&str, &str)]) -> AcpEngine {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    let mut command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        cwd: Some("/tmp".into()),
        env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
        ..Default::default()
    };
    command
        .env
        .extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(
            Some("/tmp"),
            &LaunchCtx {
                cwd: Some("/tmp".into()),
                acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
                bus_name: Some("creation-fixture".into()),
                bus_project: Some("fixture".into()),
                bus_client_key: Some("fixture-not-a-live-credential".into()),
                session_meta: Some(
                    serde_json::from_str(r#"{"fixturePrimarySetup":"must-not-forward"}"#).unwrap(),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
}

fn create_context(id: &str) -> AcpMessage {
    AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/new","params":{{"cwd":"/tmp","mcpServers":[]}}}}"#)).unwrap()
}

async fn creation_attach(engine: &AcpEngine) -> nexus_contracts::AcpAttachment {
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"public-init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).unwrap()).await.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["protocolVersion"],
        1
    );
    attached
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_creation_emits_on_captured_connection_without_changing_primary() {
    let engine = creation_engine(&[]).await;
    let primary = engine.acp_session_id().await;
    let state = engine.acp_state().await.unwrap();
    let mut attached = creation_attach(&engine).await;
    let admitted = attached.sender().send(create_context("1e0")).await;
    if admitted.is_err() {
        engine.kill().await;
    }
    admitted.expect("explicit trusted workspace grant must offer session/new");
    let result = next(&mut attached).await;
    assert!(result.message().raw_json().contains("\"id\":1e0"));
    let alias = result.message().value()["result"]["sessionId"]
        .as_str()
        .unwrap();
    assert_ne!(alias, "primary");
    assert_ne!(alias, primary.as_deref().unwrap());
    assert_eq!(engine.acp_session_id().await, primary);
    assert_eq!(engine.acp_state().await.unwrap(), state);
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn session_creation_secondary_prompt_permission_and_cancel_remain_context_owned() {
    for permission in [true, false] {
        let engine = creation_engine(&[
            (
                if permission {
                    "FAKE_ACP_PROTOCOL_PERMISSION"
                } else {
                    "FAKE_ACP_PROTOCOL_HOLD_PROMPT"
                },
                "1",
            ),
            ("FAKE_ACP_PROTOCOL_SPLIT_WRITES", "1"),
            ("FAKE_ACP_PROTOCOL_LARGE_UPDATE_BYTES", "1"),
        ])
        .await;
        let primary = engine.acp_session_id().await;
        let state = engine.acp_state().await.unwrap();
        let observation = engine.observe_turn();
        let mut live = engine.install_live();
        let mut attached = creation_attach(&engine).await;
        let sender = attached.sender();
        sender.send(create_context("null")).await.unwrap();
        let created = next(&mut attached).await;
        let alias = created.message().value()["result"]["sessionId"]
            .as_str()
            .unwrap()
            .to_owned();
        let prompt = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":-0,"method":"session/prompt","params":{{"sessionId":"{alias}","prompt":[{{"type":"text","text":"secondary"}}]}}}}"#)).unwrap();
        sender.send(prompt).await.unwrap();
        let update = next(&mut attached).await;
        assert_eq!(update.message().value()["params"]["sessionId"], alias);
        if permission {
            let request = next(&mut attached).await;
            assert_eq!(request.message().value()["params"]["sessionId"], alias);
            let answer = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}"#).unwrap();
            sender
                .answer(request.request_ticket().unwrap().clone(), answer)
                .await
                .unwrap();
        } else {
            let wrong = AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
            )
            .unwrap();
            assert!(
                sender.send(wrong).await.is_err(),
                "primary alias must not cancel this secondary turn"
            );
            sender.send(AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","method":"session/cancel","params":{{"sessionId":"{alias}"}}}}"#)).unwrap()).await.unwrap();
        }
        let result = next(&mut attached).await;
        assert!(result.message().raw_json().contains("\"id\":-0"));
        assert_eq!(
            result.message().value()["result"]["stopReason"],
            if permission { "end_turn" } else { "cancelled" }
        );
        assert_eq!(engine.acp_session_id().await, primary);
        assert_eq!(engine.acp_state().await.unwrap(), state);
        assert_eq!(engine.observe_turn(), observation);
        assert!(
            engine.take_updates().is_empty(),
            "secondary content must never enter the primary legacy buffer"
        );
        assert!(
            live.try_recv().is_err(),
            "secondary content must never enter AgentUpdate projection"
        );
        attached.close().await.unwrap();
        engine.kill().await;
    }
}

#[tokio::test]
async fn session_creation_rejects_expansion_before_native_effects_and_cannot_reuse_alias() {
    let directory = CreationDirectory::new();
    let witness = directory.path().join("creations");
    let engine = creation_engine(&[(
        "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
        witness.to_str().unwrap(),
    )])
    .await;
    let mut attached = creation_attach(&engine).await;
    let sender = attached.sender();
    for params in [
        r#"{"cwd":"/","mcpServers":[]}"#,
        r#"{"cwd":"/tmp","mcpServers":[{"name":"bad","command":"/bin/sh","args":[],"env":[]}]}"#,
        r#"{"cwd":"/tmp","mcpServers":[],"additionalDirectories":["/"]}"#,
        r#"{"cwd":"/tmp","mcpServers":[],"_meta":{"settings":{}}}"#,
    ] {
        let message = AcpMessage::parse(
            1,
            &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"session/new","params":{params}}}"#),
        )
        .unwrap();
        assert!(sender.send(message).await.is_err());
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(&witness).unwrap())
                .unwrap()["count"],
            1,
            "refused parameters must not enqueue a native creation"
        );
    }
    sender.send(create_context("\"created\"")).await.unwrap();
    let created = next(&mut attached).await;
    let alias = created.message().value()["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        sender.send(create_context("2")).await.is_err(),
        "one emitted attempt per channel"
    );
    attached.close().await.unwrap();
    let replacement = creation_attach(&engine).await;
    let wrong = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{{"sessionId":"{alias}","prompt":[]}}}}"#)).unwrap();
    assert_eq!(
        replacement.sender().send(wrong).await,
        Err(nexus_contracts::AcpPortError::InvalidTarget)
    );
    replacement.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_creation_lifetime_budget_is_not_refilled_by_channel_close() {
    let directory = CreationDirectory::new();
    let witness = directory.path().join("creations");
    let engine = creation_engine(&[(
        "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
        witness.to_str().unwrap(),
    )])
    .await;
    for attempt in 0..9 {
        let mut attached = creation_attach(&engine).await;
        let sent = attached
            .sender()
            .send(create_context("9007199254740993"))
            .await;
        if attempt == 8 {
            assert!(sent.is_err());
        } else {
            sent.unwrap();
            assert!(next(&mut attached).await.message().value()["result"]["sessionId"].is_string());
        }
        attached.close().await.unwrap();
    }
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(witness).unwrap())
            .unwrap()["count"],
        9,
        "only primary plus eight reserved attempts may reach the peer"
    );
    engine.kill().await;
}

#[tokio::test]
async fn session_creation_grant_requires_matching_absolute_configured_workspace() {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    for (command_cwd, launch_cwd) in [
        (None, Some("/tmp")),
        (Some("/tmp"), None),
        (Some("/tmp"), Some("/")),
        (Some("."), Some("/tmp")),
    ] {
        let engine = AcpEngine::new();
        engine
            .spawn_and_initialize(&HarnessCommand {
                program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
                cwd: command_cwd.map(str::to_owned),
                env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
                ..Default::default()
            })
            .await
            .unwrap();
        engine
            .new_session(
                Some("/tmp"),
                &LaunchCtx {
                    cwd: launch_cwd.map(str::to_owned),
                    acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let attached = creation_attach(&engine).await;
        let offered = attached.profile().send_methods.contains("session/new");
        attached.close().await.unwrap();
        engine.kill().await;
        assert!(
            !offered,
            "grant cannot infer process cwd or substitute a different configured workspace"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn session_creation_workspace_is_captured_before_native_initialize_wait() {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    let directory = CreationDirectory::new();
    let old = directory.path().join("old");
    let new = directory.path().join("new");
    let link = directory.path().join("workspace");
    let gate = directory.path().join("initialize");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    std::os::unix::fs::symlink(&old, &link).unwrap();
    let engine = AcpEngine::new();
    let command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        cwd: Some(link.to_str().unwrap().into()),
        env: vec![
            ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
            (
                "FAKE_ACP_PROTOCOL_INITIALIZE_GATE".into(),
                gate.to_str().unwrap().into(),
            ),
        ],
        ..Default::default()
    };
    let change = async {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !gate.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&new, &link).unwrap();
        std::fs::write(gate.with_extension("release"), b"release").unwrap();
    };
    let (spawned, ()) = tokio::join!(engine.spawn_and_initialize(&command), change);
    spawned.unwrap();
    engine
        .new_session(
            link.to_str(),
            &LaunchCtx {
                cwd: Some(link.to_str().unwrap().into()),
                acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let attached = creation_attach(&engine).await;
    let offered = attached.profile().send_methods.contains("session/new");
    attached.close().await.unwrap();
    engine.kill().await;
    assert!(!offered, "post-initialize path retargeting cannot change the workspace grant captured for this process");
}

#[tokio::test]
async fn session_creation_cannot_retroactively_upgrade_an_existing_binding() {
    let engine = engine_with(&[]).await;
    engine
        .new_session(
            Some("/tmp"),
            &LaunchCtx {
                cwd: Some("/tmp".into()),
                acp_session_creation:
                    nexus_agent::adapter::engine::AcpSessionCreation::RestrictedWorkspace,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let attached = creation_attach(&engine).await;
    assert!(!attached.profile().send_methods.contains("session/new"));
    assert_eq!(
        attached.sender().send(create_context("1")).await,
        Err(nexus_contracts::AcpPortError::UnsupportedMethod)
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn session_creation_raw_result_tokens_survive_and_dropped_sdk_handle_emits_no_cancel() {
    let directory = CreationDirectory::new();
    let witness = directory.path().join("notifications");
    let path = witness.to_str().unwrap();
    let requests = directory.path().join("requests");
    let raw = r#"{"sessionId":"private-secondary","_meta":{"n":9007199254740993,"exponent":1e30,"null":null,"$serde_json::private::Number":"ordinary"}}"#;
    let engine = creation_engine(&[
        ("FAKE_ACP_PROTOCOL_CREATION_RESULT", raw),
        ("FAKE_ACP_PROTOCOL_NOTIFICATION_WITNESS", path),
        (
            "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
            requests.to_str().unwrap(),
        ),
    ])
    .await;
    let mut attached = creation_attach(&engine).await;
    attached.sender().send(create_context("-0")).await.unwrap();
    let result = next(&mut attached).await;
    assert!(result.message().raw_json().contains("\"id\":-0"));
    assert!(result.message().raw_json().contains("\"exponent\":1e30"));
    assert!(result.message().raw_json().contains("9007199254740993"));
    assert_eq!(
        result.message().value()["result"]["_meta"]["null"],
        serde_json::Value::Null
    );
    assert!(!result.message().raw_json().contains("private-secondary"));
    let request: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(requests).unwrap()).unwrap();
    assert_eq!(
        request["request"]["params"],
        serde_json::json!({"cwd":"/tmp","mcpServers":[]}),
        "public creation must not copy primary settings, bus identity or LaunchCtx metadata"
    );
    assert!(
        !witness.exists(),
        "dropping SentRequest must not emit any synthetic cancellation notification"
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn session_creation_late_success_after_close_cannot_be_adopted_by_successor() {
    let directory = CreationDirectory::new();
    let gate = directory.path().join("creation");
    let engine =
        creation_engine(&[("FAKE_ACP_PROTOCOL_CREATION_GATE", gate.to_str().unwrap())]).await;
    let original = creation_attach(&engine).await;
    original.sender().send(create_context("1")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !gate.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    original.close().await.unwrap();
    let mut successor = creation_attach(&engine).await;
    assert!(
        successor.sender().send(create_context("2")).await.is_err(),
        "uncertain old creation keeps its pending reservation"
    );
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), successor.recv())
            .await
            .is_err(),
        "late old result must not transfer to a new channel"
    );
    let foreign = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"fake-session-1-secondary-2","prompt":[]}}"#).unwrap();
    assert_eq!(
        successor.sender().send(foreign).await,
        Err(nexus_contracts::AcpPortError::InvalidTarget)
    );
    successor.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn session_creation_close_releases_admission_fence_without_waiting_for_native_result() {
    let directory = CreationDirectory::new();
    let gate = directory.path().join("creation");
    let engine =
        creation_engine(&[("FAKE_ACP_PROTOCOL_CREATION_GATE", gate.to_str().unwrap())]).await;
    let attached = creation_attach(&engine).await;
    attached.sender().send(create_context("1")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !gate.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let before = engine.observe_turn();
    attached.close().await.unwrap();
    let release = async {
        let admitted = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while engine.observe_turn() == before {
                tokio::task::yield_now().await;
            }
        })
        .await;
        // Always release the disposable peer and finish owned work even when testing a regression.
        std::fs::write(gate.with_extension("release"), b"release").unwrap();
        admitted
    };
    let (legacy, admitted) = tokio::join!(
        engine.inject("legacy after closed creation".into()),
        release
    );
    engine.kill().await;
    legacy.unwrap();
    admitted.expect(
        "closed creation must not retain the turn-admission lock until its native response",
    );
}

#[tokio::test]
async fn session_creation_native_error_is_correlated_without_changing_primary_or_retrying() {
    let directory = CreationDirectory::new();
    let witness = directory.path().join("requests");
    let engine = creation_engine(&[
        ("FAKE_ACP_PROTOCOL_CREATION_ERROR", "1"),
        (
            "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
            witness.to_str().unwrap(),
        ),
    ])
    .await;
    let primary = engine.acp_session_id().await;
    let mut attached = creation_attach(&engine).await;
    attached
        .sender()
        .send(create_context("null"))
        .await
        .unwrap();
    let result = next(&mut attached).await;
    assert!(result.message().raw_json().contains("\"id\":null"));
    assert_eq!(
        result.message().value()["error"]["data"],
        serde_json::Value::Null
    );
    assert_eq!(engine.acp_session_id().await, primary);
    assert!(attached.sender().send(create_context("2")).await.is_err());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(witness).unwrap())
            .unwrap()["count"],
        2
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

struct CreationDirectory(std::path::PathBuf);
impl CreationDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for CreationDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_creation_unknown_bootstrap_callback_is_not_disclosed_or_auto_approved() {
    let directory = CreationDirectory::new();
    let witness = directory.path().join("callback");
    let engine = creation_engine(&[
        ("FAKE_ACP_PROTOCOL_CREATION_PERMISSION", "1"),
        (
            "FAKE_ACP_PROTOCOL_CREATION_PERMISSION_WITNESS",
            witness.to_str().unwrap(),
        ),
    ])
    .await;
    let mut attached = creation_attach(&engine).await;
    attached.sender().send(create_context("1")).await.unwrap();
    let first = next(&mut attached).await;
    let answer: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(witness).unwrap()).unwrap();
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        first.message().kind(),
        nexus_contracts::acp::AcpMessageKind::Response,
        "unattributed bootstrap callback must not mint a public ticket"
    );
    assert_eq!(
        answer["error"]["code"], -32601,
        "unknown native context cannot fall back to legacy permission auto-approval"
    );
}

/// The trusted backend identity production engines capture from their harness id.
fn descriptor_engine() -> AcpEngine {
    AcpEngine::for_harness(nexus_contracts::HarnessId::new("fixture-backend").unwrap())
}
async fn next_event(
    attached: &mut nexus_contracts::AcpAttachment,
) -> nexus_contracts::AcpInboundEvent {
    tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv_event())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}
fn descriptor(event: nexus_contracts::AcpInboundEvent) -> nexus_contracts::AcpContextDescriptor {
    match event {
        nexus_contracts::AcpInboundEvent::ContextDescriptor(descriptor) => descriptor,
        nexus_contracts::AcpInboundEvent::Message(message) => {
            panic!("descriptor expected, got {}", message.message().raw_json())
        }
    }
}
fn public(event: nexus_contracts::AcpInboundEvent) -> nexus_contracts::AcpInboundMessage {
    match event {
        nexus_contracts::AcpInboundEvent::Message(message) => message,
        nexus_contracts::AcpInboundEvent::ContextDescriptor(_) => {
            panic!("unexpected server-only descriptor")
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_descriptor_precedes_the_correlated_creation_result_only_on_an_opted_in_scope() {
    let engine = creation_engine_for(descriptor_engine(), &[]).await;
    let mut plain = creation_attach(&engine).await;
    plain.sender().send(create_context("1")).await.unwrap();
    let created = public(next_event(&mut plain).await);
    assert!(created.message().value()["result"]["sessionId"]
        .as_str()
        .unwrap()
        .starts_with("context-"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), plain.recv_event())
            .await
            .is_err(),
        "a scope that did not opt in never receives a descriptor"
    );
    plain.close().await.unwrap();
    let mut attached = creation_attach(&engine).await;
    let seam = attached.accept_context_descriptors();
    if seam.is_none() {
        engine.kill().await;
    }
    let seam = seam.expect("a managed native connection supports the seam");
    let connection = seam.native_connection().to_owned();
    assert_eq!(seam.backend_id(), "fixture-backend");
    assert_eq!(
        engine.acp_state().await.unwrap()["nativeConnection"],
        connection.as_str(),
        "the opt-in and agent.acp.state read the same captured Bridge"
    );
    attached
        .sender()
        .send(create_context("9007199254740993"))
        .await
        .unwrap();
    let descriptor = descriptor(next_event(&mut attached).await);
    let created = public(next_event(&mut attached).await);
    assert!(created
        .message()
        .raw_json()
        .contains("\"id\":9007199254740993"));
    assert_eq!(
        descriptor.public_session_id(),
        created.message().value()["result"]["sessionId"]
    );
    assert_eq!(descriptor.response_id(), "9007199254740993");
    assert_eq!(descriptor.native_context_id(), "fake-session-1-secondary-3");
    assert_eq!(descriptor.native_connection(), connection);
    assert_eq!(descriptor.backend_id(), "fixture-backend");
    assert_eq!(
        descriptor.backend_id(),
        seam.backend_id(),
        "the opt-in certifies the backend its descriptors carry"
    );
    assert_eq!(descriptor.provenance(), "native-session-new");
    assert!(!created
        .message()
        .raw_json()
        .contains("fake-session-1-secondary-3"));
    attached.sender().send(prompt("2")).await.unwrap();
    let result = public(next_event(&mut attached).await);
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn context_descriptor_is_absent_for_native_errors_and_without_a_trusted_backend() {
    let engine = creation_engine_for(
        descriptor_engine(),
        &[("FAKE_ACP_PROTOCOL_CREATION_ERROR", "1")],
    )
    .await;
    let mut attached = creation_attach(&engine).await;
    let accepted = attached.accept_context_descriptors().is_some();
    if !accepted {
        engine.kill().await;
    }
    assert!(accepted);
    attached
        .sender()
        .send(create_context("null"))
        .await
        .unwrap();
    let refused = public(next_event(&mut attached).await);
    assert_eq!(refused.message().value()["error"]["code"], -32000);
    attached.close().await.unwrap();
    engine.kill().await;
    let engine = creation_engine(&[]).await;
    let mut attached = creation_attach(&engine).await;
    assert_eq!(
        attached.accept_context_descriptors(),
        None,
        "no trusted backend id: the seam is unsupported"
    );
    attached.sender().send(create_context("1")).await.unwrap();
    let created = public(next_event(&mut attached).await);
    assert!(created.message().value()["result"]["sessionId"].is_string());
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn context_descriptor_is_absent_for_a_retired_scope_and_its_late_result() {
    let directory = CreationDirectory::new();
    let gate = directory.path().join("creation");
    let engine = creation_engine_for(
        descriptor_engine(),
        &[("FAKE_ACP_PROTOCOL_CREATION_GATE", gate.to_str().unwrap())],
    )
    .await;
    let original = creation_attach(&engine).await;
    let accepted = original.accept_context_descriptors().is_some();
    original.sender().send(create_context("1")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !gate.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    original.close().await.unwrap();
    let mut successor = creation_attach(&engine).await;
    let successor_accepted = successor.accept_context_descriptors().is_some();
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    let late = tokio::time::timeout(
        std::time::Duration::from_millis(100),
        successor.recv_event(),
    )
    .await
    .is_err();
    successor.close().await.unwrap();
    engine.kill().await;
    assert!(accepted && successor_accepted);
    assert!(
        late,
        "a late retired result yields neither descriptor nor response"
    );
}

#[tokio::test]
async fn context_descriptor_is_absent_for_primary_colliding_or_duplicate_native_roots() {
    let engine = creation_engine_for(
        descriptor_engine(),
        &[(
            "FAKE_ACP_PROTOCOL_CREATION_RESULT",
            r#"{"sessionId":"fake-session-1"}"#,
        )],
    )
    .await;
    let mut attached = creation_attach(&engine).await;
    let accepted = attached.accept_context_descriptors().is_some();
    attached.sender().send(create_context("1")).await.unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv_event())
        .await
        .unwrap();
    engine.kill().await;
    assert!(accepted);
    assert!(
        matches!(outcome, Err(nexus_contracts::AcpPortError::InvalidTarget)),
        "a primary-colliding root fails the scope without a descriptor: {outcome:?}"
    );
    let engine = creation_engine_for(
        descriptor_engine(),
        &[(
            "FAKE_ACP_PROTOCOL_CREATION_RESULT",
            r#"{"sessionId":"duplicate-root"}"#,
        )],
    )
    .await;
    let mut first = creation_attach(&engine).await;
    let accepted = first.accept_context_descriptors().is_some();
    if !accepted {
        engine.kill().await;
    }
    assert!(accepted);
    first.sender().send(create_context("1")).await.unwrap();
    assert_eq!(
        descriptor(next_event(&mut first).await).native_context_id(),
        "duplicate-root"
    );
    public(next_event(&mut first).await);
    first.close().await.unwrap();
    let mut second = creation_attach(&engine).await;
    assert!(second.accept_context_descriptors().is_some());
    second.sender().send(create_context("2")).await.unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), second.recv_event())
        .await
        .unwrap();
    engine.kill().await;
    assert!(
        matches!(outcome, Err(nexus_contracts::AcpPortError::InvalidTarget)),
        "a duplicate root fails the scope without a descriptor: {outcome:?}"
    );
}

#[tokio::test]
async fn replaced_native_connection_reusing_a_native_root_has_a_different_incarnation() {
    assert!(
        descriptor_engine().acp_state().await.unwrap()["nativeConnection"].is_null(),
        "no managed bridge reports no incarnation"
    );
    let mut incarnations = Vec::new();
    // Production replaces a managed connection with a freshly spawned engine and Bridge; one
    // engine never reconnects after kill. Both generations serve the same public target.
    for _ in 0..2 {
        let engine = creation_engine_for(
            descriptor_engine(),
            &[(
                "FAKE_ACP_PROTOCOL_CREATION_RESULT",
                r#"{"sessionId":"reused-native-root"}"#,
            )],
        )
        .await;
        let mut attached = creation_attach(&engine).await;
        let connection = attached
            .accept_context_descriptors()
            .map(|seam| seam.native_connection().to_owned());
        if connection.is_none() {
            engine.kill().await;
        }
        let connection = connection.expect("managed native seam");
        assert_eq!(
            engine.acp_state().await.unwrap()["nativeConnection"],
            connection.as_str()
        );
        attached.sender().send(create_context("1")).await.unwrap();
        let descriptor = descriptor(next_event(&mut attached).await);
        let created = public(next_event(&mut attached).await);
        assert_eq!(descriptor.native_context_id(), "reused-native-root");
        assert_eq!(descriptor.native_connection(), connection);
        assert_eq!(
            descriptor.public_session_id(),
            created.message().value()["result"]["sessionId"]
        );
        attached.close().await.unwrap();
        engine.kill().await;
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !engine.acp_state().await.unwrap()["nativeConnection"].is_null() {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("a dead managed connection reports no live incarnation");
        incarnations.push(descriptor);
    }
    assert_eq!(
        incarnations[0].native_context_id(),
        incarnations[1].native_context_id()
    );
    assert_ne!(
        incarnations[0].native_connection(),
        incarnations[1].native_connection(),
        "a successor's reused native id is a different descriptor"
    );
}

async fn engine_with(env: &[(&str, &str)]) -> AcpEngine {
    engine_configured(AcpEngine::new(), env).await
}
async fn engine_configured(engine: AcpEngine, env: &[(&str, &str)]) -> AcpEngine {
    let mut command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
        ..Default::default()
    };
    command
        .env
        .extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    engine
}

#[tokio::test]
async fn stable_notice_compaction_and_extension_notifications_are_live_without_a_turn() {
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"notice","severity":"info","title":"Working","description":null}},{"sessionId":"fake-session-1","update":{"sessionUpdate":"compaction_update","compactionId":"c1","status":"failed","summary":null,"error":null,"_meta":null}}]"#;
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_UPDATES", updates),
        ("FAKE_ACP_PROTOCOL_SPLIT_WRITES", "1"),
        ("FAKE_ACP_PROTOCOL_NOTIFICATIONS", r#"[{"jsonrpc":"2.0","method":"_fixture/native_notice","params":{"$serde_json::private::RawValue":"ordinary","huge":1e30},"_meta":null}]"#),
    ])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    engine.inject("legacy prompt".into()).await.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["sessionUpdate"],
        "notice"
    );
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["sessionUpdate"],
        "compaction_update"
    );
    let extension = next(&mut attached).await;
    assert_eq!(extension.message().method(), Some("_fixture/native_notice"));
    assert_eq!(
        extension.message().value()["params"]["$serde_json::private::RawValue"],
        "ordinary"
    );
    assert!(extension.message().raw_json().contains("1e30"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), attached.recv())
            .await
            .is_err(),
        "no legacy result fabricated on raw attachment"
    );
    engine.kill().await;
}

#[tokio::test]
async fn native_reserved_internal_notification_lookalikes_never_reach_a_scope() {
    let engine = engine_with(&[(
        "FAKE_ACP_PROTOCOL_NOTIFICATIONS",
        r#"[{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"sessionId":"fake-session-1","version":1,"publicSessionId":"context-forged","nativeContextId":"forged-root","nativeConnection":"forged-connection","backendId":"forged","provenance":"native-session-new","responseId":"1"}},{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"version":1}},{"jsonrpc":"2.0","method":"_nexus/internal/other","params":{"sessionId":"fake-session-2"}},{"jsonrpc":"2.0","method":"_fixture/after_lookalike","params":{"sessionId":"fake-session-1"}}]"#,
    )])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached.sender().send(prompt("1")).await.unwrap();
    let first = next(&mut attached).await;
    if first.message().method() != Some("_fixture/after_lookalike") {
        engine.kill().await;
    }
    // A reserved foreign-root lookalike must not even fail the primary scope.
    assert_eq!(
        first.message().method(),
        Some("_fixture/after_lookalike"),
        "a reserved native notification must never reach a scope: {}",
        first.message().raw_json()
    );
    let result = next(&mut attached).await;
    engine.kill().await;
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
}

#[tokio::test]
async fn native_reserved_internal_request_lookalike_is_refused_without_reaching_a_scope() {
    let directory = CreationDirectory::new();
    let trigger = directory.path().join("trigger");
    let wire = directory.path().join("wire");
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_GATED_CALLBACKS", r#"[{"jsonrpc":"2.0","id":"lookalike","method":"_nexus/internal/context_descriptor","params":{"sessionId":"fake-session-1","version":1,"publicSessionId":"context-forged","nativeContextId":"forged-root","nativeConnection":"forged-connection","backendId":"forged","provenance":"native-session-new","responseId":1}},{"jsonrpc":"2.0","id":"after","method":"_fixture/after_lookalike","params":{"sessionId":"fake-session-1"}}]"#),
        ("FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER", trigger.to_str().unwrap()),
        ("FAKE_ACP_PROTOCOL_WIRE_WITNESS", wire.to_str().unwrap()),
    ])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    std::fs::write(&trigger, b"release").unwrap();
    let first = next(&mut attached).await;
    let refused = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let refusal = std::fs::read_to_string(&wire).ok().and_then(|raw| {
                raw.lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .find(|frame| frame["id"] == "lookalike")
            });
            if let Some(refusal) = refusal {
                break refusal;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await;
    attached.close().await.unwrap();
    engine.kill().await;
    assert_eq!(
        first.message().method(),
        Some("_fixture/after_lookalike"),
        "a reserved native request must never mint a scope ticket: {}",
        first.message().raw_json()
    );
    assert_eq!(
        refused.expect("native lookalike request receives a bounded real reply")["error"]["code"],
        -32601
    );
}

#[tokio::test]
async fn schema_support_cannot_upgrade_negotiated_native_content_capability() {
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_NO_IMAGE", "1")]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let request = AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"image","mimeType":"image/png","data":"AA=="}]}}"#).unwrap();
    assert_eq!(
        attached.sender().send(request).await.unwrap_err(),
        nexus_contracts::AcpPortError::Unsupported
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), attached.recv())
            .await
            .is_err(),
        "unsupported content must not reach native prompt"
    );
    engine.kill().await;
}

#[tokio::test]
async fn closing_public_turn_before_client_request_cannot_fall_back_to_typed_autoapproval() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let witness = directory.join("answered");
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ("FAKE_ACP_PROTOCOL_PERMISSION_DELAY_MS", "150"),
        (
            "FAKE_ACP_PROTOCOL_PERMISSION_RESPONSE_WITNESS",
            &witness.display().to_string(),
        ),
    ])
    .await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    attached.sender().send(prompt("1")).await.unwrap();
    attached.close().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let fresh = engine.attach_acp(&target()).await.unwrap();
    assert!(
        fresh.sender().send(prompt("2")).await.is_err(),
        "orphan callback is unsettled/busy, not healthy next-turn availability"
    );
    fresh.close().await.unwrap();
    engine.kill().await;
    let answered = witness.exists();
    std::fs::remove_dir_all(directory).unwrap();
    assert!(
        !answered,
        "closed raw turn must never acquire a second typed permission responder"
    );
}

#[tokio::test]
async fn delayed_callback_of_closed_turn_cannot_mint_a_replacement_attachment_ticket() {
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ("FAKE_ACP_PROTOCOL_PERMISSION_DELAY_MS", "150"),
    ])
    .await;
    let original = engine.attach_acp(&target()).await.unwrap();
    original.sender().send(prompt("1")).await.unwrap();
    original.close().await.unwrap();
    let mut replacement = engine.attach_acp(&target()).await.unwrap();
    let received =
        tokio::time::timeout(std::time::Duration::from_millis(250), replacement.recv()).await;
    engine.kill().await;
    assert!(
        received.is_err(),
        "replacement must receive no ticket/message for the original turn's delayed callback"
    );
}

#[tokio::test]
async fn native_unsupported_protocol_negotiation_refuses_attachment_without_prompt_effects() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let witness = directory.join("prompt");
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_VERSION_TWO", "1"),
        (
            "FAKE_ACP_PROTOCOL_PROMPT_WITNESS",
            &witness.display().to_string(),
        ),
    ])
    .await;
    let attachment = engine.attach_acp(&target()).await;
    engine.kill().await;
    assert!(
        !witness.exists(),
        "attachment admission must have no native prompt side effect"
    );
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(
        attachment.unwrap_err(),
        nexus_contracts::AcpPortError::Unsupported
    );
}

#[tokio::test]
async fn legacy_cancel_reserves_capacity_before_sdk_enqueue_when_native_writer_is_gated() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let gate = directory.join("read");
    let witness = directory.join("cancelled");
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_READ_GATE", &gate.display().to_string()),
        (
            "FAKE_ACP_PROTOCOL_CANCEL_WITNESS",
            &witness.display().to_string(),
        ),
    ])
    .await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    let request = AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{}"}}]}}}}"#, "x".repeat(256*1024))).unwrap();
    let sending = sender.send(request);
    tokio::pin!(sending);
    tokio::select! { result = &mut sending => panic!("native writer should be gated: {result:?}"), _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {} }
    let mut admitted = 0usize;
    let mut rejected = 0usize;
    for _ in 0..100 {
        if engine.cancel_active_turn().await.is_ok() {
            admitted += 1;
        } else {
            rejected += 1;
        }
    }
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    sending.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if std::fs::read_to_string(&witness).ok().as_deref() == Some(&admitted.to_string()) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(
        admitted, 2,
        "only reserved native control slots may enter the SDK queue"
    );
    assert_eq!(rejected, 98, "overload must be refused before SDK enqueue");
}

#[tokio::test]
async fn unsupported_and_typed_callback_replies_reserve_before_sdk_enqueue() {
    for permission in [false, true] {
        let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&directory).unwrap();
        let gate = directory.join("read");
        let trigger = directory.join("callbacks");
        let callbacks: Vec<_> = (0..3).map(|id| if permission {
            serde_json::json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission","params":{"sessionId":"fake-session-1","toolCall":{"toolCallId":"tool","title":"fixture","kind":"other","status":"pending"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}})
        } else {
            serde_json::json!({"jsonrpc":"2.0","id":id,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}})
        }).collect();
        let frames = serde_json::to_string(&callbacks).unwrap();
        let engine = engine_with(&[
            ("FAKE_ACP_PROTOCOL_READ_GATE", &gate.display().to_string()),
            ("FAKE_ACP_PROTOCOL_GATED_CALLBACKS", &frames),
            (
                "FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER",
                &trigger.display().to_string(),
            ),
        ])
        .await;
        let injecting = engine.inject("x".repeat(256 * 1024));
        tokio::pin!(injecting);
        tokio::select! {
            result = &mut injecting => panic!("native writer must remain gated: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        std::fs::write(&trigger, b"emit").unwrap();
        // Two charged control replies may queue. The third must explicitly
        // fail the connection, not enter SDK's unbounded fallback reply queue.
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), &mut injecting).await;
        engine.kill().await;
        std::fs::remove_dir_all(directory).unwrap();
        assert!(
            outcome.is_ok(),
            "callback overload must fail before the native write deadline"
        );
        assert!(
            outcome.unwrap().is_err(),
            "overload cannot fabricate a native prompt success"
        );
    }
}

#[tokio::test]
async fn unresolved_public_turn_uses_existing_configured_native_deadline() {
    // Isolate the operator environment override from other concurrently running
    // native regression tests; the child executes only this exact witness.
    if std::env::var("ACP_DEADLINE_WITNESS_CHILD").as_deref() != Ok("1") {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unresolved_public_turn_uses_existing_configured_native_deadline",
            ])
            .env("ACP_DEADLINE_WITNESS_CHILD", "1")
            .env("NEXUS_ACP_TURN_TIMEOUT_SECS", "1")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "isolated native deadline witness failed"
        );
        return;
    }
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ("FAKE_ACP_PROTOCOL_PERMISSION_DELAY_MS", "150"),
    ])
    .await;
    let attachment = engine.attach_acp(&target()).await.unwrap();
    attachment.sender().send(prompt("1")).await.unwrap();
    attachment.close().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let mut fresh = engine.attach_acp(&target()).await.unwrap();
    let error = tokio::time::timeout(std::time::Duration::from_secs(3), fresh.recv())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error, nexus_contracts::AcpPortError::Rpc(ref error) if error.message == "native ACP prompt result deadline; outcome unknown")
    );
    engine.kill().await;
}

#[tokio::test]
async fn native_invalid_future_updates_and_foreign_roots_fail_visibly_without_success() {
    for update in [
        r#"{"sessionId":"fake-session-1","update":{"sessionUpdate":"future_update","secret":"DO_NOT_LOG"}}"#,
        r#"{"sessionId":"foreign-root","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"DO_NOT_LOG"}}}"#,
    ] {
        let engine = engine_with(&[("FAKE_ACP_PROTOCOL_RAW_UPDATE", update)]).await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        attached.sender().send(prompt("1")).await.unwrap();
        let error = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
            .await
            .unwrap()
            .unwrap_err();
        assert!(!error.to_string().contains("DO_NOT_LOG"));
        assert!(!format!("{error:?}").contains("foreign-root"));
        engine.kill().await;
    }
}

#[tokio::test]
async fn native_eof_and_partial_frame_fail_pending_prompt_without_fabricated_result() {
    for (key, value) in [
        ("FAKE_ACP_PROTOCOL_EOF", "prompt"),
        ("FAKE_ACP_PROTOCOL_PARTIAL_EOF", "1"),
    ] {
        let engine = engine_with(&[(key, value)]).await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        let _ = attached.sender().send(prompt("1")).await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
                .await
                .unwrap()
                .is_err()
        );
        engine.kill().await;
    }
}

#[tokio::test]
async fn bounded_receive_overflow_is_not_a_silent_gap_or_success() {
    let mut limits = nexus_agent::adapter::engine::AcpBridgeLimits::default();
    limits.receive_frames = 1;
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[("FAKE_ACP_PROTOCOL_FLOOD_UPDATES", "100")],
    )
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("1")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            match sender.send(prompt("2")).await {
                Err(nexus_contracts::AcpPortError::Closed) => break,
                Err(_) => tokio::task::yield_now().await,
                Ok(()) => panic!("overflowed live attachment must not admit another prompt"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        attached.recv().await.unwrap_err(),
        nexus_contracts::AcpPortError::StreamGap
    );
    engine.kill().await;
}

#[test]
fn oversized_operator_limits_are_rejected_before_tokio_capacity_panics() {
    for field in ["receive_frames", "public_inflight", "native_inflight"] {
        let mut limits = nexus_agent::adapter::engine::AcpBridgeLimits::default();
        match field {
            "receive_frames" => limits.receive_frames = usize::MAX,
            "public_inflight" => limits.public_inflight = usize::MAX,
            _ => limits.native_inflight = usize::MAX,
        }
        assert!(
            AcpEngine::new().with_bridge_limits(limits).is_err(),
            "reject oversized {field}"
        );
    }
}

#[tokio::test]
async fn default_conversation_selection_returns_resolved_public_alias() {
    let engine = engine_with(&[]).await;
    let mut selected = target();
    selected.conversation_id = None;
    let attachment = engine.attach_acp(&selected).await.unwrap();
    assert_eq!(
        attachment.target().conversation_id.as_deref(),
        Some("primary")
    );
    assert_eq!(attachment.target().agent_id, selected.agent_id);
    attachment.close().await.unwrap();
    selected.conversation_id = Some("foreign".into());
    assert_eq!(
        engine.attach_acp(&selected).await.unwrap_err(),
        nexus_contracts::AcpPortError::Unsupported
    );
    engine.kill().await;
}

#[tokio::test]
async fn stale_attachment_close_cannot_revoke_replacement_and_tickets_do_not_autoapprove() {
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_PERMISSION", "1")]).await;
    let mut old = engine.attach_acp(&target()).await.unwrap();
    let old_sender = old.sender();
    old_sender.send(prompt("1")).await.unwrap();
    let request = next(&mut old).await;
    old_sender.revoke();
    let mut fresh = engine.attach_acp(&target()).await.unwrap();
    old.close().await.unwrap();
    assert_eq!(
        old_sender.send(prompt("2")).await.unwrap_err(),
        nexus_contracts::AcpPortError::Closed
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), fresh.recv())
            .await
            .is_err(),
        "no permission autoapproval or fabricated completion after close"
    );
    let refused = fresh
        .sender()
        .send(
            AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
            )
            .unwrap(),
        )
        .await;
    assert!(
        refused.is_err(),
        "replacement attachment must not cancel the old scope's prompt"
    );
    engine.cancel_active_turn().await.unwrap();
    drop(request);
    fresh.close().await.unwrap();
    assert!(engine.is_connected().await);
    engine.kill().await;
}

#[tokio::test]
async fn public_ingress_limits_are_separate_from_native_legacy_output_policy() {
    let mut limits = nexus_agent::adapter::engine::AcpBridgeLimits::default();
    limits.public_frame_bytes = 512;
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[("FAKE_ACP_PROTOCOL_LARGE_UPDATE_BYTES", "2000")],
    )
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let big = AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{}"}}]}}}}"#, "y".repeat(513))).unwrap();
    let error = attached.sender().send(big).await.unwrap_err();
    assert!(
        matches!(error, nexus_contracts::AcpPortError::Rpc(ref error) if error.message == "public ACP ingress frame limit")
    );
    engine
        .inject("legacy is not public ingress".into())
        .await
        .unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["content"]["text"]
            .as_str()
            .unwrap()
            .len(),
        2000
    );
    engine.kill().await;
}

#[tokio::test]
async fn legacy_native_frame_larger_than_16mib_remains_supported() {
    let size = (17 * 1024 * 1024).to_string();
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_LARGE_UPDATE_BYTES", &size)]).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        engine.inject("large native output".into()),
    )
    .await
    .unwrap()
    .unwrap();
    let text_bytes: usize = engine
        .take_updates()
        .iter()
        .filter_map(|e| e.data["text"].as_str())
        .map(str::len)
        .sum();
    engine.kill().await;
    assert_eq!(text_bytes, 17 * 1024 * 1024);
}

#[tokio::test]
async fn native_frame_ceiling_reports_native_policy_not_public_ingress() {
    let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
        public_frame_bytes: 512,
        public_queued_bytes: 2048,
        native_frame_bytes: 2048,
        native_buffer_bytes: 32768,
        ..Default::default()
    };
    let engine = engine_configured(
        AcpEngine::new().with_bridge_limits(limits).unwrap(),
        &[("FAKE_ACP_PROTOCOL_LARGE_UPDATE_BYTES", "4096")],
    )
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached.sender().send(prompt("1")).await.unwrap();
    let error = attached.recv().await.unwrap_err();
    assert!(
        matches!(error, nexus_contracts::AcpPortError::Rpc(ref error) if error.message == "native ACP transport frame limit")
    );
    engine.kill().await;
}

#[tokio::test]
async fn full_content_and_raw_tokens_reach_native_without_global_id_replacement() {
    let engine = engine_with(&[]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let request = AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":"content","method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"primary remains text"},{"type":"image","mimeType":"image/png","data":"AA=="},{"type":"audio","mimeType":"audio/wav","data":"UklGRg=="},{"type":"resource_link","name":"Source","uri":"file:///source.rs"},{"type":"resource","resource":{"uri":"file:///source.rs","mimeType":"text/plain","text":"source"}},{"type":"resource","resource":{"uri":"file:///data.bin","blob":"AA=="}}],"_meta":{"$serde_json::private::Number":"ordinary","nested":{"$serde_json::private::RawValue":"also ordinary"},"arbitrary":1e30,"null":null}},"_meta":{"envelope":"primary"}}"#).unwrap();
    attached.sender().send(request.clone()).await.unwrap();
    let response = next(&mut attached).await;
    engine.kill().await;
    let meta = &response.message().value()["result"]["_meta"];
    assert_eq!(meta["prompt"], request.value()["params"]["prompt"]);
    assert_eq!(meta["_meta"], request.value()["params"]["_meta"]);
    assert_eq!(meta["request"]["_meta"], request.value()["_meta"]);
    assert_eq!(
        meta["params"]["sessionId"], "fake-session-1",
        "only known native session field rewritten"
    );
    assert!(meta["raw_request"]
        .as_str()
        .unwrap()
        .contains("\"arbitrary\":1e30"));
}

#[tokio::test]
async fn close_really_joins_a_pending_native_write_without_killing_runtime() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let gate = directory.join("read");
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_READ_GATE", &gate.display().to_string())]).await;
    let attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    let request = AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{}"}}]}}}}"#, "x".repeat(256*1024))).unwrap();
    let send = sender.send(request);
    tokio::pin!(send);
    tokio::select! { result = &mut send => panic!("native read is gated: {result:?}"), _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {} }
    let close = attached.close();
    tokio::pin!(close);
    tokio::select! { result = &mut close => panic!("close must join the pending attachment write: {result:?}"), _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {} }
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), &mut close)
        .await
        .unwrap()
        .unwrap();
    send.await.unwrap();
    assert!(engine.is_connected().await, "join must not kill runtime");
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

mod service_binding {
    use super::*;
    use async_trait::async_trait;
    use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, Agent, StreamEvent};
    use nexus_contracts::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    struct Identity;
    #[async_trait]
    impl IdentityPort for Identity {
        async fn register(&self, _: RegisterRequest) -> Result<RegisterResponse, ContractError> {
            unimplemented!()
        }
        async fn whoami(&self, _: &Caller) -> Result<Whoami, ContractError> {
            unimplemented!()
        }
        async fn resolve(&self, project: &str, id: &str) -> Result<Caller, ContractError> {
            assert_eq!(project, "", "project never narrows canonical resolution");
            assert_eq!(id, "fixture-agent");
            Ok(Caller {
                agent_id: Some(target().agent_id),
                session: target().runtime_id,
                name: "fixture".into(),
                project: "unrelated-label".into(),
                tier: Tier::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
            })
        }
        async fn members(
            &self,
            _: &Caller,
            _: MemberListRequest,
        ) -> Result<MemberListResponse, ContractError> {
            unimplemented!()
        }
        async fn status(
            &self,
            _: &Caller,
            _: StatusRequest,
        ) -> Result<StatusResponse, ContractError> {
            unimplemented!()
        }
        async fn heartbeat(&self, _: &Caller) -> Result<HeartbeatResponse, ContractError> {
            unimplemented!()
        }
        async fn assign_project(
            &self,
            _: &str,
            _: &str,
        ) -> Result<AssignProjectResponse, ContractError> {
            unimplemented!()
        }
    }
    struct Events;
    #[async_trait]
    impl EventSink for Events {
        async fn emit(&self, _: WsEvent) {}
    }
    /// Only adds a service publication gate; all protocol execution is the actual
    /// native adapter and disposable peer, not a successful mocked transport.
    struct GatedAdapter {
        native: Arc<nexus_agent::adapter::spawn_spec::SpawnSpecAdapter>,
        gate: AtomicBool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    #[async_trait]
    impl Adapter for GatedAdapter {
        async fn attach_acp(&self, target: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
            let attachment = self.native.attach_acp(target).await?;
            if self.gate.load(Ordering::Acquire) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(attachment)
        }
        async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
            self.native.open_session().await
        }
        async fn resume(&self, key: &str) -> Result<(), nexus_common::NexusError> {
            self.native.resume(key).await
        }
        async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
            self.native.inject(prompt).await
        }
        async fn stream_updates(&self) -> Result<Vec<StreamEvent>, nexus_common::NexusError> {
            self.native.stream_updates().await
        }
    }
    #[tokio::test]
    async fn exact_public_identity_and_adapter_binding_are_fenced_across_attach_await() {
        let native = Arc::new(nexus_agent::adapter::spawn_spec::SpawnSpecAdapter::new(
            HarnessId::new("fixture").unwrap(),
            HarnessCommand {
                program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
                env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
                ..Default::default()
            },
            LaunchCtx::default(),
        ));
        native.open_session().await.unwrap();
        let adapter = Arc::new(GatedAdapter {
            native: native.clone(),
            gate: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let service = Agent::new(
            AdapterRegistry::with_builtins(),
            Arc::new(Identity),
            Arc::new(Events),
        );
        service.bind_session(
            target().session_id,
            "fixture",
            "metadata-only",
            adapter.clone(),
            false,
        );
        let caller = Identity.resolve("", "fixture-agent").await.unwrap();
        let mut wrong = target();
        wrong.runtime_id = "stale-runtime".into();
        assert_eq!(
            service.attach_acp(&caller, &wrong).await.unwrap_err(),
            AcpPortError::InvalidTarget
        );
        let attachment = service.attach_acp(&caller, &target()).await.unwrap();
        let sender = attachment.sender();
        let unsupported = AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap();
        assert_eq!(
            sender.send(unsupported).await.unwrap_err(),
            AcpPortError::UnsupportedMethod
        );
        service.bind_session(
            target().session_id,
            "fixture",
            "another-label",
            adapter.clone(),
            false,
        );
        assert_eq!(
            sender.send(prompt("1")).await.unwrap_err(),
            AcpPortError::Closed
        );
        attachment.close().await.unwrap();
        adapter.gate.store(true, Ordering::Release);
        let target = target();
        let pending = service.attach_acp(&caller, &target);
        tokio::pin!(pending);
        tokio::select! { result = &mut pending => panic!("attach must remain gated: {result:?}"), _ = adapter.entered.notified() => {} }
        service.bind_session(
            target.session_id.clone(),
            "replacement",
            "irrelevant",
            Arc::new(nexus_agent::MockAdapter::new()),
            false,
        );
        adapter.release.notify_one();
        assert_eq!(pending.await.unwrap_err(), AcpPortError::StaleBinding);
        native
            .inject("native still lives after stale attachment".into())
            .await
            .unwrap();
        native.kill().await;
    }
}
fn prompt(id: &str) -> AcpMessage {
    AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"inspect"}}]}}}}"#)).unwrap()
}
async fn next(attached: &mut nexus_contracts::AcpAttachment) -> nexus_contracts::AcpInboundMessage {
    tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn all_stop_reasons_and_error_data_presence_are_native_envelopes() {
    for reason in [
        "end_turn",
        "max_tokens",
        "max_turn_requests",
        "refusal",
        "cancelled",
    ] {
        let engine = engine_with(&[("FAKE_ACP_PROTOCOL_STOP_REASON", reason)]).await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        attached.sender().send(prompt("null")).await.unwrap();
        let result = next(&mut attached).await;
        engine.kill().await;
        assert_eq!(result.message().value()["result"]["stopReason"], reason);
        assert_eq!(result.message().id(), Some(&serde_json::Value::Null));
    }
    for presence in ["absent", "null", "structured"] {
        let engine = engine_with(&[("FAKE_ACP_PROTOCOL_ERROR", presence)]).await;
        let mut attached = engine.attach_acp(&target()).await.unwrap();
        attached.sender().send(prompt("-0")).await.unwrap();
        let result = next(&mut attached).await;
        engine.kill().await;
        assert!(result.message().raw_json().contains("\"id\":-0"));
        let error = &result.message().value()["error"];
        assert_eq!(error["code"], -32042);
        match presence {
            "absent" => assert!(error.get("data").is_none()),
            "null" => assert_eq!(error.get("data"), Some(&serde_json::Value::Null)),
            _ => assert!(error["data"].is_object()),
        }
    }
}

#[tokio::test]
async fn unoffered_permission_option_is_rejected_before_native_answer_or_ticket_consumption() {
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_PERMISSION", "1")]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("1e0")).await.unwrap();
    let request = next(&mut attached).await;
    assert_eq!(
        request.message().method(),
        Some("session/request_permission")
    );
    let ticket = request.request_ticket().unwrap().clone();
    let wrong = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"outcome":{"outcome":"selected","optionId":"not-offered"}}}"#).unwrap();
    let rejected = sender.answer(ticket.clone(), wrong).await;
    // Keep the disposable peer owned even if the regression is reintroduced.
    if rejected.is_ok() {
        engine.kill().await;
    }
    assert_eq!(
        rejected,
        Err(nexus_contracts::AcpPortError::InvalidResponse(
            nexus_contracts::acp::AcpValidationError::ResponseMismatch
        ))
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), attached.recv())
            .await
            .is_err(),
        "invalid selection must not settle the native permission or prompt"
    );
    let valid = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}"#).unwrap();
    sender.answer(ticket.clone(), valid.clone()).await.unwrap();
    let result = next(&mut attached).await;
    let duplicate = sender.answer(ticket, valid).await;
    engine.kill().await;
    assert_eq!(
        duplicate,
        Err(nexus_contracts::AcpPortError::RequestAlreadyAnswered)
    );
    assert!(result.message().raw_json().contains("\"id\":1e0"));
    assert_eq!(
        result.message().value()["result"]["_meta"]["permission_response"]["result"]["outcome"]
            ["optionId"],
        "allow-once"
    );
}

#[tokio::test]
async fn permission_ticket_answers_exact_native_instance_while_prompt_pending() {
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_PERMISSION", "1")]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("\"prompt\"")).await.unwrap();
    let request = next(&mut attached).await;
    assert_eq!(
        request.message().method(),
        Some("session/request_permission")
    );
    assert_eq!(
        request.message().id().unwrap().to_string(),
        "9007199254740993"
    );
    assert_eq!(request.message().value()["params"]["sessionId"], "primary");
    let answer = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}},"_meta":{"answer":true}}"#).unwrap();
    sender
        .answer(request.request_ticket().unwrap().clone(), answer.clone())
        .await
        .unwrap();
    assert_eq!(
        sender
            .answer(request.request_ticket().unwrap().clone(), answer)
            .await
            .unwrap_err(),
        nexus_contracts::AcpPortError::RequestAlreadyAnswered
    );
    let result = next(&mut attached).await;
    engine.kill().await;
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
    assert_eq!(
        result.message().value()["result"]["_meta"]["permission_response"]["_meta"]["answer"],
        true
    );
}

#[tokio::test]
async fn cancel_is_admitted_without_prompt_completion_or_notification_response() {
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("1e0")).await.unwrap();
    assert!(
        sender.send(prompt("2")).await.is_err(),
        "shared native turn is busy"
    );
    sender
        .send(
            AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let result = next(&mut attached).await;
    assert_eq!(
        result.message().value()["result"]["stopReason"],
        "cancelled"
    );
    assert!(result.message().raw_json().contains("\"id\":1e0"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), attached.recv())
            .await
            .is_err(),
        "notification has no reply"
    );
    attached.close().await.unwrap();
    engine.kill().await;
}

#[tokio::test]
async fn completed_channel_prompt_cannot_cancel_a_successor_legacy_turn() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let witness = directory.join("prompt");
    let cancel_witness = directory.join("cancel");
    let engine = std::sync::Arc::new(
        engine_with(&[
            ("FAKE_ACP_PROTOCOL_HOLD_AFTER_FIRST", "1"),
            (
                "FAKE_ACP_PROTOCOL_PROMPT_WITNESS",
                &witness.display().to_string(),
            ),
            (
                "FAKE_ACP_PROTOCOL_CANCEL_WITNESS",
                &cancel_witness.display().to_string(),
            ),
        ])
        .await,
    );
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    attached.sender().send(prompt("1")).await.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    std::fs::remove_file(&witness).unwrap();
    let legacy = tokio::spawn({
        let engine = engine.clone();
        async move { engine.inject("successor legacy turn".into()).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !witness.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let refused = attached
        .sender()
        .send(
            AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
            )
            .unwrap(),
        )
        .await;
    let native_cancelled = cancel_witness.exists();
    // Only the legacy controller may now cancel its turn, for fixture cleanup.
    let _ = engine.cancel_active_turn().await;
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), legacy).await;
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
    assert!(
        refused.is_err(),
        "a stale attachment-owned operation must not target the shared alias"
    );
    assert!(
        !native_cancelled,
        "refusal must happen before any native cancel effect"
    );
}

#[tokio::test]
async fn queued_cancel_rechecks_exact_prompt_owner_at_native_emission() {
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let trigger = directory.join("finish");
    let gate = directory.join("read");
    let witness = directory.join("cancelled");
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1"),
        (
            "FAKE_ACP_PROTOCOL_FINISH_TRIGGER",
            &trigger.display().to_string(),
        ),
        (
            "FAKE_ACP_PROTOCOL_FINISH_READ_GATE",
            &gate.display().to_string(),
        ),
        (
            "FAKE_ACP_PROTOCOL_CANCEL_WITNESS",
            &witness.display().to_string(),
        ),
    ])
    .await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(prompt("1")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !gate.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let huge=AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","method":"session/cancel","params":{{"sessionId":"primary","_meta":{{"padding":"{}"}}}}}}"#,"x".repeat(512*1024))).unwrap();
    let first = sender.send(huge);
    tokio::pin!(first);
    tokio::select! {result=&mut first=>panic!("first control must be partially blocked: {result:?}"),_=tokio::time::sleep(std::time::Duration::from_millis(30))=>{}}
    let cancel = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .unwrap();
    let second = sender.send(cancel);
    tokio::pin!(second);
    tokio::select! {result=&mut second=>panic!("second control must be queued: {result:?}"),_=tokio::time::sleep(std::time::Duration::from_millis(30))=>{}}
    std::fs::write(&trigger, b"finish old prompt").unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    std::fs::write(gate.with_extension("release"), b"release").unwrap();
    first.await.unwrap();
    let refused = second.await;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while std::fs::read_to_string(&witness)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let native_cancels = std::fs::read_to_string(&witness).unwrap();
    attached.close().await.unwrap();
    engine.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(
        refused.unwrap_err(),
        nexus_contracts::AcpPortError::StaleBinding
    );
    assert_eq!(
        native_cancels, "1",
        "queued stale cancel must not reach the native peer"
    );
}

#[tokio::test]
async fn ready_initialize_omits_unavailable_auth_without_changing_native_evidence() {
    let directory = CreationDirectory::new();
    let log = directory.path().join("wire");
    // Escaped known member names must be consumed, while unrelated raw tokens survive.
    let native = r#"{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"fork":{}},"mcpCapabilities":{"http":true},"a\u0075th":{"log\u006fut":{"_meta":{"native":true}},"futureAuth":{"x":1e400},"_meta":null},"promptCapabilities":{"image":true},"futureCapability":{"n":1e0}},"authM\u0065thods":[{"id":"good","name":"Good"}],"_meta":{"exact":9007199254740993,"exp":1e0,"huge":1e400,"$serde_json::private::Number":"ordinary-number-key","$serde_json::private::RawValue":"ordinary-raw-key"},"fixtureRoot":null}"#;
    let engine = engine_with(&[
        ("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT", native),
        ("FAKE_ACP_PROTOCOL_BOOTSTRAP_WITNESS", log.to_str().unwrap()),
    ])
    .await;
    let state = engine.acp_state().await.unwrap();
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    assert!(!attached.profile().send_methods.contains("authenticate"));
    assert!(!attached.profile().send_methods.contains("logout"));
    let initialize = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":1e0,"method":"initialize","params":{"protocolVersion":1}}"#,
    )
    .unwrap();
    sender.send(initialize.clone()).await.unwrap();
    let response = next(&mut attached).await;
    response
        .message()
        .validate_response_to(&initialize)
        .unwrap();
    for (method, params) in [("authenticate", r#"{"methodId":"good"}"#), ("logout", "{}")] {
        let request = AcpMessage::parse(
            1,
            &format!(r#"{{"jsonrpc":"2.0","id":2,"method":"{method}","params":{params}}}"#),
        )
        .unwrap();
        assert_eq!(
            sender.send(request).await.unwrap_err(),
            nexus_contracts::AcpPortError::UnsupportedMethod
        );
    }
    let after = engine.acp_state().await.unwrap();
    attached.close().await.unwrap();
    engine.kill().await;
    let methods: Vec<_> = std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .map(|raw| {
            AcpMessage::parse(1, raw)
                .unwrap()
                .method()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        methods,
        ["initialize", "session/new"],
        "cached read and refused auth must have zero native effects"
    );
    assert_eq!(
        state, after,
        "public projection must not mutate the native catalog"
    );
    assert_eq!(state["initialize"]["authMethods"][0]["id"], "good");
    assert!(state["initialize"]["agentCapabilities"]["auth"]["logout"].is_object());
    let result = &response.message().value()["result"];
    assert!(
        result.get("authMethods").is_none(),
        "ready must not advertise authenticate"
    );
    let capabilities = &result["agentCapabilities"];
    assert!(
        capabilities["auth"].get("logout").is_none(),
        "ready must not advertise logout"
    );
    assert_eq!(capabilities["loadSession"], false);
    assert!(capabilities.get("sessionCapabilities").is_none());
    assert!(capabilities.get("mcpCapabilities").is_none());
    assert_eq!(capabilities["promptCapabilities"]["image"], true);
    assert_eq!(
        capabilities["auth"].get("_meta"),
        Some(&serde_json::Value::Null)
    );
    assert_eq!(result.get("fixtureRoot"), Some(&serde_json::Value::Null));
    for retained in [
        r#""id":1e0"#,
        r#""futureAuth":{"x":1e400}"#,
        r#""futureCapability":{"n":1e0}"#,
        r#""exact":9007199254740993"#,
        r#""exp":1e0"#,
        r#""huge":1e400"#,
        r#""$serde_json::private::Number":"ordinary-number-key"#,
        r#""$serde_json::private::RawValue":"ordinary-raw-key"#,
    ] {
        assert!(
            response.message().raw_json().contains(retained),
            "lost raw token: {retained}"
        );
    }
}

#[test]
fn ready_initialize_omits_logout_without_removing_unknown_auth_fields() {
    let raw = r#"{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,"agentCapabilities":{"auth":{"logout":{},"future":{"raw":1e400},"_meta":null}}}}"#;
    let request =
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#;
    let projected = raw_transport::cached_initialize(
        raw,
        request,
        raw_transport::CachedInitializeProfile::Ready,
    )
    .unwrap();
    let message = AcpMessage::parse(1, &projected).unwrap();
    assert!(message.value()["result"]["agentCapabilities"]["auth"]
        .get("logout")
        .is_none());
    assert!(projected.contains(r#""future":{"raw":1e400}"#));
    assert!(projected.contains(r#""_meta":null"#));
}

#[test]
fn cached_initialize_preserves_absent_or_null_auth_containers_without_invention() {
    let request =
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#;
    for capabilities in [
        None,
        Some("{}"),
        Some(r#"{"auth":null}"#),
        Some(r#"{"auth":{"_meta":null,"future":1e400}}"#),
    ] {
        let suffix = capabilities
            .map(|caps| format!(r#", "agentCapabilities":{caps}"#))
            .unwrap_or_default();
        let raw = format!(r#"{{"jsonrpc":"2.0","id":0,"result":{{"protocolVersion":1{suffix}}}}}"#);
        let projected = raw_transport::cached_initialize(
            &raw,
            request,
            raw_transport::CachedInitializeProfile::Ready,
        )
        .unwrap();
        let message = AcpMessage::parse(1, &projected).unwrap();
        let result = &message.value()["result"];
        assert!(result.get("authMethods").is_none());
        if let Some(caps) = capabilities {
            let original = raw_transport::safe_value(caps).unwrap();
            assert_eq!(
                result["agentCapabilities"].get("auth"),
                original.get("auth")
            );
        } else {
            assert!(result.get("agentCapabilities").is_none());
        }
    }
}

#[tokio::test]
async fn raw_initialize_and_new_stable_updates_survive_old_sdk() {
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello"},"messageId":"m1"},"_meta":{"$serde_json::private::Number":"ordinary"}},{"sessionId":"fake-session-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tool1","status":"failed","rawOutput":null},"_meta":{"x":1e30}}]"#;
    let engine = engine_with(&[("FAKE_ACP_PROTOCOL_UPDATES", updates)]).await;
    let mut attached = engine.attach_acp(&target()).await.unwrap();
    let sender = attached.sender();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":1}}"#).unwrap()).await.unwrap();
    let snapshot = next(&mut attached).await;
    assert_eq!(
        snapshot.message().value()["result"]["_meta"]["raw_init_probe"],
        true
    );
    assert_eq!(
        snapshot.message().value()["result"]["agentCapabilities"]["loadSession"],
        false,
        "partial public lane must not advertise load"
    );
    assert_eq!(
        engine.acp_state().await.unwrap()["initialize"]["agentCapabilities"]["loadSession"],
        true,
        "actual native launch snapshot stays unchanged"
    );
    sender.send(prompt("3")).await.unwrap();
    let first = next(&mut attached).await;
    let second = next(&mut attached).await;
    let result = next(&mut attached).await;
    engine.kill().await;
    assert_eq!(first.message().value()["params"]["sessionId"], "primary");
    assert_eq!(
        first.message().value()["params"]["_meta"]["$serde_json::private::Number"],
        "ordinary"
    );
    assert_eq!(
        second.message().value()["params"]["update"].get("rawOutput"),
        Some(&serde_json::Value::Null)
    );
    assert!(second.message().raw_json().contains("1e30"));
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
}

#[tokio::test]
async fn primary_attachment_preserves_mixed_prompt_and_real_native_result() {
    let engine = AcpEngine::new();
    let command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
        ..Default::default()
    };
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let attached = engine.attach_acp(&target()).await;
    if attached.is_err() {
        engine.kill().await;
    }
    let mut attached = attached.expect("native attachment, not unsupported default");
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"Inspect"},{"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}],"_meta":{"probe":true}},"_meta":{"envelope":true}}"#).unwrap();
    attached.sender().send(request.clone()).await.unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(3), attached.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(response.message().id(), request.id());
    assert_eq!(
        response.message().value()["result"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        response.message().value()["result"]["_meta"]["prompt"],
        request.value()["params"]["prompt"]
    );
    assert_eq!(
        response.message().value()["result"]["_meta"]["_meta"],
        request.value()["params"]["_meta"]
    );
    attached.close().await.unwrap();
    assert!(
        engine.is_connected().await,
        "attachment close must not kill runtime"
    );
    engine.kill().await;
}

#[tokio::test]
async fn raw_peer_initialize_is_not_a_typed_reconstruction() {
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_fake_acp_agent"))
        .env("FAKE_ACP_SESSION_PROTOCOL", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(
        b"{\"jsonrpc\":\"2.0\",\"id\":\"init\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":1}}\n",
    ).await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    let response = AcpMessage::parse(1, &line).unwrap();
    child.kill().await.unwrap();
    assert_eq!(response.value()["result"]["_meta"]["raw_init_probe"], true);
}

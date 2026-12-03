//! Exercise the shipped Adapter wrapper, not AcpEngine directly.
use std::sync::Arc;
use std::time::Duration;

use nexus_agent::adapter::engine::HarnessCommand;
use nexus_agent::Adapter;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::{AcpAttachment, AcpInboundMessage, AcpPortError, AcpSessionTarget};
use nexus_harness_claude::ClaudeAdapter;

fn adapter() -> Arc<dyn Adapter> {
    Arc::new(ClaudeAdapter::with_command(HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_claude_acp_agent").into(),
        env: vec![
            ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
            ("FAKE_ACP_PROTOCOL_PERMISSION".into(), "1".into()),
            ("FAKE_ACP_PROTOCOL_SPLIT_WRITES".into(), "1".into()),
        ],
        ..Default::default()
    }))
}

fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "fixture-agent".into(),
        runtime_id: "fixture-runtime".into(),
        session_id: "fixture-runtime".into(),
        conversation_id: Some("primary".into()),
    }
}

async fn next(attachment: &mut AcpAttachment) -> AcpInboundMessage {
    tokio::time::timeout(Duration::from_secs(3), attachment.recv())
        .await
        .expect("bounded native receive")
        .expect("native frame")
        .expect("live attachment")
}

#[tokio::test]
async fn existing_adapter_attachment_reuses_native_process_for_initialize_prompt_and_permission() {
    let adapter = adapter();
    adapter.open_session().await.unwrap();
    let process = adapter
        .runtime_process_ids()
        .expect("opened native process");
    let session = adapter
        .acp_session_id()
        .await
        .expect("opened native session");
    let state = adapter.acp_state().await.unwrap();
    assert!(!state["initialize"].is_null());

    let attachment = adapter.attach_acp(&target()).await;
    // Even the causal default-Unsupported RED must reap its disposable peer.
    if attachment.is_err() {
        adapter.kill().await;
    }
    let mut attachment = attachment.expect("shipped Adapter must delegate live attachment");
    let sender = attachment.sender();
    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"cached","method":"initialize","params":{"protocolVersion":1}}"#).unwrap()).await.unwrap();
    let initialize = next(&mut attachment).await;
    assert_eq!(initialize.message().value()["id"], "cached");
    assert_eq!(
        initialize.message().value()["result"]["_meta"]["raw_init_probe"],
        true
    );

    sender.send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"inspect"}]}}"#).unwrap()).await.unwrap();
    let permission = next(&mut attachment).await;
    assert_eq!(
        permission.message().method(),
        Some("session/request_permission")
    );
    assert_eq!(
        permission.message().value()["params"]["sessionId"],
        "primary"
    );
    assert_eq!(
        permission.message().id().unwrap().to_string(),
        "9007199254740993"
    );
    let answer = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":9007199254740993,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}"#).unwrap();
    sender
        .answer(permission.request_ticket().unwrap().clone(), answer)
        .await
        .unwrap();
    let result = next(&mut attachment).await;
    assert!(result.message().raw_json().contains("\"id\":1e0"));
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
    assert_eq!(
        result.message().value()["result"]["_meta"]["permission_response"]["result"]["outcome"]
            ["optionId"],
        "allow-once"
    );

    attachment.close().await.unwrap();
    assert_eq!(
        adapter.runtime_process_ids(),
        Some(process),
        "attachment does not launch/replace/kill the native process"
    );
    assert_eq!(
        adapter.acp_session_id().await.as_deref(),
        Some(session.as_str()),
        "attachment does not create a native session"
    );
    assert_eq!(
        adapter.acp_state().await.unwrap(),
        state,
        "public initialize uses the existing snapshot"
    );
    adapter.kill().await;
    assert_eq!(
        adapter.attach_acp(&target()).await.unwrap_err(),
        AcpPortError::StaleBinding
    );
}

#[tokio::test]
async fn unopened_adapter_attachment_refuses_without_spawning() {
    let adapter = adapter();
    let outcome = adapter.attach_acp(&target()).await;
    assert!(adapter.runtime_process_ids().is_none());
    assert!(adapter.acp_state().await.unwrap()["initialize"].is_null());
    assert_eq!(outcome.unwrap_err(), AcpPortError::StaleBinding);
}

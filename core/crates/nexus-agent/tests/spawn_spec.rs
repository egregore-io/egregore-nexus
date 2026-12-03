use nexus_agent::adapter::{Adapter, HarnessCommand, SpawnSpecAdapter};
use nexus_agent::LaunchCtx;
use nexus_contracts::{AgentUpdateKind, HarnessId, TurnState};

fn id(s: &str) -> HarnessId {
    HarnessId::new(s).expect("valid test harness id")
}

#[test]
fn launch_cwd_applies_when_manifest_does_not_pin_one() {
    let adapter = SpawnSpecAdapter::new(
        id("acme-agent"),
        HarnessCommand {
            program: "acme".into(),
            args: vec!["--acp".into()],
            ..Default::default()
        },
        LaunchCtx {
            cwd: Some("/tmp/launch".into()),
            ..Default::default()
        },
    );
    assert_eq!(adapter.command().cwd.as_deref(), Some("/tmp/launch"));
}

#[test]
fn manifest_cwd_wins_over_launch_cwd() {
    let adapter = SpawnSpecAdapter::new(
        id("acme-agent"),
        HarnessCommand {
            program: "acme".into(),
            cwd: Some("/opt/pinned".into()),
            ..Default::default()
        },
        LaunchCtx {
            cwd: Some("/tmp/launch".into()),
            ..Default::default()
        },
    );
    assert_eq!(adapter.command().cwd.as_deref(), Some("/opt/pinned"));
}

#[test]
fn launch_env_is_appended_after_manifest_env() {
    let adapter = SpawnSpecAdapter::new(
        id("acme-agent"),
        HarnessCommand {
            program: "acme".into(),
            env: vec![("ACME_MODE".into(), "acp".into())],
            ..Default::default()
        },
        LaunchCtx {
            env: vec![("NEXUS_NAME".into(), "worker".into())],
            ..Default::default()
        },
    );
    assert_eq!(
        adapter.command().env,
        vec![
            ("ACME_MODE".to_string(), "acp".to_string()),
            ("NEXUS_NAME".to_string(), "worker".to_string()),
        ]
    );
}

#[tokio::test]
async fn manifest_adapter_completes_turn_when_agent_reports_protocol_version_two() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let init_witness = dir.join("initialize.json");
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"pong"}}}]"#;

    let adapter = SpawnSpecAdapter::new(
        id("agy"),
        HarnessCommand {
            program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
            env: vec![
                ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
                ("FAKE_ACP_PROTOCOL_VERSION_TWO".into(), "1".into()),
                (
                    "FAKE_ACP_PROTOCOL_INITIALIZE_WITNESS".into(),
                    init_witness.display().to_string(),
                ),
                ("FAKE_ACP_PROTOCOL_UPDATES".into(), updates.into()),
            ],
            ..Default::default()
        },
        LaunchCtx::default(),
    );

    adapter
        .open_session()
        .await
        .expect("open_session should succeed when agent reports protocolVersion 2");
    assert!(
        init_witness.exists(),
        "initialize handshake must have reached the v2 fake ACP peer"
    );
    assert_eq!(
        adapter.acp_session_id().await.as_deref(),
        Some("fake-session-1")
    );

    adapter
        .inject("post pong on the bus".into())
        .await
        .expect("inject should detect turn end on protocolVersion 2");
    assert_eq!(adapter.observe_turn().state, TurnState::VerifiedIdle);

    let text_chunks: Vec<String> = adapter
        .stream_updates()
        .await
        .expect("stream_updates should return streamed chunks")
        .into_iter()
        .filter(|event| event.kind == AgentUpdateKind::Text)
        .filter_map(|event| {
            event
                .data
                .get("text")
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        })
        .collect();
    adapter.kill().await;
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(text_chunks, vec!["pong".to_string()]);
}

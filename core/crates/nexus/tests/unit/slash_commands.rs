use super::*;
use nexus_contracts::ids::SessionId;

fn row(agent: Option<&str>, transport: Option<&str>) -> SessionRow {
    SessionRow {
        session_id: SessionId("s_test".into()),
        name: Some("target".to_string()),
        agent: agent.map(str::to_string),
        kind: "agent".to_string(),
        role: None,
        tier: "agent".to_string(),
        harness_session_id: None,
        client_key: None,
        cwd: None,
        project: "default".to_string(),
        current_work: None,
        presence: Some("online".to_string()),
        paused: false,
        paused_by: None,
        callback_url: None,
        last_heartbeat: None,
        created_at: 0,
        transport: transport.map(str::to_string),
        metadata_json: None,
        agent_id: None,
    }
}

#[test]
fn non_slash_prompt_uses_normal_prompt_path() {
    assert_eq!(
        prompt_slash_action(&row(Some("codex"), Some("codex-appserver")), "hello").unwrap(),
        None
    );
}

#[test]
fn model_switch_uses_native_control_only_on_headed_codex_and_claude() {
    for (agent, transport) in [("claude", "pty"), ("codex", "codex-appserver")] {
        let row = row(Some(agent), Some(transport));
        let action = prompt_slash_action(&row, "  /model provider/Model").unwrap();
        assert_eq!(
            action,
            Some(PromptSlashAction::QueueModelSwitch("provider/Model".into()))
        );
        for bad in ["/model", "/model a b", "/model new\n/clear"] {
            assert!(prompt_slash_action(&row, bad).is_err());
        }
    }
    for agent in ["claude", "codex"] {
        assert!(prompt_slash_action(&row(Some(agent), Some("acp")), "/model new").is_err());
    }
}

#[test]
fn claude_pty_slash_injects_verbatim() {
    assert_eq!(
        prompt_slash_action(&row(Some("claude"), Some("pty")), "/clear").unwrap(),
        Some(PromptSlashAction::PromptVerbatim)
    );
    assert_eq!(
        prompt_slash_action(&row(Some("claude"), Some("pty")), "/compact").unwrap(),
        Some(PromptSlashAction::NativeCompact(None))
    );
    assert_eq!(
        prompt_slash_action(
            &row(Some("claude"), Some("pty")),
            "/compact keep auth decisions"
        )
        .unwrap(),
        Some(PromptSlashAction::NativeCompact(Some(
            "keep auth decisions".into()
        )))
    );
}

#[test]
fn claude_acp_slash_fails_fast() {
    let err = prompt_slash_action(&row(Some("claude"), Some("acp")), "/clear").unwrap_err();
    assert!(err
        .message
        .contains("unsupported slash command /clear for claude"));
    assert!(err.message.contains("headed PTY"));

    let compact_err =
        prompt_slash_action(&row(Some("claude"), Some("acp")), "/compact").unwrap_err();
    assert!(compact_err
        .message
        .contains("unsupported slash command /compact for claude"));
    assert!(compact_err
        .message
        .contains("native compact-capable transport"));
}

#[test]
fn codex_appserver_compact_maps_to_native_action() {
    assert_eq!(
        prompt_slash_action(&row(Some("codex"), Some("codex-appserver")), "/compact").unwrap(),
        Some(PromptSlashAction::NativeCompact(None))
    );
}

#[test]
fn codex_acp_compact_maps_to_native_action() {
    assert_eq!(
        prompt_slash_action(&row(Some("codex"), Some("acp")), "/compact").unwrap(),
        Some(PromptSlashAction::NativeCompact(None))
    );
}

#[test]
fn opencode_slash_commands_are_unsupported() {
    let err = prompt_slash_action(&row(Some("opencode"), Some("opencode-plugin")), "/compact")
        .unwrap_err();
    assert!(err
        .message
        .contains("unsupported slash command /compact for opencode"));
}

#[test]
fn hermes_compact_maps_to_native_action() {
    assert_eq!(
        prompt_slash_action(&row(Some("hermes"), Some("pty")), "/compact").unwrap(),
        Some(PromptSlashAction::NativeCompact(None))
    );
    assert_eq!(
        prompt_slash_action(&row(Some("hermes"), Some("pty")), "/compress").unwrap(),
        Some(PromptSlashAction::NativeCompact(None))
    );
}

#[test]
fn hermes_non_pty_compact_fails_fast() {
    let err = prompt_slash_action(&row(Some("hermes"), Some("acp")), "/compact").unwrap_err();
    assert!(err
        .message
        .contains("unsupported slash command /compact for hermes"));
    assert!(err.message.contains("native compact-capable transport"));
}

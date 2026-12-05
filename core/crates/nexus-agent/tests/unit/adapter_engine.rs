use super::*;
use agent_client_protocol::schema::v1::{ContentChunk, TextContent, ToolCall, UsageUpdate};
use nexus_contracts::AgentUpdateKind;

include!("acp_configured_lock_order.rs");

fn text_chunk(s: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(s))))
}
fn thought_chunk(s: &str) -> SessionUpdate {
    SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(s))))
}

/// A scripted turn (thought → tool_call → text) ingested by the notification handler buffers
/// **three** ordered `StreamEvent`s with kinds Thinking, ToolCall, Text — the full stream, no
/// AgentMessageChunk-only drop.
#[test]
fn ingest_buffers_full_stream_in_order() {
    let activity = TurnActivity::new();
    activity.ingest(&thought_chunk("hmm"));
    activity.ingest(&SessionUpdate::ToolCall(ToolCall::new("tc_1", "Read")));
    activity.ingest(&text_chunk("done"));

    let drained = activity.take();
    let kinds: Vec<AgentUpdateKind> = drained.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::Thinking,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::Text
        ]
    );
    assert_eq!(drained[0].data["text"], "hmm");
    assert_eq!(drained[1].data["id"], "tc_1");
    assert_eq!(drained[2].data["text"], "done");
}

/// A non-renderable update (a trailing `usage_update`) is NOT buffered, but it still bumps
/// stream activity (quiescence book-keeping) — the engine must keep the stream alive for every
/// notification, renderable or not.
#[test]
fn ingest_non_renderable_bumps_activity_without_buffering() {
    let activity = TurnActivity::new();
    let before = activity.activity();
    activity.ingest(&SessionUpdate::UsageUpdate(UsageUpdate::new(0, 0)));
    assert!(
        activity.activity() > before,
        "every notification bumps activity"
    );
    assert_eq!(
        activity.buffered_len(),
        0,
        "a non-renderable update is not buffered"
    );
}

#[test]
fn inherited_opencode_state_env_is_scrubbed() {
    for key in [
        "OPENCODE_HOME",
        "OPENCODE_CONFIG_DIR",
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_DB",
    ] {
        assert!(
            should_scrub_inherited_env(std::ffi::OsStr::new(key)),
            "{key} must not leak into daemon-owned OpenCode launches"
        );
    }
}

#[test]
fn orphan_sweep_candidate_requires_nexus_key_orphan_parent_and_acp_command() {
    let snapshot = ProcSnapshot {
        pid: 42,
        ppid: 1,
        pgrp: 42,
        cmdline: "node /tmp/codex-acp/server.js".to_string(),
        environ: b"NEXUS_CLIENT_KEY=ck_test\0NEXUS_NAME=agent\0".to_vec(),
        parent_cmdline: None,
    };

    assert!(is_orphaned_nexus_acp_process(&snapshot));

    let mut without_key = snapshot.clone();
    without_key.environ = b"NEXUS_NAME=agent\0".to_vec();
    assert!(!is_orphaned_nexus_acp_process(&without_key));

    let mut supervised = snapshot.clone();
    supervised.ppid = 1234;
    supervised.parent_cmdline = Some("nexus daemon run".to_string());
    assert!(!is_orphaned_nexus_acp_process(&supervised));
}

#[test]
fn orphan_sweep_excludes_durable_app_server_processes() {
    let snapshot = ProcSnapshot {
        pid: 99,
        ppid: 1,
        pgrp: 99,
        cmdline: "codex app-server --listen unix:///tmp/codex.sock".to_string(),
        environ: b"NEXUS_CLIENT_KEY=ck_test\0NEXUS_NAME=agent\0".to_vec(),
        parent_cmdline: None,
    };

    assert!(
        !is_orphaned_nexus_acp_process(&snapshot),
        "durable app-server processes are adopted after restart, not swept"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn proc_stat_parser_handles_comm_with_spaces() {
    let stat = "1234 (fake acp agent) S 1 1234 1234 0 -1 4194560";
    assert_eq!(parse_proc_stat_ids(stat), Some((1, 1234)));
}

#[test]
fn turn_activity_stamps_consistent_item_ids_across_chunks_splits_and_resets_on_clear() {
    let activity = TurnActivity::new();
    let (token, mut rx) = activity.install_live_owned();

    activity.ingest(&thought_chunk("thinking "));
    activity.ingest(&thought_chunk("hard"));
    activity.ingest(&text_chunk("part1 "));
    let oversized = "x".repeat(MAX_LIVE_TEXT_DELTA_BYTES + 128);
    activity.ingest(&text_chunk(&oversized));
    activity.ingest(&SessionUpdate::ToolCall(ToolCall::new("tc_9", "run")));
    activity.ingest(&text_chunk("after tool"));

    let mut live = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        live.push(ev);
    }
    let buffered = activity.take();
    assert_eq!(
        live, buffered,
        "live and buffered ACP events must carry identical IDs"
    );

    let thought_id = buffered[0].data["itemId"].as_str().expect("thought id");
    assert_eq!(buffered[1].data["itemId"].as_str(), Some(thought_id));
    let first_msg_id = buffered[2].data["itemId"].as_str().expect("msg1 id");
    assert_ne!(first_msg_id, thought_id);
    // Oversized chunk splits into multiple Text events sharing the exact same itemId.
    let tool_idx = buffered
        .iter()
        .position(|e| e.kind == AgentUpdateKind::ToolCall)
        .expect("tool call");
    assert!(
        tool_idx >= 5,
        "oversized message must split into >= 2 chunks"
    );
    for ev in &buffered[2..tool_idx] {
        assert_eq!(ev.data["itemId"].as_str(), Some(first_msg_id));
    }
    let after_tool_id = buffered[tool_idx + 1].data["itemId"]
        .as_str()
        .expect("msg2 id");
    assert_ne!(after_tool_id, first_msg_id);

    // Clearing live (turn end / error / cancel) must reset the active block ID.
    activity.clear_live_owned(token);
    activity.ingest(&text_chunk("fresh turn"));
    let next_turn = activity.take();
    let next_turn_id = next_turn[0].data["itemId"].as_str().expect("next turn id");
    assert_ne!(next_turn_id, after_tool_id);
}

#[test]
fn is_acp_session_missing_error_rejects_unattributed_or_non_session_errors() {
    let expected = Some("sess-k1");

    // -32002 with data.uri (including a URI path containing the session id) is non-session.
    let uri_err =
        agent_client_protocol::Error::resource_not_found(Some("file:///missing.txt".into()));
    assert!(!is_acp_session_missing_error(&uri_err, expected));

    let uri_with_id_err = agent_client_protocol::Error::new(-32002, "Session not found: sess-k1")
        .data(serde_json::json!({ "uri": "file:///tmp/sess-k1/missing.txt" }));
    assert!(!is_acp_session_missing_error(&uri_with_id_err, expected));

    // Bare -32002 "Resource not found" with data: None must not poison session_live.
    let bare_resource_err = agent_client_protocol::Error::new(-32002, "Resource not found");
    assert!(!is_acp_session_missing_error(&bare_resource_err, expected));

    // -32002 with configId is a non-session resource/config error, even when sessionId is present.
    let config_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "configId": "model" }));
    assert!(!is_acp_session_missing_error(&config_err, expected));

    let session_with_config_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": "K-1", "configId": "model" }));
    assert!(!is_acp_session_missing_error(
        &session_with_config_err,
        Some("K-1")
    ));

    let session_with_uri_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": "K-1", "uri": "file:///missing.rs" }));
    assert!(!is_acp_session_missing_error(
        &session_with_uri_err,
        Some("K-1")
    ));

    // Token-boundary matching: "K-1" must not match "Session K-10 not found" or delimited compound IDs.
    let prefix_collision_err = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!({ "details": "Session K-10 not found" }));
    assert!(!is_acp_session_missing_error(
        &prefix_collision_err,
        Some("K-1")
    ));

    for compound_or_punct_text in [
        "Session not found: K-1.other",
        "Session not found: K-1:other",
        "Session not found: K-1/other",
        "Session not found: ns:K-1",
        "Session not found: dir/K-1",
        "Session K-1.other not found",
        "Session not found: K-1.",
        "Session not found: 'K-1'",
    ] {
        let compound_err = agent_client_protocol::Error::new(-32002, compound_or_punct_text);
        assert!(
            !is_acp_session_missing_error(&compound_err, Some("K-1")),
            "expected compound/punctuation id text to be rejected: {compound_or_punct_text}"
        );
    }

    // Contextual mentions of K-1 when another session is the missing operand must be rejected.
    for contextual_text in [
        "while running K-1: Session K-2 not found",
        "Session not found: K-2 (triggered from K-1)",
        "Session K-2 not found while checking K-1",
    ] {
        let contextual_err = agent_client_protocol::Error::new(-32002, contextual_text);
        assert!(
            !is_acp_session_missing_error(&contextual_err, Some("K-1")),
            "expected contextual mention to be rejected: {contextual_text}"
        );
    }

    // SessionId is opaque and case-sensitive: lowercased sess-k1 must not match Sess-K1.
    for case_mismatch_err in [
        agent_client_protocol::Error::new(-32002, "Session not found: sess-k1"),
        agent_client_protocol::Error::new(-32603, "Internal error")
            .data(serde_json::json!({ "details": "Session sess-k1 not found" })),
        agent_client_protocol::Error::new(-32603, "Internal error")
            .data(serde_json::json!({ "message": "No conversation found for sess-k1" })),
        agent_client_protocol::Error::new(-32603, "Internal error")
            .data(serde_json::json!("Session sess-k1 not found")),
    ] {
        assert!(!is_acp_session_missing_error(
            &case_mismatch_err,
            Some("Sess-K1")
        ));
    }

    // Generic -32603 "Resource not found" with None or string data must not match.
    let generic_internal_none = agent_client_protocol::Error::new(-32603, "Resource not found");
    assert!(!is_acp_session_missing_error(
        &generic_internal_none,
        expected
    ));

    let generic_internal_data = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!("resource not found"));
    assert!(!is_acp_session_missing_error(
        &generic_internal_data,
        expected
    ));

    let unattributed_session_text = agent_client_protocol::Error::new(-32603, "Session not found");
    assert!(!is_acp_session_missing_error(
        &unattributed_session_text,
        expected
    ));

    // Mismatched data.sessionId / data.session_id must be rejected even if message mentions expected.
    let wrong_session_id = agent_client_protocol::Error::new(-32002, "Session not found: sess-k1")
        .data(serde_json::json!({ "sessionId": "other-session" }));
    assert!(!is_acp_session_missing_error(&wrong_session_id, expected));

    let wrong_snake_session_id = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "session_id": "other-session" }));
    assert!(!is_acp_session_missing_error(
        &wrong_snake_session_id,
        expected
    ));

    // -32602 with non-missing text must not match even if sessionId matches.
    let invalid_params_same_session = agent_client_protocol::Error::new(-32602, "Invalid params")
        .data(serde_json::json!({ "sessionId": "sess-k1" }));
    assert!(!is_acp_session_missing_error(
        &invalid_params_same_session,
        expected
    ));

    // Missing or empty expected_session_id never matches.
    let valid_session_missing = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": "sess-k1" }));
    assert!(!is_acp_session_missing_error(&valid_session_missing, None));
    assert!(!is_acp_session_missing_error(
        &valid_session_missing,
        Some("   ")
    ));

    // Leading/trailing whitespace in expected_session_id must be preserved byte-for-byte
    // for structured checks and rejected by trimmed text parsing.
    let padded_expected = Some(" Sess-K1 ");
    let unpadded_structured = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": "Sess-K1" }));
    assert!(!is_acp_session_missing_error(
        &unpadded_structured,
        padded_expected
    ));

    let unpadded_text = agent_client_protocol::Error::new(-32002, "Session not found: Sess-K1");
    assert!(!is_acp_session_missing_error(
        &unpadded_text,
        padded_expected
    ));

    let unpadded_details = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!({ "details": "Session Sess-K1 not found" }));
    assert!(!is_acp_session_missing_error(
        &unpadded_details,
        padded_expected
    ));
}

#[test]
fn is_acp_session_missing_error_matches_exact_session_attributed_variants() {
    let expected = Some("Sess-K1");

    // claude-agent-acp: -32002 "Resource not found" with structured data.sessionId
    let claude_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": "Sess-K1" }));
    assert!(is_acp_session_missing_error(&claude_err, expected));

    let snake_case_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "session_id": "Sess-K1" }));
    assert!(is_acp_session_missing_error(&snake_case_err, expected));

    // codex-acp: -32603 "Internal error" with data.details = "Session <K> not found"
    let codex_err = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!({ "details": "Session Sess-K1 not found" }));
    assert!(is_acp_session_missing_error(&codex_err, expected));

    // opencode: -32602 "session not found: <K>" with data.sessionId
    let opencode_err = agent_client_protocol::Error::new(-32602, "session not found: Sess-K1")
        .data(serde_json::json!({ "sessionId": "Sess-K1" }));
    assert!(is_acp_session_missing_error(&opencode_err, expected));

    // agy: -32002 with "Session not found: <K>" / "trajectory not found: <K>"
    let agy_session_err = agent_client_protocol::Error::new(-32002, "Session not found: Sess-K1");
    assert!(is_acp_session_missing_error(&agy_session_err, expected));

    let agy_traj_err = agent_client_protocol::Error::new(-32002, "trajectory not found: Sess-K1");
    assert!(is_acp_session_missing_error(&agy_traj_err, expected));

    // data.{message,error} and string data with explicit session-missing text + exact-case session id
    let data_message_err = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!({ "message": "No conversation found for Sess-K1" }));
    assert!(is_acp_session_missing_error(&data_message_err, expected));

    let data_error_err = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!({ "error": "Session not found: Sess-K1" }));
    assert!(is_acp_session_missing_error(&data_error_err, expected));

    let data_string_err = agent_client_protocol::Error::new(-32603, "Internal error")
        .data(serde_json::json!("Session Sess-K1 not found"));
    assert!(is_acp_session_missing_error(&data_string_err, expected));

    // Exact mixed-case and punctuation-containing IDs match when complete operand matches verbatim.
    let codex_msg_err = agent_client_protocol::Error::new(-32002, "Session Sess-K1 not found");
    assert!(is_acp_session_missing_error(&codex_msg_err, expected));

    let no_conv_id_err =
        agent_client_protocol::Error::new(-32002, "No conversation found with session ID: Sess-K1");
    assert!(is_acp_session_missing_error(&no_conv_id_err, expected));

    for punct_err in [
        agent_client_protocol::Error::new(-32002, "Session not found: K-1.other:v2/a"),
        agent_client_protocol::Error::new(-32002, "Session K-1.other:v2/a not found"),
        agent_client_protocol::Error::new(-32002, "Resource not found")
            .data(serde_json::json!({ "sessionId": "K-1.other:v2/a" })),
    ] {
        assert!(is_acp_session_missing_error(
            &punct_err,
            Some("K-1.other:v2/a")
        ));
    }

    // -32603 with structured data.sessionId and "Resource not found" message
    let structured_resource_err = agent_client_protocol::Error::new(-32603, "Resource not found")
        .data(serde_json::json!({ "sessionId": "Sess-K1" }));
    assert!(is_acp_session_missing_error(
        &structured_resource_err,
        expected
    ));

    // Byte-exact structured match preserves leading/trailing whitespace in expected_session_id.
    let padded_structured_err = agent_client_protocol::Error::new(-32002, "Resource not found")
        .data(serde_json::json!({ "sessionId": " Sess-K1 " }));
    assert!(is_acp_session_missing_error(
        &padded_structured_err,
        Some(" Sess-K1 ")
    ));
}

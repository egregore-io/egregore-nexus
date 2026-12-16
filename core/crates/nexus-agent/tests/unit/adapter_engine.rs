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
fn t1184_acp_pending_tool_calls_block_idle_for_teardown_until_completed() {
    use agent_client_protocol::schema::v1::{
        ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
    };

    let engine = AcpEngine::new();
    let connection = {
        let mut ev = engine.evidence.lock().unwrap();
        ev.state = TurnState::VerifiedIdle;
        ev.connection.clone()
    };
    assert!(engine.is_idle_for_teardown());
    assert_eq!(engine.pending_tool_call_count(), 0);

    // Pending / in-progress tool call makes the headless ACP runtime non-idle even after VerifiedIdle.
    let mut tc = ToolCall::new("tc_bg_1", "run_tests");
    tc.status = ToolCallStatus::InProgress;
    engine
        .evidence
        .lock()
        .unwrap()
        .observe_session_update(&connection, &SessionUpdate::ToolCall(tc));
    assert_eq!(engine.pending_tool_call_count(), 1);
    assert!(
        !engine.is_idle_for_teardown(),
        "in-progress ACP tool call must keep is_idle_for_teardown() false (T-1184)"
    );

    // Completing the tool call restores idle-for-teardown.
    let mut fields = ToolCallUpdateFields::new();
    fields.status = Some(ToolCallStatus::Completed);
    let tcu = ToolCallUpdate::new("tc_bg_1", fields);
    engine
        .evidence
        .lock()
        .unwrap()
        .observe_session_update(&connection, &SessionUpdate::ToolCallUpdate(tcu));
    assert_eq!(engine.pending_tool_call_count(), 0);
    assert!(engine.is_idle_for_teardown());
}

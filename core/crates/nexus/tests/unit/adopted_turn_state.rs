use super::{AntigravityTurnCompletion, ClaudeTurnCompletion, HeadedTurnState};
use crate::daemon::activity_liveness::ActivityLivenessTracker;
use crate::daemon::subagents::RuntimeSubagentRegistry;
use nexus_contracts::TurnState;
use nexus_harness_antigravity::native::{
    forwarder::AntigravityHookObservationSink, transcript::parse_hook_record as parse_agy_hook,
};
use nexus_harness_claude::native::{
    forwarder::ClaudeHookObservationSink, transcript::parse_hook_record as parse_claude_hook,
};
use serde_json::json;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

fn append_line(path: &Path, line: &str) -> u64 {
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    file.write_all(line.as_bytes()).unwrap();
    file.write_all(b"\n").unwrap();
    file.flush().unwrap();
    fs::metadata(path).unwrap().len()
}

fn claude_hook_line(event: &str, at: u64, payload: serde_json::Value) -> String {
    json!({
        "event": event,
        "at": at,
        "payload": payload,
    })
    .to_string()
}

#[test]
fn adopted_claude_midturn_daemon_restart_replays_exact_hook_sequence_and_settles_verified_idle() {
    let temp = tempfile::tempdir().unwrap();
    let hook_path = temp.path().join("hooks.jsonl");
    let transcript_path = temp.path().join("session.jsonl");
    let sid = "bd80d32e-be8d-4645-b337-438b0a68155d";
    let tpath = transcript_path.to_string_lossy().to_string();

    // Pre-restart history matching the recorded live headed session:
    // 1. SessionStart(startup)
    // 2. Turn 1: UserPromptSubmit -> PreToolUse -> PostToolUse -> Stop
    // 3. Turn 2: UserPromptSubmit -> SubagentStop -> PreToolUse (interrupted without Stop hook)
    // 4. Turn 3: UserPromptSubmit -> PreToolUse -> PostToolUse -> Stop -> SubagentStop
    // 5. Turn 4 (in-flight across daemon restart): UserPromptSubmit -> PARTA Pre/Post -> PARTB Pre
    let pre_restart_hooks = [
        claude_hook_line(
            "SessionStart",
            1000,
            json!({"session_id": sid, "transcript_path": tpath, "hook_event_name": "SessionStart", "source": "startup", "model": "claude-haiku-5-5"}),
        ),
        claude_hook_line(
            "UserPromptSubmit",
            2000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-a", "hook_event_name": "UserPromptSubmit", "prompt": "run first command"}),
        ),
        claude_hook_line(
            "PreToolUse",
            2500,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-a", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_a"}),
        ),
        claude_hook_line(
            "PostToolUse",
            2600,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-a", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_a"}),
        ),
        claude_hook_line(
            "Stop",
            3000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-a", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "ANS_A", "background_tasks": [], "session_crons": []}),
        ),
        // Interrupted hold turn (no Stop hook written by Claude)
        claude_hook_line(
            "UserPromptSubmit",
            4000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-hold", "hook_event_name": "UserPromptSubmit", "prompt": "hold command"}),
        ),
        claude_hook_line(
            "SubagentStop",
            4500,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-hold", "agent_id": "sub_a", "agent_type": "", "hook_event_name": "SubagentStop", "background_tasks": []}),
        ),
        claude_hook_line(
            "PreToolUse",
            4600,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-hold", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_hold"}),
        ),
        // Turn after stop
        claude_hook_line(
            "UserPromptSubmit",
            6000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-after", "hook_event_name": "UserPromptSubmit", "prompt": "after stop"}),
        ),
        claude_hook_line(
            "PreToolUse",
            6500,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-after", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_after"}),
        ),
        claude_hook_line(
            "PostToolUse",
            6600,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-after", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_after"}),
        ),
        claude_hook_line(
            "Stop",
            7000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-after", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "AFTERANS", "background_tasks": [], "session_crons": []}),
        ),
        claude_hook_line(
            "SubagentStop",
            7800,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-after", "agent_id": "sub_b", "agent_type": "", "hook_event_name": "SubagentStop", "background_tasks": []}),
        ),
        // Multi-step turn in-flight when daemon restarts
        claude_hook_line(
            "UserPromptSubmit",
            10000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "UserPromptSubmit", "prompt": "four sequential commands"}),
        ),
        claude_hook_line(
            "PreToolUse",
            10900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_a"}),
        ),
        claude_hook_line(
            "PostToolUse",
            11000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_a"}),
        ),
        claude_hook_line(
            "PreToolUse",
            11900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_b"}),
        ),
        // Lands while daemon is down
        claude_hook_line(
            "PostToolUse",
            14900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_b"}),
        ),
    ];
    for line in &pre_restart_hooks {
        append_line(&hook_path, line);
    }

    // Daemon restarts and adopts the running headed pane.
    let liveness = Arc::new(ActivityLivenessTracker::new());
    let subagents = Arc::new(RuntimeSubagentRegistry::new());
    subagents.attach_activity_liveness(liveness.clone());

    let owner = ClaudeTurnCompletion::for_adoption(Some(hook_path.clone()));
    owner.attach_subagent_registry("s_adopted_claude", None, subagents.clone());
    owner.attach_hook_source(hook_path.clone());
    owner.attach_resume_identity(Some(sid.to_owned()));
    owner.seed_adopted_idle(&hook_path);

    // Mid-turn adoption must reconstruct the open pre-restart turn from hooks.jsonl, not Unknown.
    assert_eq!(
        owner.observe_turn().state,
        TurnState::NativeOpen,
        "adopted Claude mid-turn must observe NativeOpen from hooks.jsonl"
    );

    // Remaining tool calls and Stop land after daemon restart.
    let post_restart_hooks = [
        claude_hook_line(
            "PreToolUse",
            17900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_c"}),
        ),
        claude_hook_line(
            "PostToolUse",
            20900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_c"}),
        ),
        claude_hook_line(
            "PreToolUse",
            21900,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_d"}),
        ),
        claude_hook_line(
            "PostToolUse",
            22000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_part_d"}),
        ),
        claude_hook_line(
            "Stop",
            22700,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "FINAL_MARKER", "background_tasks": [], "session_crons": []}),
        ),
        claude_hook_line(
            "SubagentStop",
            23600,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-turn-restart", "agent_id": "sub_c", "agent_type": "", "hook_event_name": "SubagentStop", "background_tasks": []}),
        ),
    ];
    for line in &post_restart_hooks {
        let len = append_line(&hook_path, line);
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        let record = parse_claude_hook(&value, len);
        owner.observe_hooks(&[record], Some(len), true);
    }

    assert_eq!(
        owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "Stop after mid-turn adoption must settle observe_turn to VerifiedIdle (not stuck Unknown)"
    );
    let snap = liveness.snapshot_for_session_with_turn_state(
        "s_adopted_claude",
        24_000,
        true,
        false,
        false,
        0,
        0,
    );
    assert!(
        !snap.tool_call_active && !snap.turn_in_progress && !snap.direct_transcript_or_hook_active,
        "Stop hook must clear activity liveness so presence returns to online: {snap:?}"
    );
}

#[test]
fn adopted_claude_turn_finished_during_daemon_downtime_is_verified_idle_immediately() {
    let temp = tempfile::tempdir().unwrap();
    let hook_path = temp.path().join("hooks.jsonl");
    let sid = "session-finished-while-down";

    for line in [
        claude_hook_line(
            "SessionStart",
            1000,
            json!({"session_id": sid, "hook_event_name": "SessionStart", "source": "startup"}),
        ),
        claude_hook_line(
            "UserPromptSubmit",
            2000,
            json!({"session_id": sid, "prompt_id": "p-down", "hook_event_name": "UserPromptSubmit", "prompt": "work"}),
        ),
        claude_hook_line(
            "PreToolUse",
            2500,
            json!({"session_id": sid, "prompt_id": "p-down", "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "toolu_1"}),
        ),
        claude_hook_line(
            "PostToolUse",
            2600,
            json!({"session_id": sid, "prompt_id": "p-down", "hook_event_name": "PostToolUse", "tool_name": "Bash", "tool_use_id": "toolu_1"}),
        ),
        claude_hook_line(
            "Stop",
            3000,
            json!({"session_id": sid, "prompt_id": "p-down", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "DONE", "background_tasks": []}),
        ),
        claude_hook_line(
            "SubagentStop",
            3800,
            json!({"session_id": sid, "prompt_id": "p-down", "agent_id": "sub_1", "hook_event_name": "SubagentStop", "background_tasks": []}),
        ),
    ] {
        append_line(&hook_path, &line);
    }

    let owner = ClaudeTurnCompletion::for_adoption(Some(hook_path.clone()));
    owner.attach_hook_source(hook_path.clone());
    owner.attach_resume_identity(Some(sid.to_owned()));
    owner.seed_adopted_idle(&hook_path);

    assert_eq!(
        owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "adopted Claude whose turn ended during downtime must observe VerifiedIdle immediately"
    );
    assert!(owner.recovery_idle());
    assert_eq!(owner.snapshot(), 0);
    assert_eq!(owner.submission_snapshot(), 0);

    // Appending a fresh UserPromptSubmit before observe_hooks runs must immediately fail closed.
    append_line(
        &hook_path,
        &claude_hook_line(
            "UserPromptSubmit",
            4000,
            json!({"session_id": sid, "prompt_id": "p-next", "hook_event_name": "UserPromptSubmit", "prompt": "next"}),
        ),
    );
    assert_eq!(
        owner.observe_turn().state,
        TurnState::Unknown,
        "unread hook append must fail closed out of adopted VerifiedIdle until forwarder reads it"
    );
}

#[test]
fn adopted_agy_midturn_stop_and_downtime_completion_settle_verified_idle() {
    let temp = tempfile::tempdir().unwrap();
    let hook_path = temp.path().join("agy-hooks.jsonl");
    let cid = "conv-adopted-agy";

    // Case 1: adopted mid-turn, Stop lands after restart.
    append_line(
        &hook_path,
        &json!({
            "event": "PreInvocation",
            "at": 1000,
            "payload": {"conversationId": cid, "invocationNum": 0, "lastUserInput": "run task"}
        })
        .to_string(),
    );
    let liveness = Arc::new(ActivityLivenessTracker::new());
    let subagents = Arc::new(RuntimeSubagentRegistry::new());
    subagents.attach_activity_liveness(liveness.clone());

    let owner = AntigravityTurnCompletion::for_adoption(Some(hook_path.clone()));
    owner.attach_subagent_registry("s_adopted_agy", None, subagents);
    owner.attach_hook_source(hook_path.clone());
    owner.attach_resume_identity(Some(cid.to_owned()));
    owner.seed_adopted_idle(&hook_path);

    assert_eq!(
        owner.observe_turn().state,
        TurnState::NativeOpen,
        "adopted Antigravity mid-turn must observe NativeOpen from hooks.jsonl"
    );

    let stop_line = json!({
        "event": "Stop",
        "at": 2000,
        "payload": {"conversationId": cid, "fullyIdle": true, "lastUserInput": "run task"}
    })
    .to_string();
    let len = append_line(&hook_path, &stop_line);
    let stop_val: serde_json::Value = serde_json::from_str(&stop_line).unwrap();
    owner.observe_hooks(&[parse_agy_hook(&stop_val, len)], Some(len), true);

    assert_eq!(
        owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "Stop after mid-turn Antigravity adoption must settle VerifiedIdle"
    );

    // Case 2: adopted after Stop already landed during downtime.
    let owner_after = AntigravityTurnCompletion::for_adoption(Some(hook_path.clone()));
    owner_after.attach_hook_source(hook_path.clone());
    owner_after.attach_resume_identity(Some(cid.to_owned()));
    owner_after.seed_adopted_idle(&hook_path);

    assert_eq!(
        owner_after.observe_turn().state,
        TurnState::VerifiedIdle,
        "adopted Antigravity whose Stop landed during downtime must observe VerifiedIdle immediately"
    );

    // Case 3: foreground Stop with fullyIdle=false observes VerifiedIdle while deferring bus.
    let fg_path = temp.path().join("agy-fg-hooks.jsonl");
    append_line(
        &fg_path,
        &json!({
            "event": "PreInvocation",
            "at": 1000,
            "payload": {"conversationId": cid, "invocationNum": 0, "lastUserInput": "bg task"}
        })
        .to_string(),
    );
    append_line(
        &fg_path,
        &json!({
            "event": "Stop",
            "at": 2000,
            "payload": {"conversationId": cid, "fullyIdle": false, "lastUserInput": "bg task"}
        })
        .to_string(),
    );
    let owner_fg = AntigravityTurnCompletion::for_adoption(Some(fg_path.clone()));
    owner_fg.attach_hook_source(fg_path.clone());
    owner_fg.attach_resume_identity(Some(cid.to_owned()));
    owner_fg.seed_adopted_idle(&fg_path);
    assert_eq!(owner_fg.observe_turn().state, TurnState::VerifiedIdle);
    assert!(!owner_fg.recovery_idle());
}

#[test]
fn adopted_claude_interrupted_in_transcript_without_stop_hook_is_verified_idle() {
    let temp = tempfile::tempdir().unwrap();
    let hook_path = temp.path().join("hooks.jsonl");
    let transcript_path = temp.path().join("session.jsonl");
    let sid = "session-interrupted-transcript";
    let tpath = transcript_path.to_string_lossy().to_string();

    append_line(
        &hook_path,
        &claude_hook_line(
            "UserPromptSubmit",
            1000,
            json!({"session_id": sid, "transcript_path": tpath, "prompt_id": "p-int", "hook_event_name": "UserPromptSubmit", "prompt": "long sleep"}),
        ),
    );
    append_line(
        &transcript_path,
        &json!({
            "parentUuid": null,
            "isSidechain": false,
            "promptId": "p-int",
            "type": "user",
            "message": {"role": "user", "content": "long sleep"},
            "uuid": "u-int-1",
            "timestamp": "2026-12-26T03:40:10.000Z",
            "sessionId": sid
        })
        .to_string(),
    );
    append_line(
        &transcript_path,
        &json!({
            "parentUuid": "u-int-1",
            "isSidechain": false,
            "type": "assistant",
            "message": {
                "id": "msg_int_1",
                "role": "assistant",
                "content": [{"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {}}],
                "stop_reason": "tool_use"
            },
            "uuid": "a-int-1",
            "timestamp": "2026-12-26T03:40:11.000Z",
            "sessionId": sid
        })
        .to_string(),
    );
    append_line(
        &transcript_path,
        &json!({
            "parentUuid": "a-int-1",
            "isSidechain": false,
            "promptId": "p-int",
            "type": "user",
            "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]},
            "rowSource": "harness",
            "uuid": "u-int-2",
            "timestamp": "2026-12-26T03:40:13.000Z",
            "interruptedMessageId": "msg_int_1",
            "sessionId": sid
        })
        .to_string(),
    );

    let owner = ClaudeTurnCompletion::for_adoption(Some(hook_path.clone()));
    owner.attach_hook_source(hook_path.clone());
    owner.attach_resume_identity(Some(sid.to_owned()));
    owner.seed_adopted_idle(&hook_path);

    assert_eq!(
        owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "interrupted turn confirmed in transcript must adopt as VerifiedIdle even without a Stop hook"
    );
}

#[tokio::test]
async fn adopted_opencode_seeds_turn_state_from_native_db_and_status_clears_liveness() {
    use crate::daemon::opencode_plugin_bridge::{
        OpenCodePluginBridge, OpenCodePluginBridgeOptions,
    };
    use nexus_contracts::ids::SessionId;
    use nexus_pty::HarnessInput;

    struct NoopEvents;
    #[async_trait::async_trait]
    impl nexus_contracts::ports::EventSink for NoopEvents {
        async fn emit(&self, _event: nexus_contracts::events::WsEvent) {}
    }

    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("opencode.db");
    let db = nexus_store::Store::open(&db_path.to_string_lossy())
        .await
        .unwrap();
    db.conn
        .execute(
            "CREATE TABLE event (aggregate_id TEXT NOT NULL, seq INTEGER NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
    // Completed turn in opencode.db
    db.conn
        .execute(
            "INSERT INTO event (aggregate_id, seq, type, data) VALUES (?1, 1, 'message.updated.1', ?2)",
            libsql::params![
                "oc_sess_idle",
                json!({"sessionID": "oc_sess_idle", "info": {"id": "m1", "role": "user"}}).to_string()
            ],
        )
        .await
        .unwrap();
    db.conn
        .execute(
            "INSERT INTO event (aggregate_id, seq, type, data) VALUES (?1, 2, 'message.part.updated.1', ?2)",
            libsql::params![
                "oc_sess_idle",
                json!({"sessionID": "oc_sess_idle", "part": {"type": "step-finish", "reason": "stop"}}).to_string()
            ],
        )
        .await
        .unwrap();
    // Open turn (mid tool-calls) in opencode.db
    db.conn
        .execute(
            "INSERT INTO event (aggregate_id, seq, type, data) VALUES (?1, 1, 'message.updated.1', ?2)",
            libsql::params![
                "oc_sess_busy",
                json!({"sessionID": "oc_sess_busy", "info": {"id": "m2", "role": "user"}}).to_string()
            ],
        )
        .await
        .unwrap();
    db.conn
        .execute(
            "INSERT INTO event (aggregate_id, seq, type, data) VALUES (?1, 2, 'message.part.updated.1', ?2)",
            libsql::params![
                "oc_sess_busy",
                json!({"sessionID": "oc_sess_busy", "part": {"type": "step-finish", "reason": "tool-calls"}}).to_string()
            ],
        )
        .await
        .unwrap();

    let events: Arc<dyn nexus_contracts::ports::EventSink> = Arc::new(NoopEvents);
    let bridge_idle = OpenCodePluginBridge::start(
        SessionId("s_oc_idle".into()),
        events.clone(),
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(bridge_idle.input().observe_turn().state, TurnState::Unknown);
    assert_eq!(
        bridge_idle
            .seed_adopted_turn_state_from_db(&db_path, "oc_sess_idle")
            .await,
        Some(false)
    );
    assert_eq!(
        bridge_idle.input().observe_turn().state,
        TurnState::VerifiedIdle
    );

    let bridge_busy = OpenCodePluginBridge::start(
        SessionId("s_oc_busy".into()),
        events,
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap();
    let liveness = Arc::new(ActivityLivenessTracker::new());
    let subagents = Arc::new(RuntimeSubagentRegistry::new());
    subagents.attach_activity_liveness(liveness.clone());
    bridge_busy.attach_subagent_registry(None, subagents);
    liveness.record_acp_turn_activity("s_oc_busy", 10_000);

    assert_eq!(
        bridge_busy
            .seed_adopted_turn_state_from_db(&db_path, "oc_sess_busy")
            .await,
        Some(true)
    );
    assert_eq!(
        bridge_busy.input().observe_turn().state,
        TurnState::NativeOpen
    );

    // Live /status { busy: false } settles both observe_turn and activity liveness.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let addr = bridge_busy
            .endpoint()
            .base_url()
            .strip_prefix("http://")
            .unwrap();
        let body = r#"{"busy":false}"#;
        let req = format!(
            "POST /status HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            bridge_busy.endpoint().token(),
            body.len()
        );
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        assert!(
            resp.starts_with("HTTP/1.1 204"),
            "expected 204 from /status, got: {resp}"
        );
    }
    assert_eq!(
        bridge_busy.input().observe_turn().state,
        TurnState::VerifiedIdle
    );
    let snap = liveness.snapshot_for_session_with_turn_state(
        "s_oc_busy",
        11_000,
        true,
        false,
        false,
        0,
        0,
    );
    assert!(
        !snap.turn_in_progress && !snap.direct_transcript_or_hook_active,
        "OpenCode /status busy=false must clear activity liveness: {snap:?}"
    );
}

#[tokio::test]
async fn empty_text_alias_after_turn_end_does_not_re_busy_session() {
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_contracts::events::{AgentUpdateKind, WsEvent};
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::ports::EventSink;

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let liveness = Arc::new(ActivityLivenessTracker::new());
    let sink = WsSink::new(16, Some(store));
    sink.attach_activity_liveness(liveness.clone());
    let sid = SessionId("s_alias_check".into());

    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({"text": "FINAL_ANSWER", "itemId": "hook-1"}),
    })
    .await;
    assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(true));

    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({"reason": "end_turn"}),
    })
    .await;
    assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(false));

    // Late transcript alias carrying empty text must not re-open turn_in_progress or foreground busy.
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({"text": "", "itemId": "hook-1", "aliases": ["msg_transcript_1"]}),
    })
    .await;
    assert_eq!(sink.is_foreground_turn_active(&sid.0), Some(false));
    let snap = liveness.snapshot_for_session_with_turn_state(
        &sid.0,
        nexus_common::now() + 100,
        true,
        false,
        false,
        0,
        0,
    );
    assert!(
        !snap.turn_in_progress && !snap.direct_transcript_or_hook_active,
        "empty text alias after TurnEnd must not re-mark activity liveness busy: {snap:?}"
    );
}

#[test]
fn forced_restart_resume_ignores_killed_open_turn_and_settles_on_session_start() {
    let temp = tempfile::tempdir().unwrap();

    // 1. Headed Antigravity killed mid-turn leaves an unclosed PreInvocation in hooks.jsonl.
    // A freshly spawned --resume incarnation (adopting=false) must NOT inherit the dead turn
    // as NativeOpen, and its fresh SessionStart must settle cleanly to VerifiedIdle.
    let agy_hooks = temp.path().join("agy-forced-restart-hooks.jsonl");
    let cid = "conv-forced-restart-agy";
    append_line(
        &agy_hooks,
        &json!({
            "event": "PreInvocation",
            "at": 1000,
            "payload": {
                "conversationId": cid,
                "rootConversationId": cid,
                "invocationNum": 0,
                "lastUserInput": "interrupted task"
            }
        })
        .to_string(),
    );

    let agy_owner = AntigravityTurnCompletion::for_resume(Some(cid.to_owned()), Some(agy_hooks.clone()));
    agy_owner.attach_hook_source(agy_hooks.clone());
    agy_owner.attach_resume_identity(Some(cid.to_owned()));
    agy_owner.seed_adopted_idle(&agy_hooks);

    assert_ne!(
        agy_owner.observe_turn().state,
        TurnState::NativeOpen,
        "freshly resumed Antigravity must not reload a killed incarnation's unclosed PreInvocation"
    );

    let agy_start = json!({
        "event": "SessionStart",
        "at": 2000,
        "payload": {
            "conversationId": cid,
            "rootConversationId": cid
        }
    })
    .to_string();
    let agy_len = append_line(&agy_hooks, &agy_start);
    let agy_val: serde_json::Value = serde_json::from_str(&agy_start).unwrap();
    agy_owner.observe_hooks(&[parse_agy_hook(&agy_val, agy_len)], Some(agy_len), true);
    assert_eq!(
        agy_owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "fresh SessionStart after forced restart must settle Antigravity to VerifiedIdle"
    );

    // 2. Headed Claude killed mid-turn leaves an unclosed UserPromptSubmit in hooks.jsonl.
    // A freshly spawned --resume incarnation (adopting=false) must NOT inherit the dead turn
    // as NativeOpen, and its fresh SessionStart must settle cleanly.
    let claude_hooks = temp.path().join("claude-forced-restart-hooks.jsonl");
    let sid = "session-forced-restart-claude";
    append_line(
        &claude_hooks,
        &claude_hook_line(
            "UserPromptSubmit",
            1000,
            json!({
                "session_id": sid,
                "prompt_id": "p-killed",
                "hook_event_name": "UserPromptSubmit",
                "prompt": "interrupted task"
            }),
        ),
    );

    let claude_owner = ClaudeTurnCompletion::for_resume(Some(sid.to_owned()), Some(claude_hooks.clone()));
    claude_owner.attach_hook_source(claude_hooks.clone());
    claude_owner.attach_resume_identity(Some(sid.to_owned()));
    claude_owner.seed_adopted_idle(&claude_hooks);

    assert_ne!(
        claude_owner.observe_turn().state,
        TurnState::NativeOpen,
        "freshly resumed Claude must not reload a killed incarnation's unclosed UserPromptSubmit"
    );

    let claude_start = claude_hook_line(
        "SessionStart",
        2000,
        json!({
            "session_id": sid,
            "hook_event_name": "SessionStart",
            "source": "resume"
        }),
    );
    let claude_len = append_line(&claude_hooks, &claude_start);
    let claude_val: serde_json::Value = serde_json::from_str(&claude_start).unwrap();
    claude_owner.observe_hooks(&[parse_claude_hook(&claude_val, claude_len)], Some(claude_len), true);
    assert_eq!(
        claude_owner.observe_turn().state,
        TurnState::Unknown,
        "fresh SessionStart after an unclosed killed turn must stay non-busy Unknown rather than reloading NativeOpen"
    );

    let claude_submit = claude_hook_line(
        "UserPromptSubmit",
        3000,
        json!({
            "session_id": sid,
            "prompt_id": "p-after-restart",
            "hook_event_name": "UserPromptSubmit",
            "prompt": "post-restart turn"
        }),
    );
    let submit_len = append_line(&claude_hooks, &claude_submit);
    let submit_val: serde_json::Value = serde_json::from_str(&claude_submit).unwrap();
    claude_owner.observe_hooks(
        &[parse_claude_hook(&submit_val, submit_len)],
        Some(submit_len),
        true,
    );
    assert_eq!(
        claude_owner.observe_turn().state,
        TurnState::NativeOpen,
        "post-restart UserPromptSubmit must open a fresh Claude turn"
    );

    let claude_stop = claude_hook_line(
        "Stop",
        4000,
        json!({
            "session_id": sid,
            "prompt_id": "p-after-restart",
            "hook_event_name": "Stop"
        }),
    );
    let stop_len = append_line(&claude_hooks, &claude_stop);
    let stop_val: serde_json::Value = serde_json::from_str(&claude_stop).unwrap();
    claude_owner.observe_hooks(
        &[parse_claude_hook(&stop_val, stop_len)],
        Some(stop_len),
        true,
    );
    assert_eq!(
        claude_owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "post-restart Stop must settle Claude cleanly to VerifiedIdle"
    );
}

#[tokio::test]
async fn post_teardown_drain_preserves_unread_reply_exactly_once_and_keeps_restart_idle() {
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_contracts::enums::Presence;
    use nexus_contracts::events::{AgentUpdateKind, WsEvent};
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::ports::EventSink;
    use nexus_harness_antigravity::native::{
        bridge::AntigravityNativeBridgePaths,
        forwarder::{
            drain_after_teardown_in_brain_root as drain_agy_in_brain_root,
            forward_once_with_observations_in_brain_root as forward_agy_in_brain_root,
        },
    };
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_harness_claude::native::{
        bridge::ClaudeNativeBridgePaths,
        forwarder::{
            drain_after_teardown as drain_claude_after_teardown,
            forward_once_with_observations as forward_claude_once,
        },
    };
    use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
    use std::sync::Mutex;

    struct RecordingWsSink {
        inner: Arc<WsSink>,
        texts: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl EventSink for RecordingWsSink {
        async fn emit(&self, event: WsEvent) {
            if let WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                ref data,
                ..
            } = event
            {
                if let Some(t) = data.get("text").and_then(|v| v.as_str()) {
                    if !t.is_empty() {
                        self.texts.lock().unwrap().push(t.to_string());
                    }
                }
            }
            self.inner.emit(event).await;
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // --- 1. Antigravity: unread completed reply + Stop written after last poll before --now ---
    {
        let sid = SessionId("s_agy_drain_completed".into());
        let cid = "11111111-2222-3333-4444-555555555555";
        let state_dir = temp.path().join("agy-completed-state");
        let brain_root = temp.path().join("agy-completed-brain");
        let paths = AntigravityNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = brain_root
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl");
        fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
        append_line(
            &transcript_path,
            &json!({"type": "session_start", "conversation_id": cid}).to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "SessionStart",
                "at": 1000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );

        AntigravityRuntimeStateRepo::new(&store)
            .upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: Some(cid.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                add_dirs: vec![],
                execution_mode: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let sink: Arc<dyn EventSink> = Arc::new(RecordingWsSink {
            inner: ws.clone(),
            texts: texts.clone(),
        });

        // Initial poll consumes SessionStart.
        forward_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();

        // Right before --now (after last poll), the agent finishes a turn with reply + Stop.
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "PreInvocation",
                "at": 2000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "invocationNum": 0,
                    "lastUserInput": "finish now",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "USER_INPUT",
                "step_index": 1,
                "content": "<USER_REQUEST>\nfinish now\n</USER_REQUEST>",
                "created_at": "2026-12-30T00:00:02Z"
            })
            .to_string(),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "PLANNER_RESPONSE",
                "step_index": 2,
                "model": "standin-default",
                "content": "AGY_FINAL_REPLY_EXACTLY_ONCE",
                "created_at": "2026-12-30T00:00:03Z"
            })
            .to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "Stop",
                "at": 3000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "fullyIdle": true,
                    "lastUserInput": "finish now",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );

        // Post-teardown drain -> Offline -> Online -> fresh post-restart forwarder poll.
        let report = drain_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            &state_dir,
            sink.clone(),
            Some(&brain_root),
        )
        .await
        .expect("completed Antigravity drain must reach verified EOF");
        assert!(report.verified_eof);
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Online,
            paused: false,
        })
        .await;
        forward_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("AGY_FINAL_REPLY_EXACTLY_ONCE"))
            .count();
        assert_eq!(
            hits, 1,
            "completed Antigravity reply written before --now must be recorded exactly once"
        );
        assert_eq!(
            ws.is_foreground_turn_active(&sid.0),
            Some(false),
            "restarted Antigravity session must stay idle after drain"
        );
    }

    // --- 2. Antigravity: killed mid-turn partial reply (NO Stop) does not leave session busy ---
    {
        let sid = SessionId("s_agy_drain_killed".into());
        let cid = "66666666-7777-8888-9999-aaaaaaaaaaaa";
        let state_dir = temp.path().join("agy-killed-state");
        let brain_root = temp.path().join("agy-killed-brain");
        let paths = AntigravityNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = brain_root
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl");
        fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
        append_line(
            &transcript_path,
            &json!({"type": "session_start", "conversation_id": cid}).to_string(),
        );
        AntigravityRuntimeStateRepo::new(&store)
            .upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: Some(cid.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                add_dirs: vec![],
                execution_mode: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let sink: Arc<dyn EventSink> = Arc::new(RecordingWsSink {
            inner: ws.clone(),
            texts: texts.clone(),
        });

        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "PreInvocation",
                "at": 2000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "invocationNum": 0,
                    "lastUserInput": "long turn",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "PLANNER_RESPONSE",
                "step_index": 2,
                "model": "standin-default",
                "content": "AGY_PARTIAL_BEFORE_KILL",
                "created_at": "2026-12-30T00:00:03Z"
            })
            .to_string(),
        );

        let report = drain_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            &state_dir,
            sink.clone(),
            Some(&brain_root),
        )
        .await
        .expect("killed Antigravity drain must reach verified EOF");
        assert!(report.verified_eof);
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Online,
            paused: false,
        })
        .await;
        forward_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("AGY_PARTIAL_BEFORE_KILL"))
            .count();
        assert_eq!(hits, 1, "partial reply before kill must be recorded once");
        assert_eq!(
            ws.is_foreground_turn_active(&sid.0),
            Some(false),
            "killed mid-turn partial reply must not re-mark restarted session busy"
        );
    }

    // --- 3. Claude: unread completed reply + Stop written after last poll before --now ---
    {
        let sid = SessionId("s_claude_drain_completed".into());
        let native_id = "claude-drain-completed-uuid";
        let state_dir = temp.path().join("claude-completed-state");
        let paths = ClaudeNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = temp.path().join(format!("{native_id}.jsonl"));
        append_line(
            &transcript_path,
            &json!({"type": "system", "sessionId": native_id}).to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &claude_hook_line(
                "SessionStart",
                1000,
                json!({"session_id": native_id, "transcript_path": transcript_path, "hook_event_name": "SessionStart", "source": "startup"}),
            ),
        );

        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some(native_id.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let sink: Arc<dyn EventSink> = Arc::new(RecordingWsSink {
            inner: ws.clone(),
            texts: texts.clone(),
        });

        forward_claude_once(store.clone(), sid.clone(), paths.clone(), sink.clone(), None, None)
            .await
            .unwrap();

        append_line(
            &paths.hook_log_path,
            &claude_hook_line(
                "UserPromptSubmit",
                2000,
                json!({"session_id": native_id, "transcript_path": transcript_path, "prompt_id": "p-final", "hook_event_name": "UserPromptSubmit", "prompt": "finish"}),
            ),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": native_id,
                "uuid": "msg-claude-final-1",
                "message": {
                    "type": "message",
                    "role": "assistant",
                    "id": "msg-claude-final-1",
                    "model": "claude-fixture",
                    "content": [{"type": "text", "text": "CLAUDE_FINAL_REPLY_EXACTLY_ONCE"}],
                    "stop_reason": "end_turn"
                }
            })
            .to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &claude_hook_line(
                "Stop",
                3000,
                json!({"session_id": native_id, "transcript_path": transcript_path, "prompt_id": "p-final", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "CLAUDE_FINAL_REPLY_EXACTLY_ONCE"}),
            ),
        );

        let report =
            drain_claude_after_teardown(store.clone(), sid.clone(), &state_dir, sink.clone())
                .await
                .expect("completed Claude drain must reach verified EOF");
        assert!(report.verified_eof);
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Online,
            paused: false,
        })
        .await;
        forward_claude_once(store.clone(), sid.clone(), paths.clone(), sink.clone(), None, None)
            .await
            .unwrap();

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("CLAUDE_FINAL_REPLY_EXACTLY_ONCE"))
            .count();
        assert_eq!(
            hits, 1,
            "completed Claude reply written before --now must be recorded exactly once"
        );
        assert_eq!(
            ws.is_foreground_turn_active(&sid.0),
            Some(false),
            "restarted Claude session must stay idle after drain"
        );
    }
}

#[tokio::test]
async fn graceful_teardown_awaits_blocked_forwarder_pass_boundary_before_drain() {
    use crate::daemon::antigravity_native_forwarder::spawn_native_forwarder_with_shutdown_in_brain_root;
    use crate::daemon::app::AppState;
    use crate::daemon::claude_native_forwarder::spawn_native_forwarder_with_shutdown as spawn_claude_with_shutdown;
    use crate::daemon::services::loop_wiring::LoopWiring;
    use crate::daemon::services::presence::{PresenceWriter, TransportRegistry};
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_common::Config;
    use nexus_contracts::enums::Presence;
    use nexus_contracts::events::{AgentUpdateKind, WsEvent};
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::ports::EventSink;
    use nexus_harness_antigravity::native::{
        bridge::AntigravityNativeBridgePaths,
        forwarder::{
            drain_after_teardown_in_brain_root as drain_agy_in_brain_root,
            forward_once_with_observations_in_brain_root as forward_agy_in_brain_root,
        },
    };
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_harness_claude::native::{
        bridge::ClaudeNativeBridgePaths,
        forwarder::{
            drain_after_teardown as drain_claude_after_teardown,
            forward_once_with_observations as forward_claude_once,
        },
    };
    use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::Notify;

    struct BlockedAfterFirstTextSink {
        inner: Arc<WsSink>,
        texts: Arc<Mutex<Vec<String>>>,
        blocked_once: AtomicBool,
        first_text_delivered: Arc<Notify>,
        release_gate: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl EventSink for BlockedAfterFirstTextSink {
        async fn emit(&self, event: WsEvent) {
            let mut should_block = false;
            if let WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                ref data,
                ..
            } = event
            {
                if let Some(t) = data.get("text").and_then(|v| v.as_str()) {
                    if !t.is_empty() {
                        self.texts.lock().unwrap().push(t.to_string());
                        if !self.blocked_once.swap(true, Ordering::SeqCst) {
                            should_block = true;
                        }
                    }
                }
            }
            self.inner.emit(event).await;
            if should_block {
                // Deliver Text first, then suspend the live forwarder pass before its cursor
                // checkpoint persists. Graceful teardown must wait for this pass to finish.
                self.first_text_delivered.notify_one();
                self.release_gate.notified().await;
            }
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let app = AppState::wire_pty(store.clone(), &Config::default());

    let make_wiring = |sink: Arc<dyn EventSink>| {
        Arc::new(LoopWiring {
            store: store.clone(),
            bell: nexus_dispatch::Bell::new(),
            registry: nexus_dispatch::AgentRegistry::new(),
            events: sink.clone(),
            turn_exec: app.agent.clone(),
            gateway_stream: None,
            drain_limit: 8,
            preview_chars: 120,
            spawned: Arc::new(Mutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            native_forwarders: Arc::new(Mutex::new(HashMap::new())),
            raw_stream_writers: Arc::new(Mutex::new(HashSet::new())),
            presence: PresenceWriter::new(store.clone(), sink, TransportRegistry::new()),
            heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
            heartbeat_keeper: Default::default(),
        })
    };

    // --- 1. Antigravity: block after first Text, start graceful teardown before checkpoint ---
    {
        let sid = SessionId("s_agy_blocked_teardown".into());
        let cid = "77777777-8888-9999-aaaa-bbbbbbbbbbbb";
        let state_dir = temp.path().join("agy-blocked-state");
        let brain_root = temp.path().join("agy-blocked-brain");
        let paths = AntigravityNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = brain_root
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl");
        fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
        append_line(
            &transcript_path,
            &json!({"type": "session_start", "conversation_id": cid}).to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "PreInvocation",
                "at": 2000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "invocationNum": 0,
                    "lastUserInput": "blocked pass test",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "PLANNER_RESPONSE",
                "step_index": 2,
                "model": "standin-default",
                "content": "BLOCKED_AGY_REPLY_ONCE",
                "created_at": "2026-12-30T00:00:03Z"
            })
            .to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "Stop",
                "at": 3000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "fullyIdle": true,
                    "lastUserInput": "blocked pass test",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );

        AntigravityRuntimeStateRepo::new(&store)
            .upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: Some(cid.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                add_dirs: vec![],
                execution_mode: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let delivered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let sink: Arc<dyn EventSink> = Arc::new(BlockedAfterFirstTextSink {
            inner: ws.clone(),
            texts: texts.clone(),
            blocked_once: AtomicBool::new(false),
            first_text_delivered: delivered.clone(),
            release_gate: release.clone(),
        });
        let wiring = make_wiring(sink.clone());
        let shutdown = wiring
            .claim_native_forwarder_with_shutdown("agy", &sid)
            .await
            .expect("claim agy forwarder slot");
        let handle = spawn_native_forwarder_with_shutdown_in_brain_root(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            wiring.bell.clone(),
            20,
            None,
            None,
            None,
            Some(brain_root.clone()),
            shutdown,
        );
        wiring.track_native_forwarder("agy", &sid, handle);

        tokio::time::timeout(Duration::from_secs(5), delivered.notified())
            .await
            .expect("live Antigravity forwarder must deliver first Text and block before checkpoint");

        let wiring_for_teardown = wiring.clone();
        let sid_for_teardown = sid.clone();
        let teardown_task = tokio::spawn(async move {
            wiring_for_teardown
                .teardown_session_transports_graceful(&sid_for_teardown, Duration::from_secs(5))
                .await
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !teardown_task.is_finished(),
            "graceful teardown must wait for the blocked Antigravity pass instead of aborting mid-pass"
        );

        release.notify_waiters();
        let clean = tokio::time::timeout(Duration::from_secs(5), teardown_task)
            .await
            .expect("teardown must finish once blocked sink releases")
            .unwrap();
        assert!(
            clean.is_ok(),
            "Antigravity forwarder must exit cleanly at pass boundary: {clean:?}"
        );

        let report = drain_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            &state_dir,
            sink.clone(),
            Some(&brain_root),
        )
        .await
        .expect("drain after graceful teardown must reach verified EOF");
        assert!(report.verified_eof);

        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Online,
            paused: false,
        })
        .await;
        forward_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
            Some(&brain_root),
        )
        .await
        .unwrap();

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("BLOCKED_AGY_REPLY_ONCE"))
            .count();
        assert_eq!(
            hits, 1,
            "blocked mid-pass Antigravity reply must not replay after graceful teardown + drain"
        );
        assert_eq!(ws.is_foreground_turn_active(&sid.0), Some(false));
    }

    // --- 2. Claude: block after first Text, start graceful teardown before checkpoint ---
    {
        let sid = SessionId("s_claude_blocked_teardown".into());
        let native_id = "claude-blocked-teardown-uuid";
        let state_dir = temp.path().join("claude-blocked-state");
        let paths = ClaudeNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = temp.path().join(format!("{native_id}.jsonl"));
        append_line(
            &transcript_path,
            &json!({"type": "system", "sessionId": native_id}).to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &claude_hook_line(
                "UserPromptSubmit",
                2000,
                json!({"session_id": native_id, "transcript_path": transcript_path, "prompt_id": "p-blk", "hook_event_name": "UserPromptSubmit", "prompt": "blocked pass"}),
            ),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": native_id,
                "uuid": "msg-claude-blocked-1",
                "message": {
                    "type": "message",
                    "role": "assistant",
                    "id": "msg-claude-blocked-1",
                    "model": "claude-fixture",
                    "content": [{"type": "text", "text": "BLOCKED_CLAUDE_REPLY_ONCE"}],
                    "stop_reason": "end_turn"
                }
            })
            .to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &claude_hook_line(
                "Stop",
                3000,
                json!({"session_id": native_id, "transcript_path": transcript_path, "prompt_id": "p-blk", "hook_event_name": "Stop", "stop_hook_active": false, "last_assistant_message": "BLOCKED_CLAUDE_REPLY_ONCE"}),
            ),
        );

        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some(native_id.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let delivered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let sink: Arc<dyn EventSink> = Arc::new(BlockedAfterFirstTextSink {
            inner: ws.clone(),
            texts: texts.clone(),
            blocked_once: AtomicBool::new(false),
            first_text_delivered: delivered.clone(),
            release_gate: release.clone(),
        });
        let wiring = make_wiring(sink.clone());
        let shutdown = wiring
            .claim_native_forwarder_with_shutdown("claude", &sid)
            .await
            .expect("claim claude forwarder slot");
        let handle = spawn_claude_with_shutdown(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            wiring.bell.clone(),
            20,
            None,
            None,
            shutdown,
        );
        wiring.track_native_forwarder("claude", &sid, handle);

        tokio::time::timeout(Duration::from_secs(5), delivered.notified())
            .await
            .expect("live Claude forwarder must deliver first Text and block before checkpoint");

        let wiring_for_teardown = wiring.clone();
        let sid_for_teardown = sid.clone();
        let teardown_task = tokio::spawn(async move {
            wiring_for_teardown
                .teardown_session_transports_graceful(&sid_for_teardown, Duration::from_secs(5))
                .await
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !teardown_task.is_finished(),
            "graceful teardown must wait for the blocked Claude pass instead of aborting mid-pass"
        );

        release.notify_waiters();
        let clean = tokio::time::timeout(Duration::from_secs(5), teardown_task)
            .await
            .expect("teardown must finish once blocked sink releases")
            .unwrap();
        assert!(
            clean.is_ok(),
            "Claude forwarder must exit cleanly at pass boundary: {clean:?}"
        );

        let report =
            drain_claude_after_teardown(store.clone(), sid.clone(), &state_dir, sink.clone())
                .await
                .expect("drain after graceful teardown must reach verified EOF");
        assert!(report.verified_eof);

        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Offline,
            paused: false,
        })
        .await;
        sink.emit(WsEvent::AgentStatus {
            session_id: sid.clone(),
            presence: Presence::Online,
            paused: false,
        })
        .await;
        forward_claude_once(
            store.clone(),
            sid.clone(),
            paths.clone(),
            sink.clone(),
            None,
            None,
        )
        .await
        .unwrap();

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("BLOCKED_CLAUDE_REPLY_ONCE"))
            .count();
        assert_eq!(
            hits, 1,
            "blocked mid-pass Claude reply must not replay after graceful teardown + drain"
        );
        assert_eq!(ws.is_foreground_turn_active(&sid.0), Some(false));
    }
}

#[tokio::test]
async fn graceful_teardown_fails_closed_on_timeout_and_join_error() {
    use crate::daemon::antigravity_native_forwarder::spawn_native_forwarder_with_shutdown_in_brain_root;
    use crate::daemon::app::AppState;
    use crate::daemon::services::loop_wiring::LoopWiring;
    use crate::daemon::services::presence::{PresenceWriter, TransportRegistry};
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_common::Config;
    use nexus_contracts::events::{AgentUpdateKind, WsEvent};
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::ports::EventSink;
    use nexus_harness_antigravity::native::{
        bridge::AntigravityNativeBridgePaths,
        forwarder::drain_after_teardown_in_brain_root as drain_agy_in_brain_root,
    };
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::Notify;

    struct BlockedSink {
        inner: Arc<WsSink>,
        texts: Arc<Mutex<Vec<String>>>,
        blocked_once: AtomicBool,
        delivered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl EventSink for BlockedSink {
        async fn emit(&self, event: WsEvent) {
            let mut should_block = false;
            if let WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                ref data,
                ..
            } = event
            {
                if let Some(t) = data.get("text").and_then(|v| v.as_str()) {
                    if !t.is_empty() {
                        self.texts.lock().unwrap().push(t.to_string());
                        if !self.blocked_once.swap(true, Ordering::SeqCst) {
                            should_block = true;
                        }
                    }
                }
            }
            self.inner.emit(event).await;
            if should_block {
                self.delivered.notify_one();
                self.release.notified().await;
            }
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let app = AppState::wire_pty(store.clone(), &Config::default());

    let make_wiring = |sink: Arc<dyn EventSink>| {
        Arc::new(LoopWiring {
            store: store.clone(),
            bell: nexus_dispatch::Bell::new(),
            registry: nexus_dispatch::AgentRegistry::new(),
            events: sink.clone(),
            turn_exec: app.agent.clone(),
            gateway_stream: None,
            drain_limit: 8,
            preview_chars: 120,
            spawned: Arc::new(Mutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            native_forwarders: Arc::new(Mutex::new(HashMap::new())),
            raw_stream_writers: Arc::new(Mutex::new(HashSet::new())),
            presence: PresenceWriter::new(store.clone(), sink, TransportRegistry::new()),
            heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken::new(),
            heartbeat_keeper: Default::default(),
        })
    };

    // 1. Timeout past deadline: teardown must return Err, NOT abort mid-pass, and keep slot
    //    ownership until the in-flight pass checkpoints. Once unblocked, retry teardown succeeds
    //    and subsequent drain emits Text exactly once (never duplicated).
    {
        let sid = SessionId("s_teardown_timeout".into());
        let cid = "88888888-9999-aaaa-bbbb-cccccccccccc";
        let state_dir = temp.path().join("timeout-state");
        let brain_root = temp.path().join("timeout-brain");
        let paths = AntigravityNativeBridgePaths::new(&state_dir, &sid);
        fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript_path = brain_root
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl");
        fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
        append_line(
            &transcript_path,
            &json!({"type": "session_start", "conversation_id": cid}).to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "PreInvocation",
                "at": 2000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "invocationNum": 0,
                    "lastUserInput": "timeout test",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );
        append_line(
            &transcript_path,
            &json!({
                "type": "PLANNER_RESPONSE",
                "step_index": 2,
                "model": "standin-default",
                "content": "TIMEOUT_TEXT_EXACTLY_ONCE",
                "created_at": "2026-12-30T00:00:03Z"
            })
            .to_string(),
        );
        append_line(
            &paths.hook_log_path,
            &json!({
                "event": "Stop",
                "at": 3000,
                "payload": {
                    "conversationId": cid,
                    "rootConversationId": cid,
                    "fullyIdle": true,
                    "lastUserInput": "timeout test",
                    "transcriptPath": transcript_path
                }
            })
            .to_string(),
        );
        AntigravityRuntimeStateRepo::new(&store)
            .upsert_launch(AntigravityRuntimeLaunch {
                runtime_id: sid.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: Some(cid.to_string()),
                launch_cwd: temp.path().to_path_buf(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                add_dirs: vec![],
                execution_mode: None,
            })
            .await
            .unwrap();

        let ws = Arc::new(WsSink::new(32, Some(store.clone())));
        let texts = Arc::new(Mutex::new(Vec::new()));
        let delivered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let sink: Arc<dyn EventSink> = Arc::new(BlockedSink {
            inner: ws,
            texts: texts.clone(),
            blocked_once: AtomicBool::new(false),
            delivered: delivered.clone(),
            release: release.clone(),
        });
        let wiring = make_wiring(sink.clone());
        let initial_owner = uuid::Uuid::new_v4();
        let shutdown = {
            let transition = store.lock_presence_transition().await;
            wiring
                .claim_native_forwarder_for_owner_with_shutdown(
                    "agy",
                    &sid,
                    initial_owner,
                    &transition,
                )
                .expect("claim slot")
        };
        let handle = spawn_native_forwarder_with_shutdown_in_brain_root(
            store.clone(),
            sid.clone(),
            paths,
            sink.clone(),
            wiring.bell.clone(),
            20,
            None,
            None,
            None,
            Some(brain_root.clone()),
            shutdown,
        );
        wiring.track_native_forwarder_for_owner("agy", &sid, initial_owner, handle);

        tokio::time::timeout(Duration::from_secs(5), delivered.notified())
            .await
            .expect("forwarder must deliver first Text and block");

        // Start a first teardown with a longer budget so it stays actively awaiting the blocked pass.
        let wiring_t1 = wiring.clone();
        let sid_t1 = sid.clone();
        let first_teardown = tokio::spawn(async move {
            wiring_t1
                .teardown_session_transports_graceful(&sid_t1, Duration::from_millis(120))
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !first_teardown.is_finished(),
            "first teardown must still be awaiting the blocked pass"
        );

        // Synchronous teardown while the first graceful teardown is awaiting must preserve the
        // draining slot instead of removing it underneath the await.
        wiring.teardown_session_transports(&sid);
        assert_eq!(
            wiring.memory_stats().1,
            1,
            "synchronous teardown while awaiting must preserve draining slot ownership"
        );

        // A concurrent second teardown while the first is awaiting must fail closed (never remove
        // the slot or report Ok before the blocked pass finishes).
        let second_teardown = wiring
            .teardown_session_transports_graceful(&sid, Duration::from_millis(50))
            .await;
        assert!(
            second_teardown.is_err(),
            "second concurrent teardown must fail closed while first teardown is awaiting blocked pass"
        );
        assert_eq!(
            wiring.memory_stats().1,
            1,
            "second concurrent teardown must preserve exclusive draining slot ownership"
        );

        // Let the first teardown time out past its deadline.
        let timed_out = first_teardown.await.unwrap();
        assert!(
            timed_out.is_err(),
            "teardown must fail closed when blocked pass exceeds deadline"
        );
        assert_eq!(
            wiring.memory_stats().1,
            1,
            "slot ownership must remain held after timeout until the in-flight pass checkpoints"
        );

        // Synchronous teardown after timeout (before sink release) must not remove the slot or
        // abort the restored in-flight pass.
        wiring.teardown_session_transports(&sid);
        assert_eq!(
            wiring.memory_stats().1,
            1,
            "synchronous teardown after timeout must not abort or remove the draining pass"
        );

        // After timeout and before sink release, a different owner's claim must be refused
        // instead of replacing and aborting the draining pass mid-checkpoint.
        let replacement_owner = uuid::Uuid::new_v4();
        {
            let transition = store.lock_presence_transition().await;
            let replacement = wiring.claim_native_forwarder_for_owner_with_shutdown(
                "agy",
                &sid,
                replacement_owner,
                &transition,
            );
            assert!(
                replacement.is_none(),
                "new-owner claim must be refused while a draining forwarder has not checkpointed"
            );
        }
        assert_eq!(
            wiring.memory_stats().1,
            1,
            "refused new-owner claim must keep the draining forwarder slot intact"
        );

        // Unblock the sink so the original forwarder finishes checkpointing and exits cleanly.
        release.notify_waiters();
        let retried = wiring
            .teardown_session_transports_graceful(&sid, Duration::from_secs(5))
            .await;
        assert!(
            retried.is_ok(),
            "retry teardown must succeed once the in-flight pass checkpoints: {retried:?}"
        );
        assert_eq!(wiring.memory_stats().1, 0);

        let report = drain_agy_in_brain_root(
            store.clone(),
            sid.clone(),
            &state_dir,
            sink,
            Some(&brain_root),
        )
        .await
        .expect("drain after completed checkpoint must reach EOF");
        assert!(report.verified_eof);

        let hits = texts
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("TIMEOUT_TEXT_EXACTLY_ONCE"))
            .count();
        assert_eq!(
            hits, 1,
            "timed-out teardown must never abort mid-pass or duplicate Text on subsequent drain"
        );
    }

    // 2. Panicked forwarder task (JoinError): teardown must surface Err and clear the dead slot.
    {
        let sid = SessionId("s_teardown_join_err".into());
        let ws = Arc::new(WsSink::new(16, Some(store.clone())));
        let wiring = make_wiring(ws);
        let shutdown = wiring
            .claim_native_forwarder_with_shutdown("agy", &sid)
            .await
            .expect("claim slot");
        let handle = tokio::spawn(async move {
            shutdown.cancelled().await;
            panic!("simulated forwarder panic during teardown");
        });
        wiring.track_native_forwarder("agy", &sid, handle);

        let res = wiring
            .teardown_session_transports_graceful(&sid, Duration::from_secs(5))
            .await;
        assert!(
            res.is_err(),
            "teardown must return Err on inner JoinError instead of treating panic as clean exit"
        );
        assert_eq!(
            wiring.memory_stats().1,
            0,
            "dead panicked forwarder slot must be released"
        );
    }
}

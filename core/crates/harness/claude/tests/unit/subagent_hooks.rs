use std::path::Path;

use nexus_harness_claude::native::hooks::{settings_hooks, HOOK_EVENTS};
use nexus_harness_claude::native::transcript::parse_hook_record;
use serde_json::json;

#[test]
fn settings_hooks_include_subagent_start_and_stop() {
    assert!(HOOK_EVENTS.contains(&"SubagentStart"));
    assert!(HOOK_EVENTS.contains(&"SubagentStop"));
    let hooks = settings_hooks(Path::new("/tmp/claude-bridge"));
    assert!(hooks["SubagentStart"].is_array());
    assert!(hooks["SubagentStop"].is_array());
}

#[test]
fn parses_subagent_hook_metadata_fields() {
    let rec = parse_hook_record(
        &json!({
            "event": "SubagentStart",
            "at": 1_795_947_816_123_u64,
            "payload": {
                "hook_event_name": "SubagentStart",
                "session_id": "sess-root",
                "agent_id": "agent-42",
                "agent_type": "Explore",
                "agent_transcript_path": "/tmp/subagents/agent-42.jsonl",
                "model": "claude-sonnet-4-6",
                "description": "Inspect daemon subagent hooks"
            }
        }),
        512,
    );
    assert!(rec.valid);
    assert_eq!(rec.hook_at_ms, Some(1_795_947_816_123));
    assert_eq!(rec.agent_id.as_deref(), Some("agent-42"));
    assert_eq!(rec.agent_type.as_deref(), Some("Explore"));
    assert_eq!(
        rec.agent_transcript_path.as_deref(),
        Some("/tmp/subagents/agent-42.jsonl")
    );
    assert_eq!(rec.model.as_deref(), Some("claude-sonnet-4-6"));
    assert_eq!(rec.task.as_deref(), Some("Inspect daemon subagent hooks"));
    assert_eq!(rec.prompt, None);
}

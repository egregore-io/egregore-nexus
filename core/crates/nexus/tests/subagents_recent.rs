use std::collections::HashMap;

use nexus::daemon::subagents::{RuntimeSubagentRegistry, MAX_RECENT_SUBAGENTS};
use nexus_contracts::{RecentSubagentStatus, RuntimeSubagentKind, RuntimeSubagentSummary};

fn make_summary(id: &str, who: &str, task: &str, started_at: i64) -> RuntimeSubagentSummary {
    RuntimeSubagentSummary {
        id: id.to_string(),
        who: who.to_string(),
        kind: RuntimeSubagentKind::ClaudeSubagent,
        task: Some(task.to_string()),
        started_at,
        model: Some("claude-sonnet-4-6".to_string()),
        live: true,
    }
}

#[test]
fn records_finished_subagents_across_remove_replace_clear_and_proc_scan() {
    let reg = RuntimeSubagentRegistry::new();
    let now = nexus_common::now();

    // 1. Explicit remove -> Completed
    reg.upsert_with_source(
        "rt_1",
        Some("a_timber"),
        "claude_hook",
        make_summary("sub_1", "Researcher", "Review the strip", now - 5_000),
    );
    assert!(reg.remove("rt_1", "sub_1"));

    // 2. replace_source drops vanished entry -> Completed
    reg.upsert_with_source(
        "rt_1",
        Some("a_timber"),
        "claude_hook",
        make_summary("sub_2", "Auditor", "Check mobile layouts", now - 3_000),
    );
    reg.replace_source("rt_1", Some("a_timber"), "claude_hook", vec![]);

    // 3. clear_runtime -> Stopped
    reg.upsert_with_source(
        "rt_2",
        Some("a_kernel"),
        "codex_appserver",
        make_summary("sub_3", "Coder", "Patch CSS", now - 2_000),
    );
    reg.clear_runtime("rt_2");

    // 4. /proc worker disappearance -> Completed
    let owners = vec![("rt_1".to_string(), "a_timber".to_string(), 12345)];
    let mut scan1 = HashMap::new();
    scan1.insert(
        "rt_1".to_string(),
        vec![RuntimeSubagentSummary {
            id: "proc:999".to_string(),
            who: "codex-exec".to_string(),
            kind: RuntimeSubagentKind::CodexExec,
            task: Some("Run tests".to_string()),
            started_at: now - 1_000,
            model: None,
            live: true,
        }],
    );
    reg.reconcile_scanned_workers(&owners, scan1);
    reg.reconcile_scanned_workers(&owners, HashMap::new());

    let all = reg.recent_snapshot(None, None, 10);
    assert_eq!(all.len(), 4);
    // Newest first
    assert_eq!(all[0].id, "proc:999");
    assert_eq!(all[0].status, RecentSubagentStatus::Completed);
    assert!(!all[0].live);
    assert_eq!(all[1].id, "sub_3");
    assert_eq!(all[1].status, RecentSubagentStatus::Stopped);
    assert_eq!(all[1].agent_id.as_deref(), Some("a_kernel"));
    assert_eq!(all[2].id, "sub_2");
    assert_eq!(all[2].status, RecentSubagentStatus::Completed);
    assert_eq!(all[3].id, "sub_1");
    assert!(all[3].duration_ms >= 5_000);

    // Filter by agent_id
    let codex_agent_only = reg.recent_snapshot(Some("a_timber"), None, 10);
    assert_eq!(codex_agent_only.len(), 3);
    assert!(codex_agent_only
        .iter()
        .all(|s| s.agent_id.as_deref() == Some("a_timber")));

    // Filter by runtime_id + limit
    let rt2_only = reg.recent_snapshot(None, Some("rt_2"), 1);
    assert_eq!(rt2_only.len(), 1);
    assert_eq!(rt2_only[0].id, "sub_3");
}

#[test]
fn recent_subagents_ring_buffer_is_bounded() {
    let reg = RuntimeSubagentRegistry::new();
    let now = nexus_common::now();
    for i in 0..(MAX_RECENT_SUBAGENTS + 25) {
        let id = format!("sub_{i}");
        reg.upsert(
            "rt_cap",
            Some("a_rover"),
            make_summary(&id, "Worker", "Task", now - 100),
        );
        assert!(reg.remove("rt_cap", &id));
    }
    let all = reg.recent_snapshot(None, None, 500);
    assert_eq!(all.len(), MAX_RECENT_SUBAGENTS);
    assert_eq!(all[0].id, format!("sub_{}", MAX_RECENT_SUBAGENTS + 24));
}

//! Per-harness launch policy (daemon::harness_launch) — the segregation seam.

use nexus::daemon::harness_launch::harness_launch_spec;

fn home() -> String {
    std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string())
}

#[test]
fn claude_fresh_launch_spawns_directly_in_workspace_with_shared_bus_skill_add_dir() {
    let spec = harness_launch_spec(
        &hid("claude"),
        "a_123",
        "s_abc",
        Some("/home/tester/Projects/egregore-lens".to_string()),
        false,
    );
    assert_eq!(spec.cwd, "/home/tester/Projects/egregore-lens");
    assert!(!spec.private_cwd);
    assert_eq!(spec.extra_args.len(), 2);
    assert_eq!(spec.extra_args[0], "--add-dir");
    assert!(
        spec.extra_args[1].ends_with("runtime/shared/claude-bus"),
        "expected shared internal-storage claude-bus dir, got: {}",
        spec.extra_args[1]
    );
}

#[test]
fn claude_fresh_launch_without_target_uses_neutral_non_nexus_fallback_and_shared_bus_skill() {
    let spec = harness_launch_spec(&hid("claude"), "a_123", "s_abc", None, false);
    assert!(
        !spec.cwd.contains(".nexus"),
        "omitted requested_cwd must never spawn inside .nexus: {}",
        spec.cwd
    );
    assert!(!spec.private_cwd);
    assert_eq!(spec.extra_args.len(), 2);
    assert_eq!(spec.extra_args[0], "--add-dir");
}

#[test]
fn two_claude_sessions_in_same_workspace_share_cwd_without_per_session_folders() {
    let ws = "/home/tester/Projects/shared-repo".to_string();
    let first = harness_launch_spec(&hid("claude"), "a_1", "s_one", Some(ws.clone()), false);
    let second = harness_launch_spec(&hid("claude"), "a_1", "s_two", Some(ws.clone()), false);
    assert_eq!(first.cwd, ws);
    assert_eq!(second.cwd, ws);
    assert!(!first.private_cwd);
    assert!(!second.private_cwd);
}

#[test]
fn claude_resume_reuses_the_requested_cwd_verbatim_and_keeps_shared_bus_skill() {
    // The transcript jsonl lives under the ORIGINAL cwd's slug — resume must
    // never be redirected into a fresh per-session folder, and still carries the shared bus skill.
    let original = format!("{}/.nexus/agents/a_1/sessions/s_old", home());
    let spec = harness_launch_spec(&hid("claude"), "a_1", "s_new", Some(original.clone()), true);
    assert_eq!(spec.cwd, original);
    assert!(!spec.private_cwd);
    assert_eq!(spec.extra_args.len(), 2);
    assert_eq!(spec.extra_args[0], "--add-dir");
}

#[test]
fn antigravity_spawns_directly_in_workspace_and_passes_internal_plugin_workspace_via_add_dir() {
    let spec = harness_launch_spec(
        &hid("agy"),
        "a_agy",
        "s_ext_1",
        Some("/work/user-repo".to_string()),
        false,
    );
    assert_eq!(spec.cwd, "/work/user-repo");
    assert!(!spec.private_cwd);
    assert_eq!(spec.extra_args.len(), 2);
    assert_eq!(spec.extra_args[0], "--add-dir");
    assert!(
        spec.extra_args[1].ends_with("antigravity-sessions/s_ext_1/plugin-workspace"),
        "expected internal plugin-workspace add-dir, got: {}",
        spec.extra_args[1]
    );

    let revived = harness_launch_spec(
        &hid("agy"),
        "a_agy",
        "s_ext_1",
        Some("/work/user-repo".to_string()),
        true,
    );
    assert_eq!(revived.cwd, "/work/user-repo");
    assert!(!revived.private_cwd);
    assert_eq!(revived.extra_args[0], "--add-dir");
}

#[test]
fn other_harnesses_keep_requested_cwd_and_no_extra_args() {
    for harness in [hid("codex"), hid("opencode"), hid("hermes")] {
        let spec = harness_launch_spec(
            &harness,
            "a_9",
            "s_9",
            Some("/work/project".to_string()),
            false,
        );
        assert_eq!(spec.cwd, "/work/project");
        assert!(!spec.private_cwd);
        assert!(spec.extra_args.is_empty());
    }
}

#[test]
fn codex_and_opencode_default_to_neutral_non_nexus_fallback() {
    for harness in [hid("codex"), hid("opencode")] {
        let spec = harness_launch_spec(&harness, "a_9", "s_9", None, false);
        assert!(
            !spec.cwd.contains(".nexus"),
            "{harness} omitted requested_cwd must never spawn inside .nexus: {}",
            spec.cwd
        );
        assert!(!spec.private_cwd);
        assert!(spec.extra_args.is_empty());
    }
}

#[test]
fn other_harnesses_default_to_the_per_agent_private_folder() {
    let spec = harness_launch_spec(&hid("hermes"), "a_9", "s_9", None, false);
    assert_eq!(spec.cwd, format!("{}/.nexus/agents/a_9", home()));
    assert!(spec.private_cwd);
}

#[test]
fn blank_requested_cwd_counts_as_absent() {
    let spec = harness_launch_spec(&hid("hermes"), "a_9", "s_9", Some("  ".into()), false);
    assert_eq!(spec.cwd, format!("{}/.nexus/agents/a_9", home()));
    assert!(spec.private_cwd);
    let claude = harness_launch_spec(&hid("claude"), "a_9", "s_9", Some("".into()), false);
    assert!(!claude.cwd.is_empty());
    assert!(!claude.cwd.contains(".nexus"));
    assert!(!claude.private_cwd);
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

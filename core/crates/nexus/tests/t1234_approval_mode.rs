//! T-1234: per-agent default approval mode, translated per harness.

use nexus::daemon::approval_mode::{
    acp_mode_candidates, acp_mode_spec, native_mode_args, strip_native_mode, with_default_mode,
};
use nexus_contracts::ApprovalMode;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

#[test]
fn approval_mode_tokens_round_trip() {
    for (token, mode) in [
        ("auto", ApprovalMode::Auto),
        ("accept-edits", ApprovalMode::AcceptEdits),
        ("ask", ApprovalMode::Ask),
        ("skip-all", ApprovalMode::SkipAll),
    ] {
        assert_eq!(ApprovalMode::parse(token), Some(mode));
        assert_eq!(mode.as_str(), token);
    }
    assert_eq!(
        ApprovalMode::parse("Accept_Edits"),
        Some(ApprovalMode::AcceptEdits)
    );
    assert_eq!(ApprovalMode::parse("yolo"), None);
}

#[test]
fn headed_flags_follow_the_verified_cli_mapping() {
    use ApprovalMode::*;
    assert_eq!(
        native_mode_args("claude", SkipAll),
        s(&["--permission-mode", "bypassPermissions"])
    );
    assert_eq!(
        native_mode_args("claude", Auto),
        s(&["--permission-mode", "auto"])
    );
    assert_eq!(
        native_mode_args("claude", AcceptEdits),
        s(&["--permission-mode", "acceptEdits"])
    );
    assert_eq!(
        native_mode_args("claude", Ask),
        s(&["--permission-mode", "manual"])
    );

    assert_eq!(
        native_mode_args("codex", SkipAll),
        s(&["-a", "never", "-s", "danger-full-access"])
    );
    assert_eq!(
        native_mode_args("codex", Auto),
        s(&["-a", "on-request", "-s", "workspace-write"])
    );
    assert_eq!(
        native_mode_args("codex", AcceptEdits),
        s(&["-a", "on-request", "-s", "workspace-write"])
    );
    assert_eq!(
        native_mode_args("codex", Ask),
        s(&["-a", "on-request", "-s", "read-only"])
    );

    assert_eq!(
        native_mode_args("agy", SkipAll),
        s(&["--dangerously-skip-permissions"])
    );
    assert_eq!(native_mode_args("agy", Auto), s(&["--mode", "auto"]));
    assert_eq!(
        native_mode_args("agy", AcceptEdits),
        s(&["--mode", "accept-edits"])
    );
    assert_eq!(native_mode_args("agy", Ask), s(&["--mode", "default"]));

    // ACP-only harnesses take no headed flag.
    assert!(native_mode_args("opencode", Ask).is_empty());
    assert!(native_mode_args("hermes", SkipAll).is_empty());
}

#[test]
fn an_explicit_native_flag_beats_the_agent_default_and_unset_changes_nothing() {
    let tail = s(&["--resume", "abc"]);
    assert_eq!(
        with_default_mode("claude", &tail, None),
        tail,
        "unset keeps today's tail"
    );
    assert_eq!(
        with_default_mode("claude", &tail, Some(ApprovalMode::Ask)),
        s(&["--resume", "abc", "--permission-mode", "manual"])
    );
    for (harness, explicit) in [
        ("claude", s(&["--permission-mode", "plan"])),
        ("claude", s(&["--permission-mode=plan"])),
        ("claude", s(&["--dangerously-skip-permissions"])),
        ("codex", s(&["-a", "never"])),
        ("codex", s(&["--ask-for-approval=on-request"])),
        ("codex", s(&["--sandbox", "read-only"])),
        ("codex", s(&["--full-auto"])),
        ("codex", s(&["--dangerously-bypass-approvals-and-sandbox"])),
        ("codex", s(&["-c", "approval_policy=never"])),
        ("agy", s(&["--mode", "plan"])),
        ("agy", s(&["--dangerously-skip-permissions"])),
    ] {
        assert_eq!(
            with_default_mode(harness, &explicit, Some(ApprovalMode::Auto)),
            explicit,
            "{harness}: explicit {explicit:?} must win"
        );
    }
}

#[test]
fn acp_candidates_cover_the_known_mode_ids_in_preference_order() {
    use ApprovalMode::*;
    assert_eq!(
        acp_mode_candidates("claude", SkipAll),
        ["bypassPermissions"]
    );
    assert_eq!(acp_mode_candidates("claude", Auto), ["auto", "acceptEdits"]);
    assert_eq!(acp_mode_candidates("claude", Ask), ["manual", "default"]);
    assert_eq!(acp_mode_candidates("agy", Ask), ["default"]);
    assert_eq!(acp_mode_candidates("agy", AcceptEdits), ["accept-edits"]);
    assert!(!acp_mode_candidates("opencode", Ask).is_empty());
    assert!(!acp_mode_candidates("codex", SkipAll).is_empty());
}

#[test]
fn revive_strips_a_captured_mode_so_the_default_is_reapplied() {
    assert_eq!(
        strip_native_mode(
            "agy",
            &s(&["--resume", "x", "--mode", "plan", "--add-dir", "/w"])
        ),
        s(&["--resume", "x", "--add-dir", "/w"])
    );
    assert_eq!(
        strip_native_mode(
            "agy",
            &s(&["--dangerously-skip-permissions", "--resume", "x"])
        ),
        s(&["--resume", "x"])
    );
    assert_eq!(
        strip_native_mode(
            "claude",
            &s(&["--resume", "x", "--permission-mode=plan", "--model", "m"])
        ),
        s(&["--resume", "x", "--model", "m"])
    );
    assert_eq!(
        strip_native_mode(
            "codex",
            &s(&[
                "resume",
                "t",
                "-a",
                "never",
                "--full-auto",
                "-c",
                "approval_policy=never",
                "-c",
                "model=m"
            ])
        ),
        s(&["resume", "t", "-c", "model=m"])
    );
    assert_eq!(acp_mode_spec("claude", ApprovalMode::Ask), "manual|default");
}

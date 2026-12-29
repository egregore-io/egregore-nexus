//! T-1918 unit & contract tests:
//! 1. Headed `agy 1.6.1` direct permission menus (`Command` + `Reason:` + inline
//!    `Requesting permission for:` + docked mode status bar) and subagent cards.
//! 2. Generic `"⚑ N needs you"` fallback card (no auto-approve, zero PTY bytes, fail-closed on
//!    prose/fences, never shadows `ask_question`).
//! 3. Structured `PreToolUse` `AntigravitySynchronousHookTranslator` (auto_approve / deny /
//!    fallback, body-free hook record, MCP normalization, safe in-workspace read bypass vs
//!    outside-workspace / `.env` enforcement).
//! 4. Version-gated detector check failing when installed `agy` > `1.6.1`.

use nexus_harness_antigravity::native::approval::{
    agy_approval_to_acp_records, agy_screen_approval_detector, detect_agy_approval_screen,
    extract_agy_needs_you_count, probe_installed_agy_version, verify_agy_screen_detector_version,
    AgyApprovalKind, AGY_PINNED_VENDOR_VERSION,
};
use nexus_harness_antigravity::native::ask_question::detect_agy_ask_question_screen;
use nexus_harness_antigravity::native::bridge::{
    plugin_hooks_json_named, AntigravityNativeBridgePaths,
};
use nexus_harness_antigravity::native::hook_adapter::{
    agy_pre_tool_use_hook_output, antigravity_synchronous_hook_translator, parse_agy_mcp_tool_name,
};
use nexus_harness_antigravity::AntigravityHarness;
use nexus_harness_core::{
    DecisionCancelReason, Harness, PermissionDecisionOutcome, PermissionOptionKindSpec,
    TranslatedHookRequest,
};
use serde_json::json;

/// Real `agy 1.6.1` screenshot layout from live session incident (`T-1918`).
const AGY_161_DIRECT_MENU_SCREEN: &str = concat!(
    "  Working on migration checks...\n",
    "────────────────────────────────────────────────────────────────────────\n",
    "Command\n",
    "Reason: Verify the database tables exist before running tests\n",
    "Requesting permission for: python3 -c \"import sqlite3; print('ok')\"\n",
    "Run this command?\n",
    "> 1. Yes\n",
    "  2. Yes, allow python3 commands for this session\n",
    "  3. Always allow python3 commands\n",
    "  4. No, cancel\n",
    "↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel\n",
    "auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n",
);

const AGY_161_SUBAGENT_CARD_SCREEN: &str = concat!(
    "┃ rover needs approval for Bash\n",
    "┃ ● Bash(cargo test --offline)\n",
    "┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────\n",
    "> \n",
    "────────────────────────────────────────────────────────────────────────\n",
    "● Agent(rover) · Blocked · Bash · 4s\n",
    "esc to cancel · 1 subagent\n",
    "auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n",
);

const AGY_161_UNRECOGNIZED_NEEDS_YOU_SCREEN: &str = concat!(
    "  Some brand-new future agy 1.7 interactive confirmation modal\n",
    "  [Press Y to accept experimental dialog]\n",
    "────────────────────────────────────────────────────────────────────────\n",
    "auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n",
);

const AGY_161_ASK_QUESTION_WITH_NEEDS_YOU_SCREEN: &str = concat!(
    "────────────────────────────────────────────────────────────────────────\n",
    "Question 1/1: Which database backend should we target?\n",
    "> 1. SQLite\n",
    "  2. Postgres\n",
    "  3. Write-in...\n",
    "↑/↓ Navigate · enter Select · esc Skip\n",
    "esc to cancel\n",
    "auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n",
);

#[test]
fn detects_real_agy_161_direct_menu_with_reason_inline_command_and_status_bar() {
    let detected = detect_agy_approval_screen(AGY_161_DIRECT_MENU_SCREEN)
        .expect("agy 1.6.1 direct permission menu must be detected");
    assert_eq!(detected.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(detected.tool, "Bash");
    assert_eq!(detected.selected_option, Some(1));
    assert!(detected.can_approve_directly());
    assert_eq!(
        detected.command.as_deref(),
        Some("python3 -c \"import sqlite3; print('ok')\"")
    );

    let detector = agy_screen_approval_detector();
    assert_eq!(
        detector.answer_bytes_for_decision(
            detected.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "allow_once".into(),
                answered_by: "lens".into(),
            }
        ),
        b"\r"
    );
}

#[test]
fn detects_agy_161_bordered_subagent_card_with_singular_subagent_and_mode_bar() {
    let detected = detect_agy_approval_screen(AGY_161_SUBAGENT_CARD_SCREEN)
        .expect("agy 1.6.1 subagent card must be detected");
    assert_eq!(detected.kind, AgyApprovalKind::SubagentCard);
    assert_eq!(detected.subject.as_deref(), Some("rover"));
    assert_eq!(detected.tool, "Bash");
    assert_eq!(detected.command.as_deref(), Some("cargo test --offline"));
    assert!(detected.can_approve_directly());
}

#[test]
fn generic_needs_you_card_fires_only_when_no_specific_prompt_or_ask_question_matches() {
    // 1. Unrecognized modal + `⚑ 1 needs you` -> GenericNeedsYou card.
    let generic = detect_agy_approval_screen(AGY_161_UNRECOGNIZED_NEEDS_YOU_SCREEN)
        .expect("unrecognized screen with ⚑ 1 needs you must raise generic attention card");
    assert_eq!(generic.kind, AgyApprovalKind::GenericNeedsYou);
    assert_eq!(generic.tool, "TerminalAttention");
    assert!(generic.can_approve_directly());

    let (_hook_rec, perm_rec, acp_params) = agy_approval_to_acp_records(
        &generic,
        "s_test",
        "s_test",
        "req_1",
        1_700_000_000_000,
        None,
    );
    assert!(perm_rec.tool_call_id.starts_with("agy-needs-you-"));
    assert_eq!(
        acp_params["toolCall"]["title"],
        json!("Agent needs you — open its terminal")
    );
    assert_eq!(acp_params["toolCall"]["rawInput"]["openTerminalRequired"], json!(true));
    assert_eq!(perm_rec.options.len(), 1);
    assert_eq!(perm_rec.options[0].option_id, "acknowledge");
    assert_eq!(perm_rec.options[0].kind, PermissionOptionKindSpec::Other);

    // Must NEVER send keystrokes for GenericNeedsYou on approve OR reject.
    let detector = agy_screen_approval_detector();
    assert!(detector
        .answer_bytes_for_decision(
            generic.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "acknowledge".into(),
                answered_by: "lens".into(),
            }
        )
        .is_empty());
    assert!(detector
        .answer_bytes_for_decision(
            generic.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "allow_once".into(),
                answered_by: "lens".into(),
            }
        )
        .is_empty());
    assert!(detector
        .answer_bytes_for_decision(
            generic.kind.as_str(),
            &PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Refused,
                answered_by: "lens".into(),
            }
        )
        .is_empty());

    // 2. Active `ask_question` with `⚑ 1 needs you` must NOT be hijacked by GenericNeedsYou.
    assert!(
        detect_agy_ask_question_screen(AGY_161_ASK_QUESTION_WITH_NEEDS_YOU_SCREEN).is_some(),
        "agy 1.6.1 ask_question with docked mode bar must still be detected"
    );
    assert!(
        detect_agy_approval_screen(AGY_161_ASK_QUESTION_WITH_NEEDS_YOU_SCREEN).is_none(),
        "GenericNeedsYou must defer to active ask_question detection"
    );

    // 3. Quoted / fenced / composer mentions of `⚑ 1 needs you` must fail closed.
    let fenced = "```\nauto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n```\n";
    assert!(detect_agy_approval_screen(fenced).is_none());
    let quoted = "The status bar said \"auto · gemini-4-neon · ⚑ 1 needs you · alt+[ agents\"\n";
    assert!(detect_agy_approval_screen(quoted).is_none());
    assert_eq!(
        extract_agy_needs_you_count("auto · gemini-4-neon · high · ⚑ 2 needs you · alt+[ agents"),
        Some(2)
    );
    assert_eq!(
        extract_agy_needs_you_count("auto · gemini-4-neon · high · ⚑ 0 needs you · alt+[ agents"),
        None
    );
}

#[test]
fn agy_synchronous_pretool_translator_translates_formats_and_bypasses_safely() {
    assert!(AntigravityHarness.synchronous_hook_translator().is_some());
    let translator = antigravity_synchronous_hook_translator();

    // 1. run_command -> body-free hook record + structured rawInput + ACP params.
    let cmd_payload = json!({
        "hookEventName": "PreToolUse",
        "cwd": "/tmp/ws",
        "workspacePaths": ["/tmp/ws"],
        "toolCall": {
            "id": "call_123",
            "name": "run_command",
            "args": {
                "CommandLine": "python3 -c 'print(\"TOP_SECRET_BODY_42\")'"
            }
        }
    });
    let translated = translator
        .translate_request(
            "PreToolUse",
            &cmd_payload,
            "s_1",
            "s_1",
            "req_1",
            1_700_000_000_000,
            None,
        )
        .expect("run_command must translate to Permission");
    let TranslatedHookRequest::Permission {
        hook_record,
        permission_record,
        acp_params,
    } = translated
    else {
        panic!("expected Permission request");
    };
    assert_eq!(hook_record.event, "PreToolUse");
    assert!(
        !hook_record.payload.to_string().contains("TOP_SECRET_BODY_42"),
        "HarnessHookRecord must remain strictly body-free"
    );
    assert_eq!(
        permission_record
            .raw_input
            .as_ref()
            .and_then(|v| v["CommandLine"].as_str()),
        Some("python3 -c 'print(\"TOP_SECRET_BODY_42\")'")
    );
    assert_eq!(acp_params["toolCall"]["kind"], json!("execute"));

    // 2. Output formatting: allow -> auto_approve, reject/refuse -> deny, timeout -> None (fallback).
    assert_eq!(
        agy_pre_tool_use_hook_output(&PermissionDecisionOutcome::Selected {
            option_id: "allow_once".into(),
            answered_by: "policy:auto-approve".into(),
        }),
        Some(json!({ "decision": "auto_approve" }))
    );
    assert_eq!(
        agy_pre_tool_use_hook_output(&PermissionDecisionOutcome::Selected {
            option_id: "reject_once".into(),
            answered_by: "lens".into(),
        }),
        Some(json!({
            "decision": "deny",
            "reason": "Denied by operator in Nexus",
        }))
    );
    assert_eq!(
        agy_pre_tool_use_hook_output(&PermissionDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Timeout,
            answered_by: "timeout".into(),
        }),
        None
    );

    // 3. MCP tool normalization for launch-local nexus-bus.
    assert_eq!(
        parse_agy_mcp_tool_name("mcp_nx-deadbeef_nexus-bus_dm"),
        Some((
            "nexus-bus".to_string(),
            "nx-deadbeef_nexus-bus".to_string(),
            "dm".to_string()
        ))
    );

    // 4. Safe in-workspace read_file bypasses Lens; outside-workspace and `.env` do NOT bypass.
    let safe_read = json!({
        "hookEventName": "PreToolUse",
        "workspacePaths": ["/tmp/ws"],
        "toolCall": {
            "id": "call_r1",
            "name": "read_file",
            "args": { "Path": "/tmp/ws/src/lib.rs" }
        }
    });
    assert!(translator
        .translate_request("PreToolUse", &safe_read, "s_1", "s_1", "req_2", 1, None)
        .is_err());

    let outside_read = json!({
        "hookEventName": "PreToolUse",
        "workspacePaths": ["/tmp/ws"],
        "toolCall": {
            "id": "call_r2",
            "name": "read_file",
            "args": { "Path": "/etc/passwd" }
        }
    });
    assert!(translator
        .translate_request("PreToolUse", &outside_read, "s_1", "s_1", "req_3", 1, None)
        .is_ok());

    let env_read = json!({
        "hookEventName": "PreToolUse",
        "workspacePaths": ["/tmp/ws"],
        "toolCall": {
            "id": "call_r3",
            "name": "read_file",
            "args": { "Path": "/tmp/ws/.env" }
        }
    });
    assert!(translator
        .translate_request("PreToolUse", &env_read, "s_1", "s_1", "req_4", 1, None)
        .is_ok());

    // 5. Interactive ask_user_question always bypasses PreToolUse.
    let ask_tool = json!({
        "hookEventName": "PreToolUse",
        "workspacePaths": ["/tmp/ws"],
        "toolCall": { "id": "call_q1", "name": "ask_user_question", "args": {} }
    });
    assert!(translator
        .translate_request("PreToolUse", &ask_tool, "s_1", "s_1", "req_5", 1, None)
        .is_err());
}

#[test]
fn hooks_json_sets_long_timeout_on_pretooluse_only() {
    let paths = AntigravityNativeBridgePaths::new(
        std::path::Path::new("/tmp/t1918-timeout-test"),
        &nexus_contracts::SessionId("s_timeout".into()),
    );
    let hooks = plugin_hooks_json_named("nx-12345678", &paths.hook_script_path);
    let pre = &hooks["nx-12345678"]["PreToolUse"][0]["hooks"][0];
    assert_eq!(pre["timeout"], json!(3600));
    let post = &hooks["nx-12345678"]["PostToolUse"][0]["hooks"][0];
    assert!(post.get("timeout").is_none());
}

#[test]
fn detects_long_2000_char_direct_menu_single_line_and_wrapped() {
    let long_cmd = format!(
        "python3 -c '{}'",
        "a".repeat(2000 - "python3 -c ''".len())
    );
    assert_eq!(long_cmd.len(), 2000);

    let unwrapped_screen = format!(
        "  Running long command check...\n\
         ────────────────────────────────────────────────────────────────────────\n\
         Command\n\
         Reason: Verify long command detection without truncation\n\
         Requesting permission for: {long_cmd}\n\
         Run this command?\n\
         > 1. Yes\n\
           2. Yes, allow python3 commands for this session\n\
           3. Always allow python3 commands\n\
           4. No, cancel\n\
         ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n\
         esc to cancel\n\
         auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n"
    );
    let unwrapped = detect_agy_approval_screen(&unwrapped_screen)
        .expect("unwrapped 2000-char direct permission menu must be detected");
    assert_eq!(unwrapped.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(unwrapped.tool, "Bash");
    assert!(unwrapped.can_approve_directly());

    // Simulate a narrow PTY wrapping the 2000-char command across > 65 lines above the question.
    let mut wrapped_lines = String::new();
    for chunk in long_cmd.as_bytes().chunks(30) {
        wrapped_lines.push_str(std::str::from_utf8(chunk).unwrap());
        wrapped_lines.push('\n');
    }
    let wrapped_screen = format!(
        "────────────────────────────────────────────────────────────────────────\n\
         Command\n\
         Reason: Multi-line explanation line 1\n\
         continuation line 2\n\
         continuation line 3\n\
         continuation line 4\n\
         continuation line 5\n\
         Requesting permission for:\n\
         {wrapped_lines}\
         Run this command?\n\
         > 1. Yes\n\
           2. Yes, allow this very long python command\n\
              wrapped line A\n\
              wrapped line B\n\
              wrapped line C\n\
              wrapped line D\n\
           3. No, cancel\n\
         ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n\
         esc to cancel\n\
         auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents\n"
    );
    let wrapped = detect_agy_approval_screen(&wrapped_screen)
        .expect("wrapped 2000-char direct permission menu must be detected");
    assert_eq!(wrapped.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(wrapped.tool, "Bash");
    assert!(wrapped.can_approve_directly());
}

#[test]
fn version_gate_rejects_agy_newer_than_verified_versions() {
    assert_eq!(AGY_PINNED_VENDOR_VERSION, "1.6.4");
    assert_eq!(verify_agy_screen_detector_version("1.5.18").unwrap(), (1, 5, 18));
    assert_eq!(verify_agy_screen_detector_version("1.5.20").unwrap(), (1, 5, 20));
    assert_eq!(verify_agy_screen_detector_version("agy 1.6.1").unwrap(), (1, 6, 1));
    assert_eq!(verify_agy_screen_detector_version("agy 1.6.4").unwrap(), (1, 6, 4));

    assert!(verify_agy_screen_detector_version("1.6.5").is_err());
    assert!(verify_agy_screen_detector_version("1.7.0").is_err());
    assert!(verify_agy_screen_detector_version("2.0.0").is_err());
    assert!(verify_agy_screen_detector_version("not-a-version").is_err());

    // If `agy` is installed in this environment, fail loudly whenever it auto-updates past 1.6.4.
    if let Some(installed) = probe_installed_agy_version() {
        verify_agy_screen_detector_version(&installed).unwrap_or_else(|err| {
            panic!("installed agy binary drifted past verified detector version: {err}")
        });
    }
}

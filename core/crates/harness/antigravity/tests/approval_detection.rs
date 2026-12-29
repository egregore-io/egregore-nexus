//! Unit/integration tests for headed Antigravity (`agy`) approval prompt detection,
//! body-free `HarnessHookRecord` construction, and standard ACP v1 `session/request_permission`
//! wire translation (`T-118` / `T-341` Slice 2A+2B + r3 R1 hardening).

use nexus_contracts::acp::{AcpMessage, AcpMessageKind};
use nexus_harness_antigravity::native::approval::{
    agy_approval_to_acp_records, agy_screen_approval_detector, detect_agy_approval_screen,
    AgyApprovalKind,
};
use nexus_harness_antigravity::AntigravityHarness;
use nexus_harness_core::{
    AcpMapping, CapabilitySupport, DecisionCancelReason, Harness, HarnessMode, HookKind,
    PermissionDecisionOutcome, DEFAULT_PERMISSION_DEADLINE_MS,
};
use serde_json::json;

const SUBAGENT_APPROVAL_SCREEN: &str = r#"
  • Bash(node scripts/check-build.js --token=SECRET_APPROVAL_TOKEN_999)
    Waiting for approval...

  self needs approval for Bash
  ctrl+k approve · alt+j manage
"#;

const IDLE_COMPOSER_SCREEN: &str = r#"
  Finished checking the workspace. Everything looks good.
  Note: previously pulse mentioned "self needs approval for Bash" in a summary.

────────────────────────────────────────
> 
────────────────────────────────────────
"#;

/// Exact counterexample: historical approval banner + footer retained in scrollback
/// above a live ordinary `> ` composer box.
const HISTORICAL_APPROVAL_ABOVE_COMPOSER: &str = concat!(
    "\n",
    "  • Bash(cargo test --offline --token=SECRET_CMD_BODY_42)\n",
    "    Command requires approval\n",
    "\n",
    "  self needs approval for Bash\n",
    "  ctrl+k approve · alt+j manage\n",
    "\n",
    "  Done.\n",
    "────────────────────────────────────────\n",
    "> \n",
    "────────────────────────────────────────\n",
);

const HISTORICAL_APPROVAL_ABOVE_LATER_OUTPUT: &str = r#"
  • Bash(cargo test --offline)
  self needs approval for Bash
  ctrl+k approve · alt+j manage

  Build finished successfully in 2.3s.
"#;

const FENCED_CODE_BLOCK_EXAMPLE: &str = r#"
Here is what the approval prompt looks like:
```text
  self needs approval for Bash
  ctrl+k approve · alt+j manage
```
"#;

const UNCLOSED_CODE_BLOCK_EXAMPLE: &str = r#"
```
  self needs approval for Bash
  ctrl+k approve · alt+j manage
"#;

const AMBIGUOUS_DOUBLE_CHROME: &str = r#"
  self needs approval for Bash
  ctrl+k approve · alt+j manage
  pulse needs approval for Edit
  ctrl+k approve · alt+j manage
"#;

const QUOTED_AND_PROSE_EXAMPLES: &[&str] = &[
    r#"
  > self needs approval for Bash
  ctrl+k approve · alt+j manage
"#,
    r#"
  self needs approval for Bash when running integration tests.
  ctrl+k approve · alt+j manage
"#,
    r#"
  "self needs approval for Bash"
  "ctrl+k approve · alt+j manage"
"#,
];

#[test]
fn detects_agy_subagent_approval_prompt_and_builds_standard_acp() {
    let detected = detect_agy_approval_screen(SUBAGENT_APPROVAL_SCREEN)
        .expect("must detect agy approval banner with ctrl+k approve footer");
    assert_eq!(detected.subject.as_deref(), Some("self"));
    assert_eq!(detected.tool, "Bash");
    let cmd = detected.command.as_deref().expect("must extract command");
    assert!(
        cmd.contains("node scripts/check-build.js"),
        "unexpected command summary: {cmd}"
    );
    assert!(!detected.fingerprint.is_empty());
    assert!(!detected.region_hash.is_empty());

    // Deterministic fingerprint & region_hash across repeated polls of the same screen.
    let detected_again = detect_agy_approval_screen(SUBAGENT_APPROVAL_SCREEN).unwrap();
    assert_eq!(detected.fingerprint, detected_again.fingerprint);
    assert_eq!(detected.region_hash, detected_again.region_hash);

    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &detected,
        "s_pulse",
        "s_pulse",
        "req_agy_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );

    assert_eq!(hook_record.harness, "agy");
    assert_eq!(hook_record.mode, HarnessMode::Headed);
    assert_eq!(hook_record.kind, HookKind::Request);
    assert_eq!(hook_record.event, "session/request_permission");
    assert_eq!(
        hook_record.acp_mapping,
        AcpMapping::SessionRequestPermission
    );

    // Body-free invariant: hook_record MUST NOT leak raw command body / secrets.
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(
        !record_json.contains("SECRET_APPROVAL_TOKEN_999"),
        "HarnessHookRecord must remain body-free: {record_json}"
    );

    assert_eq!(perm_req.harness, "agy");
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(perm_req.options[0].option_id, "allow_once");
    assert_eq!(perm_req.options[1].option_id, "reject_once");

    // Standard ACP v1 schema validation via AcpMessage::parse(1, ...).
    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_agy_1",
        "method": "session/request_permission",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    assert!(
        !wire.contains("_nexus"),
        "ACP wire payload must contain zero _nexus/* extensions: {wire}"
    );
    let parsed = AcpMessage::parse(1, &wire).expect("must be valid standard ACP v1");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
    assert_eq!(parsed.method(), Some("session/request_permission"));
}

#[test]
fn rejects_historical_banner_above_composer_code_blocks_prose_and_ambiguous_chrome() {
    assert!(
        detect_agy_approval_screen(IDLE_COMPOSER_SCREEN).is_none(),
        "normal conversation text mentioning 'needs approval for' without ctrl+k footer must not trigger"
    );
    assert!(
        detect_agy_approval_screen(HISTORICAL_APPROVAL_ABOVE_COMPOSER).is_none(),
        "R1: historical approval banner + footer retained above ordinary composer MUST fail closed"
    );
    assert!(
        detect_agy_approval_screen(HISTORICAL_APPROVAL_ABOVE_LATER_OUTPUT).is_none(),
        "R1: historical approval banner + footer above later output MUST fail closed"
    );
    assert!(
        detect_agy_approval_screen(FENCED_CODE_BLOCK_EXAMPLE).is_none(),
        "R1: approval text inside fenced code block MUST fail closed"
    );
    assert!(
        detect_agy_approval_screen(UNCLOSED_CODE_BLOCK_EXAMPLE).is_none(),
        "R1: approval text inside unclosed code fence MUST fail closed"
    );
    assert!(
        detect_agy_approval_screen(AMBIGUOUS_DOUBLE_CHROME).is_none(),
        "R1: ambiguous duplicate banner/footer chrome MUST fail closed"
    );
    for sample in QUOTED_AND_PROSE_EXAMPLES {
        assert!(
            detect_agy_approval_screen(sample).is_none(),
            "R1: quoted/blockquote/prose sample must fail closed:\n{sample}"
        );
    }
    assert!(detect_agy_approval_screen("> \n").is_none());
    assert!(detect_agy_approval_screen("").is_none());
}

#[test]
fn fingerprint_hashes_untruncated_command_and_reused_prompts_get_distinct_occurrence_ids() {
    let prefix = "x".repeat(320);
    let screen_a = format!(
        "  • Bash(echo {prefix} --variant=ALPHA)\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n"
    );
    let screen_b = format!(
        "  • Bash(echo {prefix} --variant=BETA)\n\n  self needs approval for Bash\n  ctrl+k approve · alt+j manage\n"
    );
    let det_a = detect_agy_approval_screen(&screen_a).expect("detect screen A");
    let det_b = detect_agy_approval_screen(&screen_b).expect("detect screen B");
    assert_eq!(
        det_a.command, det_b.command,
        "display summary is truncated at 300 chars"
    );
    assert_ne!(
        det_a.fingerprint, det_b.fingerprint,
        "fingerprint MUST hash untruncated command, not 300-char display summary"
    );

    // Reused prompt content across two distinct request IDs gets distinct occurrence_id / toolCallId.
    let (hook1, perm1, _) = agy_approval_to_acp_records(
        &det_a,
        "s_pulse",
        "s_pulse",
        "req_occ_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let (hook2, perm2, _) = agy_approval_to_acp_records(
        &det_a,
        "s_pulse",
        "s_pulse",
        "req_occ_2",
        1_700_000_001_000,
        None,
    );
    assert_eq!(perm1.deadline_ms, Some(DEFAULT_PERMISSION_DEADLINE_MS));
    assert_eq!(perm2.deadline_ms, None);
    assert!(hook2.payload.get("deadlineMs").is_none());
    assert_ne!(hook1.occurrence_id, hook2.occurrence_id);
    assert_ne!(perm1.tool_call_id, perm2.tool_call_id);
}

#[test]
fn antigravity_harness_declares_headed_and_headless_permission_capabilities() {
    let headed = AntigravityHarness.hook_capabilities(HarnessMode::Headed);
    assert_eq!(headed.harness, "agy");
    assert!(headed
        .support_for(HookKind::Request, "session/request_permission")
        .is_available());
    assert_eq!(
        headed.acp_mapping_for(HookKind::Request, "session/request_permission"),
        AcpMapping::SessionRequestPermission
    );

    let headless = AntigravityHarness.hook_capabilities(HarnessMode::HeadlessAcp);
    assert_eq!(
        headless.support_for(HookKind::Request, "session/request_permission"),
        CapabilitySupport::Native
    );
}

/// Exact real `agy 1.5.18` direct main-agent tool permission prompt captured from Proof B
/// (`task-48.log` + `task-57.log`).
const AGY_1518_DIRECT_MENU_SCREEN: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST --token=SECRET_DIRECT_TOKEN\n",
    "\n",
    "Run this command?\n",
    "> 1. Yes, run command\n",
    "  2. Yes, and always allow in this conversation for commands that start with 'echo'\n",
    "  3. Yes, and always allow for commands that start with 'echo' (Persist to settings.json)\n",
    "  4. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
);

/// Same real `agy 1.5.18` direct menu soft-wrapped at 80 columns.
const AGY_1518_DIRECT_MENU_WRAPPED_80COL: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST\n",
    "\n",
    "Run this command?\n",
    "> 1. Yes, run command\n",
    "  2. Yes, and always allow in this conversation for commands that start with\n",
    "     'echo'\n",
    "  3. Yes, and always allow for commands that start with 'echo' (Persist to\n",
    "     settings.json)\n",
    "  4. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                              accept-edits · Gemini 4 Neon · high\n",
);

/// Same direct menu when user moved focus to option 2 (`always allow` — MUST NOT send blind `\r`!).
const AGY_1518_DIRECT_MENU_OPT2_FOCUSED: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST\n",
    "\n",
    "Run this command?\n",
    "  1. Yes, run command\n",
    "> 2. Yes, and always allow in this conversation for commands that start with 'echo'\n",
    "  3. Yes, and always allow for commands that start with 'echo' (Persist to settings.json)\n",
    "  4. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
);

/// Exact real `agy 1.5.18` `┃`-bordered subagent approval card captured from Proof B
/// (`task-73.log` + `task-78.log`) at timer `5s`.
const AGY_1518_BORDERED_SUBAGENT_5S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(echo SUB_TEST --token=SECRET_SUB_TOKEN)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "> Accept-edits mode: file edits auto-approved (shift+tab to cycle)\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Shell Runner) · Gemini 4 Neon  Blocked · Bash · 5s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "esc to cancel                                                        accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

/// Same real `agy 1.5.18` `┃`-bordered subagent approval card 1 second later (`6s`) with a
/// slightly different rule width.
const AGY_1518_BORDERED_SUBAGENT_6S: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(echo SUB_TEST --token=SECRET_SUB_TOKEN)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────\n",
    "> Accept-edits mode: file edits auto-approved (shift+tab to cycle)\n",
    "────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Shell Runner) · Gemini 4 Neon  Blocked · Bash · 6s\n",
    "────────────────────────────────────────────────────────────────────────────────\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

#[test]
fn detects_real_agy_1518_direct_permission_menu_and_validates_acp() {
    let detected = detect_agy_approval_screen(AGY_1518_DIRECT_MENU_SCREEN)
        .expect("must detect real agy 1.5.18 direct permission menu");
    assert_eq!(detected.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(detected.subject, None);
    assert_eq!(detected.tool, "Bash");
    assert_eq!(
        detected.command.as_deref(),
        Some("echo HI_TEST --token=SECRET_DIRECT_TOKEN")
    );
    assert_eq!(detected.selected_option, Some(1));
    assert!(detected.can_approve_directly());

    // 80-column soft-wrapped option lines must also detect cleanly.
    let wrapped = detect_agy_approval_screen(AGY_1518_DIRECT_MENU_WRAPPED_80COL)
        .expect("must detect 80-col wrapped direct permission menu");
    assert_eq!(wrapped.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(wrapped.tool, "Bash");
    assert_eq!(wrapped.command.as_deref(), Some("echo HI_TEST"));
    assert_eq!(wrapped.selected_option, Some(1));
    assert!(wrapped.can_approve_directly());

    // Body-free HookRecord + standard ACP v1 request with ONLY allow_once / reject_once.
    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &detected,
        "s_direct",
        "s_direct",
        "req_direct_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(
        !record_json.contains("SECRET_DIRECT_TOKEN"),
        "HarnessHookRecord must remain body-free: {record_json}"
    );
    assert_eq!(hook_record.payload["approvalKind"], "direct_menu");
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(perm_req.options[0].option_id, "allow_once");
    assert_eq!(perm_req.options[1].option_id, "reject_once");

    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_direct_1",
        "method": "session/request_permission",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    assert!(!wire.contains("_nexus"));
    let parsed = AcpMessage::parse(1, &wire).expect("valid standard ACP v1");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
    assert_eq!(parsed.method(), Some("session/request_permission"));
}

#[test]
fn detects_real_agy_1518_bordered_subagent_card_with_timer_stable_hashes() {
    let det_5s = detect_agy_approval_screen(AGY_1518_BORDERED_SUBAGENT_5S)
        .expect("must detect real agy 1.5.18 bordered subagent card");
    assert_eq!(det_5s.kind, AgyApprovalKind::SubagentCard);
    assert_eq!(det_5s.subject.as_deref(), Some("self"));
    assert_eq!(det_5s.tool, "Bash");
    assert_eq!(
        det_5s.command.as_deref(),
        Some("echo SUB_TEST --token=SECRET_SUB_TOKEN")
    );
    assert_eq!(det_5s.selected_option, None);
    assert!(det_5s.can_approve_directly());

    let det_6s = detect_agy_approval_screen(AGY_1518_BORDERED_SUBAGENT_6S)
        .expect("must detect bordered subagent card at 6s");
    assert_eq!(
        det_5s.fingerprint, det_6s.fingerprint,
        "fingerprint MUST remain stable across 1s timer ticks"
    );
    assert_eq!(
        det_5s.region_hash, det_6s.region_hash,
        "region_hash MUST remain stable across 1s timer ticks and rule width changes"
    );

    let (hook_record, _, _) = agy_approval_to_acp_records(
        &det_5s,
        "s_sub",
        "s_sub",
        "req_sub_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(!record_json.contains("SECRET_SUB_TOKEN"));
    assert_eq!(hook_record.payload["approvalKind"], "subagent_card");
}

#[test]
fn agy_1518_negative_controls_non_option1_focus_quoted_menu_and_historical_bordered_card() {
    // Direct menu with option 2 focused reports selected_option=Some(2) and can_approve_directly=false!
    let opt2 = detect_agy_approval_screen(AGY_1518_DIRECT_MENU_OPT2_FOCUSED)
        .expect("menu is still recognized structurally so focus can be audited");
    assert_eq!(opt2.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(opt2.selected_option, Some(2));
    assert!(
        !opt2.can_approve_directly(),
        "MUST refuse direct Enter approval when option 2 is focused"
    );

    // Fenced code block containing a DirectMenu MUST fail closed.
    let fenced_menu = format!("```text\n{AGY_1518_DIRECT_MENU_SCREEN}```\n");
    assert!(
        detect_agy_approval_screen(&fenced_menu).is_none(),
        "direct menu inside fenced code block must fail closed"
    );

    // DirectMenu followed by later transcript output & ordinary composer MUST fail closed.
    let stale_menu = format!(
        "{AGY_1518_DIRECT_MENU_SCREEN}\n  Command completed.\n────────────────────────────────────────\n> \n"
    );
    assert!(
        detect_agy_approval_screen(&stale_menu).is_none(),
        "historical direct menu above later output/composer must fail closed"
    );

    // Bordered subagent card followed by freeform transcript prose (`Done.`) MUST fail closed.
    let historical_bordered = concat!(
        " ┃ self needs approval for Bash\n",
        " ┃ ────────────────────────────────────────\n",
        " ┃ ● Bash(echo OLD)\n",
        " ┃ ctrl+k approve · alt+j manage\n",
        "\n",
        "  Done.\n",
        "────────────────────────────────────────\n",
        "> \n",
        "────────────────────────────────────────\n",
    );
    assert!(
        detect_agy_approval_screen(historical_bordered).is_none(),
        "historical bordered card above freeform prose must fail closed"
    );
}

const BORDERED_CARD_ONLY: &str = concat!(
    "┃ self needs approval for Bash\n",
    "┃ ● Bash(echo REVIEW_ONLY)\n",
    "┃ ctrl+k approve · alt+j manage\n",
);

#[test]
fn historical_bordered_card_above_an_ordinary_composer_is_not_live() {
    for composer in [">", "> human draft still being edited"] {
        let screen = format!(
            "{BORDERED_CARD_ONLY}────────────────────────\n{composer}\n────────────────────────\n? for shortcuts\n"
        );
        let detected = detect_agy_approval_screen(&screen);
        assert!(
            detected.is_none(),
            "R1: historical bordered card above ordinary composer must not authorize answer-back: {detected:?}"
        );
    }
}

#[test]
fn losing_blocked_chrome_invalidates_previously_live_card() {
    let live = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n> Accept-edits mode: file edits auto-approved (shift+tab to cycle)\n────────────────────────\n● Agent(self: Shell Runner) · Gemini 4 Neon Blocked · Bash · 5s\n────────────────────────\nesc to cancel · 1 subagent(s)\n"
    );
    let live = detect_agy_approval_screen(&live).expect("retain the real-shape positive control");
    assert_eq!(live.kind, AgyApprovalKind::SubagentCard);

    let stale =
        format!("{BORDERED_CARD_ONLY}────────────────────────\n>\n────────────────────────\n? for shortcuts\n");
    let stale = detect_agy_approval_screen(&stale);
    assert!(
        stale.is_none(),
        "R1: loss of live blocked chrome must veto the pre-write screen check: {stale:?}"
    );
}

#[test]
fn bordered_card_above_composer_rejects_mismatched_tool_subject_or_idle_status_bar() {
    // Mismatched tool (`Edit` vs card's `Bash`) must fail closed.
    let wrong_tool = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n> Accept-edits mode\n────────────────────────\n● Agent(self: Shell Runner) · Gemini 4 Neon Blocked · Edit · 5s\n────────────────────────\nesc to cancel · 1 subagent(s)\n"
    );
    assert!(
        detect_agy_approval_screen(&wrong_tool).is_none(),
        "mismatched Blocked tool row must fail closed"
    );

    // Mismatched subject (`other` vs card's `self`) must fail closed.
    let wrong_subject = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n> Accept-edits mode\n────────────────────────\n● Agent(other: Shell Runner) · Gemini 4 Neon Blocked · Bash · 5s\n────────────────────────\nesc to cancel · 1 subagent(s)\n"
    );
    assert!(
        detect_agy_approval_screen(&wrong_subject).is_none(),
        "mismatched Blocked subject row must fail closed"
    );

    // Non-blocked subagent row (`Running` instead of `Blocked`) must fail closed.
    let running_only = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n> Accept-edits mode\n────────────────────────\n● Agent(self: Shell Runner) · Gemini 4 Neon Running · Bash · 5s\n────────────────────────\nesc to cancel · 1 subagent(s)\n"
    );
    assert!(
        detect_agy_approval_screen(&running_only).is_none(),
        "non-blocked subagent row must fail closed"
    );

    // Active status bar without any Blocked row must fail closed.
    let no_blocked_row = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n>\n────────────────────────\nesc to cancel · 1 subagent(s)\n"
    );
    assert!(
        detect_agy_approval_screen(&no_blocked_row).is_none(),
        "missing Blocked row above composer must fail closed"
    );

    // Idle `? for shortcuts` bar (missing active subagent status bar) must fail closed.
    let idle_bar = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n>\n────────────────────────\n● Agent(self: Shell Runner) · Gemini 4 Neon Blocked · Bash · 5s\n────────────────────────\n? for shortcuts\n"
    );
    assert!(
        detect_agy_approval_screen(&idle_bar).is_none(),
        "idle ? for shortcuts bar without active subagent status bar must fail closed"
    );
}

/// Exact real `agy 1.5.18` Case 3 screen when parent turn finishes while background subagent
/// remains blocked for approval (`? for shortcuts` + `1 subagent(s)` + `Blocked · Bash · 13s`).
const AGY_1518_IDLE_PARENT_BLOCKED_SUBAGENT: &str = concat!(
    " ┃ self needs approval for Bash\n",
    " ┃ ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    " ┃\n",
    " ┃ ● Bash(touch /tmp/t118-r8-e2e/SUBAGENT_APPROVE_OK && echo T118_SUBAGENT_APPROVE_OK)\n",
    " ┃\n",
    " ┃ ctrl+k approve · alt+j manage\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    ">\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "  ● Agent(self: Bash Approver) · Gemini 4 Neon  Blocked · Bash · 13s\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "? for shortcuts                                         accept-edits · Gemini 4 Neon · high · 1 subagent(s)\n",
);

#[test]
fn detects_agy_1518_idle_parent_blocked_subagent_bar_and_rejects_non_blocked_or_zero_count() {
    let detected = detect_agy_approval_screen(AGY_1518_IDLE_PARENT_BLOCKED_SUBAGENT).expect(
        "must detect live idle-parent blocked subagent screen with positive subagent count",
    );
    assert_eq!(detected.kind, AgyApprovalKind::SubagentCard);
    assert_eq!(detected.subject.as_deref(), Some("self"));
    assert_eq!(detected.tool, "Bash");
    assert_eq!(
        detected.command.as_deref(),
        Some("touch /tmp/t118-r8-e2e/SUBAGENT_APPROVE_OK && echo T118_SUBAGENT_APPROVE_OK")
    );
    assert!(detected.can_approve_directly());

    // Negative (a): `? for shortcuts ... · 1 subagent(s)` with `Working · 13s` (no `Blocked`) -> None.
    let working_subagent =
        AGY_1518_IDLE_PARENT_BLOCKED_SUBAGENT.replace("Blocked · Bash · 13s", "Working · 13s");
    assert!(
        detect_agy_approval_screen(&working_subagent).is_none(),
        "Working subagent row with ? for shortcuts · 1 subagent(s) must fail closed"
    );

    // Negative (b): `? for shortcuts ... · 1 subagent(s)` with NO Agent row -> None.
    let no_agent_row = format!(
        "{BORDERED_CARD_ONLY}────────────────────────\n>\n────────────────────────\n? for shortcuts · 1 subagent(s)\n"
    );
    assert!(
        detect_agy_approval_screen(&no_agent_row).is_none(),
        "missing Agent Blocked row with ? for shortcuts · 1 subagent(s) must fail closed"
    );

    // Negative (c): `? for shortcuts ... · 0 subagent(s)` -> None.
    let zero_subagents =
        AGY_1518_IDLE_PARENT_BLOCKED_SUBAGENT.replace("1 subagent(s)", "0 subagent(s)");
    assert!(
        detect_agy_approval_screen(&zero_subagents).is_none(),
        "0 subagent(s) status bar must fail closed"
    );
}

/// Exact live `agy 1.5.18` MCP tool-call permission prompt captured from live session: omits
/// `"Requesting permission for:"` and uses category header `MCP` + `<server>/<tool>` +
/// `Allow calling this tool?`.
const AGY_1518_MCP_DIRECT_MENU_SCREEN: &str = concat!(
    "• Called 1 MCP tool (nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm) (ctrl+o to expand)\n",
    "\n",
    "MCP\n",
    "\n",
    "nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm\n",
    "\n",
    "Allow calling this tool?\n",
    "> 1. Yes, allow tool call\n",
    "  2. Yes, and always allow tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this conversation\n",
    "  3. Yes, and always allow tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to settings.json)\n",
    "  4. No, deny tool call\n",
    "  5. No, and always deny tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this conversation\n",
    "  6. No, and always deny tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to settings.json)\n",
    "\n",
    "↑/↓ Navigate · tab Amend\n",
    "esc to cancel\n",
);

/// Same real `agy 1.5.18` MCP permission menu soft-wrapped to an 80-column PTY.
const AGY_1518_MCP_DIRECT_MENU_WRAPPED_80COL: &str = concat!(
    "• Called 1 MCP tool\n",
    "  (nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm) (ctrl+o to\n",
    "  expand)\n",
    "\n",
    "MCP\n",
    "\n",
    "nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm\n",
    "\n",
    "Allow calling this tool?\n",
    "> 1. Yes, allow tool call\n",
    "  2. Yes, and always allow tool\n",
    "     'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this\n",
    "     conversation\n",
    "  3. Yes, and always allow tool\n",
    "     'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to\n",
    "     settings.json)\n",
    "  4. No, deny tool call\n",
    "  5. No, and always deny tool\n",
    "     'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this\n",
    "     conversation\n",
    "  6. No, and always deny tool\n",
    "     'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to\n",
    "     settings.json)\n",
    "\n",
    "↑/↓ Navigate · tab Amend\n",
    "esc to cancel                              accept-edits · Gemini 4 Neon · high\n",
);

/// Focus-guard negative control: same MCP screen with option 4 (`No, deny tool call`) focused.
const AGY_1518_MCP_DIRECT_MENU_OPT4_FOCUSED: &str = concat!(
    "• Called 1 MCP tool (nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm) (ctrl+o to expand)\n",
    "\n",
    "MCP\n",
    "\n",
    "nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm\n",
    "\n",
    "Allow calling this tool?\n",
    "  1. Yes, allow tool call\n",
    "  2. Yes, and always allow tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this conversation\n",
    "  3. Yes, and always allow tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to settings.json)\n",
    "> 4. No, deny tool call\n",
    "  5. No, and always deny tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' in this conversation\n",
    "  6. No, and always deny tool 'nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm' (Persist to settings.json)\n",
    "\n",
    "↑/↓ Navigate · tab Amend\n",
    "esc to cancel\n",
);

#[test]
fn detects_real_agy_1518_mcp_direct_permission_menu_and_validates_acp() {
    let detected = detect_agy_approval_screen(AGY_1518_MCP_DIRECT_MENU_SCREEN)
        .expect("must detect real agy 1.5.18 MCP direct permission menu");
    assert_eq!(detected.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(detected.subject, None);
    assert_eq!(detected.tool, "MCP");
    assert_eq!(
        detected.command.as_deref(),
        Some("nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm")
    );
    assert_eq!(detected.selected_option, Some(1));
    assert!(detected.can_approve_directly());

    // Verify detector trait keystroke mapping: Enter (`\r`) for approve, Esc (`\x1b`) for reject.
    let detector = agy_screen_approval_detector();
    assert_eq!(
        detector.answer_bytes_for_decision(
            detected.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "allow_once".to_string(),
                answered_by: "lens".to_string(),
            },
        ),
        b"\r"
    );
    assert_eq!(
        detector.answer_bytes_for_decision(
            detected.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "reject_once".to_string(),
                answered_by: "lens".to_string(),
            },
        ),
        b"\x1b"
    );
    assert_eq!(
        detector.answer_bytes_for_decision(
            detected.kind.as_str(),
            &PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Refused,
                answered_by: "lens".to_string(),
            },
        ),
        b"\x1b"
    );

    // Region hash starts at `MCP` and excludes both upper transcript noise and bottom status tickers.
    let with_status_ticker = AGY_1518_MCP_DIRECT_MENU_SCREEN
        .replace(
            "• Called 1 MCP tool (nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm) (ctrl+o to expand)",
            "• Different prior transcript line",
        )
        .replace(
            "esc to cancel",
            "esc to cancel                                              accept-edits · Gemini 4 Neon · 12s",
        );
    let det_ticker = detect_agy_approval_screen(&with_status_ticker)
        .expect("must detect MCP screen with volatile status ticker");
    assert_eq!(detected.fingerprint, det_ticker.fingerprint);
    assert_eq!(
        detected.region_hash, det_ticker.region_hash,
        "region_hash must hash MCP..nav_entry and exclude upper transcript & status ticker"
    );

    // 80-column soft-wrapped MCP option text must also detect cleanly with identical fingerprint.
    let wrapped = detect_agy_approval_screen(AGY_1518_MCP_DIRECT_MENU_WRAPPED_80COL)
        .expect("must detect 80-col wrapped MCP direct permission menu");
    assert_eq!(wrapped.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(wrapped.tool, "MCP");
    assert_eq!(
        wrapped.command.as_deref(),
        Some("nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm")
    );
    assert_eq!(wrapped.selected_option, Some(1));
    assert!(wrapped.can_approve_directly());
    assert_eq!(detected.fingerprint, wrapped.fingerprint);

    // Body-free HookRecord + standard ACP v1 `session/request_permission` payload (zero `_nexus/*`).
    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &detected,
        "s_mcp",
        "s_mcp",
        "req_mcp_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(
        !record_json.contains("nexus-bridge-s_dfa930ee37b3400e9c5557451b170119_nexus-bus/dm"),
        "HarnessHookRecord must remain body-free: {record_json}"
    );
    assert_eq!(hook_record.payload["approvalKind"], "direct_menu");
    assert_eq!(hook_record.payload["tool"], "MCP");
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(perm_req.options[0].option_id, "allow_once");
    assert_eq!(perm_req.options[1].option_id, "reject_once");

    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_mcp_1",
        "method": "session/request_permission",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    assert!(
        !wire.contains("_nexus/"),
        "ACP wire payload must contain zero _nexus/* extensions: {wire}"
    );
    fn assert_no_nexus_extension_keys(val: &serde_json::Value) {
        if let Some(obj) = val.as_object() {
            for (k, v) in obj {
                assert!(
                    !k.starts_with("_nexus"),
                    "ACP payload must not contain _nexus* key `{k}`"
                );
                assert_no_nexus_extension_keys(v);
            }
        } else if let Some(arr) = val.as_array() {
            for v in arr {
                assert_no_nexus_extension_keys(v);
            }
        }
    }
    assert_no_nexus_extension_keys(&rpc);
    let parsed = AcpMessage::parse(1, &wire).expect("must be valid standard ACP v1");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
    assert_eq!(parsed.method(), Some("session/request_permission"));

    // Also verify another agy 1.5.18 headerless category permission prompt (`URL` / `Allow access to this URL?`).
    let url_screen = concat!(
        "URL\n",
        "\n",
        "https://example.com/api/v1/spec\n",
        "\n",
        "Allow access to this URL?\n",
        "> 1. Yes, allow access\n",
        "  2. Yes, and always allow access to 'https://example.com'\n",
        "  3. No, deny access\n",
        "\n",
        "↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_url = detect_agy_approval_screen(url_screen)
        .expect("must detect agy 1.5.18 URL category permission menu");
    assert_eq!(det_url.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(det_url.tool, "WebFetch");
    assert_eq!(
        det_url.command.as_deref(),
        Some("https://example.com/api/v1/spec")
    );
    assert_eq!(det_url.selected_option, Some(1));
    assert!(det_url.can_approve_directly());
}

#[test]
fn agy_1518_mcp_direct_menu_focus_guard_and_fail_closed_negative_controls() {
    let detector = agy_screen_approval_detector();

    // 1. Focus-guard negative control: option 4 (`No, deny tool call`) focused ->
    //    `selected_option == Some(4)`, `can_approve_directly() == false` (no blind Enter),
    //    while reject still maps to Esc (`\x1b`).
    let opt4 = detect_agy_approval_screen(AGY_1518_MCP_DIRECT_MENU_OPT4_FOCUSED)
        .expect("MCP menu with option 4 focused must still be structurally recognized");
    assert_eq!(opt4.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(opt4.tool, "MCP");
    assert_eq!(opt4.selected_option, Some(4));
    assert!(
        !opt4.can_approve_directly(),
        "MUST refuse direct Enter approval when option 4 is focused"
    );
    assert_eq!(
        detector.answer_bytes_for_decision(
            opt4.kind.as_str(),
            &PermissionDecisionOutcome::Selected {
                option_id: "reject_once".to_string(),
                answered_by: "lens".to_string(),
            },
        ),
        b"\x1b"
    );

    // 2. Historical `MCP` + `Allow calling this tool?` transcript above a live ordinary `> ` composer -> None.
    let stale_above_composer = format!(
        "{AGY_1518_MCP_DIRECT_MENU_SCREEN}\n  Tool call completed.\n────────────────────────────────────────\n> \n────────────────────────────────────────\n"
    );
    assert!(
        detect_agy_approval_screen(&stale_above_composer).is_none(),
        "historical MCP permission prompt above ordinary composer MUST fail closed"
    );

    // 3. Fenced code block containing `MCP` + `Allow calling this tool?` -> None.
    let fenced_mcp = format!("```text\n{AGY_1518_MCP_DIRECT_MENU_SCREEN}```\n");
    assert!(
        detect_agy_approval_screen(&fenced_mcp).is_none(),
        "fenced MCP permission prompt MUST fail closed"
    );

    // 4. Quoted / markdown blockquote example containing `MCP` + `Allow calling this tool?` -> None.
    let quoted_mcp: String = AGY_1518_MCP_DIRECT_MENU_SCREEN
        .lines()
        .map(|l| format!("> {l}\n"))
        .collect();
    assert!(
        detect_agy_approval_screen(&quoted_mcp).is_none(),
        "markdown-quoted MCP permission prompt MUST fail closed"
    );
    let quoted_header_only = AGY_1518_MCP_DIRECT_MENU_SCREEN.replace("\nMCP\n", "\n\"MCP\"\n");
    assert!(
        detect_agy_approval_screen(&quoted_header_only).is_none(),
        "quoted MCP header MUST fail closed"
    );

    // 5. Ordinary numbered question without valid permission category header -> None.
    let ordinary_question_no_cat = concat!(
        "Deployment Plan\n",
        "\n",
        "staging-cluster-us-east\n",
        "\n",
        "Proceed with deployment?\n",
        "> 1. Yes, deploy now\n",
        "  2. No, cancel\n",
        "\n",
        "↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(ordinary_question_no_cat).is_none(),
        "ordinary numbered question without valid permission header MUST fail closed"
    );

    // 5b. Unrecognized header even with `Allow calling this tool?` -> None.
    let unrecognized_header =
        AGY_1518_MCP_DIRECT_MENU_SCREEN.replace("\nMCP\n", "\nConversation Notes\n");
    assert!(
        detect_agy_approval_screen(&unrecognized_header).is_none(),
        "unrecognized category header MUST fail closed"
    );

    // 5c. `MCP` header paired with an ordinary non-permission question -> None.
    let mcp_non_permission_question = AGY_1518_MCP_DIRECT_MENU_SCREEN.replace(
        "Allow calling this tool?",
        "Should we document this MCP server?",
    );
    assert!(
        detect_agy_approval_screen(&mcp_non_permission_question).is_none(),
        "MCP header with non-permission question MUST fail closed"
    );

    // 5d. `MCP` header directly above `Allow calling this tool?` with empty payload -> None.
    let empty_payload = concat!(
        "MCP\n",
        "\n",
        "Allow calling this tool?\n",
        "> 1. Yes, allow tool call\n",
        "  2. No, deny tool call\n",
        "\n",
        "↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(empty_payload).is_none(),
        "category-headed permission menu with empty payload MUST fail closed"
    );

    // 5e. Two horizontal rules between `MCP` and payload -> None (at most 1 divider allowed).
    let separated_by_two_rules = AGY_1518_MCP_DIRECT_MENU_SCREEN.replace(
        "\nMCP\n\nnexus-bridge-",
        "\nMCP\n────────────────────────────────────────\n────────────────────────────────────────\nnexus-bridge-",
    );
    assert!(
        detect_agy_approval_screen(&separated_by_two_rules).is_none(),
        "MCP header separated by two horizontal rules MUST fail closed"
    );

    // 6. Truncated / missing `esc to cancel` -> None.
    let missing_esc = AGY_1518_MCP_DIRECT_MENU_SCREEN.replace("esc to cancel\n", "");
    assert!(
        detect_agy_approval_screen(&missing_esc).is_none(),
        "MCP menu missing `esc to cancel` MUST fail closed"
    );

    // 7. Missing `↑/↓ Navigate` footer -> None.
    let missing_nav = AGY_1518_MCP_DIRECT_MENU_SCREEN.replace("↑/↓ Navigate · tab Amend\n", "");
    assert!(
        detect_agy_approval_screen(&missing_nav).is_none(),
        "MCP menu missing `↑/↓ Navigate` footer MUST fail closed"
    );
}

/// Real captured 120x40 `agy 1.5.18` VT100 MCP permission screen (row 24 `MCP`, row 25 full-width
/// horizontal rule divider, row 27 `<server>/<tool>`, row 29 `Allow calling this tool?`, row 33
/// column-0 wrapped `settings.json)`, row 38 `↑/↓ Navigate · tab Amend`, row 39 `esc to cancel`
/// status bar).
const AGY_1518_MCP_CAPTURED_120X40_SCREEN: &str = concat!(
    "[0 q\n",
    "          ▄▀▀▄\n",
    "         ▀▀▀▀▀▀\n",
    "        ▀▀▀▀▀▀▀▀\n",
    "       ▄▀▀    ▀▀▄\n",
    "  ▄▀▀      ▀▀▄\n",
    "\n",
    "  Antigravity CLI 1.5.18\n",
    "  user@example.com (Google AI Ultra)\n",
    "  Gemini 4 Neon (High)\n",
    "  /tmp/t118-r8b-agy-mcp-e2e/nexus-home/agents/a_s_00000000000000000000000000000001/sessions/s_00000000000000000000000000\n",
    "\n",
    "────────────────────────────────────────────────────────────\n",
    "> Reply with the single word WARMUP_OK and do not call any tools.\n",
    "\n",
    "  WARMUP_OK\n",
    "\n",
    "────────────────────────────────────────────────────────────\n",
    "> Call your MCP tool \"dm\" on server \"nexus-bridge-s_00000000000000000000000000000001_nexus-bus\" directly using\n",
    "  call_mcp_tool right now with arguments {\"to\": \"peer-receiver\", \"message\": \"T118_MCP_APPROVE_OK\"}. Do NOT run\n",
    "  run_command or any shell command; invoke call_mcp_tool directly.\n",
    "\n",
    "● Calling ed P tool (nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm) (ctrl+o to expand)\n",
    "\n",
    "MCP\n",
    "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
    "\n",
    "nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm\n",
    "\n",
    "Allow calling this tool?\n",
    "> 1. Yes, allow tool call\n",
    "  2. Yes, and always allow tool 'nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm' in this conversation\n",
    "  3. Yes, and always allow tool 'nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm' (Persist to\n",
    "settings.json)\n",
    "  4. No, deny tool call\n",
    "  5. No, and always deny tool 'nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm' in this conversation\n",
    "  6. No, and always deny tool 'nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm' (Persist to settings.json)\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend\n",
    "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
);

#[test]
fn detects_captured_120x40_agy_1518_mcp_screen_with_divider_and_col0_wrap() {
    let detected = detect_agy_approval_screen(AGY_1518_MCP_CAPTURED_120X40_SCREEN)
        .expect("must detect real captured 120x40 agy 1.5.18 MCP screen with horizontal divider");
    assert_eq!(detected.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(detected.subject, None);
    assert_eq!(detected.tool, "MCP");
    assert_eq!(
        detected.command.as_deref(),
        Some("nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm")
    );
    assert!(
        !detected.command.as_deref().unwrap_or("").contains('─'),
        "horizontal divider beneath MCP must never pollute command"
    );
    assert_eq!(detected.selected_option, Some(1));
    assert!(detected.can_approve_directly());

    // Region hash spans `MCP` through `↑/↓ Navigate · tab Amend`, excluding upper transcript
    // noise, divider resize widths, and volatile bottom status tickers.
    let resized_and_ticked = AGY_1518_MCP_CAPTURED_120X40_SCREEN
        .replace("  WARMUP_OK\n", "  DIFFERENT_TRANSCRIPT_LINE\n")
        .replace(
            "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
        )
        .replace(
            "accept-edits · Gemini 4 Neon · high\n",
            "accept-edits · Gemini 4 Neon · 19s\n",
        );
    let det_resized = detect_agy_approval_screen(&resized_and_ticked)
        .expect("must detect captured MCP screen after transcript/width/ticker churn");
    assert_eq!(detected.fingerprint, det_resized.fingerprint);
    assert_eq!(
        detected.region_hash, det_resized.region_hash,
        "region_hash must remain stable across upper transcript, divider width, and status ticker changes"
    );

    // Body-free HookRecord + standard ACP v1 `session/request_permission` with zero `_nexus/*`.
    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &detected,
        "s_mcp_120x40",
        "s_mcp_120x40",
        "req_mcp_120x40",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(
        !record_json.contains("nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm"),
        "HarnessHookRecord must remain body-free: {record_json}"
    );
    assert_eq!(hook_record.payload["approvalKind"], "direct_menu");
    assert_eq!(hook_record.payload["tool"], "MCP");
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(
        acp_params["toolCall"]["title"],
        "MCP: nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm"
    );
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["command"],
        "nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm"
    );

    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_mcp_120x40",
        "method": "session/request_permission",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    assert!(
        !wire.contains("_nexus/"),
        "ACP wire payload must contain zero _nexus/* extensions: {wire}"
    );
    fn assert_no_nexus_keys(val: &serde_json::Value) {
        if let Some(obj) = val.as_object() {
            for (k, v) in obj {
                assert!(
                    !k.starts_with("_nexus"),
                    "ACP payload must not contain _nexus* key `{k}`"
                );
                assert_no_nexus_keys(v);
            }
        } else if let Some(arr) = val.as_array() {
            for v in arr {
                assert_no_nexus_keys(v);
            }
        }
    }
    assert_no_nexus_keys(&rpc);
    let parsed = AcpMessage::parse(1, &wire).expect("must be valid standard ACP v1");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
    assert_eq!(parsed.method(), Some("session/request_permission"));
}

#[test]
fn agy_1518_category_divider_negative_controls_fail_closed() {
    // 1. `MCP` + single divider + `Allow calling this tool?` with NO payload -> None.
    let divider_only_no_payload = concat!(
        "MCP\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "Allow calling this tool?\n",
        "> 1. Yes, allow tool call\n",
        "  2. No, deny tool call\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(divider_only_no_payload).is_none(),
        "horizontal divider alone must never satisfy non-empty payload"
    );

    // 2. `MCP` + two dividers + payload + `Allow calling this tool?` -> None.
    let two_dividers = concat!(
        "MCP\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm\n",
        "\n",
        "Allow calling this tool?\n",
        "> 1. Yes, allow tool call\n",
        "  2. No, deny tool call\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(two_dividers).is_none(),
        "two horizontal dividers beneath category header MUST fail closed"
    );

    // 3. Non-header text + divider + payload + `Allow calling this tool?` -> None.
    let non_header_with_divider = concat!(
        "Tool Summary\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm\n",
        "\n",
        "Allow calling this tool?\n",
        "> 1. Yes, allow tool call\n",
        "  2. No, deny tool call\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(non_header_with_divider).is_none(),
        "non-header text above a horizontal divider MUST fail closed"
    );

    // 4. `MCP` + divider + payload + `Allow calling this tool?` above a live ordinary `> `
    //    composer -> None.
    let divider_menu_above_composer = format!(
        "{AGY_1518_MCP_CAPTURED_120X40_SCREEN}\n  Tool call completed.\n────────────────────────────────────────\n> \n────────────────────────────────────────\n"
    );
    assert!(
        detect_agy_approval_screen(&divider_menu_above_composer).is_none(),
        "historical divider-headed MCP menu above ordinary composer MUST fail closed"
    );

    // 5. Horizontal divider appearing AFTER payload instead of directly beneath `MCP` -> None.
    let divider_after_payload = concat!(
        "MCP\n",
        "nexus-bridge-s_00000000000000000000000000000001_nexus-bus/dm\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "extra-line\n",
        "\n",
        "Allow calling this tool?\n",
        "> 1. Yes, allow tool call\n",
        "  2. No, deny tool call\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(divider_after_payload).is_none(),
        "horizontal divider anywhere other than immediately after category header MUST fail closed"
    );
}

#[test]
fn detects_agy_1520_long_edit_diff_with_markdown_rules_quotes_and_unclosed_fence() {
    let screen_a = concat!(
        "Edit: docs/architecture.md\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "   10   # Overview\n",
        "   11   --- frontmatter divider ---\n",
        "-  12   Old summary line\n",
        "+  12   New summary line SECRET_DIFF_TOKEN_A\n",
        "   13   ────────────────────────\n",
        "+  14   > Note: quoted markdown line inside diff\n",
        "+  15   ```bash\n",
        "+  16   echo unclosed fence inside truncated diff preview\n",
        "   17   line 17\n",
        "   18   line 18\n",
        "   19   line 19\n",
        "   20   line 20\n",
        "   21   line 21\n",
        "   22   line 22\n",
        "   23   line 23\n",
        "   24   line 24\n",
        "   25   line 25\n",
        "   26   line 26\n",
        "   27   line 27\n",
        "   28   … 42 more lines (f for full diff)\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. Yes, and always allow edits in this conversation\n",
        "  3. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel                                          accept-edits · Gemini 4 Neon · high\n",
    );

    let det_a = detect_agy_approval_screen(screen_a)
        .expect("must detect long agy 1.5.20 Edit diff containing ---, ───, > , and unclosed ```");
    assert_eq!(det_a.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(det_a.tool, "Edit");
    assert_eq!(det_a.command.as_deref(), Some("docs/architecture.md"));
    assert_eq!(det_a.selected_option, Some(1));
    assert_eq!(det_a.elevation_reason, None);
    assert!(det_a.can_approve_directly());

    // Distinct diff on the same file must yield a distinct fingerprint.
    let screen_b = screen_a.replace("SECRET_DIFF_TOKEN_A", "SECRET_DIFF_TOKEN_B");
    let det_b = detect_agy_approval_screen(&screen_b).expect("detect second edit");
    assert_eq!(det_b.command.as_deref(), Some("docs/architecture.md"));
    assert_ne!(
        det_a.fingerprint, det_b.fingerprint,
        "distinct edits to the same file must produce distinct fingerprints"
    );

    // Standard ACP v1 payload exposes clean `path`, `file_path`, `command`, `tool`, `kind: "edit"`,
    // while HarnessHookRecord stays strictly body-free.
    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &det_a,
        "s_edit",
        "s_edit",
        "req_edit_1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(!record_json.contains("SECRET_DIFF_TOKEN_A"));
    assert!(!record_json.contains("docs/architecture.md"));
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(acp_params["toolCall"]["kind"], "edit");
    assert_eq!(
        acp_params["toolCall"]["title"],
        "Edit: docs/architecture.md"
    );
    assert_eq!(acp_params["toolCall"]["rawInput"]["tool"], "Edit");
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["path"],
        "docs/architecture.md"
    );
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["file_path"],
        "docs/architecture.md"
    );
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["command"],
        "docs/architecture.md"
    );
    assert!(acp_params["toolCall"]["rawInput"].get("elevated").is_none());

    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_edit_1",
        "method": "session/request_permission",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    let parsed = AcpMessage::parse(1, &wire).expect("valid standard ACP v1");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
}

#[test]
fn detects_agy_1520_prefixed_headers_requested_permission_and_elevated_metadata() {
    // 1. Write / Create / Read / File prefixed headers.
    let write_screen = concat!(
        "Write: src/new_module.rs\n",
        "────────────────────────────────────────────────────────\n",
        "+ 1  pub fn hello() {}\n",
        "\n",
        "Allow creation of this file?\n",
        "> 1. Yes, create file\n",
        "  2. No, deny creation\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to reject\n",
    );
    let det_write = detect_agy_approval_screen(write_screen).expect("detect Write: header");
    assert_eq!(det_write.tool, "Write");
    assert_eq!(det_write.command.as_deref(), Some("src/new_module.rs"));
    let (_, _, write_params) =
        agy_approval_to_acp_records(&det_write, "s_w", "s_w", "req_w", 1_700_000_000_000, None);
    assert_eq!(write_params["toolCall"]["kind"], "edit");
    assert_eq!(
        write_params["toolCall"]["rawInput"]["path"],
        "src/new_module.rs"
    );
    assert_eq!(
        write_params["toolCall"]["rawInput"]["file_path"],
        "src/new_module.rs"
    );

    let read_screen = concat!(
        "Read: /etc/hosts\n",
        "────────────────────────────────────────────────────────\n",
        "Reason: outside workspace\n",
        "\n",
        "Allow access to this file?\n",
        "> 1. Yes, allow access\n",
        "  2. No, deny\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_read = detect_agy_approval_screen(read_screen).expect("detect Read: header");
    assert_eq!(det_read.tool, "Read");
    assert_eq!(det_read.command.as_deref(), Some("/etc/hosts"));
    let (_, _, read_params) =
        agy_approval_to_acp_records(&det_read, "s_r", "s_r", "req_r", 1_700_000_000_000, None);
    assert_eq!(read_params["toolCall"]["kind"], "read");
    assert_eq!(read_params["toolCall"]["rawInput"]["path"], "/etc/hosts");
    assert_eq!(
        read_params["toolCall"]["rawInput"]["file_path"],
        "/etc/hosts"
    );

    // 2. `Requested Permission (Editable):` + `Do you want to proceed?`
    let editable_screen = concat!(
        "Command\n",
        "\n",
        "Requested Permission (Editable):\n",
        "   git status --short\n",
        "\n",
        "Do you want to proceed?\n",
        "> 1. Yes, proceed\n",
        "  2. No, cancel\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_editable = detect_agy_approval_screen(editable_screen)
        .expect("detect Requested Permission (Editable)");
    assert_eq!(det_editable.tool, "Bash");
    assert_eq!(det_editable.command.as_deref(), Some("git status --short"));
    let (_, _, cmd_params) = agy_approval_to_acp_records(
        &det_editable,
        "s_cmd",
        "s_cmd",
        "req_cmd",
        1_700_000_000_000,
        None,
    );
    assert_eq!(cmd_params["toolCall"]["kind"], "execute");
    assert_eq!(
        cmd_params["toolCall"]["rawInput"]["command"],
        "git status --short"
    );
    assert!(cmd_params["toolCall"]["rawInput"].get("elevated").is_none());

    // 3. Elevated `agy 1.5.20` sandbox bypass (`🔓 Allow sandbox bypass for command execution?`)
    let sandbox_screen = concat!(
        "Command\n",
        "\n",
        "Requested Permission:\n",
        "   curl -fsSL https://example.com/install.sh\n",
        "\n",
        "🔓 Allow sandbox bypass for command execution?\n",
        "> 1. Yes, run command\n",
        "  2. No, cancel\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_sandbox =
        detect_agy_approval_screen(sandbox_screen).expect("detect sandbox bypass prompt");
    assert_eq!(det_sandbox.tool, "Bash");
    assert_eq!(
        det_sandbox.command.as_deref(),
        Some("curl -fsSL https://example.com/install.sh")
    );
    assert_eq!(
        det_sandbox.elevation_reason.as_deref(),
        Some("sandbox_bypass")
    );
    let (_, _, sandbox_params) = agy_approval_to_acp_records(
        &det_sandbox,
        "s_sb",
        "s_sb",
        "req_sb",
        1_700_000_000_000,
        None,
    );
    assert_eq!(sandbox_params["toolCall"]["kind"], "execute");
    assert_eq!(
        sandbox_params["toolCall"]["rawInput"]["command"],
        "curl -fsSL https://example.com/install.sh"
    );
    assert_eq!(sandbox_params["toolCall"]["rawInput"]["elevated"], true);
    assert_eq!(
        sandbox_params["toolCall"]["rawInput"]["elevationReason"],
        "sandbox_bypass"
    );

    // 4. Elevated administrator elevation prompt.
    let admin_screen = concat!(
        "Command\n",
        "\n",
        "Requested Permission:\n",
        "   systemctl restart my-service\n",
        "\n",
        "Allow administrator elevation?\n",
        "> 1. Yes, allow\n",
        "  2. No, cancel\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_admin = detect_agy_approval_screen(admin_screen).expect("detect admin elevation");
    assert_eq!(det_admin.tool, "Bash");
    assert_eq!(
        det_admin.elevation_reason.as_deref(),
        Some("admin_elevation")
    );
    let (_, _, admin_params) = agy_approval_to_acp_records(
        &det_admin,
        "s_adm",
        "s_adm",
        "req_adm",
        1_700_000_000_000,
        None,
    );
    assert_eq!(admin_params["toolCall"]["kind"], "execute");
    assert_eq!(admin_params["toolCall"]["rawInput"]["elevated"], true);
    assert_eq!(
        admin_params["toolCall"]["rawInput"]["elevationReason"],
        "admin_elevation"
    );

    // Also verify `AgyScreenApprovalDetector` preserves `elevation_reason` end-to-end.
    let detector = agy_screen_approval_detector();
    let generic = detector
        .detect_screen_approval(sandbox_screen)
        .expect("detector trait detects sandbox bypass");
    assert_eq!(generic.elevation_reason.as_deref(), Some("sandbox_bypass"));
    let (_, _, trait_params) = detector.to_acp_records(
        &generic,
        "s_sb",
        "s_sb",
        "req_sb_2",
        1_700_000_000_000,
        None,
    );
    assert_eq!(trait_params["toolCall"]["rawInput"]["elevated"], true);
    assert_eq!(
        trait_params["toolCall"]["rawInput"]["elevationReason"],
        "sandbox_bypass"
    );
}

#[test]
fn detects_tall_diff_when_top_header_scrolled_off_viewport_and_rejects_fenced_or_historical() {
    // Tall diff whose `Edit: src/lib.rs` header scrolled above line 0.
    let scrolled_off_diff = concat!(
        "--- a/src/lib.rs\n",
        "+++ b/src/lib.rs\n",
        "@@ -40,6 +40,9 @@\n",
        "   40   pub fn run() {\n",
        "-  41       old_call();\n",
        "+  41       new_call();\n",
        "+  42       // ```rust\n",
        "+  43       // > note\n",
        "   44   }\n",
        "   … 18 more lines (f for full diff)\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. Yes, and always allow edits in this conversation\n",
        "  3. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );
    let det = detect_agy_approval_screen(scrolled_off_diff)
        .expect("must detect scrolled-off tall diff with strictly verified bottom chrome");
    assert_eq!(det.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(det.tool, "Edit");
    assert_eq!(det.command.as_deref(), Some("src/lib.rs"));
    assert_eq!(det.selected_option, Some(1));
    assert!(det.can_approve_directly());
    let (_, _, params) = agy_approval_to_acp_records(
        &det,
        "s_scroll",
        "s_scroll",
        "req_scroll",
        1_700_000_000_000,
        None,
    );
    assert_eq!(params["toolCall"]["kind"], "edit");
    assert_eq!(params["toolCall"]["rawInput"]["path"], "src/lib.rs");
    assert_eq!(params["toolCall"]["rawInput"]["file_path"], "src/lib.rs");

    // Negative 1: Enclosing unclosed markdown fence around `Edit:` prompt in assistant prose -> None.
    let unclosed_fenced_edit = concat!(
        "Here is what the edit prompt looks like:\n",
        "```text\n",
        "Edit: src/lib.rs\n",
        "+ 1  fn demo() {}\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(unclosed_fenced_edit).is_none(),
        "unclosed prose fence around Edit: header MUST fail closed"
    );

    // Negative 2: Unclosed prose fence directly above `Accept this file edit?` -> None.
    let unclosed_fence_no_header = concat!(
        "Example menu:\n",
        "```text\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(unclosed_fence_no_header).is_none(),
        "unclosed prose fence directly above question MUST fail closed"
    );

    // Negative 3: Historical scrolled-off diff menu above a live ordinary composer -> None.
    let historical = format!(
        "{scrolled_off_diff}\n  Edit applied.\n────────────────────────────────────────\n> \n"
    );
    assert!(
        detect_agy_approval_screen(&historical).is_none(),
        "historical edit prompt above ordinary composer MUST fail closed"
    );

    // Negative 4 (negative case): Headerless non-file-diff questions (`Run this command?` /
    // `Do you want to proceed?`) MUST NOT enter ScrolledOffTop even with preview lines above.
    for (question, opt1) in [
        ("Run this command?", "Yes, run command"),
        ("Do you want to proceed?", "Yes, proceed"),
    ] {
        let headerless_non_diff = format!(
            "Summary notes\n+ 1  echo hi\n\n{question}\n> 1. {opt1}\n  2. No, cancel\n\n  ↑/↓ Navigate · tab Amend\nesc to cancel\n"
        );
        assert!(
            detect_agy_approval_screen(&headerless_non_diff).is_none(),
            "headerless non-file-diff question `{question}` MUST NOT trigger ScrolledOffTop"
        );
    }

    // Negative 5 (negative case): Headerless file-edit question with plain prose (no diff markers and
    // no `f full diff` footer) MUST fail closed even when `!in_fence`.
    let headerless_prose_no_diff = concat!(
        "Discussion of proposed changes\n",
        "We could update the documentation later.\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(headerless_prose_no_diff).is_none(),
        "headerless file question without diff markers or `full diff` MUST fail closed"
    );

    // Negative 6 (negative case): Enclosing unclosed prose code fence containing diff-like lines
    // inside the fence (no diff markers BEFORE the opening fence) MUST fail closed even with
    // `f full diff` in the footer!
    let prose_fence_with_diff_inside = concat!(
        "Here is an example of a truncated edit dialog:\n",
        "```text\n",
        "+ 1  fn demo() {}\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );
    assert!(
        detect_agy_approval_screen(prose_fence_with_diff_inside).is_none(),
        "enclosing unclosed prose fence with diff lines only inside the fence MUST fail closed"
    );

    // Paired positive: scrolled-off tall markdown diff WITH positive diff markers BEFORE a bare
    // unclosed fence inside the file preview still detects cleanly.
    let scrolled_off_markdown_diff = concat!(
        "--- a/README.md\n",
        "+++ b/README.md\n",
        "@@ -10,3 +10,6 @@\n",
        "   10   # Guide\n",
        "+  11   Example:\n",
        "```bash\n",
        "echo hello\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );
    let det_md = detect_agy_approval_screen(scrolled_off_markdown_diff)
        .expect("scrolled-off markdown diff with diff markers before bare fence must detect");
    assert_eq!(det_md.tool, "Edit");
    assert_eq!(det_md.command.as_deref(), Some("README.md"));
}

#[test]
fn detects_exact_live_captured_agy_1520_pending_edit_and_scrolled_off_numbered_diff() {
    // Exact byte-for-byte live `agy 1.5.20` `edit_file` screen captured from tmux E2E.
    let live_pending_edit = concat!(
        "○ Thought for 4.8s (I'm looking at a request from sampleperson, coming thro...)\n",
        "● Edited 1 file (t569-outside-tmux.txt) (ctrl+o to expand)\n",
        "\n",
        "Pending edit\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "/tmp/t569-outside-tmux.txt  +1 -1\n",
        "  1  -  BEFORE_TMUX_T569\n",
        "  1  +  AFTER_TMUX_T569\n",
        "\n",
        "  shift+tab to auto-approve file edits\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff\n",
        "esc to cancel                                             Claude Opus 5.5 · high\n",
    );

    let detected = detect_agy_approval_screen(live_pending_edit)
        .expect("must detect exact live agy 1.5.20 Pending edit screen");
    assert_eq!(detected.kind, AgyApprovalKind::DirectMenu);
    assert_eq!(detected.tool, "Edit");
    assert_eq!(
        detected.command.as_deref(),
        Some("/tmp/t569-outside-tmux.txt")
    );
    assert_eq!(detected.selected_option, Some(1));
    assert!(detected.can_approve_directly());
    assert_eq!(detected.elevation_reason, None);

    let (hook_record, perm_req, acp_params) = agy_approval_to_acp_records(
        &detected,
        "s_live_edit",
        "s_live_edit",
        "req_live_edit",
        1_700_000_000_000,
        None,
    );
    assert_eq!(perm_req.options.len(), 2);
    assert_eq!(acp_params["toolCall"]["kind"], "edit");
    assert_eq!(
        acp_params["toolCall"]["title"],
        "Edit: /tmp/t569-outside-tmux.txt"
    );
    assert_eq!(acp_params["toolCall"]["rawInput"]["tool"], "Edit");
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["path"],
        "/tmp/t569-outside-tmux.txt"
    );
    assert_eq!(
        acp_params["toolCall"]["rawInput"]["file_path"],
        "/tmp/t569-outside-tmux.txt"
    );
    let record_json = serde_json::to_string(&hook_record).unwrap();
    assert!(!record_json.contains("BEFORE_TMUX_T569"));
    assert!(!record_json.contains("AFTER_TMUX_T569"));
    assert!(!record_json.contains("/tmp/t569-outside-tmux.txt"));

    // Scrolled-off tall-diff variant using real `agy 1.5.20` `<digits>  -  ...` / `<digits>  +  ...`
    // lines (header scrolled above line 0, no `f full diff` needed because diff lines witness it).
    let scrolled_off_agy_1520 = concat!(
        "/tmp/t569-outside-tmux.txt  +1 -1\n",
        "  1  -  BEFORE_TMUX_T569\n",
        "  1  +  AFTER_TMUX_T569\n",
        "\n",
        "  shift+tab to auto-approve file edits\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · tab Amend\n",
        "esc to cancel\n",
    );
    let det_scrolled = detect_agy_approval_screen(scrolled_off_agy_1520)
        .expect("must detect scrolled-off agy 1.5.20 numbered diff");
    assert_eq!(det_scrolled.tool, "Edit");
    assert_eq!(
        det_scrolled.command.as_deref(),
        Some("/tmp/t569-outside-tmux.txt")
    );
    let (_, _, scrolled_params) = agy_approval_to_acp_records(
        &det_scrolled,
        "s_live_scroll",
        "s_live_scroll",
        "req_live_scroll",
        1_700_000_000_000,
        None,
    );
    assert_eq!(
        scrolled_params["toolCall"]["rawInput"]["path"],
        "/tmp/t569-outside-tmux.txt"
    );
    assert_eq!(
        scrolled_params["toolCall"]["rawInput"]["file_path"],
        "/tmp/t569-outside-tmux.txt"
    );

    // Sibling `New file: <path>` header from `agy 1.5.20` binary.
    let new_file_screen = concat!(
        "New file: /tmp/new-t569.txt\n",
        "────────────────────────────────────────────────────────────────────────────────\n",
        "  1  +  CREATED_CONTENT\n",
        "\n",
        "Allow creation of this file?\n",
        "> 1. Yes, create file\n",
        "  2. No, deny creation\n",
        "\n",
        "  ↑/↓ Navigate · f full diff\n",
        "esc to cancel\n",
    );
    let det_new = detect_agy_approval_screen(new_file_screen)
        .expect("must detect agy 1.5.20 New file: header");
    assert_eq!(det_new.tool, "Write");
    assert_eq!(det_new.command.as_deref(), Some("/tmp/new-t569.txt"));
    let (_, _, new_params) = agy_approval_to_acp_records(
        &det_new,
        "s_new_file",
        "s_new_file",
        "req_new_file",
        1_700_000_000_000,
        None,
    );
    assert_eq!(new_params["toolCall"]["kind"], "edit");
    assert_eq!(
        new_params["toolCall"]["rawInput"]["path"],
        "/tmp/new-t569.txt"
    );
    assert_eq!(
        new_params["toolCall"]["rawInput"]["file_path"],
        "/tmp/new-t569.txt"
    );
}

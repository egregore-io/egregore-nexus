//! Unit and contract tests for headed Antigravity (`agy 1.5.18`) `ask_question` TUI detection,
//! standard ACP v1 `elicitation/create` (`mode: "form"`) schema translation, body-free
//! `HarnessHookRecord` construction, pristine-state refusals, anti-spoofing negative controls,
//! and fail-closed multi-step PTY answer-back planning (`T-118`).

use nexus_contracts::acp::{AcpMessage, AcpMessageKind};
use nexus_harness_antigravity::native::approval::{
    agy_screen_approval_detector, detect_agy_approval_screen,
};
use nexus_harness_antigravity::native::ask_question::{
    agy_ask_question_answer_plan, agy_ask_question_to_acp_records, detect_agy_ask_question_screen,
    AGY_ASK_QUESTION_PROMPT_KIND, ARROW_SUBMIT_PAUSE_MS, EDITING_MODE_TIMEOUT_MS,
    MULTI_SELECT_STEP_PAUSE_MS, STATE_TRANSITION_TIMEOUT_MS,
};
use nexus_harness_antigravity::AntigravityHarness;
use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, ElicitationDecisionOutcome, Harness, HarnessMode, HookKind,
    ScreenElicitationFence, ScreenWriteStep, DEFAULT_PERMISSION_DEADLINE_MS,
};
use serde_json::json;

const SINGLE_SELECT_1_OF_1: &str = concat!(
    "  Planning deployment...\n",
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 1/1: Which region should we deploy SECRET_DEPLOY_Q1 to?\n",
    "> 1. us-east-1\n",
    "  2. eu-west-1\n",
    "  3. ap-southeast-1\n",
    "  4. Write-in...\n",
    "  ↑/↓ Navigate · enter Select · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const MULTI_SELECT_1_OF_2: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 1/2: Which verification gates should run before release?\n",
    "> 1. [ ] Unit tests\n",
    "  2. [ ] Clippy lint\n",
    "  3. [ ] Boundary check\n",
    "  4. Write-in...\n",
    "  ↑/↓ Navigate · → Next · space Toggle · enter Submit · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const SINGLE_SELECT_2_OF_2_WRAPPED: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 2/2: Confirm the rollout strategy for the production cluster\n",
    "after verification succeeds?\n",
    "> 1. Blue-green cutover with automatic health verification and instant\n",
    "     rollback\n",
    "  2. Canary rollout at 10% traffic\n",
    "  3. Write-in...\n",
    "  ↑/↓ Navigate · ← Back · enter Submit All · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const DIRECT_MENU_SCREEN: &str = concat!(
    "Command\n",
    "\n",
    "Requesting permission for:\n",
    "   echo HI_TEST\n",
    "\n",
    "Run this command?\n",
    "> 1. Yes, run command\n",
    "  2. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend · ctrl+g edit/expand command\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const MCP_DIRECT_MENU_SCREEN: &str = concat!(
    "MCP\n",
    "\n",
    "nexus-bus/dm\n",
    "\n",
    "Allow calling this tool?\n",
    "> 1. Yes, allow once\n",
    "  2. No, cancel\n",
    "\n",
    "  ↑/↓ Navigate · tab Amend\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

fn build_many_options_screen(count: usize, multi_select: bool) -> String {
    let mut s = String::new();
    s.push_str(
        "────────────────────────────────────────────────────────────────────────────────\n",
    );
    s.push_str("Question 1/1: Select a target shard\n");
    for i in 1..=count {
        let focus = if i == 1 { "> " } else { "  " };
        let marker = if multi_select { "[ ] " } else { "" };
        s.push_str(&format!("{focus}{i}. {marker}Shard {i}\n"));
    }
    s.push_str(&format!("  {}. Write-in...\n", count + 1));
    if multi_select {
        s.push_str("  ↑/↓ Navigate · space Toggle · enter Submit · esc Skip\n");
    } else {
        s.push_str("  ↑/↓ Navigate · enter Select · esc Skip\n");
    }
    s.push_str(
        "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
    );
    s
}

#[test]
fn detects_single_select_1_of_1_and_validates_acp_v1_and_body_free_record() {
    let detected = detect_agy_ask_question_screen(SINGLE_SELECT_1_OF_1)
        .expect("must detect pristine single-select 1/1 ask_question screen");
    assert_eq!(detected.harness, "agy");
    assert_eq!(detected.prompt_kind, AGY_ASK_QUESTION_PROMPT_KIND);
    assert_eq!(detected.question_index, 1);
    assert_eq!(detected.question_total, 1);
    assert_eq!(
        detected.question,
        "Which region should we deploy SECRET_DEPLOY_Q1 to?"
    );
    assert_eq!(
        detected.options,
        vec!["us-east-1", "eu-west-1", "ap-southeast-1"]
    );
    assert!(!detected.multi_select);
    assert!(detected.has_write_in);
    assert_eq!(detected.focused_option, 1);
    assert!(detected.checked_options.is_empty());
    assert!(!detected.editing_write_in);
    assert!(detected.can_answer_directly);
    assert!(!detected.fingerprint.is_empty());
    assert!(!detected.region_hash.is_empty());

    // Status-bar text change MUST NOT churn region_hash or fingerprint.
    let ticker_changed =
        SINGLE_SELECT_1_OF_1.replace("Gemini 4 Neon · high", "Gemini 4 Neon · medium");
    let detected_2 = detect_agy_ask_question_screen(&ticker_changed).unwrap();
    assert_eq!(detected.fingerprint, detected_2.fingerprint);
    assert_eq!(detected.region_hash, detected_2.region_hash);

    // Must NEVER be misclassified as an approval screen.
    assert!(detect_agy_approval_screen(SINGLE_SELECT_1_OF_1).is_none());

    // ACP v1 translation via detector trait.
    let detector = agy_screen_approval_detector();
    let (hook_record, perm_req, acp_params) = detector
        .elicitation_to_acp_records(
            &detected,
            "s_agy_q1",
            "s_agy_q1",
            "req_ask_1",
            1_700_000_000_000,
            None,
        )
        .expect("must translate to ACP v1 elicitation/create");

    // 1/1 omits requestedSchema.title, uses oneOf on question_0 + question_0_other.
    assert_eq!(acp_params["mode"], "form");
    assert_eq!(acp_params["sessionId"], "s_agy_q1");
    assert!(acp_params["requestedSchema"].get("title").is_none());
    let props = &acp_params["requestedSchema"]["properties"];
    assert_eq!(props["question_0"]["type"], "string");
    assert_eq!(props["question_0"]["oneOf"].as_array().unwrap().len(), 3);
    assert_eq!(props["question_0"]["oneOf"][0]["const"], "us-east-1");
    assert_eq!(props["question_0"]["oneOf"][0]["title"], "us-east-1");
    assert_eq!(props["question_0_other"]["type"], "string");
    assert_eq!(
        props["question_0_other"]["description"],
        "Type your own answer..."
    );
    assert_eq!(perm_req.deadline_ms, None);
    assert!(hook_record.payload.get("deadlineMs").is_none());

    // Validate strictly as standard ACP v1 (zero _nexus/* extensions).
    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_ask_1",
        "method": "elicitation/create",
        "params": acp_params,
    });
    let wire = serde_json::to_string(&rpc).unwrap();
    assert!(
        !wire.contains("_nexus"),
        "ACP wire payload must contain zero _nexus/* extensions: {wire}"
    );
    let parsed = AcpMessage::parse(1, &wire).expect("valid standard ACP v1 elicitation/create");
    assert_eq!(parsed.kind(), AcpMessageKind::Request);
    assert_eq!(parsed.method(), Some("elicitation/create"));

    // Body-free HarnessHookRecord invariant.
    assert_eq!(hook_record.harness, "agy");
    assert_eq!(hook_record.mode, HarnessMode::Headed);
    assert_eq!(hook_record.kind, HookKind::Request);
    assert_eq!(hook_record.event, "elicitation/create");
    assert_eq!(hook_record.acp_mapping, AcpMapping::ElicitationCreate);
    assert_eq!(hook_record.payload["promptKind"], "ask_question");
    assert_eq!(hook_record.payload["questionIndex"], 1);
    assert_eq!(hook_record.payload["questionTotal"], 1);
    assert_eq!(hook_record.payload["isMultiSelect"], false);
    assert_eq!(hook_record.payload["optionCount"], 3);
    assert_eq!(hook_record.payload["fingerprint"], detected.fingerprint);
    assert_eq!(hook_record.payload["regionHash"], detected.region_hash);
    let hook_json = serde_json::to_string(&hook_record).unwrap();
    assert!(
        !hook_json.contains("SECRET_DEPLOY_Q1") && !hook_json.contains("us-east-1"),
        "HarnessHookRecord must remain strictly body-free: {hook_json}"
    );

    // PermissionRequestRecord offers accept / decline / cancel.
    assert_eq!(perm_req.options.len(), 3);
    assert!(perm_req.has_offered_option("accept"));
    assert!(perm_req.has_offered_option("decline"));
    assert!(perm_req.has_offered_option("cancel"));

    // Capability matrix declares headed elicitation/create.
    let caps = AntigravityHarness.hook_capabilities(HarnessMode::Headed);
    assert!(caps
        .support_for(HookKind::Request, "elicitation/create")
        .is_available());
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "elicitation/create"),
        AcpMapping::ElicitationCreate
    );
}

#[test]
fn detects_multi_select_1_of_2_and_wrapped_2_of_2_with_titled_any_of_schema() {
    let q1 = detect_agy_ask_question_screen(MULTI_SELECT_1_OF_2)
        .expect("must detect multi-select 1/2 screen");
    assert_eq!(q1.question_index, 1);
    assert_eq!(q1.question_total, 2);
    assert!(q1.multi_select);
    assert!(q1.can_answer_directly);
    assert_eq!(
        q1.options,
        vec!["Unit tests", "Clippy lint", "Boundary check"]
    );

    let (_, _, params_1) = agy_ask_question_to_acp_records(
        &q1,
        "s_multi",
        "s_multi",
        "req_m1",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    )
    .unwrap();
    assert_eq!(params_1["requestedSchema"]["title"], "Question 1/2");
    let q0 = &params_1["requestedSchema"]["properties"]["question_0"];
    assert_eq!(q0["type"], "array");
    assert!(
        q0["items"].get("type").is_none(),
        "ACP v1 TitledMultiSelectItems must NOT include items.type"
    );
    assert_eq!(q0["items"]["anyOf"].as_array().unwrap().len(), 3);
    assert_eq!(q0["items"]["anyOf"][1]["const"], "Clippy lint");
    assert_eq!(q0["items"]["anyOf"][1]["title"], "Clippy lint");

    let rpc_1 = json!({
        "jsonrpc": "2.0",
        "id": "req_m1",
        "method": "elicitation/create",
        "params": params_1,
    });
    AcpMessage::parse(1, &serde_json::to_string(&rpc_1).unwrap())
        .expect("multi-select 1/2 must validate as standard ACP v1");

    // Wrapped question + wrapped option 2/2 with `← Back · enter Submit All`.
    let q2 = detect_agy_ask_question_screen(SINGLE_SELECT_2_OF_2_WRAPPED)
        .expect("must detect wrapped 2/2 single-select screen");
    assert_eq!(q2.question_index, 2);
    assert_eq!(q2.question_total, 2);
    assert!(!q2.multi_select);
    assert!(q2.can_answer_directly);
    assert_eq!(
        q2.question,
        "Confirm the rollout strategy for the production cluster after verification succeeds?"
    );
    assert_eq!(
        q2.options,
        vec![
            "Blue-green cutover with automatic health verification and instant rollback",
            "Canary rollout at 10% traffic",
        ]
    );

    let (_, _, params_2) = agy_ask_question_to_acp_records(
        &q2,
        "s_multi",
        "s_multi",
        "req_m2",
        1_700_000_000_000,
        Some(DEFAULT_PERMISSION_DEADLINE_MS),
    )
    .unwrap();
    assert_eq!(params_2["requestedSchema"]["title"], "Question 2/2");
    let rpc_2 = json!({
        "jsonrpc": "2.0",
        "id": "req_m2",
        "method": "elicitation/create",
        "params": params_2,
    });
    AcpMessage::parse(1, &serde_json::to_string(&rpc_2).unwrap())
        .expect("wrapped 2/2 must validate as standard ACP v1");
}

#[test]
fn pristine_state_refusals_report_can_answer_directly_false() {
    // 1. Moved cursor (`> 2.`).
    let moved_cursor = SINGLE_SELECT_1_OF_1
        .replace("> 1. us-east-1", "  1. us-east-1")
        .replace("  2. eu-west-1", "> 2. eu-west-1");
    let det_moved = detect_agy_ask_question_screen(&moved_cursor)
        .expect("moved cursor screen is still structurally detected");
    assert_eq!(det_moved.focused_option, 2);
    assert!(!det_moved.can_answer_directly);

    // 2. Pre-checked multi-select option (`[x]`).
    let pre_checked = MULTI_SELECT_1_OF_2.replace("  2. [ ] Clippy lint", "  2. [x] Clippy lint");
    let det_checked = detect_agy_ask_question_screen(&pre_checked)
        .expect("pre-checked multi-select screen is structurally detected");
    assert_eq!(det_checked.checked_options, vec![2]);
    assert!(!det_checked.can_answer_directly);

    // 3. Previously answered marker (`✓ `).
    let answered_marker = SINGLE_SELECT_1_OF_1.replace("  2. eu-west-1", "  2. ✓ eu-west-1");
    let det_answered = detect_agy_ask_question_screen(&answered_marker)
        .expect("answered-marker screen is structurally detected");
    assert!(!det_answered.can_answer_directly);

    // 4. Non-default write-in label (saved custom answer).
    let saved_write_in = SINGLE_SELECT_1_OF_1.replace("  4. Write-in...", "  4. ✓ custom-region");
    let det_saved = detect_agy_ask_question_screen(&saved_write_in)
        .expect("saved write-in screen is structurally detected");
    assert!(!det_saved.can_answer_directly);

    let non_default_plain = SINGLE_SELECT_1_OF_1.replace("  4. Write-in...", "  4. custom-region");
    let det_plain = detect_agy_ask_question_screen(&non_default_plain)
        .expect("non-default write-in label screen is structurally detected");
    assert!(!det_plain.can_answer_directly);

    // 5. Write-in editing sub-view (`Your answer:` + `enter Submit · esc Back`) keeps identical
    //    fingerprint for `WaitForEditingMode` verification while refusing `can_answer_directly`.
    let pristine = detect_agy_ask_question_screen(SINGLE_SELECT_1_OF_1).unwrap();
    let editing_screen = concat!(
        "────────────────────────────────────────────────────────────────────────────────\n",
        "Question 1/1: Which region should we deploy SECRET_DEPLOY_Q1 to?\n",
        "  1. us-east-1\n",
        "  2. eu-west-1\n",
        "  3. ap-southeast-1\n",
        "> 4. Write-in...\n",
        "  Your answer:\n",
        "  > \n",
        "  enter Submit · esc Back\n",
        "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
    );
    let det_editing = detect_agy_ask_question_screen(editing_screen)
        .expect("write-in editing sub-view must be detected");
    assert!(det_editing.editing_write_in);
    assert_eq!(det_editing.write_in_text.as_deref(), Some(""));
    assert!(pristine.write_in_text.is_none());
    assert!(!det_editing.can_answer_directly);
    assert_eq!(
        det_editing.fingerprint, pristine.fingerprint,
        "editing mode MUST preserve fingerprint so WaitForEditingMode verifies exact question"
    );
    assert_ne!(
        det_editing.region_hash, pristine.region_hash,
        "editing mode MUST change region_hash so pre-write checks detect TUI edits"
    );
}

#[test]
fn anti_spoofing_negative_controls_fail_closed() {
    // 1. Fenced code block containing a full ask_question screen.
    let fenced = format!("Here is a preview:\n```text\n{SINGLE_SELECT_1_OF_1}```\n");
    assert!(detect_agy_ask_question_screen(&fenced).is_none());

    // 2. Unclosed code fence.
    let unclosed = format!("```\n{SINGLE_SELECT_1_OF_1}");
    assert!(detect_agy_ask_question_screen(&unclosed).is_none());

    // 3. Historical ask_question retained above an ordinary `> ` composer.
    let historical_above_composer = format!(
        "{SINGLE_SELECT_1_OF_1}\n  Done.\n────────────────────────────────────────\n> \n────────────────────────────────────────\n"
    );
    assert!(detect_agy_ask_question_screen(&historical_above_composer).is_none());

    // 4. DirectMenu (`tab Amend`, `Run this command?`, `Allow calling this tool?`) MUST NOT match.
    assert!(detect_agy_ask_question_screen(DIRECT_MENU_SCREEN).is_none());
    assert!(detect_agy_ask_question_screen(MCP_DIRECT_MENU_SCREEN).is_none());

    // 5. Mismatched `space Toggle` vs `[ ]` checkboxes (single-select rows + multi-select footer).
    let mismatched_footer = SINGLE_SELECT_1_OF_1.replace(
        "↑/↓ Navigate · enter Select · esc Skip",
        "↑/↓ Navigate · space Toggle · enter Submit · esc Skip",
    );
    assert!(detect_agy_ask_question_screen(&mismatched_footer).is_none());

    // 6. Mismatched multi-select rows `[ ]` without `space Toggle` in footer.
    let missing_space_toggle = MULTI_SELECT_1_OF_2.replace(
        "↑/↓ Navigate · → Next · space Toggle · enter Submit · esc Skip",
        "↑/↓ Navigate · → Next · enter Select · esc Skip",
    );
    assert!(detect_agy_ask_question_screen(&missing_space_toggle).is_none());

    // 7. Missing `esc Skip` in footer.
    let missing_esc_skip = SINGLE_SELECT_1_OF_1.replace(" · esc Skip", "");
    assert!(detect_agy_ask_question_screen(&missing_esc_skip).is_none());

    // 8. Pagination hint mismatch (`1/2` missing `→ Next`, or `1/1` claiming `← Back`).
    let missing_next = MULTI_SELECT_1_OF_2.replace(" · → Next", "");
    assert!(detect_agy_ask_question_screen(&missing_next).is_none());
    let bogus_back = SINGLE_SELECT_1_OF_1.replace(
        "↑/↓ Navigate · enter Select · esc Skip",
        "↑/↓ Navigate · ← Back · enter Select · esc Skip",
    );
    assert!(detect_agy_ask_question_screen(&bogus_back).is_none());

    // 9. Prose lacking top horizontal rule above `Question 1/1:`.
    let prose_no_rule = concat!(
        "I printed this example earlier:\n",
        "Question 1/1: Which region?\n",
        "> 1. us-east-1\n",
        "  2. Write-in...\n",
        "  ↑/↓ Navigate · enter Select · esc Skip\n",
    );
    assert!(detect_agy_ask_question_screen(prose_no_rule).is_none());

    // 10. Ambiguous double header / double footer.
    let double_header = concat!(
        "────────────────────────────────────────\n",
        "Question 1/2: First?\n",
        "────────────────────────────────────────\n",
        "Question 2/2: Second?\n",
        "> 1. Yes\n",
        "  2. Write-in...\n",
        "  ↑/↓ Navigate · ← Back · enter Submit All · esc Skip\n",
    );
    assert!(detect_agy_ask_question_screen(double_header).is_none());
}

#[test]
fn answer_plan_covers_single_multi_large_write_in_decline_and_fail_closed_rejections() {
    // 1. Single-select option 1..=9 -> direct digit key fenced by pristine initial state.
    let single = detect_agy_ask_question_screen(SINGLE_SELECT_1_OF_1).unwrap();
    let plan_single = agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "eu-west-1" })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("single-select idx=2 plan");
    assert_eq!(
        plan_single,
        vec![ScreenWriteStep::WriteBytes {
            bytes: b"2".to_vec(),
            expected_before: ScreenElicitationFence::pristine(),
        }]
    );

    // 2. Single-select option >= 10 -> Down arrows + WaitForState(focus=11) + pause + fenced Enter.
    let single_12 = detect_agy_ask_question_screen(&build_many_options_screen(12, false)).unwrap();
    let plan_11 = agy_ask_question_answer_plan(
        &single_12,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "Shard 11" })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("single-select idx=11 plan");
    let fence_focus_11 = ScreenElicitationFence::intermediate(11, vec![]);
    assert_eq!(
        plan_11,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"\x1b[B".repeat(10),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: fence_focus_11.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: fence_focus_11,
            },
        ]
    );

    // 3. Single-select write-in (`K+1 = 4 <= 9`) MUST fence free text with strictly empty buffer
    //    AND wait for + fence final Enter with exact verbatim Nexus-authored text!
    let plan_write_in = agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0_other": "us-west-2" })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("single-select write-in plan");
    let edit_empty_4 = ScreenElicitationFence::editing_empty(4, vec![]);
    let edit_text_4 = ScreenElicitationFence::editing_with_text(4, vec![], "us-west-2");
    assert_eq!(
        plan_write_in,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"4".to_vec(),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: edit_empty_4.clone(),
                timeout_ms: EDITING_MODE_TIMEOUT_MS,
            },
            ScreenWriteStep::WriteBytes {
                bytes: b"us-west-2".to_vec(),
                expected_before: edit_empty_4,
            },
            ScreenWriteStep::WaitForState {
                expected: edit_text_4.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: edit_text_4,
            },
        ]
    );

    // 4. Single-select write-in when `K+1 >= 10` fences arrows, Enter, empty editing mode, text,
    //    exact echoed text, and final Enter.
    let plan_write_in_large = agy_ask_question_answer_plan(
        &single_12,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0_other": "custom-shard" })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("single-select large write-in plan");
    let fence_focus_13 = ScreenElicitationFence::intermediate(13, vec![]);
    let edit_empty_13 = ScreenElicitationFence::editing_empty(13, vec![]);
    let edit_text_13 = ScreenElicitationFence::editing_with_text(13, vec![], "custom-shard");
    assert_eq!(
        plan_write_in_large,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"\x1b[B".repeat(12),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: fence_focus_13.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: fence_focus_13,
            },
            ScreenWriteStep::WaitForState {
                expected: edit_empty_13.clone(),
                timeout_ms: EDITING_MODE_TIMEOUT_MS,
            },
            ScreenWriteStep::WriteBytes {
                bytes: b"custom-shard".to_vec(),
                expected_before: edit_empty_13,
            },
            ScreenWriteStep::WaitForState {
                expected: edit_text_13.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: edit_text_13,
            },
        ]
    );

    // 5. Multi-select checkboxes only (deduped & sorted) -> fenced toggles + WaitForState + fenced `\r`.
    let multi = detect_agy_ask_question_screen(MULTI_SELECT_1_OF_2).unwrap();
    let plan_multi = agy_ask_question_answer_plan(
        &multi,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({
                "question_0": ["Boundary check", "Unit tests", "Boundary check"]
            })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("multi-select checkboxes-only plan");
    let fence_1 = ScreenElicitationFence::intermediate(1, vec![1]);
    let fence_1_3 = ScreenElicitationFence::intermediate(3, vec![1, 3]);
    assert_eq!(
        plan_multi,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"1".to_vec(),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: fence_1.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"3".to_vec(),
                expected_before: fence_1,
            },
            ScreenWriteStep::WaitForState {
                expected: fence_1_3.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: fence_1_3,
            },
        ]
    );

    // 6. Multi-select checkboxes + write-in -> fenced toggles + open write-in + empty editing
    //    fence + text + exact echoed text fence + `\r`.
    let plan_multi_other = agy_ask_question_answer_plan(
        &multi,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({
                "question_0": ["Clippy lint"],
                "question_0_other": "Soak test"
            })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("multi-select checkboxes + write-in plan");
    let fence_2 = ScreenElicitationFence::intermediate(2, vec![2]);
    let edit_empty_multi = ScreenElicitationFence::editing_empty(4, vec![2]);
    let edit_text_multi = ScreenElicitationFence::editing_with_text(4, vec![2], "Soak test");
    assert_eq!(
        plan_multi_other,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"2".to_vec(),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: fence_2.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"4".to_vec(),
                expected_before: fence_2,
            },
            ScreenWriteStep::WaitForState {
                expected: edit_empty_multi.clone(),
                timeout_ms: EDITING_MODE_TIMEOUT_MS,
            },
            ScreenWriteStep::WriteBytes {
                bytes: b"Soak test".to_vec(),
                expected_before: edit_empty_multi,
            },
            ScreenWriteStep::WaitForState {
                expected: edit_text_multi.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: edit_text_multi,
            },
        ]
    );

    // 7. Multi-select >= 10 options uses fenced arrow deltas + fenced Space toggle + fenced Enter.
    let multi_12 = detect_agy_ask_question_screen(&build_many_options_screen(12, true)).unwrap();
    let plan_multi_12 = agy_ask_question_answer_plan(
        &multi_12,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": ["Shard 2", "Shard 11"] })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("multi-select >=10 plan");
    let f_2 = ScreenElicitationFence::intermediate(2, vec![2]);
    let f_11_before_space = ScreenElicitationFence::intermediate(11, vec![2]);
    let f_11_after_space = ScreenElicitationFence::intermediate(11, vec![2, 11]);
    assert_eq!(
        plan_multi_12,
        vec![
            ScreenWriteStep::WriteBytes {
                bytes: b"2".to_vec(),
                expected_before: ScreenElicitationFence::pristine(),
            },
            ScreenWriteStep::WaitForState {
                expected: f_2.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\x1b[B".repeat(9),
                expected_before: f_2,
            },
            ScreenWriteStep::WaitForState {
                expected: f_11_before_space.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b" ".to_vec(),
                expected_before: f_11_before_space,
            },
            ScreenWriteStep::WaitForState {
                expected: f_11_after_space.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            },
            ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS),
            ScreenWriteStep::WriteBytes {
                bytes: b"\r".to_vec(),
                expected_before: f_11_after_space,
            },
        ]
    );

    // 8. Decline & Cancel -> fenced Esc (`0x1b`).
    for action in ["decline", "cancel"] {
        let plan = agy_ask_question_answer_plan(
            &single,
            &ElicitationDecisionOutcome::Answered {
                action: action.to_string(),
                content: None,
                answered_by: "lens".to_string(),
            },
        )
        .unwrap();
        assert_eq!(
            plan,
            vec![ScreenWriteStep::WriteBytes {
                bytes: vec![0x1b],
                expected_before: ScreenElicitationFence::pristine(),
            }]
        );
    }
    let plan_cancelled = agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Refused,
            answered_by: "lens".to_string(),
        },
    )
    .unwrap();
    assert_eq!(
        plan_cancelled,
        vec![ScreenWriteStep::WriteBytes {
            bytes: vec![0x1b],
            expected_before: ScreenElicitationFence::pristine(),
        }]
    );

    // 9. Fail-closed rejections: empty accept, unknown option label, control-char / ESC / newline
    //    injection, and > 2000 char write-in overflow.
    assert!(agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({})),
            answered_by: "lens".to_string(),
        }
    )
    .is_err());

    assert!(agy_ask_question_answer_plan(
        &multi,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": [] })),
            answered_by: "lens".to_string(),
        }
    )
    .is_err());

    assert!(agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "nonexistent-region" })),
            answered_by: "lens".to_string(),
        }
    )
    .is_err());

    for injected in [
        "hello\nrm -rf /",
        "hello\rworld",
        "hello\x1b[2Jworld",
        "hello\x07bell",
        "hello\x7fdel",
    ] {
        assert!(
            agy_ask_question_answer_plan(
                &single,
                &ElicitationDecisionOutcome::Answered {
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": injected })),
                    answered_by: "lens".to_string(),
                }
            )
            .is_err(),
            "control-char write-in MUST fail closed: {injected:?}"
        );
    }

    let too_long = "a".repeat(2_001);
    assert!(agy_ask_question_answer_plan(
        &single,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0_other": too_long })),
            answered_by: "lens".to_string(),
        }
    )
    .is_err());
}

#[test]
fn write_in_text_extraction_and_fence_ownership_fail_closed() {
    let pristine = detect_agy_ask_question_screen(SINGLE_SELECT_1_OF_1).unwrap();
    assert!(pristine.write_in_text.is_none());

    let make_editing = |edit_block: &str| -> String {
        format!(
            concat!(
                "────────────────────────────────────────────────────────────────────────────────\n",
                "Question 1/1: Which region should we deploy SECRET_DEPLOY_Q1 to?\n",
                "  1. us-east-1\n",
                "  2. eu-west-1\n",
                "  3. ap-southeast-1\n",
                "> 4. Write-in...\n",
                "{}",
                "  enter Submit · esc Back\n",
                "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
            ),
            edit_block
        )
    };

    // Empty edit area variants -> `Some("")`.
    for empty_block in [
        "  Your answer:\n  > \n",
        "  Your answer:\n  > █\n",
        "  Your answer:\n\n",
    ] {
        let det = detect_agy_ask_question_screen(&make_editing(empty_block))
            .expect("empty editing screen must be detected");
        assert!(det.editing_write_in);
        assert_eq!(det.write_in_text.as_deref(), Some(""));
        assert!(ScreenElicitationFence::editing_empty(4, vec![]).matches(
            &det,
            &pristine.prompt_kind,
            &pristine.fingerprint,
            pristine.question_index,
            pristine.question_total,
            &pristine.region_hash,
        ));
        assert!(
            !ScreenElicitationFence::editing_with_text(4, vec![], "custom-answer").matches(
                &det,
                &pristine.prompt_kind,
                &pristine.fingerprint,
                pristine.question_index,
                pristine.question_total,
                &pristine.region_hash,
            )
        );
    }

    // Populated single-line edit variants -> `Some("custom-answer")`.
    for text_block in [
        "  Your answer:\n  > custom-answer\n",
        "  Your answer:\n  > custom-answer█\n",
        "  Your answer:\n  custom-answer\n",
        "  Your answer: custom-answer\n",
    ] {
        let det = detect_agy_ask_question_screen(&make_editing(text_block))
            .expect("populated editing screen must be detected");
        assert!(det.editing_write_in);
        assert_eq!(det.write_in_text.as_deref(), Some("custom-answer"));
        assert!(!ScreenElicitationFence::editing_empty(4, vec![]).matches(
            &det,
            &pristine.prompt_kind,
            &pristine.fingerprint,
            pristine.question_index,
            pristine.question_total,
            &pristine.region_hash,
        ));
        assert!(
            ScreenElicitationFence::editing_with_text(4, vec![], "custom-answer").matches(
                &det,
                &pristine.prompt_kind,
                &pristine.fingerprint,
                pristine.question_index,
                pristine.question_total,
                &pristine.region_hash,
            )
        );
        assert!(
            !ScreenElicitationFence::editing_with_text(4, vec![], "other-answer").matches(
                &det,
                &pristine.prompt_kind,
                &pristine.fingerprint,
                pristine.question_index,
                pristine.question_total,
                &pristine.region_hash,
            )
        );
    }

    // Multi-line wrapped edit buffer -> `write_in_text == None` (fails closed on BOTH fences!).
    let wrapped =
        detect_agy_ask_question_screen(&make_editing("  Your answer:\n  > custom-\n  > answer\n"))
            .expect("wrapped editing screen still structurally detected");
    assert!(wrapped.editing_write_in);
    assert!(wrapped.write_in_text.is_none());
    assert!(!ScreenElicitationFence::editing_empty(4, vec![]).matches(
        &wrapped,
        &pristine.prompt_kind,
        &pristine.fingerprint,
        pristine.question_index,
        pristine.question_total,
        &pristine.region_hash,
    ));
    assert!(
        !ScreenElicitationFence::editing_with_text(4, vec![], "custom-answer").matches(
            &wrapped,
            &pristine.prompt_kind,
            &pristine.fingerprint,
            pristine.question_index,
            pristine.question_total,
            &pristine.region_hash,
        )
    );
}

#[test]
fn detects_captured_120x40_agy_1518_write_in_four_blank_edit_area() {
    // Verbatim 120x40 `agy 1.5.18` screen captured during real Case 3 E2E (personal email
    // redacted to `user@example.com`). Real `agy 1.5.18` renders a fixed 4-row `EditArea`
    // between row 29 (`  Your answer:`) and row 34 (`  enter Submit · esc Back`), i.e.
    // `nav_entry.idx - your_answer_entry.idx == 5`.
    const CAPTURED_HEADER_AND_OPTIONS: &str = concat!(
        "\n",
        "      ▄▀▀▄\n",
        "     ▀▀▀▀▀▀\n",
        "    ▀▀▀▀▀▀▀▀\n",
        "   ▄▀▀    ▀▀▄\n",
        "  ▄▀▀      ▀▀▄\n",
        "\n",
        "  Antigravity CLI 1.5.18\n",
        "  user@example.com (Google AI Ultra)\n",
        "  Gemini 4 Neon (High)\n",
        "  /tmp/t118-agy-ask-question-e2e/nexus-home/agents/a_s_3387f011717547aa89533948b820117d/sessions/s_3387f011717547aa89533\n",
        "\n",
        "────────────────────────────────────────────────────────────\n",
        "> Call your ask_question tool right now with exactly 1 single-select question (is_multi_select: false), question\n",
        "  \"Choose a number or custom text\", and exact options [\"One\", \"Two\"] verbatim (do not add \"(Recommended)\" or\n",
        "  numbering). After the user answers, immediately reply with ONLY the exact line T118_ASK_OTHER_RESULT:<chosen_answer>\n",
        "  and nothing else.\n",
        "\n",
        "? Choose a number or custom text\n",
        "\n",
        "Question\n",
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "Question 1/1: Choose a number or custom text\n",
        "\n",
    );

    const CAPTURED_STATUS_AND_TAIL: &str = concat!(
        "  enter Submit · esc Back\n",
        "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
        "\n",
        "\n",
        "\n",
        "\n",
    );

    let pristine_screen = format!(
        "{CAPTURED_HEADER_AND_OPTIONS}{}",
        concat!(
            "> 1. One\n",
            "  2. Two\n",
            "  3. Write-in...\n",
            "\n",
            "  ↑/↓ Navigate · enter Select · esc Skip\n",
            "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
            "\n",
            "\n",
            "\n",
            "\n",
        )
    );
    let pristine = detect_agy_ask_question_screen(&pristine_screen)
        .expect("captured pristine 120x40 ask_question screen must be detected");
    assert!(pristine.can_answer_directly);
    assert_eq!(pristine.focused_option, 1);
    assert_eq!(pristine.options, vec!["One", "Two"]);

    let build_captured_editing = |edit_rows: &str| -> String {
        format!(
            "{CAPTURED_HEADER_AND_OPTIONS}{}{edit_rows}{CAPTURED_STATUS_AND_TAIL}",
            concat!(
                "  1. One\n",
                "  2. Two\n",
                "> 3. Write-in...\n",
                "\n",
                "  Your answer:\n",
            )
        )
    };

    // 1. Verbatim captured 4-blank-line empty `EditArea` (rows 30..=33 blank, span == 5).
    let captured_empty = build_captured_editing("\n\n\n\n");
    let det_empty = detect_agy_ask_question_screen(&captured_empty)
        .expect("captured 4-blank-line empty write-in screen must be detected");
    assert!(det_empty.editing_write_in);
    assert_eq!(det_empty.write_in_text.as_deref(), Some(""));
    assert_eq!(det_empty.focused_option, 3);
    assert_eq!(det_empty.options, vec!["One", "Two"]);
    assert!(ScreenElicitationFence::editing_empty(3, vec![]).matches(
        &det_empty,
        &pristine.prompt_kind,
        &pristine.fingerprint,
        pristine.question_index,
        pristine.question_total,
        &pristine.region_hash,
    ));
    assert!(
        !ScreenElicitationFence::editing_with_text(3, vec![], "CUSTOM_E2E_42").matches(
            &det_empty,
            &pristine.prompt_kind,
            &pristine.fingerprint,
            pristine.question_index,
            pristine.question_total,
            &pristine.region_hash,
        )
    );

    // 2. Paired typed-text capture variant: row 30 `  CUSTOM_E2E_42` + 3 blank rows 31..=33 (span == 5).
    let captured_typed = build_captured_editing("  CUSTOM_E2E_42\n\n\n\n");
    let det_typed = detect_agy_ask_question_screen(&captured_typed)
        .expect("captured typed write-in screen must be detected");
    assert!(det_typed.editing_write_in);
    assert_eq!(det_typed.write_in_text.as_deref(), Some("CUSTOM_E2E_42"));
    assert_eq!(det_typed.focused_option, 3);
    assert_eq!(det_typed.options, vec!["One", "Two"]);
    assert!(
        ScreenElicitationFence::editing_with_text(3, vec![], "CUSTOM_E2E_42").matches(
            &det_typed,
            &pristine.prompt_kind,
            &pristine.fingerprint,
            pristine.question_index,
            pristine.question_total,
            &pristine.region_hash,
        )
    );
    assert!(!ScreenElicitationFence::editing_empty(3, vec![]).matches(
        &det_typed,
        &pristine.prompt_kind,
        &pristine.fingerprint,
        pristine.question_index,
        pristine.question_total,
        &pristine.region_hash,
    ));

    // 3. Negative controls:
    //    - 7 blank rows (`nav_entry.idx - your_answer_entry.idx == 8 > 6`) -> fails closed.
    //    - 1 typed line + 6 trailing blank rows (`span == 8 > 6`) -> fails closed on `1 =>` arm too.
    //    - Unrelated chrome / horizontal rule inside 4-row edit area -> fails closed.
    //    - Extra unrelated/ambiguous row alongside typed text -> fails closed.
    //    - Wrapped multi-line write-in text inside 4-row edit area -> fails closed.
    for (label, bad_edit_rows) in [
        ("7_blank_rows_span_8", "\n\n\n\n\n\n\n"),
        (
            "typed_plus_6_blank_rows_span_8",
            "  CUSTOM_E2E_42\n\n\n\n\n\n\n",
        ),
        (
            "unrelated_rule_in_edit_area",
            "  ────────────────────\n\n\n\n",
        ),
        (
            "unrelated_row_alongside_text",
            "  CUSTOM_E2E_42\n\n  warning: unexpected status\n\n",
        ),
        ("wrapped_multiline_write_in", "  CUSTOM_E2E_\n  42\n\n\n"),
    ] {
        let det_bad = detect_agy_ask_question_screen(&build_captured_editing(bad_edit_rows))
            .unwrap_or_else(|| panic!("{label}: editing sub-view should still structurally parse"));
        assert!(
            det_bad.editing_write_in,
            "{label}: expected editing_write_in"
        );
        assert!(
            det_bad.write_in_text.is_none(),
            "{label}: expected write_in_text == None (fail closed), got {:?}",
            det_bad.write_in_text
        );
        assert!(
            !ScreenElicitationFence::editing_empty(3, vec![]).matches(
                &det_bad,
                &pristine.prompt_kind,
                &pristine.fingerprint,
                pristine.question_index,
                pristine.question_total,
                &pristine.region_hash,
            ),
            "{label}: editing_empty fence MUST NOT match"
        );
        assert!(
            !ScreenElicitationFence::editing_with_text(3, vec![], "CUSTOM_E2E_42").matches(
                &det_bad,
                &pristine.prompt_kind,
                &pristine.fingerprint,
                pristine.question_index,
                pristine.question_total,
                &pristine.region_hash,
            ),
            "{label}: editing_with_text fence MUST NOT match"
        );
    }
}

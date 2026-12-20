//! Headed Antigravity (`agy 1.5.18`) interactive `ask_question` TUI detection, standard ACP v1
//! `elicitation/create` (`mode: "form"`) translation, and fail-closed multi-step PTY answer-back
//! planning (`T-118`).
//!
//! Ground-truth `agy 1.5.18` `AskQuestionModel` layout:
//! - Replaces the ordinary composer above `agy`'s bottom status bar (never an ordinary `> ` / `❯ `
//!   composer below it).
//! - Top horizontal rule (`─` repeated).
//! - Unconditional question header: `Question %d/%d: %s` (`1 <= k <= n <= 20`, may soft-wrap).
//! - Sequential numbered option rows `1..=K`, ALWAYS followed by row `K+1` = write-in
//!   (`"Write-in..."` when pristine, or saved custom text when non-empty):
//!   - Focus prefix: `"> "` when focused, `"  "` when unfocused.
//!   - Single-select: `"%d. %s%s"` (`marker = "✓ "` if already answered, else `""`).
//!   - Multi-select: options `1..=K` have `"[x] "` or `"[ ] "`; write-in row `K+1` has `"✓ "` if
//!     non-empty else `""`.
//! - Write-in editing sub-view (`editing_write_in == true`): `"  Your answer:"` below option rows,
//!   footer becomes `enter Submit · esc Back` (or `enter Submit All · esc Back`).
//! - Normal footer (`NavHints`, joined with `" · "`):
//!   - Starts with `↑/↓ Navigate`, optional `← Back` (`k > 1`) / `→ Next` (`k < n`),
//!     multi-select `space Toggle · enter Submit|Submit All|Write-in`, single-select
//!     `enter Select|Submit All|Write-in`, and ALWAYS contains `esc Skip` (never `tab Amend`).

use std::collections::HashSet;

use nexus_harness_core::{
    AcpMapping, DetectedScreenElicitation, ElicitationDecisionOutcome, HarnessHookRecord,
    HarnessMode, HookKind, PermissionOptionKindSpec, PermissionOptionSpec, PermissionRequestRecord,
    ScreenElicitationFence, ScreenWriteStep, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

/// Stable prompt-kind tag for `agy 1.5.18` `AskQuestionModel` screens.
pub const AGY_ASK_QUESTION_PROMPT_KIND: &str = "ask_question";

/// Maximum question count admitted by `agy 1.5.18` `AskQuestionModel` (`1 <= k <= n <= 20`).
pub const MAX_ASK_QUESTIONS: usize = 20;

/// Maximum selectable option rows (`1..=K`, excluding trailing write-in row `K+1`).
pub const MAX_ASK_OPTIONS: usize = 20;

/// Maximum UTF-8 character length allowed for write-in free-text answers (`question_0_other`).
pub const MAX_WRITE_IN_CHARS: usize = 2_000;

/// Default pristine label of the trailing write-in row (`K+1`) in `agy 1.5.18`.
pub const WRITE_IN_DEFAULT_LABEL: &str = "Write-in...";

/// Bounded timeout (ms) waiting for `agy` to reflect an expected intermediate cursor or checkbox
/// transition before dispatching subsequent PTY keystrokes.
pub const STATE_TRANSITION_TIMEOUT_MS: u64 = 250;

/// Bounded timeout (ms) waiting for `agy` to enter `Your answer:` write-in editing mode before
/// dispatching any free-text UTF-8 bytes to the PTY.
pub const EDITING_MODE_TIMEOUT_MS: u64 = 350;

/// Pause (ms) between arrow navigation / free-text entry and `\r` submission.
pub const ARROW_SUBMIT_PAUSE_MS: u64 = 30;

/// Pause (ms) between multi-select toggle keystrokes.
pub const MULTI_SELECT_STEP_PAUSE_MS: u64 = 25;

#[derive(Debug, Clone, Copy)]
struct IndexedLine<'a> {
    idx: usize,
    trimmed: &'a str,
    in_fence: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnterHint {
    Select,
    Submit,
    SubmitAll,
    WriteIn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedNavFooter {
    editing_write_in: bool,
    has_back: bool,
    has_next: bool,
    has_space_toggle: bool,
    enter_hint: EnterHint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OptionMarker {
    None,
    Unchecked,
    Checked,
    Answered,
}

#[derive(Debug, Clone)]
struct ParsedOptionRow {
    focused: bool,
    num: usize,
    marker: OptionMarker,
    label: String,
}

/// Inspect visible headed `agy 1.5.18` terminal text for an active `AskQuestionModel` prompt.
///
/// Fails closed (`None`) on ordinary transcripts, fenced/quoted examples, historical prompts
/// above an ordinary composer (`> ` / `❯ `) or later output, `DirectMenu` (`tab Amend`) prompts,
/// ambiguous multi-header/multi-footer screens, or inconsistent multi-select / pagination chrome.
///
/// When the chrome is structurally verified but no longer pristine (moved cursor, pre-checked
/// boxes, `✓ ` answered markers, non-default write-in text, or `Your answer:` editing sub-view),
/// returns `Some(detected)` with `can_answer_directly == false` so callers can audit state,
/// dismiss stale cards on TUI edits, or verify `editing_write_in == true` during write-in gating.
pub fn detect_agy_ask_question_screen(screen: &str) -> Option<DetectedScreenElicitation> {
    if screen.trim().is_empty() {
        return None;
    }

    let lines: Vec<&str> = screen.lines().collect();
    let mut non_empty: Vec<IndexedLine<'_>> = Vec::new();
    let mut in_fence = false;

    for (idx, raw) in lines.iter().enumerate() {
        let trimmed = raw.trim();
        if is_code_fence_line(trimmed) {
            in_fence = !in_fence;
            non_empty.push(IndexedLine {
                idx,
                trimmed,
                in_fence: true,
            });
            continue;
        }
        if !trimmed.is_empty() {
            non_empty.push(IndexedLine {
                idx,
                trimmed,
                in_fence,
            });
        }
    }

    if non_empty.len() < 4 {
        return None;
    }

    // Bottom-anchored footer scan: below the `AskQuestionModel` nav footer, allow ONLY optional
    // horizontal rules and at most two `agy` bottom status bar lines (`esc to cancel` + agy 1.6.1
    // docked mode status bar; total <= 4 lines). Never allow an ordinary composer (`> ` / `❯ `),
    // fenced line, or freeform transcript prose below.
    let bottom_scan_start = non_empty.len().saturating_sub(5);
    let mut nav_match: Option<(usize, ParsedNavFooter)> = None;
    for pos in (bottom_scan_start..non_empty.len()).rev() {
        let entry = non_empty[pos];
        if entry.in_fence {
            return None;
        }
        if let Some(footer) = parse_ask_question_nav_footer(entry.trimmed) {
            nav_match = Some((pos, footer));
            break;
        }
    }
    let (nav_ne_idx, footer) = nav_match?;

    let below = &non_empty[nav_ne_idx + 1..];
    if below.len() > 4 {
        return None;
    }
    let mut status_bar_count = 0usize;
    for entry in below {
        if entry.in_fence || is_ordinary_composer_line(entry.trimmed) {
            return None;
        }
        if is_horizontal_rule_line(entry.trimmed) {
            continue;
        }
        if is_agy_bottom_status_bar_line(entry.trimmed) {
            status_bar_count += 1;
            if status_bar_count > 2 {
                return None;
            }
            continue;
        }
        return None;
    }

    // In write-in editing sub-view (`enter Submit · esc Back`), require the `"Your answer:"`
    // anchor above the footer (allowing up to 7 lines of textinput/wrapped text between them;
    // Bubbletea's textinput may render a `> ` input cursor inside this sub-view, while ordinary
    // composers below `nav_ne_idx` remain strictly rejected).
    let rows_end_ne_idx = if footer.editing_write_in {
        let search_start = nav_ne_idx.saturating_sub(8);
        let mut found: Option<usize> = None;
        for pos in (search_start..nav_ne_idx).rev() {
            let entry = non_empty[pos];
            if entry.in_fence {
                return None;
            }
            if is_your_answer_prompt_line(entry.trimmed) {
                found = Some(pos);
                break;
            }
        }
        found?
    } else {
        nav_ne_idx
    };

    if rows_end_ne_idx < 3 {
        return None;
    }

    // Find the `Question k/n: ...` header scanning upward within a bounded window above the rows.
    let header_scan_start = rows_end_ne_idx.saturating_sub(64);
    let mut header_match: Option<(usize, usize, usize, String)> = None;
    for pos in (header_scan_start..rows_end_ne_idx).rev() {
        let entry = non_empty[pos];
        if entry.in_fence || parse_ask_question_nav_footer(entry.trimmed).is_some() {
            break;
        }
        if let Some((k, n, q_head)) = parse_question_header_line(entry.trimmed) {
            header_match = Some((pos, k, n, q_head));
            break;
        }
        if is_horizontal_rule_line(entry.trimmed) {
            break;
        }
    }
    let (header_ne_idx, question_index, question_total, question_head) = header_match?;

    // Require top horizontal rule boundary directly above `Question k/n:` whenever prior lines
    // exist above the header (prevents matching prose transcripts lacking `AskQuestionModel` chrome).
    if header_ne_idx > 0 && !is_horizontal_rule_line(non_empty[header_ne_idx - 1].trimmed) {
        return None;
    }

    // Reject ambiguous multi-header / multi-footer chrome within the active prompt window.
    let ambiguity_start = header_ne_idx.saturating_sub(6);
    let mut header_count = 0usize;
    let mut footer_count = 0usize;
    for entry in &non_empty[ambiguity_start..] {
        if entry.in_fence {
            continue;
        }
        if parse_question_header_line(entry.trimmed).is_some() {
            header_count += 1;
        }
        if parse_ask_question_nav_footer(entry.trimmed).is_some() {
            footer_count += 1;
        }
    }
    if header_count != 1 || footer_count != 1 {
        return None;
    }

    // Top-down parse between `header_ne_idx + 1` and `rows_end_ne_idx`:
    //   1. Optional soft-wrapped question continuation lines (<= 4).
    //   2. Strictly sequential numbered rows `1..=M` (each with <= 3 continuation lines).
    let mut question_parts = vec![question_head];
    let mut rows: Vec<ParsedOptionRow> = Vec::new();
    let mut question_cont_lines = 0usize;
    let mut wrapped_since_last_opt = 0usize;

    for entry in &non_empty[header_ne_idx + 1..rows_end_ne_idx] {
        if entry.in_fence
            || is_horizontal_rule_line(entry.trimmed)
            || is_your_answer_prompt_line(entry.trimmed)
        {
            return None;
        }

        if let Some(row) = parse_ask_option_row(entry.trimmed) {
            if row.num != rows.len() + 1 {
                return None;
            }
            if rows.len() > MAX_ASK_OPTIONS {
                return None;
            }
            rows.push(row);
            wrapped_since_last_opt = 0;
        } else if rows.is_empty() {
            if is_ordinary_composer_line(entry.trimmed) || question_cont_lines >= 4 {
                return None;
            }
            question_parts.push(entry.trimmed.to_string());
            question_cont_lines += 1;
        } else {
            if is_ordinary_composer_line(entry.trimmed) || wrapped_since_last_opt >= 3 {
                return None;
            }
            let current = rows.last_mut()?;
            current.label.push(' ');
            current.label.push_str(entry.trimmed);
            wrapped_since_last_opt += 1;
        }
    }

    // Must have at least 1 selectable option (`1..=K`) plus the trailing write-in row (`K+1`).
    if rows.len() < 2 {
        return None;
    }

    let option_rows = &rows[..rows.len() - 1];
    let write_in_row = rows.last()?;

    // Focus validation: exactly 1 focused row in normal mode; at most 1 in write-in editing mode.
    let mut focused_count = 0usize;
    let mut focused_option: Option<usize> = None;
    for row in &rows {
        if row.focused {
            focused_count += 1;
            focused_option = Some(row.num);
        }
    }
    let focused_option = if footer.editing_write_in {
        if focused_count > 1 {
            return None;
        }
        focused_option.unwrap_or(rows.len())
    } else {
        if focused_count != 1 {
            return None;
        }
        focused_option?
    };

    // Marker consistency across options `1..=K` and write-in row `K+1`.
    let checkbox_count = option_rows
        .iter()
        .filter(|r| matches!(r.marker, OptionMarker::Checked | OptionMarker::Unchecked))
        .count();
    let multi_select = if checkbox_count == option_rows.len() {
        if option_rows
            .iter()
            .any(|r| matches!(r.marker, OptionMarker::Answered))
        {
            return None;
        }
        true
    } else if checkbox_count == 0 {
        false
    } else {
        return None;
    };

    // Write-in row `K+1` never carries a `[ ]` / `[x]` checkbox marker.
    if matches!(
        write_in_row.marker,
        OptionMarker::Checked | OptionMarker::Unchecked
    ) {
        return None;
    }

    // Cross-check footer hints against parsed pagination, multi-select mode, and focus position.
    if footer.editing_write_in {
        if footer.enter_hint == EnterHint::SubmitAll
            && !(question_index == question_total && question_total > 1)
        {
            return None;
        }
    } else {
        if multi_select != footer.has_space_toggle {
            return None;
        }
        if footer.has_back != (question_index > 1) {
            return None;
        }
        if footer.has_next != (question_index < question_total) {
            return None;
        }
        let cursor_on_write_in = focused_option == rows.len();
        if cursor_on_write_in {
            if footer.enter_hint != EnterHint::WriteIn {
                return None;
            }
        } else {
            let allow_submit_all = question_index == question_total && question_total > 1;
            let enter_valid = if multi_select {
                footer.enter_hint == EnterHint::Submit
                    || (allow_submit_all && footer.enter_hint == EnterHint::SubmitAll)
            } else {
                footer.enter_hint == EnterHint::Select
                    || (allow_submit_all && footer.enter_hint == EnterHint::SubmitAll)
            };
            if !enter_valid {
                return None;
            }
        }
    }

    let question = sanitize_unbounded(&question_parts.join(" "));
    if question.is_empty() {
        return None;
    }

    let mut options: Vec<String> = Vec::with_capacity(option_rows.len());
    let mut seen_labels: HashSet<String> = HashSet::with_capacity(option_rows.len());
    let mut checked_options: Vec<usize> = Vec::new();
    for row in option_rows {
        let label = sanitize_unbounded(&row.label);
        if label.is_empty() || !seen_labels.insert(label.clone()) {
            return None;
        }
        options.push(label);
        if row.marker == OptionMarker::Checked {
            checked_options.push(row.num);
        }
    }

    let write_in_label = sanitize_unbounded(&write_in_row.label);
    if write_in_label.is_empty() {
        return None;
    }

    let any_answered_marker = rows.iter().any(|r| r.marker == OptionMarker::Answered);
    let write_in_pristine =
        write_in_row.marker == OptionMarker::None && write_in_label == WRITE_IN_DEFAULT_LABEL;
    let has_saved_answer = any_answered_marker || !write_in_pristine;

    let can_answer_directly = !footer.editing_write_in
        && focused_option == 1
        && checked_options.is_empty()
        && !has_saved_answer;

    let write_in_text = if footer.editing_write_in {
        extract_visible_write_in_text(&lines, &non_empty, rows_end_ne_idx, nav_ne_idx)
    } else {
        None
    };

    let fingerprint = compute_fingerprint(
        question_index,
        question_total,
        &question,
        multi_select,
        &options,
        true,
    );
    let region_hash = compute_region_hash(
        &lines,
        non_empty[header_ne_idx].idx,
        non_empty[nav_ne_idx].idx,
    );

    Some(DetectedScreenElicitation {
        harness: crate::HARNESS_ID.to_string(),
        prompt_kind: AGY_ASK_QUESTION_PROMPT_KIND.to_string(),
        question_index,
        question_total,
        question,
        options,
        multi_select,
        has_write_in: true,
        focused_option,
        checked_options,
        editing_write_in: footer.editing_write_in,
        write_in_text,
        has_saved_answer,
        can_answer_directly,
        fingerprint,
        region_hash,
    })
}

/// Translate a detected `agy 1.5.18` `AskQuestionModel` screen into:
/// 1. A strictly body-free [`HarnessHookRecord`] (`acp_mapping: AcpMapping::ElicitationCreate`).
/// 2. A body-free [`PermissionRequestRecord`] offering `accept` / `decline` / `cancel`.
/// 3. Standard ACP v1 `elicitation/create` (`mode: "form"`) `params` matching Claude Slice 2C and
///    Lens `T-466` (`question_0` + `question_0_other`, `oneOf` / `items.anyOf`, zero `_nexus/*`).
pub fn agy_ask_question_to_acp_records(
    detected: &DetectedScreenElicitation,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> Option<(HarnessHookRecord, PermissionRequestRecord, Value)> {
    if detected.prompt_kind != AGY_ASK_QUESTION_PROMPT_KIND || detected.options.is_empty() {
        return None;
    }

    let k = detected.question_index;
    let n = detected.question_total;
    let header = if n > 1 {
        format!("Question {k}/{n}")
    } else {
        "Question 1".to_string()
    };

    let enum_options: Vec<Value> = detected
        .options
        .iter()
        .map(|label| {
            json!({
                "const": label,
                "title": label,
            })
        })
        .collect();

    let mut properties = Map::new();
    if detected.multi_select {
        properties.insert(
            "question_0".to_string(),
            json!({
                "type": "array",
                "title": header,
                "description": detected.question,
                "items": {
                    "anyOf": enum_options,
                },
            }),
        );
    } else {
        properties.insert(
            "question_0".to_string(),
            json!({
                "type": "string",
                "title": header,
                "description": detected.question,
                "oneOf": enum_options,
            }),
        );
    }

    if detected.has_write_in {
        properties.insert(
            "question_0_other".to_string(),
            json!({
                "type": "string",
                "title": format!("{header} (Other)"),
                "description": "Type your own answer...",
            }),
        );
    }

    let mut schema = Map::new();
    schema.insert("type".to_string(), Value::String("object".to_string()));
    if n > 1 {
        schema.insert(
            "title".to_string(),
            Value::String(format!("Question {k}/{n}")),
        );
    }
    schema.insert("properties".to_string(), Value::Object(properties));

    let tool_call_id = format!("agy-ask-{request_id}");
    let acp_params = json!({
        "sessionId": session_id,
        "toolCallId": tool_call_id,
        "mode": "form",
        "message": detected.question,
        "requestedSchema": Value::Object(schema),
    });

    // Strictly body-free hook record: metadata only (never persists question text or option labels).
    let mut record_payload = json!({
        "requestId": request_id,
        "toolCallId": tool_call_id,
        "promptKind": detected.prompt_kind,
        "questionIndex": detected.question_index,
        "questionTotal": detected.question_total,
        "isMultiSelect": detected.multi_select,
        "optionCount": detected.options.len(),
        "fingerprint": detected.fingerprint,
        "regionHash": detected.region_hash,
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("agy:{runtime_id}:ask_question:{request_id}"),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: "elicitation/create".to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::ElicitationCreate,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        tool_call_id,
        tool_title: Some(AGY_ASK_QUESTION_PROMPT_KIND.to_string()),
        options: elicitation_action_options(),
        deadline_ms,
        raw_input: None,
    };

    Some((hook_record, perm_record, acp_params))
}

/// Build a validated, fail-closed multi-step PTY answer plan for a verified live `agy 1.5.18`
/// `AskQuestionModel` screen.
///
/// Rejects empty accepts, unknown option labels, non-pristine screens, control characters
/// (`< 0x20`, `0x7f`, ESC, `\r`, `\n`), and excessive write-in lengths (`> 2000` chars) BEFORE
/// any `WriteIntended` checkpoint or PTY write occurs.
pub fn agy_ask_question_answer_plan(
    live: &DetectedScreenElicitation,
    outcome: &ElicitationDecisionOutcome,
) -> Result<Vec<ScreenWriteStep>, String> {
    if live.prompt_kind != AGY_ASK_QUESTION_PROMPT_KIND {
        return Err(format!(
            "unsupported screen elicitation prompt kind '{}'",
            live.prompt_kind
        ));
    }

    match outcome {
        ElicitationDecisionOutcome::Cancelled { .. } => {
            if live.editing_write_in {
                return Err("refusing Esc skip while ask_question is in editing mode".to_string());
            }
            Ok(vec![ScreenWriteStep::WriteBytes {
                bytes: vec![0x1b],
                expected_before: ScreenElicitationFence::pristine(),
            }])
        }
        ElicitationDecisionOutcome::Answered { action, .. }
            if action == "decline" || action == "cancel" =>
        {
            if live.editing_write_in {
                return Err("refusing Esc skip while ask_question is in editing mode".to_string());
            }
            Ok(vec![ScreenWriteStep::WriteBytes {
                bytes: vec![0x1b],
                expected_before: ScreenElicitationFence::pristine(),
            }])
        }
        ElicitationDecisionOutcome::Answered {
            action, content, ..
        } if action == "accept" => {
            if !live.can_answer_directly {
                return Err("ask_question screen is not in a pristine answerable state".to_string());
            }
            if live.options.is_empty() {
                return Err("ask_question has no offered options".to_string());
            }
            let content_map = content
                .as_ref()
                .and_then(Value::as_object)
                .ok_or_else(|| "accept requires a JSON object content payload".to_string())?;

            let other =
                parse_validated_write_in(content_map.get("question_0_other"), live.has_write_in)?;
            let k = live.options.len();
            let write_in_idx = k + 1;

            if !live.multi_select {
                let selected_idx = match content_map.get("question_0") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(raw)) => {
                        let trimmed = raw.trim();
                        if trimmed.is_empty() {
                            None
                        } else {
                            Some(find_option_index(&live.options, trimmed)?)
                        }
                    }
                    Some(_) => {
                        return Err("single-select question_0 must be a string".to_string());
                    }
                };

                if let Some(other_text) = other {
                    let mut steps = Vec::with_capacity(9);
                    let mut current_fence = ScreenElicitationFence::pristine();
                    push_open_write_in_steps(&mut steps, &mut current_fence, 1, write_in_idx, &[]);
                    let edit_empty_fence =
                        ScreenElicitationFence::editing_empty(write_in_idx, Vec::new());
                    let edit_text_fence = ScreenElicitationFence::editing_with_text(
                        write_in_idx,
                        Vec::new(),
                        other_text.clone(),
                    );
                    steps.push(ScreenWriteStep::WaitForState {
                        expected: edit_empty_fence.clone(),
                        timeout_ms: EDITING_MODE_TIMEOUT_MS,
                    });
                    steps.push(ScreenWriteStep::WriteBytes {
                        bytes: other_text.into_bytes(),
                        expected_before: edit_empty_fence,
                    });
                    steps.push(ScreenWriteStep::WaitForState {
                        expected: edit_text_fence.clone(),
                        timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                    });
                    steps.push(ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS));
                    steps.push(ScreenWriteStep::WriteBytes {
                        bytes: b"\r".to_vec(),
                        expected_before: edit_text_fence,
                    });
                    return Ok(steps);
                }

                let idx = selected_idx.ok_or_else(|| {
                    "single-select accept requires question_0 or question_0_other".to_string()
                })?;
                if idx <= 9 {
                    Ok(vec![ScreenWriteStep::WriteBytes {
                        bytes: idx.to_string().into_bytes(),
                        expected_before: ScreenElicitationFence::pristine(),
                    }])
                } else {
                    let focused_fence = ScreenElicitationFence::intermediate(idx, Vec::new());
                    Ok(vec![
                        ScreenWriteStep::WriteBytes {
                            bytes: b"\x1b[B".repeat(idx - 1),
                            expected_before: ScreenElicitationFence::pristine(),
                        },
                        ScreenWriteStep::WaitForState {
                            expected: focused_fence.clone(),
                            timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                        },
                        ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS),
                        ScreenWriteStep::WriteBytes {
                            bytes: b"\r".to_vec(),
                            expected_before: focused_fence,
                        },
                    ])
                }
            } else {
                let mut selected: Vec<usize> = match content_map.get("question_0") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(Value::Array(items)) => {
                        let mut indices = Vec::with_capacity(items.len());
                        for item in items {
                            let label = item.as_str().ok_or_else(|| {
                                "multi-select question_0 entries must be strings".to_string()
                            })?;
                            indices.push(find_option_index(&live.options, label)?);
                        }
                        indices
                    }
                    Some(Value::String(raw)) => {
                        let trimmed = raw.trim();
                        if trimmed.is_empty() {
                            Vec::new()
                        } else {
                            vec![find_option_index(&live.options, trimmed)?]
                        }
                    }
                    Some(_) => {
                        return Err("multi-select question_0 must be an array of option strings"
                            .to_string());
                    }
                };
                selected.sort_unstable();
                selected.dedup();

                if selected.is_empty() && other.is_none() {
                    return Err(
                        "multi-select accept requires at least one selected option or question_0_other"
                            .to_string(),
                    );
                }

                let mut steps: Vec<ScreenWriteStep> = Vec::new();
                let mut cursor = 1usize;
                let mut checked: Vec<usize> = Vec::new();
                let mut current_fence = ScreenElicitationFence::pristine();

                for idx in &selected {
                    if *idx <= 9 {
                        steps.push(ScreenWriteStep::WriteBytes {
                            bytes: idx.to_string().into_bytes(),
                            expected_before: current_fence,
                        });
                        checked.push(*idx);
                        cursor = *idx;
                        current_fence =
                            ScreenElicitationFence::intermediate(cursor, checked.clone());
                        steps.push(ScreenWriteStep::WaitForState {
                            expected: current_fence.clone(),
                            timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                        });
                        steps.push(ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS));
                    } else {
                        let delta = idx.saturating_sub(cursor);
                        if delta > 0 {
                            steps.push(ScreenWriteStep::WriteBytes {
                                bytes: b"\x1b[B".repeat(delta),
                                expected_before: current_fence,
                            });
                            cursor = *idx;
                            current_fence =
                                ScreenElicitationFence::intermediate(cursor, checked.clone());
                            steps.push(ScreenWriteStep::WaitForState {
                                expected: current_fence.clone(),
                                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                            });
                            steps.push(ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS));
                        }
                        steps.push(ScreenWriteStep::WriteBytes {
                            bytes: b" ".to_vec(),
                            expected_before: current_fence,
                        });
                        checked.push(*idx);
                        current_fence =
                            ScreenElicitationFence::intermediate(cursor, checked.clone());
                        steps.push(ScreenWriteStep::WaitForState {
                            expected: current_fence.clone(),
                            timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                        });
                        steps.push(ScreenWriteStep::PauseMs(MULTI_SELECT_STEP_PAUSE_MS));
                    }
                }

                if let Some(other_text) = other {
                    push_open_write_in_steps(
                        &mut steps,
                        &mut current_fence,
                        cursor,
                        write_in_idx,
                        &checked,
                    );
                    let edit_empty_fence =
                        ScreenElicitationFence::editing_empty(write_in_idx, checked.clone());
                    let edit_text_fence = ScreenElicitationFence::editing_with_text(
                        write_in_idx,
                        checked,
                        other_text.clone(),
                    );
                    steps.push(ScreenWriteStep::WaitForState {
                        expected: edit_empty_fence.clone(),
                        timeout_ms: EDITING_MODE_TIMEOUT_MS,
                    });
                    steps.push(ScreenWriteStep::WriteBytes {
                        bytes: other_text.into_bytes(),
                        expected_before: edit_empty_fence,
                    });
                    steps.push(ScreenWriteStep::WaitForState {
                        expected: edit_text_fence.clone(),
                        timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
                    });
                    steps.push(ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS));
                    steps.push(ScreenWriteStep::WriteBytes {
                        bytes: b"\r".to_vec(),
                        expected_before: edit_text_fence,
                    });
                } else {
                    steps.push(ScreenWriteStep::WriteBytes {
                        bytes: b"\r".to_vec(),
                        expected_before: current_fence,
                    });
                }

                Ok(steps)
            }
        }
        ElicitationDecisionOutcome::Answered { action, .. } => {
            Err(format!("unsupported elicitation action '{action}'"))
        }
    }
}

fn push_open_write_in_steps(
    steps: &mut Vec<ScreenWriteStep>,
    current_fence: &mut ScreenElicitationFence,
    current_cursor: usize,
    write_in_idx: usize,
    checked: &[usize],
) {
    if write_in_idx <= 9 {
        steps.push(ScreenWriteStep::WriteBytes {
            bytes: write_in_idx.to_string().into_bytes(),
            expected_before: current_fence.clone(),
        });
    } else {
        let delta = write_in_idx.saturating_sub(current_cursor);
        if delta > 0 {
            steps.push(ScreenWriteStep::WriteBytes {
                bytes: b"\x1b[B".repeat(delta),
                expected_before: current_fence.clone(),
            });
            *current_fence = ScreenElicitationFence::intermediate(write_in_idx, checked.to_vec());
            steps.push(ScreenWriteStep::WaitForState {
                expected: current_fence.clone(),
                timeout_ms: STATE_TRANSITION_TIMEOUT_MS,
            });
            steps.push(ScreenWriteStep::PauseMs(ARROW_SUBMIT_PAUSE_MS));
        }
        steps.push(ScreenWriteStep::WriteBytes {
            bytes: b"\r".to_vec(),
            expected_before: current_fence.clone(),
        });
    }
}

fn parse_validated_write_in(
    raw_val: Option<&Value>,
    has_write_in: bool,
) -> Result<Option<String>, String> {
    let Some(val) = raw_val else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let raw = val
        .as_str()
        .ok_or_else(|| "question_0_other must be a string".to_string())?;
    if raw
        .chars()
        .any(|c| (c as u32) < 0x20 || (c as u32) == 0x7f || c.is_control())
    {
        return Err("question_0_other contains disallowed control characters".to_string());
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_WRITE_IN_CHARS {
        return Err(format!(
            "question_0_other exceeds maximum length of {MAX_WRITE_IN_CHARS} characters"
        ));
    }
    if !has_write_in {
        return Err("prompt does not offer a write-in option".to_string());
    }
    Ok(Some(trimmed.to_string()))
}

fn find_option_index(options: &[String], label: &str) -> Result<usize, String> {
    let target = label.trim();
    if target.is_empty() {
        return Err("option label must be non-empty".to_string());
    }
    options
        .iter()
        .position(|opt| opt == target)
        .map(|idx| idx + 1)
        .ok_or_else(|| format!("unknown option label '{target}'"))
}

fn elicitation_action_options() -> Vec<PermissionOptionSpec> {
    vec![
        PermissionOptionSpec {
            option_id: "accept".to_string(),
            name: "Accept".to_string(),
            kind: PermissionOptionKindSpec::AllowOnce,
        },
        PermissionOptionSpec {
            option_id: "decline".to_string(),
            name: "Decline".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
        PermissionOptionSpec {
            option_id: "cancel".to_string(),
            name: "Cancel".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
    ]
}

fn parse_question_header_line(trimmed: &str) -> Option<(usize, usize, String)> {
    if trimmed.is_empty()
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
        || trimmed.starts_with('›')
        || trimmed.starts_with('#')
        || trimmed.starts_with("//")
        || trimmed.starts_with("/*")
        || trimmed.starts_with("- ")
        || trimmed.starts_with("* ")
        || trimmed.starts_with('"')
        || trimmed.starts_with('\'')
        || trimmed.starts_with('`')
    {
        return None;
    }

    let rest = trimmed.strip_prefix("Question ")?;
    let colon_pos = rest.find(": ")?;
    let ratio = &rest[..colon_pos];
    let (k_str, n_str) = ratio.split_once('/')?;
    if k_str.is_empty()
        || n_str.is_empty()
        || !k_str.chars().all(|c| c.is_ascii_digit())
        || !n_str.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let k = k_str.parse::<usize>().ok()?;
    let n = n_str.parse::<usize>().ok()?;
    if k == 0 || n == 0 || k > n || n > MAX_ASK_QUESTIONS {
        return None;
    }
    let q_head = rest[colon_pos + 2..].trim();
    if q_head.is_empty() {
        return None;
    }
    Some((k, n, q_head.to_string()))
}

fn parse_ask_option_row(trimmed: &str) -> Option<ParsedOptionRow> {
    let (focused, rest) = if let Some(after) = trimmed.strip_prefix("> ") {
        (true, after.trim_start())
    } else {
        (false, trimmed)
    };

    let dot_pos = rest.find(". ")?;
    let digits = &rest[..dot_pos];
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let num = digits.parse::<usize>().ok()?;
    if num == 0 || num > MAX_ASK_OPTIONS + 1 {
        return None;
    }

    let after_dot = &rest[dot_pos + 2..];
    let (marker, label_raw) = if let Some(rem) = after_dot
        .strip_prefix("[x] ")
        .or_else(|| after_dot.strip_prefix("[X] "))
    {
        (OptionMarker::Checked, rem)
    } else if let Some(rem) = after_dot.strip_prefix("[ ] ") {
        (OptionMarker::Unchecked, rem)
    } else if let Some(rem) = after_dot.strip_prefix("✓ ") {
        (OptionMarker::Answered, rem)
    } else {
        (OptionMarker::None, after_dot)
    };

    let label = label_raw.trim();
    if label.is_empty() {
        return None;
    }

    Some(ParsedOptionRow {
        focused,
        num,
        marker,
        label: label.to_string(),
    })
}

fn parse_ask_question_nav_footer(trimmed: &str) -> Option<ParsedNavFooter> {
    if trimmed.is_empty()
        || trimmed.len() > 200
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
        || trimmed.starts_with('›')
    {
        return None;
    }

    let segments: Vec<String> = trimmed
        .split('·')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();

    // Write-in editing sub-view footer: `enter Submit · esc Back` or `enter Submit All · esc Back`.
    if segments.len() == 2 && segments[1] == "esc back" {
        let enter_hint = match segments[0].as_str() {
            "enter submit" => EnterHint::Submit,
            "enter submit all" => EnterHint::SubmitAll,
            _ => return None,
        };
        return Some(ParsedNavFooter {
            editing_write_in: true,
            has_back: false,
            has_next: false,
            has_space_toggle: false,
            enter_hint,
        });
    }

    // Normal mode footer: starts with `↑/↓ Navigate`, ALWAYS contains `esc Skip`, NEVER `tab Amend`.
    if segments.len() < 3 || segments.len() > 7 {
        return None;
    }
    if segments[0] != "↑/↓ navigate" {
        return None;
    }

    let mut has_back = false;
    let mut has_next = false;
    let mut has_space_toggle = false;
    let mut has_esc_skip = false;
    let mut enter_hint: Option<EnterHint> = None;

    for seg in &segments[1..] {
        match seg.as_str() {
            "← back" => {
                if has_back {
                    return None;
                }
                has_back = true;
            }
            "→ next" => {
                if has_next {
                    return None;
                }
                has_next = true;
            }
            "space toggle" => {
                if has_space_toggle {
                    return None;
                }
                has_space_toggle = true;
            }
            "enter select" => {
                if enter_hint.is_some() {
                    return None;
                }
                enter_hint = Some(EnterHint::Select);
            }
            "enter submit" => {
                if enter_hint.is_some() {
                    return None;
                }
                enter_hint = Some(EnterHint::Submit);
            }
            "enter submit all" => {
                if enter_hint.is_some() {
                    return None;
                }
                enter_hint = Some(EnterHint::SubmitAll);
            }
            "enter write-in" => {
                if enter_hint.is_some() {
                    return None;
                }
                enter_hint = Some(EnterHint::WriteIn);
            }
            "esc skip" => {
                if has_esc_skip {
                    return None;
                }
                has_esc_skip = true;
            }
            // Reject `tab Amend` (DirectMenu), `ctrl+k approve` (SubagentCard), or any unknown text.
            _ => return None,
        }
    }

    let enter_hint = enter_hint?;
    if !has_esc_skip {
        return None;
    }
    if has_space_toggle && enter_hint == EnterHint::Select {
        return None;
    }

    Some(ParsedNavFooter {
        editing_write_in: false,
        has_back,
        has_next,
        has_space_toggle,
        enter_hint,
    })
}

fn is_your_answer_prompt_line(trimmed: &str) -> bool {
    trimmed == "Your answer:" || trimmed.starts_with("Your answer: ")
}

/// Maximum line-index span (`nav_entry.idx - your_answer_entry.idx`) admitted for the
/// single-line `Your answer:` write-in `EditArea` before failing closed.
///
/// Real `agy 1.5.18` renders a fixed 4-row `EditArea` between `"  Your answer:"` (row 29) and
/// `"  enter Submit · esc Back"` (row 34): 4 blank rows when empty, or 1 typed line plus 3
/// trailing blank rows when populated (`nav_entry.idx - your_answer_entry.idx == 5`).
const MAX_WRITE_IN_EDIT_AREA_SPAN: usize = 6;

/// Extract the exact single-line visible text currently rendered in the `Your answer:` write-in
/// editing sub-view between `your_answer_ne_idx` and `nav_ne_idx`.
///
/// Fails closed (`None`) on multi-line/wrapped buffers, unexpected chrome inside the edit area,
/// control characters, or over-length content so automated answer-back never submits an ambiguous,
/// scrolled, or partially-readable edit buffer.
fn extract_visible_write_in_text(
    lines: &[&str],
    non_empty: &[IndexedLine<'_>],
    your_answer_ne_idx: usize,
    nav_ne_idx: usize,
) -> Option<String> {
    if your_answer_ne_idx >= nav_ne_idx || nav_ne_idx >= non_empty.len() {
        return None;
    }
    let your_answer_entry = non_empty[your_answer_ne_idx];
    let nav_entry = non_empty[nav_ne_idx];
    if nav_entry.idx.saturating_sub(your_answer_entry.idx) > MAX_WRITE_IN_EDIT_AREA_SPAN {
        return None;
    }
    let body_entries = &non_empty[your_answer_ne_idx + 1..nav_ne_idx];

    for entry in body_entries {
        if entry.in_fence
            || is_horizontal_rule_line(entry.trimmed)
            || is_your_answer_prompt_line(entry.trimmed)
            || parse_question_header_line(entry.trimmed).is_some()
            || parse_ask_question_nav_footer(entry.trimmed).is_some()
        {
            return None;
        }
    }

    let raw_your_answer = lines.get(your_answer_entry.idx)?;
    if raw_your_answer.chars().any(|c| c.is_control()) {
        return None;
    }
    let after_label = your_answer_entry.trimmed.strip_prefix("Your answer:")?;
    let inline_text = after_label.strip_prefix(' ').unwrap_or(after_label);

    if !inline_text.trim().is_empty() {
        if !body_entries.is_empty() {
            return None;
        }
        return parse_single_write_in_line(inline_text);
    }

    match body_entries.len() {
        0 => Some(String::new()),
        1 => {
            let raw_line = lines.get(body_entries[0].idx)?;
            parse_single_write_in_line(raw_line)
        }
        _ => None,
    }
}

fn parse_single_write_in_line(raw_line: &str) -> Option<String> {
    if raw_line.chars().any(|c| c.is_control()) {
        return None;
    }
    let trimmed_end = raw_line.trim_end_matches(' ');
    // Strip `indentWriteInView` (2 spaces) when present.
    let without_indent = trimmed_end.strip_prefix("  ").unwrap_or(trimmed_end);
    // Strip a single Bubbletea textinput prompt (`> ` or bare `>`), allowing extra leading
    // indentation before `>`.
    let candidate = {
        let ltrim = without_indent.trim_start_matches(' ');
        if ltrim == ">" {
            ""
        } else if let Some(after_prompt) = ltrim.strip_prefix("> ") {
            after_prompt
        } else {
            without_indent
        }
    };
    let without_cursor = strip_trailing_cursor_glyph(candidate).trim_end_matches(' ');
    if without_cursor.chars().count() > MAX_WRITE_IN_CHARS {
        return None;
    }
    Some(without_cursor.to_string())
}

fn strip_trailing_cursor_glyph(s: &str) -> &str {
    for glyph in ['█', '▏', '▎', '▌'] {
        if let Some(stripped) = s.strip_suffix(glyph) {
            return stripped;
        }
    }
    s
}

fn is_agy_bottom_status_bar_line(trimmed: &str) -> bool {
    if trimmed.is_empty()
        || trimmed.len() > 220
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
        || trimmed.starts_with('›')
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("esc to cancel")
        || lower.starts_with("? for shortcuts")
        || crate::native::approval::is_agy_mode_status_bar_line(trimmed)
}

fn is_code_fence_line(trimmed: &str) -> bool {
    let stripped = strip_box_borders(trimmed);
    stripped.starts_with("```") || stripped.starts_with("~~~")
}

fn is_horizontal_rule_line(trimmed: &str) -> bool {
    let stripped = strip_box_borders(trimmed);
    let chars: Vec<char> = stripped.chars().filter(|c| !c.is_whitespace()).collect();
    if chars.len() < 4 {
        return false;
    }
    chars.iter().all(|c| {
        matches!(
            c,
            '─' | '━'
                | '═'
                | '-'
                | '┌'
                | '┐'
                | '└'
                | '┘'
                | '├'
                | '┤'
                | '╭'
                | '╮'
                | '╰'
                | '╯'
                | '┬'
                | '┴'
        )
    })
}

fn is_ordinary_composer_line(trimmed: &str) -> bool {
    let stripped = strip_box_borders(trimmed);
    stripped == ">"
        || stripped.starts_with("> ")
        || stripped == "❯"
        || stripped.starts_with("❯ ")
        || stripped == "›"
        || stripped.starts_with("› ")
}

fn strip_box_borders(trimmed: &str) -> &str {
    trimmed
        .trim_matches(|c: char| matches!(c, '│' | '┃' | '║'))
        .trim()
}

fn sanitize_unbounded(raw: &str) -> String {
    let mut out = String::new();
    let mut last_was_space = false;
    for ch in raw.trim().chars() {
        if ch.is_control() {
            continue;
        }
        if ch.is_whitespace() {
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
        } else {
            out.push(ch);
            last_was_space = false;
        }
    }
    out.trim().to_string()
}

fn compute_fingerprint(
    question_index: usize,
    question_total: usize,
    question: &str,
    multi_select: bool,
    options: &[String],
    has_write_in: bool,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(AGY_ASK_QUESTION_PROMPT_KIND.as_bytes());
    hasher.update(b"\0");
    hasher.update(format!("{question_index}/{question_total}").as_bytes());
    hasher.update(b"\0");
    hasher.update(if multi_select {
        b"multi\0".as_slice()
    } else {
        b"single\0".as_slice()
    });
    hasher.update(if has_write_in {
        b"writein\0".as_slice()
    } else {
        b"nowritein\0".as_slice()
    });
    hasher.update(question.as_bytes());
    hasher.update(b"\0");
    for opt in options {
        hasher.update(opt.as_bytes());
        hasher.update(b"\0");
    }
    hex_prefix_8(&hasher.finalize())
}

fn compute_region_hash(lines: &[&str], start_idx: usize, end_idx: usize) -> String {
    let mut hasher = Sha256::new();
    let end = (end_idx + 1).min(lines.len());
    for line in &lines[start_idx.min(end)..end] {
        let trimmed = line.trim();
        if is_horizontal_rule_line(trimmed) {
            hasher.update(b"<hr>\n");
        } else {
            hasher.update(trimmed.as_bytes());
            hasher.update(b"\n");
        }
    }
    hex_prefix_8(&hasher.finalize())
}

fn hex_prefix_8(digest: &[u8]) -> String {
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

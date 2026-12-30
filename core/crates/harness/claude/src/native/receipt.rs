//! Prompt correlation for headed input receipts.

/// Raw PTY and tmux append one LF to the pasted prompt. Native queued input may
/// report the original text instead. Preserve all user-authored bytes in either
/// case; arbitrary trailing whitespace or control characters are not equivalent.
///
/// Claude reports a multi-line paste inside one `<pasted_content id="…">` envelope.
/// Only that exact envelope around the unchanged prompt (with normalized `\r\n`/`\r` -> `\n`
/// line endings) is equivalent. A receipt whose inner text was rewritten, such as one with
/// extracted images, is not; see [`classify_submitted_prompt`] for the weaker text-only receipt
/// of that case.
pub fn matches_submitted_prompt(expected: &str, observed: &str) -> bool {
    let expected = nexus_common::input_receipt::normalize_line_endings(expected);
    let observed_norm = nexus_common::input_receipt::normalize_line_endings(observed);
    if matches_unwrapped(expected.as_ref(), observed_norm.as_ref()) {
        return true;
    }
    if let Some(inner) = pasted_content(observed) {
        let inner = nexus_common::input_receipt::normalize_line_endings(inner);
        return matches_unwrapped(expected.as_ref(), inner.as_ref());
    }
    pasted_content(observed_norm.as_ref())
        .is_some_and(|inner| matches_unwrapped(expected.as_ref(), inner))
}

/// What one native `UserPromptSubmit` prompt proves about the submitted text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptReceipt {
    /// [`matches_submitted_prompt`]: every authored byte came back.
    Exact,
    /// Line-preserving whitespace and line-ending normalized match: every authored nonblank line
    /// came back in exact order with every non-whitespace token in order on its line, differing
    /// only in line endings (`\r\n`/`\r`/`\n`), tabs vs spaces, NBSP, or blank/surrounding
    /// whitespace (bare or inside one `<pasted_content>` envelope). Merging distinct nonblank
    /// lines onto one line or empty/whitespace-only prompts never match here.
    Normalized,
    /// Claude extracted the image paths from the submitted text and reported one leading
    /// `[Image #N]` marker per extracted path plus the remaining text, which equals the
    /// expected text after the same rewrite (paths removed, lines right-trimmed, empty lines
    /// dropped). Proves that text only: not the authored blank lines or trailing whitespace, not
    /// which images (or bytes) Claude admitted, and not that it admitted any. Two prompts with
    /// the same words and different images give the same receipt.
    TextDelivered,
    NoMatch,
}

/// Classify `observed` against the submitted `expected` text. Exact rules always win. A
/// text-only receipt needs at least one candidate image path in `expected`, non-empty remaining
/// text, exactly one well-formed marker per candidate path and one of the two observed layouts:
///
/// - `[Image #a] [Image #b]\n\n<pasted_content id="ID">\n{text}\n</pasted_content id="ID">[\n]`
/// - `[Image #a] [Image #b]{text}` (older Claude, no envelope)
///
/// Marker ids are canonical positive decimals, strictly increasing, separated by one space.
///
/// Candidate image paths are a heuristic, because the submitted text is all the daemon has:
/// the space-delimited tokens that end a line (one or more, only trailing whitespace after them)
/// and that each start with `/`, have no whitespace or control character, and name a file ending
/// in `.png`, `.jpg`, `.jpeg`, `.gif` or `.webp` (any ASCII case). A path Claude extracts but this misses (quoted,
/// escaped, relative, `~`, Windows, mid-line), or one this counts but Claude keeps as text,
/// makes the receipt [`PromptReceipt::NoMatch`], never a broader match.
pub fn classify_submitted_prompt(expected: &str, observed: &str) -> PromptReceipt {
    if matches_submitted_prompt(expected, observed) {
        return PromptReceipt::Exact;
    }
    if matches_normalized_prompt(expected, observed) {
        return PromptReceipt::Normalized;
    }
    match image_extracted_text(expected) {
        Some((paths, text)) if !text.is_empty() && text_follows_markers(observed, paths, &text) => {
            PromptReceipt::TextDelivered
        }
        _ => PromptReceipt::NoMatch,
    }
}

/// Claude runs a local slash command without a `UserPromptSubmit` hook and records it in the
/// transcript as `<command-name>/verb</command-name>` with its `<command-args>` instead of the
/// typed text. `observed` matches `expected` only when it is that record for exactly the typed
/// verb and arguments (arguments compared after collapsing whitespace). Text that merely starts
/// with `/` but that Claude did not run as a command (a path, for example) never produces this
/// record, so it can only match as ordinary text.
pub fn matches_local_command(expected: &str, observed: &str) -> bool {
    let Some(body) = expected.trim().strip_prefix('/') else {
        return false;
    };
    let (verb, args) = body
        .split_once(char::is_whitespace)
        .map_or((body, ""), |(verb, args)| (verb, args.trim()));
    let mut chars = verb.chars();
    if !chars.next().is_some_and(|ch| ch.is_ascii_alphabetic())
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | ':'))
    {
        return false;
    }
    let tag = |name: &str| {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = observed.find(&open)? + open.len();
        let end = observed[start..].find(&close)? + start;
        Some(&observed[start..end])
    };
    let Some(name) = tag("command-name") else {
        return false;
    };
    if name.trim().trim_start_matches('/') != verb {
        return false;
    }
    let collapse = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    collapse(tag("command-args").unwrap_or("")) == collapse(args)
}

fn matches_normalized_prompt(expected: &str, observed: &str) -> bool {
    let expected_lines = normalize_prompt_lines(expected);
    if expected_lines.is_empty() {
        return false;
    }
    if normalize_prompt_lines(observed) == expected_lines {
        return true;
    }
    let trimmed = observed.trim_matches(is_receipt_whitespace);
    let candidate = pasted_content(observed).or_else(|| envelope_body(trimmed));
    candidate.is_some_and(|inner| normalize_prompt_lines(inner) == expected_lines)
}

fn is_horizontal_receipt_whitespace(ch: char) -> bool {
    matches!(ch, ' ' | '\t' | '\u{00A0}')
}

fn is_receipt_whitespace(ch: char) -> bool {
    is_horizontal_receipt_whitespace(ch) || matches!(ch, '\n' | '\r')
}

/// Normalize a prompt into its ordered sequence of nonblank logical lines, collapsing horizontal
/// receipt whitespace (`' '`, `'\t'`, `'\u{00A0}'`) within each line while preserving line
/// boundaries across `\r\n`, `\r`, and `\n`.
fn normalize_prompt_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for raw_line in text.split(['\r', '\n']) {
        let mut normalized = String::new();
        for token in raw_line
            .split(is_horizontal_receipt_whitespace)
            .filter(|s| !s.is_empty())
        {
            if !normalized.is_empty() {
                normalized.push(' ');
            }
            normalized.push_str(token);
        }
        if !normalized.is_empty() {
            lines.push(normalized);
        }
    }
    lines
}

fn matches_unwrapped(expected: &str, observed: &str) -> bool {
    let expected = nexus_common::input_receipt::normalize_line_endings(expected);
    let observed = nexus_common::input_receipt::normalize_line_endings(observed);
    observed == expected || observed.strip_suffix('\n') == Some(expected.as_ref())
}

/// The text inside `[\n\n]<pasted_content id="ID">\n…\n</pasted_content id="ID">[\n]`.
fn pasted_content(observed: &str) -> Option<&str> {
    envelope_body(observed.strip_prefix("\n\n").unwrap_or(observed))
}

/// The text inside `<pasted_content id="ID">\n…\n</pasted_content id="ID">[\n]`, never unwrapped
/// further.
fn envelope_body(observed: &str) -> Option<&str> {
    let body = observed.strip_suffix('\n').unwrap_or(observed);
    let rest = body.strip_prefix("<pasted_content id=\"")?;
    let (id, rest) = rest.split_once("\">\n")?;
    if id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return None;
    }
    rest.strip_suffix(&format!("\n</pasted_content id=\"{id}\">"))
}

/// Exactly `paths` leading markers, then either one blank line and one envelope whose body is
/// `text`, or `text` itself. The rewritten text never starts with LF, so the two do not overlap.
fn text_follows_markers(observed: &str, paths: usize, text: &str) -> bool {
    let mut rest = observed;
    let mut previous = 0;
    for index in 0..paths {
        let marker = if index == 0 {
            Some(rest)
        } else {
            rest.strip_prefix(' ')
        };
        let Some((id, after)) = marker.and_then(image_marker) else {
            return false;
        };
        if id <= previous {
            return false;
        }
        previous = id;
        rest = after;
    }
    match rest.strip_prefix("\n\n") {
        Some(enveloped) => envelope_body(enveloped) == Some(text),
        None => rest == text,
    }
}

/// `[Image #N]` with `N` a canonical positive ASCII decimal.
fn image_marker(text: &str) -> Option<(u64, &str)> {
    let (digits, rest) = text.strip_prefix("[Image #")?.split_once(']')?;
    if digits.is_empty()
        || digits.starts_with('0')
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    Some((digits.parse().ok()?, rest))
}

/// Candidate image path count and Claude's observed rewrite of `expected`: candidate paths
/// removed, every line right-trimmed, empty lines dropped. `None` without a candidate path.
fn image_extracted_text(expected: &str) -> Option<(usize, String)> {
    let mut paths = 0;
    let mut lines = Vec::new();
    for line in expected.split('\n') {
        let (kept, removed) = strip_trailing_image_paths(line);
        paths += removed;
        let kept = kept.trim_end();
        if !kept.is_empty() {
            lines.push(kept);
        }
    }
    (paths > 0).then(|| (paths, lines.join("\n")))
}

/// Remove the run of candidate image path tokens that ends `line`.
fn strip_trailing_image_paths(line: &str) -> (&str, usize) {
    let mut rest = line;
    let mut removed = 0;
    loop {
        let body = rest.trim_end();
        let start = body.rfind(' ').map_or(0, |space| space + 1);
        if !is_image_path(&body[start..]) {
            return (rest, removed);
        }
        removed += 1;
        rest = &body[..start];
    }
}

const IMAGE_EXTENSIONS: [&str; 5] = ["png", "jpg", "jpeg", "gif", "webp"];

fn is_image_path(token: &str) -> bool {
    if !token.starts_with('/') || token.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let name = token.rsplit('/').next().unwrap_or_default();
    name.rsplit_once('.').is_some_and(|(stem, extension)| {
        !stem.is_empty()
            && IMAGE_EXTENSIONS
                .iter()
                .any(|known| extension.eq_ignore_ascii_case(known))
    })
}

/// Immediate post-driver admission outcome for headed Claude prompts before entering any
/// bounded receipt wait.
///
/// Modern headed Claude fires `UserPromptSubmit` immediately on mid-turn native enqueue while
/// deferring the `.jsonl` `attachment: queued_command` row until Claude absorbs the prompt
/// between tool calls or at turn end (often >30s). When native evidence proves the prompt entered
/// Claude's queue during an active turn (`OperatorPromptAdmission::NativeQueued` or
/// `is_queued_in_active_turn`), both operator and bus paths retain immediately on the unbounded
/// native-queue settlement path with no shorter timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostDriverAdmissionDecision {
    Written,
    Accepted,
    NativeQueued,
    WaitForReceipt,
}

/// Classify the immediate post-driver admission state for a headed Claude prompt so operator
/// (inline + held) and bus deliveries share one admission rule.
pub fn classify_post_driver_admission(
    admission: nexus_contracts::OperatorPromptAdmission,
    was_accepted: bool,
    is_queued_in_active_turn: bool,
) -> PostDriverAdmissionDecision {
    use nexus_contracts::OperatorPromptAdmission as Admission;
    match admission {
        Admission::Written => PostDriverAdmissionDecision::Written,
        Admission::NativeQueued => {
            if was_accepted {
                PostDriverAdmissionDecision::Accepted
            } else {
                PostDriverAdmissionDecision::NativeQueued
            }
        }
        Admission::Submitted => {
            if was_accepted {
                PostDriverAdmissionDecision::Accepted
            } else if is_queued_in_active_turn {
                PostDriverAdmissionDecision::NativeQueued
            } else {
                PostDriverAdmissionDecision::WaitForReceipt
            }
        }
    }
}

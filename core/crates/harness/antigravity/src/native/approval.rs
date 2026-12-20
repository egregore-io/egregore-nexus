//! Headed Antigravity (`agy`) approval prompt detection and standard ACP v1 translation
//! (`T-118` / `T-341` Slice 2A+2B + `agy 1.5.18` real PTY screens).
//!
//! Detects active interactive approval chrome on a headed `agy` PTY screen:
//! 1. **Direct main-agent permission menu (`AgyApprovalKind::DirectMenu`):**
//!    `Requesting permission for:` (or an allow-listed `agy 1.5.18` category header such as `MCP`
//!    with payload + verified permission question such as `Allow calling this tool?`) + numbered
//!    options (`> 1. Yes...` through `N. No, ...`) + `↑/↓ Navigate` + `esc to cancel` — approved
//!    via Enter (`\r`) ONLY when option 1 is focused, rejected/cancelled via Esc (`0x1b`).
//! 2. **Subagent approval card (`AgyApprovalKind::SubagentCard`):**
//!    - Real `agy 1.5.18` `┃`-bordered card (`┃ <subject> needs approval for <Tool>` ...
//!      `┃ ● Tool(cmd)` ... `┃ ctrl+k approve · alt+j manage`) directly above `agy`'s docked bottom
//!      chrome (`───`, composer, `● Agent(...) ... Blocked · ...`, `esc to cancel`), AND
//!    - Unbordered bottom-anchored cards (`<subject> needs approval for <Tool>` directly above
//!      `ctrl+k approve · alt+j manage`) with no ordinary composer below.
//!
//!    Subagent cards are approved via Ctrl+K (`0x0b`) and rejected/cancelled via Esc (`0x1b`).
//!
//! Translates detected prompts into:
//! 1. A strictly body-free [`HarnessHookRecord`] for record-first persistence (`T-209`).
//! 2. A normalized [`PermissionRequestRecord`] for [`nexus_harness_core::OneShotPermissionResponder`].
//! 3. Standard ACP v1 `session/request_permission` `params` (zero `_nexus/*` extensions).
//!
//! Fail-closed detection boundary:
//! - Rejects unbordered historical approval text retained above a live ordinary composer (`> ` /
//!   `❯ ` / trailing transcript output).
//! - Rejects fenced code blocks, quoted/markdown examples, prose sentences, and ambiguous
//!   multi-banner or multi-footer chrome.
//! - Separate screen-read and PTY-write steps are a best-effort pre-write re-verification, not an
//!   atomic proof against concurrent terminal redraws.

use std::sync::Arc;

use nexus_harness_core::{
    AcpMapping, CapabilitySupport, DetectedScreenApproval, DetectedScreenElicitation,
    ElicitationDecisionOutcome, HarnessHookCapabilities, HarnessHookRecord, HarnessMode,
    HookCapabilityEntry, HookKind, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord, ScreenApprovalDetector, ScreenWriteStep,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::native::bridge::{FLAT_HOOK_EVENTS, TOOL_HOOK_EVENTS};

/// Maximum UTF-8 character length of an extracted command/tool display summary.
pub const MAX_APPROVAL_SUMMARY_CHARS: usize = 300;

/// Pinned Antigravity CLI version verified for headed approval detection (`T-1918`).
pub const AGY_PINNED_VENDOR_VERSION: &str = "1.6.1";

/// Antigravity CLI versions verified against the headed screen-approval fallback detector.
pub const AGY_VERIFIED_SCREEN_VERSIONS: &[&str] = &["1.5.18", "1.5.20", "1.6.1"];

/// Parse a `major.minor.patch` semver tuple from an `agy --version` string (e.g. `"1.6.1"`,
/// `"agy 1.6.1"`, `"v1.6.1-rc1"`).
pub fn parse_agy_semver(raw: &str) -> Option<(u64, u64, u64)> {
    for token in raw.split_whitespace() {
        let cleaned = token
            .trim_start_matches(['v', 'V'])
            .split(['-', '+', ','])
            .next()
            .unwrap_or("");
        let mut parts = cleaned.split('.');
        let (Some(maj), Some(min), Some(pat), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if let (Ok(maj), Ok(min), Ok(pat)) = (maj.parse(), min.parse(), pat.parse()) {
            return Some((maj, min, pat));
        }
    }
    None
}

/// Fail when an installed `agy` version is newer than [`AGY_PINNED_VENDOR_VERSION`] (`T-1918`),
/// preventing silent screen-detector drift after `agy` auto-updates.
pub fn verify_agy_screen_detector_version(installed: &str) -> Result<(u64, u64, u64), String> {
    let installed_ver = parse_agy_semver(installed).ok_or_else(|| {
        format!(
            "unable to parse installed agy version '{installed}' (verified versions: {})",
            AGY_VERIFIED_SCREEN_VERSIONS.join(", ")
        )
    })?;
    let max_verified = parse_agy_semver(AGY_PINNED_VENDOR_VERSION)
        .expect("AGY_PINNED_VENDOR_VERSION must be valid semver");
    if installed_ver > max_verified {
        return Err(format!(
            "installed agy {}.{}.{} is newer than the detector's maximum verified version {} (verified: {}); verify agy PreToolUse hook and screen fallback before bumping AGY_PINNED_VENDOR_VERSION",
            installed_ver.0,
            installed_ver.1,
            installed_ver.2,
            AGY_PINNED_VENDOR_VERSION,
            AGY_VERIFIED_SCREEN_VERSIONS.join(", ")
        ));
    }
    Ok(installed_ver)
}

/// Probe the installed `agy` binary version on `PATH`, if available.
pub fn probe_installed_agy_version() -> Option<String> {
    let output = std::process::Command::new("agy")
        .arg("--version")
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !stdout.is_empty() {
        return Some(stdout);
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    (!stderr.is_empty()).then_some(stderr)
}

/// Visual chrome family and answer-back keystroke protocol for a headed `agy` approval prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgyApprovalKind {
    /// Subagent approval card (`needs approval for <Tool>` + `ctrl+k approve · alt+j manage`):
    /// approve with Ctrl+K (`0x0b`), reject/cancel with Esc (`0x1b`).
    SubagentCard,
    /// Direct main-agent numbered permission menu (`Requesting permission for:` or allow-listed
    /// category header such as `MCP` + `> 1. Yes...` + `↑/↓ Navigate` + `esc to cancel`): approve
    /// with Enter (`\r`) ONLY when option 1 is focused, reject/cancel with Esc (`0x1b`).
    DirectMenu,
    /// Generic attention fallback when `agy 1.6.1+`'s docked status bar displays `⚑ <N> needs you`
    /// (`N >= 1`) but no structured approval or `ask_question` prompt was recognized (`T-1918`).
    /// Never auto-approved and never sends PTY keystrokes; surfaces an "open terminal" card in Lens.
    GenericNeedsYou,
}

impl AgyApprovalKind {
    /// Stable snake_case prompt-kind tag serialized into hook/journal metadata.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SubagentCard => "subagent_card",
            Self::DirectMenu => "direct_menu",
            Self::GenericNeedsYou => "generic_needs_you",
        }
    }

    /// Parse a snake_case prompt-kind tag produced by [`Self::as_str`].
    pub fn from_str_tag(tag: &str) -> Option<Self> {
        match tag {
            "subagent_card" => Some(Self::SubagentCard),
            "direct_menu" => Some(Self::DirectMenu),
            "generic_needs_you" => Some(Self::GenericNeedsYou),
            _ => None,
        }
    }

    const fn fingerprint_tag(self) -> &'static str {
        self.as_str()
    }
}

/// [`ScreenApprovalDetector`] implementation for headed Antigravity (`agy 1.5.18`) screens.
#[derive(Debug, Default, Clone, Copy)]
pub struct AgyScreenApprovalDetector;

/// Construct a shared [`ScreenApprovalDetector`] for headed Antigravity (`agy`) runtimes.
pub fn agy_screen_approval_detector() -> Arc<dyn ScreenApprovalDetector> {
    Arc::new(AgyScreenApprovalDetector)
}

impl ScreenApprovalDetector for AgyScreenApprovalDetector {
    fn harness_id(&self) -> &'static str {
        crate::HARNESS_ID
    }

    fn detect_screen_approval(&self, screen: &str) -> Option<DetectedScreenApproval> {
        let detected = detect_agy_approval_screen(screen)?;
        Some(DetectedScreenApproval {
            harness: crate::HARNESS_ID.to_string(),
            prompt_kind: detected.kind.as_str().to_string(),
            subject: detected.subject.clone(),
            tool: detected.tool.clone(),
            command: detected.command.clone(),
            selected_option: detected.selected_option,
            can_approve_directly: detected.can_approve_directly(),
            elevation_reason: detected.elevation_reason.clone(),
            fingerprint: detected.fingerprint,
            region_hash: detected.region_hash,
        })
    }

    fn to_acp_records(
        &self,
        detected: &DetectedScreenApproval,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> (HarnessHookRecord, PermissionRequestRecord, Value) {
        let kind = AgyApprovalKind::from_str_tag(&detected.prompt_kind)
            .unwrap_or(AgyApprovalKind::SubagentCard);
        let agy_detected = DetectedAgyApproval {
            kind,
            subject: detected.subject.clone(),
            tool: detected.tool.clone(),
            command: detected.command.clone(),
            selected_option: detected.selected_option,
            elevation_reason: detected.elevation_reason.clone(),
            fingerprint: detected.fingerprint.clone(),
            region_hash: detected.region_hash.clone(),
        };
        agy_approval_to_acp_records(
            &agy_detected,
            session_id,
            runtime_id,
            request_id,
            recorded_at_ms,
            deadline_ms,
        )
    }

    fn answer_bytes_for_decision(
        &self,
        prompt_kind: &str,
        outcome: &PermissionDecisionOutcome,
    ) -> Vec<u8> {
        // Generic "⚑ N needs you" attention cards NEVER send blind PTY keystrokes.
        if AgyApprovalKind::from_str_tag(prompt_kind) == Some(AgyApprovalKind::GenericNeedsYou) {
            return Vec::new();
        }
        let is_approve = matches!(
            outcome,
            PermissionDecisionOutcome::Selected { option_id, .. }
                if option_id == "allow_once" || option_id == "allow_always"
        );
        if is_approve {
            match AgyApprovalKind::from_str_tag(prompt_kind) {
                Some(AgyApprovalKind::SubagentCard) => vec![0x0b], // Ctrl+K approve
                Some(AgyApprovalKind::DirectMenu) => b"\r".to_vec(), // Enter confirms focused option 1
                Some(AgyApprovalKind::GenericNeedsYou) | None => Vec::new(),
            }
        } else {
            vec![0x1b] // Esc reject / cancel
        }
    }

    fn detect_screen_elicitation(&self, screen: &str) -> Option<DetectedScreenElicitation> {
        crate::native::ask_question::detect_agy_ask_question_screen(screen)
    }

    fn elicitation_to_acp_records(
        &self,
        detected: &DetectedScreenElicitation,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Option<(HarnessHookRecord, PermissionRequestRecord, Value)> {
        crate::native::ask_question::agy_ask_question_to_acp_records(
            detected,
            session_id,
            runtime_id,
            request_id,
            recorded_at_ms,
            deadline_ms,
        )
    }

    fn answer_plan_for_elicitation(
        &self,
        live: &DetectedScreenElicitation,
        outcome: &ElicitationDecisionOutcome,
    ) -> Result<Vec<ScreenWriteStep>, String> {
        crate::native::ask_question::agy_ask_question_answer_plan(live, outcome)
    }
}

/// One live approval prompt detected on a headed `agy` terminal screen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedAgyApproval {
    /// Which `agy` approval chrome family was detected (`SubagentCard` vs `DirectMenu`).
    pub kind: AgyApprovalKind,
    /// Subject prefix before `"needs approval for"`, e.g. `Some("self")` or `Some("pulse")`.
    pub subject: Option<String>,
    /// Tool name requested for approval, e.g. `"Bash"`, `"Edit"`, `"Write"`.
    pub tool: String,
    /// Bounded, control-character-free command or argument display summary, if visible on screen.
    pub command: Option<String>,
    /// 1-based focused menu option index for `DirectMenu` prompts (e.g. `Some(1)` for `> 1.`).
    pub selected_option: Option<usize>,
    /// Optional structured elevation reason when the prompt requests elevated privileges
    /// (e.g. `"sandbox_bypass"`, `"admin_elevation"`, `"remote_debugging"`).
    pub elevation_reason: Option<String>,
    /// Deterministic SHA-256 hex prefix (16 chars) over `(kind, subject, tool, untruncated command)`.
    pub fingerprint: String,
    /// Deterministic SHA-256 hex prefix (16 chars) over the active approval card/menu lines
    /// (excluding volatile status-bar timers such as `Blocked · Bash · 5s`).
    pub region_hash: String,
}

impl DetectedAgyApproval {
    /// Returns `true` iff this detected prompt can be surfaced to Lens safely (`SubagentCard` and
    /// `GenericNeedsYou` are always surfaceable — `GenericNeedsYou` never auto-approves or writes
    /// keystrokes; `DirectMenu` requires `selected_option == Some(1)`).
    pub fn can_approve_directly(&self) -> bool {
        match self.kind {
            AgyApprovalKind::SubagentCard | AgyApprovalKind::GenericNeedsYou => true,
            AgyApprovalKind::DirectMenu => self.selected_option == Some(1),
        }
    }
}

/// Return Antigravity's verified hook-capability matrix for `mode`.
pub fn agy_hook_capabilities(mode: HarnessMode) -> HarnessHookCapabilities {
    match mode {
        HarnessMode::Headed => {
            let mut entries: Vec<HookCapabilityEntry> = FLAT_HOOK_EVENTS
                .iter()
                .chain(TOOL_HOOK_EVENTS.iter())
                .map(|event| HookCapabilityEntry {
                    kind: HookKind::Listener,
                    event: (*event).to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionUpdate,
                })
                .collect();
            entries.push(HookCapabilityEntry {
                kind: HookKind::Request,
                event: "PreToolUse".to_string(),
                support: CapabilitySupport::Native,
                acp_mapping: AcpMapping::SessionRequestPermission,
            });
            entries.push(HookCapabilityEntry {
                kind: HookKind::Request,
                event: "session/request_permission".to_string(),
                support: CapabilitySupport::Emulated {
                    boundary:
                        "agy PTY approval chrome fallback (DirectMenu Enter/Esc + SubagentCard Ctrl+K/Esc + GenericNeedsYou open-terminal card, non-atomic)"
                            .to_string(),
                },
                acp_mapping: AcpMapping::SessionRequestPermission,
            });
            entries.push(HookCapabilityEntry {
                kind: HookKind::Request,
                event: "elicitation/create".to_string(),
                support: CapabilitySupport::Emulated {
                    boundary:
                        "agy PTY ask_question chrome detector (single/multi-select + gated write-in, non-atomic)"
                            .to_string(),
                },
                acp_mapping: AcpMapping::ElicitationCreate,
            });
            HarnessHookCapabilities {
                schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
                harness: crate::HARNESS_ID.to_string(),
                mode,
                vendor_version: Some(AGY_PINNED_VENDOR_VERSION.to_string()),
                entries,
            }
        }
        HarnessMode::HeadlessAcp => HarnessHookCapabilities {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: crate::HARNESS_ID.to_string(),
            mode,
            vendor_version: Some(AGY_PINNED_VENDOR_VERSION.to_string()),
            entries: vec![
                HookCapabilityEntry {
                    kind: HookKind::Request,
                    event: "session/request_permission".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionRequestPermission,
                },
                HookCapabilityEntry {
                    kind: HookKind::Listener,
                    event: "session/update".to_string(),
                    support: CapabilitySupport::Native,
                    acp_mapping: AcpMapping::SessionUpdate,
                },
            ],
        },
        HarnessMode::AppServer => HarnessHookCapabilities::unavailable(crate::HARNESS_ID, mode),
    }
}

#[derive(Debug, Clone, Copy)]
struct IndexedLine<'a> {
    idx: usize,
    trimmed: &'a str,
    in_fence: bool,
}

/// Inspect visible `agy` terminal text for an active interactive approval prompt.
///
/// Recognizes:
/// 1. Real `agy 1.5.18` `┃`-bordered subagent approval cards directly above `agy`'s docked bottom
///    chrome (`AgyApprovalKind::SubagentCard`).
/// 2. Unbordered bottom-anchored subagent approval cards with no ordinary composer below
///    (`AgyApprovalKind::SubagentCard`).
/// 3. Real `agy 1.5.18` direct main-agent numbered permission menus (`AgyApprovalKind::DirectMenu`).
///
/// Fails closed (`None`) on unbordered historical banners above an ordinary composer/output,
/// fenced/unclosed code blocks, quoted/prose text, and ambiguous chrome.
pub fn detect_agy_approval_screen(screen: &str) -> Option<DetectedAgyApproval> {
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

    if non_empty.is_empty() {
        return None;
    }

    detect_bordered_subagent_card(&lines, &non_empty)
        .or_else(|| detect_unbordered_subagent_card(&lines, &non_empty))
        .or_else(|| detect_direct_permission_menu(&lines, &non_empty))
        .or_else(|| {
            if crate::native::ask_question::detect_agy_ask_question_screen(screen).is_none() {
                detect_generic_needs_you_status_bar(&non_empty)
            } else {
                None
            }
        })
}

/// Detect real `agy 1.5.18` `┃`-bordered (`U+2503`) subagent approval card sitting directly above
/// `agy`'s docked bottom chrome (`───`, composer, `● Agent(...) ... Blocked · ...`, status bar).
fn detect_bordered_subagent_card(
    lines: &[&str],
    non_empty: &[IndexedLine<'_>],
) -> Option<DetectedAgyApproval> {
    let scan_start = non_empty.len().saturating_sub(18);
    let footer_ne_idx = (scan_start..non_empty.len()).rev().find(|&pos| {
        let entry = non_empty[pos];
        !entry.in_fence
            && has_heavy_left_border(entry.trimmed)
            && is_active_approval_footer_line(entry.trimmed)
    })?;

    // Pre-screen lines below the `┃`-bordered footer: at most 10 lines, no fences, and every row
    // must belong to `agy`'s live docked bottom-chrome set. Positive live-blocked verification runs
    // once `(subject, tool)` is parsed from the card below.
    let below = &non_empty[footer_ne_idx + 1..];
    if below.len() > 10
        || below
            .iter()
            .any(|entry| entry.in_fence || !is_agy_docked_bottom_chrome_line(entry.trimmed))
    {
        return None;
    }

    let footer_entry = non_empty[footer_ne_idx];
    // Walk contiguously upward through `┃`-prefixed lines in `lines` to find the card top.
    let mut top_line_idx = footer_entry.idx;
    while top_line_idx > 0 {
        let prev = lines[top_line_idx - 1].trim();
        if has_heavy_left_border(prev) {
            top_line_idx -= 1;
            if footer_entry.idx - top_line_idx >= 16 {
                break;
            }
        } else {
            break;
        }
    }

    // Find the banner inside `[top_line_idx..footer_entry.idx]` and check ambiguity.
    let mut found_banner: Option<(usize, Option<String>, String)> = None;
    let mut banner_count = 0usize;
    let mut footer_count = 0usize;

    for entry in non_empty.iter().filter(|e| {
        e.idx >= top_line_idx && e.idx <= footer_entry.idx && has_heavy_left_border(e.trimmed)
    }) {
        if entry.in_fence {
            return None;
        }
        if let Some((subj, tool)) = parse_approval_banner_line(entry.trimmed) {
            banner_count += 1;
            found_banner = Some((entry.idx, subj, tool));
        }
        if is_active_approval_footer_line(entry.trimmed) {
            footer_count += 1;
        }
    }

    if banner_count != 1 || footer_count != 1 {
        return None;
    }
    let (banner_line_idx, subject, tool) = found_banner?;

    // R1 liveness invariant: whenever an ordinary composer or docked bottom chrome lies below a
    // `┃`-bordered card, require positive verified live-blocked subagent chrome matching this
    // card's `(subject, tool)` plus an active subagent status bar at the bottom.
    if !verify_bordered_card_bottom_chrome(below, subject.as_deref(), &tool) {
        return None;
    }

    // Reject if another bordered approval card also appears in the bottom window.
    let window_footers = non_empty[scan_start..=footer_ne_idx]
        .iter()
        .filter(|e| {
            !e.in_fence
                && has_heavy_left_border(e.trimmed)
                && is_active_approval_footer_line(e.trimmed)
        })
        .count();
    if window_footers != 1 {
        return None;
    }

    let (command_display, command_raw) =
        extract_bordered_card_command(lines, banner_line_idx, footer_entry.idx, &tool);
    let fingerprint = compute_fingerprint(
        AgyApprovalKind::SubagentCard,
        subject.as_deref(),
        &tool,
        command_raw.as_deref(),
        None,
    );
    // Hash ONLY the card lines (excluding volatile bottom-chrome timers like `Blocked · Bash · 5s`).
    let region_hash = compute_region_hash(
        lines,
        banner_line_idx,
        footer_entry.idx,
        command_raw.as_deref(),
    );

    Some(DetectedAgyApproval {
        kind: AgyApprovalKind::SubagentCard,
        subject,
        tool,
        command: command_display,
        selected_option: None,
        elevation_reason: None,
        fingerprint,
        region_hash,
    })
}

/// Detect unbordered bottom-anchored subagent approval card with NO ordinary composer below.
fn detect_unbordered_subagent_card(
    lines: &[&str],
    non_empty: &[IndexedLine<'_>],
) -> Option<DetectedAgyApproval> {
    // Reject if a live ordinary composer prompt appears anywhere in the bottom active region.
    let bottom_scan_start = non_empty.len().saturating_sub(6);
    if non_empty[bottom_scan_start..]
        .iter()
        .any(|entry| is_ordinary_composer_line(entry.trimmed))
    {
        return None;
    }

    // Allow at most 1 bottom border/horizontal-rule line beneath the approval footer.
    let mut footer_ne_idx = non_empty.len() - 1;
    if is_horizontal_rule_line(non_empty[footer_ne_idx].trimmed) {
        if footer_ne_idx == 0 {
            return None;
        }
        footer_ne_idx -= 1;
    }

    let footer_entry = non_empty[footer_ne_idx];
    if footer_entry.in_fence || !is_active_approval_footer_line(footer_entry.trimmed) {
        return None;
    }

    // Banner must sit directly above the footer (skipping at most 1 horizontal divider line).
    if footer_ne_idx == 0 {
        return None;
    }
    let mut banner_ne_idx = footer_ne_idx - 1;
    if is_horizontal_rule_line(non_empty[banner_ne_idx].trimmed) {
        if banner_ne_idx == 0 {
            return None;
        }
        banner_ne_idx -= 1;
    }

    let banner_entry = non_empty[banner_ne_idx];
    if banner_entry.in_fence {
        return None;
    }
    let (subject, tool) = parse_approval_banner_line(banner_entry.trimmed)?;

    // Reject ambiguous chrome: within the bottom approval window, there must be exactly one
    // approval banner and exactly one approval footer.
    let ambiguity_start = banner_ne_idx.saturating_sub(6);
    let mut banner_count = 0usize;
    let mut footer_count = 0usize;
    for entry in &non_empty[ambiguity_start..] {
        if entry.in_fence {
            continue;
        }
        if parse_approval_banner_line(entry.trimmed).is_some() {
            banner_count += 1;
        }
        if is_active_approval_footer_line(entry.trimmed) {
            footer_count += 1;
        }
    }
    if banner_count != 1 || footer_count != 1 {
        return None;
    }

    let (command_display, command_raw) = extract_command_summary(non_empty, banner_ne_idx, &tool);
    let fingerprint = compute_fingerprint(
        AgyApprovalKind::SubagentCard,
        subject.as_deref(),
        &tool,
        command_raw.as_deref(),
        None,
    );
    let region_hash = compute_region_hash(
        lines,
        banner_entry.idx.saturating_sub(6),
        footer_entry.idx,
        command_raw.as_deref(),
    );

    Some(DetectedAgyApproval {
        kind: AgyApprovalKind::SubagentCard,
        subject,
        tool,
        command: command_display,
        selected_option: None,
        elevation_reason: None,
        fingerprint,
        region_hash,
    })
}

/// Maximum number of non-empty lines scanned upward above the question line when locating a
/// direct-menu permission header (`Edit: <path>`, `Requested Permission:`, category header, etc.).
const DIRECT_MENU_HEADER_SCAN_LINES: usize = 60;

enum DirectMenuHeader<'a> {
    Requesting {
        header_ne_idx: usize,
        category_line: Option<&'a str>,
        inline_payload: Option<&'a str>,
    },
    PrefixedFile {
        header_ne_idx: usize,
        tool: &'static str,
        file_path: &'a str,
    },
    Category {
        header_ne_idx: usize,
        category_line: &'a str,
        allow_diff_payload: bool,
    },
    ScrolledOffTop,
}

/// Detect real `agy 1.5.18` / `1.5.20` direct main-agent numbered permission menu:
/// - `Requesting permission for:` / `Requested Permission:` / `Requested Permission (Editable):`
/// - `agy 1.5.20` prefixed headers (`Edit: <path>`, `Write: <path>`, `Create: <path>`,
///   `Read: <path>`, `File: <path>`)
/// - Allow-listed category headers (`MCP`, `URL`, `Command`, `Edit`, `Write`, `Read`, `File`, ...)
/// - Tall-diff scrolled-off-header fallback when the bottom permission chrome is strictly verified
///   and the preview extends to line 0 of the viewport without an enclosing prose fence.
fn detect_direct_permission_menu(
    lines: &[&str],
    non_empty: &[IndexedLine<'_>],
) -> Option<DetectedAgyApproval> {
    if non_empty.len() < 5 {
        return None;
    }

    // Bottom-most non-rule line must be either `esc to cancel` / `esc to reject` (agy 1.5.18/20)
    // OR `esc to cancel` / `esc to reject` directly above `agy 1.6.1`'s docked mode status bar
    // (`auto · <model> · <effort> · ⚑ 1 needs you · alt+[ agents`), with no ordinary composer below.
    let mut status_ne_idx = non_empty.len() - 1;
    if is_horizontal_rule_line(non_empty[status_ne_idx].trimmed) {
        if status_ne_idx == 0 {
            return None;
        }
        status_ne_idx -= 1;
    }
    if !is_code_fence_line(non_empty[status_ne_idx].trimmed)
        && !is_direct_menu_status_line(non_empty[status_ne_idx].trimmed)
        && is_agy_mode_status_bar_line(non_empty[status_ne_idx].trimmed)
    {
        if status_ne_idx == 0 {
            return None;
        }
        status_ne_idx -= 1;
        if is_horizontal_rule_line(non_empty[status_ne_idx].trimmed) {
            if status_ne_idx == 0 {
                return None;
            }
            status_ne_idx -= 1;
        }
    }
    let status_entry = non_empty[status_ne_idx];
    if is_code_fence_line(status_entry.trimmed) || !is_direct_menu_status_line(status_entry.trimmed)
    {
        return None;
    }

    // Directly above status bar (skipping at most 1 horizontal rule): menu navigation footer.
    if status_ne_idx == 0 {
        return None;
    }
    let mut nav_ne_idx = status_ne_idx - 1;
    if is_horizontal_rule_line(non_empty[nav_ne_idx].trimmed) {
        if nav_ne_idx == 0 {
            return None;
        }
        nav_ne_idx -= 1;
    }
    let nav_entry = non_empty[nav_ne_idx];
    if is_code_fence_line(nav_entry.trimmed) || !is_direct_menu_nav_footer(nav_entry.trimmed) {
        return None;
    }

    // Reject if an ordinary composer prompt or code fence appears anywhere at or below the nav footer.
    if non_empty[nav_ne_idx..]
        .iter()
        .any(|e| is_ordinary_composer_line(e.trimmed) || is_code_fence_line(e.trimmed))
    {
        return None;
    }

    // Collect numbered options directly above the nav footer, tolerating soft-wrapped
    // continuation lines (e.g. 80-column PTY wrapping of long `always allow` option text).
    let mut opt_rows: Vec<(usize, bool, usize, &str)> = Vec::new();
    let mut wrapped_since_last_opt = 0usize;
    let mut scanned = 0usize;
    let mut cursor = nav_ne_idx;
    while cursor > 0 && scanned < 28 {
        cursor -= 1;
        scanned += 1;
        let entry = non_empty[cursor];
        if is_code_fence_line(entry.trimmed) {
            return None;
        }
        if is_direct_menu_question_line(entry.trimmed) {
            break;
        }
        if let Some((focused, num, label)) = parse_numbered_menu_option(entry.trimmed) {
            opt_rows.push((cursor, focused, num, label));
            wrapped_since_last_opt = 0;
            if opt_rows.len() > 10 {
                return None;
            }
        } else if opt_rows.last().is_some_and(|r| r.2 == 1)
            || is_horizontal_rule_line(entry.trimmed)
            || is_ordinary_composer_line(entry.trimmed)
            || is_requesting_permission_header(entry.trimmed)
            || parse_direct_menu_prefixed_header(entry.trimmed).is_some()
            || is_direct_menu_category_header(entry.trimmed)
            || wrapped_since_last_opt >= 3
        {
            break;
        } else {
            wrapped_since_last_opt += 1;
        }
    }
    opt_rows.reverse();

    if opt_rows.len() < 2 {
        return None;
    }
    // Validate sequential numbering 1..=N, positive option 1, negative last option, and exactly 1
    // focused option.
    let mut focused_option: Option<usize> = None;
    let mut focused_count = 0usize;
    for (idx, &(_, focused, num, _)) in opt_rows.iter().enumerate() {
        if num != idx + 1 {
            return None;
        }
        if focused {
            focused_count += 1;
            focused_option = Some(num);
        }
    }
    if focused_count != 1 {
        return None;
    }
    let first_label_lower = opt_rows.first()?.3.to_ascii_lowercase();
    if !(first_label_lower.starts_with("yes")
        || first_label_lower.starts_with("allow")
        || first_label_lower.starts_with("approve"))
    {
        return None;
    }
    let last_label_lower = opt_rows.last()?.3.to_ascii_lowercase();
    if !(last_label_lower.starts_with("no")
        || last_label_lower.starts_with("cancel")
        || last_label_lower.starts_with("reject")
        || last_label_lower.starts_with("deny"))
    {
        return None;
    }

    let first_opt_ne_idx = opt_rows[0].0;
    if first_opt_ne_idx == 0 {
        return None;
    }

    // Directly above option 1: question line ending with `?` (e.g. `Run this command?`).
    let question_ne_idx = first_opt_ne_idx - 1;
    let question_entry = non_empty[question_ne_idx];
    if is_code_fence_line(question_entry.trimmed)
        || !is_direct_menu_question_line(question_entry.trimmed)
    {
        return None;
    }

    // Locate the permission header within up to 60 non-empty lines above the question, stopping at
    // screen top or an earlier menu footer/status line/transcript tool bullet.
    let req_search_start = question_ne_idx.saturating_sub(DIRECT_MENU_HEADER_SCAN_LINES);
    let known_question = is_known_direct_permission_question(question_entry.trimmed);
    let q_inferred_tool = infer_direct_menu_tool(None, question_entry.trimmed);
    let question_allows_diff = matches!(
        q_inferred_tool.as_str(),
        "Edit" | "Write" | "Read" | "File" | "Bash" | "Tool"
    );

    let mut header: Option<DirectMenuHeader<'_>> = None;
    let mut hit_barrier_before_top = false;

    // Pass 1: Look for an explicit `Requesting permission for:` / `Requested Permission:` /
    // `Requested Permission (Editable):` header or an `agy 1.5.20` prefixed file header
    // (`Edit: <path>`, `Write: <path>`, `Create: <path>`, `Read: <path>`, `File: <path>`).
    // Diff previews between header and question may contain `---`, `+++`, `───`, `> `, or `` ``` ``.
    let mut best_prefixed: Option<(usize, &'static str, &str)> = None;
    for pos in (req_search_start..question_ne_idx).rev() {
        let entry = non_empty[pos];
        if is_direct_menu_nav_footer(entry.trimmed)
            || is_direct_menu_status_line(entry.trimmed)
            || is_agy_transcript_tool_bullet(entry.trimmed)
        {
            hit_barrier_before_top = true;
            break;
        }
        if let Some(inline_payload) = parse_requesting_permission_header(entry.trimmed) {
            if entry.in_fence {
                return None;
            }
            // In agy 1.6.1, `Reason: ...` may sit between the category header (`Command`, `MCP`,
            // etc.) and `Requesting permission for: ...`. Walk upward past at most 4 non-rule
            // lines to find an allow-listed category header, falling back to the immediate line
            // above if it is not a `Reason:` line.
            let mut cat: Option<&str> = None;
            let lookback_start = pos.saturating_sub(5);
            for cpos in (lookback_start..pos).rev() {
                let ce = non_empty[cpos];
                if ce.in_fence || is_horizontal_rule_line(ce.trimmed) {
                    break;
                }
                if is_direct_menu_category_header(ce.trimmed) {
                    cat = Some(ce.trimmed);
                    break;
                }
                if cpos + 1 == pos && !ce.trimmed.to_ascii_lowercase().starts_with("reason:") {
                    cat = Some(ce.trimmed);
                }
            }
            header = Some(DirectMenuHeader::Requesting {
                header_ne_idx: pos,
                category_line: cat,
                inline_payload,
            });
            break;
        }
        if known_question {
            if let Some((tool, file_path)) = parse_direct_menu_prefixed_header(entry.trimmed) {
                if entry.in_fence {
                    return None;
                }
                let followed_by_rule = pos + 1 < question_ne_idx
                    && is_horizontal_rule_line(non_empty[pos + 1].trimmed);
                let matches_q_tool = tool == q_inferred_tool
                    || (q_inferred_tool == "File" && matches!(tool, "Read" | "File"));
                // Prefer the explicit header directly above a rule divider or matching the question;
                // keep scanning upward within the window so a `File: ...` line inside a diff body
                // does not shadow the top-of-diff `Edit: <path>` header.
                let replace = match best_prefixed {
                    None => true,
                    Some((prev_pos, prev_tool, _)) => {
                        let prev_followed_by_rule = prev_pos + 1 < question_ne_idx
                            && is_horizontal_rule_line(non_empty[prev_pos + 1].trimmed);
                        let prev_matches = prev_tool == q_inferred_tool
                            || (q_inferred_tool == "File" && matches!(prev_tool, "Read" | "File"));
                        (followed_by_rule && !prev_followed_by_rule)
                            || (matches_q_tool && !prev_matches)
                    }
                };
                if replace {
                    best_prefixed = Some((pos, tool, file_path));
                }
            }
        }
    }
    if header.is_none() {
        if let Some((pos, tool, file_path)) = best_prefixed {
            header = Some(DirectMenuHeader::PrefixedFile {
                header_ne_idx: pos,
                tool,
                file_path,
            });
        }
    }

    // Pass 2: Allow-listed category header (e.g. `MCP`, `URL`, `Command`, `Edit`, `Write`, `File`).
    if header.is_none() && known_question {
        if !question_allows_diff {
            // Strict non-diff category scan (e.g. `MCP`, `URL`, `Browser`): preserve exact
            // fail-closed divider/composer/fence rules.
            let strict_start = question_ne_idx.saturating_sub(10);
            let mut found_cat: Option<usize> = None;
            for pos in (strict_start..question_ne_idx).rev() {
                let entry = non_empty[pos];
                if entry.in_fence
                    || is_ordinary_composer_line(entry.trimmed)
                    || parse_numbered_menu_option(entry.trimmed).is_some()
                {
                    break;
                }
                if is_horizontal_rule_line(entry.trimmed) {
                    if let Some(cat_pos) = pos.checked_sub(1) {
                        let cat_entry = non_empty[cat_pos];
                        if !cat_entry.in_fence && is_direct_menu_category_header(cat_entry.trimmed)
                        {
                            found_cat = Some(cat_pos);
                        }
                    }
                    break;
                }
                if is_direct_menu_category_header(entry.trimmed) {
                    found_cat = Some(pos);
                    break;
                }
            }
            let cat_ne_idx = found_cat?;
            header = Some(DirectMenuHeader::Category {
                header_ne_idx: cat_ne_idx,
                category_line: non_empty[cat_ne_idx].trimmed,
                allow_diff_payload: false,
            });
        } else {
            // Diff/file/command category scan (up to 60 lines).
            let mut found_cat: Option<usize> = None;
            for pos in (req_search_start..question_ne_idx).rev() {
                let entry = non_empty[pos];
                if is_direct_menu_nav_footer(entry.trimmed)
                    || is_direct_menu_status_line(entry.trimmed)
                    || is_agy_transcript_tool_bullet(entry.trimmed)
                {
                    break;
                }
                if is_direct_menu_category_header(entry.trimmed) {
                    if entry.in_fence {
                        return None;
                    }
                    found_cat = Some(pos);
                    break;
                }
            }
            let question_is_file_diff = matches!(
                q_inferred_tool.as_str(),
                "Edit" | "Write" | "Read" | "File"
            );
            if let Some(cat_ne_idx) = found_cat {
                header = Some(DirectMenuHeader::Category {
                    header_ne_idx: cat_ne_idx,
                    category_line: non_empty[cat_ne_idx].trimmed,
                    allow_diff_payload: true,
                });
            } else if question_is_file_diff
                && !hit_barrier_before_top
                && req_search_start == 0
                && question_ne_idx > 0
            {
                // Tall-diff scrolled-off-header fallback: restricted strictly to file-diff
                // questions whose header scrolled above line 0 of the viewport, while bottom menu
                // chrome is strictly verified. Unconditionally requires positive diff evidence
                // (`has_diff_preview_markers` or `full diff` in nav footer); if an unclosed bare
                // code fence exists in the preview, positive diff markers MUST already appear
                // BEFORE the first bare fence line so an enclosing prose fence containing
                // diff-like examples always fails closed.
                if is_code_fence_line(non_empty[0].trimmed) {
                    return None;
                }
                let preview = &non_empty[..question_ne_idx];
                let nav_has_full_diff = nav_entry
                    .trimmed
                    .to_ascii_lowercase()
                    .contains("full diff");
                if !nav_has_full_diff && !has_diff_preview_markers(preview) {
                    return None;
                }
                if question_entry.in_fence {
                    let first_fence_pos = preview
                        .iter()
                        .position(|e| is_code_fence_line(e.trimmed));
                    let last_fence_pos = preview
                        .iter()
                        .rposition(|e| is_code_fence_line(e.trimmed));
                    let first_pos = first_fence_pos?;
                    if first_pos == 0
                        || last_fence_pos.is_none_or(|p| p + 1 == question_ne_idx)
                        || !has_diff_preview_markers(&preview[..first_pos])
                    {
                        return None;
                    }
                }
                header = Some(DirectMenuHeader::ScrolledOffTop);
            }
        }
    }

    let header = header?;
    let elevation_reason = direct_menu_elevation_reason(question_entry.trimmed).map(str::to_string);

    let (region_start_line, tool, raw_payload, display_payload) = match header {
        DirectMenuHeader::Requesting {
            header_ne_idx,
            category_line,
            inline_payload,
        } => {
            let raw_payload_entries = &non_empty[header_ne_idx + 1..question_ne_idx];
            let payload_entries = if raw_payload_entries
                .first()
                .is_some_and(|e| is_horizontal_rule_line(e.trimmed))
            {
                &raw_payload_entries[1..]
            } else {
                raw_payload_entries
            };
            let mut parts: Vec<&str> = Vec::new();
            if let Some(inline) = inline_payload {
                parts.push(inline);
            }
            parts.extend(payload_entries.iter().map(|e| e.trimmed));
            let raw_payload = if parts.is_empty() {
                None
            } else {
                let raw = sanitize_unbounded(&parts.join(" "));
                (!raw.is_empty()).then_some(raw)
            };
            let display_payload = raw_payload
                .as_deref()
                .map(|raw| sanitize_bounded(raw, MAX_APPROVAL_SUMMARY_CHARS));
            let tool = infer_direct_menu_tool(category_line, question_entry.trimmed);
            (
                non_empty[header_ne_idx].idx,
                tool,
                raw_payload,
                display_payload,
            )
        }
        DirectMenuHeader::PrefixedFile {
            header_ne_idx,
            tool,
            file_path,
        } => {
            let raw_payload_entries = &non_empty[header_ne_idx + 1..question_ne_idx];
            let payload_entries = if raw_payload_entries
                .first()
                .is_some_and(|e| is_horizontal_rule_line(e.trimmed))
            {
                &raw_payload_entries[1..]
            } else {
                raw_payload_entries
            };
            let clean_path = sanitize_unbounded(file_path);
            let display_payload = (!clean_path.is_empty())
                .then(|| sanitize_bounded(&clean_path, MAX_APPROVAL_SUMMARY_CHARS));
            let raw_payload = if payload_entries.is_empty() {
                (!clean_path.is_empty()).then_some(clean_path)
            } else {
                let diff_joined: Vec<&str> = payload_entries.iter().map(|e| e.trimmed).collect();
                let combined = format!("{clean_path} {}", diff_joined.join(" "));
                let raw = sanitize_unbounded(&combined);
                (!raw.is_empty()).then_some(raw)
            };
            (
                non_empty[header_ne_idx].idx,
                tool.to_string(),
                raw_payload,
                display_payload,
            )
        }
        DirectMenuHeader::Category {
            header_ne_idx,
            category_line,
            allow_diff_payload,
        } => {
            let raw_payload_entries = &non_empty[header_ne_idx + 1..question_ne_idx];
            if !allow_diff_payload
                && raw_payload_entries
                    .iter()
                    .any(|e| e.in_fence || is_ordinary_composer_line(e.trimmed))
            {
                return None;
            }
            let payload_entries = if raw_payload_entries
                .first()
                .is_some_and(|e| is_horizontal_rule_line(e.trimmed))
            {
                &raw_payload_entries[1..]
            } else {
                raw_payload_entries
            };
            if payload_entries.is_empty()
                || (!allow_diff_payload
                    && payload_entries
                        .iter()
                        .any(|e| is_horizontal_rule_line(e.trimmed)))
            {
                return None;
            }
            let joined: Vec<&str> = payload_entries.iter().map(|e| e.trimmed).collect();
            let raw = sanitize_unbounded(&joined.join(" "));
            let raw_payload = (!raw.is_empty()).then_some(raw);
            let tool = infer_direct_menu_tool(Some(category_line), question_entry.trimmed);
            let display_payload = if matches!(tool.as_str(), "Edit" | "Write" | "Read" | "File") {
                extract_diff_target_path(payload_entries)
                    .map(|p| sanitize_bounded(&p, MAX_APPROVAL_SUMMARY_CHARS))
                    .or_else(|| {
                        raw_payload
                            .as_deref()
                            .map(|r| sanitize_bounded(r, MAX_APPROVAL_SUMMARY_CHARS))
                    })
            } else {
                raw_payload
                    .as_deref()
                    .map(|r| sanitize_bounded(r, MAX_APPROVAL_SUMMARY_CHARS))
            };
            (
                non_empty[header_ne_idx].idx,
                tool,
                raw_payload,
                display_payload,
            )
        }
        DirectMenuHeader::ScrolledOffTop => {
            let payload_entries = &non_empty[..question_ne_idx];
            let joined: Vec<&str> = payload_entries.iter().map(|e| e.trimmed).collect();
            let raw = sanitize_unbounded(&joined.join(" "));
            let raw_payload = (!raw.is_empty()).then_some(raw);
            let tool = infer_direct_menu_tool(None, question_entry.trimmed);
            let display_payload = if matches!(tool.as_str(), "Edit" | "Write" | "Read" | "File") {
                extract_diff_target_path(payload_entries)
                    .map(|p| sanitize_bounded(&p, MAX_APPROVAL_SUMMARY_CHARS))
                    .or_else(|| {
                        raw_payload
                            .as_deref()
                            .map(|r| sanitize_bounded(r, MAX_APPROVAL_SUMMARY_CHARS))
                    })
            } else {
                raw_payload
                    .as_deref()
                    .map(|r| sanitize_bounded(r, MAX_APPROVAL_SUMMARY_CHARS))
            };
            (non_empty[0].idx, tool, raw_payload, display_payload)
        }
    };

    let fingerprint = compute_fingerprint(
        AgyApprovalKind::DirectMenu,
        None,
        &tool,
        raw_payload.as_deref(),
        elevation_reason.as_deref(),
    );
    // Hash ONLY the active menu region (from header or visible scrolled-off preview through
    // `nav_entry`, excluding upper transcript lines and volatile bottom status tickers).
    let region_hash = compute_region_hash(
        lines,
        region_start_line,
        nav_entry.idx,
        raw_payload.as_deref(),
    );

    Some(DetectedAgyApproval {
        kind: AgyApprovalKind::DirectMenu,
        subject: None,
        tool,
        command: display_payload,
        selected_option: focused_option,
        elevation_reason,
        fingerprint,
        region_hash,
    })
}

fn has_heavy_left_border(trimmed: &str) -> bool {
    trimmed.starts_with('┃')
}

/// Detect `agy 1.6.1+`'s docked bottom mode status bar, e.g.:
/// `auto · gemini-4-neon · high · ⚑ 1 needs you · alt+[ agents`
/// or `auto · gemini-4-neon · high · alt+[ agents`.
pub(crate) fn is_agy_mode_status_bar_line(trimmed: &str) -> bool {
    if trimmed.is_empty()
        || trimmed.len() > 240
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
        || trimmed.starts_with('›')
        || trimmed.starts_with('#')
        || trimmed.starts_with("//")
        || trimmed.starts_with("/*")
        || trimmed.starts_with("- ")
        || trimmed.starts_with("* ")
    {
        return false;
    }
    if !trimmed.contains('·') {
        return false;
    }
    let segments: Vec<&str> = trimmed
        .split('·')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if segments.len() < 2 || segments.len() > 10 {
        return false;
    }
    // Reject prose sentences embedded with interpuncts.
    if segments
        .iter()
        .any(|s| s.contains(". ") || s.ends_with('?') || s.ends_with('!'))
    {
        return false;
    }
    let first_lower = segments[0].to_ascii_lowercase();
    let known_mode = matches!(
        first_lower.as_str(),
        "auto"
            | "plan"
            | "accept-edits"
            | "auto-approve"
            | "review"
            | "default"
            | "ask"
            | "normal"
            | "yolo"
            | "bypass"
    );
    let has_agents_shortcut = segments
        .iter()
        .any(|s| s.to_ascii_lowercase().contains("alt+[") && s.to_ascii_lowercase().contains("agent"));
    let has_needs_you = segments.iter().any(|s| parse_needs_you_segment(s).is_some());
    known_mode || has_agents_shortcut || has_needs_you
}

fn parse_needs_you_segment(seg: &str) -> Option<usize> {
    let trimmed = seg.trim();
    let after_flag = trimmed.strip_prefix('⚑')?.trim();
    let lower = after_flag.to_ascii_lowercase();
    let count_str = lower.strip_suffix("needs you")?.trim();
    if count_str.is_empty() || !count_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let count = count_str.parse::<usize>().ok()?;
    (count >= 1).then_some(count)
}

/// Extract `N >= 1` from an `agy 1.6.1+` docked status bar containing `⚑ <N> needs you`.
pub fn extract_agy_needs_you_count(trimmed: &str) -> Option<usize> {
    if !is_agy_mode_status_bar_line(trimmed) {
        return None;
    }
    trimmed
        .split('·')
        .find_map(parse_needs_you_segment)
}

/// Last-resort generic attention fallback (`T-1918`): when no structured permission menu, subagent
/// card, or `ask_question` prompt was recognized, detect `⚑ <N> needs you` (`N >= 1`) on `agy`'s
/// bottom docked mode status bar and raise an "Agent needs you — open its terminal" card.
fn detect_generic_needs_you_status_bar(
    non_empty: &[IndexedLine<'_>],
) -> Option<DetectedAgyApproval> {
    if non_empty.is_empty() {
        return None;
    }
    let mut idx = non_empty.len() - 1;
    if is_horizontal_rule_line(non_empty[idx].trimmed) {
        if idx == 0 {
            return None;
        }
        idx -= 1;
    }
    let entry = non_empty[idx];
    if entry.in_fence {
        return None;
    }
    let count = extract_agy_needs_you_count(entry.trimmed)?;
    let summary = if count == 1 {
        "1 prompt waiting in terminal".to_string()
    } else {
        format!("{count} prompts waiting in terminal")
    };
    let fingerprint = compute_fingerprint(
        AgyApprovalKind::GenericNeedsYou,
        None,
        "TerminalAttention",
        Some(&format!("needs_you:{count}")),
        None,
    );
    let mut hasher = Sha256::new();
    hasher.update(format!("generic_needs_you:{count}").as_bytes());
    let region_hash = hex_prefix_8(&hasher.finalize());

    Some(DetectedAgyApproval {
        kind: AgyApprovalKind::GenericNeedsYou,
        subject: None,
        tool: "TerminalAttention".to_string(),
        command: Some(summary),
        selected_option: None,
        elevation_reason: None,
        fingerprint,
        region_hash,
    })
}

fn is_agy_docked_bottom_chrome_line(trimmed: &str) -> bool {
    is_horizontal_rule_line(trimmed)
        || is_ordinary_composer_line(trimmed)
        || is_agy_subagent_status_line(trimmed)
        || is_agy_active_subagent_status_bar_line(trimmed)
        || is_agy_mode_status_bar_line(trimmed)
}

fn verify_bordered_card_bottom_chrome(
    below: &[IndexedLine<'_>],
    subject: Option<&str>,
    tool: &str,
) -> bool {
    let non_rule: Vec<&str> = below
        .iter()
        .map(|entry| entry.trimmed)
        .filter(|trimmed| !is_horizontal_rule_line(trimmed))
        .collect();
    if non_rule.is_empty() {
        // Standalone bottom-anchored bordered card (no composer / chrome below; at most 1 rule).
        return below.len() <= 1;
    }

    // Any non-rule chrome below a bordered card (including an ordinary composer) MUST end with an
    // active subagent status bar (or agy 1.6.1 docked mode status bar) and contain a matching live
    // `Blocked` subagent row above it.
    let Some(last) = non_rule.last() else {
        return false;
    };
    let valid_bottom_bar = is_agy_active_subagent_status_bar_line(last)
        || is_agy_mode_status_bar_line(last);
    if !valid_bottom_bar {
        return false;
    }

    non_rule[..non_rule.len() - 1]
        .iter()
        .any(|line| matches_live_blocked_subagent_row(line, subject, tool))
}

fn is_agy_subagent_status_line(trimmed: &str) -> bool {
    let stripped = trimmed.trim_start_matches(['●', '•', '▸', ' ']).trim();
    stripped.starts_with("Agent(") && (stripped.contains("Blocked") || stripped.contains('·'))
}

fn matches_live_blocked_subagent_row(trimmed: &str, subject: Option<&str>, tool: &str) -> bool {
    let stripped = trimmed.trim_start_matches(['●', '•', '▸', ' ']).trim();
    let Some(after_agent) = stripped.strip_prefix("Agent(") else {
        return false;
    };
    let Some(close_paren) = after_agent.find(')') else {
        return false;
    };
    let inside_paren = after_agent[..close_paren].trim();
    if let Some(subj) = subject {
        let subj_lower = subj.to_ascii_lowercase();
        let inside_lower = inside_paren.to_ascii_lowercase();
        if !inside_lower.starts_with(&subj_lower) {
            return false;
        }
        let rest = &inside_lower[subj_lower.len()..];
        if !rest.is_empty()
            && !rest.starts_with(':')
            && !rest.chars().next().is_some_and(char::is_whitespace)
        {
            return false;
        }
    }

    let after_paren = &after_agent[close_paren + 1..];
    let segments: Vec<&str> = after_paren.split('·').map(str::trim).collect();
    let tool_lower = tool.to_ascii_lowercase();
    for (idx, seg) in segments.iter().enumerate() {
        let last_word = seg.split_whitespace().last().unwrap_or("");
        if last_word.eq_ignore_ascii_case("blocked") {
            if let Some(next_seg) = segments.get(idx + 1) {
                let next_tool = next_seg.split_whitespace().next().unwrap_or("");
                if next_tool.eq_ignore_ascii_case(&tool_lower) {
                    return true;
                }
            }
        }
    }
    false
}

fn is_agy_active_subagent_status_bar_line(trimmed: &str) -> bool {
    if trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    let valid_prefix = lower.starts_with("esc to cancel") || lower.starts_with("? for shortcuts");
    valid_prefix && has_positive_subagent_count(&lower)
}

fn has_positive_subagent_count(lower: &str) -> bool {
    let mut prev: Option<&str> = None;
    for token in lower.split_whitespace() {
        let cleaned =
            token.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '(' && c != ')');
        if cleaned == "subagent(s)" || cleaned == "subagent" || cleaned == "subagents" {
            if let Some(count_tok) = prev {
                let unpunctuated = count_tok.trim_matches(['·', '|', '(', ')']);
                if !unpunctuated.is_empty()
                    && unpunctuated.chars().all(|c| c.is_ascii_digit())
                    && unpunctuated.parse::<usize>().is_ok_and(|n| n >= 1)
                {
                    return true;
                }
            }
        }
        prev = Some(token);
    }
    false
}

fn is_direct_menu_status_line(trimmed: &str) -> bool {
    if trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("esc to cancel") || lower.starts_with("esc to reject")
}

fn is_direct_menu_nav_footer(trimmed: &str) -> bool {
    if trimmed.is_empty()
        || trimmed.len() > 140
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.contains("navigate")
        && (lower.contains('·')
            || lower.contains("tab ")
            || lower.contains("ctrl+")
            || lower.contains("enter")
            || lower.contains("full diff"))
}

fn parse_numbered_menu_option(trimmed: &str) -> Option<(bool, usize, &str)> {
    let (focused, rest) = if let Some(after) = trimmed
        .strip_prefix("> ")
        .or_else(|| trimmed.strip_prefix("❯ "))
        .or_else(|| trimmed.strip_prefix("▸ "))
    {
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
    let label = rest[dot_pos + 2..].trim();
    if label.is_empty() {
        return None;
    }
    Some((focused, num, label))
}

fn is_direct_menu_question_line(trimmed: &str) -> bool {
    !trimmed.is_empty()
        && trimmed.len() <= 120
        && trimmed.ends_with('?')
        && !trimmed.contains('"')
        && !trimmed.contains('`')
        && !trimmed.starts_with('>')
        && !trimmed.starts_with('❯')
}

/// Strip known leading icon glyphs (`agy 1.5.20` prefixes the sandbox bypass prompt with `🔓 `),
/// never ASCII quote/blockquote markers.
fn strip_question_leading_icon(trimmed: &str) -> &str {
    trimmed
        .trim_start_matches(['🔓', '🔒', '⚠', '⚡', ' '])
        .trim_start()
}

fn parse_requesting_permission_header(trimmed: &str) -> Option<Option<&str>> {
    if trimmed.is_empty()
        || trimmed.len() > 360
        || trimmed.starts_with('"')
        || trimmed.starts_with('\'')
        || trimmed.starts_with('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == "requesting permission for:"
        || lower == "requested permission:"
        || lower == "requested permission (editable):"
    {
        return Some(None);
    }
    if lower.starts_with("requesting permission for:") {
        let rest = trimmed["requesting permission for:".len()..].trim();
        if !rest.is_empty() {
            return Some(Some(rest));
        }
    }
    if lower.starts_with("requested permission:") {
        let rest = trimmed["requested permission:".len()..].trim();
        if !rest.is_empty() {
            return Some(Some(rest));
        }
    }
    None
}

fn is_requesting_permission_header(trimmed: &str) -> bool {
    parse_requesting_permission_header(trimmed).is_some()
}

/// Parse `agy 1.5.20` prefixed file-operation permission headers (`Edit: <path>`, `Write: <path>`,
/// `Create: <path>`, `New file: <path>`, `Read: <path>`, `File: <path>`), returning
/// `(normalized_tool, file_path)`.
fn parse_direct_menu_prefixed_header(trimmed: &str) -> Option<(&'static str, &str)> {
    if trimmed.is_empty()
        || trimmed.len() > 320
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return None;
    }
    let colon = trimmed.find(':')?;
    let prefix = &trimmed[..colon];
    let rest = trimmed[colon + 1..].trim();
    if rest.is_empty() || rest.ends_with('?') {
        return None;
    }
    let tool = match prefix.to_ascii_lowercase().as_str() {
        "edit" => "Edit",
        "write" | "create" | "new file" => "Write",
        "read" => "Read",
        "file" => "File",
        _ => return None,
    };
    Some((tool, rest))
}

fn is_agy_transcript_tool_bullet(trimmed: &str) -> bool {
    let Some(rest) = trimmed
        .strip_prefix("• ")
        .or_else(|| trimmed.strip_prefix("● "))
    else {
        return false;
    };
    let lower = rest.trim_start().to_ascii_lowercase();
    lower.starts_with("called ")
        || lower.starts_with("calling ")
        || lower.starts_with("edited ")
        || lower.starts_with("editing ")
        || lower.starts_with("created ")
        || lower.starts_with("creating ")
        || lower.starts_with("wrote ")
        || lower.starts_with("read ")
        || lower.starts_with("ran ")
}

fn has_diff_preview_markers(entries: &[IndexedLine<'_>]) -> bool {
    entries.iter().any(|entry| {
        let t = entry.trimmed;
        t.starts_with("@@ ")
            || t.starts_with("--- ")
            || t.starts_with("+++ ")
            || t.starts_with("+ ")
            || t.starts_with("- ")
            || t.to_ascii_lowercase().contains("f for full diff")
            || is_numbered_diff_line(t)
    })
}

fn is_numbered_diff_line(trimmed: &str) -> bool {
    let had_leading_sign = trimmed.starts_with('+') || trimmed.starts_with('-');
    let rest = if had_leading_sign {
        trimmed[1..].trim_start()
    } else {
        trimmed
    };
    let digit_end = rest
        .bytes()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if digit_end == 0 || digit_end > 6 {
        return false;
    }
    let after_digits = &rest[digit_end..];
    if !after_digits.starts_with(char::is_whitespace) {
        return false;
    }
    if had_leading_sign {
        // Unified/prefixed numbered diff line: `+ 12  foo` or `- 12  bar`.
        return true;
    }
    let after_ws = after_digits.trim_start();
    // Real `agy 1.5.20` diff line format: `<digits>  -  BEFORE` / `<digits>  +  AFTER`
    // (or empty added/removed line `<digits>  +` / `<digits>  -`).
    if let Some(sign_rest) = after_ws
        .strip_prefix('+')
        .or_else(|| after_ws.strip_prefix('-'))
    {
        if sign_rest.is_empty() || sign_rest.starts_with(char::is_whitespace) {
            return true;
        }
    }
    // Context line in numbered diff preview: `<digits>   <content>` (at least 2 spaces after digits).
    after_digits.starts_with("  ") && !after_ws.is_empty()
}

fn is_diff_stat_token(tok: &str) -> bool {
    let Some(digits) = tok.strip_prefix('+').or_else(|| tok.strip_prefix('-')) else {
        return false;
    };
    !digits.is_empty() && digits.len() <= 7 && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Strip trailing `agy 1.5.20` diff-stat counters (e.g. `"/tmp/a.txt  +1 -1"` ->
/// `("/tmp/a.txt", true)`) without mutating filenames containing `+`/`-` (e.g. `"/tmp/a+1.txt"`).
fn strip_trailing_diff_stat(line: &str) -> (&str, bool) {
    let mut cur = line.trim();
    let mut stripped_any = false;
    for _ in 0..2 {
        let Some(ws_idx) = cur.rfind(char::is_whitespace) else {
            break;
        };
        let last_tok = cur[ws_idx..].trim_start();
        if is_diff_stat_token(last_tok) {
            cur = cur[..ws_idx].trim_end();
            stripped_any = true;
        } else {
            break;
        }
    }
    (cur, stripped_any)
}

fn extract_diff_target_path(entries: &[IndexedLine<'_>]) -> Option<String> {
    let mut fallback_minus: Option<String> = None;
    for entry in entries {
        let t = entry.trimmed;
        if let Some(rest) = t.strip_prefix("+++ ") {
            let p = rest.trim().strip_prefix("b/").unwrap_or(rest.trim());
            if !p.is_empty() && p != "/dev/null" {
                return Some(sanitize_unbounded(p));
            }
        } else if fallback_minus.is_none() {
            if let Some(rest) = t.strip_prefix("--- ") {
                let p = rest.trim().strip_prefix("a/").unwrap_or(rest.trim());
                if !p.is_empty() && p != "/dev/null" {
                    fallback_minus = Some(sanitize_unbounded(p));
                }
            }
        }
    }
    if fallback_minus.is_some() {
        return fallback_minus;
    }
    // Real `agy 1.5.20` `Pending edit` / `Create file` header line directly beneath the divider:
    // `/tmp/t569-outside-tmux.txt  +1 -1` (or `+N` / `-M`).
    for entry in entries.iter().take(3) {
        let (candidate, had_stat) = strip_trailing_diff_stat(entry.trimmed);
        if had_stat {
            if let Some(path) = extract_file_path_from_summary(candidate) {
                return Some(path);
            }
        }
    }
    // Standalone file path line directly beneath a file-category header (e.g. `File access`).
    if let Some(first) = entries.first() {
        let t = first.trimmed;
        let lower = t.to_ascii_lowercase();
        if !is_numbered_diff_line(t)
            && !lower.starts_with("reason:")
            && !lower.starts_with("shift+tab")
        {
            if let Some(path) = extract_file_path_from_summary(t) {
                if !path.chars().any(char::is_whitespace) || path.contains('/') {
                    return Some(path);
                }
            }
        }
    }
    None
}

fn extract_file_path_from_summary(summary: &str) -> Option<String> {
    let (trimmed, _) = strip_trailing_diff_stat(summary);
    if trimmed.is_empty()
        || trimmed.len() > MAX_APPROVAL_SUMMARY_CHARS
        || trimmed.contains('\n')
        || trimmed.starts_with("@@")
        || trimmed.starts_with("---")
        || trimmed.starts_with("+++")
        || trimmed.starts_with('…')
        || trimmed.contains(" · ")
        || trimmed.contains(" && ")
        || trimmed.contains(" || ")
    {
        return None;
    }
    let has_whitespace = trimmed.chars().any(char::is_whitespace);
    if !has_whitespace {
        return Some(trimmed.to_string());
    }
    // Allow file paths containing spaces (e.g. `docs/my notes.md`) while rejecting raw code/diff
    // snippets that leaked into a scrolled-off fallback summary.
    let looks_like_code = trimmed.contains('{')
        || trimmed.contains('}')
        || trimmed.contains(';')
        || trimmed.contains("=>")
        || trimmed.contains("::");
    if !looks_like_code && (trimmed.contains('/') || trimmed.contains('.')) {
        return Some(trimmed.to_string());
    }
    None
}

/// Strictly allow-listed `agy 1.5.18` / `1.5.20` direct-menu permission category headers that may
/// appear without a separate `"Requesting permission for:"` sub-header.
fn is_direct_menu_category_header(trimmed: &str) -> bool {
    if trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains('`')
        || trimmed.starts_with('>')
        || trimmed.starts_with('❯')
    {
        return false;
    }
    matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "mcp"
            | "command"
            | "pending command"
            | "bash"
            | "shell"
            | "edit"
            | "edit file"
            | "file edit"
            | "pending edit"
            | "pending file edit"
            | "write"
            | "write file"
            | "pending write"
            | "create"
            | "create file"
            | "pending create"
            | "new file"
            | "read"
            | "read file"
            | "web"
            | "web fetch"
            | "fetch"
            | "url"
            | "browser"
            | "file"
            | "file access"
            | "pending file"
    )
}

/// Strictly allow-listed `agy 1.5.18` / `1.5.20` direct permission question lines (verified
/// against the `agy 1.5.20` binary). Required when `"Requesting permission for:"` is omitted so
/// ordinary interactive questions (e.g. `ask_question`) fail closed.
fn is_known_direct_permission_question(trimmed: &str) -> bool {
    matches!(
        strip_question_leading_icon(trimmed)
            .to_ascii_lowercase()
            .as_str(),
        "allow calling this tool?"
            | "run this command?"
            | "allow access to this url?"
            | "allow access to this file?"
            | "allow creation of this file?"
            | "accept this file edit?"
            | "allow administrator elevation?"
            | "allow sandbox bypass for command execution?"
            | "do you want to proceed?"
            | "allow remote debugging?"
    )
}

/// Structured elevation reason for elevated-privilege confirmation prompts so downstream policy
/// engines (`T-538`) never auto-allow privilege escalation even when command text lacks `sudo`.
fn direct_menu_elevation_reason(question_line: &str) -> Option<&'static str> {
    match strip_question_leading_icon(question_line)
        .to_ascii_lowercase()
        .as_str()
    {
        "allow sandbox bypass for command execution?" => Some("sandbox_bypass"),
        "allow administrator elevation?" => Some("admin_elevation"),
        "allow remote debugging?" => Some("remote_debugging"),
        _ => None,
    }
}

fn infer_direct_menu_tool(category_line: Option<&str>, question_line: &str) -> String {
    if let Some(cat) = category_line {
        if let Some((tool, _)) = parse_direct_menu_prefixed_header(cat) {
            return tool.to_string();
        }
        let cat_lower = cat.to_ascii_lowercase();
        match cat_lower.as_str() {
            "mcp" => return "MCP".to_string(),
            "command" | "pending command" | "bash" | "shell" | "run_command" => {
                return "Bash".to_string()
            }
            "edit" | "edit file" | "file edit" | "pending edit" | "pending file edit" => {
                return "Edit".to_string()
            }
            "write" | "write file" | "pending write" | "create" | "create file"
            | "pending create" | "new file" => return "Write".to_string(),
            "read" | "read file" => return "Read".to_string(),
            "web" | "web fetch" | "fetch" | "url" => return "WebFetch".to_string(),
            "browser" => return "Browser".to_string(),
            "file" | "file access" | "pending file" => return "File".to_string(),
            _ if is_valid_identifier_token(cat) => return sanitize_bounded(cat, 64),
            _ => {}
        }
    }
    let q_lower = strip_question_leading_icon(question_line).to_ascii_lowercase();
    if q_lower.contains("command")
        || q_lower.contains("shell")
        || q_lower.contains("bash")
        || q_lower.contains("sandbox")
        || q_lower.contains("bypass")
        || q_lower.contains("elevation")
    {
        "Bash".to_string()
    } else if q_lower.contains("edit") {
        "Edit".to_string()
    } else if q_lower.contains("write") || q_lower.contains("create") || q_lower.contains("creation")
    {
        "Write".to_string()
    } else if q_lower.contains("read") {
        "Read".to_string()
    } else if q_lower.contains("file") {
        "File".to_string()
    } else if q_lower.contains("url") {
        "WebFetch".to_string()
    } else if q_lower.contains("remote debugging") {
        "Browser".to_string()
    } else if q_lower.contains("calling this tool") {
        "MCP".to_string()
    } else {
        "Tool".to_string()
    }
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

fn is_active_approval_footer_line(trimmed: &str) -> bool {
    let stripped = strip_box_borders(trimmed);
    if stripped.is_empty() || stripped.len() > 96 {
        return false;
    }
    if stripped.contains('"')
        || stripped.contains('\'')
        || stripped.contains('`')
        || stripped.starts_with('>')
        || stripped.starts_with('❯')
    {
        return false;
    }

    let lower = stripped.to_ascii_lowercase();
    let segments: Vec<&str> = lower
        .split(['·', '•', '|'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if segments.is_empty() || segments.len() > 4 {
        return false;
    }

    let has_approval_action = segments
        .iter()
        .any(|seg| *seg == "ctrl+k approve" || *seg == "alt+j manage");
    if !has_approval_action {
        return false;
    }

    segments.iter().all(|seg| is_valid_footer_segment(seg))
}

fn is_valid_footer_segment(seg: &str) -> bool {
    if seg.is_empty() || seg.len() > 28 {
        return false;
    }
    if seg
        .chars()
        .any(|c| matches!(c, '.' | ',' | ';' | '!' | '?' | '"' | '\'' | '`'))
    {
        return false;
    }
    let words: Vec<&str> = seg.split_whitespace().collect();
    if words.len() < 2 || words.len() > 3 {
        return false;
    }
    let key = words[0];
    key.starts_with("ctrl+")
        || key.starts_with("alt+")
        || key.starts_with("shift+")
        || matches!(key, "esc" | "enter" | "tab")
}

fn parse_approval_banner_line(trimmed: &str) -> Option<(Option<String>, String)> {
    let stripped = strip_box_borders(trimmed);
    if stripped.is_empty()
        || stripped.contains('"')
        || stripped.contains('\'')
        || stripped.contains('`')
        || stripped.starts_with('>')
        || stripped.starts_with('❯')
        || stripped.starts_with('#')
        || stripped.starts_with("//")
        || stripped.starts_with("/*")
        || stripped.starts_with("- ")
        || stripped.starts_with("* ")
    {
        return None;
    }

    let lower = stripped.to_ascii_lowercase();
    let needle = "needs approval for ";
    let pos = lower.find(needle)?;

    let before = stripped[..pos]
        .trim()
        .trim_start_matches(['•', '●', '▸', ' '])
        .trim();
    let before_tokens: Vec<&str> = before.split_whitespace().collect();
    if before_tokens.len() > 2
        || !before_tokens
            .iter()
            .all(|tok| is_valid_identifier_token(tok))
    {
        return None;
    }

    let after = stripped[pos + needle.len()..].trim();
    let after_tokens: Vec<&str> = after.split_whitespace().collect();
    if after_tokens.len() != 1 || !is_valid_identifier_token(after_tokens[0]) {
        return None;
    }

    let tool = sanitize_bounded(after_tokens[0], 64);
    if tool.is_empty() {
        return None;
    }

    let subject = if before.is_empty() {
        None
    } else {
        let s = sanitize_bounded(before, 64);
        (!s.is_empty()).then_some(s)
    };

    Some((subject, tool))
}

fn is_valid_identifier_token(tok: &str) -> bool {
    !tok.is_empty()
        && tok.len() <= 64
        && tok
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':' | '/'))
        && !tok.ends_with('.')
}

fn extract_tool_call_argument(stripped: &str, tool_prefix: &str) -> Option<(String, String)> {
    let cleaned = stripped.trim_start_matches(['●', '•', '▸', ' ']).trim();
    let pos = cleaned.find(tool_prefix)?;
    let after = &cleaned[pos + tool_prefix.len()..];
    let inner = after.strip_suffix(')').unwrap_or(after);
    let raw = sanitize_unbounded(inner);
    if raw.is_empty() {
        return None;
    }
    let display = sanitize_bounded(&raw, MAX_APPROVAL_SUMMARY_CHARS);
    Some((display, raw))
}

fn extract_bordered_card_command(
    lines: &[&str],
    banner_line_idx: usize,
    footer_line_idx: usize,
    tool: &str,
) -> (Option<String>, Option<String>) {
    let tool_prefix = format!("{tool}(");
    for raw in &lines[banner_line_idx + 1..footer_line_idx] {
        let stripped = strip_box_borders(raw.trim());
        if let Some((display, raw_cmd)) = extract_tool_call_argument(stripped, &tool_prefix) {
            return (Some(display), Some(raw_cmd));
        }
    }
    (None, None)
}

fn extract_command_summary(
    non_empty: &[IndexedLine<'_>],
    banner_ne_idx: usize,
    tool: &str,
) -> (Option<String>, Option<String>) {
    let tool_prefix = format!("{tool}(");
    let banner_line_idx = non_empty[banner_ne_idx].idx;
    let min_line_idx = banner_line_idx.saturating_sub(12);

    for entry in non_empty[..banner_ne_idx].iter().rev() {
        if entry.idx < min_line_idx {
            break;
        }
        if entry.in_fence
            || is_ordinary_composer_line(entry.trimmed)
            || is_active_approval_footer_line(entry.trimmed)
        {
            break;
        }
        let stripped = strip_box_borders(entry.trimmed);
        if let Some((display, raw_cmd)) = extract_tool_call_argument(stripped, &tool_prefix) {
            return (Some(display), Some(raw_cmd));
        }
    }
    (None, None)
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

fn sanitize_bounded(raw: &str, max_chars: usize) -> String {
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
        if out.chars().count() >= max_chars {
            break;
        }
    }
    out.trim().to_string()
}

fn compute_fingerprint(
    kind: AgyApprovalKind,
    subject: Option<&str>,
    tool: &str,
    raw_command: Option<&str>,
    elevation_reason: Option<&str>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(kind.fingerprint_tag().as_bytes());
    hasher.update(b"\0");
    hasher.update(subject.unwrap_or(""));
    hasher.update(b"\0");
    hasher.update(tool);
    hasher.update(b"\0");
    hasher.update(raw_command.unwrap_or(""));
    if let Some(reason) = elevation_reason {
        hasher.update(b"\0elev:");
        hasher.update(reason.as_bytes());
    }
    hex_prefix_8(&hasher.finalize())
}

fn compute_region_hash(
    lines: &[&str],
    start_idx: usize,
    end_idx: usize,
    raw_command: Option<&str>,
) -> String {
    let mut hasher = Sha256::new();
    let end = (end_idx + 1).min(lines.len());
    for line in &lines[start_idx.min(end)..end] {
        // Normalize horizontal rules so terminal resize widths do not churn the region hash.
        let trimmed = line.trim();
        if is_horizontal_rule_line(trimmed) {
            hasher.update(b"<hr>\n");
        } else {
            hasher.update(trimmed.as_bytes());
            hasher.update(b"\n");
        }
    }
    hasher.update(b"\0");
    hasher.update(raw_command.unwrap_or("").as_bytes());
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

/// Standard offered permission options for headed `agy` approval prompts.
pub fn agy_approval_options() -> Vec<PermissionOptionSpec> {
    vec![
        PermissionOptionSpec {
            option_id: "allow_once".to_string(),
            name: "Approve".to_string(),
            kind: PermissionOptionKindSpec::AllowOnce,
        },
        PermissionOptionSpec {
            option_id: "reject_once".to_string(),
            name: "Reject".to_string(),
            kind: PermissionOptionKindSpec::RejectOnce,
        },
    ]
}

/// Attention-only option for generic `"⚑ N needs you"` fallback cards (`T-1918`): uses
/// [`PermissionOptionKindSpec::Other`] so central auto-approve never auto-clicks it and
/// dismissing it writes zero bytes to the PTY.
pub fn agy_generic_needs_you_options() -> Vec<PermissionOptionSpec> {
    vec![PermissionOptionSpec {
        option_id: "acknowledge".to_string(),
        name: "Open terminal / Dismiss".to_string(),
        kind: PermissionOptionKindSpec::Other,
    }]
}

/// Translate a [`DetectedAgyApproval`] into:
/// 1. A strictly body-free [`HarnessHookRecord`] (`T-209` record-first).
/// 2. A normalized [`PermissionRequestRecord`] (`T-118` one-shot responder).
/// 3. Standard ACP v1 `session/request_permission` `params` (validates under `AcpMessage::parse(1, ...)`).
pub fn agy_approval_to_acp_records(
    detected: &DetectedAgyApproval,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> (HarnessHookRecord, PermissionRequestRecord, Value) {
    let is_generic_needs_you = detected.kind == AgyApprovalKind::GenericNeedsYou;
    let tool_call_id = if is_generic_needs_you {
        format!("agy-needs-you-{request_id}")
    } else {
        format!("agy-approval-{request_id}")
    };
    let title = if is_generic_needs_you {
        "Agent needs you — open its terminal".to_string()
    } else {
        match (&detected.subject, &detected.command) {
            (Some(subject), Some(cmd)) => {
                sanitize_bounded(&format!("{subject} · {}: {cmd}", detected.tool), 160)
            }
            (None, Some(cmd)) => sanitize_bounded(&format!("{}: {cmd}", detected.tool), 160),
            (Some(subject), None) => format!("{subject} needs approval for {}", detected.tool),
            (None, None) => format!("Approval required for {}", detected.tool),
        }
    };
    let options = if is_generic_needs_you {
        agy_generic_needs_you_options()
    } else {
        agy_approval_options()
    };
    let acp_options: Vec<Value> = options
        .iter()
        .map(|opt| {
            let kind = match opt.kind {
                PermissionOptionKindSpec::AllowOnce => "allow_once",
                PermissionOptionKindSpec::AllowAlways => "allow_always",
                PermissionOptionKindSpec::RejectOnce => "reject_once",
                PermissionOptionKindSpec::RejectAlways => "reject_always",
                PermissionOptionKindSpec::Other => "allow_once",
            };
            json!({
                "optionId": opt.option_id,
                "name": opt.name,
                "kind": kind,
            })
        })
        .collect();

    let tool_lower = detected.tool.to_ascii_lowercase();
    let tool_kind = match tool_lower.as_str() {
        "bash" | "shell" | "run_command" | "command" => "execute",
        "edit" | "write" | "write_file" | "edit_file" => "edit",
        "read" | "read_file" | "file" => "read",
        "webfetch" | "web" | "fetch" | "url" => "fetch",
        _ => "other",
    };

    let mut raw_input = serde_json::Map::new();
    raw_input.insert("tool".into(), Value::String(detected.tool.clone()));
    if is_generic_needs_you {
        raw_input.insert("openTerminalRequired".into(), Value::Bool(true));
        raw_input.insert("reason".into(), Value::String("generic_needs_you".into()));
    }
    if let Some(subject) = &detected.subject {
        raw_input.insert("subject".into(), Value::String(subject.clone()));
    }
    if let Some(command) = &detected.command {
        raw_input.insert("command".into(), Value::String(command.clone()));
        if matches!(
            tool_lower.as_str(),
            "edit" | "edit_file" | "write" | "write_file" | "read" | "read_file" | "file"
        ) {
            if let Some(path) = extract_file_path_from_summary(command) {
                raw_input.insert("path".into(), Value::String(path.clone()));
                raw_input.insert("file_path".into(), Value::String(path));
            }
        }
    }
    if let Some(elevation_reason) = &detected.elevation_reason {
        raw_input.insert("elevated".into(), Value::Bool(true));
        raw_input.insert(
            "elevationReason".into(),
            Value::String(elevation_reason.clone()),
        );
    }

    let acp_params = json!({
        "sessionId": session_id,
        "toolCall": {
            "toolCallId": tool_call_id,
            "title": title,
            "kind": tool_kind,
            "status": "pending",
            "rawInput": Value::Object(raw_input),
        },
        "options": acp_options,
    });

    // Strictly body-free hook record: never persists raw command text or secrets.
    let mut record_payload = json!({
        "requestId": request_id,
        "toolCallId": tool_call_id,
        "tool": detected.tool,
        "approvalKind": detected.kind,
        "fingerprint": detected.fingerprint,
        "regionHash": detected.region_hash,
        "optionCount": options.len(),
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("agy:{runtime_id}:approval:{request_id}"),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: "session/request_permission".to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionRequestPermission,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        tool_call_id,
        tool_title: Some(detected.tool.clone()),
        options,
        deadline_ms,
        raw_input: None,
    };

    (hook_record, perm_record, acp_params)
}

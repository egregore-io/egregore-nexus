//! Headed Antigravity (`agy`) command builders and native flag parsing.
//!
//! Headed Antigravity launches run `agy --mode auto` (unless the operator already supplied an
//! explicit `--mode` flag) and never pass `--dangerously-skip-permissions`. MCP (`nexus-bus`) and
//! lifecycle hooks are wired through a launch-local `.agents/plugins/nexus-bridge/` plugin inside
//! the runtime's isolated session directory, and workspace trust is passed via session-only
//! `--settings <bridge_dir>/settings.json` without mutating `~/.gemini/antigravity-cli/settings.json`.

use nexus_harness_core::HarnessError;

/// Default execution mode for daemon-owned headed Antigravity sessions when the caller did not
/// specify `--mode`.
pub const DEFAULT_HEADED_MODE: &str = "auto";

/// Build headed CLI args for `nexus launch agy` (preserving any operator `--mode`).
pub fn headed_cli_args(tail: &[String]) -> Vec<String> {
    let mut args = Vec::new();
    if !has_mode_arg(tail) {
        args.push("--mode".to_string());
        args.push(DEFAULT_HEADED_MODE.to_string());
    }
    args.extend(tail.iter().cloned());
    args
}

/// Build headed PTY args for a daemon-owned Antigravity TUI.
pub fn headed_pty_args(tail: &[String]) -> Vec<String> {
    headed_cli_args(tail)
}

/// Extract an explicit `--conversation <id>` or `--conversation=<id>` value from a native tail.
pub fn antigravity_resume_id_from_tail(args: &[String]) -> Option<&str> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--conversation" {
            return iter.next().map(String::as_str).filter(|id| !id.is_empty());
        }
        if let Some(id) = arg.strip_prefix("--conversation=") {
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    None
}

/// Validate and parse an explicit `--conversation` resume request from a native argv tail.
///
/// Rejects malformed `--conversation` flags (missing value, empty value, or conflicting values).
pub fn parse_requested_resume_key<'a>(args: &'a [String]) -> Result<Option<&'a str>, HarnessError> {
    let mut found: Option<&'a str> = None;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let parsed = if arg == "--conversation" {
            let value = args.get(i + 1).map(String::as_str).ok_or_else(|| {
                HarnessError::InvalidResume("missing conversation id after --conversation".into())
            })?;
            if value.trim().is_empty()
                || value.starts_with('-')
                || !crate::native::bridge::validate_conversation_id(value)
            {
                return Err(HarnessError::InvalidResume(format!(
                    "invalid conversation id after --conversation: {value:?}"
                )));
            }
            i += 2;
            Some(value)
        } else if let Some(value) = arg.strip_prefix("--conversation=") {
            if value.trim().is_empty()
                || value.starts_with('-')
                || !crate::native::bridge::validate_conversation_id(value)
            {
                return Err(HarnessError::InvalidResume(format!(
                    "invalid conversation id in --conversation=: {value:?}"
                )));
            }
            i += 1;
            Some(value)
        } else {
            i += 1;
            None
        };
        if let Some(id) = parsed {
            if found.is_some_and(|existing| existing != id) {
                return Err(HarnessError::InvalidResume(
                    "conflicting --conversation values in launch arguments".into(),
                ));
            }
            found = Some(id);
        }
    }
    Ok(found)
}

/// Whether the native tail already supplies an explicit `--mode` / `--mode=...` flag.
pub fn has_mode_arg(args: &[String]) -> bool {
    execution_mode_from_tail(args).is_some()
}

/// Extract an explicit `--mode <mode>` or `--mode=<mode>` value from a native tail.
pub fn execution_mode_from_tail(args: &[String]) -> Option<String> {
    let mut i = 0;
    let mut found = None;
    while i < args.len() {
        if args[i] == "--mode" {
            if let Some(mode) = args.get(i + 1).map(|s| s.trim()).filter(|s| !s.is_empty()) {
                found = Some(mode.to_string());
            }
            i += 2;
        } else if let Some(mode) = args[i].strip_prefix("--mode=") {
            let trimmed = mode.trim();
            if !trimmed.is_empty() {
                found = Some(trimmed.to_string());
            }
            i += 1;
        } else {
            i += 1;
        }
    }
    found
}

/// Reconstruct the headed revival argv tail (`--conversation <id>`, persisted `--mode <mode>`,
/// and deduplicated `--add-dir <dir>` workspace grants).
pub fn build_revive_tail(
    conversation_id: &str,
    add_dirs: &[String],
    execution_mode: Option<&str>,
) -> Vec<String> {
    let mut tail = vec!["--conversation".to_string(), conversation_id.to_string()];
    if let Some(mode) = execution_mode.map(str::trim).filter(|m| !m.is_empty()) {
        tail.push("--mode".to_string());
        tail.push(mode.to_string());
    }
    let mut seen_dirs = std::collections::HashSet::new();
    for dir in add_dirs {
        if !dir.is_empty() && seen_dirs.insert(dir.as_str()) {
            tail.push("--add-dir".to_string());
            tail.push(dir.clone());
        }
    }
    tail
}

/// Whether the native tail already supplies an explicit `--settings` / `--settings=...` flag.
pub fn has_settings_arg(args: &[String]) -> bool {
    args.iter()
        .any(|arg| arg == "--settings" || arg.starts_with("--settings="))
}

/// Extract any explicit `--settings <path>` / `--settings=<path>` flag before `--` and return
/// `(extracted_path, remaining_args)`.
///
/// Fails closed if `--settings` is missing a value, has an empty or flag-like value, or supplies
/// conflicting distinct paths.
pub fn extract_and_strip_settings_args(
    args: &[String],
) -> Result<(Option<String>, Vec<String>), String> {
    let mut found: Option<String> = None;
    let mut remaining = Vec::with_capacity(args.len());
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            remaining.extend(args[i..].iter().cloned());
            break;
        }
        let parsed = if arg == "--settings" {
            let value = args
                .get(i + 1)
                .map(String::as_str)
                .ok_or_else(|| "missing path after --settings".to_string())?;
            if value.trim().is_empty() || value.starts_with('-') {
                return Err(format!("invalid path after --settings: {value:?}"));
            }
            i += 2;
            Some(value.to_string())
        } else if let Some(value) = arg.strip_prefix("--settings=") {
            if value.trim().is_empty() {
                return Err("empty path in --settings=".to_string());
            }
            i += 1;
            Some(value.to_string())
        } else {
            remaining.push(arg.clone());
            i += 1;
            None
        };
        if let Some(path) = parsed {
            if let Some(existing) = found.as_deref() {
                if existing != path {
                    return Err(
                        "conflicting --settings arguments cannot be composed with MCP Hub suppression"
                            .to_string(),
                    );
                }
            } else {
                found = Some(path);
            }
        }
    }
    Ok((found, remaining))
}

/// Extract every `--add-dir <dir>` / `--add-dir=<dir>` target from a native tail so the bridge
/// settings can pre-trust them alongside `cwd`.
pub fn add_dir_targets(args: &[String]) -> Vec<String> {
    let mut dirs = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--add-dir" {
            if let Some(dir) = args.get(i + 1).filter(|d| !d.trim().is_empty()) {
                dirs.push(dir.clone());
            }
            i += 2;
        } else if let Some(dir) = args[i].strip_prefix("--add-dir=") {
            if !dir.trim().is_empty() {
                dirs.push(dir.to_string());
            }
            i += 1;
        } else {
            i += 1;
        }
    }
    dirs
}

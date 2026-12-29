//! Native Claude JSONL session fork (T-529).
//!
//! Copies a Claude Code session JSONL file up to and including an optional target message UUID
//! into a newly minted session UUID in the same project directory, rewriting each entry's
//! `sessionId` field to the new UUID. The original session JSONL is never modified and remains
//! resumable with `claude --resume <original_id>`.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::Value;
use uuid::Uuid;

/// Outcome of a native Claude JSONL fork.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeForkOutcome {
    pub original_session_id: String,
    pub forked_session_id: String,
    pub original_path: PathBuf,
    pub forked_path: PathBuf,
    pub copied_lines: usize,
}

/// Errors returned when forking a Claude JSONL session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeForkError {
    NotFound(String),
    TargetMessageNotFound(String),
    Io(String),
}

impl std::fmt::Display for ClaudeForkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(msg) => write!(f, "Claude session JSONL not found: {msg}"),
            Self::TargetMessageNotFound(uuid) => {
                write!(f, "target message UUID not found in Claude session: {uuid}")
            }
            Self::Io(msg) => write!(f, "Claude session fork I/O error: {msg}"),
        }
    }
}

impl std::error::Error for ClaudeForkError {}

/// Locate `<session_id>.jsonl` under `claude_projects_dir` (searching one level of project dirs).
pub fn find_claude_session_jsonl(
    claude_projects_dir: &Path,
    native_session_id: &str,
) -> Option<PathBuf> {
    let filename = format!("{native_session_id}.jsonl");
    let direct = claude_projects_dir.join(&filename);
    if direct.is_file() {
        return Some(direct);
    }
    let entries = fs::read_dir(claude_projects_dir).ok()?;
    for entry in entries.flatten() {
        let candidate = entry.path().join(&filename);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Fork a Claude session JSONL file up to and including `up_to_message_uuid` (if provided).
///
/// The original JSONL file is strictly read-only and never altered.
pub fn fork_claude_session_jsonl(
    claude_projects_dir: &Path,
    original_session_id: &str,
    up_to_message_uuid: Option<&str>,
) -> Result<ClaudeForkOutcome, ClaudeForkError> {
    fork_claude_session_jsonl_with_options(
        claude_projects_dir,
        original_session_id,
        up_to_message_uuid,
        None,
        false,
    )
}

fn is_claude_conversation_message(entry: &Value) -> bool {
    let kind = entry.get("type").and_then(Value::as_str);
    if !matches!(kind, Some("user") | Some("assistant")) {
        return false;
    }
    if entry.get("isMeta").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    entry.get("message").is_some()
}

/// Fork a Claude session JSONL file up to an explicit target message UUID or 0-based conversation
/// message ordinal. When `exclude_target` is true (e.g. `mode = "before"`), truncation stops
/// strictly before the matched entry; otherwise it stops immediately after (inclusive).
///
/// The original JSONL file is strictly read-only and never altered.
pub fn fork_claude_session_jsonl_with_options(
    claude_projects_dir: &Path,
    original_session_id: &str,
    up_to_message_uuid: Option<&str>,
    target_message_ordinal: Option<u64>,
    exclude_target: bool,
) -> Result<ClaudeForkOutcome, ClaudeForkError> {
    let original_path = find_claude_session_jsonl(claude_projects_dir, original_session_id)
        .ok_or_else(|| ClaudeForkError::NotFound(original_session_id.to_string()))?;
    let parent_dir = original_path.parent().ok_or_else(|| {
        ClaudeForkError::Io(format!(
            "no parent directory for {}",
            original_path.display()
        ))
    })?;

    let raw = fs::read_to_string(&original_path)
        .map_err(|e| ClaudeForkError::Io(format!("read {}: {e}", original_path.display())))?;

    let target_uuid = up_to_message_uuid.map(str::trim).filter(|s| !s.is_empty());
    let forked_session_id = Uuid::new_v4().to_string();
    let mut out_lines: Vec<String> = Vec::new();
    let mut found_target = target_uuid.is_none() && target_message_ordinal.is_none();
    let mut seen_messages: u64 = 0;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parsed: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => {
                // Preserve non-JSON lines verbatim if any exist before the cut.
                out_lines.push(line.to_string());
                continue;
            }
        };

        let line_uuid = parsed
            .get("uuid")
            .and_then(Value::as_str)
            .or_else(|| {
                parsed
                    .get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(Value::as_str)
            })
            .map(str::to_string);

        let matched_this_line = if let Some(target) = target_uuid {
            line_uuid.as_deref() == Some(target)
        } else if let Some(target_ord) = target_message_ordinal {
            if is_claude_conversation_message(&parsed) {
                let current_ord = seen_messages;
                seen_messages += 1;
                current_ord == target_ord
            } else {
                false
            }
        } else {
            false
        };

        if matched_this_line && exclude_target {
            found_target = true;
            break;
        }

        if let Some(obj) = parsed.as_object_mut() {
            if obj.contains_key("sessionId") {
                obj.insert(
                    "sessionId".to_string(),
                    Value::String(forked_session_id.clone()),
                );
            }
        }
        out_lines.push(
            serde_json::to_string(&parsed)
                .map_err(|e| ClaudeForkError::Io(format!("serialize jsonl line: {e}")))?,
        );

        if matched_this_line {
            found_target = true;
            break;
        }
    }

    if !found_target {
        let label = target_uuid
            .map(str::to_string)
            .or_else(|| target_message_ordinal.map(|o| format!("ordinal:{o}")))
            .unwrap_or_default();
        return Err(ClaudeForkError::TargetMessageNotFound(label));
    }

    let forked_path = parent_dir.join(format!("{forked_session_id}.jsonl"));
    let tmp_path = parent_dir.join(format!(".{forked_session_id}.jsonl.tmp"));
    {
        let mut file = fs::File::create(&tmp_path)
            .map_err(|e| ClaudeForkError::Io(format!("create {}: {e}", tmp_path.display())))?;
        for line in &out_lines {
            writeln!(file, "{line}")
                .map_err(|e| ClaudeForkError::Io(format!("write {}: {e}", tmp_path.display())))?;
        }
        file.sync_all()
            .map_err(|e| ClaudeForkError::Io(format!("sync {}: {e}", tmp_path.display())))?;
    }
    fs::rename(&tmp_path, &forked_path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        ClaudeForkError::Io(format!(
            "rename {} -> {}: {e}",
            tmp_path.display(),
            forked_path.display()
        ))
    })?;

    Ok(ClaudeForkOutcome {
        original_session_id: original_session_id.to_string(),
        forked_session_id,
        original_path,
        forked_path,
        copied_lines: out_lines.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_jsonl(session_id: &str) -> String {
        [
            format!(r#"{{"type":"user","uuid":"u1","sessionId":"{session_id}","message":{{"role":"user","content":"hello"}}}}"#),
            format!(r#"{{"type":"assistant","uuid":"a1","sessionId":"{session_id}","message":{{"role":"assistant","content":"hi there"}}}}"#),
            format!(r#"{{"type":"user","uuid":"u2","sessionId":"{session_id}","message":{{"role":"user","content":"second turn"}}}}"#),
            format!(r#"{{"type":"assistant","uuid":"a2","sessionId":"{session_id}","message":{{"role":"assistant","content":"second reply"}}}}"#),
        ]
        .join("\n")
            + "\n"
    }

    #[test]
    fn forks_claude_jsonl_up_to_target_uuid_without_touching_original() {
        let root = std::env::temp_dir().join(format!("t529-claude-fork-{}", Uuid::new_v4()));
        let proj = root.join("-home-user-proj");
        fs::create_dir_all(&proj).unwrap();

        let orig_id = "orig-claude-session-1";
        let orig_path = proj.join(format!("{orig_id}.jsonl"));
        let original_bytes = sample_jsonl(orig_id);
        fs::write(&orig_path, &original_bytes).unwrap();

        let outcome = fork_claude_session_jsonl(&root, orig_id, Some("a1")).unwrap();
        assert_eq!(outcome.original_session_id, orig_id);
        assert_ne!(outcome.forked_session_id, orig_id);
        assert_eq!(outcome.copied_lines, 2);
        assert!(outcome.forked_path.is_file());

        // Original is untouched.
        assert_eq!(fs::read_to_string(&orig_path).unwrap(), original_bytes);

        // Fork contains only lines through a1, with rewritten sessionId.
        let forked_raw = fs::read_to_string(&outcome.forked_path).unwrap();
        let forked_lines: Vec<Value> = forked_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(forked_lines.len(), 2);
        assert_eq!(forked_lines[0]["uuid"], "u1");
        assert_eq!(forked_lines[1]["uuid"], "a1");
        assert_eq!(forked_lines[0]["sessionId"], outcome.forked_session_id);
        assert_eq!(forked_lines[1]["sessionId"], outcome.forked_session_id);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn errors_cleanly_when_target_uuid_is_missing() {
        let root = std::env::temp_dir().join(format!("t529-claude-fork-miss-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let orig_id = "orig-claude-session-2";
        fs::write(root.join(format!("{orig_id}.jsonl")), sample_jsonl(orig_id)).unwrap();

        let err = fork_claude_session_jsonl(&root, orig_id, Some("nonexistent")).unwrap_err();
        assert_eq!(
            err,
            ClaudeForkError::TargetMessageNotFound("nonexistent".to_string())
        );

        let _ = fs::remove_dir_all(&root);
    }
}

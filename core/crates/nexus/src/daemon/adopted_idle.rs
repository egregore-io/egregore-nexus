//! Bounded, read-only hooks evidence for the first bus paste on an adopted pane.

use serde_json::Value;
use std::fs::{self, Metadata, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const MAX_TAIL_BYTES: u64 = 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct HookStamp {
    len: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl HookStamp {
    fn read(meta: Metadata) -> Option<Self> {
        if !meta.is_file() {
            return None;
        }
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Some(Self {
            len: meta.len(),
            modified: meta.modified().ok()?,
            #[cfg(unix)]
            identity: (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()),
        })
    }
}

#[derive(Clone)]
pub(super) struct AdoptedIdleProof {
    path: PathBuf,
    stamp: HookStamp,
}

pub(super) enum AdoptedTurnTail {
    /// Full idle proof (no open foreground turn and no unclosed background hold).
    Idle(AdoptedIdleProof),
    /// Foreground turn closed (e.g. Antigravity `Stop` with `fullyIdle: false`); safe for
    /// foreground turn observation, while bus admission still waits for full idle.
    ForegroundIdle(AdoptedIdleProof),
    /// Single unambiguous open foreground turn recorded in the hooks file before adoption.
    Open {
        record: Value,
        end_offset: u64,
        proof: AdoptedIdleProof,
    },
}

impl AdoptedTurnTail {
    pub(super) fn capture(
        path: &Path,
        expected_len: u64,
        mut classify: impl FnMut(&Value) -> Boundary,
    ) -> Option<Self> {
        let stamp = HookStamp::read(fs::symlink_metadata(path).ok()?)?;
        if stamp.len != expected_len {
            return None;
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let mut file = options.open(path).ok()?;
        if HookStamp::read(file.metadata().ok()?)? != stamp {
            return None;
        }
        let start = stamp.len.saturating_sub(MAX_TAIL_BYTES);
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut bytes = Vec::new();
        file.take(stamp.len - start).read_to_end(&mut bytes).ok()?;
        if bytes.len() as u64 != stamp.len - start || !bytes.ends_with(b"\n") {
            return None;
        }
        // The bridge writes event envelopes at column zero. Some hooks put
        // newlines inside the payload, so parse the object stream.
        let offset = if start == 0 {
            0
        } else {
            bytes
                .windows(b"\n{\"event\"".len())
                .position(|window| window == b"\n{\"event\"")?
                + 1
        };
        let mut stream =
            serde_json::Deserializer::from_slice(&bytes[offset..]).into_iter::<Value>();
        let mut parsed: Vec<(Value, u64)> = Vec::new();
        while let Some(item) = stream.next() {
            let value = item.ok()?;
            let end_offset = start + offset as u64 + stream.byte_offset() as u64;
            parsed.push((value, end_offset));
        }
        let proof = AdoptedIdleProof {
            path: path.to_owned(),
            stamp,
        };
        if !proof.is_current() {
            return None;
        }
        let boundaries: Vec<Boundary> = parsed.iter().map(|(v, _)| classify(v)).collect();
        let clipped = start != 0;
        if completed_tail(boundaries.iter().rev(), clipped, false) {
            return Some(Self::Idle(proof));
        }
        if completed_tail(boundaries.iter().rev(), clipped, true) {
            return Some(Self::ForegroundIdle(proof));
        }
        if let Some(open_idx) = open_turn_start_index(&boundaries, clipped) {
            let (record, end_offset) = parsed.swap_remove(open_idx);
            return Some(Self::Open {
                record,
                end_offset,
                proof,
            });
        }
        None
    }
}

impl AdoptedIdleProof {
    pub(super) fn capture(
        path: &Path,
        expected_len: u64,
        classify: impl FnMut(&Value) -> Boundary,
    ) -> Option<Self> {
        match AdoptedTurnTail::capture(path, expected_len, classify) {
            Some(AdoptedTurnTail::Idle(proof)) => Some(proof),
            _ => None,
        }
    }

    pub(super) fn is_current(&self) -> bool {
        fs::symlink_metadata(&self.path)
            .ok()
            .and_then(HookStamp::read)
            .is_some_and(|stamp| stamp == self.stamp)
    }
}

pub(super) enum Boundary {
    Start(Option<String>),
    Stop(Option<String>),
    /// Foreground-only Stop (e.g. Antigravity `Stop` with `fullyIdle: false`).
    ForegroundStop(Option<String>),
    Resume,
    /// Background subagent completion; does not open a root turn and does not invalidate a
    /// preceding root `Stop`, but never proves idle on its own without a preceding root `Stop`
    /// or `Resume`.
    SubagentStop,
    /// Compaction started (`PreCompact`); while unclosed it invalidates adopted idle.
    CompactStart,
    /// Compaction finished (`PostCompact` or `SessionStart(source="compact")`); closes a
    /// preceding `CompactStart` without opening a new root turn.
    CompactEnd,
    Activity,
    Uncertain,
}

fn consume_closed_compaction<'a>(
    events: &mut std::iter::Peekable<impl Iterator<Item = &'a Boundary>>,
) -> bool {
    use Boundary::*;
    if !matches!(events.next(), Some(CompactEnd)) {
        return false;
    }
    while let Some(ev) = events.peek() {
        match ev {
            CompactEnd | SubagentStop => {
                events.next();
            }
            CompactStart => {
                events.next();
                return true;
            }
            _ => return false,
        }
    }
    false
}

fn completed_tail<'a>(
    events: impl Iterator<Item = &'a Boundary>,
    clipped: bool,
    allow_foreground_stop: bool,
) -> bool {
    use Boundary::*;
    let mut events = events.peekable();
    let mut saw_resume = false;
    while let Some(ev) = events.peek() {
        match ev {
            Resume => {
                saw_resume = true;
                events.next();
            }
            SubagentStop => {
                events.next();
            }
            CompactEnd => {
                if !consume_closed_compaction(&mut events) {
                    return false;
                }
            }
            _ => break,
        }
    }
    let Some(next) = events.next() else {
        return !clipped && saw_resume;
    };
    let stop = match next {
        Stop(stop) => stop,
        ForegroundStop(stop) if allow_foreground_stop => stop,
        _ => return false,
    };
    let Some(Start(start)) =
        events.find(|event| !matches!(event, Activity | SubagentStop | CompactStart | CompactEnd))
    else {
        return false;
    };
    if matches!((start, stop), (Some(start), Some(stop)) if start != stop) {
        return false;
    }
    // A second unmatched start makes the terminal boundary ambiguous, even
    // when both turns omitted prompt IDs.
    match events.find(|event| !matches!(event, Activity | SubagentStop | CompactStart | CompactEnd))
    {
        Some(Stop(_) | ForegroundStop(_) | Resume) => true,
        None => !clipped,
        _ => false,
    }
}

/// Find the index of a single unambiguous open `Start` at the tail of the hook log.
fn open_turn_start_index(boundaries: &[Boundary], clipped: bool) -> Option<usize> {
    use Boundary::*;
    let mut idx = boundaries.len();
    let start_idx = loop {
        idx = idx.checked_sub(1)?;
        match &boundaries[idx] {
            Activity | SubagentStop | CompactStart | CompactEnd => continue,
            Start(_) => break idx,
            _ => return None,
        }
    };
    // Ensure the open start is not preceded by a second unmatched start or uncertain boundary.
    let mut prev = start_idx;
    loop {
        if prev == 0 {
            return (!clipped).then_some(start_idx);
        }
        prev -= 1;
        match &boundaries[prev] {
            Activity | SubagentStop | CompactStart | CompactEnd => continue,
            Stop(_) | ForegroundStop(_) | Resume => return Some(start_idx),
            _ => return None,
        }
    }
}

/// Bounded read-only check of a Claude transcript tail to determine whether an open hook prompt
/// already reached a structured terminal record (e.g. user interruption with no `Stop` hook, or
/// `stop_hook_summary` / `turn_duration` / non-`tool_use` assistant `stop_reason`).
pub(super) fn claude_transcript_confirms_prompt_ended(
    transcript_path: &Path,
    root_session_id: &str,
    prompt_id: Option<&str>,
) -> bool {
    let Ok(meta) = fs::symlink_metadata(transcript_path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let len = meta.len();
    if len == 0 {
        return false;
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let Ok(mut file) = options.open(transcript_path) else {
        return false;
    };
    let start = len.saturating_sub(MAX_TAIL_BYTES);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return false;
    }
    let mut bytes = Vec::new();
    if file.take(len - start).read_to_end(&mut bytes).is_err() {
        return false;
    }
    let slice = if start == 0 {
        &bytes[..]
    } else if let Some(pos) = bytes.iter().position(|b| *b == b'\n') {
        &bytes[pos + 1..]
    } else {
        return false;
    };
    let text = match std::str::from_utf8(slice) {
        Ok(s) => s,
        Err(_) => return false,
    };

    use nexus_harness_claude::native::turn_observation::{
        parse_native_turn_record, ClaudeNativeTurnRecordKind,
    };

    let mut saw_matching_prompt = prompt_id.is_none();
    let mut ended_after_prompt = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            // Corrupt/partial trailing line: fail closed.
            return false;
        };
        if value.get("isSidechain").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let row_sid = value
            .get("sessionId")
            .or_else(|| value.get("session_id"))
            .and_then(Value::as_str);
        if row_sid.is_some_and(|s| s != root_session_id) {
            continue;
        }
        if let Some(turn_rec) = parse_native_turn_record(&value) {
            match turn_rec.kind {
                ClaudeNativeTurnRecordKind::Input { prompt_id: row_pid } => {
                    if let Some(expected) = prompt_id {
                        if row_pid == expected {
                            saw_matching_prompt = true;
                            ended_after_prompt = false;
                        } else if saw_matching_prompt {
                            // A newer user prompt appeared after the target prompt; fail closed.
                            return false;
                        }
                    } else {
                        saw_matching_prompt = true;
                        ended_after_prompt = false;
                    }
                    continue;
                }
                ClaudeNativeTurnRecordKind::Interrupted {
                    prompt_id: row_pid, ..
                } => {
                    if saw_matching_prompt
                        && prompt_id
                            .is_none_or(|exp| row_pid.as_deref().is_none_or(|got| got == exp))
                    {
                        ended_after_prompt = true;
                    }
                    continue;
                }
                ClaudeNativeTurnRecordKind::Assistant { .. } | ClaudeNativeTurnRecordKind::Link => {
                }
            }
        }
        if !saw_matching_prompt {
            continue;
        }
        match value.get("type").and_then(Value::as_str) {
            Some("system")
                if matches!(
                    value.get("subtype").and_then(Value::as_str),
                    Some("stop_hook_summary" | "turn_duration")
                ) =>
            {
                ended_after_prompt = true;
            }
            Some("assistant") => {
                if let Some(reason) = value
                    .pointer("/message/stop_reason")
                    .and_then(Value::as_str)
                {
                    if reason == "tool_use" {
                        ended_after_prompt = false;
                    } else if matches!(
                        reason,
                        "end_turn" | "max_tokens" | "stop_sequence" | "refusal"
                    ) {
                        ended_after_prompt = true;
                    }
                }
            }
            _ => {}
        }
    }
    saw_matching_prompt && ended_after_prompt
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tail(seq: Vec<Boundary>, clipped: bool) -> bool {
        completed_tail(seq.iter().rev(), clipped, false)
    }

    #[test]
    fn trailing_subagent_stop_preserves_completed_root_turn_idle_proof() {
        use Boundary::*;
        // Exact T-1097 live schedule: UserPromptSubmit -> Stop -> SubagentStop.
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                SubagentStop
            ],
            false
        ));
        // Multiple trailing SubagentStops and Resume after trailing SubagentStop.
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                SubagentStop,
                SubagentStop,
            ],
            false
        ));
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                SubagentStop,
                Resume,
            ],
            false
        ));
        // SubagentStop occurring mid-turn before root Stop.
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Activity,
                SubagentStop,
                Stop(Some("p1".into())),
            ],
            false
        ));
        // Negative controls: SubagentStop must NEVER prove idle without a completed root Stop
        // or Resume, and real root activity after Stop must still fail closed.
        assert!(!tail(vec![Start(Some("p1".into())), SubagentStop], false));
        assert!(!tail(vec![SubagentStop], false));
        assert!(!tail(
            vec![Start(Some("p1".into())), Stop(Some("p1".into())), Activity,],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                SubagentStop,
                Activity,
            ],
            false
        ));
        assert!(!tail(
            vec![Start(Some("p1".into())), Stop(Some("p1".into())), Uncertain,],
            false
        ));
    }

    #[test]
    fn closed_compaction_preserves_completed_root_turn_idle_proof() {
        use Boundary::*;
        // Exact captured session tail (both unclipped and clipped >1 MiB tail).
        for clipped in [false, true] {
            assert!(tail(
                vec![
                    Start(Some("p0".into())),
                    Stop(Some("p0".into())),
                    Start(Some("p1".into())),
                    Stop(Some("p1".into())),
                    CompactStart,
                    SubagentStop,
                    CompactEnd,
                ],
                clipped
            ));
        }
        // PostCompact + SessionStart(compact), consecutive compactions, and mid/inter-turn compactions.
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactStart,
                CompactEnd,
                CompactEnd,
            ],
            false
        ));
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactStart,
                CompactEnd,
                CompactStart,
                SubagentStop,
                CompactEnd,
            ],
            false
        ));
        assert!(tail(
            vec![
                Start(Some("p1".into())),
                CompactStart,
                CompactEnd,
                Stop(Some("p1".into())),
            ],
            false
        ));
        assert!(tail(
            vec![
                Start(Some("p0".into())),
                Stop(Some("p0".into())),
                CompactStart,
                CompactEnd,
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
            ],
            true
        ));
        assert!(tail(vec![Resume, CompactStart, CompactEnd], false));
        assert!(!tail(vec![Resume, CompactStart, CompactEnd], true));

        // Negative fail-closed controls.
        assert!(!tail(vec![CompactStart, CompactEnd], false));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactStart,
                SubagentStop,
            ],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                CompactStart,
                SubagentStop,
                CompactEnd,
            ],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactEnd,
            ],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactStart,
                Activity,
                CompactEnd,
            ],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                CompactStart,
                CompactEnd,
                Activity,
            ],
            false
        ));
        assert!(!tail(
            vec![
                Start(Some("p0".into())),
                CompactStart,
                CompactEnd,
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
            ],
            false
        ));
    }

    #[test]
    fn open_turn_start_index_finds_single_unambiguous_open_turn() {
        use Boundary::*;
        assert_eq!(
            open_turn_start_index(
                &[
                    Resume,
                    Start(Some("p1".into())),
                    Stop(Some("p1".into())),
                    Start(Some("p2".into())),
                    Activity,
                    SubagentStop,
                ],
                false
            ),
            Some(3)
        );
        assert_eq!(
            open_turn_start_index(&[Start(Some("p1".into()))], false),
            Some(0)
        );
        // Clipped history with no preceding boundary fails closed.
        assert_eq!(
            open_turn_start_index(&[Start(Some("p1".into())), Activity], true),
            None
        );
        // Overlapping unmatched starts fail closed.
        assert_eq!(
            open_turn_start_index(&[Start(Some("p1".into())), Start(Some("p2".into()))], false),
            None
        );
        // Preceding ForegroundStop cleanly closes the earlier turn.
        assert_eq!(
            open_turn_start_index(
                &[
                    Start(Some("p1".into())),
                    ForegroundStop(Some("p1".into())),
                    Start(Some("p2".into())),
                ],
                true
            ),
            Some(2)
        );
    }

    #[test]
    fn foreground_stop_proves_foreground_idle_without_claiming_full_idle() {
        use Boundary::*;
        let seq = vec![Start(Some("p1".into())), ForegroundStop(Some("p1".into()))];
        assert!(!completed_tail(seq.iter().rev(), false, false));
        assert!(completed_tail(seq.iter().rev(), false, true));
    }

    #[test]
    fn claude_transcript_confirms_interrupted_and_ended_turns_and_rejects_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let tp = dir.path().join("transcript.jsonl");
        let user_row = r#"{"parentUuid":null,"isSidechain":false,"promptId":"p1","type":"user","message":{"role":"user","content":"run"},"uuid":"u1","timestamp":"2026-12-26T03:40:10.000Z","sessionId":"root"}"#;
        let tool_use_row = r#"{"parentUuid":"u1","isSidechain":false,"type":"assistant","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{}}],"stop_reason":"tool_use"},"uuid":"a1","timestamp":"2026-12-26T03:40:11.000Z","sessionId":"root"}"#;
        let interrupted_row = r#"{"parentUuid":"a1","isSidechain":false,"promptId":"p1","type":"user","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user for tool use]"}]},"rowSource":"harness","uuid":"u2","timestamp":"2026-12-26T03:40:12.000Z","interruptedMessageId":"m1","sessionId":"root"}"#;
        let end_turn_row = r#"{"parentUuid":"a1","isSidechain":false,"type":"assistant","message":{"id":"m2","role":"assistant","content":[{"type":"text","text":"done"}],"stop_reason":"end_turn"},"uuid":"a2","timestamp":"2026-12-26T03:40:13.000Z","sessionId":"root"}"#;

        // Still executing tool_use -> NOT ended.
        fs::write(&tp, format!("{user_row}\n{tool_use_row}\n")).unwrap();
        assert!(!claude_transcript_confirms_prompt_ended(
            &tp,
            "root",
            Some("p1")
        ));

        // Interrupted row -> ended.
        fs::write(
            &tp,
            format!("{user_row}\n{tool_use_row}\n{interrupted_row}\n"),
        )
        .unwrap();
        assert!(claude_transcript_confirms_prompt_ended(
            &tp,
            "root",
            Some("p1")
        ));

        // Assistant end_turn -> ended.
        fs::write(&tp, format!("{user_row}\n{tool_use_row}\n{end_turn_row}\n")).unwrap();
        assert!(claude_transcript_confirms_prompt_ended(
            &tp,
            "root",
            Some("p1")
        ));

        // Corrupt trailing line -> fail closed.
        fs::write(&tp, format!("{user_row}\n{end_turn_row}\n{{\"broken\":")).unwrap();
        assert!(!claude_transcript_confirms_prompt_ended(
            &tp,
            "root",
            Some("p1")
        ));
    }
}

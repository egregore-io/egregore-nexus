//! Bounded, read-only hooks evidence for the first bus paste on an adopted pane.

use serde_json::Value;
use std::fs::{self, Metadata, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const MAX_TAIL_BYTES: u64 = 1024 * 1024;

#[derive(PartialEq, Eq)]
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

pub(super) struct AdoptedIdleProof {
    path: PathBuf,
    stamp: HookStamp,
}

impl AdoptedIdleProof {
    pub(super) fn capture(
        path: &Path,
        expected_len: u64,
        classify: impl FnMut(&Value) -> Boundary,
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
        let records = serde_json::Deserializer::from_slice(&bytes[offset..])
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let proof = Self {
            path: path.to_owned(),
            stamp,
        };
        (completed_tail(records.iter().rev().map(classify), start != 0) && proof.is_current())
            .then_some(proof)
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

fn consume_closed_compaction(
    events: &mut std::iter::Peekable<impl Iterator<Item = Boundary>>,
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

fn completed_tail(events: impl Iterator<Item = Boundary>, clipped: bool) -> bool {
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
    let Stop(stop) = next else {
        return false;
    };
    let Some(Start(start)) = events.find(|event| {
        !matches!(
            event,
            Activity | SubagentStop | CompactStart | CompactEnd
        )
    }) else {
        return false;
    };
    if matches!((&start, &stop), (Some(start), Some(stop)) if start != stop) {
        return false;
    }
    // A second unmatched start makes the terminal boundary ambiguous, even
    // when both turns omitted prompt IDs.
    match events.find(|event| {
        !matches!(
            event,
            Activity | SubagentStop | CompactStart | CompactEnd
        )
    }) {
        Some(Stop(_) | Resume) => true,
        None => !clipped,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tail(seq: Vec<Boundary>, clipped: bool) -> bool {
        completed_tail(seq.into_iter().rev(), clipped)
    }

    #[test]
    fn t1097_trailing_subagent_stop_preserves_completed_root_turn_idle_proof() {
        use Boundary::*;
        // Exact T-1097 live schedule: UserPromptSubmit -> Stop -> SubagentStop.
        assert!(tail(
            vec![Start(Some("p1".into())), Stop(Some("p1".into())), SubagentStop],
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
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                Activity,
            ],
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
            vec![
                Start(Some("p1".into())),
                Stop(Some("p1".into())),
                Uncertain,
            ],
            false
        ));
    }

    #[test]
    fn t1166_closed_compaction_preserves_completed_root_turn_idle_proof() {
        use Boundary::*;
        // Exact Pliny batch7 tail (both unclipped and clipped >1 MiB tail).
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
}

//! Native hook-log resume identity policy.
use super::transcript::parse_transcript_value;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::io::Read;
use std::path::{Path, PathBuf};

const RESUME_HOOK_CHUNK_BYTES: usize = 64 * 1024;
const MAX_RESUME_PENDING_OBJECT_BYTES: usize = 4 * 1024 * 1024;
const MAX_TRACKED_RESUME_SESSIONS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeHookHarvest {
    pub session_id: String,
    pub transcript_path: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarvestError {
    MissingHookLog,
    NoNativeSessionId,
    AmbiguousNativeSessionId(BTreeSet<String>),
    Io(String),
}

#[derive(Default)]
struct HookHarvestAccumulator {
    ids: BTreeSet<String>,
    ids_overflowed: bool,
    latest_session_start: Option<String>,
    latest_session_start_transcript: Option<PathBuf>,
    latest_transcript_by_session: HashMap<String, PathBuf>,
}

impl HookHarvestAccumulator {
    fn observe_value(&mut self, value: &Value) {
        let Some(record) = parse_transcript_value(value) else {
            return;
        };
        let Some(session_id) = record.session_id else {
            return;
        };
        let payload = value.get("payload").unwrap_or(value);
        let event = payload
            .get("hook_event_name")
            .or_else(|| payload.get("hookEventName"))
            .or_else(|| value.get("event"))
            .and_then(Value::as_str);
        if event == Some("SessionStart") {
            let same_session = self.latest_session_start.as_deref() == Some(session_id.as_str());
            self.latest_session_start = Some(session_id.clone());
            if let Some(transcript_path) = record.transcript_path.as_ref() {
                self.latest_session_start_transcript = Some(PathBuf::from(transcript_path));
            } else if !same_session {
                self.latest_session_start_transcript =
                    self.latest_transcript_by_session.get(&session_id).cloned();
            }
        }
        if let Some(transcript_path) = record.transcript_path {
            let path = PathBuf::from(transcript_path);
            let is_latest_start = self.latest_session_start.as_deref() == Some(session_id.as_str());
            if is_latest_start {
                self.latest_session_start_transcript = Some(path.clone());
            }
            if self.latest_transcript_by_session.contains_key(&session_id)
                || self.latest_transcript_by_session.len() < MAX_TRACKED_RESUME_SESSIONS
            {
                self.latest_transcript_by_session
                    .insert(session_id.clone(), path);
            } else if is_latest_start {
                if let Some(evict_key) = self
                    .latest_transcript_by_session
                    .keys()
                    .find(|k| Some(k.as_str()) != self.latest_session_start.as_deref())
                    .cloned()
                {
                    self.latest_transcript_by_session.remove(&evict_key);
                    self.latest_transcript_by_session
                        .insert(session_id.clone(), path);
                }
            }
        }
        if self.ids.contains(&session_id) || self.ids.len() < MAX_TRACKED_RESUME_SESSIONS {
            self.ids.insert(session_id);
        } else {
            self.ids_overflowed = true;
        }
    }
}

fn oversized_record_error() -> HarvestError {
    HarvestError::Io(format!(
        "hook log record exceeded {MAX_RESUME_PENDING_OBJECT_BYTES} bytes before completion"
    ))
}

fn stream_hook_harvest(path: &Path) -> Result<HookHarvestAccumulator, HarvestError> {
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(HarvestError::MissingHookLog)
        }
        Err(e) => return Err(HarvestError::Io(e.to_string())),
    };

    let mut acc = HookHarvestAccumulator::default();
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0u8; RESUME_HOOK_CHUNK_BYTES];

    loop {
        let read = file
            .read(&mut chunk)
            .map_err(|e| HarvestError::Io(e.to_string()))?;
        let at_eof = read == 0;
        if read > 0 {
            pending.extend_from_slice(&chunk[..read]);
        }

        let mut consumed = 0usize;
        let mut subslice_base = 0usize;
        let mut stream = serde_json::Deserializer::from_slice(&pending).into_iter::<Value>();
        while let Some(item) = stream.next() {
            match item {
                Ok(value) => {
                    let end_offset = subslice_base + stream.byte_offset();
                    let record_bytes = end_offset.saturating_sub(consumed);
                    if record_bytes > MAX_RESUME_PENDING_OBJECT_BYTES {
                        return Err(oversized_record_error());
                    }
                    consumed = end_offset;
                    acc.observe_value(&value);
                }
                Err(err) if err.is_eof() => {
                    if pending.len().saturating_sub(consumed) > MAX_RESUME_PENDING_OBJECT_BYTES {
                        return Err(oversized_record_error());
                    }
                    if at_eof {
                        // A truncated prefix line followed by later valid JSON lines must not
                        // hide subsequent single-line records.
                        if let Some(nl) = pending[consumed..].iter().position(|&b| b == b'\n') {
                            consumed += nl + 1;
                            subslice_base = consumed;
                            stream =
                                serde_json::Deserializer::from_slice(&pending[subslice_base..])
                                    .into_iter::<Value>();
                            continue;
                        }
                    }
                    break;
                }
                Err(_) => {
                    if let Some(nl) = pending[consumed..].iter().position(|&b| b == b'\n') {
                        consumed += nl + 1;
                        subslice_base = consumed;
                        stream = serde_json::Deserializer::from_slice(&pending[subslice_base..])
                            .into_iter::<Value>();
                        continue;
                    }
                    if !at_eof && pending.len() < MAX_RESUME_PENDING_OBJECT_BYTES {
                        break;
                    }
                    return Err(oversized_record_error());
                }
            }
        }

        if consumed > 0 {
            pending.drain(..consumed);
        }
        if pending.len() > MAX_RESUME_PENDING_OBJECT_BYTES {
            // Never silently discard an oversized record (which could be a valid SessionStart
            // superseding an earlier session id). Fail explicitly instead of resuming stale state.
            return Err(oversized_record_error());
        }
        if at_eof {
            break;
        }
    }

    Ok(acc)
}

/// The Claude session id this runtime's bridge currently belongs to. Ownership is the
/// runtime's: when the log names several Claude sessions, the latest `SessionStart` (a resume,
/// fork or `/clear`) is the one to resume. Several ids with no `SessionStart` at all cannot be
/// ordered and stay ambiguous.
pub fn harvest_claude_hook_resume_id(path: &Path) -> Result<ClaudeHookHarvest, HarvestError> {
    let mut acc = stream_hook_harvest(path)?;
    let session_id = match (acc.ids.len(), acc.ids_overflowed) {
        (0, false) => return Err(HarvestError::NoNativeSessionId),
        (1, false) => acc.ids.into_iter().next().expect("one id"),
        _ => match acc.latest_session_start {
            Some(started) => started,
            None => return Err(HarvestError::AmbiguousNativeSessionId(acc.ids)),
        },
    };
    let transcript_path = acc
        .latest_session_start_transcript
        .or_else(|| acc.latest_transcript_by_session.remove(&session_id));
    Ok(ClaudeHookHarvest {
        session_id,
        transcript_path,
    })
}

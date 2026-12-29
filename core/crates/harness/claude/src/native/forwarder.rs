//! Claude native bridge forwarder.
//!
//! The first bridge pass is an explicit `forward_once`: read append-only hook object streams from
//! their persisted byte cursors, emit Nexus `agent.update` events, and persist the new cursors. A
//! later live loop can call this repeatedly or wrap it with file watching without changing the
//! parser or storage contract. Completed `MessageDisplay` occurrences are paired FIFO with grouped
//! transcript assistant records because current Claude hook UUIDs and transcript model ids occupy
//! different namespaces.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use nexus_common::NexusError;
use nexus_contracts::events::{ChildResolution, ChildStream, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_store::repos::{ChildStreamEvents, DaemonState, LaneMutation, ProducerIdentities};
use nexus_store::Store;
use nexus_transcript::ToolCallObservation;
use serde_json::{json, Value};

use crate::native::bridge::ClaudeNativeBridgePaths;
use crate::native::codec::{
    text_event_with_item_id, tool_event, tool_observation, turn_boundary_event,
    text_alias_event, unresolved_text_pairing_event, user_input_event, user_input_event_with_lineage,
    ClaudeNativeEvent,
};
use crate::native::compaction::{
    now_ms, settle as settle_compaction, CompactionSignals, HookCompactionSignal,
    TranscriptCompactionSignal,
};
use crate::native::message_delta::parse_message_display_value;
use crate::native::model_reporting::{
    capture_edge_samples_from_file, open_regular_transcript_file, update_edge_samples,
    verify_edge_samples, ClaudeTranscriptRead, TranscriptFileId, TranscriptReadCounters,
    TranscriptReadMetrics,
};
use crate::native::transcript::{
    parse_hook_record, parse_transcript_value, transcript_queue_operation,
    transcript_root_user_branch_row, transcript_user_input_row, transcript_user_origin_marks,
    AssistantText, ClaudeHookRecord, ClaudeToolUpdate, CompactionPhase, RootUserBranchRow,
    TranscriptQueueOperation, TranscriptRecord, TranscriptUserInputRow, TurnBoundary,
    UserInputOriginMarks,
};
use crate::storage::{
    ClaudeChildCursor, ClaudeChildStreamsRepo, ClaudeRuntimeInitialCursors, ClaudeRuntimeLaunch,
    ClaudeRuntimeState, ClaudeRuntimeStateRepo,
};

/// Subagent transcript files one child pass will serve; the rest are served by later passes,
/// least recently served first, so every file is reached.
const MAX_CHILD_FILES_PER_PASS: usize = 32;
/// Directory entries one pass will list per owned session's `subagents/` directory.
const MAX_CHILD_DIR_ENTRIES: usize = 1024;
/// Bytes one pass will read from one subagent file, starting at its cursor.
const MAX_CHILD_BYTES_PER_FILE_PASS: u64 = 256 * 1024;
/// Records one pass will forward from one subagent file.
const MAX_CHILD_RECORDS_PER_FILE_PASS: usize = 256;
/// Bytes of a subagent file's first line read to establish its source generation.
const MAX_CHILD_META_LINE_BYTES: u64 = 64 * 1024;
/// Minimum age since a subagent file's last modification before an idle pass may trust an
/// unchanged `(dev, ino, len, mtime, ctime)` stat match instead of re-reading the file.
const CHILD_IDLE_SETTLE_AGE: Duration = Duration::from_secs(2);
/// Periodic full-continuity re-verification interval for settled, unchanged subagent files.
const CHILD_IDLE_REVERIFY_INTERVAL: Duration = Duration::from_secs(60);
/// Maximum cached stat entries across sessions for subagent files.
const MAX_CHILD_STAT_ENTRIES: usize = 2048;
/// Maximum forwarder polls to hold a gapped `MessageDisplay` message waiting for missing lower
/// indices before flushing buffered chunks in index order (~2s at the default 250ms poll cadence).
const MAX_MESSAGE_REORDER_WAIT_POLLS: usize = 8;
/// Maximum wall-clock duration to hold a gapped `MessageDisplay` message before flushing.
const MAX_MESSAGE_REORDER_WAIT: Duration = Duration::from_secs(2);
/// Maximum out-of-order chunks buffered for a single message before forcing an ordered flush.
const MAX_PENDING_CHUNKS_PER_MESSAGE: usize = 128;
/// Maximum concurrent tracked `MessageDisplay` messages per runtime session.
const MAX_TRACKED_MESSAGES_PER_SESSION: usize = 64;
/// Maximum completed `MessageDisplay` message ids remembered per runtime session for late dedup.
const MAX_COMPLETED_MESSAGES_PER_SESSION: usize = 64;
/// Maximum runtime sessions tracked in the process-local `MessageDisplay` reorder registry.
const MAX_TRACKED_MESSAGE_SESSIONS: usize = 256;
/// Bounded bytes read per pass from `hooks.jsonl` or `message_display.jsonl`.
const MAX_HOOK_BYTES_PER_PASS: usize = 256 * 1024;
/// Bounded records parsed per pass from `hooks.jsonl` or `message_display.jsonl`.
#[doc(hidden)]
pub const MAX_HOOK_RECORDS_PER_PASS: usize = 256;
/// Bounded bytes read per pass from the Claude transcript JSONL.
const MAX_TRANSCRIPT_BYTES_PER_PASS: usize = 256 * 1024;
/// Bounded records parsed per pass from the Claude transcript JSONL.
const MAX_TRANSCRIPT_RECORDS_PER_PASS: usize = 256;
/// Single-record ceiling when one JSON object exceeds the per-pass byte budget.
const MAX_SINGLE_RECORD_BYTES: usize = 4 * 1024 * 1024;
/// Bounded `(tool_use_id, phase)` keys retained per session for transcript tool-update dedupe.
const MAX_DEDUPED_TOOL_PHASES_PER_SESSION: usize = 1024;
/// Bounded number of sessions retained in the process-local tool-phase dedupe registry.
const MAX_TOOL_DEDUPE_SESSIONS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ToolUpdatePhase {
    Start,
    Result,
}

struct SessionToolPhaseDedupe {
    transcript_path: PathBuf,
    seen: HashSet<(String, ToolUpdatePhase)>,
    order: VecDeque<(String, ToolUpdatePhase)>,
}

impl SessionToolPhaseDedupe {
    fn new(transcript_path: PathBuf) -> Self {
        Self {
            transcript_path,
            seen: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    fn admit(&mut self, update: &ClaudeToolUpdate) -> bool {
        let (id, phase) = match update {
            ClaudeToolUpdate::Start { id, .. } => (id.as_str(), ToolUpdatePhase::Start),
            ClaudeToolUpdate::Result { id, .. } => (id.as_str(), ToolUpdatePhase::Result),
        };
        if id.is_empty() {
            return true;
        }
        let key = (id.to_owned(), phase);
        if !self.seen.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        while self.seen.len() > MAX_DEDUPED_TOOL_PHASES_PER_SESSION {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.seen.remove(&oldest);
        }
        true
    }
}

#[derive(Default)]
struct ToolPhaseDedupeRegistry {
    sessions: HashMap<SessionId, SessionToolPhaseDedupe>,
    order: VecDeque<SessionId>,
}

impl ToolPhaseDedupeRegistry {
    fn clear(&mut self, session: &SessionId) {
        self.sessions.remove(session);
        self.order.retain(|candidate| candidate != session);
    }

    fn filter_updates(
        &mut self,
        session: &SessionId,
        transcript_path: &Path,
        updates: &[ClaudeToolUpdate],
    ) -> Vec<ClaudeToolUpdate> {
        if updates.is_empty() {
            return Vec::new();
        }
        if !self.sessions.contains_key(session) {
            self.sessions.insert(
                session.clone(),
                SessionToolPhaseDedupe::new(transcript_path.to_path_buf()),
            );
            self.order.push_back(session.clone());
            while self.sessions.len() > MAX_TOOL_DEDUPE_SESSIONS {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.sessions.remove(&oldest);
            }
        }
        let entry = self
            .sessions
            .get_mut(session)
            .expect("session dedupe entry inserted above");
        if entry.transcript_path != transcript_path {
            entry.transcript_path = transcript_path.to_path_buf();
            entry.seen.clear();
            entry.order.clear();
        }
        updates
            .iter()
            .filter(|update| entry.admit(update))
            .cloned()
            .collect()
    }
}

fn tool_phase_dedupe_registry() -> &'static Mutex<ToolPhaseDedupeRegistry> {
    static REGISTRY: OnceLock<Mutex<ToolPhaseDedupeRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(ToolPhaseDedupeRegistry::default()))
}

fn clear_tool_phase_dedupe(session: &SessionId) {
    tool_phase_dedupe_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear(session);
}

const MAX_USER_BRANCH_SESSIONS: usize = 256;
const MAX_USER_BRANCH_ENTRIES_PER_SESSION: usize = 512;
const USER_BRANCH_SEED_TAIL_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone)]
struct ActiveBranchSibling {
    prompt_id: Option<String>,
    text: String,
}

#[derive(Debug, Clone)]
struct EmittedUserBranch {
    client_message_id: Option<String>,
    prompt_id: Option<String>,
    text: String,
    had_response: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HookUserInputDecision {
    SkipSuperseded,
    SkipIdenticalResubmit,
    Emit {
        parent_uuid: Option<String>,
        supersedes: Option<String>,
    },
}

struct SessionUserBranchState {
    transcript_path: PathBuf,
    seeded: bool,
    by_prompt_id: HashMap<String, RootUserBranchRow>,
    prompt_id_order: VecDeque<String>,
    latest_by_parent: HashMap<String, ActiveBranchSibling>,
    parent_order: VecDeque<String>,
    latest_by_text: HashMap<String, String>,
    text_order: VecDeque<String>,
    emitted_by_parent: HashMap<String, EmittedUserBranch>,
    emitted_order: VecDeque<String>,
    last_emitted_parent: Option<String>,
    origin_marks_by_prompt_id: HashMap<String, UserInputOriginMarks>,
    origin_marks_prompt_order: VecDeque<String>,
    origin_marks_by_text: HashMap<String, UserInputOriginMarks>,
    origin_marks_text_order: VecDeque<String>,
}

impl SessionUserBranchState {
    fn new(transcript_path: PathBuf) -> Self {
        Self {
            transcript_path,
            seeded: false,
            by_prompt_id: HashMap::new(),
            prompt_id_order: VecDeque::new(),
            latest_by_parent: HashMap::new(),
            parent_order: VecDeque::new(),
            latest_by_text: HashMap::new(),
            text_order: VecDeque::new(),
            emitted_by_parent: HashMap::new(),
            emitted_order: VecDeque::new(),
            last_emitted_parent: None,
            origin_marks_by_prompt_id: HashMap::new(),
            origin_marks_prompt_order: VecDeque::new(),
            origin_marks_by_text: HashMap::new(),
            origin_marks_text_order: VecDeque::new(),
        }
    }

    fn reset(&mut self, transcript_path: PathBuf) {
        *self = Self::new(transcript_path);
    }

    fn insert_bounded<V>(
        map: &mut HashMap<String, V>,
        order: &mut VecDeque<String>,
        key: String,
        value: V,
    ) {
        if !map.contains_key(&key) {
            order.push_back(key.clone());
        }
        map.insert(key, value);
        while map.len() > MAX_USER_BRANCH_ENTRIES_PER_SESSION {
            let Some(oldest) = order.pop_front() else {
                break;
            };
            map.remove(&oldest);
        }
    }

    fn observe_root_row(&mut self, row: RootUserBranchRow) {
        if let Some(pid) = row.prompt_id.clone() {
            Self::insert_bounded(&mut self.by_prompt_id, &mut self.prompt_id_order, pid, row.clone());
        }
        Self::insert_bounded(
            &mut self.latest_by_parent,
            &mut self.parent_order,
            row.parent_uuid.clone(),
            ActiveBranchSibling {
                prompt_id: row.prompt_id.clone(),
                text: row.text.clone(),
            },
        );
        Self::insert_bounded(
            &mut self.latest_by_text,
            &mut self.text_order,
            row.text,
            row.parent_uuid,
        );
    }

    fn observe_origin_marks(
        &mut self,
        prompt_id: Option<String>,
        text: String,
        marks: UserInputOriginMarks,
    ) {
        if let Some(pid) = prompt_id
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
        {
            Self::insert_bounded(
                &mut self.origin_marks_by_prompt_id,
                &mut self.origin_marks_prompt_order,
                pid,
                marks,
            );
            return;
        }
        Self::insert_bounded(
            &mut self.origin_marks_by_text,
            &mut self.origin_marks_text_order,
            text,
            marks,
        );
    }

    fn resolve_origin_marks(&self, prompt_text: &str, prompt_id: Option<&str>) -> UserInputOriginMarks {
        if let Some(pid) = prompt_id.map(str::trim).filter(|s| !s.is_empty()) {
            return self
                .origin_marks_by_prompt_id
                .get(pid)
                .cloned()
                .unwrap_or_default();
        }
        self.origin_marks_by_text
            .get(prompt_text)
            .cloned()
            .unwrap_or_default()
    }

    fn seed_prior_records(&mut self, values: &[Value]) {
        self.seeded = true;
        for value in values {
            if let Some((pid, text, marks)) = transcript_user_origin_marks(value) {
                self.observe_origin_marks(pid, text, marks);
            }
            if let Some(row) = transcript_root_user_branch_row(value) {
                let pu = row.parent_uuid.clone();
                let pid = row.prompt_id.clone();
                let text = row.text.clone();
                self.observe_root_row(row);
                Self::insert_bounded(
                    &mut self.emitted_by_parent,
                    &mut self.emitted_order,
                    pu.clone(),
                    EmittedUserBranch {
                        client_message_id: None,
                        prompt_id: pid,
                        text,
                        had_response: false,
                    },
                );
                self.last_emitted_parent = Some(pu);
            } else if let Some(parsed) = parse_transcript_value(value) {
                if !parsed.assistant_text.is_empty() || !parsed.tool_updates.is_empty() {
                    self.note_response();
                }
            }
        }
    }

    fn note_response(&mut self) {
        if let Some(pu) = self.last_emitted_parent.as_deref() {
            if let Some(emitted) = self.emitted_by_parent.get_mut(pu) {
                emitted.had_response = true;
            }
        }
    }

    fn resolve_parent_uuid(&self, prompt_text: &str, prompt_id: Option<&str>) -> Option<String> {
        if let Some(pid) = prompt_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(row) = self.by_prompt_id.get(pid) {
                if hook_prompt_matches_transcript_input(prompt_text, &row.text) {
                    return Some(row.parent_uuid.clone());
                }
            }
            // Mid-turn queued prompts reuse the active turn's `prompt_id` while carrying different
            // text; never alias them to the root turn's `parentUuid`.
            if self.by_prompt_id.contains_key(pid) {
                return None;
            }
        }
        self.latest_by_text.get(prompt_text).cloned()
    }

    fn is_superseded_in_transcript(
        &self,
        parent_uuid: &str,
        prompt_text: &str,
        prompt_id: Option<&str>,
    ) -> bool {
        let Some(latest) = self.latest_by_parent.get(parent_uuid) else {
            return false;
        };
        let pid = prompt_id.map(str::trim).filter(|s| !s.is_empty());
        if let (Some(latest_pid), Some(cur_pid)) = (latest.prompt_id.as_deref(), pid) {
            return latest_pid != cur_pid;
        }
        !hook_prompt_matches_transcript_input(prompt_text, &latest.text)
    }

    fn decide_hook_emission(
        &mut self,
        prompt_text: &str,
        prompt_id: Option<&str>,
        occurrence: Option<u64>,
    ) -> HookUserInputDecision {
        let Some(pu) = self.resolve_parent_uuid(prompt_text, prompt_id) else {
            return HookUserInputDecision::Emit {
                parent_uuid: None,
                supersedes: None,
            };
        };
        if self.is_superseded_in_transcript(&pu, prompt_text, prompt_id) {
            return HookUserInputDecision::SkipSuperseded;
        }
        let clean_pid = prompt_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let cid = clean_pid.as_deref().map(|id| match occurrence {
            Some(offset) => format!("claude_user:{id}:{offset}"),
            None => format!("claude_user:{id}"),
        });
        if let Some(prev) = self.emitted_by_parent.get_mut(&pu) {
            let distinct_prompt = match (prev.prompt_id.as_deref(), clean_pid.as_deref()) {
                (Some(a), Some(b)) => a != b,
                _ => true,
            };
            if distinct_prompt && !prev.had_response && prev.text == prompt_text {
                prev.prompt_id = clean_pid;
                self.last_emitted_parent = Some(pu);
                return HookUserInputDecision::SkipIdenticalResubmit;
            }
            if distinct_prompt {
                let supersedes = prev.client_message_id.clone();
                prev.client_message_id = cid;
                prev.prompt_id = clean_pid;
                prev.text = prompt_text.to_owned();
                prev.had_response = false;
                self.last_emitted_parent = Some(pu.clone());
                return HookUserInputDecision::Emit {
                    parent_uuid: Some(pu),
                    supersedes,
                };
            }
        }
        Self::insert_bounded(
            &mut self.emitted_by_parent,
            &mut self.emitted_order,
            pu.clone(),
            EmittedUserBranch {
                client_message_id: cid,
                prompt_id: clean_pid,
                text: prompt_text.to_owned(),
                had_response: false,
            },
        );
        self.last_emitted_parent = Some(pu.clone());
        HookUserInputDecision::Emit {
            parent_uuid: Some(pu),
            supersedes: None,
        }
    }

    fn record_absorbed(&mut self, prompt_text: &str, prompt_id: Option<&str>) {
        let Some(pu) = self.resolve_parent_uuid(prompt_text, prompt_id) else {
            return;
        };
        if self.is_superseded_in_transcript(&pu, prompt_text, prompt_id) {
            return;
        }
        let clean_pid = prompt_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Self::insert_bounded(
            &mut self.emitted_by_parent,
            &mut self.emitted_order,
            pu.clone(),
            EmittedUserBranch {
                client_message_id: None,
                prompt_id: clean_pid,
                text: prompt_text.to_owned(),
                had_response: false,
            },
        );
        self.last_emitted_parent = Some(pu);
    }
}

#[derive(Default)]
struct UserBranchRegistry {
    sessions: HashMap<SessionId, SessionUserBranchState>,
    order: VecDeque<SessionId>,
}

impl UserBranchRegistry {
    fn clear(&mut self, session: &SessionId) {
        self.sessions.remove(session);
        self.order.retain(|candidate| candidate != session);
    }

    fn entry_mut(&mut self, session: &SessionId, transcript_path: &Path) -> &mut SessionUserBranchState {
        if !self.sessions.contains_key(session) {
            self.sessions.insert(
                session.clone(),
                SessionUserBranchState::new(transcript_path.to_path_buf()),
            );
            self.order.push_back(session.clone());
            while self.sessions.len() > MAX_USER_BRANCH_SESSIONS {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.sessions.remove(&oldest);
            }
        }
        let entry = self
            .sessions
            .get_mut(session)
            .expect("session user branch entry inserted above");
        if entry.transcript_path != transcript_path {
            entry.reset(transcript_path.to_path_buf());
        }
        entry
    }
}

fn user_branch_registry() -> &'static Mutex<UserBranchRegistry> {
    static REGISTRY: OnceLock<Mutex<UserBranchRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(UserBranchRegistry::default()))
}

fn clear_user_branch_state(session: &SessionId) {
    user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear(session);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdoptedContinuation {
    Clear,
    Pending { prove_lone_turn_end: bool },
}

#[derive(Default)]
struct AdoptedContinuationRegistry {
    sessions: HashMap<SessionId, AdoptedContinuation>,
}

fn adopted_continuation_registry() -> &'static Mutex<AdoptedContinuationRegistry> {
    static REGISTRY: OnceLock<Mutex<AdoptedContinuationRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(AdoptedContinuationRegistry::default()))
}

fn has_adopted_continuation_entry(session: &SessionId) -> bool {
    adopted_continuation_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .sessions
        .contains_key(session)
}

fn set_adopted_continuation(session: &SessionId, state: AdoptedContinuation) {
    let mut reg = adopted_continuation_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if reg.sessions.len() >= 1_024 && !reg.sessions.contains_key(session) {
        reg.sessions.clear();
    }
    reg.sessions.insert(session.clone(), state);
}

fn clear_adopted_continuation(session: &SessionId) {
    set_adopted_continuation(session, AdoptedContinuation::Clear);
}

fn clear_idle_adopted_continuation(session: &SessionId) {
    let mut reg = adopted_continuation_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if matches!(
        reg.sessions.get(session),
        Some(AdoptedContinuation::Pending {
            prove_lone_turn_end: false
        })
    ) {
        reg.sessions
            .insert(session.clone(), AdoptedContinuation::Clear);
    }
}

fn apply_adopted_continuation(
    session: &SessionId,
    kind: nexus_contracts::AgentUpdateKind,
    data: &mut Value,
) {
    use nexus_contracts::AgentUpdateKind;
    let is_helper = data
        .get("helperId")
        .or_else(|| data.get("helper_id"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    if is_helper {
        return;
    }
    let mut reg = adopted_continuation_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(state) = reg.sessions.get_mut(session) else {
        return;
    };
    let AdoptedContinuation::Pending {
        prove_lone_turn_end,
    } = *state
    else {
        return;
    };
    match kind {
        AgentUpdateKind::UserInput => {
            *state = AdoptedContinuation::Clear;
        }
        AgentUpdateKind::Text
        | AgentUpdateKind::Thinking
        | AgentUpdateKind::ToolCall
        | AgentUpdateKind::Plan
        | AgentUpdateKind::Compaction => {
            if let Some(obj) = data.as_object_mut() {
                obj.insert("incompleteContinuation".to_string(), Value::Bool(true));
            }
        }
        AgentUpdateKind::TurnEnd => {
            if let Some(obj) = data.as_object_mut() {
                obj.insert("incompleteContinuation".to_string(), Value::Bool(true));
                if prove_lone_turn_end {
                    obj.insert("_provenBoundary".to_string(), Value::Bool(true));
                }
            }
            *state = AdoptedContinuation::Clear;
        }
        AgentUpdateKind::Commands | AgentUpdateKind::DeliveryStatus => {}
    }
}

fn adopted_record_timestamp_ms(value: &Value) -> Option<u64> {
    value
        .get("at")
        .and_then(Value::as_u64)
        .or_else(|| {
            parse_transcript_value(value).and_then(|rec| rec.hook_at_ms.or(rec.timestamp_ms))
        })
}

fn detect_adopted_open_turn_before_cursors(
    hook_path: &Path,
    hook_start: u64,
    delta_path: &Path,
    delta_start: u64,
    transcript_path: &Path,
    transcript_start: u64,
) -> bool {
    let mut hook_turn_open = false;
    let mut saw_terminal_hook = false;
    let mut last_terminal_at: Option<u64> = None;

    if hook_start > 0 {
        for value in read_transcript_tail_before(hook_path, hook_start) {
            match hook_event_name(&value).as_deref() {
                Some("UserPromptSubmit" | "PreToolUse" | "PostToolUse" | "PermissionRequest") => {
                    hook_turn_open = true;
                    last_terminal_at = None;
                }
                Some("Stop") => {
                    hook_turn_open = false;
                    saw_terminal_hook = true;
                    last_terminal_at = adopted_record_timestamp_ms(&value);
                }
                Some("SessionStart") if !is_compact_session_start(&value) => {
                    hook_turn_open = false;
                    saw_terminal_hook = true;
                    last_terminal_at = adopted_record_timestamp_ms(&value);
                }
                _ => {}
            }
        }
    }
    if hook_turn_open {
        return true;
    }

    if delta_start > 0 {
        let prior_deltas = read_transcript_tail_before(delta_path, delta_start);
        if let Some(last_delta) = prior_deltas.last() {
            if !saw_terminal_hook {
                return true;
            }
            if let (Some(delta_ms), Some(stop_ms)) =
                (adopted_record_timestamp_ms(last_delta), last_terminal_at)
            {
                if delta_ms >= stop_ms {
                    return true;
                }
            }
        }
    }

    if transcript_start > 0 {
        let prior_transcript = read_transcript_tail_before(transcript_path, transcript_start);
        if let Some(last_main) = prior_transcript
            .iter()
            .rev()
            .filter_map(parse_transcript_value)
            .find(|rec| rec.sidechain.is_none())
        {
            let has_open_turn_content = last_main.user_prompt.is_some()
                || !last_main.assistant_text.is_empty()
                || !last_main.tool_updates.is_empty();
            if has_open_turn_content && last_main.boundary.is_none() {
                if !saw_terminal_hook {
                    return true;
                }
                if let (Some(ts_ms), Some(stop_ms)) = (last_main.timestamp_ms, last_terminal_at) {
                    if ts_ms >= stop_ms {
                        return true;
                    }
                }
            }
        }
    }

    false
}

fn needs_user_branch_seed(session: &SessionId, transcript_path: &Path) -> bool {
    let reg = user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match reg.sessions.get(session) {
        Some(entry) if entry.transcript_path == transcript_path => !entry.seeded,
        _ => true,
    }
}

fn read_transcript_tail_before(path: &Path, end_offset: u64) -> Vec<Value> {
    use std::io::{Read, Seek, SeekFrom};
    if end_offset == 0 {
        return Vec::new();
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return Vec::new();
    };
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return Vec::new();
    };
    let limit = len.min(end_offset);
    if limit == 0 {
        return Vec::new();
    }
    let start = limit.saturating_sub(USER_BRANCH_SEED_TAIL_BYTES);
    if start > 0 && file.seek(SeekFrom::Start(start)).is_err() {
        return Vec::new();
    }
    let mut buf = Vec::new();
    if file.take(limit - start).read_to_end(&mut buf).is_err() {
        return Vec::new();
    }
    let slice = if start > 0 {
        match buf.iter().position(|&b| b == b'\n') {
            Some(nl) => &buf[nl + 1..],
            None => return Vec::new(),
        }
    } else {
        &buf[..]
    };
    let (values, _, _) = parse_json_stream_bounded(slice, start, 1024);
    values.into_iter().map(|(v, _)| v).collect()
}

fn observe_user_branch_transcript(
    session: &SessionId,
    transcript_path: &Path,
    seed_values: Option<&[Value]>,
    current_values: &[Value],
) {
    let mut reg = user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let entry = reg.entry_mut(session, transcript_path);
    if !entry.seeded {
        if let Some(seed) = seed_values {
            entry.seed_prior_records(seed);
        } else {
            entry.seeded = true;
        }
    }
    for value in current_values {
        if let Some((pid, text, marks)) = transcript_user_origin_marks(value) {
            entry.observe_origin_marks(pid, text, marks);
        }
        if let Some(row) = transcript_root_user_branch_row(value) {
            entry.observe_root_row(row);
        }
    }
}

fn resolve_user_origin_marks(
    session: &SessionId,
    transcript_path: &Path,
    prompt_text: &str,
    prompt_id: Option<&str>,
) -> UserInputOriginMarks {
    user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry_mut(session, transcript_path)
        .resolve_origin_marks(prompt_text, prompt_id)
}

fn is_user_branch_superseded_in_transcript(
    session: &SessionId,
    transcript_path: &Path,
    prompt_text: &str,
    prompt_id: Option<&str>,
) -> bool {
    let mut reg = user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let entry = reg.entry_mut(session, transcript_path);
    let Some(pu) = entry.resolve_parent_uuid(prompt_text, prompt_id) else {
        return false;
    };
    entry.is_superseded_in_transcript(&pu, prompt_text, prompt_id)
}

fn decide_user_branch_hook(
    session: &SessionId,
    transcript_path: &Path,
    prompt_text: &str,
    prompt_id: Option<&str>,
    occurrence: Option<u64>,
) -> HookUserInputDecision {
    user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry_mut(session, transcript_path)
        .decide_hook_emission(prompt_text, prompt_id, occurrence)
}

fn record_absorbed_user_branch(
    session: &SessionId,
    transcript_path: &Path,
    prompt_text: &str,
    prompt_id: Option<&str>,
) {
    user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry_mut(session, transcript_path)
        .record_absorbed(prompt_text, prompt_id);
}

fn note_user_branch_response(session: &SessionId) {
    let mut reg = user_branch_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(entry) = reg.sessions.get_mut(session) {
        entry.note_response();
    }
}

fn filter_admitted_tool_updates(
    session: &SessionId,
    transcript_path: &Path,
    updates: &[ClaudeToolUpdate],
) -> Vec<ClaudeToolUpdate> {
    tool_phase_dedupe_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .filter_updates(session, transcript_path, updates)
}

const MAX_DEFERRED_HOOKS_POINTER_BYTES: usize = 8 * 1024;
const DEFERRED_HOOKS_FILE: &str = "deferred_hooks.json";
static DEFERRED_HOOKS_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq)]
struct DeferredHooksRange {
    transcript_path: String,
    transcript_file_id: Option<String>,
    hook_file_id: String,
    start_offset: u64,
    end_offset: u64,
}

impl DeferredHooksRange {
    fn from_json_slice(raw: &[u8]) -> Option<Self> {
        let value: Value = serde_json::from_slice(raw).ok()?;
        let obj = value.as_object()?;
        let transcript_path = obj.get("transcriptPath")?.as_str()?.to_string();
        let transcript_file_id = match obj.get("transcriptFileId") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => return None,
        };
        let hook_file_id = obj.get("hookFileId")?.as_str()?.to_string();
        let start_offset = obj.get("startOffset")?.as_u64()?;
        let end_offset = obj.get("endOffset")?.as_u64()?;
        Some(Self {
            transcript_path,
            transcript_file_id,
            hook_file_id,
            start_offset,
            end_offset,
        })
    }

    fn to_json_bytes(&self) -> Result<Vec<u8>, NexusError> {
        let value = serde_json::json!({
            "transcriptPath": self.transcript_path,
            "transcriptFileId": self.transcript_file_id,
            "hookFileId": self.hook_file_id,
            "startOffset": self.start_offset,
            "endOffset": self.end_offset,
        });
        serde_json::to_vec(&value).map_err(|e| {
            NexusError::Internal(format!("serialize claude deferred hooks range: {e}"))
        })
    }
}

struct DeferredHookRead {
    values: Vec<Value>,
    records: Vec<ClaudeHookRecord>,
    start_offsets: Vec<u64>,
    next_offset: u64,
    complete: bool,
}

fn deferred_hooks_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(DEFERRED_HOOKS_FILE)
}

fn clear_deferred_hooks_file(bridge_dir: &Path) {
    let _ = std::fs::remove_file(deferred_hooks_path(bridge_dir));
}

fn clear_deferred_hooks_file_checked(bridge_dir: &Path) -> Result<(), NexusError> {
    let path = deferred_hooks_path(bridge_dir);
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(NexusError::Internal(format!(
            "remove claude deferred hooks file {}: {e}",
            path.display()
        ))),
    }
}

fn load_deferred_hooks_range(
    bridge_dir: &Path,
    transcript_path: &Path,
    transcript_file_id: Option<&str>,
    hook_file_id: Option<&str>,
) -> Result<Option<DeferredHooksRange>, NexusError> {
    let path = deferred_hooks_path(bridge_dir);
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(NexusError::Internal(format!(
                "stat claude deferred hooks file {}: {e}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() || meta.len() > MAX_DEFERRED_HOOKS_POINTER_BYTES as u64 {
        let _ = std::fs::remove_file(&path);
        return Ok(None);
    }
    let raw = std::fs::read(&path).map_err(|e| {
        NexusError::Internal(format!(
            "read claude deferred hooks file {}: {e}",
            path.display()
        ))
    })?;
    let Some(range) = DeferredHooksRange::from_json_slice(&raw) else {
        let _ = std::fs::remove_file(&path);
        return Ok(None);
    };
    let expected_path = transcript_path.to_string_lossy();
    let valid_transcript = range.transcript_path == expected_path.as_ref()
        && transcript_file_id.is_some()
        && range.transcript_file_id.as_deref() == transcript_file_id;
    let valid_hook_file = hook_file_id.is_some_and(|fid| range.hook_file_id == fid);
    if !valid_transcript || !valid_hook_file || range.start_offset >= range.end_offset {
        let _ = std::fs::remove_file(&path);
        return Ok(None);
    }
    Ok(Some(range))
}

fn read_deferred_hook_range_bounded(
    hook_path: &Path,
    expected_hook_file_id: &str,
    start_offset: u64,
    replay_end: u64,
) -> Result<DeferredHookRead, NexusError> {
    if start_offset >= replay_end {
        return Ok(DeferredHookRead {
            values: Vec::new(),
            records: Vec::new(),
            start_offsets: Vec::new(),
            next_offset: replay_end,
            complete: true,
        });
    }
    let meta = match std::fs::symlink_metadata(hook_path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DeferredHookRead {
                values: Vec::new(),
                records: Vec::new(),
                start_offsets: Vec::new(),
                next_offset: replay_end,
                complete: true,
            });
        }
        Err(e) => {
            return Err(NexusError::Internal(format!(
                "stat claude deferred hook log {}: {e}",
                hook_path.display()
            )));
        }
    };
    if !meta.file_type().is_file()
        || file_identity(&meta) != expected_hook_file_id
        || meta.len() < replay_end
    {
        return Ok(DeferredHookRead {
            values: Vec::new(),
            records: Vec::new(),
            start_offsets: Vec::new(),
            next_offset: replay_end,
            complete: true,
        });
    }

    let remaining = usize::try_from(replay_end - start_offset).unwrap_or(usize::MAX);
    let initial_limit = remaining.min(MAX_HOOK_BYTES_PER_PASS);
    let bytes = read_bounded_slice(hook_path, start_offset, initial_limit)?;
    let (mut parsed, mut consumed, mut stream_done) =
        parse_json_stream_bounded_with_spans(&bytes, start_offset, MAX_HOOK_RECORDS_PER_PASS);
    if parsed.is_empty() && !stream_done && bytes.len() >= MAX_HOOK_BYTES_PER_PASS {
        let wider_limit = remaining.min(MAX_SINGLE_RECORD_BYTES);
        let wider = read_bounded_slice(hook_path, start_offset, wider_limit)?;
        let (v, c, done) = parse_json_stream_bounded_with_spans(&wider, start_offset, 1);
        parsed = v;
        consumed = c;
        stream_done = done;
    }

    if consumed == 0 {
        return Ok(DeferredHookRead {
            values: Vec::new(),
            records: Vec::new(),
            start_offsets: Vec::new(),
            next_offset: replay_end,
            complete: true,
        });
    }
    let next_offset = start_offset.saturating_add(consumed as u64).min(replay_end);
    let complete = stream_done && next_offset >= replay_end;
    let mut values = Vec::with_capacity(parsed.len());
    let mut records = Vec::with_capacity(parsed.len());
    let mut start_offsets = Vec::with_capacity(parsed.len());
    for (value, rec_start, rec_end) in parsed {
        records.push(parse_hook_record(&value, rec_end));
        values.push(value);
        start_offsets.push(rec_start);
    }
    Ok(DeferredHookRead {
        values,
        records,
        start_offsets,
        next_offset,
        complete,
    })
}

fn write_deferred_hooks_file(
    bridge_dir: &Path,
    range: &DeferredHooksRange,
) -> Result<(), NexusError> {
    let bytes = range.to_json_bytes()?;
    if bytes.len() > MAX_DEFERRED_HOOKS_POINTER_BYTES {
        return Err(NexusError::Internal(format!(
            "claude deferred hooks range exceeds {} bytes",
            MAX_DEFERRED_HOOKS_POINTER_BYTES
        )));
    }
    let path = deferred_hooks_path(bridge_dir);
    let parent = path.parent().ok_or_else(|| {
        NexusError::Internal(format!(
            "claude deferred hooks path {} has no parent directory",
            path.display()
        ))
    })?;
    std::fs::create_dir_all(parent).map_err(|e| {
        NexusError::Internal(format!(
            "create claude deferred hooks dir {}: {e}",
            parent.display()
        ))
    })?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = DEFERRED_HOOKS_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = parent.join(format!(
        ".deferred-hooks-{}-{nanos}-{seq}.tmp",
        std::process::id()
    ));
    let write_res = {
        #[cfg(unix)]
        {
            use std::io::Write as _;
            use std::os::unix::fs::OpenOptionsExt as _;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp)
                .and_then(|mut file| {
                    file.write_all(&bytes)?;
                    file.sync_all()
                })
        }
        #[cfg(not(unix))]
        {
            std::fs::write(&tmp, &bytes)
        }
    };
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(NexusError::Internal(format!(
            "write claude deferred hooks file {}: {err}",
            tmp.display()
        )));
    }
    if let Err(err) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(NexusError::Internal(format!(
            "rename claude deferred hooks file {} -> {}: {err}",
            tmp.display(),
            path.display()
        )));
    }
    Ok(())
}

/// Counts returned from one forwarder pass.
///
/// Lifecycle counts such as [`ClaudeForwarderStats::session_start_events`] and
/// [`ClaudeForwarderStats::compaction_events`] are intentionally exposed even when they do not
/// render a user-visible event; the daemon uses them to re-ring delivery after Claude lifecycle
/// hooks that can make a headed session ready again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClaudeForwarderStats {
    pub session_start_events: usize,
    pub user_input_events: usize,
    pub text_events: usize,
    pub tool_call_events: usize,
    pub turn_end_events: usize,
    pub compaction_events: usize,
    /// `child_agent.update` events emitted for subagent records (main-transcript sidechain rows
    /// and tailed `subagents/` files). Never counted as parent activity.
    pub child_events: usize,
    /// Child passes that failed (read or cursor errors). The parent's pass, cursors and stats
    /// are unaffected; the child pass retries next time.
    pub child_errors: usize,
    /// Equal-text pairings between a transcript fallback and a later-completed held
    /// `MessageDisplay` occurrence where both candidate origins were preserved without claiming
    /// a definite duplicate.
    pub unresolved_text_pairings: usize,
    /// True when the pass observed a non-compact `SessionStart` hook with no subsequent prompt
    /// or tool-start hook in the same batch (indicating a fresh or revived process at its idle
    /// composer).
    pub non_compact_session_start_idle: bool,
}

/// Observation-only sink for Claude native tool-call phases.
///
/// Implementations must keep this lane ephemeral. It is called from the native forwarder in the
/// same pass as normal `agent.update` projection, but it must not write store rows, enqueue command
/// intents, ring realtime bells, or inject agent turns.
pub trait ClaudeToolObservationSink: Send + Sync {
    /// Publish one native tool-call observation for `session`.
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation);
    /// Clear any per-session tool-call dedupe state when the runtime binds a new native
    /// transcript or its transcript file is replaced/truncated.
    fn reset_tool_call_dedupe(&self, _session: &SessionId) {}
}

/// Decision recorded by `ClaudeTurnCompletion::observe_hooks` for a `Stop`/`StopFailure`/
/// `Interrupted` boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeStopHookDecision {
    PassThrough,
    EndsTurn { turn_key: String },
    SuppressStale,
}

/// Native hook facts are ingested synchronously before any presentation await. Acceptance
/// receives that same record, never a later text-only reconstruction from a public event.
#[async_trait::async_trait]
pub trait ClaudeHookObservationSink: Send + Sync {
    /// The id of the message Nexus typed and Claude now records as this prompt, if it is one.
    fn typed_message_id(&self, _prompt: &str) -> Option<String> {
        None
    }
    fn observe_hooks(&self, records: &[ClaudeHookRecord], file_len: Option<u64>, complete: bool);
    /// Return the opaque owner turn key minted for a `UserPromptSubmit` hook at `end_offset`.
    fn submit_turn_key(&self, _end_offset: u64) -> Option<String> {
        None
    }
    /// Return the completion owner's verdict for a `Stop`/`StopFailure` hook at `end_offset`.
    fn stop_hook_decision(&self, _end_offset: u64) -> ClaudeStopHookDecision {
        ClaudeStopHookDecision::PassThrough
    }
    /// Return the completion owner's verdict for a transcript `Interrupted` row carrying `prompt_id`.
    fn interrupted_turn_decision(&self, _prompt_id: Option<&str>) -> ClaudeStopHookDecision {
        ClaudeStopHookDecision::PassThrough
    }
    /// Absorb a hook submit matching a previously accepted Lens/DM prompt and return its exact
    /// `clientMessageId` when known so the sink can bind the opaque turn key in either order.
    async fn accept_input_client_message_id(
        &self,
        record: &ClaudeHookRecord,
    ) -> Option<Option<String>> {
        if self.accept_input(record).await {
            Some(None)
        } else {
            None
        }
    }
    /// A captured reporting floor may precede a display cursor that intentionally skips history.
    fn model_byte_floor(&self, _path: &Path) -> Option<u64> {
        None
    }
    /// Typed native response facts and absolute source offsets. This is not display-derived
    /// model evidence; the binding-owned consumer must validate its captured root and source.
    fn observe_models(
        &self,
        _path: &Path,
        _records: &[(crate::native::model_reporting::ClaudeResponseModel, u64)],
        _source: Option<&ClaudeTranscriptRead>,
        _complete: bool,
    ) {
    }
    async fn accept_input(&self, _record: &ClaudeHookRecord) -> bool {
        false
    }
    /// Report the live transcript `.jsonl` path, file identity, and byte length on every pass
    /// (including unchanged passes) so pending inputs can snapshot the pre-paste byte offset.
    fn observe_transcript_source(&self, _path: &Path, _file_id: Option<&str>, _file_len: u64) {}
    /// Root transcript `user` rows read in this pass, in append order: Claude's own record of
    /// what it took as input. A receipt for an input whose `UserPromptSubmit` hook is missing,
    /// including a local slash command, which Claude records only here.
    async fn observe_transcript_inputs(
        &self,
        _inputs: &[crate::native::transcript::TranscriptUserInput],
    ) {
    }
    /// Variant of [`observe_transcript_inputs`](Self::observe_transcript_inputs) carrying native
    /// `uuid` and RFC 3339 sub-second precision metadata for R1 rotation freshness checks.
    async fn observe_transcript_input_rows(&self, rows: &[TranscriptUserInputRow]) {
        let legacy: Vec<_> = rows.iter().map(|row| row.input.clone()).collect();
        self.observe_transcript_inputs(&legacy).await;
    }
    /// Root transcript `queue-operation` records (`enqueue`/`dequeue`/`remove`/`popAll`) in file
    /// order — Claude's authoritative native queue signal (T-1165 Option 2A).
    fn observe_queue_operations(&self, _ops: &[TranscriptQueueOperation]) {}
    /// Launch-local Claude `statusLine` context-window and rate-limit snapshot captured on disk.
    fn observe_statusline(
        &self,
        _snapshot: Option<&crate::native::statusline_capture::StatuslineSnapshot>,
    ) {
    }
    /// Root transcript `local_command` stdout/stderr output (e.g. `"Set effort level to high"`),
    /// paired with the record's transcript byte `end_offset` when read from a transcript file.
    fn observe_local_command_output(
        &self,
        _session_id: &str,
        _output: &str,
        _at_ms: Option<i64>,
        _record_offset: Option<u64>,
    ) {
    }
    /// Compaction lifecycle event settled from Claude's hooks and transcript
    /// (`"started"`, `"ended"`, or `"cleared"` with optional refusal detail).
    fn observe_compaction_event(&self, _phase: &str, _detail: Option<&str>) {}
}

/// Forward newly appended Claude native bridge records into Nexus events once.
pub async fn forward_once(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
) -> Result<ClaudeForwarderStats, NexusError> {
    forward_once_with_tool_observations(store, session, paths, events, None).await
}

/// Forward one Claude native bridge pass while also publishing observation-only tool events.
pub async fn forward_once_with_tool_observations(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn ClaudeToolObservationSink>>,
) -> Result<ClaudeForwarderStats, NexusError> {
    forward_once_with_observations(store, session, paths, events, tool_observations, None).await
}

/// Compatibility-preserving pass with an optional binding-owned hook observer.
pub async fn forward_once_with_observations(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn ClaudeToolObservationSink>>,
    hooks: Option<Arc<dyn ClaudeHookObservationSink>>,
) -> Result<ClaudeForwarderStats, NexusError> {
    forward_pass(
        store,
        session,
        paths,
        events,
        tool_observations,
        hooks,
        None,
    )
    .await
}

/// Result of draining unread native bridge records after headed process teardown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TeardownDrainReport {
    pub passes: usize,
    pub verified_eof: bool,
}

/// Hard upper bound on post-teardown drain passes so a broken/growing file cannot spin forever.
const MAX_TEARDOWN_DRAIN_PASSES: usize = 1024;

/// Drain any unread native hook and transcript records after a headed process has exited
/// and its live forwarder task has been stopped, preserving completed replies written right
/// before teardown while advancing persisted cursors to a verified EOF cutoff so the fresh
/// incarnation never replays killed-turn bytes.
pub async fn drain_after_teardown(
    store: Arc<Store>,
    session: SessionId,
    state_dir: &Path,
    events: Arc<dyn EventSink>,
) -> Result<TeardownDrainReport, NexusError> {
    let repo = crate::storage::ClaudeRuntimeStateRepo::new(&store);
    let Some(row) = repo.find_by_runtime_id(&session).await? else {
        return Ok(TeardownDrainReport {
            passes: 0,
            verified_eof: true,
        });
    };
    let paths = match row.bridge_dir {
        Some(dir) => ClaudeNativeBridgePaths::from_bridge_dir(dir),
        None => ClaudeNativeBridgePaths::new(state_dir, &session),
    };
    for pass in 1..=MAX_TEARDOWN_DRAIN_PASSES {
        let before = repo.find_by_runtime_id(&session).await?.map(|s| {
            (
                s.hook_cursor,
                s.transcript_cursor,
                s.message_delta_cursor,
                s.transcript_path,
            )
        });
        let (_stats, all_files_at_eof) = forward_pass_inner(
            store.clone(),
            session.clone(),
            paths.clone(),
            events.clone(),
            None,
            None,
            None,
            true,
        )
        .await?;
        if all_files_at_eof {
            return Ok(TeardownDrainReport {
                passes: pass,
                verified_eof: true,
            });
        }
        let after = repo.find_by_runtime_id(&session).await?.map(|s| {
            (
                s.hook_cursor,
                s.transcript_cursor,
                s.message_delta_cursor,
                s.transcript_path,
            )
        });
        if after == before {
            return Err(NexusError::Internal(format!(
                "post-teardown native bridge drain stalled before EOF for session {session} after {pass} pass(es)"
            )));
        }
    }
    Err(NexusError::Internal(format!(
        "post-teardown native bridge drain exceeded {MAX_TEARDOWN_DRAIN_PASSES} passes without reaching verified EOF for session {session}"
    )))
}

/// Synchronization points for integration tests of a single real pass.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForwarderPassPoint {
    /// The cutoff has been sampled. The hook log has not been opened.
    HorizonSampled,
    /// The hook log's readable length is fixed. Record parsing has not started.
    HookPrefixCaptured,
    /// The hook read has finished and the resolved transcript is about to be read.
    BeforeTranscriptRead,
}

/// Test seam for a fixed hook horizon and synchronous callbacks at the read boundaries.
/// Callbacks run on the blocking file readers. Production passes leave the probe unset.
#[doc(hidden)]
#[derive(Clone)]
pub struct ForwarderPassProbe {
    pub horizon_ms: u64,
    pub on_point: Arc<dyn Fn(ForwarderPassPoint) + Send + Sync>,
}

/// Drive the same pass as `forward_once` with deterministic read timing for integration tests.
#[doc(hidden)]
pub async fn forward_once_with_pass_probe(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    probe: ForwarderPassProbe,
) -> Result<ClaudeForwarderStats, NexusError> {
    forward_pass(store, session, paths, events, None, None, Some(probe)).await
}

async fn forward_pass(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn ClaudeToolObservationSink>>,
    hooks: Option<Arc<dyn ClaudeHookObservationSink>>,
    probe: Option<ForwarderPassProbe>,
) -> Result<ClaudeForwarderStats, NexusError> {
    let (stats, _) = forward_pass_inner(
        store,
        session,
        paths,
        events,
        tool_observations,
        hooks,
        probe,
        false,
    )
    .await?;
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
async fn forward_pass_inner(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn ClaudeToolObservationSink>>,
    hooks: Option<Arc<dyn ClaudeHookObservationSink>>,
    probe: Option<ForwarderPassProbe>,
    settle_teardown_eof: bool,
) -> Result<(ClaudeForwarderStats, bool), NexusError> {
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let mut state = repo.find_by_runtime_id(&session).await?;
    let mut stats = ClaudeForwarderStats::default();

    // Defensive reattach guard: if the boot-scoped sidecar row is absent on the first pass while
    // bridge logs already exist on disk (e.g. daemon reboot + tmux adoption), seed cursors to EOF
    // so historical prompts and deltas are never replayed as live events.
    if state.is_none() {
        let hook_path = paths.hook_log_path.clone();
        let delta_path = paths.message_delta_log_path.clone();
        let ((hook_eof, hook_fid), (delta_eof, delta_fid)) =
            tokio::task::spawn_blocking(move || {
                Ok::<_, NexusError>((
                    file_end_offset_and_id(&hook_path)?,
                    file_end_offset_and_id(&delta_path)?,
                ))
            })
            .await
            .map_err(|e| NexusError::Internal(format!("join claude seed stat: {e}")))??;
        if hook_eof > 0 || delta_eof > 0 {
            let launch_cwd = paths
                .bridge_dir
                .parent()
                .map(|p| p.join("cwd"))
                .unwrap_or_else(|| paths.bridge_dir.clone());
            repo.upsert_launch_with_initial_cursors(
                ClaudeRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    claude_session_id: None,
                    launch_cwd,
                    transcript_path: Some(default_transcript_path(&paths)),
                    bridge_pid: None,
                    hook_pids_json: None,
                },
                ClaudeRuntimeInitialCursors {
                    hook_cursor: hook_eof.max(0),
                    hook_file_id: hook_fid,
                    transcript_cursor: 0,
                    transcript_file_id: None,
                    message_delta_cursor: delta_eof.max(0),
                    message_delta_file_id: delta_fid,
                },
            )
            .await?;
            state = repo.find_by_runtime_id(&session).await?;
        }
    }

    let state_ref = state.as_ref();
    let producer_ids = ProducerIdentities::new(&store);

    let hook_start = cursor(state_ref, CursorKind::Hook);
    let stored_hook_file_id = state_ref.and_then(|s| s.hook_file_id.clone());
    let hook_path = paths.hook_log_path.clone();
    let hook_probe = probe.clone();
    // T-1318: Read `hooks.jsonl` BEFORE `message_display.jsonl` so a single pass never snapshots a
    // `Stop` hook while missing a `MessageDisplay` delta already written before that `Stop`.
    let (hook_read, horizon_candidate) = match tokio::task::spawn_blocking(move || {
        let horizon_candidate = hook_probe
            .as_ref()
            .map_or_else(now_ms, |probe| probe.horizon_ms);
        if let Some(probe) = &hook_probe {
            (probe.on_point)(ForwarderPassPoint::HorizonSampled);
        }
        read_json_records_bounded(
            &hook_path,
            hook_start,
            stored_hook_file_id.as_deref(),
            BridgeJsonLog::Hooks(hook_probe.as_ref()),
        )
        .map(|read| (read, horizon_candidate))
    })
    .await
    .map_err(|e| NexusError::Internal(format!("join claude hook read: {e}")))?
    {
        Ok(read) => read,
        Err(error) => {
            if let Some(hooks) = &hooks {
                hooks.observe_hooks(&[], None, false);
            }
            return Err(error);
        }
    };
    let hook_cursor = hook_read.cursor;
    let hook_reset = hook_read.reset;
    let hook_file_id = hook_read.file_id;
    let has_hook_backlog = hook_file_id.is_some() && !hook_read.complete;
    let hook_horizon_ms = hook_read.complete.then_some(horizon_candidate);
    let hook_records: Vec<_> = hook_read
        .values
        .iter()
        .map(|(value, _, end_offset)| parse_hook_record(value, *end_offset))
        .collect();
    if let Some(hooks) = &hooks {
        hooks.observe_hooks(&hook_records, hook_read.file_len, hook_read.complete);
    }
    let mut hook_values = Vec::with_capacity(hook_read.values.len());
    let mut hook_starts = Vec::with_capacity(hook_read.values.len());
    for (value, start_offset, _) in hook_read.values {
        hook_values.push(value);
        hook_starts.push(start_offset);
    }

    let delta_start = cursor(state_ref, CursorKind::MessageDelta);
    let stored_delta_file_id = state_ref.and_then(|s| s.message_delta_file_id.clone());
    let delta_path = paths.message_delta_log_path.clone();
    let delta_read = tokio::task::spawn_blocking(move || {
        read_json_records_bounded(
            &delta_path,
            delta_start,
            stored_delta_file_id.as_deref(),
            BridgeJsonLog::MessageDisplay,
        )
    })
    .await
    .map_err(|e| NexusError::Internal(format!("join claude message_delta read: {e}")))??;
    let message_cursor = delta_read.cursor;
    let message_reset = delta_read.reset;
    let message_file_id = delta_read.file_id;
    let has_delta_backlog = message_file_id.is_some() && !delta_read.complete;
    let message_values: Vec<_> = delta_read
        .values
        .into_iter()
        .map(|(value, _, _)| value)
        .collect();

    let ResolvedTail {
        transcript_path,
        start_cursor: transcript_start_cursor,
        stored_file_id: stored_transcript_file_id,
        rebound: transcript_rebound,
        owned_sessions,
    } = resolve_transcript_tail(
        &repo,
        &session,
        state_ref,
        &paths,
        &message_values,
        &hook_values,
    )
    .await?;
    // The bridge belongs to the runtime. Records that name a Claude session this runtime never
    // started are stray and are dropped; they never stall the owner's stream.
    let (hook_values, hook_records, hook_starts) =
        retain_owned_hooks_with_starts(hook_values, hook_records, hook_starts, &owned_sessions);
    let message_values = retain_owned_values(message_values, &owned_sessions);
    let current_root = owned_sessions.last().cloned();
    let stored_session_before = state_ref.and_then(|s| s.claude_session_id.as_deref());
    let switched_existing_session = transcript_rebound && stored_session_before.is_some();
    let has_non_compact_session_start = hook_values.iter().any(|value| {
        hook_event_name(value).as_deref() == Some("SessionStart")
            && !is_compact_session_start(value)
    });
    if !has_adopted_continuation_entry(&session) {
        let hook_start_pos = u64::try_from(hook_start.max(0)).unwrap_or(0);
        let delta_start_pos = u64::try_from(delta_start.max(0)).unwrap_or(0);
        let transcript_start_pos = u64::try_from(transcript_start_cursor.max(0)).unwrap_or(0);
        let adopted_non_zero =
            hook_start_pos > 0 || delta_start_pos > 0 || transcript_start_pos > 0;
        if !adopted_non_zero || has_non_compact_session_start || switched_existing_session {
            set_adopted_continuation(&session, AdoptedContinuation::Clear);
        } else {
            let hpath = paths.hook_log_path.clone();
            let dpath = paths.message_delta_log_path.clone();
            let tpath = transcript_path.clone();
            let prove_lone_turn_end = tokio::task::spawn_blocking(move || {
                detect_adopted_open_turn_before_cursors(
                    &hpath,
                    hook_start_pos,
                    &dpath,
                    delta_start_pos,
                    &tpath,
                    transcript_start_pos,
                )
            })
            .await
            .map_err(|e| NexusError::Internal(format!("join claude adoption probe: {e}")))?;
            set_adopted_continuation(
                &session,
                AdoptedContinuation::Pending {
                    prove_lone_turn_end,
                },
            );
        }
    } else if has_non_compact_session_start || switched_existing_session {
        clear_adopted_continuation(&session);
    }

    // Isolate old-generation hook tool observations from the new generation on a rebind poll:
    // evaluate old-session hooks against the superseded generation's dedupe state before resetting,
    // and defer only current-generation hooks until after both rebind and transcript-file resets.
    let (old_gen_tool_hooks, new_gen_tool_hooks) =
        split_hook_tool_generations(&hook_values, transcript_rebound, current_root.as_deref());
    if transcript_rebound {
        emit_hook_tool_observations(&session, tool_observations.as_deref(), &old_gen_tool_hooks);
        producer_ids.clear_runtime(&session.0).await?;
        clear_message_reorder_state(&session, &paths.message_delta_log_path);
        clear_tool_phase_dedupe(&session);
        clear_user_branch_state(&session);
        clear_transcript_stat_cache(&session);
        clear_deferred_hooks_file(&paths.bridge_dir);
        if let Some(sink) = tool_observations.as_deref() {
            sink.reset_tool_call_dedupe(&session);
        }
    } else if message_reset {
        drain_pending_turn_ends(
            &session,
            &paths.message_delta_log_path,
            events.as_ref(),
            &producer_ids,
            false,
            true,
            &mut stats,
        )
        .await?;
        clear_message_reorder_state(&session, &paths.message_delta_log_path);
    }
    if hook_reset {
        clear_deferred_hooks_file(&paths.bridge_dir);
    }
    count_hook_session_starts(&hook_values, &mut stats);
    let mut compaction_signals = CompactionSignals {
        rebound: transcript_rebound,
        hook_horizon_ms,
        ..CompactionSignals::default()
    };
    // T-395: record compaction hook signals once from fresh hook log records in exact log order,
    // independent of whether a prompt/Stop hook is deferred behind a capped transcript backlog.
    record_hook_compaction_signals(&hook_values, &mut compaction_signals);

    let model_floor = hooks
        .as_ref()
        .and_then(|h| h.model_byte_floor(&transcript_path));
    let has_model_observer = hooks.is_some();
    let tpath_for_read = transcript_path.clone();
    let stored_tid_for_read = stored_transcript_file_id.clone();
    let session_for_read = session.clone();
    let transcript_read = match tokio::task::spawn_blocking(move || {
        if let Some(probe) = &probe {
            (probe.on_point)(ForwarderPassPoint::BeforeTranscriptRead);
        }
        read_transcript_records_bounded(
            &session_for_read,
            &tpath_for_read,
            transcript_start_cursor,
            stored_tid_for_read.as_deref(),
            model_floor,
            has_model_observer,
            MAX_TRANSCRIPT_BYTES_PER_PASS,
            MAX_TRANSCRIPT_RECORDS_PER_PASS,
        )
    })
    .await
    .map_err(|e| NexusError::Internal(format!("join claude transcript read: {e}")))?
    {
        Ok(read) => read,
        Err(error) => {
            if let Some(hooks) = &hooks {
                hooks.observe_models(&transcript_path, &[], None, false);
            }
            return Err(error);
        }
    };
    if let Some(hooks) = &hooks {
        if !transcript_read.unchanged
            && (transcript_read.reset || transcript_read.source.is_some() || model_floor.is_none())
        {
            let models: Vec<_> = if transcript_read.reset {
                Vec::new()
            } else if let Some((source, floor)) = transcript_read.source.as_ref().zip(model_floor) {
                source.response_models_after(floor)
            } else {
                transcript_read
                    .values
                    .iter()
                    .filter_map(|(value, offset)| {
                        parse_transcript_value(value)?
                            .response_model
                            .map(|model| (model, *offset))
                    })
                    .collect()
            };
            hooks.observe_models(
                &transcript_path,
                &models,
                transcript_read.source.as_ref(),
                transcript_read.complete,
            );
        }
        let sl_path = paths.statusline_path.clone();
        match tokio::task::spawn_blocking(move || {
            crate::native::statusline_capture::read_snapshot(&sl_path)
        })
        .await
        {
            Ok(Ok(snapshot)) => hooks.observe_statusline(snapshot.as_ref()),
            Ok(Err(error)) => tracing::debug!(
                target: "nexus::claude_native_forwarder",
                session = %session,
                error = %error,
                "ignoring unreadable Claude statusline snapshot"
            ),
            Err(error) => tracing::debug!(
                target: "nexus::claude_native_forwarder",
                session = %session,
                error = %error,
                "Claude statusline snapshot read task failed"
            ),
        }
    }
    compaction_signals.transcript_complete = transcript_read.display_complete;
    compaction_signals.transcript_had_records = !transcript_read.values.is_empty();
    let transcript_cursor = transcript_read.cursor;
    let transcript_reset = transcript_read.reset;
    let transcript_file_id = transcript_read.file_id;
    let transcript_file_len = transcript_read.file_len;
    if transcript_reset {
        clear_adopted_continuation(&session);
        clear_tool_phase_dedupe(&session);
        clear_user_branch_state(&session);
        clear_transcript_stat_cache(&session);
        clear_deferred_hooks_file(&paths.bridge_dir);
        if let Some(sink) = tool_observations.as_deref() {
            sink.reset_tool_call_dedupe(&session);
        }
    }
    // Publish current-generation hook tool observations after any same-pass transcript replacement
    // reset so old-generation dedupe state is cleared without wiping admissions from this pass.
    emit_hook_tool_observations(&session, tool_observations.as_deref(), &new_gen_tool_hooks);
    // Sidechain rows never enter the parent path: they are the subagent's, even when Claude
    // writes them into the root transcript. They go to the child lane with their native marks.
    let (transcript_values_with_offsets, sidechain_values): (Vec<_>, Vec<_>) =
        transcript_read.values.into_iter().partition(|(value, _)| {
            parse_transcript_value(value).is_none_or(|record| record.sidechain.is_none())
        });
    if let Some(hooks) = &hooks {
        hooks.observe_transcript_source(
            &transcript_path,
            transcript_file_id.as_deref(),
            transcript_file_len,
        );
    }
    let (transcript_values, transcript_end_offsets): (Vec<Value>, Vec<u64>) =
        transcript_values_with_offsets.into_iter().unzip();
    let seed_before_offset = if transcript_reset || transcript_rebound {
        0
    } else {
        u64::try_from(transcript_start_cursor.max(0)).unwrap_or(0)
    };
    let seed_values = if seed_before_offset > 0 && needs_user_branch_seed(&session, &transcript_path)
    {
        let tpath_for_seed = transcript_path.clone();
        tokio::task::spawn_blocking(move || {
            read_transcript_tail_before(&tpath_for_seed, seed_before_offset)
        })
        .await
        .ok()
    } else {
        None
    };
    observe_user_branch_transcript(
        &session,
        &transcript_path,
        seed_values.as_deref(),
        &transcript_values,
    );
    // Replay any deferred hook byte range from `hooks.jsonl` ahead of fresh hooks so an unread
    // older transcript backlog (>256 records / >256 KiB) drains before a new `UserPromptSubmit`
    // hook accepts and captures its watermark. Persisting only an O(1) byte-range pointer into
    // `hooks.jsonl` avoids payload overflow / early acceptance for arbitrarily large or numerous
    // deferred hooks, replays bounded per-pass slices, and survives process restarts cleanly.
    let has_transcript_backlog = transcript_file_id.is_some() && !transcript_read.display_complete;
    let hook_start_u64 = u64::try_from(hook_start.max(0)).unwrap_or(0);
    let hook_cursor_u64 = u64::try_from(hook_cursor.max(0)).unwrap_or(0);
    let prior_range = if transcript_rebound || transcript_reset || hook_reset {
        None
    } else {
        let bridge_dir_for_load = paths.bridge_dir.clone();
        let tpath_for_load = transcript_path.clone();
        let tfid_for_load = transcript_file_id.clone();
        let hfid_for_load = hook_file_id.clone();
        tokio::task::spawn_blocking(move || {
            load_deferred_hooks_range(
                &bridge_dir_for_load,
                &tpath_for_load,
                tfid_for_load.as_deref(),
                hfid_for_load.as_deref(),
            )
        })
        .await
        .map_err(|e| NexusError::Internal(format!("join claude deferred hooks load: {e}")))??
    };
    let had_prior_deferred = prior_range.is_some();
    let (
        prior_values,
        prior_records,
        prior_starts,
        prior_next_offset,
        prior_replay_end,
        prior_complete,
    ) = if let Some(ref range) = prior_range {
        // Clamp replay end to the committed `hook_start` cursor: if a prior pass crashed
        // after saving `deferred_hooks.json` but before committing `hook_cursor`, fresh
        // `hook_read` already owns bytes `>= hook_start`.
        let replay_end = range.end_offset.min(hook_start_u64);
        let hook_path_for_replay = paths.hook_log_path.clone();
        let expected_hfid = range.hook_file_id.clone();
        let start_offset = range.start_offset;
        let read = tokio::task::spawn_blocking(move || {
            read_deferred_hook_range_bounded(
                &hook_path_for_replay,
                &expected_hfid,
                start_offset,
                replay_end,
            )
        })
        .await
        .map_err(|e| NexusError::Internal(format!("join claude deferred hooks replay: {e}")))??;
        let (vals, recs, starts) = retain_owned_hooks_with_starts(
            read.values,
            read.records,
            read.start_offsets,
            &owned_sessions,
        );
        (
            vals,
            recs,
            starts,
            read.next_offset,
            replay_end,
            read.complete,
        )
    } else {
        (Vec::new(), Vec::new(), Vec::new(), 0, 0, true)
    };
    if !prior_records.is_empty() {
        if let Some(hooks) = &hooks {
            hooks.observe_hooks(
                &prior_records,
                hook_read.file_len,
                prior_complete && hook_read.complete,
            );
        }
    }

    // When the deferred range itself spans multiple bounded hook pages (`!prior_complete`), emit
    // only the leading deferred page on this pass and leave any fresh hooks on disk in
    // `[hook_start_u64, hook_cursor_u64)` after the unread deferred tail so log order is preserved.
    let mut combined_values =
        Vec::with_capacity(prior_values.len() + if prior_complete { hook_values.len() } else { 0 });
    let mut combined_records = Vec::with_capacity(
        prior_records.len()
            + if prior_complete {
                hook_records.len()
            } else {
                0
            },
    );
    let mut combined_starts =
        Vec::with_capacity(prior_starts.len() + if prior_complete { hook_starts.len() } else { 0 });
    let mut seen_deferred_offsets: std::collections::HashSet<u64> =
        std::collections::HashSet::with_capacity(prior_records.len());
    for ((value, record), start) in prior_values
        .into_iter()
        .zip(prior_records)
        .zip(prior_starts)
    {
        seen_deferred_offsets.insert(record.end_offset);
        combined_values.push(value);
        combined_records.push(record);
        combined_starts.push(start);
    }
    if prior_complete {
        for ((value, record), start) in hook_values.into_iter().zip(hook_records).zip(hook_starts) {
            if seen_deferred_offsets.contains(&record.end_offset) {
                continue;
            }
            combined_values.push(value);
            combined_records.push(record);
            combined_starts.push(start);
        }
    }
    // Preserve interleaved UserPromptSubmit / Stop order across multi-turn hook batches while
    // still letting the active (last) turn's assistant text precede its trailing Stop boundary.
    let combined_split = combined_values
        .iter()
        .rposition(|value| {
            parse_transcript_value(value).is_some_and(|record| record.user_prompt.is_some())
        })
        .map_or(0, |idx| idx + 1);

    // With one fresh prompt and no unread transcript, publish the prompt before
    // the streamed reply. Keep transcript-watermark ordering for older or
    // multi-turn batches, where an earlier reply may belong before the prompt.
    let emit_prompt_before_display = combined_split > 0
        && !message_values.is_empty()
        && transcript_values.is_empty()
        && !has_transcript_backlog
        && !had_prior_deferred
        && !has_pending_turn_ends(&session, &paths.message_delta_log_path)
        && !combined_values[..combined_split - 1].iter().any(|value| {
            parse_transcript_value(value)
                .is_some_and(|record| record.user_prompt.is_some() || record.boundary.is_some())
        });
    if emit_prompt_before_display {
        emit_hook_prefix(
            &session,
            &transcript_path,
            &paths.message_delta_log_path,
            events.as_ref(),
            &producer_ids,
            &combined_values[..combined_split],
            &combined_records[..combined_split],
            hooks.as_deref(),
            &mut stats,
        )
        .await?;
    } else if combined_split > 0 {
        clear_idle_adopted_continuation(&session);
    }

    let StreamedMessages {
        text: message_text,
        completed_message_ids,
    } = emit_message_deltas(
        &session,
        &paths.message_delta_log_path,
        events.as_ref(),
        &message_values,
        &mut stats,
    )
    .await;
    if message_text.as_deref().is_some_and(|t| !t.is_empty()) {
        note_user_branch_response(&session);
    }
    for id in completed_message_ids {
        producer_ids.admit_streamed(&session.0, &id).await?;
    }
    emit_main_transcript_sidechain(
        &session,
        events.as_ref(),
        &transcript_path,
        current_root.as_deref(),
        &sidechain_values,
        &mut stats,
    )
    .await;
    let emitted_prefix_end = if emit_prompt_before_display {
        combined_split
    } else {
        emit_transcript_records(
            &session,
            events.as_ref(),
            &transcript_path,
            &paths.message_delta_log_path,
            &combined_values[..combined_split],
            &combined_records[..combined_split],
            &transcript_values,
            &transcript_end_offsets,
            message_text.as_deref(),
            &producer_ids,
            tool_observations.as_deref(),
            hooks.as_deref(),
            has_transcript_backlog,
            &mut stats,
            &mut compaction_signals,
        )
        .await?
    };
    let next_deferred_span: Option<(u64, u64)> = if emitted_prefix_end < combined_split {
        let start = combined_starts[emitted_prefix_end];
        let end = if !prior_complete {
            if hook_cursor_u64 > hook_start_u64 {
                hook_cursor_u64
            } else {
                prior_replay_end
            }
        } else {
            combined_records
                .last()
                .map_or(0, |record| record.end_offset)
        };
        (start < end).then_some((start, end))
    } else {
        drain_pending_turn_ends(
            &session,
            &paths.message_delta_log_path,
            events.as_ref(),
            &producer_ids,
            has_delta_backlog,
            false,
            &mut stats,
        )
        .await?;
        emit_hook_lifecycle_records(
            &session,
            &paths.message_delta_log_path,
            events.as_ref(),
            &combined_values[combined_split..],
            &combined_records[combined_split..],
            hooks.as_deref(),
            has_delta_backlog,
            &mut stats,
        )
        .await;
        if settle_teardown_eof
            && prior_complete
            && !has_hook_backlog
            && !has_delta_backlog
            && !has_transcript_backlog
        {
            drain_pending_turn_ends(
                &session,
                &paths.message_delta_log_path,
                events.as_ref(),
                &producer_ids,
                false,
                true,
                &mut stats,
            )
            .await?;
            flush_remaining_reorder_messages(
                &session,
                &paths.message_delta_log_path,
                events.as_ref(),
                &producer_ids,
                &mut stats,
            )
            .await?;
        }
        if !prior_complete {
            let end = if hook_cursor_u64 > hook_start_u64 {
                hook_cursor_u64
            } else {
                prior_replay_end
            };
            (prior_next_offset < end).then_some((prior_next_offset, end))
        } else {
            None
        }
    };
    // Persist or clear `deferred_hooks.json` BEFORE compaction settlement and cursor commit so any
    // write/rename failure propagates and leaves `hook_cursor` at a retryable offset.
    let has_deferred_hooks = next_deferred_span.is_some();
    if let Some((start_offset, end_offset)) = next_deferred_span {
        let Some(current_hook_file_id) = hook_file_id.clone() else {
            return Err(NexusError::Internal(
                "claude hook log identity unavailable while persisting deferred hooks".to_string(),
            ));
        };
        let next_range = DeferredHooksRange {
            transcript_path: transcript_path.to_string_lossy().into_owned(),
            transcript_file_id: transcript_file_id.clone(),
            hook_file_id: current_hook_file_id,
            start_offset,
            end_offset,
        };
        if prior_range.as_ref() != Some(&next_range) || hook_cursor != hook_start {
            let bridge_dir_for_save = paths.bridge_dir.clone();
            tokio::task::spawn_blocking(move || {
                write_deferred_hooks_file(&bridge_dir_for_save, &next_range)
            })
            .await
            .map_err(|e| NexusError::Internal(format!("join claude deferred hooks save: {e}")))??;
        }
    } else if had_prior_deferred {
        let bridge_dir_for_clear = paths.bridge_dir.clone();
        tokio::task::spawn_blocking(move || {
            clear_deferred_hooks_file_checked(&bridge_dir_for_clear)
        })
        .await
        .map_err(|e| NexusError::Internal(format!("join claude deferred hooks clear: {e}")))??;
    }
    for event in settle_compaction(&paths.bridge_dir, &session.0, compaction_signals) {
        if let Some(observer) = hooks.as_deref() {
            if let Some(phase) = event.data.get("phase").and_then(Value::as_str) {
                let detail = event.data.get("detail").and_then(Value::as_str);
                observer.observe_compaction_event(phase, detail);
            }
        }
        emit_claude_event(&session, events.as_ref(), event).await;
        stats.compaction_events += 1;
    }

    let cursors_changed = hook_reset
        || transcript_reset
        || message_reset
        || hook_cursor != hook_start
        || transcript_cursor != transcript_start_cursor
        || message_cursor != delta_start
        || (hook_file_id.is_some()
            && state_ref.and_then(|s| s.hook_file_id.as_deref()) != hook_file_id.as_deref())
        || (transcript_file_id.is_some()
            && stored_transcript_file_id.as_deref() != transcript_file_id.as_deref())
        || (message_file_id.is_some()
            && state_ref.and_then(|s| s.message_delta_file_id.as_deref())
                != message_file_id.as_deref());
    if cursors_changed {
        repo.set_cursors_with_tracking(
            &session,
            Some(hook_cursor),
            hook_reset,
            hook_file_id.as_deref(),
            Some(transcript_cursor),
            transcript_reset,
            transcript_file_id.as_deref(),
            Some(message_cursor),
            message_reset,
            message_file_id.as_deref(),
        )
        .await?;
    }

    // The child pass runs after the parent's cursors are committed and never fails the parent's
    // pass: its errors are counted and logged, and it retries on the next pass.
    if let Err(error) = forward_child_streams(
        &store,
        &session,
        events.as_ref(),
        &owned_sessions,
        &transcript_path,
        &mut stats,
    )
    .await
    {
        stats.child_errors += 1;
        tracing::warn!(
            target: "nexus::claude_child_streams",
            session = %session,
            error = %error,
            "Claude child stream pass failed; parent pass unaffected"
        );
    }

    let has_pending_reorder =
        has_pending_reorder_or_turn_ends(&session, &paths.message_delta_log_path);
    let all_files_at_eof = !has_hook_backlog
        && !has_delta_backlog
        && !has_transcript_backlog
        && !has_deferred_hooks
        && !has_pending_reorder;
    Ok((stats, all_files_at_eof))
}

/// Result of forwarding one pass of `MessageDisplay` deltas: the concatenated streamed text (if
/// any was emitted) and the distinct Claude message ids those deltas carried.
struct StreamedMessages {
    text: Option<String>,
    completed_message_ids: Vec<String>,
}

fn count_hook_session_starts(values: &[Value], stats: &mut ClaudeForwarderStats) {
    let mut idle_after_session_start = false;
    for value in values {
        match hook_event_name(value).as_deref() {
            Some("SessionStart") => {
                stats.session_start_events += 1;
                if !is_compact_session_start(value) {
                    idle_after_session_start = true;
                }
            }
            Some("UserPromptSubmit" | "PreToolUse" | "PermissionRequest") => {
                idle_after_session_start = false;
            }
            _ => {}
        }
    }
    if idle_after_session_start {
        stats.non_compact_session_start_idle = true;
    }
}

fn hook_event_name(value: &Value) -> Option<String> {
    let payload = value.get("payload").unwrap_or(value);
    string_from(payload, &["hook_event_name", "hookEventName", "event"])
        .or_else(|| string_from(value, &["event", "hook_event_name", "hookEventName"]))
}

fn string_from(value: &Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(Value::as_str))
        .map(str::to_string)
}

/// What one forward pass follows: the transcript to tail, where to start in it, whether the
/// runtime moved to a new Claude session, and which Claude session ids this runtime owns.
struct ResolvedTail {
    transcript_path: PathBuf,
    start_cursor: i64,
    stored_file_id: Option<String>,
    rebound: bool,
    owned_sessions: Vec<String>,
}

/// Ownership of the bridge belongs to the runtime. Claude's own session id is a
/// field on each record, not the owner: a `SessionStart` naming a new id (a resume, fork or
/// `/clear`) moves the runtime forward to that session; records naming any id the runtime never
/// started are stray. Only a batch that names several ids while nothing is known yet cannot be
/// ordered, and that one case stays fail-closed.
async fn resolve_transcript_tail(
    repo: &ClaudeRuntimeStateRepo<'_>,
    session: &SessionId,
    state: Option<&ClaudeRuntimeState>,
    paths: &ClaudeNativeBridgePaths,
    message_values: &[Value],
    hook_values: &[Value],
) -> Result<ResolvedTail, NexusError> {
    let default_path = default_transcript_path(paths);
    let stored_path = state
        .and_then(|state| state.transcript_path.clone())
        .unwrap_or_else(|| default_path.clone());
    let stored_session = state.and_then(|state| state.claude_session_id.clone());

    let live_session_start = last_session_start(hook_values);
    let mut current_session = match live_session_start.as_ref() {
        Some(started) => Some(started.session_id.clone()),
        None => match stored_session.clone() {
            Some(stored) => Some(stored),
            None => {
                let discovered = distinct_claude_session_ids(message_values, hook_values);
                if discovered.len() > 1 {
                    return Err(NexusError::Ambiguous(format!(
                        "mixed native Claude session ids in one bridge batch: {}",
                        discovered.join(", ")
                    )));
                }
                discovered.into_iter().next()
            }
        },
    };

    // A batch that names only sessions the runtime does not know, without a `SessionStart`,
    // means the start was consumed before its id was persisted. The full hook log is the
    // runtime's own record: its latest `SessionStart` decides.
    let stored_file_id = state.and_then(|s| s.transcript_file_id.clone());
    let stored_path_check = stored_path.clone();
    let stored_transcript_missing =
        tokio::task::spawn_blocking(move || !stored_path_check.exists())
            .await
            .unwrap_or(false);
    let batch_ids = distinct_claude_session_ids(message_values, hook_values);
    let batch_disowns_current = !batch_ids.is_empty()
        && current_session
            .as_deref()
            .is_some_and(|current| !batch_ids.iter().any(|id| id == current));
    let mut discovered_path = current_session
        .as_deref()
        .and_then(|current| latest_transcript_path_for(message_values, hook_values, current))
        .map(PathBuf::from);
    if (stored_transcript_missing && stored_path != default_path)
        || (stored_transcript_missing && current_session.is_none())
        || batch_disowns_current
    {
        let hook_log_for_scan = paths.hook_log_path.clone();
        let all_hook_values =
            tokio::task::spawn_blocking(move || read_json_values_tail_scan(&hook_log_for_scan))
                .await
                .map_err(|e| NexusError::Internal(format!("join claude hook scan: {e}")))??;
        if let Some(latest_started) = last_session_start_id(&all_hook_values) {
            if current_session.as_deref() != Some(latest_started.as_str()) {
                current_session = Some(latest_started);
                discovered_path = None;
            }
        }
        if discovered_path.is_none() {
            discovered_path = current_session
                .as_deref()
                .and_then(|current| latest_transcript_path_for(&[], &all_hook_values, current))
                .map(PathBuf::from);
        }
    }

    let rebound = current_session
        .as_deref()
        .zip(stored_session.as_deref())
        .is_some_and(|(current, stored)| current != stored);
    let mut owned_sessions = Vec::new();
    if let Some(stored) = stored_session.clone() {
        owned_sessions.push(stored);
    }
    if let Some(current) = current_session.clone() {
        if !owned_sessions.contains(&current) {
            owned_sessions.push(current);
        }
    }

    if let Some(claude_session_id) = current_session.as_deref() {
        repo.set_claude_session(session, claude_session_id, discovered_path.clone())
            .await?;
    }

    let Some(discovered_path) = discovered_path else {
        return Ok(ResolvedTail {
            transcript_path: stored_path,
            start_cursor: cursor(state, CursorKind::Transcript),
            stored_file_id,
            rebound,
            owned_sessions,
        });
    };

    if discovered_path == stored_path {
        return Ok(ResolvedTail {
            transcript_path: discovered_path,
            start_cursor: cursor(state, CursorKind::Transcript),
            stored_file_id,
            rebound,
            owned_sessions,
        });
    }

    // First discovery of a brand-new transcript file on a live fresh `SessionStart` (`startup`
    // with no prior bound Claude session, or `/clear`) starts at byte 0 so Turn 1's assistant
    // reply is never dropped if Claude wrote it to disk before the first forwarder poll.
    // Resumes, forks, compactions, and tail-scan repairs seed to EOF so pre-existing history is
    // never replayed.
    let discovered_for_stat = discovered_path.clone();
    let (end_offset, discovered_file_id) =
        tokio::task::spawn_blocking(move || file_end_offset_and_id(&discovered_for_stat))
            .await
            .map_err(|e| NexusError::Internal(format!("join claude transcript stat: {e}")))??;
    let seed_eof = match live_session_start
        .as_ref()
        .filter(|start| current_session.as_deref() == Some(start.session_id.as_str()))
    {
        Some(start) => match start.source.as_deref() {
            Some("resume") | Some("fork") | Some("compact") => true,
            Some("clear") => false,
            Some("startup") | None => stored_session.is_some(),
            Some(_) => true,
        },
        None => true,
    };
    let start_cursor = if seed_eof { end_offset } else { 0 };
    repo.set_transcript_path_and_cursor(session, discovered_path.clone(), start_cursor)
        .await?;
    if let Some(fid) = discovered_file_id.as_deref() {
        repo.set_cursors_with_tracking(
            session,
            None,
            false,
            None,
            Some(start_cursor),
            true,
            Some(fid),
            None,
            false,
            None,
        )
        .await?;
    }
    Ok(ResolvedTail {
        transcript_path: discovered_path,
        start_cursor,
        stored_file_id: discovered_file_id,
        rebound: true,
        owned_sessions,
    })
}

#[derive(Debug, Clone)]
struct SessionStartInfo {
    session_id: String,
    source: Option<String>,
}

/// The latest `SessionStart` hook in `hook_values` (session id + optional normalized `source`),
/// if any.
fn last_session_start(hook_values: &[Value]) -> Option<SessionStartInfo> {
    hook_values.iter().rev().find_map(|value| {
        if hook_event_name(value).as_deref() != Some("SessionStart") {
            return None;
        }
        let session_id = parse_transcript_value(value)
            .and_then(|record| record.session_id)
            .filter(|id| !id.is_empty())?;
        let source = value
            .get("payload")
            .and_then(|payload| payload.get("source"))
            .or_else(|| value.get("source"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        Some(SessionStartInfo { session_id, source })
    })
}

/// The Claude session id named by the latest `SessionStart` hook in `hook_values`, if any.
fn last_session_start_id(hook_values: &[Value]) -> Option<String> {
    last_session_start(hook_values).map(|info| info.session_id)
}

fn record_session_id(value: &Value) -> Option<String> {
    parse_message_display_value(value)
        .and_then(|delta| delta.session_id)
        .or_else(|| parse_transcript_value(value).and_then(|record| record.session_id))
        .filter(|session| !session.is_empty())
}

/// The latest transcript path named by a record of `session_id`, searching message deltas
/// first and hook records second, newest first.
fn latest_transcript_path_for(
    message_values: &[Value],
    hook_values: &[Value],
    session_id: &str,
) -> Option<String> {
    let path_of = |value: &Value| {
        (record_session_id(value).as_deref() == Some(session_id))
            .then(|| {
                parse_message_display_value(value)
                    .and_then(|delta| delta.transcript_path)
                    .or_else(|| {
                        parse_transcript_value(value).and_then(|record| record.transcript_path)
                    })
            })
            .flatten()
            .filter(|path| !path.is_empty())
    };
    message_values
        .iter()
        .rev()
        .find_map(path_of)
        .or_else(|| hook_values.iter().rev().find_map(path_of))
}

fn distinct_claude_session_ids(message_values: &[Value], hook_values: &[Value]) -> Vec<String> {
    let mut out = Vec::new();
    for value in message_values.iter().chain(hook_values) {
        let Some(session_id) = record_session_id(value) else {
            continue;
        };
        if !out.contains(&session_id) {
            out.push(session_id);
        }
    }
    out
}

/// Keep hook records (with their parsed provenance and start byte offsets, index-aligned) that
/// carry no Claude session id or one this runtime owns.
fn retain_owned_hooks_with_starts(
    values: Vec<Value>,
    records: Vec<ClaudeHookRecord>,
    starts: Vec<u64>,
    owned: &[String],
) -> (Vec<Value>, Vec<ClaudeHookRecord>, Vec<u64>) {
    let mut out_values = Vec::with_capacity(values.len());
    let mut out_records = Vec::with_capacity(records.len());
    let mut out_starts = Vec::with_capacity(starts.len());
    for ((value, record), start) in values.into_iter().zip(records).zip(starts) {
        if is_owned_record(&value, owned) {
            out_values.push(value);
            out_records.push(record);
            out_starts.push(start);
        }
    }
    (out_values, out_records, out_starts)
}

fn retain_owned_values(values: Vec<Value>, owned: &[String]) -> Vec<Value> {
    values
        .into_iter()
        .filter(|value| is_owned_record(value, owned))
        .collect()
}

fn is_owned_record(value: &Value, owned: &[String]) -> bool {
    match record_session_id(value) {
        Some(session_id) => owned.iter().any(|id| *id == session_id),
        None => true,
    }
}

/// Partition owned hook records into superseded-generation hooks (evaluated before resetting
/// tool-call dedupe on a rebind poll) and current-generation hooks (evaluated after reset).
///
/// Once the runtime is bound to a native Claude session (`current_root.is_some()`), hooks missing
/// a native `session_id` cannot be attributed by log position or poll boundary (a delayed
/// old-session hook can land on the rebind poll or a subsequent poll after `SessionStart(B)`), so
/// they are excluded from hook tool observations rather than allowed to claim the bound session's
/// dedupe keys; identified transcript rows remain authoritative.
fn split_hook_tool_generations(
    hook_values: &[Value],
    rebound: bool,
    current_root: Option<&str>,
) -> (Vec<Value>, Vec<Value>) {
    if !rebound {
        let new_gen = match current_root {
            Some(root) => hook_values
                .iter()
                .filter(|value| record_session_id(value).as_deref() == Some(root))
                .cloned()
                .collect(),
            None => hook_values.to_vec(),
        };
        return (Vec::new(), new_gen);
    }
    let mut old_gen = Vec::new();
    let mut new_gen = Vec::new();
    for value in hook_values {
        match record_session_id(value) {
            Some(session_id) if current_root.is_some_and(|root| session_id != root) => {
                old_gen.push(value.clone());
            }
            Some(_) => {
                new_gen.push(value.clone());
            }
            None => {}
        }
    }
    (old_gen, new_gen)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionBufferKey {
    session_id: String,
    log_path: PathBuf,
}

const MAX_FALLBACK_TEXTS_PER_SESSION: usize = 64;
const MAX_PENDING_TURN_ENDS_PER_SESSION: usize = 64;

struct PendingTurnEnd {
    boundary: TurnBoundary,
    waiting_for_ids: HashSet<String>,
    wait_for_delta_complete: bool,
    wait_polls: usize,
    wait_started: Instant,
}

struct PendingMessage {
    first_seen_seq: u64,
    last_touched_seq: u64,
    next_expected_index: u64,
    chunks: BTreeMap<u64, String>,
    created_at_ms: Option<u64>,
    final_seen: bool,
    emitted_any: bool,
    /// Text of this copy was passed on under its own id.
    gave_text_out: bool,
    given: String,
    wait_polls: usize,
    wait_started: Option<Instant>,
    /// The transcript already gave this answer out: what of it this copy has repeated so far.
    repeats: Option<(EarlyText, usize)>,
}

struct TranscriptFallbackOccurrence {
    seq: u64,
    text: String,
    transcript_message_id: Option<String>,
}

/// An answer that went out from the transcript before its hook copy had begun.
struct EarlyText {
    item_id: String,
    text: String,
    at: Instant,
}

/// How long a hook copy may trail the transcript copy of its answer.
const EARLY_TEXT_WINDOW: Duration = Duration::from_secs(60);

struct UnresolvedFallbackPairing {
    seq: u64,
    text: String,
    hook_message_id: String,
    transcript_message_id: Option<String>,
}

#[derive(Default)]
struct SessionMessageBuffer {
    last_touched_seq: u64,
    next_msg_seq: u64,
    messages: HashMap<String, PendingMessage>,
    completed_order: VecDeque<String>,
    completed_set: HashSet<String>,
    /// Unsuppressed non-empty assistant transcript texts rendered while at least one
    /// `MessageDisplay` message was held waiting for a missing lower chunk.
    fallback_texts: VecDeque<TranscriptFallbackOccurrence>,
    /// Turn boundaries (`Stop` / `StopFailure`) held while one or more `MessageDisplay` items
    /// from the same turn are still open (`!final_seen` or buffered out-of-order chunks) or while
    /// `message_display.jsonl` still has unread deltas (T-1318).
    pending_turn_ends: VecDeque<PendingTurnEnd>,
    early_texts: VecDeque<EarlyText>,
    /// Answers given out whole from their hook copy, so that the transcript copy is only named
    /// an alias of the same words.
    given_texts: VecDeque<(String, String)>,
}

impl SessionMessageBuffer {
    fn has_early_text(&self, now: Instant) -> bool {
        self.early_texts
            .iter()
            .any(|early| now.saturating_duration_since(early.at) < EARLY_TEXT_WINDOW)
    }

    fn take_early_text(&mut self, first_piece: &str, now: Instant) -> Option<EarlyText> {
        self.early_texts
            .retain(|early| now.saturating_duration_since(early.at) < EARLY_TEXT_WINDOW);
        let at = self
            .early_texts
            .iter()
            .position(|early| early.text.starts_with(first_piece))?;
        self.early_texts.remove(at)
    }

    fn mark_completed(&mut self, message_id: String) {
        if self.completed_set.insert(message_id.clone()) {
            self.completed_order.push_back(message_id);
            while self.completed_order.len() > MAX_COMPLETED_MESSAGES_PER_SESSION {
                if let Some(evicted) = self.completed_order.pop_front() {
                    self.completed_set.remove(&evicted);
                }
            }
        }
    }

    fn record_fallback_text(&mut self, transcript_message_id: Option<&str>, text: &str) {
        if text.is_empty() {
            return;
        }
        if self.messages.is_empty() {
            // The hook copy has not begun. It must find out later that this answer is out.
            if let Some(item_id) = transcript_message_id.filter(|id| !id.trim().is_empty()) {
                self.early_texts.push_back(EarlyText {
                    item_id: item_id.to_owned(),
                    text: text.to_owned(),
                    at: Instant::now(),
                });
                while self.early_texts.len() > MAX_FALLBACK_TEXTS_PER_SESSION {
                    self.early_texts.pop_front();
                }
            }
            return;
        }
        self.next_msg_seq = self.next_msg_seq.saturating_add(1);
        let seq = self.next_msg_seq;
        self.fallback_texts.push_back(TranscriptFallbackOccurrence {
            seq,
            text: text.to_string(),
            transcript_message_id: transcript_message_id.map(str::to_owned),
        });
        while self.fallback_texts.len() > MAX_FALLBACK_TEXTS_PER_SESSION {
            self.fallback_texts.pop_front();
        }
    }

    fn consume_matching_fallback(
        &mut self,
        first_seen_seq: u64,
        assembled_text: &str,
    ) -> Option<TranscriptFallbackOccurrence> {
        if assembled_text.is_empty() {
            return None;
        }
        let pos = self
            .fallback_texts
            .iter()
            .position(|entry| entry.seq > first_seen_seq && entry.text == assembled_text)?;
        self.fallback_texts.remove(pos)
    }
}

#[derive(Default)]
struct MessageReorderRegistry {
    next_session_seq: u64,
    sessions: HashMap<SessionBufferKey, SessionMessageBuffer>,
}

fn message_reorder_registry() -> &'static Mutex<MessageReorderRegistry> {
    static REGISTRY: OnceLock<Mutex<MessageReorderRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(MessageReorderRegistry::default()))
}

fn clear_message_reorder_state(session: &SessionId, log_path: &Path) {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: log_path.to_path_buf(),
    };
    let mut registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry.sessions.remove(&key);
}

/// Record an unsuppressed non-empty assistant transcript group rendered while one or more
/// `MessageDisplay` messages are held waiting for missing lower chunks. We never retire a held
/// message eagerly by suffix, age, or `final` flag; instead, if a held message later assembles
/// its complete text and byte-matches a recorded fallback occurrence, we keep a single visible
/// text without polluting `ProducerIdentities` and emit an explicit unresolved-pairing record
/// preserving both candidate origins.
fn record_transcript_fallback_text(
    session: &SessionId,
    log_path: &Path,
    transcript_message_id: Option<&str>,
    text: &str,
) {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: log_path.to_path_buf(),
    };
    let mut registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry
        .sessions
        .entry(key)
        .or_default()
        .record_fallback_text(transcript_message_id, text);
}

/// Whether the hook copy `item_id` gave out exactly `text`.
fn gave_text_as(session: &SessionId, log_path: &Path, item_id: &str, text: &str) -> bool {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: log_path.to_path_buf(),
    };
    message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .sessions
        .get(&key)
        .is_some_and(|buf| {
            buf.given_texts
                .iter()
                .any(|(id, given)| id == item_id && given == text)
        })
}

struct EmittedMessageUnit {
    seq: u64,
    item_id: Option<String>,
    text: String,
    created_at_ms: Option<u64>,
    completed_id: Option<String>,
}

fn collect_ordered_message_deltas(
    key: &SessionBufferKey,
    values: &[Value],
    now: Instant,
) -> (
    Vec<(Option<String>, String, Option<u64>)>,
    Vec<String>,
    Vec<UnresolvedFallbackPairing>,
    Vec<(String, String)>,
) {
    let mut registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry.next_session_seq = registry.next_session_seq.saturating_add(1);
    let session_seq = registry.next_session_seq;

    let mut emissions: Vec<EmittedMessageUnit> = Vec::new();
    let mut unresolved_pairings: Vec<UnresolvedFallbackPairing> = Vec::new();
    // `(id given out first, id of this later copy)`
    let mut aliases: Vec<(String, String)> = Vec::new();

    {
        let session_buf = registry.sessions.entry(key.clone()).or_default();
        session_buf.last_touched_seq = session_seq;

        // Advance the bounded wait counter for any message that was already waiting on a gap
        // from an earlier poll, and for any deferred turn_end waiting on open items (T-1318).
        for msg in session_buf.messages.values_mut() {
            if !msg.chunks.is_empty() {
                msg.wait_polls = msg.wait_polls.saturating_add(1);
            }
        }
        for pending in &mut session_buf.pending_turn_ends {
            pending.wait_polls = pending.wait_polls.saturating_add(1);
        }

        for delta in values.iter().filter_map(parse_message_display_value) {
            match (delta.message_id, delta.index) {
                (Some(message_id), Some(index)) => {
                    if session_buf.completed_set.contains(&message_id) {
                        continue;
                    }
                    session_buf.next_msg_seq = session_buf.next_msg_seq.saturating_add(1);
                    let seq = session_buf.next_msg_seq;
                    let msg =
                        session_buf
                            .messages
                            .entry(message_id)
                            .or_insert_with(|| PendingMessage {
                                first_seen_seq: seq,
                                last_touched_seq: seq,
                                next_expected_index: 0,
                                chunks: BTreeMap::new(),
                                created_at_ms: delta.at_ms,
                                final_seen: false,
                                emitted_any: false,
                                gave_text_out: false,
                                given: String::new(),
                                wait_polls: 0,
                                wait_started: None,
                                repeats: None,
                            });
                    msg.last_touched_seq = seq;
                    if msg.created_at_ms.is_none() {
                        msg.created_at_ms = delta.at_ms;
                    }
                    if index >= msg.next_expected_index {
                        msg.chunks.entry(index).or_insert(delta.delta);
                        if msg.wait_started.is_none() {
                            msg.wait_started = Some(now);
                            msg.wait_polls = 0;
                        }
                    }
                    if delta.final_chunk {
                        msg.final_seen = true;
                    }
                }
                (message_id, _) => {
                    session_buf.next_msg_seq = session_buf.next_msg_seq.saturating_add(1);
                    let seq = session_buf.next_msg_seq;
                    let item_id = message_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|id| !id.trim().is_empty())
                        .map(str::to_owned);
                    emissions.push(EmittedMessageUnit {
                        seq,
                        item_id,
                        text: delta.delta,
                        created_at_ms: delta.at_ms,
                        completed_id: delta.final_chunk.then_some(message_id).flatten(),
                    });
                }
            }
        }

        let mut ordered_ids: Vec<(u64, String)> = session_buf
            .messages
            .iter()
            .map(|(id, msg)| (msg.first_seen_seq, id.clone()))
            .collect();
        ordered_ids.sort_by_key(|(seq, _)| *seq);

        let mut finished_ids = Vec::new();
        for (first_seen_seq, message_id) in ordered_ids {
            let (mut piece_text, finished, complete_from_start, created_at_ms) = {
                let Some(msg) = session_buf.messages.get_mut(&message_id) else {
                    continue;
                };
                let mut piece_text = String::new();
                let mut drained_contiguous = false;
                if let Some(&max_index) = msg.chunks.keys().next_back() {
                    let expected_len = max_index
                        .checked_sub(msg.next_expected_index)
                        .and_then(|diff| diff.checked_add(1));
                    let is_contiguous = expected_len == Some(msg.chunks.len() as u64);
                    let wait_elapsed = msg.wait_polls >= MAX_MESSAGE_REORDER_WAIT_POLLS
                        || msg.wait_started.is_some_and(|started| {
                            now.saturating_duration_since(started) >= MAX_MESSAGE_REORDER_WAIT
                        });
                    let chunk_cap_reached = msg.chunks.len() >= MAX_PENDING_CHUNKS_PER_MESSAGE;

                    if is_contiguous || wait_elapsed || chunk_cap_reached {
                        drained_contiguous = is_contiguous;
                        let drained = std::mem::take(&mut msg.chunks);
                        for (_, piece) in drained {
                            piece_text.push_str(&piece);
                        }
                        msg.next_expected_index = max_index.saturating_add(1);
                        msg.wait_polls = 0;
                        msg.wait_started = None;
                    }
                }
                let finished = msg.chunks.is_empty() && msg.final_seen;
                let complete_from_start = finished && drained_contiguous && !msg.emitted_any;
                if !piece_text.is_empty() {
                    msg.emitted_any = true;
                }
                (piece_text, finished, complete_from_start, msg.created_at_ms)
            };
            if finished {
                finished_ids.push(message_id.clone());
            }
            let first_piece = !piece_text.is_empty()
                && session_buf.messages.get(&message_id).is_some_and(|msg| {
                    msg.repeats.is_none() && !msg.gave_text_out
                });
            if first_piece {
                if let Some(early) = session_buf.take_early_text(&piece_text, now) {
                    if let Some(msg) = session_buf.messages.get_mut(&message_id) {
                        msg.repeats = Some((early, 0));
                    }
                }
            }
            let mut restored_early: Option<EarlyText> = None;
            let mut suppress_piece = false;
            if let Some(msg) = session_buf.messages.get_mut(&message_id) {
                let repeat_action = msg.repeats.as_mut().map(|(early, repeated)| {
                    if early.text[*repeated..].starts_with(&piece_text) {
                        *repeated += piece_text.len();
                        if finished {
                            if *repeated == early.text.len() {
                                // Only emit the alias once the full hook copy matches the
                                // transcript copy; partial prefix matches must never leak an
                                // alias across polls.
                                (true, true, None)
                            } else {
                                // Shorter answer that only began alike: restore it whole under
                                // its own id and return the transcript entry for its real copy.
                                (false, false, Some(early.text[..*repeated].to_owned()))
                            }
                        } else {
                            (false, true, None)
                        }
                    } else {
                        // Another answer that only began alike: give it out whole under its own
                        // id and return the transcript entry for its real copy.
                        let mut full = early.text[..*repeated].to_owned();
                        full.push_str(&piece_text);
                        (false, false, Some(full))
                    }
                });
                if let Some((emit_alias, suppress, restored_text)) = repeat_action {
                    suppress_piece = suppress;
                    if emit_alias {
                        if let Some((early, _)) = msg.repeats.take() {
                            aliases.push((early.item_id, message_id.clone()));
                        }
                    } else if let Some(full) = restored_text {
                        piece_text = full;
                        restored_early = msg.repeats.take().map(|(e, _)| e);
                    }
                }
                if !suppress_piece {
                    msg.gave_text_out |= !piece_text.is_empty();
                    msg.given.push_str(&piece_text);
                }
            }
            if let Some(early) = restored_early {
                session_buf.early_texts.push_front(early);
                while session_buf.early_texts.len() > MAX_FALLBACK_TEXTS_PER_SESSION {
                    session_buf.early_texts.pop_back();
                }
            }
            if suppress_piece {
                continue;
            }
            if complete_from_start {
                if let Some(fallback) =
                    session_buf.consume_matching_fallback(first_seen_seq, &piece_text)
                {
                    // Identical bytes could be either a transcript echo or a distinct equal-text
                    // reply. Keep one visible text and omit from ProducerIdentities (so unrelated
                    // transcript-only replies are not swallowed), while exposing the unresolved
                    // pairing with both preserved candidate origins.
                    unresolved_pairings.push(UnresolvedFallbackPairing {
                        seq: first_seen_seq,
                        text: piece_text,
                        hook_message_id: message_id,
                        transcript_message_id: fallback.transcript_message_id,
                    });
                    continue;
                }
            }
            if !piece_text.is_empty() || finished {
                let item_id = Some(message_id.clone()).filter(|id| !id.trim().is_empty());
                emissions.push(EmittedMessageUnit {
                    seq: first_seen_seq,
                    item_id,
                    text: piece_text,
                    created_at_ms,
                    completed_id: finished.then_some(message_id),
                });
            }
        }

        for message_id in finished_ids {
            if let Some(msg) = session_buf.messages.remove(&message_id) {
                if msg.gave_text_out {
                    session_buf.given_texts.push_back((message_id.clone(), msg.given));
                    while session_buf.given_texts.len() > MAX_FALLBACK_TEXTS_PER_SESSION {
                        session_buf.given_texts.pop_front();
                    }
                }
            }
            session_buf.mark_completed(message_id);
        }

        // Bound tracked active messages per session.
        while session_buf.messages.len() > MAX_TRACKED_MESSAGES_PER_SESSION {
            let Some(oldest_id) = session_buf
                .messages
                .iter()
                .min_by_key(|(_, msg)| msg.last_touched_seq)
                .map(|(id, _)| id.clone())
            else {
                break;
            };
            if let Some(evicted) = session_buf.messages.remove(&oldest_id) {
                let mut evicted_text = String::new();
                for (_, piece) in evicted.chunks {
                    evicted_text.push_str(&piece);
                }
                let item_id = Some(oldest_id.clone()).filter(|id| !id.trim().is_empty());
                let completed_id = evicted.final_seen.then(|| {
                    session_buf.mark_completed(oldest_id.clone());
                    oldest_id
                });
                if !evicted_text.is_empty() || completed_id.is_some() {
                    emissions.push(EmittedMessageUnit {
                        seq: evicted.first_seen_seq,
                        item_id,
                        text: evicted_text,
                        created_at_ms: evicted.created_at_ms,
                        completed_id,
                    });
                }
            }
        }

        if session_buf.messages.is_empty() {
            session_buf.fallback_texts.clear();
        }
    }

    emissions.sort_by_key(|unit| unit.seq);
    let mut grouped_chunks: Vec<(Option<String>, String, Option<u64>)> = Vec::new();
    let mut completed_message_ids: Vec<String> = Vec::new();
    for unit in emissions {
        if !unit.text.is_empty() {
            match grouped_chunks.last_mut() {
                Some((last_id, last_text, last_ts)) if *last_id == unit.item_id => {
                    last_text.push_str(&unit.text);
                    if last_ts.is_none() {
                        *last_ts = unit.created_at_ms;
                    }
                }
                _ => grouped_chunks.push((unit.item_id, unit.text, unit.created_at_ms)),
            }
        }
        if let Some(id) = unit.completed_id {
            if !completed_message_ids.contains(&id) {
                completed_message_ids.push(id);
            }
        }
    }

    // Clean up empty session entries and bound total tracked sessions.
    let is_empty = registry.sessions.get(key).is_some_and(|buf| {
        buf.messages.is_empty()
            && buf.completed_set.is_empty()
            && buf.pending_turn_ends.is_empty()
            && !buf.has_early_text(now)
    });
    if is_empty {
        registry.sessions.remove(key);
    }
    while registry.sessions.len() > MAX_TRACKED_MESSAGE_SESSIONS {
        let Some(oldest_key) = registry
            .sessions
            .iter()
            .filter(|(k, buf)| *k != key && buf.pending_turn_ends.is_empty())
            .min_by_key(|(_, buf)| buf.last_touched_seq)
            .or_else(|| {
                registry
                    .sessions
                    .iter()
                    .filter(|(k, _)| *k != key)
                    .min_by_key(|(_, buf)| buf.last_touched_seq)
            })
            .map(|(k, _)| k.clone())
        else {
            break;
        };
        registry.sessions.remove(&oldest_key);
    }

    unresolved_pairings.sort_by_key(|pairing| pairing.seq);
    (
        grouped_chunks,
        completed_message_ids,
        unresolved_pairings,
        aliases,
    )
}

fn has_pending_turn_ends(session: &SessionId, message_delta_log_path: &Path) -> bool {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry
        .sessions
        .get(&key)
        .is_some_and(|buf| !buf.pending_turn_ends.is_empty())
}

fn has_pending_reorder_or_turn_ends(session: &SessionId, message_delta_log_path: &Path) -> bool {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    registry
        .sessions
        .get(&key)
        .is_some_and(|buf| !buf.messages.is_empty() || !buf.pending_turn_ends.is_empty())
}

async fn flush_remaining_reorder_messages(
    session: &SessionId,
    message_delta_log_path: &Path,
    events: &dyn EventSink,
    producer_ids: &ProducerIdentities<'_>,
    stats: &mut ClaudeForwarderStats,
) -> Result<(), NexusError> {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let (flushed_chunks, completed_ids) = {
        let mut registry = message_reorder_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(mut session_buf) = registry.sessions.remove(&key) else {
            return Ok(());
        };
        let mut items: Vec<(u64, String, PendingMessage)> = session_buf
            .messages
            .drain()
            .map(|(id, msg)| (msg.first_seen_seq, id, msg))
            .collect();
        items.sort_by_key(|(seq, _, _)| *seq);
        let mut flushed = Vec::new();
        let mut completed = Vec::new();
        for (_, id, msg) in items {
            let mut text = String::new();
            for (_, piece) in msg.chunks {
                text.push_str(&piece);
            }
            if !text.is_empty() {
                let item_id = Some(id.clone()).filter(|s| !s.trim().is_empty());
                flushed.push((item_id, text, msg.created_at_ms));
            }
            if msg.final_seen {
                completed.push(id);
            }
        }
        (flushed, completed)
    };
    for (item_id, chunk_text, created_at_ms) in flushed_chunks {
        note_user_branch_response(session);
        emit_claude_event(
            session,
            events,
            text_event_with_item_id(chunk_text, item_id.as_deref()).with_created_at(created_at_ms),
        )
        .await;
        stats.text_events += 1;
    }
    for id in completed_ids {
        producer_ids.admit_streamed(&session.0, &id).await?;
    }
    Ok(())
}

struct ReadyTurnEnd {
    flushed_chunks: Vec<(Option<String>, String, Option<u64>)>,
    completed_ids: Vec<String>,
    boundary: TurnBoundary,
}

fn take_ready_pending_turn_ends(
    key: &SessionBufferKey,
    has_delta_backlog: bool,
    force_flush: bool,
    now: Instant,
) -> Vec<ReadyTurnEnd> {
    let mut registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(session_buf) = registry.sessions.get_mut(key) else {
        return Vec::new();
    };
    let mut ready = Vec::new();
    while let Some(front) = session_buf.pending_turn_ends.front() {
        let items_finished = front
            .waiting_for_ids
            .iter()
            .all(|id| !session_buf.messages.contains_key(id));
        let backlog_clear = !front.wait_for_delta_complete || !has_delta_backlog;
        let wait_elapsed = front.wait_polls >= MAX_MESSAGE_REORDER_WAIT_POLLS
            || now.saturating_duration_since(front.wait_started) >= MAX_MESSAGE_REORDER_WAIT;
        if !(force_flush || (items_finished && backlog_clear) || wait_elapsed) {
            break;
        }
        let pending = session_buf
            .pending_turn_ends
            .pop_front()
            .expect("front existed");
        let mut expired_items: Vec<(u64, String, PendingMessage)> = Vec::new();
        for id in &pending.waiting_for_ids {
            if let Some(msg) = session_buf.messages.remove(id) {
                expired_items.push((msg.first_seen_seq, id.clone(), msg));
            }
        }
        expired_items.sort_by_key(|(seq, _, _)| *seq);
        let mut flushed_chunks = Vec::new();
        let mut completed_ids = Vec::new();
        for (_, id, msg) in expired_items {
            let mut text = String::new();
            for (_, piece) in msg.chunks {
                text.push_str(&piece);
            }
            if !text.is_empty() {
                let item_id = Some(id.clone()).filter(|s| !s.trim().is_empty());
                flushed_chunks.push((item_id, text, msg.created_at_ms));
            }
            if msg.final_seen {
                session_buf.mark_completed(id.clone());
                completed_ids.push(id);
            }
        }
        ready.push(ReadyTurnEnd {
            flushed_chunks,
            completed_ids,
            boundary: pending.boundary,
        });
    }
    if session_buf.messages.is_empty() {
        session_buf.fallback_texts.clear();
    }
    let is_empty = session_buf.messages.is_empty()
        && !session_buf.has_early_text(now)
        && session_buf.completed_set.is_empty()
        && session_buf.pending_turn_ends.is_empty();
    if is_empty {
        registry.sessions.remove(key);
    }
    ready
}

async fn drain_pending_turn_ends(
    session: &SessionId,
    message_delta_log_path: &Path,
    events: &dyn EventSink,
    producer_ids: &ProducerIdentities<'_>,
    has_delta_backlog: bool,
    force_flush: bool,
    stats: &mut ClaudeForwarderStats,
) -> Result<(), NexusError> {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let ready = take_ready_pending_turn_ends(&key, has_delta_backlog, force_flush, Instant::now());
    for item in ready {
        for (item_id, chunk_text, created_at_ms) in item.flushed_chunks {
            note_user_branch_response(session);
            emit_claude_event(
                session,
                events,
                text_event_with_item_id(chunk_text, item_id.as_deref())
                    .with_created_at(created_at_ms),
            )
            .await;
            stats.text_events += 1;
        }
        for id in item.completed_ids {
            producer_ids.admit_streamed(&session.0, &id).await?;
        }
        note_user_branch_response(session);
        emit_claude_event(session, events, turn_boundary_event(&item.boundary)).await;
        stats.turn_end_events += 1;
    }
    Ok(())
}

/// Defer a turn boundary until every open `MessageDisplay` item (and any unread delta backlog)
/// from the current turn has emitted its final delta (T-1318). Returns any boundary that can be
/// emitted immediately (either because nothing is in flight or because the bounded queue evicted
/// an older entry).
fn defer_or_ready_turn_boundary(
    session: &SessionId,
    message_delta_log_path: &Path,
    boundary: &TurnBoundary,
    has_delta_backlog: bool,
    only_if_actively_streaming: bool,
    now: Instant,
) -> Vec<TurnBoundary> {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let mut registry = message_reorder_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let waiting_for_ids: HashSet<String> = registry
        .sessions
        .get(&key)
        .map(|buf| {
            buf.messages
                .iter()
                .filter(|(_, msg)| {
                    if only_if_actively_streaming {
                        msg.emitted_any && !msg.final_seen
                    } else {
                        true
                    }
                })
                .map(|(id, _)| id.clone())
                .collect()
        })
        .unwrap_or_default();
    let has_queued_prior = registry
        .sessions
        .get(&key)
        .is_some_and(|buf| !buf.pending_turn_ends.is_empty());
    let wait_for_delta_complete = !only_if_actively_streaming && has_delta_backlog;
    if waiting_for_ids.is_empty() && !wait_for_delta_complete && !has_queued_prior {
        return vec![boundary.clone()];
    }
    registry.next_session_seq = registry.next_session_seq.saturating_add(1);
    let session_seq = registry.next_session_seq;
    let session_buf = registry.sessions.entry(key).or_default();
    session_buf.last_touched_seq = session_seq;
    session_buf.pending_turn_ends.push_back(PendingTurnEnd {
        boundary: boundary.clone(),
        waiting_for_ids,
        wait_for_delta_complete,
        wait_polls: 0,
        wait_started: now,
    });
    let mut overflow = Vec::new();
    while session_buf.pending_turn_ends.len() > MAX_PENDING_TURN_ENDS_PER_SESSION {
        if let Some(evicted) = session_buf.pending_turn_ends.pop_front() {
            overflow.push(evicted.boundary);
        }
    }
    overflow
}

async fn emit_message_deltas(
    session: &SessionId,
    message_delta_log_path: &Path,
    events: &dyn EventSink,
    values: &[Value],
    stats: &mut ClaudeForwarderStats,
) -> StreamedMessages {
    let key = SessionBufferKey {
        session_id: session.0.clone(),
        log_path: message_delta_log_path.to_path_buf(),
    };
    let (groups, completed_message_ids, unresolved_pairings, aliases) =
        collect_ordered_message_deltas(&key, values, Instant::now());
    for (first_id, own_id) in aliases {
        emit_claude_event(session, events, text_alias_event(&first_id, &[&own_id])).await;
    }
    for pairing in unresolved_pairings {
        emit_claude_event(
            session,
            events,
            unresolved_text_pairing_event(
                &pairing.text,
                &pairing.hook_message_id,
                pairing.transcript_message_id.as_deref(),
            ),
        )
        .await;
        stats.unresolved_text_pairings += 1;
    }
    let mut combined_text = String::new();
    for (item_id, chunk_text, created_at_ms) in groups {
        if chunk_text.is_empty() {
            continue;
        }
        combined_text.push_str(&chunk_text);
        emit_claude_event(
            session,
            events,
            text_event_with_item_id(chunk_text, item_id.as_deref()).with_created_at(created_at_ms),
        )
        .await;
        stats.text_events += 1;
    }
    StreamedMessages {
        text: (!combined_text.is_empty()).then_some(combined_text),
        completed_message_ids,
    }
}

fn hook_prompt_matches_explicit_ids(hook_prompt: &str, transcript_text: &str) -> bool {
    let hook_ids = nexus_common::input_receipt::record_ids(hook_prompt);
    if hook_ids.is_empty() {
        return false;
    }
    let tx_ids = nexus_common::input_receipt::record_ids(transcript_text);
    tx_ids.iter().any(|id| hook_ids.contains(id))
}

fn hook_prompt_matches_transcript_input(hook_prompt: &str, transcript_text: &str) -> bool {
    if hook_prompt.trim() == transcript_text.trim() {
        return true;
    }
    if hook_prompt_matches_explicit_ids(hook_prompt, transcript_text) {
        return true;
    }
    crate::native::receipt::classify_submitted_prompt(transcript_text, hook_prompt)
        != crate::native::receipt::PromptReceipt::NoMatch
        || crate::native::receipt::classify_submitted_prompt(hook_prompt, transcript_text)
            != crate::native::receipt::PromptReceipt::NoMatch
}

#[allow(clippy::too_many_arguments)]
async fn emit_transcript_records(
    session: &SessionId,
    events: &dyn EventSink,
    transcript_path: &Path,
    message_delta_log_path: &Path,
    hook_prefix_values: &[Value],
    hook_prefix_records: &[ClaudeHookRecord],
    values: &[Value],
    end_offsets: &[u64],
    streamed_text: Option<&str>,
    producer_ids: &ProducerIdentities<'_>,
    tool_observations: Option<&dyn ClaudeToolObservationSink>,
    hooks: Option<&dyn ClaudeHookObservationSink>,
    defer_trailing_hooks: bool,
    stats: &mut ClaudeForwarderStats,
    compaction: &mut CompactionSignals,
) -> Result<usize, NexusError> {
    // Partition `hook_prefix_values` into chunks ending at each `UserPromptSubmit`.
    let mut hook_chunks: Vec<(usize, usize, String, Option<u64>)> = Vec::new();
    let mut chunk_start = 0usize;
    for (idx, value) in hook_prefix_values.iter().enumerate() {
        if let Some(prompt) = parse_transcript_value(value).and_then(|r| r.user_prompt) {
            let hook_at = value.get("at").and_then(Value::as_u64);
            hook_chunks.push((chunk_start, idx + 1, prompt.text, hook_at));
            chunk_start = idx + 1;
        }
    }

    let row_ts: Vec<Option<u64>> = values
        .iter()
        .map(crate::native::transcript::transcript_timestamp_ms)
        .collect();
    let transcript_inputs: Vec<(usize, TranscriptUserInputRow)> = values
        .iter()
        .enumerate()
        .filter_map(|(idx, v)| {
            transcript_user_input_row(v).map(|mut row| {
                row.input.end_offset = end_offsets.get(idx).copied().unwrap_or(0);
                (idx, row)
            })
        })
        .collect();

    // Assign each `UserPromptSubmit` hook chunk an insertion index `pos` in `0..=values.len()`
    // (emit the chunk immediately before `values[pos]`, or after all rows when `pos == values.len()`).
    //
    // Working right-to-left:
    // 1. When `hook_at` is present, no transcript row stamped strictly before `hook_at` (nor any
    //    earlier row preceding it in file order) may ever be emitted after the hook chunk. Only a
    //    matching `user` row at/after that timestamp floor may claim the hook chunk; unmatched
    //    hooks are placed after any rows at/before `hook_at` or lacking a timestamp, while keeping
    //    rows strictly after `hook_at` after hook acceptance.
    // 2. When `hook_at` is absent (`None`, `null`, or malformed), bare text equality never proves
    //    chronology over an unread earlier turn. Only an explicit unique Nexus delivery ID may
    //    align the hook to a `user` row; otherwise place the hook at `upper` (after the currently
    //    unread transcript slice, deferring behind any capped transcript backlog).
    let mut hooks_before_row: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut upper = values.len();
    for (h_idx, (_, _, hook_prompt, hook_at)) in hook_chunks.iter().enumerate().rev() {
        let insert_pos = if let Some(hook_ms) = *hook_at {
            let ts_floor = (0..upper)
                .rev()
                .find(|&i| row_ts[i].is_some_and(|ts| ts < hook_ms))
                .map_or(0, |i| i + 1);
            let matched_row = transcript_inputs
                .iter()
                .rev()
                .find(|(idx, row)| {
                    *idx >= ts_floor
                        && *idx < upper
                        && hook_prompt_matches_transcript_input(hook_prompt, &row.input.text)
                })
                .map(|(idx, _)| *idx);
            if let Some(idx) = matched_row {
                idx
            } else {
                let mut pos = ts_floor;
                while pos < upper && row_ts[pos].is_none_or(|ts| ts <= hook_ms) {
                    pos += 1;
                }
                pos
            }
        } else {
            transcript_inputs
                .iter()
                .rev()
                .find(|(idx, row)| {
                    *idx < upper && hook_prompt_matches_explicit_ids(hook_prompt, &row.input.text)
                })
                .map(|(idx, _)| *idx)
                .unwrap_or(upper)
        };
        hooks_before_row.entry(insert_pos).or_default().push(h_idx);
        upper = insert_pos;
    }
    for list in hooks_before_row.values_mut() {
        list.reverse();
    }

    // Interleave hook-prefix prompts and transcript user-input acceptance with transcript
    // emission in exact file order so any earlier assistant fallback TurnEnd publishes before a
    // subsequent prompt captures its acceptance watermark, while later TurnEnds remain strictly
    // after acceptance.
    let mut inputs_by_row: HashMap<usize, TranscriptUserInputRow> =
        transcript_inputs.into_iter().collect();
    let mut boundaries: Vec<usize> = hooks_before_row
        .keys()
        .copied()
        .filter(|&idx| idx < values.len())
        .chain(inputs_by_row.keys().copied())
        .collect();
    boundaries.sort_unstable();
    boundaries.dedup();

    let mut emitted_hook_end = 0usize;
    let mut slice_start = 0usize;
    for idx in boundaries {
        if slice_start < idx {
            emit_transcript_record_slice(
                session,
                events,
                transcript_path,
                message_delta_log_path,
                &values[slice_start..idx],
                &end_offsets[slice_start..idx],
                streamed_text,
                producer_ids,
                tool_observations,
                hooks,
                stats,
                compaction,
            )
            .await?;
            slice_start = idx;
        }
        if let Some(chunk_indices) = hooks_before_row.get(&idx) {
            if let Some(&last_h_idx) = chunk_indices.last() {
                let end = hook_chunks[last_h_idx].1;
                if end > emitted_hook_end {
                    emit_hook_prefix(
                        session,
                        transcript_path,
                        message_delta_log_path,
                        events,
                        producer_ids,
                        &hook_prefix_values[emitted_hook_end..end],
                        &hook_prefix_records[emitted_hook_end..end],
                        hooks,
                        stats,
                    )
                    .await?;
                    emitted_hook_end = end;
                }
            }
        }
        if let Some(row) = inputs_by_row.remove(&idx) {
            if let Some(hooks) = hooks {
                hooks
                    .observe_transcript_input_rows(std::slice::from_ref(&row))
                    .await;
            }
            emit_transcript_record_slice(
                session,
                events,
                transcript_path,
                message_delta_log_path,
                &values[idx..=idx],
                &end_offsets[idx..=idx],
                streamed_text,
                producer_ids,
                tool_observations,
                hooks,
                stats,
                compaction,
            )
            .await?;
            slice_start = idx + 1;
        }
    }
    if slice_start < values.len() {
        emit_transcript_record_slice(
            session,
            events,
            transcript_path,
            message_delta_log_path,
            &values[slice_start..],
            &end_offsets[slice_start..],
            streamed_text,
            producer_ids,
            tool_observations,
            hooks,
            stats,
            compaction,
        )
        .await?;
    }
    if emitted_hook_end < hook_prefix_values.len() && !defer_trailing_hooks {
        emit_hook_prefix(
            session,
            transcript_path,
            message_delta_log_path,
            events,
            producer_ids,
            &hook_prefix_values[emitted_hook_end..],
            &hook_prefix_records[emitted_hook_end..],
            hooks,
            stats,
        )
        .await?;
        emitted_hook_end = hook_prefix_values.len();
    }
    Ok(emitted_hook_end)
}

#[allow(clippy::too_many_arguments)]
async fn emit_transcript_record_slice(
    session: &SessionId,
    events: &dyn EventSink,
    transcript_path: &Path,
    message_delta_log_path: &Path,
    values: &[Value],
    end_offsets: &[u64],
    streamed_text: Option<&str>,
    producer_ids: &ProducerIdentities<'_>,
    tool_observations: Option<&dyn ClaudeToolObservationSink>,
    hooks: Option<&dyn ClaudeHookObservationSink>,
    stats: &mut ClaudeForwarderStats,
    compaction: &mut CompactionSignals,
) -> Result<(), NexusError> {
    if let Some(hooks) = hooks {
        let queue_ops: Vec<TranscriptQueueOperation> = values
            .iter()
            .zip(end_offsets.iter().copied())
            .filter_map(|(value, end_offset)| {
                transcript_queue_operation(value).map(|mut op| {
                    op.end_offset = end_offset;
                    op
                })
            })
            .collect();
        if !queue_ops.is_empty() {
            hooks.observe_queue_operations(&queue_ops);
        }
    }
    let records = values
        .iter()
        .zip(end_offsets.iter().copied())
        .filter_map(|(value, end_offset)| {
            parse_transcript_value(value).map(|record| (record, end_offset))
        })
        .collect::<Vec<_>>();
    let mut index = 0;
    while index < records.len() {
        let message_id = records[index].0.assistant_message_id.as_deref();
        let mut end = index + 1;
        if let Some(message_id) = message_id {
            while end < records.len()
                && records[end].0.assistant_message_id.as_deref() == Some(message_id)
            {
                end += 1;
            }
        }
        let group = &records[index..end];
        let text = group
            .iter()
            .map(|(record, _)| concat_assistant_text(&record.assistant_text))
            .collect::<String>();
        // Claude 2.1 gives MessageDisplay and transcript records unrelated ids. The native
        // streams are append-only and this forwarder is serialized per runtime, so one completed
        // displayed occurrence pairs with the next non-empty assistant transcript group.
        let suppressed = if text.is_empty() {
            false
        } else if let Some(first_id) = producer_ids.consume_oldest(&session.0).await? {
            // The displayed copy went out first; its id stays, the transcript's becomes an alias.
            let first_id = first_id.producer_id;
            if let Some(own_id) = message_id.filter(|id| {
                *id != first_id && gave_text_as(session, message_delta_log_path, &first_id, &text)
            }) {
                emit_claude_event(session, events, text_alias_event(&first_id, &[own_id])).await;
            }
            true
        } else {
            false
                || Some(text.as_str()) == streamed_text
        };
        let group_timestamp_ms = group.iter().find_map(|(record, _)| record.timestamp_ms);
        if !text.is_empty() && !suppressed {
            note_user_branch_response(session);
            emit_claude_event(
                session,
                events,
                text_event_with_item_id(text.as_str(), message_id)
                    .with_created_at(group_timestamp_ms),
            )
            .await;
            stats.text_events += 1;
            record_transcript_fallback_text(session, message_delta_log_path, message_id, &text);
        }
        for (record, end_offset) in group {
            let admitted_updates =
                filter_admitted_tool_updates(session, transcript_path, &record.tool_updates);
            if !admitted_updates.is_empty() {
                note_user_branch_response(session);
            }
            publish_tool_observations(session, tool_observations, &admitted_updates);
            emit_tool_updates(session, events, &admitted_updates, record.timestamp_ms, stats).await;
            if let Some(marker) = record.compaction.as_ref() {
                match marker.phase {
                    CompactionPhase::Boundary => compaction
                        .transcript
                        .push(TranscriptCompactionSignal::End(marker.clone())),
                    CompactionPhase::CommandOutput => {
                        if let (Some(hooks), Some(root), Some(summary)) = (
                            hooks,
                            record.session_id.as_deref(),
                            marker.summary.as_deref(),
                        ) {
                            hooks.observe_local_command_output(
                                root,
                                summary,
                                marker.at_ms.and_then(|ms| i64::try_from(ms).ok()),
                                Some(*end_offset),
                            );
                        }
                        compaction
                            .transcript
                            .push(TranscriptCompactionSignal::Output {
                                detail: marker.summary.clone(),
                                at_ms: marker.at_ms,
                            });
                    }
                    CompactionPhase::Summary => {
                        if let Some(summary) =
                            marker.summary.clone().filter(|s| !s.trim().is_empty())
                        {
                            compaction
                                .transcript
                                .push(TranscriptCompactionSignal::Summary {
                                    summary,
                                    at_ms: marker.at_ms,
                                });
                        }
                    }
                    CompactionPhase::Pre | CompactionPhase::Post | CompactionPhase::Transcript => {}
                }
            }
        }
        // A thinking-only assistant row is not a turn boundary. Claude writes the visible text
        // record with the same model message id later; Stop remains authoritative for streamed
        // completions, while unmatched transcript-only text retains one fallback boundary.
        if !suppressed && (!text.is_empty() || message_id.is_none()) {
            if let Some(boundary) = group.iter().find_map(|(record, _)| record.boundary.as_ref()) {
                if let Some(resolved) = resolve_boundary_with_hooks(boundary, None, hooks) {
                    for ready in defer_or_ready_turn_boundary(
                        session,
                        message_delta_log_path,
                        &resolved,
                        false,
                        true,
                        Instant::now(),
                    ) {
                        emit_claude_event(session, events, turn_boundary_event(&ready)).await;
                        stats.turn_end_events += 1;
                    }
                }
            }
        }
        index = end;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn emit_hook_prefix(
    session: &SessionId,
    transcript_path: &Path,
    message_delta_log_path: &Path,
    events: &dyn EventSink,
    producer_ids: &ProducerIdentities<'_>,
    values: &[Value],
    records: &[ClaudeHookRecord],
    hooks: Option<&dyn ClaudeHookObservationSink>,
    stats: &mut ClaudeForwarderStats,
) -> Result<(), NexusError> {
    for (value, provenance) in values.iter().zip(records) {
        let Some(record) = parse_transcript_value(value) else {
            continue;
        };
        if let Some(prompt) = &record.user_prompt {
            // T-1318: Flush any deferred turn_end from the previous turn before emitting the next
            // turn's prompt so turn boundaries stay strictly ordered across turns.
            drain_pending_turn_ends(
                session,
                message_delta_log_path,
                events,
                producer_ids,
                false,
                true,
                stats,
            )
            .await?;
            clear_adopted_continuation(session);
            if is_user_branch_superseded_in_transcript(
                session,
                transcript_path,
                &prompt.text,
                prompt.prompt_id.as_deref(),
            ) {
                emit_record_lifecycle(
                    session,
                    events,
                    &record,
                    Some(provenance.end_offset),
                    hooks,
                    stats,
                )
                .await;
                continue;
            }
            if let Some(hooks) = hooks {
                if let Some(matched_cmsg_id) = hooks.accept_input_client_message_id(provenance).await
                {
                    if let (Some(cmsg_id), Some(turn_key)) = (
                        matched_cmsg_id.as_deref(),
                        hooks.submit_turn_key(provenance.end_offset),
                    ) {
                        events
                            .bind_producer_turn_id_for_client_message(session, cmsg_id, &turn_key)
                            .await;
                    }
                    record_absorbed_user_branch(
                        session,
                        transcript_path,
                        &prompt.text,
                        prompt.prompt_id.as_deref(),
                    );
                    stats.user_input_events += 1;
                    emit_record_lifecycle(
                        session,
                        events,
                        &record,
                        Some(provenance.end_offset),
                        Some(hooks),
                        stats,
                    )
                    .await;
                    continue;
                }
            }
            match decide_user_branch_hook(
                session,
                transcript_path,
                &prompt.text,
                prompt.prompt_id.as_deref(),
                Some(provenance.end_offset),
            ) {
                HookUserInputDecision::SkipSuperseded
                | HookUserInputDecision::SkipIdenticalResubmit => {}
                HookUserInputDecision::Emit {
                    parent_uuid,
                    supersedes,
                } => {
                    let prompt_created_at_ms = record
                        .hook_at_ms
                        .or(provenance.hook_at_ms)
                        .or(record.timestamp_ms);
                    let mut origin_marks = prompt.origin_marks.clone();
                    let transcript_marks = resolve_user_origin_marks(
                        session,
                        transcript_path,
                        &prompt.text,
                        prompt.prompt_id.as_deref(),
                    );
                    origin_marks.merge(&transcript_marks);
                    let mut row = user_input_event_with_lineage(
                        &prompt.text,
                        prompt.prompt_id.as_deref(),
                        Some(provenance.end_offset),
                        parent_uuid.as_deref(),
                        supersedes.as_deref(),
                    )
                    .with_created_at(prompt_created_at_ms)
                    .with_origin_marks(&origin_marks);
                    if let Some(id) = hooks.and_then(|hooks| hooks.typed_message_id(&prompt.text)) {
                        row = row.as_message(&id);
                    }
                    if let Some(turn_key) =
                        hooks.and_then(|hooks| hooks.submit_turn_key(provenance.end_offset))
                    {
                        if let Some(obj) = row.data.as_object_mut() {
                            obj.insert(
                                "producerTurnId".to_string(),
                                serde_json::Value::String(turn_key),
                            );
                        }
                    }
                    emit_claude_event(session, events, row).await;
                    stats.user_input_events += 1;
                }
            }
        }
        emit_record_lifecycle(
            session,
            events,
            &record,
            Some(provenance.end_offset),
            hooks,
            stats,
        )
        .await;
    }
    Ok(())
}

fn resolve_boundary_with_hooks(
    boundary: &TurnBoundary,
    hook_end_offset: Option<u64>,
    hooks: Option<&dyn ClaudeHookObservationSink>,
) -> Option<TurnBoundary> {
    let mut resolved = boundary.clone();
    let Some(sink) = hooks else {
        return Some(resolved);
    };
    let decision = if let Some(end_offset) = hook_end_offset {
        sink.stop_hook_decision(end_offset)
    } else if let TurnBoundary::Interrupted { prompt_id, .. } = &resolved {
        let pid = Some(prompt_id.as_str()).filter(|s| !s.trim().is_empty());
        sink.interrupted_turn_decision(pid)
    } else {
        ClaudeStopHookDecision::PassThrough
    };
    match decision {
        ClaudeStopHookDecision::SuppressStale => None,
        ClaudeStopHookDecision::EndsTurn { turn_key } => {
            match &mut resolved {
                TurnBoundary::Stop {
                    producer_turn_id, ..
                }
                | TurnBoundary::StopFailure {
                    producer_turn_id, ..
                }
                | TurnBoundary::Interrupted {
                    producer_turn_id, ..
                } => {
                    *producer_turn_id = Some(turn_key);
                }
            }
            Some(resolved)
        }
        ClaudeStopHookDecision::PassThrough => Some(resolved),
    }
}

async fn emit_hook_lifecycle_records(
    session: &SessionId,
    message_delta_log_path: &Path,
    events: &dyn EventSink,
    values: &[Value],
    records: &[ClaudeHookRecord],
    hooks: Option<&dyn ClaudeHookObservationSink>,
    has_delta_backlog: bool,
    stats: &mut ClaudeForwarderStats,
) {
    for (idx, value) in values.iter().enumerate() {
        let Some(record) = parse_transcript_value(value) else {
            continue;
        };
        if let Some(boundary) = record.boundary {
            let hook_end_offset = records.get(idx).map(|hook_rec| hook_rec.end_offset);
            let Some(resolved) = resolve_boundary_with_hooks(&boundary, hook_end_offset, hooks)
            else {
                continue;
            };
            for ready in defer_or_ready_turn_boundary(
                session,
                message_delta_log_path,
                &resolved,
                has_delta_backlog,
                false,
                Instant::now(),
            ) {
                note_user_branch_response(session);
                emit_claude_event(session, events, turn_boundary_event(&ready)).await;
                stats.turn_end_events += 1;
            }
        }
    }
}

fn emit_hook_tool_observations(
    session: &SessionId,
    sink: Option<&dyn ClaudeToolObservationSink>,
    values: &[Value],
) {
    for record in values.iter().filter_map(parse_transcript_value) {
        publish_tool_observations(session, sink, &record.tool_updates);
    }
}

async fn emit_record_lifecycle(
    session: &SessionId,
    events: &dyn EventSink,
    record: &TranscriptRecord,
    hook_end_offset: Option<u64>,
    hooks: Option<&dyn ClaudeHookObservationSink>,
    stats: &mut ClaudeForwarderStats,
) {
    if let Some(boundary) = &record.boundary {
        let Some(resolved) = resolve_boundary_with_hooks(boundary, hook_end_offset, hooks) else {
            return;
        };
        note_user_branch_response(session);
        emit_claude_event(session, events, turn_boundary_event(&resolved)).await;
        stats.turn_end_events += 1;
    }
}

fn record_hook_compaction_signals(values: &[Value], compaction: &mut CompactionSignals) {
    for value in values {
        let Some(record) = parse_transcript_value(value) else {
            continue;
        };
        // T-395: preserve log order for settlement against the transcript at the end of the pass.
        if let Some(marker) = &record.compaction {
            match marker.phase {
                CompactionPhase::Pre => compaction.hook.push(HookCompactionSignal::Start {
                    trigger: marker.trigger.clone(),
                    at: record.hook_at_ms,
                }),
                CompactionPhase::Post | CompactionPhase::Boundary => {
                    compaction.hook.push(HookCompactionSignal::End {
                        marker: marker.clone(),
                        at: record.hook_at_ms,
                    });
                }
                CompactionPhase::Transcript
                | CompactionPhase::CommandOutput
                | CompactionPhase::Summary => {}
            }
        }
        // T-141: Claude fires `SessionStart` with `source == "compact"` synchronously when
        // compaction succeeds, often before `compact_boundary` flushes to the transcript and
        // before any queued `UserPromptSubmit` hook fires. Recording this signal prevents the
        // queued prompt from prematurely clearing the open episode before its boundary flushes.
        if is_compact_session_start(value) {
            compaction
                .hook
                .push(HookCompactionSignal::CompactCompleted {
                    at: record.hook_at_ms,
                });
        }
        // The next prompt, or the turn stopping, ends any episode that never recorded its end.
        if record.user_prompt.is_some() || record.boundary.is_some() {
            compaction.hook.push(HookCompactionSignal::Clear {
                at: record.hook_at_ms,
            });
        }
    }
}

fn is_compact_session_start(value: &Value) -> bool {
    if hook_event_name(value).as_deref() != Some("SessionStart") {
        return false;
    }
    let payload = value.get("payload").unwrap_or(value);
    payload.get("source").and_then(Value::as_str) == Some("compact")
}

fn publish_tool_observations(
    session: &SessionId,
    sink: Option<&dyn ClaudeToolObservationSink>,
    updates: &[ClaudeToolUpdate],
) {
    let Some(sink) = sink else { return };
    for update in updates {
        sink.publish_tool_call(session, tool_observation(update));
    }
}

async fn emit_tool_updates(
    session: &SessionId,
    events: &dyn EventSink,
    updates: &[ClaudeToolUpdate],
    created_at_ms: Option<u64>,
    stats: &mut ClaudeForwarderStats,
) {
    for update in updates {
        emit_claude_event(session, events, tool_event(update).with_created_at(created_at_ms)).await;
        stats.tool_call_events += 1;
    }
}

async fn emit_claude_event(
    session: &SessionId,
    events: &dyn EventSink,
    mut event: ClaudeNativeEvent,
) {
    apply_adopted_continuation(session, event.kind, &mut event.data);
    events
        .emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: event.kind,
            data: event.data,
        })
        .await;
}

/// Child lane identity of a Claude subagent transcript. Root affiliation is proven by the file
/// living under the owned session's `subagents/` directory and each record carrying that
/// `sessionId` and its own `agentId`; immediate parent and depth are never claimed.
fn claude_child_stream(
    root: &str,
    agent_id: &str,
    generation: &str,
    resolution: ChildResolution,
    evidence: Option<&str>,
) -> ChildStream {
    ChildStream {
        harness: "claude".into(),
        root: root.into(),
        id: Some(agent_id.into()),
        locator: format!("claude:subagents/agent-{agent_id}.jsonl@{generation}"),
        parent: None,
        parent_ref: None,
        depth: None,
        resolution,
        evidence: evidence.map(str::to_owned),
    }
}

/// The renderable events of one subagent record: user text, assistant text, tool updates and
/// the assistant's stop boundary. Compaction markers of a child are not forwarded.
fn child_events_for(record: &TranscriptRecord, value: &Value) -> Vec<ClaudeNativeEvent> {
    let mut out = Vec::new();
    if let Some(text) = user_row_text(value) {
        out.push(user_input_event(text, None).with_created_at(record.timestamp_ms));
    }
    let text = concat_assistant_text(&record.assistant_text);
    if !text.is_empty() {
        out.push(
            text_event_with_item_id(text, record.assistant_message_id.as_deref())
                .with_created_at(record.timestamp_ms),
        );
    }
    for update in &record.tool_updates {
        out.push(tool_event(update).with_created_at(record.timestamp_ms));
    }
    if let Some(boundary) = &record.boundary {
        out.push(turn_boundary_event(boundary));
    }
    out
}

/// Text of a transcript `user` row: a string content or its `text` blocks. Tool results are
/// tool updates, not user text.
fn user_row_text(value: &Value) -> Option<String> {
    if value.get("type").and_then(Value::as_str) != Some("user")
        || crate::native::transcript::is_transcript_only_user_row(value)
    {
        return None;
    }
    let content = value.pointer("/message/content")?;
    if let Some(text) = content.as_str() {
        return (!text.is_empty()).then(|| text.to_owned());
    }
    let text = content
        .as_array()?
        .iter()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|item| item.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("");
    (!text.is_empty()).then_some(text)
}

/// The `uuid` of a subagent file's first record, read within a bounded first line; empty when
/// unavailable. Names the source generation in every `source_ref` of that file.
/// What opening a registered child path yielded.
enum ChildOpen {
    Regular(std::fs::File),
    /// The path names something other than a regular file; `&str` says what.
    NotRegular(&'static str),
}

/// Open a registered child path for reading and keep the handle only when it is a regular
/// file, so every later check reads that file. On Unix the open carries
/// `O_NONBLOCK | O_NOFOLLOW`: a FIFO opens at once even with no writer and is then rejected
/// by `fstat`, and a symlink fails the open itself. On other platforms the open is a plain
/// `File::open`, which follows a symlink to a regular target; the regular-file check still
/// applies to whatever was opened. Non-blocking and no-follow are Unix guarantees only.
fn open_regular_child_file(path: &Path) -> Result<ChildOpen, NexusError> {
    #[cfg(unix)]
    let opened = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(path)
    };
    #[cfg(not(unix))]
    let opened = std::fs::File::open(path);
    let file = match opened {
        Ok(file) => file,
        #[cfg(unix)]
        Err(error) if error.raw_os_error() == Some(libc::ELOOP) => {
            return Ok(ChildOpen::NotRegular("symlink"));
        }
        Err(error) => {
            return Err(NexusError::Internal(format!(
                "open claude child file {}: {error}",
                path.display()
            )));
        }
    };
    let file_type = file
        .metadata()
        .map_err(|e| {
            NexusError::Internal(format!("stat claude child file {}: {e}", path.display()))
        })?
        .file_type();
    if file_type.is_file() {
        return Ok(ChildOpen::Regular(file));
    }
    #[cfg(unix)]
    let kind = {
        use std::os::unix::fs::FileTypeExt;
        if file_type.is_fifo() {
            "fifo"
        } else if file_type.is_socket() {
            "socket"
        } else if file_type.is_char_device() || file_type.is_block_device() {
            "device"
        } else if file_type.is_dir() {
            "directory"
        } else {
            "other"
        }
    };
    #[cfg(not(unix))]
    let kind = if file_type.is_dir() {
        "directory"
    } else {
        "other"
    };
    Ok(ChildOpen::NotRegular(kind))
}

/// What a child file's first line says about its source generation.
#[derive(Debug, PartialEq, Eq)]
enum Generation {
    /// The first record's `uuid`.
    Ready(String),
    /// The file is empty or its first line is not complete yet.
    Pending,
    /// The first line is complete but has no `uuid`, is not JSON, or is longer than
    /// [`MAX_CHILD_META_LINE_BYTES`].
    Unverifiable,
}

/// Read the first line of an already opened file within the meta-line budget. The handle is
/// the one the caller keeps for the rest of the pass, so the line comes from the same inode
/// the read will use.
fn first_record_generation(file: &mut std::fs::File) -> Result<Generation, NexusError> {
    first_record_generation_counted(file, None)
}

fn first_record_generation_counted(
    file: &mut std::fs::File,
    counters: Option<&TranscriptReadCounters>,
) -> Result<Generation, NexusError> {
    use std::io::{BufRead, Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(0))
        .map_err(|e| NexusError::Internal(format!("seek claude child file: {e}")))?;
    let mut first = String::new();
    let n = std::io::BufReader::new(file.by_ref().take(MAX_CHILD_META_LINE_BYTES))
        .read_line(&mut first)
        .map_err(|e| NexusError::Internal(format!("read claude child file: {e}")))?;
    if let Some(counters) = counters {
        counters
            .bytes_read
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
    }
    if !first.ends_with('\n') {
        if first.len() as u64 >= MAX_CHILD_META_LINE_BYTES {
            return Ok(Generation::Unverifiable);
        }
        return Ok(Generation::Pending);
    }
    Ok(serde_json::from_str::<Value>(first.trim_end())
        .ok()
        .and_then(|value| value.get("uuid")?.as_str().map(str::to_owned))
        .filter(|uuid| !uuid.is_empty())
        .map_or(Generation::Unverifiable, Generation::Ready))
}

/// The main transcript's generation for sidechain rows found in it: its first record uuid,
/// empty when unavailable.
fn first_record_uuid(path: &Path) -> String {
    let Ok(mut file) = std::fs::File::open(path) else {
        return String::new();
    };
    match first_record_generation(&mut file) {
        Ok(Generation::Ready(uuid)) => uuid,
        _ => String::new(),
    }
}

/// The record recorded as the cursor's anchor still starts at `anchor_offset`, ends exactly at
/// `cursor`, and carries `anchor_uuid`. This is bounded detection of a changed anchor record
/// (it catches a file truncated and regrown past the cursor), not proof that every earlier
/// byte is unchanged.
fn anchor_intact(
    file: &mut std::fs::File,
    cursor: &ClaudeChildCursor,
    counters: Option<&TranscriptReadCounters>,
) -> Result<bool, NexusError> {
    if cursor.cursor <= 0 {
        return Ok(true);
    }
    let read = read_child_records(
        file,
        cursor.anchor_offset,
        (cursor.cursor - cursor.anchor_offset).max(0) as u64,
        1,
        counters,
    )?;
    let Some((value, _)) = read.records.first() else {
        return Ok(false);
    };
    let uuid = value
        .get("uuid")
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok(read.end == cursor.cursor && uuid == cursor.anchor_uuid)
}

/// One bounded read of a subagent file.
struct ChildRead {
    /// Complete records in order with the byte offset each one ends at.
    records: Vec<(Value, u64)>,
    /// Offset after the last complete record (the cursor to store).
    end: i64,
    /// Offset of a record that is not JSON, when the read stopped on one. A record that is
    /// merely incomplete (still being written, or cut by the byte budget) is not malformed.
    malformed_at: Option<i64>,
}

/// A bounded read of an opened subagent file from `cursor`: at most `max_bytes` are read and
/// at most `max_records` complete records returned with their end offsets; a partial record
/// at the end stays for the next pass. Consumed prefixes are never re-read.
fn read_child_records(
    file: &mut std::fs::File,
    cursor: i64,
    max_bytes: u64,
    max_records: usize,
    counters: Option<&TranscriptReadCounters>,
) -> Result<ChildRead, NexusError> {
    use std::io::{Read, Seek, SeekFrom};
    let start = u64::try_from(cursor.max(0)).unwrap_or(0);
    file.seek(SeekFrom::Start(start))
        .map_err(|e| NexusError::Internal(format!("seek claude child file: {e}")))?;
    let prealloc = usize::try_from(max_bytes).unwrap_or(64 * 1024).min(64 * 1024);
    let mut buf = Vec::with_capacity(prealloc);
    file.by_ref()
        .take(max_bytes)
        .read_to_end(&mut buf)
        .map_err(|e| NexusError::Internal(format!("read claude child file: {e}")))?;
    if let Some(counters) = counters {
        counters
            .bytes_read
            .fetch_add(buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
    }
    let mut records = Vec::new();
    let mut consumed = 0usize;
    let mut malformed_at = None;
    let mut stream = serde_json::Deserializer::from_slice(&buf).into_iter::<Value>();
    while records.len() < max_records {
        match stream.next() {
            Some(Ok(value)) => {
                consumed = stream.byte_offset();
                records.push((value, start + consumed as u64));
            }
            Some(Err(error)) => {
                if !error.is_eof() {
                    malformed_at = Some((start + consumed as u64) as i64);
                }
                break;
            }
            None => break,
        }
    }
    Ok(ChildRead {
        records,
        end: (start + consumed as u64) as i64,
        malformed_at,
    })
}

/// Sidechain rows found in the root transcript: emitted on the child lane, never the parent's.
/// Root affiliation is the row's own `sessionId` equal to the owned root plus its `agentId`.
async fn emit_main_transcript_sidechain(
    session: &SessionId,
    events: &dyn EventSink,
    transcript_path: &Path,
    current_root: Option<&str>,
    values: &[(Value, u64)],
    stats: &mut ClaudeForwarderStats,
) {
    if values.is_empty() {
        return;
    }
    let generation = first_record_uuid(transcript_path);
    for (value, end_offset) in values {
        let Some(record) = parse_transcript_value(value) else {
            continue;
        };
        let Some(mark) = record.sidechain.as_ref() else {
            continue;
        };
        let root = current_root.unwrap_or_default();
        let agent_id = mark.agent_id.clone().unwrap_or_default();
        let verified = !agent_id.is_empty()
            && current_root.is_some()
            && record.session_id.as_deref() == current_root;
        let child = if verified {
            claude_child_stream(
                root,
                &agent_id,
                &generation,
                ChildResolution::RootVerified,
                Some("main_transcript_sidechain+sessionId+agentId"),
            )
        } else {
            ChildStream {
                harness: "claude".into(),
                root: root.into(),
                id: (!agent_id.is_empty()).then(|| agent_id.clone()),
                locator: format!("claude:transcript.jsonl@{generation}#{end_offset}"),
                parent: None,
                parent_ref: None,
                depth: None,
                resolution: ChildResolution::Unresolved,
                evidence: None,
            }
        };
        let source_ref = format!("claude:transcript@{generation}#{end_offset}");
        for event in child_events_for(&record, value) {
            events
                .emit(WsEvent::ChildAgentUpdate {
                    session_id: session.clone(),
                    child: child.clone(),
                    kind: event.kind,
                    source_ref: source_ref.clone(),
                    data: event.data,
                })
                .await;
            stats.child_events += 1;
        }
    }
}

/// Declare bounded unknown coverage for a child file under the current epoch, carrying the
/// cursor's own resolution rather than one inferred from the file name. `Applied` means the
/// declaration is visible on the lane; `Refused` means the lane bounds refused it and the caller
/// must not record the cursor as halted under this epoch.
async fn declare_child_coverage(
    store: &Store,
    session: &SessionId,
    epoch: &str,
    cursor: &ClaudeChildCursor,
    reason: &str,
    extra: Value,
) -> Result<LaneMutation, NexusError> {
    let resolution = if cursor.resolution == "root_verified" {
        ChildResolution::RootVerified
    } else {
        ChildResolution::Unresolved
    };
    let evidence =
        (resolution == ChildResolution::RootVerified).then_some("subagents_dir+sessionId+agentId");
    let child = claude_child_stream(
        &cursor.native_session_id,
        &cursor.agent_id,
        &cursor.generation,
        resolution,
        evidence,
    );
    let mut coverage = json!({
        "generation": cursor.generation,
        "from": cursor.cursor,
        "unknown_before": true,
        "reason": reason,
    });
    if let (Some(target), Some(source)) = (coverage.as_object_mut(), extra.as_object()) {
        for (key, value) in source {
            target.insert(key.clone(), value.clone());
        }
    }
    ChildStreamEvents::new(store)
        .set_coverage(
            session,
            epoch,
            &child,
            &coverage,
            &store.child_stream_bounds(),
        )
        .await
}

/// Tail every owned session's `subagents/agent-*.jsonl` into the child lane behind durable,
/// epoch-scoped cursors.
///
/// Discovery is a rotating window: each pass inspects at most [`MAX_CHILD_DIR_ENTRIES`]
/// directory entries starting where the previous window ended (durable per owned session),
/// wrapping to the start once the directory is exhausted, and registers each new file with an
/// untouched cursor. Complete coverage relies on the directory's readdir order being stable
/// while it is unchanged; entries the window skips are walked but not inspected. Scheduling is
/// one SQL page: the [`MAX_CHILD_FILES_PER_PASS`] cursors served least recently, each marked
/// as attempted before any file work so a failing file loses its place in the rotation. Per
/// file the pass reads at most [`MAX_CHILD_BYTES_PER_FILE_PASS`] bytes and
/// [`MAX_CHILD_RECORDS_PER_FILE_PASS`] records from one opened handle, never re-reading a
/// consumed prefix. Continuity is judged on that same handle before the cursor is used:
/// epoch, length, first-record generation and the anchor record; any failure declares bounded
/// unknown coverage with the exact reason and halts the cursor, adopting no replay or skip
/// policy. A halted cursor re-declares its coverage under every later epoch so a fresh
/// volatile lane always shows it.
///
/// Scheduling covers every cursor registered under this runtime, including cursors of roots
/// the runtime owned earlier (`owned_sessions` only drives discovery for this pass). Those
/// cursors stay eligible and their events keep the root recorded on the cursor; the pass never
/// relabels them as the current root. This is broader than current-root-only tailing.
async fn forward_child_streams(
    store: &Store,
    session: &SessionId,
    events: &dyn EventSink,
    owned_sessions: &[String],
    transcript_path: &Path,
    stats: &mut ClaudeForwarderStats,
) -> Result<(), NexusError> {
    let Some(project_dir) = transcript_path.parent() else {
        return Ok(());
    };
    let epoch = match DaemonState::new(store).boot_epoch().await? {
        Some(epoch) if !epoch.is_empty() => epoch,
        _ => return Ok(()),
    };
    let repo = ClaudeChildStreamsRepo::new(store);

    // Discovery window per owned session: register new files, never inspect more than the
    // window, remember where the next pass continues.
    for native in owned_sessions {
        let dir = project_dir.join(native).join("subagents");
        let skip = repo.discovery_skip(session, native).await?;
        let dir_for_scan = dir.clone();
        let Some((found, next_skip)) = tokio::task::spawn_blocking(move || {
            let Ok(entries) = std::fs::read_dir(&dir_for_scan) else {
                return None;
            };
            let mut inspected = 0usize;
            let mut exhausted = true;
            let mut found: Vec<(String, PathBuf)> = Vec::new();
            for entry in entries.skip(skip) {
                if inspected == MAX_CHILD_DIR_ENTRIES {
                    exhausted = false;
                    break;
                }
                inspected += 1;
                let Ok(entry) = entry else {
                    continue;
                };
                if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
                    continue;
                }
                let path = entry.path();
                let Some(agent_id) = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(|n| n.strip_prefix("agent-"))
                    .and_then(|n| n.strip_suffix(".jsonl"))
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned)
                else {
                    continue;
                };
                found.push((agent_id, path));
            }
            let next_skip = if exhausted { 0 } else { skip + inspected };
            Some((found, next_skip))
        })
        .await
        .map_err(|e| NexusError::Internal(format!("join claude child dir scan: {e}")))?
        else {
            continue;
        };
        if next_skip != skip {
            repo.set_discovery_skip(session, native, next_skip).await?;
        }
        let ids: Vec<String> = found.iter().map(|(id, _)| id.clone()).collect();
        let known = repo.known_agent_ids(session, native, &ids).await?;
        for (agent_id, path) in found {
            if known.contains(&agent_id) {
                continue;
            }
            repo.insert_if_absent(&ClaudeChildCursor {
                runtime_id: session.clone(),
                native_session_id: native.clone(),
                agent_id,
                path,
                epoch: epoch.clone(),
                generation: String::new(),
                cursor: 0,
                halted: false,
                halt_reason: String::new(),
                resolution: "unresolved".into(),
                served_at: 0,
                anchor_offset: 0,
                anchor_uuid: String::new(),
                updated_at: 0,
            })
            .await?;
        }
    }

    // Scheduling: one page of the least recently served cursors, each marked as attempted
    // before any file work.
    let served_at = nexus_common::now();
    let batch = repo
        .least_recently_served(session, MAX_CHILD_FILES_PER_PASS)
        .await?;
    for cursor in &batch {
        repo.mark_attempt(
            session,
            &cursor.native_session_id,
            &cursor.agent_id,
            served_at,
        )
        .await?;
    }
    for mut cursor in batch {
        cursor.served_at = served_at;
        let agent_id = cursor.agent_id.clone();
        // One file's failure never blocks the others in this pass; it is counted and retried.
        if let Err(error) =
            serve_child_file(store, &repo, session, events, &epoch, cursor, stats).await
        {
            stats.child_errors += 1;
            tracing::warn!(
                target: "nexus::claude_child_streams",
                session = %session, agent_id = %agent_id, error = %error,
                "Claude child file pass failed; retried next pass"
            );
        }
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq)]
struct ChildFileStat {
    file_id: String,
    file_len: u64,
    modified: Option<std::time::SystemTime>,
    ctime_ns: Option<i128>,
}

#[derive(Clone)]
struct ChildStatEntry {
    stat: ChildFileStat,
    epoch: String,
    cursor: i64,
    verified_at: std::time::Instant,
}

#[derive(Default)]
struct ChildStatRegistry {
    entries: HashMap<(SessionId, PathBuf), ChildStatEntry>,
    order: VecDeque<(SessionId, PathBuf)>,
    counters: HashMap<SessionId, Arc<TranscriptReadCounters>>,
    counters_order: VecDeque<SessionId>,
}

impl ChildStatRegistry {
    fn counters_for(&mut self, session: &SessionId) -> Arc<TranscriptReadCounters> {
        if let Some(existing) = self.counters.get(session) {
            return Arc::clone(existing);
        }
        let fresh = Arc::new(TranscriptReadCounters::default());
        self.counters.insert(session.clone(), Arc::clone(&fresh));
        self.counters_order.push_back(session.clone());
        while self.counters.len() > MAX_TOOL_DEDUPE_SESSIONS {
            let Some(oldest) = self.counters_order.pop_front() else {
                break;
            };
            self.counters.remove(&oldest);
        }
        fresh
    }

    fn metrics_for(&self, session: &SessionId) -> TranscriptReadMetrics {
        self.counters
            .get(session)
            .map_or_else(TranscriptReadMetrics::default, |c| c.snapshot())
    }

    fn get(&self, session: &SessionId, path: &Path) -> Option<ChildStatEntry> {
        self.entries
            .get(&(session.clone(), path.to_path_buf()))
            .cloned()
    }

    fn record(&mut self, session: &SessionId, path: &Path, entry: ChildStatEntry) {
        let key = (session.clone(), path.to_path_buf());
        if !self.entries.contains_key(&key) {
            self.order.push_back(key.clone());
        }
        self.entries.insert(key, entry);
        while self.entries.len() > MAX_CHILD_STAT_ENTRIES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    fn remove(&mut self, session: &SessionId, path: &Path) {
        let key = (session.clone(), path.to_path_buf());
        if self.entries.remove(&key).is_some() {
            self.order.retain(|candidate| candidate != &key);
        }
    }
}

fn child_stat_registry() -> &'static Mutex<ChildStatRegistry> {
    static REGISTRY: OnceLock<Mutex<ChildStatRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(ChildStatRegistry::default()))
}

#[doc(hidden)]
pub fn child_read_metrics(session: &SessionId) -> TranscriptReadMetrics {
    child_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .metrics_for(session)
}

fn child_stat_from_metadata(meta: &std::fs::Metadata) -> Option<ChildFileStat> {
    if !meta.file_type().is_file() {
        return None;
    }
    let file_id = file_identity(meta);
    if file_id.is_empty() {
        return None;
    }
    let modified = meta.modified().ok();
    #[cfg(unix)]
    let ctime_ns = {
        use std::os::unix::fs::MetadataExt;
        Some((meta.ctime() as i128) * 1_000_000_000 + (meta.ctime_nsec() as i128))
    };
    #[cfg(not(unix))]
    let ctime_ns: Option<i128> = None;
    Some(ChildFileStat {
        file_id,
        file_len: meta.len(),
        modified,
        ctime_ns,
    })
}

fn is_settled_unchanged(entry: &ChildStatEntry, stat: &ChildFileStat, epoch: &str, cursor: i64) -> bool {
    if entry.epoch != epoch || entry.cursor != cursor || entry.stat != *stat {
        return false;
    }
    if entry.verified_at.elapsed() >= CHILD_IDLE_REVERIFY_INTERVAL {
        return false;
    }
    let Some(modified) = stat.modified else {
        return false;
    };
    std::time::SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|age| age >= CHILD_IDLE_SETTLE_AGE)
}

enum ChildFileInspection {
    UnchangedIdle,
    NotRegular(&'static str),
    PendingFirstLine,
    Halt {
        reason: &'static str,
        extra: Value,
    },
    RecordExceedsBudget,
    ChangedDuringRead,
    Ready {
        generation: Option<String>,
        read: ChildRead,
        post_stat: Option<ChildFileStat>,
    },
}

fn inspect_and_read_child_file_blocking(
    session: &SessionId,
    epoch: &str,
    cursor: &ClaudeChildCursor,
) -> Result<ChildFileInspection, NexusError> {
    let path = &cursor.path;
    let consumed = cursor.cursor > 0 || !cursor.generation.is_empty();

    if consumed && cursor.epoch == epoch {
        if let Ok(meta) = std::fs::symlink_metadata(path) {
            if let Some(stat) = child_stat_from_metadata(&meta) {
                let cached = child_stat_registry()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get(session, path);
                if cached
                    .as_ref()
                    .is_some_and(|entry| is_settled_unchanged(entry, &stat, epoch, cursor.cursor))
                {
                    return Ok(ChildFileInspection::UnchangedIdle);
                }
            }
        }
    }

    let counters = child_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .counters_for(session);
    counters
        .file_opens
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    // The handle used for every check and for the read: a replacement of the path after this
    // point is not seen until the next pass opens the new file.
    let mut file = match open_regular_child_file(path)? {
        ChildOpen::Regular(file) => file,
        ChildOpen::NotRegular(kind) => {
            child_stat_registry()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(session, path);
            return Ok(ChildFileInspection::NotRegular(kind));
        }
    };
    let meta = file.metadata().map_err(|e| {
        NexusError::Internal(format!("stat claude child file {}: {e}", path.display()))
    })?;
    let file_len = meta.len() as i64;

    // Continuity, in this order: a consumed cursor from another epoch, a consumed file that got
    // shorter, then the first record, then the anchor. A pending first line only defers a
    // cursor that never consumed anything.
    let generation = first_record_generation_counted(&mut file, Some(&counters))?;
    let halt: Option<(&'static str, Value)> = if consumed && cursor.epoch != epoch {
        Some(("daemon_restart_policy_undecided", json!({})))
    } else if consumed && file_len < cursor.cursor {
        Some(("source_truncated", json!({ "current_len": file_len })))
    } else {
        match &generation {
            Generation::Pending if !consumed => {
                return Ok(ChildFileInspection::PendingFirstLine);
            }
            Generation::Pending => Some((
                "source_rewritten",
                json!({ "first_line": "incomplete", "current_len": file_len }),
            )),
            Generation::Unverifiable => Some(("generation_unverifiable", json!({}))),
            Generation::Ready(current) if consumed && &cursor.generation != current => Some((
                "source_replaced",
                json!({ "previous_generation": cursor.generation, "current_generation": current }),
            )),
            Generation::Ready(_) if consumed && !anchor_intact(&mut file, cursor, Some(&counters))? => {
                Some((
                    "source_rewritten",
                    json!({ "anchor_offset": cursor.anchor_offset, "anchor_uuid": cursor.anchor_uuid }),
                ))
            }
            Generation::Ready(_) => None,
        }
    };
    if let Some((reason, extra)) = halt {
        child_stat_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(session, path);
        return Ok(ChildFileInspection::Halt { reason, extra });
    }

    let read = read_child_records(
        &mut file,
        cursor.cursor,
        MAX_CHILD_BYTES_PER_FILE_PASS,
        MAX_CHILD_RECORDS_PER_FILE_PASS,
        Some(&counters),
    )?;
    if read.records.is_empty()
        && read.malformed_at.is_none()
        && file_len - cursor.cursor >= MAX_CHILD_BYTES_PER_FILE_PASS as i64
    {
        child_stat_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(session, path);
        return Ok(ChildFileInspection::RecordExceedsBudget);
    }

    // When new records or a malformed byte were observed, re-verify generation, anchor, and
    // length on the same handle to catch an in-place rewrite between checks and the read.
    // When nothing was read at EOF, the pre-read check just ran on this exact open handle.
    let post_meta = if !read.records.is_empty() || read.malformed_at.is_some() {
        let meta_after = file.metadata().ok();
        let still_same = first_record_generation_counted(&mut file, Some(&counters))? == generation
            && anchor_intact(&mut file, cursor, Some(&counters))?
            && meta_after
                .as_ref()
                .map(|m| m.len() as i64 >= read.end)
                .unwrap_or(false);
        if !still_same {
            child_stat_registry()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(session, path);
            return Ok(ChildFileInspection::ChangedDuringRead);
        }
        meta_after
    } else {
        Some(meta)
    };
    let post_stat = post_meta.as_ref().and_then(child_stat_from_metadata);
    let gen_ready = match generation {
        Generation::Ready(current) => Some(current),
        _ => None,
    };
    Ok(ChildFileInspection::Ready {
        generation: gen_ready,
        read,
        post_stat,
    })
}

/// One subagent file's share of a pass: re-declare a halted cursor under a new epoch, judge
/// continuity on one opened handle, then forward a bounded slice of records from that same
/// handle and persist the cursor.
async fn serve_child_file(
    store: &Store,
    repo: &ClaudeChildStreamsRepo<'_>,
    session: &SessionId,
    events: &dyn EventSink,
    epoch: &str,
    mut cursor: ClaudeChildCursor,
    stats: &mut ClaudeForwarderStats,
) -> Result<(), NexusError> {
    let native = cursor.native_session_id.clone();
    let agent_id = cursor.agent_id.clone();
    let path = cursor.path.clone();

    // A halted cursor re-declares its coverage under every later epoch; it never advances.
    if cursor.halted {
        if cursor.epoch != epoch {
            let reason = cursor.halt_reason.clone();
            if declare_child_coverage(store, session, epoch, &cursor, &reason, json!({})).await?
                == LaneMutation::Applied
            {
                cursor.epoch = epoch.to_string();
                repo.upsert(&cursor).await?;
            }
        }
        return Ok(());
    }

    let initial_cursor = cursor.clone();
    let consumed = cursor.cursor > 0 || !cursor.generation.is_empty();
    // A cursor that never consumed anything has nothing behind it to replay or skip: it simply
    // continues under the current epoch.
    if !consumed && cursor.epoch != epoch {
        cursor.epoch = epoch.to_string();
    }

    let session_for_read = session.clone();
    let epoch_for_read = epoch.to_string();
    let cursor_for_read = cursor.clone();
    let inspection = tokio::task::spawn_blocking(move || {
        inspect_and_read_child_file_blocking(&session_for_read, &epoch_for_read, &cursor_for_read)
    })
    .await
    .map_err(|e| NexusError::Internal(format!("join claude child file read: {e}")))??;

    let (gen_ready, read, post_stat) = match inspection {
        ChildFileInspection::UnchangedIdle => return Ok(()),
        ChildFileInspection::NotRegular(kind) => {
            // The registered path no longer names a regular file (a FIFO, a symlink, a
            // directory): rejected at the open boundary without blocking, and declared.
            let reason = "source_not_regular";
            if declare_child_coverage(
                store,
                session,
                epoch,
                &cursor,
                reason,
                json!({ "kind": kind }),
            )
            .await?
                == LaneMutation::Applied
            {
                cursor.epoch = epoch.to_string();
                cursor.halted = true;
                cursor.halt_reason = reason.to_string();
            }
            if cursor != initial_cursor {
                repo.upsert(&cursor).await?;
            }
            return Ok(());
        }
        ChildFileInspection::PendingFirstLine => {
            if cursor != initial_cursor {
                repo.upsert(&cursor).await?;
            }
            return Ok(());
        }
        ChildFileInspection::Halt { reason, extra } => {
            if declare_child_coverage(store, session, epoch, &cursor, reason, extra).await?
                == LaneMutation::Applied
            {
                cursor.epoch = epoch.to_string();
                cursor.halted = true;
                cursor.halt_reason = reason.to_string();
            } else {
                tracing::warn!(
                    target: "nexus::claude_child_streams",
                    session = %session, agent_id = %agent_id, reason,
                    "child coverage declaration refused by the lane bounds; retried next pass"
                );
            }
            if cursor != initial_cursor {
                repo.upsert(&cursor).await?;
            }
            return Ok(());
        }
        ChildFileInspection::RecordExceedsBudget => {
            // A single record larger than one pass's read budget can never be forwarded; say so
            // instead of stalling silently.
            let reason = "record_exceeds_pass_budget";
            if declare_child_coverage(
                store,
                session,
                epoch,
                &cursor,
                reason,
                json!({ "budget": MAX_CHILD_BYTES_PER_FILE_PASS }),
            )
            .await?
                == LaneMutation::Applied
            {
                cursor.halted = true;
                cursor.halt_reason = reason.to_string();
            }
            if cursor != initial_cursor {
                repo.upsert(&cursor).await?;
            }
            return Ok(());
        }
        ChildFileInspection::ChangedDuringRead => {
            if cursor != initial_cursor {
                repo.upsert(&cursor).await?;
            }
            return Ok(());
        }
        ChildFileInspection::Ready {
            generation,
            read,
            post_stat,
        } => (generation, read, post_stat),
    };

    if let Some(current) = gen_ready {
        if cursor.generation.is_empty() {
            cursor.generation = current;
        }
    }

    let mut record_start = cursor.cursor;
    for (value, end_offset) in &read.records {
        let end = *end_offset as i64;
        if let Some(record) = parse_transcript_value(value) {
            let agrees = record
                .sidechain
                .as_ref()
                .and_then(|mark| mark.agent_id.as_deref())
                == Some(agent_id.as_str())
                && record.session_id.as_deref() == Some(native.as_str());
            let (resolution, evidence) = if agrees {
                (
                    ChildResolution::RootVerified,
                    Some("subagents_dir+sessionId+agentId"),
                )
            } else {
                (ChildResolution::Unresolved, None)
            };
            let child =
                claude_child_stream(&native, &agent_id, &cursor.generation, resolution, evidence);
            cursor.resolution = if agrees {
                "root_verified"
            } else {
                "unresolved"
            }
            .into();
            let source_ref = format!("claude:{agent_id}@{}#{end}", cursor.generation);
            for event in child_events_for(&record, value) {
                events
                    .emit(WsEvent::ChildAgentUpdate {
                        session_id: session.clone(),
                        child: child.clone(),
                        kind: event.kind,
                        source_ref: source_ref.clone(),
                        data: event.data,
                    })
                    .await;
                stats.child_events += 1;
            }
        }
        cursor.anchor_offset = record_start;
        cursor.anchor_uuid = value
            .get("uuid")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        record_start = end;
    }
    cursor.cursor = read.end.max(cursor.cursor);
    if let Some(offset) = read.malformed_at {
        // What parsed before the malformed record was forwarded; the file cannot be followed
        // past it, and that is declared rather than left as a silent stall.
        let reason = "source_malformed";
        if declare_child_coverage(
            store,
            session,
            epoch,
            &cursor,
            reason,
            json!({ "malformed_at": offset }),
        )
        .await?
            == LaneMutation::Applied
        {
            cursor.halted = true;
            cursor.halt_reason = reason.to_string();
        }
    }
    if !cursor.halted && cursor.cursor > 0 && !cursor.generation.is_empty() && read.malformed_at.is_none() {
        if let Some(stat) = post_stat {
            let reached_eof = read.records.len() < MAX_CHILD_RECORDS_PER_FILE_PASS
                && stat.file_len.saturating_sub(u64::try_from(initial_cursor.cursor.max(0)).unwrap_or(0))
                    < MAX_CHILD_BYTES_PER_FILE_PASS;
            if reached_eof {
                child_stat_registry()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .record(
                        session,
                        &path,
                        ChildStatEntry {
                            stat,
                            epoch: cursor.epoch.clone(),
                            cursor: cursor.cursor,
                            verified_at: std::time::Instant::now(),
                        },
                    );
            }
        }
    }
    if cursor != initial_cursor {
        repo.upsert(&cursor).await?;
    }
    Ok(())
}

fn concat_assistant_text(items: &[AssistantText]) -> String {
    items
        .iter()
        .map(|item| item.text.as_str())
        .collect::<Vec<_>>()
        .join("")
}

#[derive(Debug, Clone, Copy)]
enum CursorKind {
    Hook,
    Transcript,
    MessageDelta,
}

fn cursor(state: Option<&ClaudeRuntimeState>, kind: CursorKind) -> i64 {
    let Some(state) = state else {
        return 0;
    };
    match kind {
        CursorKind::Hook => state.hook_cursor,
        CursorKind::Transcript => state.transcript_cursor,
        CursorKind::MessageDelta => state.message_delta_cursor,
    }
}

struct JsonRead {
    values: Vec<(Value, u64, u64)>,
    cursor: i64,
    file_len: Option<u64>,
    file_id: Option<String>,
    reset: bool,
    complete: bool,
}

#[doc(hidden)]
pub struct TranscriptJsonRead {
    pub values: Vec<(Value, u64)>,
    pub cursor: i64,
    pub source: Option<ClaudeTranscriptRead>,
    pub file_id: Option<String>,
    pub file_len: u64,
    pub reset: bool,
    pub unchanged: bool,
    /// EOF for the transcript cursor, independent of the model observation floor.
    pub display_complete: bool,
    pub complete: bool,
    /// Transcript file opens and bytes read during this `read_transcript_records_bounded` call.
    pub read_metrics: TranscriptReadMetrics,
}

enum BridgeJsonLog<'a> {
    Hooks(Option<&'a ForwarderPassProbe>),
    MessageDisplay,
}

#[derive(Clone)]
struct JsonLogStatEntry {
    file_id: String,
    sys_id: TranscriptFileId,
    file_len: u64,
    modified: Option<std::time::SystemTime>,
    cursor: u64,
    saw_eof: bool,
}

#[derive(Default)]
struct JsonLogStatRegistry {
    entries: HashMap<PathBuf, JsonLogStatEntry>,
    order: VecDeque<PathBuf>,
}

impl JsonLogStatRegistry {
    fn get_matching(
        &self,
        path: &Path,
        file_id: &str,
        sys_id: TranscriptFileId,
        file_len: u64,
        modified: Option<std::time::SystemTime>,
        start_u64: u64,
    ) -> bool {
        let Some(entry) = self.entries.get(path) else {
            return false;
        };
        entry.saw_eof
            && entry.sys_id.is_reliable()
            && entry.sys_id == sys_id
            && entry.file_id == file_id
            && entry.file_len == file_len
            && entry.modified.is_some()
            && entry.modified == modified
            && entry.cursor == start_u64
    }

    fn record(&mut self, path: PathBuf, entry: JsonLogStatEntry) {
        if !self.entries.contains_key(&path) {
            self.order.push_back(path.clone());
        }
        self.entries.insert(path, entry);
        while self.entries.len() > MAX_TOOL_DEDUPE_SESSIONS {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    fn remove(&mut self, path: &Path) {
        self.entries.remove(path);
        self.order.retain(|candidate| candidate != path);
    }
}

fn json_log_stat_registry() -> &'static Mutex<JsonLogStatRegistry> {
    static REGISTRY: OnceLock<Mutex<JsonLogStatRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(JsonLogStatRegistry::default()))
}

#[derive(Clone)]
struct TranscriptStatEntry {
    path: PathBuf,
    file_id: String,
    sys_id: TranscriptFileId,
    file_len: u64,
    modified: Option<std::time::SystemTime>,
    display_cursor: u64,
    display_saw_eof: bool,
    model_floor: Option<u64>,
    model_saw_eof: bool,
    edge_anchor: Option<(u64, Vec<u8>, Vec<u8>)>,
}

#[derive(Default)]
struct TranscriptStatRegistry {
    entries: HashMap<SessionId, TranscriptStatEntry>,
    order: VecDeque<SessionId>,
    counters: HashMap<SessionId, Arc<TranscriptReadCounters>>,
    counters_order: VecDeque<SessionId>,
}

impl TranscriptStatRegistry {
    fn clear(&mut self, session: &SessionId) {
        self.entries.remove(session);
        self.order.retain(|candidate| candidate != session);
    }

    fn counters_for(&mut self, session: &SessionId) -> Arc<TranscriptReadCounters> {
        if let Some(existing) = self.counters.get(session) {
            return Arc::clone(existing);
        }
        let fresh = Arc::new(TranscriptReadCounters::default());
        self.counters.insert(session.clone(), Arc::clone(&fresh));
        self.counters_order.push_back(session.clone());
        while self.counters.len() > MAX_TOOL_DEDUPE_SESSIONS {
            let Some(oldest) = self.counters_order.pop_front() else {
                break;
            };
            self.counters.remove(&oldest);
        }
        fresh
    }

    fn metrics_for(&self, session: &SessionId) -> TranscriptReadMetrics {
        self.counters
            .get(session)
            .map_or_else(TranscriptReadMetrics::default, |c| c.snapshot())
    }

    fn get_for_path(&self, session: &SessionId, path: &Path) -> Option<TranscriptStatEntry> {
        self.entries
            .get(session)
            .filter(|entry| entry.path == path)
            .cloned()
    }

    fn record(&mut self, session: &SessionId, entry: TranscriptStatEntry) {
        if !self.entries.contains_key(session) {
            self.order.push_back(session.clone());
        }
        self.entries.insert(session.clone(), entry);
        while self.entries.len() > MAX_TOOL_DEDUPE_SESSIONS {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

fn transcript_stat_registry() -> &'static Mutex<TranscriptStatRegistry> {
    static REGISTRY: OnceLock<Mutex<TranscriptStatRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(TranscriptStatRegistry::default()))
}

fn clear_transcript_stat_cache(session: &SessionId) {
    transcript_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear(session);
}

#[doc(hidden)]
pub fn transcript_read_metrics(session: &SessionId) -> TranscriptReadMetrics {
    transcript_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .metrics_for(session)
}

fn read_json_records_bounded(
    path: &Path,
    start_cursor: i64,
    stored_file_id: Option<&str>,
    log: BridgeJsonLog<'_>,
) -> Result<JsonRead, NexusError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            json_log_stat_registry()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(path);
            return Ok(JsonRead {
                values: Vec::new(),
                cursor: start_cursor.max(0),
                file_len: None,
                file_id: None,
                reset: false,
                complete: false,
            });
        }
        Err(e) => {
            return Err(NexusError::Internal(format!(
                "stat claude native bridge file {}: {e}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(NexusError::Internal(format!(
            "refusing non-regular claude native bridge file {}",
            path.display()
        )));
    }
    let current_file_id = file_identity(&meta);
    let sys_id = TranscriptFileId::from_metadata(&meta);
    let file_len = meta.len();
    let modified = meta.modified().ok();
    let start_u64 = u64::try_from(start_cursor.max(0)).unwrap_or(0);
    let replaced_or_truncated =
        stored_file_id.is_some_and(|id| id != current_file_id) || file_len < start_u64;
    let effective_start = if replaced_or_truncated { 0 } else { start_u64 };
    let allow_stat_cache = !matches!(log, BridgeJsonLog::Hooks(Some(_)));
    let hook_prefix_remaining = match log {
        BridgeJsonLog::Hooks(probe) => {
            if let Some(probe) = probe {
                (probe.on_point)(ForwarderPassPoint::HookPrefixCaptured);
            }
            Some(file_len.saturating_sub(effective_start))
        }
        BridgeJsonLog::MessageDisplay => None,
    };

    // Fast metadata skip: unchanged file at EOF (or unchanged trailing partial line) requires zero
    // read/parse work.
    if !replaced_or_truncated
        && (effective_start >= file_len
            || (allow_stat_cache
                && json_log_stat_registry()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get_matching(
                        path,
                        &current_file_id,
                        sys_id,
                        file_len,
                        modified,
                        effective_start,
                    )))
    {
        return Ok(JsonRead {
            values: Vec::new(),
            cursor: i64::try_from(effective_start.min(file_len)).unwrap_or(start_cursor),
            file_len: Some(file_len),
            file_id: Some(current_file_id),
            reset: false,
            complete: effective_start >= file_len,
        });
    }

    // Keep the captured hook prefix even when retrying with the single-record byte ceiling.
    let read_slice = |limit: usize| {
        let limit =
            hook_prefix_remaining.map_or(limit, |remaining| remaining.min(limit as u64) as usize);
        read_bounded_slice(path, effective_start, limit)
    };
    let bytes = read_slice(MAX_HOOK_BYTES_PER_PASS)?;
    let bytes_hit_eof = effective_start.saturating_add(bytes.len() as u64) >= file_len;
    let (mut values, mut consumed, mut complete) =
        parse_json_stream_bounded_with_spans(&bytes, effective_start, MAX_HOOK_RECORDS_PER_PASS);
    let mut saw_eof = bytes_hit_eof && values.len() < MAX_HOOK_RECORDS_PER_PASS;
    if values.is_empty() && !complete && bytes.len() >= MAX_HOOK_BYTES_PER_PASS {
        let wider = read_slice(MAX_SINGLE_RECORD_BYTES)?;
        let wider_hit_eof = effective_start.saturating_add(wider.len() as u64) >= file_len;
        let (v, c, done) = parse_json_stream_bounded_with_spans(&wider, effective_start, 1);
        values = v;
        consumed = c;
        saw_eof = wider_hit_eof && values.is_empty();
        complete = done && effective_start + consumed as u64 >= file_len;
    } else {
        complete = complete && effective_start + consumed as u64 >= file_len;
    }

    let next_cursor_u64 = effective_start + consumed as u64;
    if allow_stat_cache {
        json_log_stat_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .record(
                path.to_path_buf(),
                JsonLogStatEntry {
                    file_id: current_file_id.clone(),
                    sys_id,
                    file_len,
                    modified,
                    cursor: next_cursor_u64,
                    saw_eof,
                },
            );
    }

    Ok(JsonRead {
        values,
        cursor: i64::try_from(next_cursor_u64).unwrap_or(start_cursor),
        file_len: Some(file_len),
        file_id: Some(current_file_id),
        reset: replaced_or_truncated,
        complete,
    })
}

fn matches_stat_identity(
    meta: &std::fs::Metadata,
    expected_file_id: &str,
    expected_sys_id: TranscriptFileId,
) -> (bool, String) {
    let actual_file_id = file_identity(meta);
    let actual_sys_id = TranscriptFileId::from_metadata(meta);
    let matches = actual_file_id == expected_file_id
        && (!expected_sys_id.is_reliable()
            || !actual_sys_id.is_reliable()
            || actual_sys_id == expected_sys_id);
    (matches, actual_file_id)
}

fn transcript_reset_read(
    session: &SessionId,
    start_cursor: i64,
    file_id: String,
    file_len: u64,
    source: Option<ClaudeTranscriptRead>,
    read_metrics: TranscriptReadMetrics,
) -> TranscriptJsonRead {
    clear_transcript_stat_cache(session);
    TranscriptJsonRead {
        values: Vec::new(),
        cursor: i64::try_from(file_len).unwrap_or(start_cursor),
        source,
        file_id: Some(file_id),
        file_len,
        reset: true,
        unchanged: false,
        display_complete: true,
        complete: true,
        read_metrics,
    }
}

#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn read_transcript_records_bounded(
    session: &SessionId,
    path: &Path,
    start_cursor: i64,
    stored_file_id: Option<&str>,
    model_byte_floor: Option<u64>,
    has_model_observer: bool,
    max_bytes: usize,
    max_records: usize,
) -> Result<TranscriptJsonRead, NexusError> {
    let counters = transcript_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .counters_for(session);
    let metrics_before = counters.snapshot();
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            clear_transcript_stat_cache(session);
            return Ok(TranscriptJsonRead {
                values: Vec::new(),
                cursor: start_cursor.max(0),
                source: None,
                file_id: None,
                file_len: 0,
                reset: false,
                unchanged: false,
                display_complete: false,
                complete: false,
                read_metrics: counters.snapshot().saturating_sub(metrics_before),
            });
        }
        Err(e) => {
            return Err(NexusError::Internal(format!(
                "stat claude native bridge file {}: {e}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(NexusError::Internal(format!(
            "refusing non-regular claude transcript file {}",
            path.display()
        )));
    }
    let current_file_id = file_identity(&meta);
    let sys_id = TranscriptFileId::from_metadata(&meta);
    let file_len = meta.len();
    let modified = meta.modified().ok();
    let start_u64 = u64::try_from(start_cursor.max(0)).unwrap_or(0);
    let replaced_or_truncated =
        stored_file_id.is_some_and(|id| id != current_file_id) || file_len < start_u64;

    // A replaced or truncated transcript resyncs display to the new EOF so historical content is
    // not replayed, while returning the new OS handle so model reporting revokes authority.
    if replaced_or_truncated {
        let source = ClaudeTranscriptRead::open_tail_counted(
            path,
            file_len,
            0,
            Some(Arc::clone(&counters)),
        )
        .map_err(|e| {
            NexusError::Internal(format!(
                "read claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
        return Ok(transcript_reset_read(
            session,
            start_cursor,
            current_file_id,
            file_len,
            Some(source),
            counters.snapshot().saturating_sub(metrics_before),
        ));
    }

    let effective_start = start_u64;
    let model_needs_read = has_model_observer
        && match model_byte_floor {
            Some(floor) => floor < file_len,
            None => file_len > 0 && effective_start == 0,
        };
    let cached = transcript_stat_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get_for_path(session, path);

    let stat_matches = cached.as_ref().is_some_and(|entry| {
        entry.sys_id.is_reliable()
            && entry.sys_id == sys_id
            && entry.file_id == current_file_id
            && entry.file_len == file_len
            && entry.modified.is_some()
            && entry.modified == modified
            && entry.display_cursor == effective_start
            && entry.display_saw_eof
            && (effective_start == 0
                || entry
                    .edge_anchor
                    .as_ref()
                    .is_some_and(|(off, _, _)| *off == effective_start))
            && (entry.model_floor == model_byte_floor
                || !has_model_observer
                || (!model_needs_read && entry.model_saw_eof))
    });
    if stat_matches {
        return Ok(TranscriptJsonRead {
            values: Vec::new(),
            cursor: i64::try_from(effective_start).unwrap_or(start_cursor),
            source: None,
            file_id: Some(current_file_id),
            file_len,
            reset: false,
            unchanged: true,
            display_complete: effective_start >= file_len,
            complete: effective_start >= file_len
                && (!has_model_observer || model_byte_floor.is_none_or(|f| f >= file_len)),
            read_metrics: counters.snapshot().saturating_sub(metrics_before),
        });
    }

    // When stat changed (or modified is unavailable), verify O(1) 4 KiB edge samples if we have
    // an anchor at `effective_start` so same-inode prefix/tail rewrites fail closed immediately.
    let mut next_anchor: Option<(u64, Vec<u8>, Vec<u8>)> = cached.as_ref().and_then(|entry| {
        entry
            .edge_anchor
            .as_ref()
            .filter(|(off, _, _)| *off == effective_start)
            .cloned()
    });
    if let Some((anchor_off, ref prefix, ref boundary)) = next_anchor {
        let (file, fmeta) = open_regular_transcript_file(path, Some(&counters)).map_err(|e| {
            NexusError::Internal(format!(
                "open claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
        let (same_file_id, opened_file_id) =
            matches_stat_identity(&fmeta, &current_file_id, sys_id);
        if !same_file_id
            || !verify_edge_samples(&file, anchor_off, prefix, boundary, Some(&counters)).0
        {
            return Ok(transcript_reset_read(
                session,
                start_cursor,
                opened_file_id,
                fmeta.len(),
                None,
                counters.snapshot().saturating_sub(metrics_before),
            ));
        }
    }

    if effective_start >= file_len && !model_needs_read {
        if next_anchor.is_none() && effective_start > 0 {
            let (file, fmeta) =
                open_regular_transcript_file(path, Some(&counters)).map_err(|e| {
                    NexusError::Internal(format!(
                        "open claude native bridge file {}: {e}",
                        path.display()
                    ))
                })?;
            let (same_file_id, opened_file_id) =
                matches_stat_identity(&fmeta, &current_file_id, sys_id);
            if !same_file_id || fmeta.len() < effective_start {
                let reset_len = fmeta.len();
                let source = if !same_file_id {
                    Some(
                        ClaudeTranscriptRead::open_tail_counted(
                            path,
                            reset_len,
                            0,
                            Some(Arc::clone(&counters)),
                        )
                        .map_err(|e| {
                            NexusError::Internal(format!(
                                "read claude native bridge file {}: {e}",
                                path.display()
                            ))
                        })?,
                    )
                } else {
                    None
                };
                return Ok(transcript_reset_read(
                    session,
                    start_cursor,
                    opened_file_id,
                    reset_len,
                    source,
                    counters.snapshot().saturating_sub(metrics_before),
                ));
            }
            let Some((prefix, boundary)) =
                capture_edge_samples_from_file(&file, effective_start, Some(&counters)).map_err(
                    |e| {
                        NexusError::Internal(format!(
                            "read claude native bridge file {}: {e}",
                            path.display()
                        ))
                    },
                )?
            else {
                let reset_len = file.metadata().map_or(0, |m| m.len());
                return Ok(transcript_reset_read(
                    session,
                    start_cursor,
                    opened_file_id,
                    reset_len,
                    None,
                    counters.snapshot().saturating_sub(metrics_before),
                ));
            };
            next_anchor = Some((effective_start, prefix, boundary));
        }
        transcript_stat_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .record(
                session,
                TranscriptStatEntry {
                    path: path.to_path_buf(),
                    file_id: current_file_id.clone(),
                    sys_id,
                    file_len,
                    modified,
                    display_cursor: effective_start,
                    display_saw_eof: true,
                    model_floor: model_byte_floor,
                    model_saw_eof: true,
                    edge_anchor: next_anchor,
                },
            );
        return Ok(TranscriptJsonRead {
            values: Vec::new(),
            cursor: i64::try_from(file_len).unwrap_or(start_cursor),
            source: None,
            file_id: Some(current_file_id),
            file_len,
            reset: false,
            unchanged: true,
            display_complete: true,
            complete: true,
            read_metrics: counters.snapshot().saturating_sub(metrics_before),
        });
    }

    let display_needs_read = effective_start < file_len;
    let mut display_source: Option<ClaudeTranscriptRead> = None;
    let (mut values, mut consumed, mut display_complete) = (Vec::new(), 0usize, true);
    let mut display_saw_eof = !display_needs_read;
    if display_needs_read {
        let mut read = ClaudeTranscriptRead::open_tail_counted(
            path,
            effective_start,
            max_bytes,
            Some(Arc::clone(&counters)),
        )
        .map_err(|e| {
            NexusError::Internal(format!(
                "read claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
        let mut read_hit_eof = read
            .start_offset()
            .saturating_add(read.bytes().len() as u64)
            >= read.file_len();
        let (v, c, done) = parse_json_stream_bounded(read.bytes(), effective_start, max_records);
        values = v;
        consumed = c;
        display_complete = done;
        if values.is_empty()
            && !display_complete
            && read.bytes().len() >= max_bytes
            && max_bytes < MAX_SINGLE_RECORD_BYTES
        {
            read = ClaudeTranscriptRead::open_tail_counted(
                path,
                effective_start,
                MAX_SINGLE_RECORD_BYTES,
                Some(Arc::clone(&counters)),
            )
            .map_err(|e| {
                NexusError::Internal(format!(
                    "read claude native bridge file {}: {e}",
                    path.display()
                ))
            })?;
            read_hit_eof = read
                .start_offset()
                .saturating_add(read.bytes().len() as u64)
                >= read.file_len();
            let (v, c, done) = parse_json_stream_bounded(read.bytes(), effective_start, 1);
            values = v;
            consumed = c;
            display_complete = done && effective_start + consumed as u64 >= read.file_len();
            display_saw_eof = read_hit_eof && values.is_empty();
        } else {
            display_complete =
                display_complete && effective_start + consumed as u64 >= read.file_len();
            display_saw_eof = read_hit_eof && values.len() < max_records;
        }
        let read_meta = read.as_file().metadata().map_err(|e| {
            NexusError::Internal(format!(
                "stat claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
        let (same_read_file, read_file_id) =
            matches_stat_identity(&read_meta, &current_file_id, sys_id);
        if !same_read_file || read.file_len() < effective_start {
            let reset_len = read_meta.len();
            let source = if !same_read_file {
                Some(
                    ClaudeTranscriptRead::open_tail_counted(
                        path,
                        reset_len,
                        0,
                        Some(Arc::clone(&counters)),
                    )
                    .map_err(|e| {
                        NexusError::Internal(format!(
                            "read claude native bridge file {}: {e}",
                            path.display()
                        ))
                    })?,
                )
            } else {
                None
            };
            return Ok(transcript_reset_read(
                session,
                start_cursor,
                read_file_id,
                reset_len,
                source,
                counters.snapshot().saturating_sub(metrics_before),
            ));
        }
        let next_cursor = effective_start + consumed as u64;
        if let Some((ref mut off, ref mut prefix, ref mut boundary)) = next_anchor {
            if consumed > 0 {
                let committed = &read.bytes()[..consumed];
                update_edge_samples(prefix, boundary, *off, committed);
                *off = next_cursor;
            }
        } else if effective_start == 0 {
            if consumed > 0 {
                let committed = &read.bytes()[..consumed];
                let mut prefix = Vec::new();
                let mut boundary = Vec::new();
                update_edge_samples(&mut prefix, &mut boundary, 0, committed);
                next_anchor = Some((next_cursor, prefix, boundary));
            }
        } else if next_cursor > 0 {
            let Some((prefix, boundary)) =
                capture_edge_samples_from_file(read.as_file(), next_cursor, Some(&counters))
                    .map_err(|e| {
                        NexusError::Internal(format!(
                            "read claude native bridge file {}: {e}",
                            path.display()
                        ))
                    })?
            else {
                let reset_len = read.as_file().metadata().map_or(0, |m| m.len());
                return Ok(transcript_reset_read(
                    session,
                    start_cursor,
                    read_file_id,
                    reset_len,
                    None,
                    counters.snapshot().saturating_sub(metrics_before),
                ));
            };
            next_anchor = Some((next_cursor, prefix, boundary));
        }
        display_source = Some(read);
    }

    // Model scanning progresses independently from display so a lagging model floor can never pin
    // the display cursor at a bounded read-page boundary, while still reusing `display_source` in
    // the common steady state when both start at the same offset.
    let mut model_saw_eof = !has_model_observer;
    let (model_source, model_complete) = if !has_model_observer {
        (None, display_complete)
    } else if let Some(floor) = model_byte_floor {
        if floor >= file_len {
            model_saw_eof = true;
            (None, true)
        } else if display_source
            .as_ref()
            .is_some_and(|src| src.start_offset() <= floor && src.len() >= floor)
        {
            let src = display_source.take().unwrap();
            let done = src.scanned_end() >= src.file_len();
            model_saw_eof =
                src.start_offset().saturating_add(src.bytes().len() as u64) >= src.file_len();
            (Some(src), done)
        } else {
            let mut src = ClaudeTranscriptRead::open_tail_counted(
                path,
                floor,
                max_bytes,
                Some(Arc::clone(&counters)),
            )
            .map_err(|e| {
                NexusError::Internal(format!(
                    "read claude native bridge file {}: {e}",
                    path.display()
                ))
            })?;
            if src.scanned_end() <= floor
                && src.bytes().len() >= max_bytes
                && max_bytes < MAX_SINGLE_RECORD_BYTES
            {
                src = ClaudeTranscriptRead::open_tail_counted(
                    path,
                    floor,
                    MAX_SINGLE_RECORD_BYTES,
                    Some(Arc::clone(&counters)),
                )
                .map_err(|e| {
                    NexusError::Internal(format!(
                        "read claude native bridge file {}: {e}",
                        path.display()
                    ))
                })?;
            }
            let done = src.scanned_end() >= src.file_len();
            model_saw_eof =
                src.start_offset().saturating_add(src.bytes().len() as u64) >= src.file_len();
            (Some(src), done)
        }
    } else if let Some(src) = display_source.take() {
        model_saw_eof =
            src.start_offset().saturating_add(src.bytes().len() as u64) >= src.file_len();
        (Some(src), display_complete)
    } else if model_needs_read {
        let src = ClaudeTranscriptRead::open_tail_counted(
            path,
            0,
            max_bytes,
            Some(Arc::clone(&counters)),
        )
        .map_err(|e| {
            NexusError::Internal(format!(
                "read claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
        let done = src.scanned_end() >= src.file_len();
        model_saw_eof =
            src.start_offset().saturating_add(src.bytes().len() as u64) >= src.file_len();
        (Some(src), done)
    } else {
        model_saw_eof = true;
        (None, display_complete)
    };

    let next_display_cursor = effective_start + consumed as u64;
    if next_anchor.is_none() && next_display_cursor > 0 {
        if let Some(ref src) = model_source {
            if let Ok(src_meta) = src.as_file().metadata() {
                let (same_src, _) = matches_stat_identity(&src_meta, &current_file_id, sys_id);
                if same_src {
                    if let Ok(Some((prefix, boundary))) = capture_edge_samples_from_file(
                        src.as_file(),
                        next_display_cursor,
                        Some(&counters),
                    ) {
                        next_anchor = Some((next_display_cursor, prefix, boundary));
                    }
                }
            }
        }
    }
    if next_display_cursor == 0 || next_anchor.is_some() {
        transcript_stat_registry()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .record(
                session,
                TranscriptStatEntry {
                    path: path.to_path_buf(),
                    file_id: current_file_id.clone(),
                    sys_id,
                    file_len,
                    modified,
                    display_cursor: next_display_cursor,
                    display_saw_eof,
                    model_floor: model_byte_floor,
                    model_saw_eof,
                    edge_anchor: next_anchor,
                },
            );
    }

    Ok(TranscriptJsonRead {
        values,
        cursor: i64::try_from(next_display_cursor).unwrap_or(start_cursor),
        source: model_source,
        file_id: Some(current_file_id),
        file_len,
        reset: false,
        unchanged: false,
        display_complete,
        complete: display_complete && model_complete,
        read_metrics: counters.snapshot().saturating_sub(metrics_before),
    })
}

/// Bounded tail scan of `hooks.jsonl` used only during missing-transcript repair or disowned-batch
/// recovery so large historical hook logs are never read in full.
fn read_json_values_tail_scan(path: &Path) -> Result<Vec<Value>, NexusError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(NexusError::Internal(format!(
                "stat claude native bridge file {}: {e}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Ok(Vec::new());
    }
    let file_len = meta.len();
    let window = MAX_SINGLE_RECORD_BYTES as u64;
    let start = file_len.saturating_sub(window);
    let bytes = read_bounded_slice(path, start, MAX_SINGLE_RECORD_BYTES)?;
    let slice = if start > 0 {
        match bytes.iter().position(|&b| b == b'\n') {
            Some(nl) => &bytes[nl + 1..],
            None => &bytes[..],
        }
    } else {
        &bytes[..]
    };
    let (values, _, _) = parse_json_stream_bounded(slice, start, usize::MAX);
    Ok(values.into_iter().map(|(v, _)| v).collect())
}

fn read_bounded_slice(path: &Path, start: u64, max_bytes: usize) -> Result<Vec<u8>, NexusError> {
    use std::io::{Read, Seek, SeekFrom};
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path).map_err(|e| {
        NexusError::Internal(format!(
            "open claude native bridge file {}: {e}",
            path.display()
        ))
    })?;
    if start > 0 {
        file.seek(SeekFrom::Start(start)).map_err(|e| {
            NexusError::Internal(format!(
                "seek claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
    }
    let mut buf = Vec::new();
    file.take(max_bytes as u64)
        .read_to_end(&mut buf)
        .map_err(|e| {
            NexusError::Internal(format!(
                "read claude native bridge file {}: {e}",
                path.display()
            ))
        })?;
    Ok(buf)
}

fn parse_json_stream_bounded(
    slice: &[u8],
    base_offset: u64,
    max_records: usize,
) -> (Vec<(Value, u64)>, usize, bool) {
    let (spans, consumed, complete) =
        parse_json_stream_bounded_with_spans(slice, base_offset, max_records);
    let values = spans
        .into_iter()
        .map(|(value, _, end_offset)| (value, end_offset))
        .collect();
    (values, consumed, complete)
}

fn parse_json_stream_bounded_with_spans(
    slice: &[u8],
    base_offset: u64,
    max_records: usize,
) -> (Vec<(Value, u64, u64)>, usize, bool) {
    let mut values = Vec::new();
    let mut consumed = 0usize;
    let mut subslice_base = 0usize;
    let mut stream = serde_json::Deserializer::from_slice(slice).into_iter::<Value>();
    while values.len() < max_records {
        let mut record_start = consumed;
        while record_start < slice.len() && slice[record_start].is_ascii_whitespace() {
            record_start += 1;
        }
        let Some(item) = stream.next() else {
            while consumed < slice.len() && slice[consumed].is_ascii_whitespace() {
                consumed += 1;
            }
            return (values, consumed, true);
        };
        match item {
            Ok(value) => {
                consumed = subslice_base + stream.byte_offset();
                values.push((
                    value,
                    base_offset + record_start as u64,
                    base_offset + consumed as u64,
                ));
            }
            Err(error) if error.is_eof() => {
                return (values, consumed, false);
            }
            Err(_) => {
                if let Some(nl) = slice[consumed..].iter().position(|&b| b == b'\n') {
                    consumed += nl + 1;
                    subslice_base = consumed;
                    stream = serde_json::Deserializer::from_slice(&slice[subslice_base..])
                        .into_iter::<Value>();
                } else {
                    return (values, consumed, false);
                }
            }
        }
    }
    while consumed < slice.len() && slice[consumed].is_ascii_whitespace() {
        consumed += 1;
    }
    (values, consumed, consumed >= slice.len())
}

fn file_end_offset_and_id(path: &Path) -> Result<(i64, Option<String>), NexusError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok((
            i64::try_from(meta.len()).unwrap_or(i64::MAX),
            Some(file_identity(&meta)),
        )),
        Ok(_) => Ok((0, None)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((0, None)),
        Err(e) => Err(NexusError::Internal(format!(
            "stat claude file {}: {e}",
            path.display()
        ))),
    }
}

/// Stable file identity used to detect inode replacement across forwarder passes.
pub fn file_identity(meta: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        format!("generic:{:?}", meta.created().ok())
    }
}

/// The transcript path currently defaults inside the bridge directory.
pub fn default_transcript_path(paths: &ClaudeNativeBridgePaths) -> PathBuf {
    paths.bridge_dir.join("transcript.jsonl")
}

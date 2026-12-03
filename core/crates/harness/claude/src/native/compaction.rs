//! Keyed Claude compaction episodes (T-395).
//!
//! Claude reports a compaction in two places that this forwarder reads separately: the bridge's
//! `PreCompact` hook (in `hooks.jsonl`) when it starts, and a transcript `compact_boundary` record
//! (`compactMetadata`) when it finishes. The forwarder reads hooks and transcript records in
//! separate batches. A complete hook read supplies the time sampled just before opening the log
//! as its horizon. Capped or partial reads supply no horizon. [`settle`] only considers timed
//! completions strictly before that horizon. It places them between hooks in file order. A tie
//! with a hook drops the completion. If hook timing is unknown, exactly one episode must be a
//! candidate.
//!
//! `compaction-active.json` in the runtime's bridge directory holds the open episode and up to 32
//! pending completions across passes and daemon restarts. While transcript records are unread
//! or pending, it also keeps the episode open before the first such pass and up to 64 subsequent
//! hooks. Backlogged and retried completions use these historical gaps and current hooks, and
//! can settle only an episode still open at a unique gap. The pass that drains the transcript
//! uses the trail before releasing it. Missing or saturated history suppresses transcript
//! completions until verified catch-up. Rebind discards pending completions and coverage state.
//! Completion list overflow evicts the oldest entries and clears any open episode. Untimed
//! completions are dropped, and the next prompt, Stop / StopFailure, or a new start can clear
//! an unfinished episode.
//!
//! A `/compact` that Claude refuses (it fires `PreCompact`, then prints "Not enough messages to
//! compact." as a transcript `local_command` record and writes no boundary) is cleared by that
//! output, which the `cleared` event carries as `detail` so Lens can show why.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nexus_contracts::AgentUpdateKind;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::native::codec::ClaudeNativeEvent;
use crate::native::transcript::{CompactionMarker, CompactionPhase};

/// `source` carried on every Claude episode (what Lens correlates start and end by).
pub const CLAUDE_COMPACTION_SOURCE: &str = "claude-hook";

const ACTIVE_FILE: &str = "compaction-active.json";
const MAX_PENDING_COMPLETIONS: usize = 32;
const MAX_TRAIL_HOOKS: usize = 64;

/// One hook-ordered compaction signal.
#[derive(Debug, Clone)]
pub enum HookCompactionSignal {
    /// `PreCompact`: an episode starts.
    Start {
        trigger: Option<String>,
        at: Option<u64>,
    },
    /// The next prompt, Stop / StopFailure: any episode still open without an end is over.
    Clear { at: Option<u64> },
    /// An end read from the hook log (e.g. a legacy `PostCompact`).
    End {
        marker: CompactionMarker,
        at: Option<u64>,
    },
}

impl HookCompactionSignal {
    fn at(&self) -> Option<u64> {
        match self {
            Self::Start { at, .. } | Self::Clear { at } | Self::End { at, .. } => *at,
        }
    }
}

/// One transcript-ordered compaction completion or refusal.
#[derive(Debug)]
pub enum TranscriptCompactionSignal {
    End(CompactionMarker),
    Output {
        detail: Option<String>,
        at_ms: Option<u64>,
    },
}

impl TranscriptCompactionSignal {
    fn at_ms(&self) -> Option<u64> {
        match self {
            Self::End(marker) => marker.at_ms,
            Self::Output { at_ms, .. } => *at_ms,
        }
    }

    fn to_json(&self) -> Value {
        match self {
            Self::End(marker) => json!({
                "kind": "end",
                "at_ms": marker.at_ms,
                "trigger": marker.trigger,
                "preTokens": marker.pre_tokens,
                "postTokens": marker.post_tokens,
                "durationMs": marker.duration_ms,
            }),
            Self::Output { detail, at_ms } => json!({
                "kind": "output",
                "at_ms": at_ms,
                "detail": detail,
            }),
        }
    }

    fn from_json(value: &Value) -> Option<Self> {
        let at_ms = Some(value.get("at_ms")?.as_u64()?);
        let string = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
        let number = |key: &str| value.get(key).and_then(Value::as_u64);
        match value.get("kind")?.as_str()? {
            "end" => Some(Self::End(CompactionMarker {
                phase: CompactionPhase::Boundary,
                trigger: string("trigger"),
                custom_instructions: None,
                summary: None,
                pre_tokens: number("preTokens"),
                post_tokens: number("postTokens"),
                duration_ms: number("durationMs"),
                at_ms,
            })),
            "output" => Some(Self::Output {
                detail: string("detail"),
                at_ms,
            }),
            _ => None,
        }
    }
}

/// Compaction signals collected during one forwarder pass.
#[derive(Debug, Default)]
pub struct CompactionSignals {
    /// Hook signals, in hook order.
    pub hook: Vec<HookCompactionSignal>,
    /// Ends and slash-command outputs interleaved in transcript order.
    pub transcript: Vec<TranscriptCompactionSignal>,
    /// Exclusive cutoff for transcript completions, available only after a complete hook read.
    pub hook_horizon_ms: Option<u64>,
    /// The transcript read reached EOF without leaving a partial record unread.
    pub transcript_complete: bool,
    /// The read found records beyond the prior cursor. Used to recover unversioned sidecars.
    pub transcript_had_records: bool,
    /// The transcript was rebound to another Claude session: clear the episode and coverage state.
    pub rebound: bool,
}

impl CompactionSignals {
    /// Whether the pass has no new records or rebind. A horizon alone can retry pending records.
    pub fn is_empty(&self) -> bool {
        self.hook.is_empty() && self.transcript.is_empty() && !self.rebound
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Active {
    operation_id: String,
    trigger: Option<String>,
    started_at: u64,
    native_started_at: Option<u64>,
}

impl Active {
    fn to_json(&self) -> Value {
        json!({
            "operationId": self.operation_id,
            "trigger": self.trigger,
            "startedAt": self.started_at,
            "nativeStartedAt": self.native_started_at,
        })
    }

    fn from_json(value: &Value) -> Option<Self> {
        Some(Self {
            operation_id: value.get("operationId")?.as_str()?.to_string(),
            trigger: value
                .get("trigger")
                .and_then(Value::as_str)
                .map(str::to_string),
            started_at: value.get("startedAt").and_then(Value::as_u64).unwrap_or(0),
            native_started_at: value.get("nativeStartedAt").and_then(Value::as_u64),
        })
    }
}

struct EpisodeStart {
    operation_id: String,
    at: Option<u64>,
}

impl From<&Active> for EpisodeStart {
    fn from(active: &Active) -> Self {
        Self {
            operation_id: active.operation_id.clone(),
            at: active.native_started_at,
        }
    }
}

enum AppliedHook {
    Start(EpisodeStart),
    Clear(Option<u64>),
    End(Option<u64>),
}

impl AppliedHook {
    fn at(&self) -> Option<u64> {
        match self {
            Self::Start(start) => start.at,
            Self::Clear(at) | Self::End(at) => *at,
        }
    }

    fn to_json(&self) -> Value {
        match self {
            Self::Start(start) => json!({
                "kind": "start", "operationId": start.operation_id, "at": start.at,
            }),
            Self::Clear(at) => json!({"kind": "clear", "at": at}),
            Self::End(at) => json!({"kind": "end", "at": at}),
        }
    }

    fn from_json(value: &Value) -> Option<Self> {
        let at = optional_time(value.get("at")?)?;
        match value.get("kind")?.as_str()? {
            "start" => Some(Self::Start(EpisodeStart {
                operation_id: value.get("operationId")?.as_str()?.to_owned(),
                at,
            })),
            "clear" => Some(Self::Clear(at)),
            "end" => Some(Self::End(at)),
            _ => None,
        }
    }
}

fn optional_time(value: &Value) -> Option<Option<u64>> {
    if value.is_null() {
        Some(None)
    } else {
        value.as_u64().map(Some)
    }
}

struct HookTrail {
    initial: Option<EpisodeStart>,
    hooks: Vec<AppliedHook>,
}

impl HookTrail {
    fn new(active: Option<&Active>) -> Self {
        Self {
            initial: active.map(EpisodeStart::from),
            hooks: Vec::new(),
        }
    }

    fn episode_at(&self, gap: usize) -> Option<&EpisodeStart> {
        match gap.checked_sub(1) {
            None => self.initial.as_ref(),
            Some(index) => match &self.hooks[index] {
                AppliedHook::Start(start) => Some(start),
                AppliedHook::Clear(_) | AppliedHook::End(_) => None,
            },
        }
    }

    fn to_json(&self) -> Value {
        let initial = self
            .initial
            .as_ref()
            .map(|start| json!({"operationId": start.operation_id, "nativeStartedAt": start.at}));
        let hooks: Vec<_> = self.hooks.iter().map(AppliedHook::to_json).collect();
        json!({"initial": initial, "hooks": hooks})
    }

    fn from_json(value: &Value, active: Option<&Active>) -> Option<Self> {
        let initial = value.get("initial")?;
        let initial = if initial.is_null() {
            None
        } else {
            Some(EpisodeStart {
                operation_id: initial.get("operationId")?.as_str()?.to_owned(),
                at: optional_time(initial.get("nativeStartedAt")?)?,
            })
        };
        let hooks = value.get("hooks")?.as_array()?;
        if hooks.len() > MAX_TRAIL_HOOKS {
            return None;
        }
        let hooks = hooks
            .iter()
            .map(AppliedHook::from_json)
            .collect::<Option<Vec<_>>>()?;
        let trail = Self { initial, hooks };
        if active.is_some() && !trail.matches_open(active) {
            return None;
        }
        Some(trail)
    }

    fn matches_open(&self, active: Option<&Active>) -> bool {
        self.episode_at(self.hooks.len())
            .zip(active)
            .is_some_and(|(start, active)| {
                start.operation_id == active.operation_id && start.at == active.native_started_at
            })
    }
}

fn active_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(ACTIVE_FILE)
}

#[derive(Default)]
struct StoredCompaction {
    active: Option<Active>,
    pending: Vec<TranscriptCompactionSignal>,
    trail: Option<HookTrail>,
    // A backlog keeps its trail until both the transcript and pending completions drain.
    transcript_backlog: bool,
    coverage_unknown: bool,
    drop_completions: bool,
}

fn load(bridge_dir: &Path) -> StoredCompaction {
    let invalid = || StoredCompaction {
        drop_completions: true,
        ..StoredCompaction::default()
    };
    let value = match std::fs::read_to_string(active_path(bridge_dir)) {
        Ok(text) => match serde_json::from_str::<Value>(&text) {
            Ok(value) if value.is_object() => value,
            _ => return invalid(),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return StoredCompaction::default();
        }
        Err(_) => return invalid(),
    };
    let backlog = value.get("transcriptBacklog");
    let mut state = StoredCompaction {
        active: Active::from_json(&value),
        transcript_backlog: backlog.and_then(Value::as_bool) == Some(true),
        coverage_unknown: backlog.is_none(),
        ..StoredCompaction::default()
    };
    if backlog.is_some_and(|flag| !flag.is_boolean())
        || value
            .get("dropCompletions")
            .is_some_and(|flag| flag.as_bool() != Some(false))
    {
        state.drop_completions = true;
        return state;
    }
    let pending = match value.get("pending") {
        None => Some(Vec::new()),
        Some(entries) => entries
            .as_array()
            .filter(|entries| !entries.is_empty() && entries.len() <= MAX_PENDING_COMPLETIONS)
            .and_then(|entries| {
                entries
                    .iter()
                    .map(TranscriptCompactionSignal::from_json)
                    .collect()
            }),
    };
    let trail = value
        .get("hookTrail")
        .and_then(|trail| HookTrail::from_json(trail, state.active.as_ref()));
    if let Some(pending) = pending {
        if (state.transcript_backlog || !pending.is_empty()) == trail.is_some()
            && value.get("hookTrail").is_some() == trail.is_some()
        {
            state.pending = pending;
            state.trail = trail;
            return state;
        }
    }
    // Keep the open episode when coverage cannot be reconstructed from the sidecar.
    state.drop_completions = true;
    state
}

fn store(
    bridge_dir: &Path,
    active: Option<&Active>,
    pending: &[TranscriptCompactionSignal],
    trail: Option<&HookTrail>,
    transcript_backlog: bool,
    drop_completions: bool,
) {
    let path = active_path(bridge_dir);
    if active.is_none() && pending.is_empty() && trail.is_none() && !drop_completions {
        let _ = std::fs::remove_file(&path);
        return;
    }

    let mut value = active.map(Active::to_json).unwrap_or_else(|| json!({}));
    value["transcriptBacklog"] = json!(transcript_backlog);
    if drop_completions {
        value["dropCompletions"] = json!(true);
    }
    if !pending.is_empty() {
        value["pending"] = Value::Array(
            pending
                .iter()
                .map(TranscriptCompactionSignal::to_json)
                .collect(),
        );
    }
    if let Some(trail) = trail {
        value["hookTrail"] = trail.to_json();
    }
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, value.to_string()).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn new_operation_id(runtime_id: &str) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let digest = Sha256::digest(format!("{runtime_id}:{nanos}:{seq}").as_bytes());
    let hex: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("cc-{hex}")
}

fn event(data: Map<String, Value>) -> ClaudeNativeEvent {
    ClaudeNativeEvent {
        kind: AgentUpdateKind::Compaction,
        data: Value::Object(data),
    }
}

fn base(active: &Active, phase: &str) -> Map<String, Value> {
    let mut data = Map::new();
    data.insert("operationId".into(), json!(active.operation_id));
    data.insert("phase".into(), json!(phase));
    data.insert("source".into(), json!(CLAUDE_COMPACTION_SOURCE));
    if let Some(trigger) = active
        .trigger
        .as_deref()
        .filter(|t| matches!(*t, "auto" | "manual"))
    {
        data.insert("trigger".into(), json!(trigger));
    }
    data.insert("startedAt".into(), json!(active.started_at));
    data
}

fn started(active: &Active) -> ClaudeNativeEvent {
    event(base(active, "started"))
}

fn ended(active: &Active, end: &CompactionMarker) -> ClaudeNativeEvent {
    let mut data = base(active, "ended");
    if active.trigger.is_none() {
        if let Some(trigger) = end
            .trigger
            .as_deref()
            .filter(|t| matches!(*t, "auto" | "manual"))
        {
            data.insert("trigger".into(), json!(trigger));
        }
    }
    let ended_at = end.at_ms.unwrap_or_else(now_ms);
    data.insert("endedAt".into(), json!(ended_at));
    let duration = end
        .duration_ms
        .unwrap_or_else(|| ended_at.saturating_sub(active.started_at));
    data.insert("durationMs".into(), json!(duration));
    if let Some(pre) = end.pre_tokens {
        data.insert("preTokens".into(), json!(pre));
    }
    if let Some(post) = end.post_tokens {
        data.insert("postTokens".into(), json!(post));
    }
    event(data)
}

fn cleared(active: &Active, detail: Option<String>) -> ClaudeNativeEvent {
    let mut data = base(active, "cleared");
    data.insert("endedAt".into(), json!(now_ms()));
    if let Some(detail) = detail.filter(|d| !d.trim().is_empty()) {
        data.insert("detail".into(), json!(detail));
    }
    event(data)
}

fn apply_hook(
    signal: &HookCompactionSignal,
    runtime_id: &str,
    active: &mut Option<Active>,
    out: &mut Vec<ClaudeNativeEvent>,
) {
    if let Some(open) = active.take() {
        out.push(match signal {
            HookCompactionSignal::End { marker, .. } => ended(&open, marker),
            _ => cleared(&open, None),
        });
    }
    if let HookCompactionSignal::Start { trigger, at } = signal {
        let open = Active {
            operation_id: new_operation_id(runtime_id),
            trigger: trigger.clone(),
            started_at: at.unwrap_or_else(now_ms),
            native_started_at: *at,
        };
        out.push(started(&open));
        *active = Some(open);
    }
}

fn apply_hooks(
    signals: &[HookCompactionSignal],
    runtime_id: &str,
    active: &mut Option<Active>,
    out: &mut Vec<ClaudeNativeEvent>,
    mut trail: Option<&mut HookTrail>,
) {
    for signal in signals {
        apply_hook(signal, runtime_id, active, out);
        if let Some(trail) = trail.as_deref_mut() {
            trail.hooks.push(match signal {
                HookCompactionSignal::Start { .. } => AppliedHook::Start(EpisodeStart::from(
                    active.as_ref().expect("start opens an episode"),
                )),
                HookCompactionSignal::Clear { at } => AppliedHook::Clear(*at),
                HookCompactionSignal::End { at, .. } => AppliedHook::End(*at),
            });
        }
    }
}

/// A gap is the number of preceding hooks. Known earlier and later hooks bound the possible
/// gaps even when other hooks have no timestamp. A tie leaves that hook on either side of the
/// record and prevents attribution.
struct TranscriptPlacement {
    first_gap: usize,
    last_gap: usize,
    tied: bool,
}

impl TranscriptPlacement {
    fn unique_gap(&self, mut opens_episode: impl FnMut(usize) -> bool) -> Option<usize> {
        if self.tied {
            return None;
        }
        let mut candidates = (self.first_gap..=self.last_gap).filter(|&gap| opens_episode(gap));
        candidates.next().filter(|_| candidates.next().is_none())
    }
}

fn placement_at(
    applied: &[AppliedHook],
    remaining: &[HookCompactionSignal],
    at: u64,
) -> TranscriptPlacement {
    use std::cmp::Ordering::{Equal, Greater, Less};

    let mut placement = TranscriptPlacement {
        first_gap: 0,
        last_gap: applied.len() + remaining.len(),
        tied: false,
    };
    let hook_times = applied
        .iter()
        .map(AppliedHook::at)
        .chain(remaining.iter().map(HookCompactionSignal::at));
    for (index, hook_at) in hook_times.enumerate() {
        match hook_at.map(|hook_at| hook_at.cmp(&at)) {
            Some(Less) => placement.first_gap = index + 1,
            Some(Greater) => placement.last_gap = placement.last_gap.min(index),
            Some(Equal) => placement.tied = true,
            None => {}
        }
    }
    placement
}

impl HookTrail {
    /// Return gap offsets relative to the next unapplied hook. Earlier episodes still count
    /// towards ambiguity, even if their terminal event has already been emitted.
    fn place_completion(
        &self,
        remaining_hooks: &[HookCompactionSignal],
        active: Option<&Active>,
        at: u64,
    ) -> Option<(usize, Option<usize>)> {
        let placement = placement_at(&self.hooks, remaining_hooks, at);
        let initial_start = self.initial.as_ref().and_then(|start| start.at);
        if placement.first_gap > placement.last_gap
            || initial_start.is_some_and(|start| at <= start)
        {
            return None;
        }
        let applied = self.hooks.len();
        let target = placement.unique_gap(|gap| {
            if gap <= applied {
                self.episode_at(gap).is_some()
            } else {
                matches!(
                    &remaining_hooks[gap - applied - 1],
                    HookCompactionSignal::Start { .. }
                )
            }
        });
        let target = target
            .filter(|&gap| gap > applied || (gap == applied && self.matches_open(active)))
            .map(|gap| gap.saturating_sub(applied));
        Some((placement.first_gap.saturating_sub(applied), target))
    }
}

/// Order one pass's signals against the stored open episode and return the keyed events to emit.
pub fn settle(
    bridge_dir: &Path,
    runtime_id: &str,
    signals: CompactionSignals,
) -> Vec<ClaudeNativeEvent> {
    let no_signals = signals.is_empty();
    let StoredCompaction {
        mut active,
        mut pending,
        mut trail,
        transcript_backlog: mut was_backlogged,
        coverage_unknown,
        mut drop_completions,
    } = load(bridge_dir);
    let mut out = Vec::new();
    let unread_transcript = !signals.transcript_complete;
    // An older sidecar cannot prove that the previous pass read these records' predecessors.
    drop_completions |= coverage_unknown && (unread_transcript || signals.transcript_had_records);
    if signals.rebound {
        pending.clear();
        trail = None;
        was_backlogged = false;
        drop_completions = false;
        if let Some(open) = active.take() {
            out.push(cleared(&open, None));
        }
    }

    let mut eligible = Vec::new();
    let mut deferred = Vec::new();
    if !drop_completions {
        let pending = pending.into_iter().map(|record| (record, true));
        let new = signals.transcript.into_iter().map(|record| (record, false));
        for (record, was_pending) in pending.chain(new) {
            let Some(at) = record.at_ms() else {
                continue;
            };
            if signals.hook_horizon_ms.is_some_and(|horizon| at < horizon) {
                eligible.push((record, at, was_pending));
            } else {
                deferred.push(record);
            }
        }
    }
    let keep_trail = unread_transcript || !deferred.is_empty();
    let backlog_retained = (was_backlogged || unread_transcript) && keep_trail;
    if no_signals
        && eligible.is_empty()
        && !drop_completions
        && !coverage_unknown
        && was_backlogged == backlog_retained
    {
        return out;
    }

    if drop_completions {
        trail = None;
    } else if keep_trail {
        trail.get_or_insert_with(|| HookTrail::new(active.as_ref()));
    }
    // A trail that carries into the next pass must cover every hook applied in this one.
    let mut saturated = keep_trail
        && trail
            .as_ref()
            .is_some_and(|trail| trail.hooks.len() + signals.hook.len() > MAX_TRAIL_HOOKS);
    if saturated {
        eligible.clear();
        deferred.clear();
        trail = None;
    }

    let initial_start = active.as_ref().and_then(|open| open.native_started_at);
    let overflow = deferred.len().saturating_sub(MAX_PENDING_COMPLETIONS);
    if overflow > 0 {
        drop(deferred.drain(..overflow));
        if let Some(open) = active.take() {
            out.push(cleared(&open, None));
        }
    }

    let mut next_hook = 0;
    for (record, at, was_pending) in eligible {
        if !was_pending && !was_backlogged && !keep_trail {
            // The previous transcript read reached EOF and this pass has finished the retries.
            // Fresh records can use the current episode and hooks in this pending-only case.
            trail = None;
        }
        let (first_gap, target_gap) = if let Some(trail) = trail.as_ref() {
            let Some((first_gap, target_gap)) =
                trail.place_completion(&signals.hook[next_hook..], active.as_ref(), at)
            else {
                continue;
            };
            // A draining pass may settle a completion before later hooks fill the trail.
            if trail.hooks.len() + target_gap.unwrap_or(first_gap) > MAX_TRAIL_HOOKS {
                saturated = true;
                break;
            }
            (next_hook + first_gap, target_gap.map(|gap| next_hook + gap))
        } else {
            let mut placement = placement_at(&[], &signals.hook, at);
            placement.first_gap = placement.first_gap.max(next_hook);
            if placement.first_gap > placement.last_gap
                || initial_start.is_some_and(|start| at <= start)
            {
                continue;
            }
            // After the current gap, only a Start opens an episode. A Clear or hook end rules
            // out the episode that preceded it for every subsequent gap.
            let target_gap = placement.unique_gap(|gap| {
                if gap == next_hook {
                    active.is_some()
                } else {
                    matches!(&signals.hook[gap - 1], HookCompactionSignal::Start { .. })
                }
            });
            (placement.first_gap, target_gap)
        };
        let gap = target_gap.unwrap_or(first_gap);
        apply_hooks(
            &signals.hook[next_hook..gap],
            runtime_id,
            &mut active,
            &mut out,
            trail.as_mut(),
        );
        next_hook = gap;
        if target_gap.is_some() {
            if let Some(open) = active.take() {
                out.push(match record {
                    TranscriptCompactionSignal::End(marker) => ended(&open, &marker),
                    TranscriptCompactionSignal::Output { detail, .. } => cleared(&open, detail),
                });
            }
        }
    }
    if !keep_trail || saturated {
        trail = None;
    }
    apply_hooks(
        &signals.hook[next_hook..],
        runtime_id,
        &mut active,
        &mut out,
        trail.as_mut(),
    );
    store(
        bridge_dir,
        active.as_ref(),
        &deferred,
        trail.as_ref(),
        unread_transcript || (backlog_retained && !saturated),
        saturated || (drop_completions && unread_transcript),
    );
    out
}

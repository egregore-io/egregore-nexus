//! Keyed agy (Antigravity) compaction episodes (T-395).
//!
//! agy exposes no compaction hook. A typed `/compact [message]` shows as a `PreInvocation` hook
//! record (`lastUserInput` `/compact…`, `initialNumSteps` N), and agy writes one transcript
//! `CHECKPOINT` record ("Resuming from a compaction", `step_index` N) when the summary exists, for
//! both manual and automatic compaction. Esc or a killed process writes no checkpoint.
//!
//! The `operationId` is `agy-<conversationId>-<N>`, the same on both sides. A small
//! `compaction-active.json` in the bridge directory remembers an open manual episode, so a
//! checkpoint with no open episode is known to be automatic (started and ended are emitted
//! together). No wall-clock ceiling: an open episode with no checkpoint is cleared by the next
//! `PreInvocation` or a terminal (`fullyIdle`) `Stop` (neutral `cleared`, never a failure).

use std::path::{Path, PathBuf};

use nexus_contracts::AgentUpdateKind;
use serde_json::{json, Map, Value};

use crate::native::codec::AntigravityNativeEvent;
use crate::native::transcript::{AntigravityHookRecord, AntigravityTranscriptRecord};

/// `source` carried on every agy episode.
pub const AGY_COMPACTION_SOURCE: &str = "agy-native";
const ACTIVE_FILE: &str = "compaction-active.json";

#[derive(Debug, Clone)]
enum HookSignal {
    Start { steps: u64 },
    Clear,
}

#[derive(Debug, Clone)]
struct Checkpoint {
    step: u64,
    created_at_ms: Option<u64>,
    input_tokens: Option<u64>,
    summary: Option<String>,
}

#[derive(Debug, Clone)]
struct Active {
    steps: u64,
    started_at: u64,
}

fn active_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(ACTIVE_FILE)
}

fn load(bridge_dir: &Path) -> Option<Active> {
    let value: Value =
        serde_json::from_str(&std::fs::read_to_string(active_path(bridge_dir)).ok()?).ok()?;
    Some(Active {
        steps: value.get("steps")?.as_u64()?,
        started_at: value.get("startedAt").and_then(Value::as_u64).unwrap_or(0),
    })
}

fn store(bridge_dir: &Path, active: Option<&Active>) {
    let path = active_path(bridge_dir);
    match active {
        Some(active) => {
            let tmp = path.with_extension("json.tmp");
            let body = json!({ "steps": active.steps, "startedAt": active.started_at }).to_string();
            if std::fs::write(&tmp, body).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
        }
        None => {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn parse_ms(ts: &str) -> Option<u64> {
    time::OffsetDateTime::parse(ts, &time::format_description::well_known::Rfc3339)
        .ok()
        .map(|at| (at.unix_timestamp_nanos() / 1_000_000) as u64)
}

/// `/compact` or `/compact <message>` (trimmed), as typed.
pub fn is_compact_input(input: &str) -> bool {
    let input = input.trim();
    input == "/compact" || input.starts_with("/compact ")
}

fn op_id(conversation_id: &str, steps: u64) -> String {
    format!("agy-{conversation_id}-{steps}")
}

fn event(
    conversation_id: &str,
    steps: u64,
    phase: &str,
    trigger: &str,
    started_at: u64,
    extra: impl FnOnce(&mut Map<String, Value>),
) -> AntigravityNativeEvent {
    let mut data = Map::new();
    data.insert("operationId".into(), json!(op_id(conversation_id, steps)));
    data.insert("phase".into(), json!(phase));
    data.insert("source".into(), json!(AGY_COMPACTION_SOURCE));
    data.insert("trigger".into(), json!(trigger));
    data.insert("startedAt".into(), json!(started_at));
    extra(&mut data);
    AntigravityNativeEvent {
        kind: AgentUpdateKind::Compaction,
        data: Value::Object(data),
    }
}

fn ended(
    conversation_id: &str,
    active: &Active,
    trigger: &str,
    checkpoint: &Checkpoint,
) -> AntigravityNativeEvent {
    event(
        conversation_id,
        active.steps,
        "ended",
        trigger,
        active.started_at,
        |data| {
            data.insert("endedAt".into(), json!(now_ms()));
            if let Some(pre) = checkpoint.input_tokens {
                data.insert("preTokens".into(), json!(pre));
            }
            if let Some(summary) = checkpoint
                .summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                data.insert("summary".into(), json!(summary));
            }
        },
    )
}

fn cleared(conversation_id: &str, active: &Active) -> AntigravityNativeEvent {
    event(
        conversation_id,
        active.steps,
        "cleared",
        "manual",
        active.started_at,
        |data| {
            data.insert("endedAt".into(), json!(now_ms()));
        },
    )
}

/// Order one pass's agy compaction signals against the stored open episode; return the keyed
/// events to emit. `hooks` are this pass's root hook records in order; `transcript` its records.
pub fn settle(
    bridge_dir: &Path,
    conversation_id: Option<&str>,
    hooks: &[&AntigravityHookRecord],
    transcript: &[AntigravityTranscriptRecord],
) -> Vec<AntigravityNativeEvent> {
    let Some(conversation_id) = conversation_id.filter(|id| !id.is_empty()) else {
        return Vec::new();
    };
    let signals: Vec<HookSignal> = hooks
        .iter()
        .filter_map(|record| {
            if record.is_turn_start() {
                let compact = record
                    .last_user_input
                    .as_deref()
                    .is_some_and(is_compact_input);
                return Some(match (compact, record.initial_num_steps) {
                    (true, Some(steps)) => HookSignal::Start { steps },
                    _ => HookSignal::Clear,
                });
            }
            record.is_terminal_stop().then_some(HookSignal::Clear)
        })
        .collect();
    let mut checkpoints: Vec<Checkpoint> = transcript
        .iter()
        .filter(|record| record.record_type.as_deref() == Some("CHECKPOINT"))
        .filter_map(|record| {
            Some(Checkpoint {
                step: record.step_index?,
                created_at_ms: record.created_at.as_deref().and_then(parse_ms),
                input_tokens: record.input_tokens,
                summary: record.compaction_summary.clone(),
            })
        })
        .collect();
    if signals.is_empty() && checkpoints.is_empty() {
        return Vec::new();
    }
    let mut active = load(bridge_dir);
    let mut out = Vec::new();
    let mut take_checkpoint = |steps: u64, checkpoints: &mut Vec<Checkpoint>| {
        checkpoints
            .iter()
            .position(|c| c.step == steps)
            .map(|i| checkpoints.remove(i))
    };
    for signal in signals {
        match signal {
            HookSignal::Start { steps } => {
                if let Some(open) = active.take() {
                    match take_checkpoint(open.steps, &mut checkpoints) {
                        Some(cp) => out.push(ended(conversation_id, &open, "manual", &cp)),
                        None => out.push(cleared(conversation_id, &open)),
                    }
                }
                let open = Active {
                    steps,
                    started_at: now_ms(),
                };
                out.push(event(
                    conversation_id,
                    steps,
                    "started",
                    "manual",
                    open.started_at,
                    |_| {},
                ));
                active = Some(open);
            }
            HookSignal::Clear => {
                if let Some(open) = active.take() {
                    // The checkpoint is written before the turn's Stop or the next prompt.
                    match take_checkpoint(open.steps, &mut checkpoints) {
                        Some(cp) => out.push(ended(conversation_id, &open, "manual", &cp)),
                        None => out.push(cleared(conversation_id, &open)),
                    }
                }
            }
        }
    }
    for cp in checkpoints {
        match active.take() {
            Some(open) if open.steps == cp.step => {
                out.push(ended(conversation_id, &open, "manual", &cp))
            }
            other => {
                active = other;
                // No manual episode for this checkpoint: agy compacted on its own.
                let auto = Active {
                    steps: cp.step,
                    started_at: cp.created_at_ms.unwrap_or_else(now_ms),
                };
                out.push(event(
                    conversation_id,
                    cp.step,
                    "started",
                    "auto",
                    auto.started_at,
                    |_| {},
                ));
                out.push(ended(conversation_id, &auto, "auto", &cp));
            }
        }
    }
    store(bridge_dir, active.as_ref());
    out
}

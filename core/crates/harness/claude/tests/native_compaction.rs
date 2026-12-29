//! T-395: keyed Claude compaction episodes from `PreCompact` (start) and the transcript
//! `compact_boundary` (end), fenced to the hooks read and paired across passes.
//!
//! Run: `cargo test -p nexus-harness-claude --test native_compaction`

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;
use nexus_harness_claude::native::codec::ClaudeNativeEvent;
use nexus_harness_claude::native::compaction::TranscriptCompactionSignal::{End, Output};
use nexus_harness_claude::native::compaction::{
    settle, CompactionSignals, HookCompactionSignal, TranscriptCompactionSignal,
};
use nexus_harness_claude::native::forwarder::{
    default_transcript_path, forward_once_with_pass_probe, ForwarderPassPoint, ForwarderPassProbe,
    MAX_HOOK_RECORDS_PER_PASS,
};
use nexus_harness_claude::native::hooks::hook_command;
use nexus_harness_claude::native::transcript::{
    parse_transcript_value, CompactionMarker, CompactionPhase,
};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::Store;
use serde_json::{json, Value};

const BOUNDARY_AT_MS: u64 = 1_795_842_010_000;
const REFUSAL_AT_MS: u64 = 1_795_850_611_000;

struct TempDir(std::path::PathBuf);
impl TempDir {
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn tempdir() -> TempDir {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "t395-compaction-{}-{}",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    TempDir(dir)
}

fn boundary_record() -> Value {
    json!({
        "parentUuid": null, "logicalParentUuid": "p1", "isSidechain": false,
        "type": "system", "subtype": "compact_boundary", "content": "Conversation compacted",
        "uuid": "u1", "timestamp": "2026-11-28T05:00:10.000Z", "sessionId": "claude-native-1",
        "compactMetadata": { "trigger": "manual", "preTokens": 96000, "postTokens": 12000, "durationMs": 9000 }
    })
}

fn end_marker() -> CompactionMarker {
    parse_transcript_value(&boundary_record())
        .unwrap()
        .compaction
        .unwrap()
}

fn start(trigger: &str, at: Option<u64>) -> HookCompactionSignal {
    HookCompactionSignal::Start {
        trigger: Some(trigger.into()),
        at,
    }
}

fn phases(events: &[ClaudeNativeEvent]) -> Vec<(String, String)> {
    events
        .iter()
        .map(|e| {
            assert_eq!(e.kind, AgentUpdateKind::Compaction);
            (
                e.data["phase"].as_str().unwrap().to_string(),
                e.data["operationId"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[test]
fn compact_boundary_record_parses_into_an_end_marker() {
    let marker = end_marker();
    assert_eq!(marker.phase, CompactionPhase::Boundary);
    assert_eq!(marker.trigger.as_deref(), Some("manual"));
    assert_eq!(marker.pre_tokens, Some(96000));
    assert_eq!(marker.post_tokens, Some(12000));
    assert_eq!(marker.duration_ms, Some(9000));
    assert_eq!(marker.at_ms, Some(1_795_842_010_000));
}

#[test]
fn start_and_end_in_one_pass_pair_on_one_operation_id_even_when_the_end_is_seen_first() {
    let dir = tempdir();
    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", None)],
            transcript: vec![End(end_marker())],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    let seen = phases(&events);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].0, "started");
    assert_eq!(seen[1].0, "ended");
    assert_eq!(seen[0].1, seen[1].1);
    assert!(seen[0].1.starts_with("cc-"));
    let end = &events[1].data;
    assert_eq!(end["source"], "claude-hook");
    assert_eq!(end["trigger"], "manual");
    assert_eq!(end["preTokens"], 96000);
    assert_eq!(end["postTokens"], 12000);
    assert_eq!(end["durationMs"], 9000);
    assert_eq!(end["endedAt"], 1_795_842_010_000u64);
    assert!(
        !dir.path().join("compaction-active.json").exists(),
        "closed episode is not kept"
    );
}

#[test]
fn an_episode_started_in_one_pass_ends_in_a_later_pass_with_the_same_id() {
    let dir = tempdir();
    let first = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("auto", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(phases(&first)[0].0, "started");
    assert!(
        dir.path().join("compaction-active.json").exists(),
        "open episode survives the pass"
    );
    let second = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            transcript: vec![End(end_marker())],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(
        phases(&second),
        vec![("ended".to_string(), phases(&first)[0].1.clone())]
    );
    assert_eq!(
        second[0].data["trigger"], "auto",
        "the start's trigger is kept"
    );
}

#[test]
fn the_next_prompt_or_stop_clears_an_episode_that_never_ended() {
    let dir = tempdir();
    let opened = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    let cleared = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![HookCompactionSignal::Clear { at: None }],
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(
        phases(&cleared),
        vec![("cleared".to_string(), phases(&opened)[0].1.clone())]
    );
    assert!(settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![HookCompactionSignal::Clear { at: None }],
            transcript_complete: true,
            ..Default::default()
        }
    )
    .is_empty());
}

#[test]
fn a_stop_after_the_boundary_in_the_same_pass_ends_rather_than_clears() {
    let dir = tempdir();
    settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("auto", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![HookCompactionSignal::Clear { at: None }],
            transcript: vec![End(end_marker())],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(
        phases(&events)
            .iter()
            .map(|p| p.0.as_str())
            .collect::<Vec<_>>(),
        vec!["ended"]
    );
}

#[test]
fn a_prompt_before_a_new_start_does_not_touch_the_new_episode() {
    let dir = tempdir();
    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![HookCompactionSignal::Clear { at: None }, start("auto", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(
        phases(&events)
            .iter()
            .map(|p| p.0.as_str())
            .collect::<Vec<_>>(),
        vec!["started"]
    );
    assert!(dir.path().join("compaction-active.json").exists());
}

#[test]
fn an_end_without_an_open_episode_and_a_rebind_are_handled() {
    let dir = tempdir();
    assert!(settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            transcript: vec![End(end_marker())],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        }
    )
    .is_empty());
    settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("auto", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    let rebound = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            transcript: vec![],
            rebound: true,
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(phases(&rebound)[0].0, "cleared");
}

/// Claude's refusal, as run28 recorded it: a `system` `local_command` record, no boundary.
fn refusal_record() -> Value {
    json!({
        "parentUuid": "p2", "isSidechain": false, "type": "system", "subtype": "local_command",
        "content": "<local-command-stdout>Not enough messages to compact.</local-command-stdout>",
        "level": "info", "uuid": "u2", "timestamp": "2026-11-28T07:23:31.000Z",
        "sessionId": "claude-native-1"
    })
}

fn refusal_marker() -> CompactionMarker {
    parse_transcript_value(&refusal_record())
        .unwrap()
        .compaction
        .unwrap()
}

fn refusal_output() -> TranscriptCompactionSignal {
    let marker = refusal_marker();
    Output {
        detail: marker.summary,
        at_ms: marker.at_ms,
    }
}

#[test]
fn local_command_output_parses_without_tags_or_escapes() {
    let refusal = refusal_marker();
    assert_eq!(refusal.phase, CompactionPhase::CommandOutput);
    assert_eq!(refusal.at_ms, Some(1_795_850_611_000));
    assert_eq!(
        refusal.summary.as_deref(),
        Some("Not enough messages to compact.")
    );
    let mut styled = refusal_record();
    styled["content"] =
        json!("<local-command-stderr>\u{1b}[2mError: nope\u{1b}[22m\u{7}</local-command-stderr>");
    let marker = parse_transcript_value(&styled).unwrap().compaction.unwrap();
    assert_eq!(marker.summary.as_deref(), Some("Error: nope"));
    let mut long = refusal_record();
    long["content"] = json!("x".repeat(2_000));
    let marker = parse_transcript_value(&long).unwrap().compaction.unwrap();
    assert_eq!(marker.summary.unwrap().chars().count(), 500);
}

#[test]
fn a_refused_compact_clears_its_episode_with_the_refusal_as_detail() {
    let dir = tempdir();
    // PreCompact and the refusal in one pass.
    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", None)],
            transcript: vec![refusal_output()],
            hook_horizon_ms: Some(REFUSAL_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    let seen = phases(&events);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(
        (seen[0].0.as_str(), seen[1].0.as_str()),
        ("started", "cleared")
    );
    assert_eq!(seen[0].1, seen[1].1);
    assert_eq!(events[1].data["detail"], "Not enough messages to compact.");
    assert!(events[1].data.get("preTokens").is_none());
    // Nothing stays open: a later Stop emits nothing.
    let later = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![HookCompactionSignal::Clear { at: None }],
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert!(later.is_empty(), "{later:?}");
}

#[test]
fn a_refusal_in_a_later_pass_clears_the_episode_opened_earlier() {
    let dir = tempdir();
    let first = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", None)],
            transcript_complete: true,
            ..Default::default()
        },
    );
    let second = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            transcript: vec![refusal_output()],
            hook_horizon_ms: Some(REFUSAL_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(phases(&second)[0].0, "cleared");
    assert_eq!(phases(&first)[0].1, phases(&second)[0].1);
    assert_eq!(second[0].data["detail"], "Not enough messages to compact.");
}

#[test]
fn command_output_with_no_open_episode_or_after_a_boundary_changes_nothing() {
    let dir = tempdir();
    // Any other slash command's output, with nothing open.
    let idle = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            transcript: vec![Output {
                detail: Some("Set model to opus".into()),
                at_ms: Some(BOUNDARY_AT_MS - 1),
            }],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 1),
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert!(idle.is_empty(), "{idle:?}");
    // A successful compact: its end is settled first, so later output finds nothing open.
    let ok = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", None)],
            transcript: vec![
                End(end_marker()),
                Output {
                    detail: Some("Compacted".into()),
                    at_ms: Some(BOUNDARY_AT_MS + 1),
                },
            ],
            hook_horizon_ms: Some(BOUNDARY_AT_MS + 2),
            transcript_complete: true,
            ..Default::default()
        },
    );
    let seen = phases(&ok);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(
        (seen[0].0.as_str(), seen[1].0.as_str()),
        ("started", "ended")
    );
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_plain_clear_carries_no_detail() {
    let dir = tempdir();
    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![
                start("manual", None),
                HookCompactionSignal::Clear { at: None },
            ],
            transcript_complete: true,
            ..Default::default()
        },
    );
    assert_eq!(phases(&events)[1].0, "cleared");
    assert!(events[1].data.get("detail").is_none(), "{:?}", events[1].data);
}

fn pass(
    dir: &TempDir,
    hook: Vec<HookCompactionSignal>,
    transcript: Vec<TranscriptCompactionSignal>,
) -> Vec<ClaudeNativeEvent> {
    pass_with_horizon(dir, hook, transcript, Some(100))
}

fn pass_with_horizon(
    dir: &TempDir,
    hook: Vec<HookCompactionSignal>,
    transcript: Vec<TranscriptCompactionSignal>,
    hook_horizon_ms: Option<u64>,
) -> Vec<ClaudeNativeEvent> {
    settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook,
            transcript,
            hook_horizon_ms,
            transcript_complete: true,
            ..Default::default()
        },
    )
}

fn active_record(dir: &TempDir) -> Value {
    let bytes = std::fs::read(dir.path().join("compaction-active.json")).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn completion(at_ms: Option<u64>, trigger: &str, refusal: bool) -> TranscriptCompactionSignal {
    if refusal {
        return Output {
            detail: refusal_marker().summary,
            at_ms,
        };
    }
    let mut marker = end_marker();
    marker.at_ms = at_ms;
    marker.trigger = Some(trigger.into());
    End(marker)
}

fn assert_no_completion_payload(event: &ClaudeNativeEvent) {
    for field in ["preTokens", "postTokens", "durationMs", "detail"] {
        assert!(event.data.get(field).is_none(), "{:?}", event.data);
    }
}

fn check_completion_beyond_hook_snapshot(refusal: bool) {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let first = pass_with_horizon(
        &dir,
        vec![],
        vec![completion(Some(40), "manual", refusal)],
        Some(15),
    );
    assert!(first.is_empty(), "{first:?}");
    let persisted = active_record(&dir);
    assert_eq!(persisted["operationId"], opened[0].data["operationId"]);
    let pending = persisted["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["at_ms"], 40);
    if refusal {
        assert_eq!(pending[0]["kind"], "output");
        assert_eq!(pending[0]["detail"], "Not enough messages to compact.");
    } else {
        assert_eq!(pending[0]["kind"], "end");
        assert_eq!(pending[0]["trigger"], "manual");
    }

    let second = pass_with_horizon(
        &dir,
        vec![
            HookCompactionSignal::Clear { at: Some(20) },
            start("manual", Some(30)),
        ],
        vec![],
        Some(50),
    );
    let seen = phases(&second);
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert_eq!(seen[0], ("cleared".to_string(), phases(&opened)[0].1.clone()));
    assert_no_completion_payload(&second[0]);
    assert_eq!(seen[1].0, "started");
    assert_ne!(seen[1].1, seen[0].1);
    assert_eq!(seen[2].1, seen[1].1);
    if refusal {
        assert_eq!(seen[2].0, "cleared");
        assert_eq!(second[2].data["detail"], "Not enough messages to compact.");
    } else {
        assert_eq!(seen[2].0, "ended");
        assert_eq!(second[2].data["endedAt"], 40);
        assert_eq!(second[2].data["preTokens"], 96000);
        assert_eq!(second[2].data["postTokens"], 12000);
        assert_eq!(second[2].data["durationMs"], 9000);
    }
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_boundary_beyond_the_hook_snapshot_waits_for_its_own_start() {
    check_completion_beyond_hook_snapshot(false);
}

#[test]
fn a_refusal_beyond_the_hook_snapshot_waits_for_its_own_start() {
    check_completion_beyond_hook_snapshot(true);
}

#[test]
fn a_boundary_within_the_hook_snapshot_ends_immediately() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let events = pass_with_horizon(
        &dir,
        vec![],
        vec![completion(Some(15), "manual", false)],
        Some(20),
    );
    assert_eq!(
        phases(&events),
        vec![("ended".to_string(), phases(&opened)[0].1.clone())],
    );
    assert_eq!(events[0].data["preTokens"], 96000);
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_horizon_only_pass_can_settle_a_pending_completion() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let first = pass_with_horizon(
        &dir,
        vec![],
        vec![completion(Some(40), "manual", false)],
        Some(20),
    );
    assert!(first.is_empty(), "{first:?}");
    assert!(pass_with_horizon(&dir, vec![], vec![], Some(40)).is_empty());
    assert_eq!(active_record(&dir)["pending"][0]["at_ms"], 40);

    let events = pass_with_horizon(&dir, vec![], vec![], Some(41));
    assert_eq!(
        phases(&events),
        vec![("ended".to_string(), phases(&opened)[0].1.clone())],
    );
    assert!(!dir.path().join("compaction-active.json").exists());
}

fn defer_across_untimed_replacement(dir: &TempDir, refusal: bool) -> String {
    let opened = pass(dir, vec![start("manual", Some(10))], vec![]);
    let a = assert_started(&opened[0], 10);
    let events = pass_with_horizon(
        dir,
        vec![
            HookCompactionSignal::Clear { at: None },
            start("manual", None),
        ],
        vec![completion(Some(15), "manual", refusal)],
        Some(12),
    );
    let [cleared_a, started_b] = events.as_slice() else {
        panic!("expected to clear A and open B, got {events:?}");
    };
    assert_cleared(cleared_a, a);
    assert_eq!(started_b.data["phase"], "started");
    assert_no_completion_payload(started_b);
    let b = started_b.data["operationId"].as_str().unwrap();
    assert_ne!(b, a);
    let persisted = active_record(dir);
    assert_eq!(persisted["operationId"], b);
    assert!(persisted["nativeStartedAt"].is_null());
    assert_eq!(persisted["pending"][0]["at_ms"], 15);
    assert_eq!(
        persisted["hookTrail"],
        json!({
            "initial": {"operationId": a, "nativeStartedAt": 10},
            "hooks": [
                {"kind": "clear", "at": null},
                {"kind": "start", "operationId": b, "at": null},
            ],
        }),
    );
    b.into()
}

fn assert_open_without_pending(dir: &TempDir, id: &str) {
    let persisted = active_record(dir);
    assert_eq!(persisted["operationId"], id, "{persisted}");
    assert!(persisted.get("pending").is_none(), "{persisted}");
    assert!(persisted.get("hookTrail").is_none(), "{persisted}");
}

fn assert_later_episode_settles(dir: &TempDir, previous_id: &str) {
    let opened = pass(dir, vec![start("manual", Some(30))], vec![]);
    let [cleared, started_c] = opened.as_slice() else {
        panic!("expected to clear the previous episode and open C, got {opened:?}");
    };
    assert_cleared(cleared, previous_id);
    let c = assert_started(started_c, 30);
    assert_ne!(c, previous_id);
    assert_open_without_pending(dir, c);

    let events = pass(dir, vec![], vec![completion(Some(40), "manual", false)]);
    let [ended_c] = events.as_slice() else {
        panic!("expected only C's boundary, got {events:?}");
    };
    assert_ended(ended_c, c, 40);
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_deferred_completion_is_dropped_after_untimed_replacement() {
    for refusal in [false, true] {
        let dir = tempdir();
        let b = defer_across_untimed_replacement(&dir, refusal);
        assert!(pass(&dir, vec![], vec![]).is_empty());
        assert_open_without_pending(&dir, &b);
    }
}

#[test]
fn a_new_completion_can_settle_legacy_b_after_an_ambiguous_pending_completion() {
    let dir = tempdir();
    let b = defer_across_untimed_replacement(&dir, true);
    let events = pass(&dir, vec![], vec![completion(Some(17), "manual", false)]);
    let [ended_b] = events.as_slice() else {
        panic!("expected only B's new boundary, got {events:?}");
    };
    assert_ended(ended_b, &b, 17);
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_deferred_completion_uses_timed_replacement_hooks_from_an_earlier_pass() {
    for (clear_at, completion_at, horizon, belongs_to_b) in
        [(11, 15, 12, true), (12, 11, 11, false)]
    {
        let dir = tempdir();
        let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
        let a = assert_started(&opened[0], 10);
        let first = pass_with_horizon(
            &dir,
            vec![
                HookCompactionSignal::Clear { at: Some(clear_at) },
                start("manual", Some(13)),
            ],
            vec![completion(Some(completion_at), "manual", false)],
            Some(horizon),
        );
        let [cleared_a, started_b] = first.as_slice() else {
            panic!("expected to defer the boundary and replace A, got {first:?}");
        };
        assert_cleared(cleared_a, a);
        let b = assert_started(started_b, 13);
        assert_ne!(b, a);
        assert_eq!(active_record(&dir)["pending"][0]["at_ms"], completion_at);

        let second = pass(&dir, vec![], vec![]);
        if belongs_to_b {
            let [ended_b] = second.as_slice() else {
                panic!("expected B's deferred boundary, got {second:?}");
            };
            assert_ended(ended_b, b, completion_at);
            assert!(!dir.path().join("compaction-active.json").exists());
        } else {
            assert!(second.is_empty(), "{second:?}");
            assert_open_without_pending(&dir, b);
        }
    }
}

#[test]
fn a_deferred_refusal_cannot_settle_an_episode_already_ended_by_a_hook() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let a = assert_started(&opened[0], 10);
    let mut marker = end_marker();
    marker.at_ms = Some(16);
    let events = pass_with_horizon(
        &dir,
        vec![
            HookCompactionSignal::End {
                marker,
                at: Some(16),
            },
            start("manual", None),
        ],
        vec![completion(Some(15), "manual", true)],
        Some(12),
    );
    let [ended_a, started_b] = events.as_slice() else {
        panic!("expected A's hook end and B's start, got {events:?}");
    };
    assert_ended(ended_a, a, 16);
    let b = started_b.data["operationId"].as_str().unwrap();
    assert_eq!(started_b.data["phase"], "started");
    assert_eq!(
        active_record(&dir)["hookTrail"]["hooks"][0],
        json!({"kind": "end", "at": 16})
    );

    assert!(pass(&dir, vec![], vec![]).is_empty());
    assert_open_without_pending(&dir, b);
}

#[test]
fn hook_trail_saturation_drops_pending_and_allows_a_later_compaction() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let a = assert_started(&opened[0], 10);
    let clears = vec![HookCompactionSignal::Clear { at: Some(11) }; 32];
    let first = pass_with_horizon(
        &dir,
        clears.clone(),
        vec![completion(Some(15), "manual", false)],
        Some(12),
    );
    assert_eq!(first.len(), 1, "{first:?}");
    assert_cleared(&first[0], a);
    assert!(pass_with_horizon(&dir, clears, vec![], Some(12)).is_empty());
    let full = active_record(&dir);
    assert_eq!(full["hookTrail"]["hooks"].as_array().unwrap().len(), 64);
    assert_eq!(full["pending"][0]["at_ms"], 15);

    let overflow = pass(&dir, vec![start("manual", Some(13))], vec![]);
    let [started_b] = overflow.as_slice() else {
        panic!("expected only B's start at saturation, got {overflow:?}");
    };
    let b = assert_started(started_b, 13);
    assert_open_without_pending(&dir, b);
    assert!(pass(&dir, vec![], vec![]).is_empty());
    assert_later_episode_settles(&dir, b);
}

#[test]
fn a_completion_can_drain_a_full_trail_before_later_hooks() {
    let dir = tempdir();
    let mut hooks = vec![HookCompactionSignal::Clear { at: Some(11) }; 63];
    hooks.push(start("manual", Some(13)));
    let opened = pass_with_horizon(
        &dir,
        hooks,
        vec![completion(Some(15), "manual", false)],
        Some(12),
    );
    let [started_b] = opened.as_slice() else {
        panic!("expected only B's start, got {opened:?}");
    };
    let b = assert_started(started_b, 13);

    let events = pass(
        &dir,
        vec![HookCompactionSignal::Clear { at: Some(16) }],
        vec![],
    );
    let [ended_b] = events.as_slice() else {
        panic!("expected B's pending boundary, got {events:?}");
    };
    assert_ended(ended_b, b, 15);
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn reload_discards_pending_without_a_valid_hook_trail() {
    for invalid_trail in [None, Some(json!({"initial": null, "hooks": []}))] {
        let dir = tempdir();
        let b = defer_across_untimed_replacement(&dir, false);
        let mut persisted = active_record(&dir);
        if let Some(trail) = invalid_trail {
            persisted["hookTrail"] = trail;
        } else {
            persisted.as_object_mut().unwrap().remove("hookTrail");
        }
        std::fs::write(
            dir.path().join("compaction-active.json"),
            persisted.to_string(),
        )
        .unwrap();

        assert!(pass(&dir, vec![], vec![]).is_empty());
        assert_open_without_pending(&dir, &b);
        assert_later_episode_settles(&dir, &b);
    }
}

const NATIVE_SESSION: &str = "claude-native-1";
const CUTOFF: u64 = 30_000;
const START_A: u64 = CUTOFF - 100;
const CLEAR_A: u64 = CUTOFF + 10;
const START_B: u64 = CUTOFF + 20;
const COMPLETE_B: u64 = CUTOFF + 30;
const NEXT_CUTOFF: u64 = CUTOFF + 100;
const TRANSCRIPT_RECORD_CAP: usize = 256;
const TRANSCRIPT_BYTE_CAP: usize = 256 * 1024;

#[derive(Default)]
struct CompactionEvents(Mutex<Vec<ClaudeNativeEvent>>);

#[async_trait::async_trait]
impl EventSink for CompactionEvents {
    async fn emit(&self, event: WsEvent) {
        if let WsEvent::AgentUpdate {
            kind: AgentUpdateKind::Compaction,
            data,
            ..
        } = event
        {
            self.0.lock().unwrap().push(ClaudeNativeEvent {
                kind: AgentUpdateKind::Compaction,
                data,
            });
        }
    }
}

struct ForwarderFixture {
    dir: TempDir,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    transcript: PathBuf,
}

impl ForwarderFixture {
    async fn new() -> (Self, Arc<Store>) {
        let dir = tempdir();
        let session = SessionId("s_rt".into());
        let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let transcript = default_transcript_path(&paths);
        std::fs::write(&transcript, "").unwrap();
        let fixture = Self {
            dir,
            session,
            paths,
            transcript,
        };
        let store = fixture.open_store().await;
        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: fixture.session.clone(),
                bridge_dir: fixture.paths.bridge_dir.clone(),
                claude_session_id: Some(NATIVE_SESSION.into()),
                launch_cwd: fixture.dir.path().to_path_buf(),
                transcript_path: Some(fixture.transcript.clone()),
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
        (fixture, store)
    }

    async fn open_store(&self) -> Arc<Store> {
        let db = self.dir.path().join("store.db");
        let store = Store::open(db.to_str().unwrap()).await.unwrap();
        store.migrate().await.unwrap();
        Arc::new(store)
    }

    async fn pass(&self, store: &Arc<Store>, horizon_ms: u64) -> Vec<ClaudeNativeEvent> {
        self.pass_with_probe(store, horizon_ms, |_| {}).await
    }

    async fn pass_with_probe(
        &self,
        store: &Arc<Store>,
        horizon_ms: u64,
        on_point: impl Fn(ForwarderPassPoint) + Send + Sync + 'static,
    ) -> Vec<ClaudeNativeEvent> {
        let sink = Arc::new(CompactionEvents::default());
        let stats = forward_once_with_pass_probe(
            store.clone(),
            self.session.clone(),
            self.paths.clone(),
            sink.clone(),
            ForwarderPassProbe {
                horizon_ms,
                on_point: Arc::new(on_point),
            },
        )
        .await
        .unwrap();
        let events = std::mem::take(&mut *sink.0.lock().unwrap());
        assert_eq!(stats.compaction_events, events.len());
        events
    }

    async fn open_a(&self, store: &Arc<Store>) -> String {
        append_record(
            &self.paths.hook_log_path,
            &start_hook(NATIVE_SESSION, START_A),
        );
        let events = self.pass(store, CUTOFF).await;
        let [started] = events.as_slice() else {
            panic!("expected only A's start, got {events:?}");
        };
        let a = assert_started(started, START_A);
        self.assert_state(Some(a), &[]);
        a.into()
    }

    fn compaction_path(&self) -> PathBuf {
        self.paths.bridge_dir.join("compaction-active.json")
    }

    fn compaction_state(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.compaction_path()).unwrap()).unwrap()
    }

    fn assert_state(&self, operation_id: Option<&str>, pending_times: &[u64]) {
        if operation_id.is_none() && pending_times.is_empty() {
            assert!(
                !self.compaction_path().exists(),
                "unexpected compaction state"
            );
            return;
        }
        let state = self.compaction_state();
        assert_eq!(state["operationId"].as_str(), operation_id, "{state}");
        assert_eq!(state["transcriptBacklog"], false, "{state}");
        assert!(state.get("dropCompletions").is_none(), "{state}");
        if pending_times.is_empty() {
            assert!(state.get("pending").is_none(), "{state}");
            assert!(state.get("hookTrail").is_none(), "{state}");
        } else {
            assert!(state["hookTrail"].is_object(), "{state}");
            let times: Vec<_> = state["pending"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["at_ms"].as_u64().unwrap())
                .collect();
            assert_eq!(times.as_slice(), pending_times, "{state}");
        }
    }

    async fn replace_with_untimed_b(&self, store: &Arc<Store>, a: &str) -> String {
        let hook_log = &self.paths.hook_log_path;
        append_record(hook_log, &prompt_hook(None));
        let mut start_b = start_hook(NATIVE_SESSION, START_B);
        start_b["at"] = Value::Null;
        append_record(hook_log, &start_b);
        let events = self.pass(store, CUTOFF).await;
        let [cleared_a, started_b] = events.as_slice() else {
            panic!("expected to clear A and open B, got {events:?}");
        };
        assert_cleared(cleared_a, a);
        assert_eq!(started_b.data["phase"], "started");
        assert_no_completion_payload(started_b);
        let b = started_b.data["operationId"].as_str().unwrap();
        assert_ne!(a, b);
        assert!(self.compaction_state()["nativeStartedAt"].is_null());
        b.into()
    }

    fn backlog_state(&self, active: Option<&str>, anchor: &str) -> Value {
        let state = self.compaction_state();
        assert_eq!(state["operationId"].as_str(), active, "{state}");
        assert_eq!(state["transcriptBacklog"], true, "{state}");
        assert!(state.get("dropCompletions").is_none(), "{state}");
        assert_eq!(
            state["hookTrail"]["initial"],
            json!({"operationId": anchor, "nativeStartedAt": START_A}),
        );
        state
    }

    fn assert_suppressing_completions(&self, active: &str) {
        let state = self.compaction_state();
        assert_eq!(state["operationId"], active, "{state}");
        assert_eq!(state["transcriptBacklog"], true, "{state}");
        assert_eq!(state["dropCompletions"], true, "{state}");
        assert!(state.get("pending").is_none(), "{state}");
        assert!(state.get("hookTrail").is_none(), "{state}");
    }

    async fn assert_later_compaction(&self, store: &Arc<Store>, previous: &str) {
        let start_at = NEXT_CUTOFF + 10;
        let end_at = NEXT_CUTOFF + 20;
        append_record(
            &self.paths.hook_log_path,
            &start_hook(NATIVE_SESSION, start_at),
        );
        let events = self.pass(store, start_at + 1).await;
        let [cleared, started] = events.as_slice() else {
            panic!("expected to clear the previous episode and start a new one, got {events:?}");
        };
        assert_cleared(cleared, previous);
        let id = assert_started(started, start_at);
        assert_ne!(id, previous);
        self.assert_state(Some(id), &[]);

        append_record(&self.transcript, &transcript_completion(end_at, false));
        let complete = self.pass(store, end_at + 1).await;
        let [ended] = complete.as_slice() else {
            panic!("expected to settle the new episode, got {complete:?}");
        };
        assert_ended(ended, id, end_at);
        self.assert_state(None, &[]);
    }
}

fn append_text(path: &Path, text: &str) {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

fn append_record(path: &Path, record: &Value) {
    append_text(path, &format!("{record}\n"));
}

fn append_transcript_fillers(path: &Path, count: usize, padding: usize) {
    let filler = json!({"type": "progress", "padding": "x".repeat(padding)});
    append_text(path, &format!("{filler}\n").repeat(count));
}

fn start_hook(session: &str, at: u64) -> Value {
    json!({
        "event": "PreCompact", "at": at,
        "payload": {"session_id": session, "trigger": "manual"},
    })
}

fn notification(at: u64) -> Value {
    json!({"event": "Notification", "at": at, "payload": {"session_id": NATIVE_SESSION}})
}

fn prompt_hook(at: Option<u64>) -> Value {
    json!({
        "event": "UserPromptSubmit", "at": at,
        "payload": {"session_id": NATIVE_SESSION, "prompt": "next prompt"},
    })
}

fn replacement_hooks(clear_at: u64, start_at: u64) -> String {
    let clear = prompt_hook(Some(clear_at));
    format!("{clear}\n{}\n", start_hook(NATIVE_SESSION, start_at))
}

fn transcript_completion(at: u64, refusal: bool) -> Value {
    assert!(at < 60_000);
    let mut record = if refusal {
        refusal_record()
    } else {
        boundary_record()
    };
    record["timestamp"] = json!(format!(
        "1970-01-01T00:00:{:02}.{:03}Z",
        at / 1_000,
        at % 1_000
    ));
    record["uuid"] = json!(format!("completion-{at}"));
    record
}

fn assert_started(event: &ClaudeNativeEvent, at: u64) -> &str {
    assert_eq!(event.data["phase"], "started", "{event:?}");
    assert_eq!(event.data["startedAt"], at, "{event:?}");
    event.data["operationId"].as_str().unwrap()
}

fn assert_cleared(event: &ClaudeNativeEvent, id: &str) {
    assert_eq!(event.data["phase"], "cleared", "{event:?}");
    assert_eq!(event.data["operationId"], id, "{event:?}");
    assert_no_completion_payload(event);
}

fn assert_ended(event: &ClaudeNativeEvent, id: &str, at: u64) {
    assert_eq!(event.data["phase"], "ended", "{event:?}");
    assert_eq!(event.data["operationId"], id, "{event:?}");
    assert_eq!(event.data["endedAt"], at, "{event:?}");
    assert_eq!(event.data["preTokens"], 96000, "{event:?}");
    assert_eq!(event.data["postTokens"], 12000, "{event:?}");
    assert_eq!(event.data["durationMs"], 9000, "{event:?}");
    assert!(event.data.get("detail").is_none(), "{event:?}");
}

fn assert_replacement(
    events: &[ClaudeNativeEvent],
    a: &str,
    start_at: u64,
    end_at: u64,
    refusal: bool,
) {
    let [cleared_a, started_b, completed_b] = events else {
        panic!("expected to clear A and complete B, got {events:?}");
    };
    assert_cleared(cleared_a, a);
    let b = assert_started(started_b, start_at);
    assert_ne!(a, b);
    if refusal {
        assert_eq!(completed_b.data["phase"], "cleared");
        assert_eq!(completed_b.data["operationId"], b);
        assert_eq!(
            completed_b.data["detail"],
            "Not enough messages to compact."
        );
        for field in ["preTokens", "postTokens", "durationMs"] {
            assert!(completed_b.data.get(field).is_none(), "{completed_b:?}");
        }
    } else {
        assert_ended(completed_b, b, end_at);
    }
}

fn assert_both_ended(events: &[ClaudeNativeEvent], a: &str, end_a: u64, start_b: u64, end_b: u64) {
    let [ended_a, started_b, ended_b] = events else {
        panic!("expected A to end and B to start and end, got {events:?}");
    };
    assert_ended(ended_a, a, end_a);
    let b = assert_started(started_b, start_b);
    assert_ne!(a, b);
    assert_ended(ended_b, b, end_b);
}

async fn check_append_during_pass(append_at: ForwarderPassPoint, refusal: bool) {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let hook_log = fixture.paths.hook_log_path.clone();
    let transcript = fixture.transcript.clone();
    let filler = format!("{}\n", notification(CUTOFF));
    let expected_cursor = std::fs::metadata(&hook_log).unwrap().len() + filler.len() as u64;
    let first = fixture
        .pass_with_probe(&store, CUTOFF, move |point| {
            if point == ForwarderPassPoint::HorizonSampled {
                append_text(&hook_log, &filler);
            }
            if point == append_at {
                append_text(&hook_log, &replacement_hooks(CLEAR_A, START_B));
                append_record(&transcript, &transcript_completion(COMPLETE_B, refusal));
            }
        })
        .await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &[COMPLETE_B]);
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&fixture.session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.hook_cursor, expected_cursor as i64);

    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_replacement(&second, &a, START_B, COMPLETE_B, refusal);
    fixture.assert_state(None, &[]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn forwarder_defers_b_boundary_appended_between_reads() {
    check_append_during_pass(ForwarderPassPoint::BeforeTranscriptRead, false).await;
}

#[tokio::test]
async fn forwarder_defers_b_refusal_appended_between_reads() {
    check_append_during_pass(ForwarderPassPoint::BeforeTranscriptRead, true).await;
}

#[tokio::test]
async fn forwarder_defers_b_boundary_appended_after_hook_prefix_capture() {
    check_append_during_pass(ForwarderPassPoint::HookPrefixCaptured, false).await;
}

#[tokio::test]
async fn forwarder_defers_b_boundary_until_hooks_beyond_the_record_cap_are_read() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let hook_log = &fixture.paths.hook_log_path;
    let clear_at = CUTOFF - 30;
    let start_at = CUTOFF - 20;
    let end_at = CUTOFF - 10;
    let filler = format!("{}\n", notification(CUTOFF - 50));
    append_text(hook_log, &filler.repeat(MAX_HOOK_RECORDS_PER_PASS));
    append_text(hook_log, &replacement_hooks(clear_at, start_at));
    append_record(&fixture.transcript, &transcript_completion(end_at, false));

    let first = fixture.pass(&store, CUTOFF).await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &[end_at]);

    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_replacement(&second, &a, start_at, end_at, false);
    fixture.assert_state(None, &[]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn a_capped_hook_read_has_no_horizon_regardless_of_the_last_records_timestamp() {
    for last_at in [Some(CUTOFF - 20), None] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        let hook_log = &fixture.paths.hook_log_path;
        let end_a = CUTOFF - 40;
        let filler = format!("{}\n", notification(CUTOFF - 30));
        append_text(hook_log, &filler.repeat(MAX_HOOK_RECORDS_PER_PASS - 1));
        let last =
            json!({"event": "Notification", "at": last_at, "payload": {"session_id": "stray"}});
        append_record(hook_log, &last);
        append_record(hook_log, &start_hook(NATIVE_SESSION, START_B));
        append_record(&fixture.transcript, &transcript_completion(end_a, false));
        append_record(
            &fixture.transcript,
            &transcript_completion(COMPLETE_B, false),
        );

        let first = fixture.pass(&store, CUTOFF).await;
        assert!(first.is_empty(), "{first:?}");
        fixture.assert_state(Some(&a), &[end_a, COMPLETE_B]);

        let second = fixture.pass(&store, NEXT_CUTOFF).await;
        assert_both_ended(&second, &a, end_a, START_B, COMPLETE_B);
        fixture.assert_state(None, &[]);
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(None, &[]);
    }
}

#[tokio::test]
async fn forwarder_defers_boundaries_until_a_partial_hook_record_is_finished() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let hook_log = &fixture.paths.hook_log_path;
    let clear_at = CUTOFF - 30;
    let start_at = CUTOFF - 20;
    let end_a = CUTOFF - 60;
    let end_b = CUTOFF - 10;
    append_record(hook_log, &notification(CUTOFF - 50));
    let replacement = replacement_hooks(clear_at, start_at);
    let (prefix, rest) = replacement.split_at(1);
    append_text(hook_log, prefix);
    append_record(&fixture.transcript, &transcript_completion(end_a, false));
    append_record(&fixture.transcript, &transcript_completion(end_b, false));
    let first = fixture.pass(&store, CUTOFF).await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &[end_a, end_b]);

    append_text(hook_log, rest);
    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_both_ended(&second, &a, end_a, start_at, end_b);
    fixture.assert_state(None, &[]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn forwarder_settles_only_completions_strictly_before_the_cutoff() {
    for at in [CUTOFF - 1, CUTOFF, CUTOFF + 1] {
        let (fixture, store) = ForwarderFixture::new().await;
        append_record(
            &fixture.paths.hook_log_path,
            &start_hook(NATIVE_SESSION, START_A),
        );
        append_record(&fixture.transcript, &transcript_completion(at, false));

        let first = fixture.pass(&store, CUTOFF).await;
        let expected_events = if at < CUTOFF { 2 } else { 1 };
        assert_eq!(
            first.len(),
            expected_events,
            "completion at {at}: {first:?}"
        );
        let a = assert_started(&first[0], START_A);
        if at < CUTOFF {
            assert_ended(&first[1], a, at);
        } else {
            fixture.assert_state(Some(a), &[at]);
            let next = fixture.pass(&store, NEXT_CUTOFF).await;
            assert_eq!(next.len(), 1, "{next:?}");
            assert_ended(&next[0], a, at);
        }
        fixture.assert_state(None, &[]);
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(None, &[]);
    }
}

#[tokio::test]
async fn forwarder_ends_a_before_opening_b_whose_hooks_arrive_between_reads() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let end_a = CUTOFF - 10;
    append_record(&fixture.transcript, &transcript_completion(end_a, false));
    let hook_log = fixture.paths.hook_log_path.clone();
    let first = fixture
        .pass_with_probe(&store, CUTOFF, move |point| {
            if point == ForwarderPassPoint::BeforeTranscriptRead {
                append_text(&hook_log, &replacement_hooks(CLEAR_A, START_B));
            }
        })
        .await;
    assert_eq!(first.len(), 1, "{first:?}");
    assert_ended(&first[0], &a, end_a);
    fixture.assert_state(None, &[]);

    let next = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_eq!(next.len(), 1, "{next:?}");
    let b = assert_started(&next[0], START_B);
    assert_ne!(a, b);
    fixture.assert_state(Some(b), &[]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(Some(b), &[]);
}

#[tokio::test]
async fn forwarder_reloads_pending_completions_after_reopening_the_store() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let hook_log = fixture.paths.hook_log_path.clone();
    let transcript = fixture.transcript.clone();
    let first = fixture
        .pass_with_probe(&store, CUTOFF, move |point| {
            if point == ForwarderPassPoint::BeforeTranscriptRead {
                append_text(&hook_log, &replacement_hooks(CLEAR_A, START_B));
                append_record(&transcript, &transcript_completion(COMPLETE_B, false));
            }
        })
        .await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &[COMPLETE_B]);

    drop(store);
    let store = fixture.open_store().await;
    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_replacement(&second, &a, START_B, COMPLETE_B, false);
    fixture.assert_state(None, &[]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn forwarder_reloads_an_untimed_replacement_trail_and_drops_the_pending_payload() {
    for refusal in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        let hook_log = &fixture.paths.hook_log_path;
        append_record(
            hook_log,
            &json!({
                "event": "UserPromptSubmit", "at": null,
                "payload": {"session_id": NATIVE_SESSION, "prompt": "next prompt"},
            }),
        );
        let mut start_b = start_hook(NATIVE_SESSION, START_B);
        start_b["at"] = Value::Null;
        append_record(hook_log, &start_b);
        append_record(
            &fixture.transcript,
            &transcript_completion(COMPLETE_B, refusal),
        );

        let first = fixture.pass(&store, CUTOFF).await;
        let [cleared_a, started_b] = first.as_slice() else {
            panic!("expected to clear A and open B, got {first:?}");
        };
        assert_cleared(cleared_a, &a);
        assert_eq!(started_b.data["phase"], "started");
        assert_no_completion_payload(started_b);
        let b = started_b.data["operationId"].as_str().unwrap();
        assert_ne!(a, b);
        fixture.assert_state(Some(b), &[COMPLETE_B]);

        drop(store);
        let store = fixture.open_store().await;
        let second = fixture.pass(&store, NEXT_CUTOFF).await;
        assert!(second.is_empty(), "{second:?}");
        fixture.assert_state(Some(b), &[]);

        let start_c = NEXT_CUTOFF + 10;
        let end_c = NEXT_CUTOFF + 20;
        append_record(hook_log, &start_hook(NATIVE_SESSION, start_c));
        let third = fixture.pass(&store, start_c + 1).await;
        let [cleared_b, started_c] = third.as_slice() else {
            panic!("expected to clear B and open C, got {third:?}");
        };
        assert_cleared(cleared_b, b);
        let c = assert_started(started_c, start_c);
        assert_ne!(c, b);
        assert_ne!(c, a);
        fixture.assert_state(Some(c), &[]);

        append_record(&fixture.transcript, &transcript_completion(end_c, false));
        let fourth = fixture.pass(&store, end_c + 1).await;
        let [ended_c] = fourth.as_slice() else {
            panic!("expected only C's boundary, got {fourth:?}");
        };
        assert_ended(ended_c, c, end_c);
        fixture.assert_state(None, &[]);
    }
}

#[tokio::test]
async fn forwarder_rebind_clears_a_and_discards_the_previous_transcripts_pending_boundary() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    append_record(
        &fixture.transcript,
        &transcript_completion(COMPLETE_B, false),
    );
    let first = fixture.pass(&store, CUTOFF).await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &[COMPLETE_B]);

    let new_session = "claude-native-rebound";
    let new_transcript = fixture.paths.bridge_dir.join("rebound.jsonl");
    std::fs::write(&new_transcript, "").unwrap();
    let hook_log = &fixture.paths.hook_log_path;
    append_record(
        hook_log,
        &json!({
            "event": "SessionStart", "at": CLEAR_A,
            "payload": {"session_id": new_session, "transcript_path": new_transcript},
        }),
    );
    append_record(hook_log, &start_hook(new_session, START_B));
    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    let [cleared_a, started_b] = second.as_slice() else {
        panic!("expected to clear A and start B on rebind, got {second:?}");
    };
    assert_cleared(cleared_a, &a);
    let b = assert_started(started_b, START_B);
    assert_ne!(a, b);
    fixture.assert_state(Some(b), &[]);

    let end_b = COMPLETE_B + 1;
    let mut boundary = transcript_completion(end_b, false);
    boundary["sessionId"] = json!(new_session);
    append_record(&new_transcript, &boundary);
    let third = fixture.pass(&store, NEXT_CUTOFF).await;
    assert_eq!(third.len(), 1, "{third:?}");
    assert_ended(&third[0], b, end_b);
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn forwarder_pending_overflow_clears_a_without_metrics_and_keeps_the_newest_entries() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let times: Vec<_> = (CUTOFF..=CUTOFF + 32).collect();
    for &at in &times[..32] {
        append_record(&fixture.transcript, &transcript_completion(at, false));
    }
    let first = fixture.pass(&store, CUTOFF).await;
    assert!(first.is_empty(), "{first:?}");
    fixture.assert_state(Some(&a), &times[..32]);

    append_record(
        &fixture.transcript,
        &transcript_completion(times[32], false),
    );
    let second = fixture.pass(&store, CUTOFF).await;
    assert_eq!(second.len(), 1, "{second:?}");
    assert_cleared(&second[0], &a);
    fixture.assert_state(None, &times[1..]);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(None, &[]);
}

#[tokio::test]
async fn forwarder_drops_legacy_boundary_and_refusal_behind_the_transcript_record_cap() {
    for refusal in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP, 0);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF - 10, refusal),
        );

        let b = fixture.replace_with_untimed_b(&store, &a).await;
        let backlog = fixture.backlog_state(Some(&b), &a);
        assert!(backlog.get("pending").is_none(), "{backlog}");
        assert_eq!(
            backlog["hookTrail"]["hooks"],
            json!([
                {"kind": "clear", "at": null},
                {"kind": "start", "operationId": b, "at": null},
            ]),
        );
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(Some(&b), &[]);
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    }
}

#[tokio::test]
async fn forwarder_drops_legacy_completion_behind_the_transcript_byte_cap() {
    for refusal in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        append_transcript_fillers(&fixture.transcript, 4, TRANSCRIPT_BYTE_CAP / 4);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF - 10, refusal),
        );

        let b = fixture.replace_with_untimed_b(&store, &a).await;
        let backlog = fixture.backlog_state(Some(&b), &a);
        assert!(backlog.get("pending").is_none(), "{backlog}");
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(Some(&b), &[]);
    }
}

#[tokio::test]
async fn forwarder_keeps_the_trail_until_a_partial_transcript_record_is_finished() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    // A record still being written: only the first half of its line is on disk.
    let record = transcript_completion(CUTOFF - 10, false).to_string();
    let (head, tail) = record.split_at(record.len() / 2);
    append_text(&fixture.transcript, head);

    let b = fixture.replace_with_untimed_b(&store, &a).await;
    let backlog = fixture.backlog_state(Some(&b), &a);
    assert!(backlog.get("pending").is_none(), "{backlog}");
    let repo = ClaudeRuntimeStateRepo::new(&store);
    let cursor = repo
        .find_by_runtime_id(&fixture.session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cursor.transcript_cursor, 0);

    append_text(&fixture.transcript, &format!("{tail}\n"));
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(Some(&b), &[]);
    let cursor = repo
        .find_by_runtime_id(&fixture.session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cursor.transcript_cursor, record.len() as i64 + 1);
}

#[tokio::test]
async fn forwarder_attributes_timed_backlog_to_the_proven_open_episode() {
    for refusal in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        let start_b = CUTOFF - 30;
        let end_b = CUTOFF - 10;
        append_text(
            &fixture.paths.hook_log_path,
            &replacement_hooks(CUTOFF - 40, start_b),
        );
        append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP, 0);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF - 50, !refusal),
        );
        append_record(&fixture.transcript, &transcript_completion(end_b, refusal));

        let first = fixture.pass(&store, CUTOFF).await;
        let [cleared_a, started_b] = first.as_slice() else {
            panic!("expected to clear A and open B before draining the backlog, got {first:?}");
        };
        assert_cleared(cleared_a, &a);
        let b = assert_started(started_b, start_b);
        fixture.backlog_state(Some(b), &a);

        let drained = fixture.pass(&store, NEXT_CUTOFF).await;
        let [completed_b] = drained.as_slice() else {
            panic!("expected only B's completion, got {drained:?}");
        };
        if refusal {
            assert_eq!(completed_b.data["phase"], "cleared");
            assert_eq!(completed_b.data["operationId"], b);
            assert_eq!(
                completed_b.data["detail"],
                "Not enough messages to compact."
            );
            assert!(completed_b.data.get("preTokens").is_none());
        } else {
            assert_ended(completed_b, b, end_b);
        }
        fixture.assert_state(None, &[]);
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    }
}

#[tokio::test]
async fn forwarder_preserves_the_backlog_trail_across_multiple_passes_and_reload() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    append_transcript_fillers(&fixture.transcript, 3 * TRANSCRIPT_RECORD_CAP, 0);
    append_record(
        &fixture.transcript,
        &transcript_completion(CUTOFF - 10, false),
    );
    let b = fixture.replace_with_untimed_b(&store, &a).await;
    fixture.backlog_state(Some(&b), &a);

    append_record(&fixture.paths.hook_log_path, &prompt_hook(None));
    let second = fixture.pass(&store, CUTOFF).await;
    let [cleared_b] = second.as_slice() else {
        panic!("expected to clear B while the backlog persists, got {second:?}");
    };
    assert_cleared(cleared_b, &b);
    let backlog = fixture.backlog_state(None, &a);
    assert_eq!(backlog["hookTrail"]["hooks"].as_array().unwrap().len(), 3);

    drop(store);
    let store = fixture.open_store().await;
    assert!(fixture.pass(&store, CUTOFF).await.is_empty());
    assert_eq!(fixture.backlog_state(None, &a), backlog);

    let mut start_c = start_hook(NATIVE_SESSION, START_B);
    start_c["at"] = Value::Null;
    append_record(&fixture.paths.hook_log_path, &start_c);
    let drained = fixture.pass(&store, NEXT_CUTOFF).await;
    let [started_c] = drained.as_slice() else {
        panic!("expected only C's start on drain, got {drained:?}");
    };
    assert_eq!(started_c.data["phase"], "started");
    assert_no_completion_payload(started_c);
    let c = started_c.data["operationId"].as_str().unwrap();
    assert_ne!(a, c);
    assert_ne!(b, c);
    fixture.assert_state(Some(c), &[]);
}

#[tokio::test]
async fn forwarder_keeps_pending_and_unread_completions_under_the_same_trail() {
    for still_pending_at_eof in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        append_record(&fixture.transcript, &transcript_completion(CUTOFF, false));
        append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP - 1, 0);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF + 1, true),
        );

        let b = fixture.replace_with_untimed_b(&store, &a).await;
        let backlog = fixture.backlog_state(Some(&b), &a);
        assert_eq!(backlog["pending"].as_array().unwrap().len(), 1);
        assert_eq!(backlog["pending"][0]["at_ms"], CUTOFF);

        if still_pending_at_eof {
            assert!(fixture.pass(&store, CUTOFF).await.is_empty());
            let backlog = fixture.backlog_state(Some(&b), &a);
            assert_eq!(backlog["pending"].as_array().unwrap().len(), 2);
            assert_eq!(backlog["pending"][1]["at_ms"], CUTOFF + 1);
            append_record(
                &fixture.transcript,
                &transcript_completion(CUTOFF + 2, false),
            );
        }

        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(Some(&b), &[]);
    }
}

#[tokio::test]
async fn forwarder_suppresses_payloads_after_trail_saturation_until_eof() {
    let (fixture, store) = ForwarderFixture::new().await;
    let a = fixture.open_a(&store).await;
    let hook_log = &fixture.paths.hook_log_path;
    let clear = prompt_hook(Some(CUTOFF - 30));
    append_text(hook_log, &format!("{clear}\n").repeat(63));
    append_record(hook_log, &start_hook(NATIVE_SESSION, CUTOFF - 20));

    append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP, 0);
    append_record(
        &fixture.transcript,
        &transcript_completion(COMPLETE_B + 10, true),
    );
    append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP - 1, 0);
    append_record(
        &fixture.transcript,
        &transcript_completion(COMPLETE_B + 11, false),
    );
    append_transcript_fillers(&fixture.transcript, TRANSCRIPT_RECORD_CAP - 1, 0);
    append_record(
        &fixture.transcript,
        &transcript_completion(COMPLETE_B + 12, true),
    );

    let first = fixture.pass(&store, CUTOFF).await;
    let [cleared_a, started_b] = first.as_slice() else {
        panic!("expected to clear A and open B as the trail fills, got {first:?}");
    };
    assert_cleared(cleared_a, &a);
    let b = assert_started(started_b, CUTOFF - 20);
    let full = fixture.backlog_state(Some(b), &a);
    assert_eq!(full["hookTrail"]["hooks"].as_array().unwrap().len(), 64);

    append_text(hook_log, &replacement_hooks(CLEAR_A, START_B));
    let second = fixture.pass(&store, NEXT_CUTOFF).await;
    let [cleared_b, started_c] = second.as_slice() else {
        panic!("expected replacement hooks at trail saturation, got {second:?}");
    };
    assert_cleared(cleared_b, b);
    let c = assert_started(started_c, START_B);
    fixture.assert_suppressing_completions(c);

    drop(store);
    let store = fixture.open_store().await;
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_suppressing_completions(c);
    assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
    fixture.assert_state(Some(c), &[]);
    fixture.assert_later_compaction(&store, c).await;
}

#[tokio::test]
async fn forwarder_recovers_after_missing_or_invalid_backlog_history_on_reload() {
    for (unversioned, invalid, filler_pages) in [
        (false, false, 2),
        (false, true, 2),
        (true, false, 2),
        (true, false, 1),
    ] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        append_transcript_fillers(&fixture.transcript, filler_pages * TRANSCRIPT_RECORD_CAP, 0);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF - 10, false),
        );
        let b = fixture.replace_with_untimed_b(&store, &a).await;
        let mut backlog = fixture.backlog_state(Some(&b), &a);
        let fields = backlog.as_object_mut().unwrap();
        if invalid {
            fields.insert("hookTrail".into(), json!({"initial": null, "hooks": []}));
        } else {
            fields.remove("hookTrail");
        }
        if unversioned {
            fields.remove("transcriptBacklog");
        }
        std::fs::write(fixture.compaction_path(), backlog.to_string()).unwrap();

        drop(store);
        let store = fixture.open_store().await;
        if filler_pages > 1 {
            assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
            fixture.assert_suppressing_completions(&b);
        }
        assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
        fixture.assert_state(Some(&b), &[]);
        fixture.assert_later_compaction(&store, &b).await;
    }
}

#[tokio::test]
async fn forwarder_rebind_drops_backlog_history_and_suppression() {
    for suppress in [false, true] {
        let (fixture, store) = ForwarderFixture::new().await;
        let a = fixture.open_a(&store).await;
        append_transcript_fillers(&fixture.transcript, 2 * TRANSCRIPT_RECORD_CAP, 0);
        append_record(
            &fixture.transcript,
            &transcript_completion(CUTOFF - 10, false),
        );
        let b = fixture.replace_with_untimed_b(&store, &a).await;
        let mut backlog = fixture.backlog_state(Some(&b), &a);
        if suppress {
            backlog.as_object_mut().unwrap().remove("hookTrail");
            std::fs::write(fixture.compaction_path(), backlog.to_string()).unwrap();
            assert!(fixture.pass(&store, NEXT_CUTOFF).await.is_empty());
            fixture.assert_suppressing_completions(&b);
        }

        let new_session = "claude-native-rebound";
        let new_transcript = fixture.paths.bridge_dir.join("rebound.jsonl");
        std::fs::write(&new_transcript, "").unwrap();
        let hook_log = &fixture.paths.hook_log_path;
        append_record(
            hook_log,
            &json!({
                "event": "SessionStart", "at": CLEAR_A,
                "payload": {"session_id": new_session, "transcript_path": new_transcript},
            }),
        );
        append_record(hook_log, &start_hook(new_session, START_B));
        let rebound = fixture.pass(&store, NEXT_CUTOFF).await;
        let [cleared_b, started_c] = rebound.as_slice() else {
            panic!("expected to clear B and start C on rebind, got {rebound:?}");
        };
        assert_cleared(cleared_b, &b);
        let c = assert_started(started_c, START_B);
        fixture.assert_state(Some(c), &[]);

        let mut boundary = transcript_completion(COMPLETE_B, false);
        boundary["sessionId"] = json!(new_session);
        append_record(&new_transcript, &boundary);
        let completed = fixture.pass(&store, NEXT_CUTOFF).await;
        let [ended_c] = completed.as_slice() else {
            panic!("expected to complete the rebound episode, got {completed:?}");
        };
        assert_ended(ended_c, c, COMPLETE_B);
        fixture.assert_state(None, &[]);
    }
}

#[test]
fn no_hook_horizon_defers_timed_completions_without_attribution() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let events = pass_with_horizon(
        &dir,
        vec![],
        vec![
            completion(Some(15), "manual", false),
            completion(Some(16), "manual", true),
        ],
        None,
    );
    assert!(events.is_empty(), "{events:?}");
    let persisted = active_record(&dir);
    assert_eq!(persisted["operationId"], opened[0].data["operationId"]);
    let pending = persisted["pending"].as_array().unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0]["at_ms"], 15);
    assert_eq!(pending[1]["at_ms"], 16);
}

#[test]
fn pending_completions_reload_without_an_open_episode_and_precede_new_records() {
    let dir = tempdir();
    let first = pass_with_horizon(
        &dir,
        vec![],
        vec![completion(Some(15), "manual", true)],
        Some(10),
    );
    assert!(first.is_empty(), "{first:?}");
    let persisted = active_record(&dir);
    assert!(persisted.get("operationId").is_none());
    assert_eq!(persisted["pending"].as_array().unwrap().len(), 1);

    let second = pass(
        &dir,
        vec![start("manual", Some(10))],
        vec![completion(Some(16), "manual", false)],
    );
    let seen = phases(&second);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].0, "started");
    assert_eq!(seen[1].0, "cleared");
    assert_eq!(seen[1].1, seen[0].1);
    assert_eq!(second[1].data["detail"], "Not enough messages to compact.");
    assert!(second[1].data.get("preTokens").is_none());
    assert!(!dir.path().join("compaction-active.json").exists());
}

#[test]
fn a_rebind_clears_the_open_episode_and_drops_pending_completions() {
    let dir = tempdir();
    let opened = pass_with_horizon(
        &dir,
        vec![start("manual", Some(10))],
        vec![completion(Some(40), "manual", false)],
        Some(20),
    );
    assert_eq!(phases(&opened)[0].0, "started");
    assert_eq!(active_record(&dir)["pending"].as_array().unwrap().len(), 1);
    assert_eq!(
        active_record(&dir)["hookTrail"]["hooks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let events = settle(
        dir.path(),
        "s_rt",
        CompactionSignals {
            hook: vec![start("manual", Some(30))],
            hook_horizon_ms: Some(50),
            rebound: true,
            transcript_complete: true,
            ..Default::default()
        },
    );
    let seen = phases(&events);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0], ("cleared".to_string(), phases(&opened)[0].1.clone()));
    assert_no_completion_payload(&events[0]);
    assert_eq!(seen[1].0, "started");
    let b = assert_started(&events[1], 30);
    assert_open_without_pending(&dir, b);
    assert_later_episode_settles(&dir, b);
}

#[test]
fn pending_overflow_drops_the_oldest_entry_and_clears_the_open_episode() {
    let dir = tempdir();
    let opened = pass_with_horizon(
        &dir,
        vec![start("manual", Some(10))],
        vec![
            completion(Some(60), "manual", false),
            completion(Some(20), "manual", true),
        ],
        Some(10),
    );
    assert_eq!(opened.len(), 1);
    assert_eq!(active_record(&dir)["pending"].as_array().unwrap().len(), 2);

    let events = pass_with_horizon(
        &dir,
        vec![],
        (21..=51)
            .map(|at| completion(Some(at), "manual", false))
            .collect(),
        Some(10),
    );
    assert_eq!(
        phases(&events),
        vec![("cleared".to_string(), phases(&opened)[0].1.clone())],
    );
    assert_no_completion_payload(&events[0]);
    let persisted = active_record(&dir);
    assert!(persisted.get("operationId").is_none());
    let pending = persisted["pending"].as_array().unwrap();
    let times: Vec<_> = pending
        .iter()
        .map(|entry| entry["at_ms"].as_u64().unwrap())
        .collect();
    assert_eq!(times, (20u64..=51).collect::<Vec<_>>());
}

#[test]
fn overflow_does_not_make_a_legacy_start_the_only_candidate() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
    let mut transcript = vec![completion(Some(15), "manual", false)];
    transcript.extend((20..=52).map(|at| completion(Some(at), "manual", false)));

    let events = pass_with_horizon(&dir, vec![start("manual", None)], transcript, Some(16));
    let seen = phases(&events);
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(
        seen[0],
        ("cleared".to_string(), phases(&opened)[0].1.clone())
    );
    assert_no_completion_payload(&events[0]);
    assert_eq!(seen[1].0, "started");
    assert_eq!(
        active_record(&dir)["operationId"],
        events[1].data["operationId"]
    );
}

#[test]
fn untimed_completions_leave_the_open_episode_for_a_later_hook() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", None)], vec![]);
    let events = pass(
        &dir,
        vec![],
        vec![
            completion(None, "manual", false),
            completion(None, "manual", true),
        ],
    );
    assert!(events.is_empty(), "{events:?}");
    let persisted = active_record(&dir);
    assert_eq!(persisted["operationId"], opened[0].data["operationId"]);
    assert!(persisted.get("pending").is_none());

    let cleared = pass(&dir, vec![HookCompactionSignal::Clear { at: None }], vec![]);
    assert_eq!(
        phases(&cleared),
        vec![("cleared".to_string(), phases(&opened)[0].1.clone())],
    );
    assert_no_completion_payload(&cleared[0]);
    assert!(!dir.path().join("compaction-active.json").exists());
}

fn check_replacement_attribution(refusal: bool) {
    for trigger_b in ["manual", "auto"] {
        for (at, belongs_to_b) in [(15, false), (40, true)] {
            for split_passes in [false, true] {
                let dir = tempdir();
                let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
                let a = &opened[0].data;
                assert_eq!(a["startedAt"], 10);
                assert_eq!(active_record(&dir)["nativeStartedAt"], 10);

                let replacement_hooks = vec![
                    HookCompactionSignal::Clear { at: Some(20) },
                    start(trigger_b, Some(30)),
                ];
                let trigger = if belongs_to_b { trigger_b } else { "manual" };
                let transcript = vec![completion(Some(at), trigger, refusal)];
                let events = match (split_passes, belongs_to_b) {
                    (false, _) => pass(&dir, replacement_hooks, transcript),
                    (true, true) => {
                        let mut events = pass(&dir, replacement_hooks, vec![]);
                        assert_eq!(active_record(&dir)["nativeStartedAt"], 30);
                        events.extend(pass(&dir, vec![], transcript));
                        events
                    }
                    (true, false) => {
                        let mut events = pass(&dir, vec![], transcript);
                        events.extend(pass(&dir, replacement_hooks, vec![]));
                        events
                    }
                };

                assert_eq!(events.len(), if belongs_to_b { 3 } else { 2 });
                assert_eq!(events[0].data["operationId"], a["operationId"]);
                let b = &events[1].data;
                assert_eq!(b["phase"], "started");
                assert_eq!(b["trigger"], trigger_b);
                assert_eq!(b["startedAt"], 30);
                assert_ne!(b["operationId"], a["operationId"]);

                let closed = if belongs_to_b {
                    assert_eq!(events[0].data["phase"], "cleared");
                    assert_no_completion_payload(&events[0]);
                    assert!(!dir.path().join("compaction-active.json").exists());
                    assert_eq!(events[2].data["operationId"], b["operationId"]);
                    &events[2].data
                } else {
                    let persisted = active_record(&dir);
                    assert_eq!(persisted["operationId"], b["operationId"]);
                    assert_eq!(persisted["nativeStartedAt"], 30);
                    &events[0].data
                };
                assert_eq!(closed["trigger"], trigger);
                if refusal {
                    assert_eq!(closed["phase"], "cleared");
                    assert_eq!(closed["detail"], "Not enough messages to compact.");
                    assert!(closed.get("preTokens").is_none());
                } else {
                    assert_eq!(closed["phase"], "ended");
                    assert_eq!(closed["endedAt"], at);
                    assert_eq!(closed["preTokens"], 96000);
                    assert_eq!(closed["postTokens"], 12000);
                    assert_eq!(closed["durationMs"], 9000);
                }
            }
        }
    }
}

#[test]
fn a_boundary_ends_only_the_episode_open_at_its_time() {
    check_replacement_attribution(false);
}

#[test]
fn a_refusal_details_only_the_episode_open_at_its_time() {
    check_replacement_attribution(true);
}

#[test]
fn an_untimed_replacement_pass_drops_an_ambiguous_completion() {
    for refusal in [false, true] {
        for at in [None, Some(40)] {
            let dir = tempdir();
            let opened = pass(&dir, vec![start("manual", None)], vec![]);
            let events = pass(
                &dir,
                vec![
                    HookCompactionSignal::Clear { at: None },
                    start("manual", None),
                ],
                vec![completion(at, "manual", refusal)],
            );
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].data["phase"], "cleared");
            assert_eq!(events[0].data["operationId"], opened[0].data["operationId"]);
            assert_no_completion_payload(&events[0]);
            assert_eq!(events[1].data["phase"], "started");
            assert_eq!(
                active_record(&dir)["operationId"],
                events[1].data["operationId"],
            );
        }
    }
}

#[test]
fn known_hook_times_can_disambiguate_a_pass_with_legacy_hooks() {
    for (clear_at, start_b_at, at, belongs_to_b) in [
        (Some(20), None, 40, true),
        (None, Some(30), 15, false),
    ] {
        let dir = tempdir();
        let opened = pass(&dir, vec![start("manual", None)], vec![]);
        let events = pass(
            &dir,
            vec![
                HookCompactionSignal::Clear { at: clear_at },
                start("manual", start_b_at),
            ],
            vec![completion(Some(at), "manual", false)],
        );
        assert_eq!(events[0].data["operationId"], opened[0].data["operationId"]);
        assert_eq!(events[1].data["phase"], "started");
        if belongs_to_b {
            assert_eq!(events.len(), 3);
            assert_eq!(events[0].data["phase"], "cleared");
            assert_no_completion_payload(&events[0]);
            assert_eq!(events[2].data["phase"], "ended");
            assert_eq!(events[2].data["operationId"], events[1].data["operationId"]);
        } else {
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].data["phase"], "ended");
            assert_eq!(
                active_record(&dir)["operationId"],
                events[1].data["operationId"],
            );
        }
    }
}

#[test]
fn an_untimed_output_is_dropped_even_before_a_timed_boundary() {
    let dir = tempdir();
    let mut record = refusal_record();
    record.as_object_mut().unwrap().remove("timestamp");
    let marker = parse_transcript_value(&record).unwrap().compaction.unwrap();
    assert_eq!(marker.at_ms, None);
    let events = pass(
        &dir,
        vec![start("manual", Some(10)), start("manual", Some(30))],
        vec![
            Output {
                detail: marker.summary,
                at_ms: marker.at_ms,
            },
            completion(Some(15), "manual", false),
        ],
    );
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].data["phase"], "started");
    assert_eq!(events[1].data["phase"], "ended");
    assert_eq!(events[1].data["operationId"], events[0].data["operationId"]);
    assert_eq!(events[1].data["preTokens"], 96000);
    assert!(events[1].data.get("detail").is_none());
    assert_eq!(events[2].data["phase"], "started");
    assert_eq!(
        active_record(&dir)["operationId"],
        events[2].data["operationId"],
    );
}

#[test]
fn an_active_file_without_native_start_time_uses_the_single_candidate_rule() {
    for replacement in [false, true] {
        let dir = tempdir();
        let old = json!({"operationId": "cc-old", "trigger": "manual", "startedAt": 50});
        std::fs::write(dir.path().join("compaction-active.json"), old.to_string()).unwrap();
        let mut hooks = vec![HookCompactionSignal::Clear { at: None }];
        if replacement {
            hooks.push(start("manual", None));
        }
        let events = pass(&dir, hooks, vec![completion(Some(15), "manual", false)]);
        assert_eq!(events[0].data["operationId"], "cc-old");
        assert_eq!(events[0].data["startedAt"], 50);
        if replacement {
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].data["phase"], "cleared");
            assert_no_completion_payload(&events[0]);
            assert_eq!(
                active_record(&dir)["operationId"],
                events[1].data["operationId"],
            );
        } else {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].data["phase"], "ended");
            assert_eq!(events[0].data["preTokens"], 96000);
        }
    }
}

#[test]
fn completions_at_the_same_millisecond_as_a_hook_are_dropped() {
    for refusal in [false, true] {
        for at in [20, 30] {
            let dir = tempdir();
            let opened = pass(&dir, vec![start("manual", Some(10))], vec![]);
            let events = pass(
                &dir,
                vec![
                    HookCompactionSignal::Clear { at: Some(20) },
                    start("manual", Some(30)),
                ],
                vec![completion(Some(at), "manual", refusal)],
            );
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].data["phase"], "cleared");
            assert_eq!(events[0].data["operationId"], opened[0].data["operationId"]);
            assert_no_completion_payload(&events[0]);
            assert_eq!(events[1].data["phase"], "started");
            assert_eq!(
                active_record(&dir)["operationId"],
                events[1].data["operationId"],
            );
        }
    }
}

#[test]
fn completions_between_clear_and_start_find_no_open_episode() {
    let dir = tempdir();
    pass(&dir, vec![start("manual", Some(10))], vec![]);
    let events = pass(
        &dir,
        vec![
            HookCompactionSignal::Clear { at: Some(20) },
            start("manual", Some(30)),
        ],
        vec![
            completion(Some(24), "manual", false),
            completion(Some(25), "manual", true),
        ],
    );
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].data["phase"], "cleared");
    assert_no_completion_payload(&events[0]);
    assert_eq!(events[1].data["phase"], "started");
    assert_eq!(
        active_record(&dir)["operationId"],
        events[1].data["operationId"],
    );
}

#[test]
fn completions_at_or_before_a_reloaded_native_start_are_dropped() {
    let dir = tempdir();
    let opened = pass(&dir, vec![start("manual", Some(30))], vec![]);
    for at in [15, 30] {
        for refusal in [false, true] {
            let events = pass(&dir, vec![], vec![completion(Some(at), "manual", refusal)]);
            assert!(events.is_empty(), "{events:?}");
            assert_eq!(
                active_record(&dir)["operationId"],
                opened[0].data["operationId"],
            );
        }
    }
}

#[test]
fn multiple_episodes_settle_in_transcript_order() {
    for first_refused in [false, true] {
        for split_passes in [false, true] {
            let dir = tempdir();
            let mut transcript = vec![completion(Some(15), "manual", first_refused)];
            if first_refused {
                // A later boundary cannot replace the refusal which already closed the episode.
                transcript.push(completion(Some(16), "manual", false));
            }
            let start_a = start("manual", Some(10));
            let start_b = start("manual", Some(30));
            let end_b = completion(Some(35), "manual", false);
            let events = if split_passes {
                let mut events = pass(&dir, vec![start_a], vec![]);
                events.extend(pass(&dir, vec![start_b], transcript));
                events.extend(pass(&dir, vec![], vec![end_b]));
                events
            } else {
                transcript.push(end_b);
                pass(&dir, vec![start_a, start_b], transcript)
            };
            let seen = phases(&events);
            assert_eq!(seen.len(), 4, "{seen:?}");
            assert_eq!(seen[0].0, "started");
            assert_eq!(seen[1].0, if first_refused { "cleared" } else { "ended" });
            assert_eq!(seen[0].1, seen[1].1);
            if first_refused {
                assert_eq!(events[1].data["detail"], "Not enough messages to compact.");
            } else {
                assert_eq!(events[1].data["endedAt"], 15);
            }
            assert_eq!(seen[2].0, "started");
            assert_eq!(seen[3].0, "ended");
            assert_eq!(seen[2].1, seen[3].1);
            assert_ne!(seen[0].1, seen[2].1);
            assert_eq!(events[3].data["endedAt"], 35);
            assert!(!dir.path().join("compaction-active.json").exists());
        }
    }
}

#[test]
fn hook_command_writes_receive_time_as_a_json_number_or_null() {
    use std::process::{Command, Stdio};

    let dir = tempdir();
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_hooks".into()));
    let payload = json!({"session_id": NATIVE_SESSION, "trigger": "manual"});
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(hook_command(&paths.bridge_dir, "PreCompact"))
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{payload}").unwrap();
    assert!(child.wait().unwrap().success());

    let record: Value = serde_json::from_slice(&std::fs::read(paths.hook_log_path).unwrap()).unwrap();
    assert_eq!(record["event"], "PreCompact");
    assert_eq!(record["payload"], payload);
    let at = record.get("at").expect("hook receipt timestamp field");
    assert!(at.is_u64() || at.is_null(), "invalid receipt time: {at}");
}

#[test]
fn hook_receive_time_is_parsed_from_the_wrapper() {
    let mut record = json!({
        "event": "PreCompact",
        "at": 1_795_842_000_000u64,
        "payload": {"session_id": "claude-native-1", "trigger": "manual", "at": 123},
    });
    assert_eq!(
        parse_transcript_value(&record).unwrap().hook_at_ms,
        Some(1_795_842_000_000),
    );
    for invalid in [Value::Null, json!(-1), json!("123")] {
        record["at"] = invalid;
        assert_eq!(parse_transcript_value(&record).unwrap().hook_at_ms, None);
    }
    record.as_object_mut().unwrap().remove("at");
    assert_eq!(parse_transcript_value(&record).unwrap().hook_at_ms, None);
}

#[tokio::test]
async fn queued_prompt_after_session_start_compact_waits_for_boundary_flush() {
    // Live T-141 Gap 4 repro (cc-460fb94bf2fd9908):
    // 1. PreCompact opens the episode.
    // 2. Claude finishes compacting, fires SessionStart(source="compact") and a queued
    //    UserPromptSubmit into hooks.jsonl BEFORE flushing compact_boundary to the transcript.
    // 3. The next pass reads compact_boundary from the transcript (with timestamp < UserPromptSubmit).
    // The queued UserPromptSubmit must NOT prematurely clear the episode as failed; once
    // compact_boundary flushes, the episode must settle as `ended` with its token/duration metrics.
    let (fixture, store) = ForwarderFixture::new().await;
    let start_at: u64 = 1_796_726_498_104;
    let session_start_at: u64 = 1_796_726_603_179;
    let boundary_ts = "2026-12-08T10:43:23.201Z";
    let prompt_at: u64 = 1_796_726_603_272;

    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "PreCompact",
            "at": start_at,
            "payload": {
                "hook_event_name": "PreCompact",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "trigger": "manual",
            }
        }),
    );
    let pass1 = fixture.pass(&store, start_at + 10).await;
    assert_eq!(pass1.len(), 1);
    assert_eq!(pass1[0].data["phase"], "started");
    let op_id = pass1[0].data["operationId"].as_str().unwrap().to_string();

    // Pass 2: SessionStart(source="compact") + UserPromptSubmit arrive in hooks.jsonl while
    // Claude has not yet flushed compact_boundary to the transcript.
    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "SessionStart",
            "at": session_start_at,
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "source": "compact",
            }
        }),
    );
    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "UserPromptSubmit",
            "at": prompt_at,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "prompt_id": "437325bb-add4-4dcb-801d-5177aeaefee2",
                "prompt": "queued prompt right after compaction",
            }
        }),
    );
    let pass2 = fixture.pass(&store, prompt_at + 3).await;
    assert!(
        pass2.is_empty(),
        "UserPromptSubmit right after SessionStart(source=compact) must wait for compact_boundary instead of emitting cleared: {pass2:?}"
    );

    // Pass 3: 29ms later, Claude flushes compact_boundary into the transcript.
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": null,
            "logicalParentUuid": "p1",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b25c6472-915f-4962-a87a-9ac6c8c1e87f",
            "timestamp": boundary_ts,
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 432449,
                "postTokens": 26916,
                "durationMs": 105058,
            }
        }),
    );
    let pass3 = fixture.pass(&store, prompt_at + 50).await;
    assert_eq!(pass3.len(), 1, "expected single ended compaction event: {pass3:?}");
    assert_eq!(pass3[0].data["operationId"], op_id);
    assert_eq!(pass3[0].data["phase"], "ended");
    assert_eq!(pass3[0].data["preTokens"], 432449);
    assert_eq!(pass3[0].data["postTokens"], 26916);
    assert_eq!(pass3[0].data["durationMs"], 105058);
}

#[tokio::test]
async fn session_start_compact_grace_falls_back_to_ended_when_boundary_never_arrives() {
    let (fixture, store) = ForwarderFixture::new().await;
    let start_at: u64 = 1_796_726_498_104;
    let session_start_at: u64 = 1_796_726_603_179;
    let prompt_at: u64 = 1_796_726_603_272;

    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "PreCompact",
            "at": start_at,
            "payload": {
                "hook_event_name": "PreCompact",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "trigger": "manual",
            }
        }),
    );
    let pass1 = fixture.pass(&store, start_at + 10).await;
    let op_id = pass1[0].data["operationId"].as_str().unwrap().to_string();

    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "SessionStart",
            "at": session_start_at,
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "source": "compact",
            }
        }),
    );
    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "UserPromptSubmit",
            "at": prompt_at,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "prompt": "next prompt",
            }
        }),
    );
    assert!(fixture.pass(&store, prompt_at + 10).await.is_empty());

    // After the 5s flush grace elapses with no transcript boundary, settle cleanly as `ended`
    // (never `cleared`, because SessionStart(source="compact") already proved compaction applied)
    // and clean up compaction-active.json.
    let pass3 = fixture.pass(&store, prompt_at + 5_500).await;
    assert_eq!(pass3.len(), 1, "expected fallback ended event: {pass3:?}");
    assert_eq!(pass3[0].data["operationId"], op_id);
    assert_eq!(pass3[0].data["phase"], "ended");
    assert_eq!(pass3[0].data["endedAt"], session_start_at);
    assert!(pass3[0].data.get("preTokens").is_none());
    assert!(!fixture.compaction_path().exists());
}

#[tokio::test]
async fn same_pass_session_start_compact_boundary_and_queued_prompt_settles_ended() {
    let (fixture, store) = ForwarderFixture::new().await;
    let start_at: u64 = 1_796_726_498_104;
    let session_start_at: u64 = 1_796_726_603_179;
    let boundary_ts = "2026-12-08T10:43:23.201Z";
    let prompt_at: u64 = 1_796_726_603_272;

    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "PreCompact",
            "at": start_at,
            "payload": {
                "hook_event_name": "PreCompact",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "trigger": "manual",
            }
        }),
    );
    let pass1 = fixture.pass(&store, start_at + 10).await;
    let op_id = pass1[0].data["operationId"].as_str().unwrap().to_string();

    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "SessionStart",
            "at": session_start_at,
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "source": "compact",
            }
        }),
    );
    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "UserPromptSubmit",
            "at": prompt_at,
            "payload": {
                "hook_event_name": "UserPromptSubmit",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "prompt": "queued prompt",
            }
        }),
    );
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": null,
            "logicalParentUuid": "p1",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b25c6472-915f-4962-a87a-9ac6c8c1e87f",
            "timestamp": boundary_ts,
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 432449,
                "postTokens": 26916,
                "durationMs": 105058,
            }
        }),
    );
    let pass2 = fixture.pass(&store, prompt_at + 50).await;
    assert_eq!(pass2.len(), 1, "expected single ended event: {pass2:?}");
    assert_eq!(pass2[0].data["operationId"], op_id);
    assert_eq!(pass2[0].data["phase"], "ended");
    assert_eq!(pass2[0].data["preTokens"], 432449);
    assert_eq!(pass2[0].data["postTokens"], 26916);
    assert!(!fixture.compaction_path().exists());
}

#[test]
fn compact_summary_and_transcript_only_user_rows_are_never_operator_input() {
    use nexus_harness_claude::native::transcript::{
        parse_transcript_value, transcript_user_input, transcript_user_input_row, CompactionPhase,
    };
    use nexus_harness_claude::native::turn_observation::{
        parse_native_turn_record, ClaudeNativeTurnRecordKind,
    };

    let summary_row = json!({
        "type": "user",
        "isSidechain": false,
        "isCompactSummary": true,
        "isVisibleInTranscriptOnly": true,
        "sessionId": NATIVE_SESSION,
        "uuid": "sum-1",
        "parentUuid": "b-1",
        "promptId": "p-should-not-open-turn",
        "timestamp": "2026-11-25T15:41:05Z",
        "message": {
            "role": "user",
            "content": "This session is being continued from a previous conversation..."
        }
    });
    assert!(transcript_user_input(&summary_row).is_none());
    assert!(transcript_user_input_row(&summary_row).is_none());
    let turn_rec = parse_native_turn_record(&summary_row).unwrap();
    assert_eq!(turn_rec.kind, ClaudeNativeTurnRecordKind::Link);
    let parsed = parse_transcript_value(&summary_row).unwrap();
    let marker = parsed.compaction.expect("compaction summary marker");
    assert_eq!(marker.phase, CompactionPhase::Summary);
    assert_eq!(
        marker.summary.as_deref(),
        Some("This session is being continued from a previous conversation...")
    );

    let transcript_only_row = json!({
        "type": "user",
        "isSidechain": false,
        "isVisibleInTranscriptOnly": true,
        "sessionId": NATIVE_SESSION,
        "uuid": "vis-1",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": "internal transcript-only note"}]
        }
    });
    assert!(transcript_user_input(&transcript_only_row).is_none());
    assert!(transcript_user_input_row(&transcript_only_row).is_none());
}

#[tokio::test]
async fn same_pass_compact_boundary_and_summary_row_attach_summary_without_user_input() {
    let (fixture, store) = ForwarderFixture::new().await;
    let op_id = fixture.open_a(&store).await;
    let summary_text = "This session is being continued from a previous conversation: summary body.";
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": null,
            "logicalParentUuid": "p1",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b-same-pass",
            "timestamp": "1970-01-01T00:00:29.950Z",
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 120000,
                "postTokens": 18000,
                "durationMs": 4200,
            }
        }),
    );
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": "b-same-pass",
            "isSidechain": false,
            "isCompactSummary": true,
            "isVisibleInTranscriptOnly": true,
            "type": "user",
            "uuid": "sum-same-pass",
            "timestamp": "1970-01-01T00:00:29.960Z",
            "sessionId": NATIVE_SESSION,
            "message": {
                "role": "user",
                "content": summary_text
            }
        }),
    );
    let events = fixture.pass(&store, CUTOFF).await;
    assert_eq!(events.len(), 1, "expected single ended compaction event: {events:?}");
    assert_eq!(events[0].data["operationId"], op_id);
    assert_eq!(events[0].data["phase"], "ended");
    assert_eq!(events[0].data["summary"], summary_text);
    assert_eq!(events[0].data["preTokens"], 120000);
    assert!(!fixture.compaction_path().exists());
}

#[tokio::test]
async fn split_pass_compact_summary_row_attaches_to_previous_operation_id() {
    let (fixture, store) = ForwarderFixture::new().await;
    let op_id = fixture.open_a(&store).await;
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": null,
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b-split-pass",
            "timestamp": "1970-01-01T00:00:29.950Z",
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "auto",
                "preTokens": 140000,
                "postTokens": 21000,
                "durationMs": 5100,
            }
        }),
    );
    let pass1 = fixture.pass(&store, CUTOFF).await;
    assert_eq!(pass1.len(), 1, "pass 1 ended: {pass1:?}");
    assert_eq!(pass1[0].data["operationId"], op_id);
    assert_eq!(pass1[0].data["phase"], "ended");
    assert!(pass1[0].data.get("summary").is_none());
    assert!(!fixture.compaction_path().exists());

    let summary_text = "Split-pass compaction summary attached by operationId.";
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": "b-split-pass",
            "isSidechain": false,
            "isCompactSummary": true,
            "isVisibleInTranscriptOnly": true,
            "type": "user",
            "uuid": "sum-split-pass",
            "timestamp": "1970-01-01T00:00:29.980Z",
            "sessionId": NATIVE_SESSION,
            "message": {
                "role": "user",
                "content": summary_text
            }
        }),
    );
    let pass2 = fixture.pass(&store, CUTOFF + 1000).await;
    assert_eq!(pass2.len(), 1, "pass 2 summary update: {pass2:?}");
    assert_eq!(pass2[0].data["operationId"], op_id);
    assert_eq!(pass2[0].data["phase"], "ended");
    assert_eq!(pass2[0].data["summary"], summary_text);
    assert_eq!(pass2[0].data["preTokens"], 140000);
}

#[tokio::test]
async fn split_pass_summary_for_previous_episode_does_not_attach_to_next_episode_boundary() {
    let (fixture, store) = ForwarderFixture::new().await;
    let op_a = fixture.open_a(&store).await;
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": null,
            "logicalParentUuid": "p1",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b-first",
            "timestamp": "1970-01-01T00:00:29.950Z",
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 110000,
                "postTokens": 19000,
                "durationMs": 3100,
            }
        }),
    );
    let pass1 = fixture.pass(&store, CUTOFF).await;
    assert_eq!(pass1.len(), 1, "pass 1 ended A: {pass1:?}");
    assert_eq!(pass1[0].data["operationId"], op_a);
    assert_eq!(pass1[0].data["phase"], "ended");
    assert!(pass1[0].data.get("summary").is_none());

    // Pass 2 reads A's split-pass summary FIRST, followed in transcript order by episode B's
    // PreCompact + compact_boundary (without B's summary yet). A's summary must stay on op_a
    // and never land on op_b.
    let summary_a = "Summary belonging strictly to first compaction.";
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": "b-first",
            "isSidechain": false,
            "isCompactSummary": true,
            "isVisibleInTranscriptOnly": true,
            "type": "user",
            "uuid": "sum-first",
            "timestamp": "1970-01-01T00:00:29.980Z",
            "sessionId": NATIVE_SESSION,
            "message": {
                "role": "user",
                "content": summary_a
            }
        }),
    );
    append_record(
        &fixture.paths.hook_log_path,
        &json!({
            "event": "PreCompact",
            "at": CUTOFF + 200,
            "payload": {
                "hook_event_name": "PreCompact",
                "session_id": NATIVE_SESSION,
                "transcript_path": fixture.transcript,
                "trigger": "manual",
            }
        }),
    );
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": "sum-first",
            "isSidechain": false,
            "type": "system",
            "subtype": "compact_boundary",
            "content": "Conversation compacted",
            "uuid": "b-second",
            "timestamp": "1970-01-01T00:00:30.400Z",
            "sessionId": NATIVE_SESSION,
            "compactMetadata": {
                "trigger": "manual",
                "preTokens": 130000,
                "postTokens": 22000,
                "durationMs": 4200,
            }
        }),
    );
    let pass2 = fixture.pass(&store, CUTOFF + 1000).await;
    assert_eq!(pass2.len(), 3, "expected A summary + B started + B ended: {pass2:?}");
    assert_eq!(pass2[0].data["operationId"], op_a);
    assert_eq!(pass2[0].data["phase"], "ended");
    assert_eq!(pass2[0].data["summary"], summary_a);
    assert_eq!(pass2[1].data["phase"], "started");
    let op_b = pass2[1].data["operationId"].as_str().unwrap().to_string();
    assert_ne!(op_a, op_b);
    assert_eq!(pass2[2].data["operationId"], op_b);
    assert_eq!(pass2[2].data["phase"], "ended");
    assert!(
        pass2[2].data.get("summary").is_none(),
        "A's summary must never attach to B's boundary: {:?}",
        pass2[2]
    );

    // Pass 3: B's own summary arrives and attaches to op_b.
    let summary_b = "Summary belonging strictly to second compaction.";
    append_record(
        &fixture.transcript,
        &json!({
            "parentUuid": "b-second",
            "isSidechain": false,
            "isCompactSummary": true,
            "isVisibleInTranscriptOnly": true,
            "type": "user",
            "uuid": "sum-second",
            "timestamp": "1970-01-01T00:00:30.450Z",
            "sessionId": NATIVE_SESSION,
            "message": {
                "role": "user",
                "content": summary_b
            }
        }),
    );
    let pass3 = fixture.pass(&store, CUTOFF + 2000).await;
    assert_eq!(pass3.len(), 1, "pass 3 summary B: {pass3:?}");
    assert_eq!(pass3[0].data["operationId"], op_b);
    assert_eq!(pass3[0].data["phase"], "ended");
    assert_eq!(pass3[0].data["summary"], summary_b);
}

#[tokio::test]
async fn summary_arriving_during_boundary_grace_persists_until_grace_emits_ended() {
    let (fixture, store) = ForwarderFixture::new().await;
    let op_id = fixture.open_a(&store).await;

    // Confirm compaction took effect via SessionStart(source="compact"), then emit a prompt hook
    // to enter the boundary-flush grace window (still active, no last_ended yet).
    let hook_log = &fixture.paths.hook_log_path;
    append_record(
        hook_log,
        &json!({
            "event": "SessionStart",
            "at": CUTOFF + 100,
            "payload": {"session_id": NATIVE_SESSION, "source": "compact"},
        }),
    );
    append_record(hook_log, &prompt_hook(Some(CUTOFF + 200)));
    let grace_summary = "Summary persisted while awaiting boundary flush.";
    append_record(
        &fixture.transcript,
        &json!({
            "isSidechain": false,
            "isCompactSummary": true,
            "isVisibleInTranscriptOnly": true,
            "type": "user",
            "uuid": "sum-during-grace",
            "timestamp": "1970-01-01T00:00:30.250Z",
            "sessionId": NATIVE_SESSION,
            "message": {
                "role": "user",
                "content": grace_summary
            }
        }),
    );

    // Poll 1: inside boundary grace (200..5200 ms) — must hold operation open without losing summary.
    let during_grace = fixture.pass(&store, CUTOFF + 1000).await;
    assert!(
        during_grace.is_empty(),
        "expected operation to stay open during grace, got {during_grace:?}"
    );

    // Poll 2: past boundary grace (>= 5200 ms) — emits ended WITH the persisted summary.
    let after_grace = fixture.pass(&store, CUTOFF + 6000).await;
    assert_eq!(after_grace.len(), 1, "expected single ended event: {after_grace:?}");
    assert_eq!(after_grace[0].data["operationId"], op_id);
    assert_eq!(after_grace[0].data["phase"], "ended");
    assert_eq!(after_grace[0].data["summary"], grace_summary);
}

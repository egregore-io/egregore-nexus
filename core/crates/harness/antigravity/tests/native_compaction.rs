//! T-395: keyed agy compaction episodes: PreInvocation `/compact` starts one, the transcript
//! CHECKPOINT with the same step ends it, an unmatched CHECKPOINT is an automatic compaction,
//! and an open episode with no checkpoint clears on the next prompt or terminal Stop.
//!
//! Run: `cargo test -p nexus-harness-antigravity --test native_compaction`

use nexus_contracts::AgentUpdateKind;
use nexus_harness_antigravity::native::compaction::settle;
use nexus_harness_antigravity::native::transcript::{
    parse_hook_record, parse_transcript_value, AntigravityHookRecord, AntigravityTranscriptRecord,
};
use serde_json::json;

const CONV: &str = "7b7c6482-0000-4000-8000-000000000001";

struct TempDir(std::path::PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn tempdir() -> TempDir {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "t395-agy-{}-{}",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    TempDir(dir)
}

fn pre(input: &str, steps: &str) -> AntigravityHookRecord {
    parse_hook_record(
        &json!({ "event": "PreInvocation", "payload": {
            "conversationId": CONV, "invocationNum": 0, "initialNumSteps": steps, "lastUserInput": input
        }}),
        1,
    )
}
fn stop() -> AntigravityHookRecord {
    parse_hook_record(
        &json!({ "event": "Stop", "payload": { "conversationId": CONV, "fullyIdle": true, "terminationReason": "TERMINAL_CUSTOM_HOOK" }}),
        2,
    )
}
fn checkpoint(step: u64) -> AntigravityTranscriptRecord {
    parse_transcript_value(&json!({
        "step_index": step, "source": "SYSTEM", "type": "CHECKPOINT", "status": "DONE",
        "created_at": "2026-11-25T15:41:04Z", "input_tokens": 139230, "output_tokens": 3676,
        "content": "# Resuming from a compaction\n\n..."
    }))
    .unwrap()
}

fn phases(
    events: &[nexus_harness_antigravity::native::codec::AntigravityNativeEvent],
) -> Vec<(String, String, String)> {
    events
        .iter()
        .map(|e| {
            assert_eq!(e.kind, AgentUpdateKind::Compaction);
            assert_eq!(e.data["source"], "agy-native");
            (
                e.data["phase"].as_str().unwrap().to_string(),
                e.data["operationId"].as_str().unwrap().to_string(),
                e.data["trigger"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[test]
fn hook_records_carry_initial_num_steps_as_string_or_number() {
    assert_eq!(pre("/compact", "6384").initial_num_steps, Some(6384));
    let numeric = parse_hook_record(
        &json!({ "event": "PreInvocation", "payload": { "conversationId": CONV, "invocationNum": 0, "initialNumSteps": 12 }}),
        1,
    );
    assert_eq!(numeric.initial_num_steps, Some(12));
}

#[test]
fn a_typed_compact_and_its_checkpoint_pair_on_one_operation_id() {
    let dir = tempdir();
    let (p, s) = (pre("/compact", "6384"), stop());
    let events = settle(&dir.0, Some(CONV), &[&p, &s], &[checkpoint(6384)]);
    let id = format!("agy-{CONV}-6384");
    assert_eq!(
        phases(&events),
        vec![
            ("started".into(), id.clone(), "manual".into()),
            ("ended".into(), id, "manual".into())
        ]
    );
    assert_eq!(events[1].data["preTokens"], 139230);
    assert_eq!(
        events[1].data["summary"],
        "# Resuming from a compaction\n\n..."
    );
    let cp = checkpoint(6384);
    assert!(cp.content.is_none());
    assert!(cp.user_prompt.is_none());
    assert!(!dir.0.join("compaction-active.json").exists());
}

#[test]
fn a_compact_with_a_message_started_in_one_pass_ends_in_the_next() {
    let dir = tempdir();
    let p = pre("/compact what changed?", "40");
    let first = settle(&dir.0, Some(CONV), &[&p], &[]);
    assert_eq!(phases(&first)[0].0, "started");
    let second = settle(&dir.0, Some(CONV), &[], &[checkpoint(40)]);
    assert_eq!(
        phases(&second),
        vec![("ended".into(), format!("agy-{CONV}-40"), "manual".into())]
    );
}

#[test]
fn a_checkpoint_with_no_typed_compact_is_an_automatic_compaction() {
    let dir = tempdir();
    let p = pre("keep going", "487");
    let events = settle(&dir.0, Some(CONV), &[&p], &[checkpoint(488)]);
    let id = format!("agy-{CONV}-488");
    assert_eq!(
        phases(&events),
        vec![
            ("started".into(), id.clone(), "auto".into()),
            ("ended".into(), id, "auto".into())
        ]
    );
    assert_eq!(events[0].data["startedAt"], 1_795_621_264_000u64);
}

#[test]
fn esc_or_a_kill_without_a_checkpoint_clears_on_the_next_prompt_or_stop() {
    let dir = tempdir();
    let p = pre("/compact", "90");
    settle(&dir.0, Some(CONV), &[&p], &[]);
    let next = pre("hello again", "91");
    let events = settle(&dir.0, Some(CONV), &[&next], &[]);
    assert_eq!(
        phases(&events),
        vec![("cleared".into(), format!("agy-{CONV}-90"), "manual".into())]
    );
    let s = stop();
    assert!(settle(&dir.0, Some(CONV), &[&s], &[]).is_empty());
}

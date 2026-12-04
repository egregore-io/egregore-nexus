use super::*;

pub(super) const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_millis(300);
pub(super) const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_millis(1_500);
pub(super) const MODEL_QUEUE_LANE_WAIT: Duration = Duration::from_millis(300);
pub(super) const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_millis(50);

#[test]
fn claude_lifecycle_stats_rearm_delivery() {
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        session_start_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        turn_end_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        compaction_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        user_input_events: 1,
        ..Default::default()
    }));
    assert!(!should_ring_delivery_for_stats(ClaudeForwarderStats {
        text_events: 1,
        ..Default::default()
    }));
}

#[test]
fn claude_lifecycle_stats_select_archive_event() {
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            session_start_events: 1,
            ..Default::default()
        }),
        Some("SessionStart".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Stop".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            compaction_events: 1,
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Compact".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            user_input_events: 1,
            ..Default::default()
        }),
        None
    );
}

// T-937: metadata from the real native interruption recorded 66 ms after the Stop request.
// Identifiers and input/output bodies are minimized; only native relationships/time survive.
const NATIVE_INTERRUPTION: &str =
    include_str!("../fixtures/claude-interruption-minimized.jsonl");

struct Modelcapture {
    profile: nexus_contracts::model_report::ModelProfileIdentity,
}
impl nexus_contracts::model_report::ModelObservationSink for Modelcapture {
    fn accepts_profile(
        &self,
        profile: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.profile.matches(profile)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "native"
    }
    fn observe(&self, _update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        true
    }
    fn revoke(&self) {}
}

fn native_rows() -> Vec<Value> {
    NATIVE_INTERRUPTION
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn hook_case(prompt: &str, offset: u64, at: u64) -> ClaudeHookRecord {
    nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event":"UserPromptSubmit", "at":at,
            "payload":{"session_id":"native","prompt_id":prompt,"prompt":"[redacted]"}
        }),
        offset,
    )
}

fn owner_case(path: &Path) -> ClaudeTurnCompletion {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));
    owner.observe_hooks(
        &[hook_case("prompt-old", 100, 1796265008181)],
        Some(100),
        true,
    );
    owner
}

fn write_rows(path: &Path, rows: &[Value]) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    for row in rows {
        writeln!(file, "{row}").unwrap();
    }
}

fn poll_case(owner: &ClaudeTurnCompletion, path: &Path) {
    let read = ClaudeTranscriptRead::open(path).unwrap();
    let floor = owner.model_byte_floor(path).unwrap();
    owner.observe_models(path, &read.response_models_after(floor), Some(&read), true);
}

#[test]
fn structured_native_interruption_ends_exact_open_claude_turn_without_stop_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let rows = native_rows();
    write_rows(&path, &rows[..2]);
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    let before = owner.snapshot();
    write_rows(&path, &rows[2..]);
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "native harness interruption at +66 ms is terminal without a later Stop hook"
    );
    assert!(!owner.has_open_turn());
    assert!(owner.snapshot() > before);
    let terminal_generation = owner.snapshot();
    write_rows(&path, &rows[2..]);
    poll_case(&owner, &path);
    assert_eq!(
        owner.snapshot(),
        terminal_generation,
        "duplicate native interruption is not another boundary"
    );
    // Replaying the opened source cannot terminalize a later hook prompt.
    owner.observe_hooks(
        &[hook_case("prompt-new", 200, 1796265012813)],
        Some(200),
        true,
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );
}

#[test]
fn native_interruption_rejects_plaintext_foreign_stale_and_wrong_ancestry() {
    for case in [
        "plaintext",
        "foreign",
        "sidechain",
        "wrong-message",
        "wrong-parent",
        "wrong-prompt",
        "old-time",
        "non-harness",
        "conflicting-root",
        "duplicate-record-id",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let mut rows = native_rows();
        let terminal = &mut rows[2];
        match case {
            "plaintext" => {
                terminal
                    .as_object_mut()
                    .unwrap()
                    .remove("interruptedMessageId");
                terminal["message"]["content"] =
                    json!([{"type":"text","text":"[Request interrupted by user]"}]);
            }
            "foreign" => terminal["sessionId"] = json!("foreign-root"),
            "sidechain" => terminal["isSidechain"] = json!(true),
            "wrong-message" => terminal["interruptedMessageId"] = json!("different-api-message"),
            "wrong-parent" => terminal["parentUuid"] = json!("root-user-old"),
            "wrong-prompt" => terminal["promptId"] = json!("different-prompt"),
            "old-time" => terminal["timestamp"] = json!("2026-12-03T02:30:08.000Z"),
            "non-harness" => terminal["rowSource"] = json!("user"),
            "conflicting-root" => terminal["session_id"] = json!("foreign-root"),
            "duplicate-record-id" => terminal["uuid"] = json!("assistant-old"),
            _ => unreachable!(),
        }
        write_rows(&path, &rows);
        poll_case(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "{case} cannot prove native termination"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "{case}"
        );
    }
}

#[test]
fn old_interruption_never_closes_newer_hook_or_native_input() {
    for hook_already_arrived in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let mut rows = native_rows();
        rows.push(json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"interrupt-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}));
        if hook_already_arrived {
            owner.observe_hooks(
                &[hook_case("prompt-new", 200, 1796265013407)],
                Some(200),
                true,
            );
        }
        write_rows(&path, &rows);
        poll_case(&owner, &path);
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "the +66 ms old interruption must not close the +107 ms new native input"
        );
        if hook_already_arrived {
            assert!(owner.has_open_turn());
        } else {
            assert_eq!(
                owner.observe_turn().state,
                nexus_contracts::TurnState::Unknown
            );
            owner.observe_hooks(
                &[hook_case("prompt-new", 200, 1796265013407)],
                Some(200),
                true,
            );
            assert_eq!(
                owner.observe_turn().state,
                nexus_contracts::TurnState::NativeOpen
            );
        }
    }
}

#[test]
fn native_interruption_respects_eof_history_and_exact_source_continuity() {
    for case in [
        "historical",
        "foreign-path",
        "replaced-file",
        "changed-prefix",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        if case == "historical" {
            write_rows(&path, &native_rows());
        }
        let owner = owner_case(&path);
        match case {
            "historical" => poll_case(&owner, &path),
            "foreign-path" => {
                let other = dir.path().join("foreign.jsonl");
                std::fs::write(&other, NATIVE_INTERRUPTION).unwrap();
                let read = ClaudeTranscriptRead::open(&other).unwrap();
                owner.observe_models(&other, &read.response_models_after(0), Some(&read), true);
            }
            "replaced-file" => {
                std::fs::rename(&path, dir.path().join("old.jsonl")).unwrap();
                std::fs::write(&path, NATIVE_INTERRUPTION).unwrap();
                poll_case(&owner, &path);
            }
            "changed-prefix" => {
                write_rows(&path, &native_rows()[..2]);
                poll_case(&owner, &path);
                let bytes = std::fs::read(&path).unwrap();
                let mut changed = bytes.clone();
                let position = changed
                    .windows(b"api-old".len())
                    .position(|w| w == b"api-old")
                    .unwrap();
                changed[position] = b'z';
                std::fs::write(&path, &changed).unwrap();
                write_rows(&path, &native_rows()[2..]);
                poll_case(&owner, &path);
            }
            _ => unreachable!(),
        }
        assert!(
            owner.has_open_turn(),
            "{case} is not live terminal authority"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle,
            "{case}"
        );
    }
}

#[test]
fn partial_native_tail_never_promotes_interrupted_owner_to_verified_idle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(&path, &native_rows());
    let read = ClaudeTranscriptRead::open(&path).unwrap();
    owner.observe_models(&path, &read.response_models_after(0), Some(&read), false);
    assert!(
        owner.has_open_turn(),
        "a partial tail may hide a newer native input"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn native_interruption_ancestry_capacity_exhaustion_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let mut rows = native_rows();
    rows.pop();
    let mut parent = "assistant-old".to_owned();
    for index in 0..4097 {
        let id = format!("link-{index}");
        rows.push(
            json!({"type":"system","isSidechain":false,"sessionId":"native","uuid":id,
            "parentUuid":parent,"timestamp":"2026-12-03T02:30:10.000Z"}),
        );
        parent = id;
    }
    rows.push(
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"last-assistant",
        "parentUuid":parent,"timestamp":"2026-12-03T02:30:11.000Z",
        "message":{"role":"assistant","id":"last-api","content":[]}}),
    );
    let mut terminal = native_rows().pop().unwrap();
    terminal["parentUuid"] = json!("last-assistant");
    terminal["interruptedMessageId"] = json!("last-api");
    rows.push(terminal);
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert!(
        owner.has_open_turn(),
        "capacity exhaustion must never evict ancestry and accept an old marker as fresh"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[path = "claude_stop_fast_poll.rs"]
mod stop_fast_poll_tests;

#[path = "claude_stop_gap_resets.rs"]
mod stop_gap_reset_tests;

#[test]
fn malformed_middle_cannot_hide_new_input_after_native_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(&path, &native_rows());
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "not-json").unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
        "parentUuid":"interrupt-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
        "message":{"role":"user","content":"[redacted]"}})
    )
    .unwrap();
    drop(file);
    // The existing model scanner recovers after malformed lines and reports EOF. The typed
    // turn scanner must independently refuse terminal authority rather than inherit that EOF.
    let read = ClaudeTranscriptRead::open(&path).unwrap();
    let models = read.response_models_after(0);
    assert_eq!(read.scanned_end(), read.len());
    owner.observe_models(&path, &models, Some(&read), true);
    assert!(
        owner.has_open_turn(),
        "unread turn metadata cannot prove absence of a newer native input"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn corrupt_first_record_between_polls_blocks_later_old_interruption() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let old = native_rows();
    write_rows(&path, &old[..2]);
    poll_case(&owner, &path);
    let anchored_floor = owner.model_byte_floor(&path).unwrap();
    assert!(owner.has_open_turn());

    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "not-json").unwrap();
    writeln!(
        file,
        "{}",
        json!({
            "type":"user", "isSidechain":false, "sessionId":"native",
            "uuid":"root-user-new", "parentUuid":"assistant-old", "promptId":"prompt-new",
            "timestamp":"2026-12-03T02:30:12.813Z", "message":{"role":"user","content":"[redacted]"}
        })
    )
    .unwrap();
    drop(file);
    // The production tail begins after the previously anchored input/assistant. Corruption
    // is its FIRST row, so this pass has no typed records and cannot enter native authority.
    let read = ClaudeTranscriptRead::open_tail(&path, anchored_floor, 1_048_576).unwrap();
    let (typed, complete) = read.native_turn_records_after(anchored_floor);
    assert!(typed.is_empty());
    assert!(!complete);
    let models = read.response_models_after(anchored_floor);
    assert_eq!(read.scanned_end(), read.len());
    owner.observe_models(&path, &models, Some(&read), true);
    let skipped_floor = owner.model_byte_floor(&path).unwrap();
    assert_eq!(skipped_floor, read.len());
    assert!(skipped_floor > anchored_floor);

    // A later complete tail can contain only the old interruption. Advancing the model
    // watermark over the corrupt pass must not restore that old prompt's terminal authority.
    write_rows(&path, &old[2..]);
    let read = ClaudeTranscriptRead::open_tail(&path, skipped_floor, 1_048_576).unwrap();
    let (typed, complete) = read.native_turn_records_after(skipped_floor);
    assert_eq!(typed.len(), 1);
    assert!(complete);
    owner.observe_models(
        &path,
        &read.response_models_after(skipped_floor),
        Some(&read),
        true,
    );
    assert!(
        owner.has_open_turn(),
        "an empty corrupt poll must poison old interruption ancestry"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn old_root_replay_cannot_reanchor_after_a_newer_native_input() {
    for split_pass in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let old = native_rows();
        write_rows(&path, &old[..2]);
        if split_pass {
            poll_case(&owner, &path);
        }
        write_rows(
            &path,
            &[
                json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"assistant-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"[redacted]"}}),
            ],
        );
        if split_pass {
            poll_case(&owner, &path);
        }
        // Exact old native rows copied beyond the current append floor are still historical.
        write_rows(&path, &old);
        poll_case(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "old copied ancestry cannot close work accepted for a newer native prompt"
        );
        assert_ne!(
            owner.observe_turn().state,
            nexus_contracts::TurnState::VerifiedIdle
        );
    }
}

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
const NATIVE_INTERRUPTION: &str = include_str!("../fixtures/claude-interruption-minimized.jsonl");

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
fn stop_snapshot_cannot_settle_after_new_native_input_before_its_hook() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();
    let rows = vec![
        native_rows()[0].clone(),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );
    assert!(
        owner.has_open_turn(),
        "the predecessor's submit hook is still the latest hook"
    );

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a prior Stop snapshot cannot publish idle across a newer native input"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );
}

#[test]
fn stop_snapshot_cannot_settle_after_distinct_input_in_the_same_millisecond() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let old = native_rows()[0].clone();
    write_rows(&path, std::slice::from_ref(&old));
    poll_case(&owner, &path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    write_rows(
        &path,
        &[json!({
            "type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
            "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":old["timestamp"],
            "message":{"role":"user", "content":"a distinct queued prompt"}
        })],
    );
    poll_case(&owner, &path);
    assert!(
        owner.has_open_turn(),
        "the new submit hook has not arrived yet"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );

    assert!(
        !owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a distinct native input invalidates the prior Stop even at the same timestamp"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );
}

#[test]
fn stop_cannot_settle_hook_when_native_input_was_already_ahead_at_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    write_rows(
        &path,
        &[
            native_rows()[0].clone(),
            json!({"type":"user", "isSidechain":false, "sessionId":"native", "uuid":"root-user-new",
            "parentUuid":"root-user-old", "promptId":"prompt-new", "timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user", "content":"a distinct queued prompt"}}),
        ],
    );
    poll_case(&owner, &path);
    assert!(
        owner.has_open_turn(),
        "the new submit hook has not arrived yet"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );

    if let Some(stop) = owner.open_turn_snapshot_for_stop() {
        assert!(
            !owner.close_interrupted_open_turn_returned_to_composer(&stop),
            "a new Stop snapshot cannot prove idle for a stale hook when native input is ahead"
        );
    }
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );
}

#[test]
fn stop_can_settle_after_first_native_root_for_the_same_open_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let stop = owner.open_turn_snapshot_for_stop().unwrap();

    write_rows(&path, &native_rows()[..1]);
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );
    assert!(
        owner.close_interrupted_open_turn_returned_to_composer(&stop),
        "a delayed matching native root confirms the captured prompt, not a successor"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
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

fn bridge_paths(dir: &Path) -> ClaudeNativeBridgePaths {
    ClaudeNativeBridgePaths {
        bridge_dir: dir.to_path_buf(),
        settings_path: dir.join("settings.json"),
        hook_log_path: dir.join("hooks.jsonl"),
        message_delta_log_path: dir.join("message_display.jsonl"),
        identity_path: dir.join("identity.env"),
        statusline_path: dir.join("statusline.json"),
    }
}

fn append_session_start(hooks_path: &Path, sid: &str, transcript: &Path) -> ClaudeHookRecord {
    use std::io::Write;
    let payload = json!({
        "event": "SessionStart",
        "at": 1796695280838_u64,
        "payload": {
            "session_id": sid,
            "transcript_path": transcript.to_string_lossy(),
            "source": "resume"
        }
    });
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(hooks_path)
        .unwrap();
    writeln!(file, "{payload}").unwrap();
    drop(file);
    let end_offset = std::fs::metadata(hooks_path).unwrap().len();
    nexus_harness_claude::native::transcript::parse_hook_record(&payload, end_offset)
}

#[test]
fn deferred_attach_binds_same_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let transcript = dir.path().join("seed-session.jsonl");
    std::fs::write(&transcript, "").unwrap();
    // Pre-existing historical hook record before cold respawn.
    let _old = append_session_start(&paths.hook_log_path, "seed-session", &transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("seed-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    // Simulate cold-boot defer_online window: fresh SessionStart arrives and forwarder advances
    // state.offset past it BEFORE model reporting is attached.
    let fresh = append_session_start(&paths.hook_log_path, "seed-session", &transcript);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[fresh], Some(file_len), true);

    let captured = owner.capture_model_source(&paths, None).unwrap();
    match captured {
        ClaudeModelSource::Ready(source) => {
            assert_eq!(source.root(), "seed-session");
        }
        ClaudeModelSource::Pending { .. } => {
            panic!("T-1130: deferred attach must bind same-ID SessionStart observed before Online");
        }
    }
}

#[test]
fn deferred_attach_binds_rotated_id_session_start_seen_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let old_transcript = dir.path().join("old-session.jsonl");
    let new_transcript = dir.path().join("rotated-session.jsonl");
    std::fs::write(&old_transcript, "").unwrap();
    std::fs::write(&new_transcript, "").unwrap();
    let _old = append_session_start(&paths.hook_log_path, "old-session", &old_transcript);

    let owner = ClaudeTurnCompletion::for_resume(
        Some("old-session".into()),
        Some(paths.hook_log_path.clone()),
    );
    let fresh = append_session_start(&paths.hook_log_path, "rotated-session", &new_transcript);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[fresh], Some(file_len), true);

    let captured = owner
        .capture_model_source(&paths, Some(("old-session", old_transcript.as_path())))
        .unwrap();
    match captured {
        ClaudeModelSource::Ready(source) => {
            assert_eq!(source.root(), "rotated-session");
        }
        ClaudeModelSource::Pending { .. } => {
            panic!("T-1130: deferred attach must bind rotated SessionStart observed before Online");
        }
    }
}

#[test]
fn deferred_attach_fails_closed_on_conflicting_session_starts_before_online() {
    let dir = tempfile::tempdir().unwrap();
    let paths = bridge_paths(dir.path());
    let t_a = dir.path().join("sid-a.jsonl");
    let t_b = dir.path().join("sid-b.jsonl");
    std::fs::write(&t_a, "").unwrap();
    std::fs::write(&t_b, "").unwrap();
    std::fs::write(&paths.hook_log_path, "").unwrap();

    let owner = ClaudeTurnCompletion::for_resume(
        Some("sid-seed".into()),
        Some(paths.hook_log_path.clone()),
    );
    let r1 = append_session_start(&paths.hook_log_path, "sid-a", &t_a);
    let r2 = append_session_start(&paths.hook_log_path, "sid-b", &t_b);
    let file_len = std::fs::metadata(&paths.hook_log_path).unwrap().len();
    owner.observe_hooks(&[r1, r2], Some(file_len), true);

    let err = owner.capture_model_source(&paths, None);
    assert!(
        err.is_err(),
        "T-1130: conflicting fresh SessionStart IDs before deferred attach must still fail closed"
    );
}

#[test]
fn claude_21334_attachment_chain_and_tool_use_interrupt_closes_open_turn() {
    // Real Claude Code 2.1.334 transcript shape observed on live sessions:
    // 1. `user` input row at T
    // 2. `attachment` rows chained via parentUuid with timestamps slightly earlier than `user`
    // 3. `assistant` row (tool_use) parented to the last `attachment`
    // 4. `user` tool_result row (`Link`) parented to `assistant`
    // 5. `user` harness interruption row (`interruptedMessageId` matching `assistant`) parented to `tool_result`
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let rows = vec![
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "u-root",
            "parentUuid": null,
            "promptId": "prompt-old",
            "timestamp": "2026-12-03T02:30:08.500Z",
            "message": {"role": "user", "content": "run a command"}
        }),
        json!({
            "type": "attachment",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "att-1",
            "parentUuid": "u-root",
            "timestamp": "2026-12-03T02:30:08.467Z"
        }),
        json!({
            "type": "attachment",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "att-2",
            "parentUuid": "att-1",
            "timestamp": "2026-12-03T02:30:08.520Z"
        }),
        json!({
            "type": "assistant",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "asst-1",
            "parentUuid": "att-2",
            "timestamp": "2026-12-03T02:30:09.100Z",
            "message": {
                "id": "msg-tool-1",
                "role": "assistant",
                "model": "claude-opus-5-5",
                "content": [{"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "sleep 10"}}]
            }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "tool-res-1",
            "parentUuid": "asst-1",
            "promptId": "prompt-old",
            "timestamp": "2026-12-03T02:30:10.000Z",
            "message": {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": "rejected"}]
            }
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "int-1",
            "parentUuid": "tool-res-1",
            "promptId": "prompt-old",
            "rowSource": "harness",
            "interruptedMessageId": "msg-tool-1",
            "timestamp": "2026-12-03T02:30:10.005Z",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]
            }
        }),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert!(
        !owner.has_open_turn(),
        "T-1254: attachment chain + tool_result + harness interruption must close the open turn"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn attachment_chain_rejects_stale_assistant_message_id_and_sidechain_links() {
    for case in [
        "stale-earlier-msg",
        "sidechain-attachment",
        "backdated-interrupt",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native.jsonl");
        std::fs::write(&path, "").unwrap();
        let owner = owner_case(&path);
        let mut rows = vec![
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "u-root",
                "parentUuid": null,
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:08.500Z",
                "message": {"role": "user", "content": "step"}
            }),
            json!({
                "type": "attachment",
                "isSidechain": case == "sidechain-attachment",
                "sessionId": "native",
                "uuid": "att-1",
                "parentUuid": "u-root",
                "timestamp": "2026-12-03T02:30:08.480Z"
            }),
            json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "asst-1",
                "parentUuid": "att-1",
                "timestamp": "2026-12-03T02:30:09.000Z",
                "message": {"id": "msg-1", "role": "assistant", "model": "claude-opus-5-5", "content": []}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "tr-1",
                "parentUuid": "asst-1",
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:09.200Z",
                "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]}
            }),
            json!({
                "type": "assistant",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "asst-2",
                "parentUuid": "tr-1",
                "timestamp": "2026-12-03T02:30:09.500Z",
                "message": {"id": "msg-2", "role": "assistant", "model": "claude-opus-5-5", "content": []}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "tr-2",
                "parentUuid": "asst-2",
                "promptId": "prompt-old",
                "timestamp": "2026-12-03T02:30:09.700Z",
                "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t2", "content": "rejected"}]}
            }),
            json!({
                "type": "user",
                "isSidechain": false,
                "sessionId": "native",
                "uuid": "int-1",
                "parentUuid": "tr-2",
                "promptId": "prompt-old",
                "rowSource": "harness",
                "interruptedMessageId": if case == "stale-earlier-msg" { "msg-1" } else { "msg-2" },
                "timestamp": if case == "backdated-interrupt" { "2026-12-03T02:30:09.600Z" } else { "2026-12-03T02:30:09.800Z" },
                "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user]"}]}
            }),
        ];
        if case == "sidechain-attachment" {
            rows[6]["interruptedMessageId"] = json!("msg-2");
        }
        write_rows(&path, &rows);
        poll_case(&owner, &path);
        assert!(
            owner.has_open_turn(),
            "T-1254 negative control ({case}) must remain open"
        );
    }
}

#[test]
fn reused_prompt_id_on_queued_submit_closes_on_fresh_stop_and_rejects_stale_stop() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let submit = |pid: &str, offset: u64, at: u64| {
        nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({
                "event": "UserPromptSubmit",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "prompt": "hello"}
            }),
            offset,
        )
    };
    let stop = |pid: &str, offset: u64, at: u64| {
        nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({
                "event": "Stop",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "stop_hook_active": false}
            }),
            offset,
        )
    };

    // Exact PA 8.2 live hooks.jsonl sequence (00:00:34 -> 00:01:03):
    // Turn 1 opens and closes with prompt_id `13d6773d`.
    owner.observe_hooks(&[submit("13d6773d", 100, 1_000)], Some(100), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 200, 2_000)], Some(200), true);
    assert!(!owner.has_open_turn());

    // Turn 2 (queued mid-turn) fires UserPromptSubmit reusing prior closed prompt_id `13d6773d`,
    // then finishes with Stop carrying a fresh prompt_id `a17fa1b1`.
    owner.observe_hooks(&[submit("13d6773d", 300, 2_014)], Some(300), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 350, 2_000)], Some(350), true);
    assert!(
        owner.has_open_turn(),
        "the previous turn's delayed Stop is not proof that its reused-ID successor ended"
    );
    owner.observe_hooks(&[stop("a17fa1b1", 400, 10_000)], Some(400), true);
    assert!(
        !owner.has_open_turn(),
        "T-1255: Stop with fresh prompt_id must close sole open turn whose UserPromptSubmit reused a prior closed prompt_id"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );

    // Negative control 1: a late/duplicate Stop carrying an ALREADY-CLOSED prompt_id (`13d6773d`)
    // must NEVER close a newer turn opened with a fresh prompt_id (`fresh-3`).
    owner.observe_hooks(&[submit("fresh-3", 500, 11_000)], Some(500), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("13d6773d", 600, 11_500)], Some(600), true);
    assert!(
        owner.has_open_turn(),
        "stale Stop for already-closed prompt_id must not close fresh open turn"
    );
    owner.observe_hooks(&[stop("fresh-3", 700, 12_000)], Some(700), true);
    assert!(!owner.has_open_turn());

    // Overlapping submits: Claude runs one main turn, so a later Stop with an id that no submit
    // carried ends it, while a Stop that names an earlier submit does not.
    owner.observe_hooks(&[submit("13d6773d", 800, 13_000)], Some(800), true);
    owner.observe_hooks(&[submit("13d6773d", 900, 13_100)], Some(900), true);
    owner.observe_hooks(&[submit("later", 950, 13_200)], Some(950), true);
    owner.observe_hooks(&[stop("13d6773d", 960, 13_300)], Some(960), true);
    assert!(owner.has_open_turn());
    owner.observe_hooks(&[stop("brand-new-overlap", 1000, 14_000)], Some(1000), true);
    assert!(!owner.has_open_turn());
}

/// Recorded order: the submit hook names an id a helper's hook already carried, Claude then gives
/// the turn another id, and helpers and shells go on after the main turn's Stop.
#[tokio::test]
async fn main_turn_ends_with_its_stop_while_helpers_go_on() {
    use nexus_contracts::TurnState;
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let end = std::cell::Cell::new(0_u64);
    let see = |event: &str, prompt: &str, at: u64, extra: Value| {
        end.set(end.get() + 100);
        let mut payload = json!({"session_id": "native", "prompt_id": prompt});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let record = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            end.get(),
        );
        owner.observe_hooks(&[record], Some(end.get()), true);
    };
    let helper = |tool: &str| json!({"agent_id": "helper", "agent_type": "general-purpose", "tool_name": tool});
    let running = json!({"stop_hook_active": false, "background_tasks": [
        {"id": "helper", "type": "subagent", "status": "running"},
        {"id": "shell", "type": "shell", "status": "running"},
    ]});

    see(
        "UserPromptSubmit",
        "first",
        55_832,
        json!({"prompt": "one"}),
    );
    see("Stop", "first", 58_327, running.clone());
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    see("PreToolUse", "first", 58_352, helper("Bash"));
    see("PostToolUse", "between", 58_531, helper("Bash"));
    see(
        "UserPromptSubmit",
        "between",
        61_357,
        json!({"prompt": "two"}),
    );
    see("PreToolUse", "second", 62_595, helper("Bash"));
    see("PostToolUse", "second", 67_935, helper("Bash"));
    see("Stop", "second", 68_000, helper("Bash"));
    assert_eq!(
        owner.observe_turn().state,
        TurnState::NativeOpen,
        "a helper's hooks do not end the main turn"
    );

    let ended = owner.snapshot();
    see("Stop", "second", 68_364, running);
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.snapshot(), ended + 1, "the end arrives as an event");

    see("PreToolUse", "second", 71_514, helper("Bash"));
    see("PostToolUse", "second", 73_368, helper("Bash"));
    see(
        "UserPromptSubmit",
        "second",
        73_400,
        json!({"agent_id": "helper", "prompt": "for the helper"}),
    );
    assert_eq!(
        owner.observe_turn().state,
        TurnState::VerifiedIdle,
        "a helper's hooks do not open the main turn again"
    );
    assert!(owner.wait_for_stop_idle(Duration::ZERO).await.unwrap());
}

#[test]
fn session_start_compact_clears_open_turn_while_startup_stays_fail_closed() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let submit = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "UserPromptSubmit",
            "at": 1_000,
            "payload": {"session_id": "native", "prompt_id": "p1", "prompt": "hello"}
        }),
        100,
    );
    owner.observe_hooks(&[submit], Some(100), true);
    assert!(owner.has_open_turn());

    // SessionStart(source="startup") on same session while open stays fail-closed.
    let startup = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 1_500,
            "payload": {"session_id": "native", "source": "startup"}
        }),
        150,
    );
    owner.observe_hooks(&[startup], Some(150), true);
    assert!(
        owner.has_open_turn(),
        "SessionStart(startup) must not close an open turn"
    );

    // An operator `/compact` (manual PreCompact, which Claude only runs between turns) followed
    // by SessionStart(source="compact") proves the still-open turn is stale and clears it.
    let manual = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 1_800,
            "payload": {"session_id": "native", "prompt_id": "pc-manual", "trigger": "manual"}
        }),
        180,
    );
    owner.observe_hooks(&[manual], Some(180), true);
    assert!(
        owner.has_open_turn(),
        "PreCompact alone does not end a turn"
    );
    let compact = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 2_000,
            "payload": {"session_id": "native", "source": "compact"}
        }),
        200,
    );
    owner.observe_hooks(&[compact], Some(200), true);
    assert!(
        !owner.has_open_turn(),
        "T-1255: SessionStart(source=compact) must clear stuck open turn"
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

struct Noopobserver;
#[async_trait::async_trait]
impl nexus_pty::TurnAcceptanceObserver for Noopobserver {
    async fn accepted(&self) {}
}

#[tokio::test]
async fn manual_hook_for_other_instructions_cannot_credit_queued_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let queued =
        owner.register_accepted_input("/compact keep the build output", Arc::new(Noopobserver));
    let hook = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact", "at": 5_000,
            "payload": {
                "session_id": "native", "trigger": "manual",
                "custom_instructions": "keep the device enrollment notes"
            }
        }),
        200,
    );
    owner.observe_hooks(&[hook], Some(200), true);
    assert!(
        !queued.has_bound_receipt() && !queued.was_accepted(),
        "a manual compaction with different custom instructions is not this queued /compact"
    );
}

#[test]
fn delayed_manual_compact_completion_cannot_clear_newer_native_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let pre = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event":"PreCompact", "at":1796265011000_u64,
               "payload":{"session_id":"native","trigger":"manual"}}),
        200,
    );
    owner.observe_hooks(&[pre], Some(200), true);

    // The transcript reader observes the successor first, before its submit hook.
    write_rows(
        &path,
        &[
            native_rows()[0].clone(),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-user-new",
            "parentUuid":"root-user-old","promptId":"prompt-new","timestamp":"2026-12-03T02:30:12.813Z",
            "message":{"role":"user","content":"new native prompt"}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );

    // The compact completion was written earlier than the successor input, but
    // reaches the turn tracker later because hooks and transcript have separate readers.
    let completed = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event":"SessionStart", "at":1796265012000_u64,
               "payload":{"session_id":"native","source":"compact"}}),
        300,
    );
    owner.observe_hooks(&[completed], Some(300), true);
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle,
        "a manual compact completion cannot promote the lane to idle across newer native input"
    );
}

#[tokio::test]
async fn auto_compaction_does_not_credit_pending_manual_compact() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let reg = owner.register_accepted_input("/compact", Arc::new(Noopobserver));
    let auto = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 5_000,
            "payload": {"session_id": "native", "prompt_id": "other-turn", "trigger": "auto"}
        }),
        200,
    );
    owner.observe_hooks(&[auto], Some(200), true);
    assert!(
        !reg.has_bound_receipt() && !reg.was_accepted(),
        "automatic compaction is not a receipt for a pending user /compact"
    );
}

#[test]
fn delayed_manual_compact_completion_cannot_clear_newer_submit_hook() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let mut observe = |offset, payload| {
        let hook = nexus_harness_claude::native::transcript::parse_hook_record(&payload, offset);
        owner.observe_hooks(&[hook], Some(offset), true);
    };
    observe(
        100,
        json!({"event":"UserPromptSubmit", "at":1_000,
               "payload":{"session_id":"native","prompt_id":"old","prompt":"old prompt"}}),
    );
    observe(
        200,
        json!({"event":"PreCompact", "at":2_000,
               "payload":{"session_id":"native","trigger":"manual"}}),
    );
    observe(
        300,
        json!({"event":"UserPromptSubmit", "at":4_000,
               "payload":{"session_id":"native","prompt_id":"new","prompt":"new prompt"}}),
    );
    assert!(owner.has_open_turn());
    // Hook ingestion has observed the new submit, but the independently read
    // transcript has not observed it. A delayed completion for the earlier
    // compaction keeps its original event time.
    observe(
        400,
        json!({"event":"SessionStart", "at":3_000,
               "payload":{"session_id":"native","source":"compact"}}),
    );
    assert!(
        owner.has_open_turn(),
        "an older compaction completion must not close a newer submit visible only in hooks"
    );
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn in_turn_auto_compaction_does_not_end_the_foreground_prompt() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let records = [
        json!({"event": "UserPromptSubmit", "at": 1_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "prompt": "hello"}}),
        json!({"event": "PreCompact", "at": 2_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "trigger": "auto"}}),
        json!({"event": "SessionStart", "at": 3_000,
               "payload": {"session_id": "native", "source": "compact"}}),
        json!({"event": "Stop", "at": 4_000,
               "payload": {"session_id": "native", "prompt_id": "p1", "stop_hook_active": false}}),
    ];
    for (i, payload) in records.iter().enumerate() {
        let offset = (i as u64 + 1) * 100;
        let hook = nexus_harness_claude::native::transcript::parse_hook_record(payload, offset);
        owner.observe_hooks(&[hook], Some(offset), true);
        assert_eq!(
            owner.has_open_turn(),
            i < 3,
            "automatic compaction's context replacement is not the foreground Stop (step {})",
            i
        );
    }
}

#[tokio::test]
async fn pre_compact_hook_credits_pending_slash_compact_prompt_only() {
    let owner = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let compact_obs = Arc::new(Noopobserver);
    let normal_obs = Arc::new(Noopobserver);
    let reg_compact = owner.register_accepted_input("/compact", compact_obs);
    let reg_normal = owner.register_accepted_input("hello world", normal_obs);

    let pre_compact = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreCompact",
            "at": 5_000,
            "payload": {"session_id": "native", "prompt_id": "pc1", "trigger": "manual"}
        }),
        200,
    );
    owner.observe_hooks(&[pre_compact], Some(200), true);
    assert!(
        reg_compact.has_bound_receipt() && reg_compact.was_accepted(),
        "T-1255: PreCompact hook must credit a pending verbatim /compact prompt immediately"
    );
    assert!(
        !reg_normal.has_bound_receipt() && !reg_normal.was_accepted(),
        "PreCompact must never credit an ordinary non-compact prompt"
    );
}

#[test]
fn interruption_after_tool_result_on_fresh_inflight_api_call_closes_turn() {
    // Reproduces live PA Stop #1: assistant calls a tool, tool_result is written, Claude starts
    // a new API call and is interrupted before any assistant block flushes for the new message_id.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    let rows = vec![
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
            "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"run a check"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a1",
            "parentUuid":"u1","timestamp":"2026-12-03T02:30:09.000Z",
            "message":{"id":"msg_first","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Bash","input":{}}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr1",
            "parentUuid":"a1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    let before_rev = owner.observe_turn().stamp.unwrap().revision;

    // Interruption parented to the childless tool_result Link with a fresh unseen API message_id.
    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
            "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_second_inflight",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    let obs = owner.observe_turn();
    assert_eq!(obs.state, nexus_contracts::TurnState::VerifiedIdle);
    assert!(!owner.has_open_turn());
    assert!(obs.stamp.unwrap().revision > before_rev);

    // Negative guard: once a tool_result already has a child assistant row, an unrelated
    // message_id parented back to that tool_result must still fail closed.
    let dir2 = tempfile::tempdir().unwrap();
    let path2 = dir2.path().join("native.jsonl");
    std::fs::write(&path2, "").unwrap();
    let owner2 = owner_case(&path2);
    let mut rows2 = rows;
    rows2.push(json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a2",
        "parentUuid":"tr1","timestamp":"2026-12-03T02:30:10.500Z",
        "message":{"id":"msg_second_flushed","role":"assistant","content":[{"type":"text","text":"hi"}]}}));
    rows2.push(json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int_bad",
        "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
        "rowSource":"harness","interruptedMessageId":"msg_unrelated",
        "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}));
    write_rows(&path2, &rows2);
    poll_case(&owner2, &path2);
    assert!(owner2.has_open_turn());
    assert_ne!(
        owner2.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[test]
fn interruption_on_first_api_call_before_first_assistant_row_closes_turn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
                "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
                "message":{"role":"user","content":"start"}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
                "parentUuid":"u1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.000Z",
                "rowSource":"harness","interruptedMessageId":"msg_first_inflight",
                "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
    assert!(!owner.has_open_turn());
}

#[test]
fn transcript_input_before_submit_hook_promotes_ancestry_for_stop() {
    // Reproduces live PA Stop #2: Claude writes the transcript user row ~20-30 ms before the
    // UserPromptSubmit hook lands in hooks.jsonl, and a fast poll reads the transcript first.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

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
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    // 1. Transcript Input arrives and is polled BEFORE UserPromptSubmit hook lands.
    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-early",
            "parentUuid":null,"promptId":"prompt-early","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"role":"user","content":"hello"}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::Unknown
    );

    // 2. UserPromptSubmit hook arrives 28 ms later and must promote pending_transcript_turn.
    owner.observe_hooks(
        &[hook_case("prompt-early", 100, 1796265010028)],
        Some(100),
        true,
    );
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );

    // 3. Assistant row + structured Interrupted row chain cleanly from the promoted root.
    write_rows(
        &path,
        &[
            json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a-early",
                "parentUuid":"root-early","timestamp":"2026-12-03T02:30:11.000Z",
                "message":{"id":"msg_early","role":"assistant","content":[{"type":"text","text":"working"}]}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-early",
                "parentUuid":"a-early","promptId":"prompt-early","timestamp":"2026-12-03T02:30:12.000Z",
                "rowSource":"harness","interruptedMessageId":"msg_early",
                "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
    assert!(!owner.has_open_turn());
}

#[test]
fn is_meta_user_row_with_same_prompt_id_does_not_exhaust_ancestry() {
    // Reproduces live PA Stop #4: Claude emits a type="user", isMeta=true row carrying the same
    // promptId mid-turn (e.g. image resize note); it must chain as a Link, not a duplicate Input.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    let rows = vec![
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u1",
            "parentUuid":null,"promptId":"prompt-old","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"inspect image"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a1",
            "parentUuid":"u1","timestamp":"2026-12-03T02:30:09.000Z",
            "message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Read","input":{}}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr1",
            "parentUuid":"a1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.500Z",
            "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"img"}]}}),
        json!({"type":"user","isMeta":true,"isSidechain":false,"sessionId":"native","uuid":"meta1",
            "parentUuid":"tr1","promptId":"prompt-old","timestamp":"2026-12-03T02:30:09.600Z",
            "message":{"role":"user","content":"[image resized]"}}),
        json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a2",
            "parentUuid":"meta1","timestamp":"2026-12-03T02:30:10.000Z",
            "message":{"id":"msg_2","role":"assistant","content":[{"type":"text","text":"looking"}]}}),
        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int1",
            "parentUuid":"a2","promptId":"prompt-old","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_2",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert_eq!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
    assert!(!owner.has_open_turn());
}

#[test]
fn pre_hook_duplicate_distinct_inputs_for_same_prompt_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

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
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-1",
                "parentUuid":null,"promptId":"prompt-dup","timestamp":"2026-12-03T02:30:10.000Z",
                "message":{"role":"user","content":"first"}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"root-2",
                "parentUuid":"root-1","promptId":"prompt-dup","timestamp":"2026-12-03T02:30:10.010Z",
                "message":{"role":"user","content":"second"}}),
        ],
    );
    poll_case(&owner, &path);
    owner.observe_hooks(
        &[hook_case("prompt-dup", 100, 1796265010028)],
        Some(100),
        true,
    );
    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-dup",
            "parentUuid":"root-2","promptId":"prompt-dup","timestamp":"2026-12-03T02:30:11.000Z",
            "rowSource":"harness","interruptedMessageId":"msg_dup",
            "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
        ],
    );
    poll_case(&owner, &path);
    assert!(owner.has_open_turn());
    assert_ne!(
        owner.observe_turn().state,
        nexus_contracts::TurnState::VerifiedIdle
    );
}

#[tokio::test]
async fn headed_claude_interrupt_route_emits_verified_idle_turn_end_and_online() {
    use crate::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use crate::daemon::routing::route_request;
    use crate::daemon::AppState;
    use async_trait::async_trait;
    use nexus_contracts::ports::StopMode;
    use nexus_contracts::{
        AgentTurnExecutionPort, AgentUpdateKind, Caller, EventSink, Locality, NexusBatch,
        PortResult, Presence, RemoveRequest, RemoveResponse, SessionId, SpawnRequest,
        SpawnResponse, Tier, TurnObservation, WsEvent,
    };
    use nexus_store::repos::{
        AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };

    struct HeadedClaudeStopExec {
        completion: Arc<ClaudeTurnCompletion>,
        transcript_path: PathBuf,
    }

    #[async_trait]
    impl AgentTurnExecutionPort for HeadedClaudeStopExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used in T-1781 test")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used in T-1781 test")
        }
        fn observe_turn(&self, _: &SessionId) -> TurnObservation {
            self.completion.observe_turn()
        }
        async fn stop_active_turn(&self, _: &SessionId, _: StopMode) -> PortResult<()> {
            // Simulate Escape interrupting a fresh in-flight API call after tool_result + isMeta.
            let completion = self.completion.clone();
            let path = self.transcript_path.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                write_rows(
                    &path,
                    &[
                        json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"int-live",
                        "parentUuid":"meta-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:11.000Z",
                        "rowSource":"harness","interruptedMessageId":"msg_fresh_after_meta",
                        "message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}),
                    ],
                );
                poll_case(&completion, &path);
            });
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();

    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(Modelcapture {
        profile: profile.identity().clone(),
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some("native"),
        Some(("native", &path)),
    )
    .unwrap()
    .unwrap();
    assert!(completion.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    // Exercise ALL 3 PA Stop regressions in one live turn:
    // (1) Input polled before UserPromptSubmit hook, (2) isMeta row mid-turn,
    // (3) Stop interrupts a fresh in-flight API call right after a Link node.
    write_rows(
        &path,
        &[
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"u-live",
            "parentUuid":null,"promptId":"prompt-live","timestamp":"2026-12-03T02:30:08.500Z",
            "message":{"role":"user","content":"check status"}}),
        ],
    );
    poll_case(&completion, &path);
    completion.observe_hooks(
        &[hook_case("prompt-live", 100, 1796265008528)],
        Some(100),
        true,
    );
    write_rows(
        &path,
        &[
            json!({"type":"assistant","isSidechain":false,"sessionId":"native","uuid":"a-live",
                "parentUuid":"u-live","timestamp":"2026-12-03T02:30:09.000Z",
                "message":{"id":"msg_prior","role":"assistant","content":[{"type":"tool_use","id":"tu1","name":"Read","input":{}}]}}),
            json!({"type":"user","isSidechain":false,"sessionId":"native","uuid":"tr-live",
                "parentUuid":"a-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:09.500Z",
                "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}),
            json!({"type":"user","isMeta":true,"isSidechain":false,"sessionId":"native","uuid":"meta-live",
                "parentUuid":"tr-live","promptId":"prompt-live","timestamp":"2026-12-03T02:30:09.600Z",
                "message":{"role":"user","content":"[image resized]"}}),
        ],
    );
    poll_case(&completion, &path);
    assert_eq!(
        completion.observe_turn().state,
        nexus_contracts::TurnState::NativeOpen
    );

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1781_pa".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1781_pa".into(),
            project: "default".into(),
            name: Some("pa".into()),
            default_harness: Some("claude".into()),
            role: Some("assistant".into()),
            tier: Some("standard".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("pa".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: Some("assistant".into()),
            tier: "standard".into(),
            harness_session_id: None,
            client_key: Some("ck_pa".into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, "a_t1781_pa")
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Online)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_t1781_pa".into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let exec = Arc::new(HeadedClaudeStopExec {
        completion,
        transcript_path: path,
    });
    let mut state =
        AppState::wire_with_turn_exec(store.clone(), &nexus_common::Config::default(), exec);
    state.ws = state.ws.with_gateway_stream(publisher);
    let mut ws_rx = state.ws.subscribe();

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "check status" }),
        })
        .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy")
    );

    let caller = Caller {
        session: SessionId::from("local-operator"),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let resp = route_request(
        &state,
        Some(caller),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "interrupt",
            "params": {
                "name": "pa",
                "target": sid.0,
                "agentId": "a_t1781_pa",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_t1781_pa_stop"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
    assert_eq!(resp.result.as_ref().unwrap()["interrupted"], json!(true));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut saw_turn_end = false;
    let mut saw_online = false;
    let mut saw_verified_idle_frame = false;
    while tokio::time::Instant::now() < deadline
        && (!saw_turn_end || !saw_online || !saw_verified_idle_frame)
    {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(30), ws_rx.recv()).await {
            if notif.method == "agent.update"
                && notif
                    .params
                    .as_ref()
                    .and_then(|p| p.get("kind"))
                    .and_then(|v| v.as_str())
                    == Some("turn_end")
            {
                saw_turn_end = true;
            }
            if notif.method == "agent.status"
                && notif
                    .params
                    .as_ref()
                    .and_then(|p| p.get("presence"))
                    .and_then(|v| v.as_str())
                    == Some("online")
            {
                saw_online = true;
            }
        }
        while let Ok(frame) = frames.try_recv() {
            if matches!(
                frame,
                GatewayStreamFrame::TurnObservation {
                    ref session_id,
                    ref observation,
                    ref stop_id,
                    ..
                } if session_id == &sid.0
                    && observation.state == nexus_contracts::TurnState::VerifiedIdle
                    && observation.owner.is_some()
                    && observation.revision.is_some()
                    && stop_id.is_some()
            ) {
                saw_verified_idle_frame = true;
            }
        }
    }

    assert!(
        saw_turn_end,
        "headed Claude Stop must emit definite TurnEnd"
    );
    assert!(
        saw_online,
        "headed Claude Stop must flip Presence::Busy -> Online"
    );
    assert!(
        saw_verified_idle_frame,
        "headed Claude Stop must push stamped VerifiedIdle TurnObservation to Gateway"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
}

#[tokio::test]
async fn self_started_turn_opens_on_main_tool_hook_and_stop_reaches_it() {
    use nexus_contracts::{TurnOrigin, TurnState};
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let end = std::cell::Cell::new(0_u64);
    let see = |event: &str, prompt: &str, at: u64, extra: Value| {
        end.set(end.get() + 100);
        let mut payload = json!({"session_id": "native", "prompt_id": prompt});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let record = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            end.get(),
        );
        owner.observe_hooks(&[record], Some(end.get()), true);
    };

    see(
        "UserPromptSubmit",
        "p1",
        10_000,
        json!({"prompt": "start bg"}),
    );
    see("Stop", "p1", 11_000, json!({}));
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);

    // Main-agent tool hook opens a self-started turn reachable by Stop.
    see("PreToolUse", "p-self", 15_000, json!({"tool_name": "Bash"}));
    let obs = owner.observe_turn();
    assert_eq!(obs.state, TurnState::NativeOpen);
    assert_eq!(obs.turn_origin, Some(TurnOrigin::ByItself));
    assert!(obs.turn_id.as_deref().is_some_and(|id| !id.is_empty()));
    assert!(owner.open_turn_snapshot_for_stop().is_some());
}

#[tokio::test]
async fn self_started_turn_ends_on_stop() {
    use nexus_contracts::TurnState;
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let end = std::cell::Cell::new(0_u64);
    let see = |event: &str, prompt: &str, at: u64, extra: Value| {
        end.set(end.get() + 100);
        let mut payload = json!({"session_id": "native", "prompt_id": prompt});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let record = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            end.get(),
        );
        owner.observe_hooks(&[record], Some(end.get()), true);
    };

    see(
        "UserPromptSubmit",
        "p1",
        10_000,
        json!({"prompt": "start bg"}),
    );
    see("Stop", "p1", 11_000, json!({}));
    see("PreToolUse", "p-self", 15_000, json!({"tool_name": "Bash"}));
    assert_eq!(owner.observe_turn().state, TurnState::NativeOpen);

    let before_stop = owner.snapshot();
    see("Stop", "p-self-renamed", 16_000, json!({}));
    let after = owner.observe_turn();
    assert_eq!(after.state, TurnState::VerifiedIdle);
    assert_eq!(after.turn_id, None);
    assert_eq!(after.turn_origin, None);
    assert_eq!(owner.snapshot(), before_stop + 1);
    assert!(owner.wait_for_stop_idle(Duration::ZERO).await.unwrap());
}

#[tokio::test]
async fn helper_tool_hook_never_opens_or_closes_self_started_turn() {
    use nexus_contracts::TurnState;
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let end = std::cell::Cell::new(0_u64);
    let see = |event: &str, prompt: &str, at: u64, extra: Value| {
        end.set(end.get() + 100);
        let mut payload = json!({"session_id": "native", "prompt_id": prompt});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let record = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            end.get(),
        );
        owner.observe_hooks(&[record], Some(end.get()), true);
    };

    see("UserPromptSubmit", "p1", 10_000, json!({"prompt": "start"}));
    see("Stop", "p1", 11_000, json!({}));
    see(
        "PreToolUse",
        "p1",
        12_000,
        json!({"agent_id": "helper-1", "tool_name": "Bash"}),
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.observe_turn().turn_origin, None);

    // Helper Stop also never closes an open self-started main turn.
    see("PreToolUse", "p-self", 15_000, json!({"tool_name": "Bash"}));
    see("Stop", "p-self", 15_500, json!({"agent_id": "helper-1"}));
    assert_eq!(owner.observe_turn().state, TurnState::NativeOpen);
}

#[tokio::test]
async fn tool_hook_does_not_open_turn_before_resume_seed_is_confirmed() {
    use nexus_contracts::TurnState;
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let early_tool = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({"event": "PreToolUse", "at": 5_000, "payload": {"session_id": "native", "tool_name": "Bash"}}),
        20,
    );
    owner.observe_hooks(&[early_tool], Some(20), true);
    assert_eq!(owner.observe_turn().state, TurnState::Unknown);
    assert_eq!(owner.observe_turn().turn_origin, None);
}

#[tokio::test]
async fn next_prompt_replaces_self_started_turn_cleanly() {
    use nexus_contracts::{TurnOrigin, TurnState};
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let end = std::cell::Cell::new(0_u64);
    let see = |event: &str, prompt: &str, at: u64, extra: Value| {
        end.set(end.get() + 100);
        let mut payload = json!({"session_id": "native", "prompt_id": prompt});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let record = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            end.get(),
        );
        owner.observe_hooks(&[record], Some(end.get()), true);
    };

    see("UserPromptSubmit", "p0", 10_000, json!({"prompt": "hi"}));
    see("Stop", "p0", 11_000, json!({}));
    see("PreToolUse", "p-self", 15_000, json!({"tool_name": "Bash"}));
    assert_eq!(owner.observe_turn().turn_origin, Some(TurnOrigin::ByItself));

    see("UserPromptSubmit", "p1", 25_000, json!({"prompt": "next"}));
    let after_submit = owner.observe_turn();
    assert_eq!(after_submit.state, TurnState::NativeOpen);
    assert_eq!(after_submit.turn_origin, Some(TurnOrigin::Prompt));

    see("Stop", "p1", 26_000, json!({}));
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
}

#[test]
fn self_started_turn_closes_on_tool_use_interrupted_transcript_row_without_stop_hook() {
    use nexus_contracts::{TurnOrigin, TurnState};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);

    // Close the initial seeded turn from owner_case so the agent is verified idle.
    let stop_prev = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "Stop",
            "at": 1_796_265_008_300_u64,
            "payload": {"session_id": "native", "prompt_id": "prompt-old"}
        }),
        200,
    );
    owner.observe_hooks(&[stop_prev], Some(200), true);
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);

    // Self-started turn opens on main-agent PreToolUse (no UserPromptSubmit / no prompt_id).
    let tool_hook = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PreToolUse",
            "at": 1_796_265_009_000_u64,
            "payload": {"session_id": "native", "tool_name": "Bash"}
        }),
        300,
    );
    owner.observe_hooks(&[tool_hook], Some(300), true);
    let open = owner.observe_turn();
    assert_eq!(open.state, TurnState::NativeOpen);
    assert_eq!(open.turn_origin, Some(TurnOrigin::ByItself));

    // A backdated interruption row from BEFORE the tool hook must NOT close the self-started turn.
    let rows = vec![
        json!({
            "type": "assistant",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "asst-old",
            "parentUuid": null,
            "timestamp": "2026-12-03T02:30:08.400Z",
            "message": {"id": "msg-earlier", "role": "assistant", "content": []}
        }),
        json!({
            "type": "user",
            "isSidechain": false,
            "sessionId": "native",
            "uuid": "int-old",
            "parentUuid": "asst-old",
            "rowSource": "harness",
            "interruptedMessageId": "msg-earlier",
            "timestamp": "2026-12-03T02:30:08.500Z",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]
            }
        }),
    ];
    write_rows(&path, &rows);
    poll_case(&owner, &path);
    assert!(
        owner.has_open_turn(),
        "backdated interruption must not close self-started turn"
    );

    // Claude interrupts the running tool and writes `[Request interrupted by user for tool use]`
    // with NO Stop hook; timestamp is after the PreToolUse hook.
    let mut rows = rows;
    rows.push(json!({
        "type": "user",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "int-self-1",
        "parentUuid": "int-old",
        "rowSource": "harness",
        "interruptedMessageId": "msg-self-tool-1",
        "timestamp": "2026-12-03T02:30:10.500Z",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]
        }
    }));
    write_rows(&path, &rows);
    poll_case(&owner, &path);

    assert!(
        !owner.has_open_turn(),
        "tool-use interruption row must close self-started turn without a Stop hook"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.observe_turn().turn_origin, None);

    // Async trailing PostToolUseFailure (is_interrupt: true) or PostToolUse arriving after
    // Interrupted already closed the turn must NEVER open a new ByItself turn.
    let trailing_fail = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PostToolUseFailure",
            "at": 1_796_265_011_000_u64,
            "payload": {"session_id": "native", "tool_name": "Bash", "is_interrupt": true}
        }),
        400,
    );
    owner.observe_hooks(&[trailing_fail], Some(400), true);
    assert!(
        !owner.has_open_turn(),
        "trailing PostToolUseFailure after interruption must not reopen a turn"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);

    let trailing_post = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "PostToolUse",
            "at": 1_796_265_011_500_u64,
            "payload": {"session_id": "native", "tool_name": "Bash"}
        }),
        450,
    );
    owner.observe_hooks(&[trailing_post], Some(450), true);
    assert!(
        !owner.has_open_turn(),
        "trailing PostToolUse after idle must not reopen a turn"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
}

#[test]
fn task_notification_self_started_turn_closes_on_tool_use_interruption_and_clears_background_task()
{
    use nexus_contracts::{Presence, TurnOrigin, TurnState};

    struct ExactRootCapture {
        profile: nexus_contracts::model_report::ModelProfileIdentity,
        expected_root: &'static str,
    }
    impl nexus_contracts::model_report::ModelObservationSink for ExactRootCapture {
        fn accepts_profile(
            &self,
            profile: &nexus_contracts::model_report::ModelProfileIdentity,
        ) -> bool {
            self.profile.matches(profile)
        }
        fn bind_native_root(&self, root: &str) -> bool {
            root == self.expected_root
        }
        fn observe(&self, _update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
            true
        }
        fn revoke(&self) {}
    }

    const SESSION_ID: &str = "f84ed695-df63-4fc1-b22a-49203cfbd12d";
    const INITIAL_PROMPT_ID: &str = "0a8ad1c8-4ea8-4001-9941-74a1feefbc2c";
    const FOLLOWUP_PROMPT_ID: &str = "d40f6144-6696-45ae-964e-07870f238598";
    const BG_TASK_ID: &str = "bzohw8iic";
    const RUNTIME_ID: &str = "s_task_notif_replay";

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, "").unwrap();

    let owner = ClaudeTurnCompletion::new(Some(SESSION_ID.into()), None);
    let registry = Arc::new(crate::daemon::subagents::RuntimeSubagentRegistry::default());
    owner.attach_subagent_registry(RUNTIME_ID, Some("a_worker".into()), registry.clone());

    let profile = nexus_harness_claude::native::model_reporting::profile();
    let sink = Arc::new(ExactRootCapture {
        profile: profile.identity().clone(),
        expected_root: SESSION_ID,
    });
    let pair = profile.capture(sink).unwrap();
    let source = nexus_harness_claude::native::model_reporting::capture_response_source(
        &path.with_extension("no-hooks"),
        0,
        Some(SESSION_ID),
        Some((SESSION_ID, &path)),
    )
    .unwrap()
    .unwrap();
    assert!(owner.attach_model_reporting(pair, ClaudeModelSource::Ready(source)));

    let offset = std::cell::Cell::new(0_u64);
    let observe_hook = |event: &str, at: u64, payload: Value| {
        offset.set(offset.get() + 100);
        let rec = nexus_harness_claude::native::transcript::parse_hook_record(
            &json!({"event": event, "at": at, "payload": payload}),
            offset.get(),
        );
        owner.observe_hooks(&[rec], Some(offset.get()), true);
    };

    // SessionStart + Turn 1 (launches a background shell command, then ends with Stop carrying
    // `background_tasks: [{"id": "bzohw8iic", "type": "shell", "status": "running"}]`).
    observe_hook(
        "SessionStart",
        1_798_226_743_133,
        json!({"session_id": SESSION_ID, "hook_event_name": "SessionStart", "source": "startup"}),
    );
    observe_hook(
        "UserPromptSubmit",
        1_798_226_751_831,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": INITIAL_PROMPT_ID,
            "hook_event_name": "UserPromptSubmit",
            "prompt": "Run background task and start foreground sleep when notified."
        }),
    );
    observe_hook(
        "PreToolUse",
        1_798_226_753_068,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": INITIAL_PROMPT_ID,
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": {"command": "sleep 6; echo BGDONE", "run_in_background": true}
        }),
    );
    observe_hook(
        "PostToolUse",
        1_798_226_753_112,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": INITIAL_PROMPT_ID,
            "hook_event_name": "PostToolUse",
            "tool_name": "Bash",
            "tool_response": {"backgroundTaskId": BG_TASK_ID}
        }),
    );
    write_rows(
        &path,
        &[
            json!({
                "parentUuid": null,
                "isSidechain": false,
                "promptId": INITIAL_PROMPT_ID,
                "type": "user",
                "message": {"role": "user", "content": "Run background task"},
                "uuid": "10154aea-156a-4182-91b4-daaa7c82421b",
                "timestamp": "2026-12-25T19:25:51.821Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "10154aea-156a-4182-91b4-daaa7c82421b",
                "isSidechain": false,
                "type": "assistant",
                "message": {
                    "id": "msg_011CiNzYY87nbfvbufQEBVjM",
                    "role": "assistant",
                    "content": [{"type": "text", "text": "STARTED"}]
                },
                "uuid": "cb044e31-a9ba-4e0d-8719-8909356542c1",
                "timestamp": "2026-12-25T19:25:54.013Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "cb044e31-a9ba-4e0d-8719-8909356542c1",
                "isSidechain": false,
                "type": "system",
                "subtype": "turn_duration",
                "uuid": "2bddfcdd-8a29-4451-abf5-d2fd67d7d835",
                "timestamp": "2026-12-25T19:25:54.043Z",
                "sessionId": SESSION_ID
            }),
        ],
    );
    poll_case(&owner, &path);

    observe_hook(
        "Stop",
        1_798_226_754_034,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": INITIAL_PROMPT_ID,
            "hook_event_name": "Stop",
            "stop_hook_active": false,
            "last_assistant_message": "STARTED",
            "background_tasks": [{
                "id": BG_TASK_ID,
                "type": "shell",
                "status": "running",
                "description": "Run background sleep and echo marker",
                "command": "sleep 6; echo BGDONE"
            }]
        }),
    );
    observe_hook(
        "SubagentStop",
        1_798_226_755_508,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": INITIAL_PROMPT_ID,
            "hook_event_name": "SubagentStop",
            "agent_id": "a468c38a62ff7bb03",
            "agent_type": "",
            "stop_hook_active": false,
            "background_tasks": [{
                "id": BG_TASK_ID,
                "type": "shell",
                "status": "running",
                "description": "Run background sleep and echo marker",
                "command": "sleep 6; echo BGDONE"
            }]
        }),
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(
        registry.snapshot_for_runtime(RUNTIME_ID, &[]).len(),
        1,
        "running background shell must stay tracked while executing"
    );

    // Turn 2: background task finishes, Claude fires UserPromptSubmit with <task-notification>
    // and writes a transcript user row carrying `rowSource: "recorded"`, `turnOrigin: "task_notification"`.
    let task_notification_prompt = format!(
        "<task-notification>\n<task-id>{BG_TASK_ID}</task-id>\n<tool-use-id>toolu_01XuhrmCm8QBLvTjWmjicCoH</tool-use-id>\n<output-file>/tmp/tasks/{BG_TASK_ID}.output</output-file>\n<status>completed</status>\n<summary>Background command completed (exit code 0)</summary>\n</task-notification>"
    );
    observe_hook(
        "UserPromptSubmit",
        1_798_226_759_127,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": FOLLOWUP_PROMPT_ID,
            "hook_event_name": "UserPromptSubmit",
            "prompt": task_notification_prompt
        }),
    );
    let self_obs = owner.observe_turn();
    assert_eq!(self_obs.state, TurnState::NativeOpen);
    assert_eq!(
        self_obs.turn_origin,
        Some(TurnOrigin::ByItself),
        "task-notification UserPromptSubmit must open a ByItself turn"
    );
    assert!(self_obs.turn_id.is_some());
    assert!(
        registry.snapshot_for_runtime(RUNTIME_ID, &[]).is_empty(),
        "completed task-notification must clear the finished background shell from claude_bg"
    );

    observe_hook(
        "PreToolUse",
        1_798_226_760_150,
        json!({
            "session_id": SESSION_ID,
            "prompt_id": FOLLOWUP_PROMPT_ID,
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": {"command": "sleep 45", "description": "Sleep 45 seconds in foreground"}
        }),
    );

    // Replay the exact Turn 2 transcript rows written on interrupt (no Stop hook).
    write_rows(
        &path,
        &[
            json!({
                "type": "queue-operation",
                "operation": "enqueue",
                "timestamp": "2026-12-25T19:25:59.100Z",
                "sessionId": SESSION_ID,
                "content": task_notification_prompt
            }),
            json!({
                "type": "queue-operation",
                "operation": "dequeue",
                "timestamp": "2026-12-25T19:25:59.112Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "2bddfcdd-8a29-4451-abf5-d2fd67d7d835",
                "isSidechain": false,
                "promptId": FOLLOWUP_PROMPT_ID,
                "type": "user",
                "message": {"role": "user", "content": task_notification_prompt},
                "uuid": "1879e164-6af2-4e9c-9a00-b9520790a1db",
                "timestamp": "2026-12-25T19:25:59.118Z",
                "origin": {"kind": "task-notification", "producer": "session-task"},
                "promptSource": "system",
                "rowSource": "recorded",
                "turnOrigin": "task_notification",
                "turnPromptId": FOLLOWUP_PROMPT_ID,
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "1879e164-6af2-4e9c-9a00-b9520790a1db",
                "isSidechain": false,
                "type": "assistant",
                "message": {
                    "model": "claude-haiku-5-5",
                    "id": "msg_011CiNzYxiyBg4LXzEMPQHWD",
                    "type": "message",
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "toolu_01TEMrM4oWYtrHA251HWvjs4",
                        "name": "Bash",
                        "input": {"command": "sleep 45"}
                    }],
                    "stop_reason": "tool_use"
                },
                "uuid": "8b80baaf-faab-4dff-99ca-7c098066c5a8",
                "timestamp": "2026-12-25T19:26:00.137Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "8b80baaf-faab-4dff-99ca-7c098066c5a8",
                "isSidechain": false,
                "promptId": FOLLOWUP_PROMPT_ID,
                "type": "user",
                "message": {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "content": "The user doesn't want to proceed with this tool use.",
                        "is_error": true,
                        "tool_use_id": "toolu_01TEMrM4oWYtrHA251HWvjs4"
                    }]
                },
                "uuid": "e890bd29-ced3-4b81-b28f-29ff3899c3fe",
                "timestamp": "2026-12-25T19:26:05.379Z",
                "toolUseResult": "User rejected tool use",
                "toolDenialKind": "user-rejected",
                "toolCallEnded": "stopped_during_run",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "e890bd29-ced3-4b81-b28f-29ff3899c3fe",
                "isSidechain": false,
                "promptId": FOLLOWUP_PROMPT_ID,
                "type": "user",
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]
                },
                "rowSource": "harness",
                "uuid": "6d4d3f0b-c7c4-4ad2-8018-1d0230c58c34",
                "timestamp": "2026-12-25T19:26:05.379Z",
                "interruptedMessageId": "msg_011CiNzYxiyBg4LXzEMPQHWD",
                "sessionId": SESSION_ID
            }),
        ],
    );
    poll_case(&owner, &path);

    assert!(
        !owner.has_open_turn(),
        "interrupted tool-use row must close the task-notification self-started turn without a Stop hook"
    );
    let final_obs = owner.observe_turn();
    assert_eq!(final_obs.state, TurnState::VerifiedIdle);
    assert_eq!(final_obs.turn_origin, None);
    assert_eq!(final_obs.turn_id, None);
    assert_eq!(
        crate::daemon::idle::effective_presence_for_activity(
            false,
            !registry.snapshot_for_runtime(RUNTIME_ID, &[]).is_empty(),
        ),
        Presence::Online,
        "after Turn 2 closes and its completed background task is cleared, presence must be Online"
    );
}

#[test]
fn task_notification_pre_hook_transcript_order_and_sibling_background_task_preserved() {
    use nexus_contracts::{TurnOrigin, TurnState};

    const SESSION_ID: &str = "native";
    const FOLLOWUP_PROMPT_ID: &str = "9a44234c-2741-4024-b19f-f0d472d2e224";
    const RUNTIME_ID: &str = "s_task_notif_prehook";

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("native.jsonl");
    std::fs::write(&path, "").unwrap();
    let owner = owner_case(&path);
    let registry = Arc::new(crate::daemon::subagents::RuntimeSubagentRegistry::default());
    owner.attach_subagent_registry(RUNTIME_ID, Some("a_worker".into()), registry.clone());

    let stop_initial = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "Stop",
            "at": 1_798_226_691_870_u64,
            "payload": {
                "session_id": SESSION_ID,
                "prompt_id": "prompt-old",
                "stop_hook_active": false,
                "background_tasks": [
                    {"id": "b7a42bxch", "type": "shell", "status": "running", "description": "first bg"},
                    {"id": "bsibling99", "type": "shell", "status": "running", "description": "still running"}
                ]
            }
        }),
        200,
    );
    owner.observe_hooks(&[stop_initial], Some(200), true);
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(registry.snapshot_for_runtime(RUNTIME_ID, &[]).len(), 2);

    // Transcript writes the `<task-notification>` recorded root row 10 ms BEFORE the
    // `UserPromptSubmit` hook is observed (matching real transcript/hook ordering).
    let notif_prompt = "<task-notification>\n<task-id>b7a42bxch</task-id>\n<status>completed</status>\n</task-notification>";
    write_rows(
        &path,
        &[json!({
            "parentUuid": "5d99022a-dbee-4925-b812-9a189486cf37",
            "isSidechain": false,
            "promptId": FOLLOWUP_PROMPT_ID,
            "type": "user",
            "message": {"role": "user", "content": notif_prompt},
            "uuid": "52d936d8-474f-4da9-b955-5c6b86503dc2",
            "timestamp": "2026-12-25T19:24:57.092Z",
            "origin": {"kind": "task-notification", "producer": "session-task"},
            "promptSource": "system",
            "rowSource": "recorded",
            "turnOrigin": "task_notification",
            "turnPromptId": FOLLOWUP_PROMPT_ID,
            "sessionId": SESSION_ID
        })],
    );
    poll_case(&owner, &path);

    let submit_followup = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "UserPromptSubmit",
            "at": 1_798_226_697_102_u64,
            "payload": {
                "session_id": SESSION_ID,
                "prompt_id": FOLLOWUP_PROMPT_ID,
                "prompt": notif_prompt
            }
        }),
        300,
    );
    owner.observe_hooks(&[submit_followup], Some(300), true);
    assert_eq!(owner.observe_turn().state, TurnState::NativeOpen);
    assert_eq!(owner.observe_turn().turn_origin, Some(TurnOrigin::ByItself));

    // Only the completed background task is removed; the still-running sibling stays tracked.
    let live_ids: Vec<String> = registry
        .snapshot_for_runtime(RUNTIME_ID, &[])
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert_eq!(live_ids, vec!["claude-bg-bsibling99".to_string()]);

    write_rows(
        &path,
        &[
            json!({
                "parentUuid": "52d936d8-474f-4da9-b955-5c6b86503dc2",
                "isSidechain": false,
                "type": "assistant",
                "message": {
                    "id": "msg_011CiNzUPcY3ySeGPnuKALdo",
                    "role": "assistant",
                    "content": [{"type": "tool_use", "id": "toolu_014DZhBLrwFV2RMc7hUFydS2", "name": "Bash", "input": {"command": "sleep 45"}}]
                },
                "uuid": "f8e835e2-f380-4eb9-bb09-96d9421a8320",
                "timestamp": "2026-12-25T19:24:58.025Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "f8e835e2-f380-4eb9-bb09-96d9421a8320",
                "isSidechain": false,
                "promptId": FOLLOWUP_PROMPT_ID,
                "type": "user",
                "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_014DZhBLrwFV2RMc7hUFydS2", "content": "rejected", "is_error": true}]},
                "uuid": "7597df64-51fd-41ba-ad88-34bd94d366dd",
                "timestamp": "2026-12-25T19:25:03.091Z",
                "sessionId": SESSION_ID
            }),
            json!({
                "parentUuid": "7597df64-51fd-41ba-ad88-34bd94d366dd",
                "isSidechain": false,
                "promptId": FOLLOWUP_PROMPT_ID,
                "type": "user",
                "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]},
                "rowSource": "harness",
                "uuid": "5bf4e81f-60f7-415b-9695-8bb0a0fcefc8",
                "timestamp": "2026-12-25T19:25:03.092Z",
                "interruptedMessageId": "msg_011CiNzUPcY3ySeGPnuKALdo",
                "sessionId": SESSION_ID
            }),
        ],
    );
    poll_case(&owner, &path);

    assert!(
        !owner.has_open_turn(),
        "pre-hook recorded task-notification root must promote and close on interrupt"
    );
    assert_eq!(owner.observe_turn().state, TurnState::VerifiedIdle);
    assert_eq!(owner.observe_turn().turn_origin, None);
}

#[tokio::test]
async fn recorded_reused_and_renamed_prompt_id_sequence_through_ws_sink() {
    use crate::daemon::core_events::{CoreEventFilter, CoreEventHub};
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_contracts::{AgentUpdateKind, EventSink, SessionId, WsEvent};
    use nexus_harness_claude::native::codec::turn_boundary_event;
    use nexus_harness_claude::native::forwarder::{
        ClaudeHookObservationSink, ClaudeStopHookDecision,
    };
    use nexus_harness_claude::native::transcript::{
        parse_hook_record, parse_transcript_value, TurnBoundary,
    };
    use nexus_store::Store;
    use std::collections::HashSet;

    for with_stale_duplicate in [true, false] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let session = SessionId(format!("s_reused_renamed_{with_stale_duplicate}"));
        let hub = Arc::new(CoreEventHub::new());
        let ws = WsSink::new(64, Some(store));
        ws.attach_core_events(hub.clone());
        let _sub = hub.subscribe(CoreEventFilter {
            events: ["live.piece"]
                .into_iter()
                .map(str::to_string)
                .collect::<HashSet<_>>(),
            sessions: None,
            agents: None,
        });

        let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
        let mk_submit = |pid: &str, offset: u64, at: u64| {
            let val = json!({
                "event": "UserPromptSubmit",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "prompt": format!("prompt {pid}")}
            });
            let rec = parse_hook_record(&val, offset);
            (val, rec)
        };
        let mk_stop = |pid: &str, offset: u64, at: u64| {
            let val = json!({
                "event": "Stop",
                "at": at,
                "payload": {"session_id": "native", "prompt_id": pid, "stop_hook_active": false, "reason": "end_turn"}
            });
            let rec = parse_hook_record(&val, offset);
            (val, rec)
        };

        let emit_stop = |ws: &WsSink,
                         session: &SessionId,
                         owner: &ClaudeTurnCompletion,
                         val: &Value,
                         off: u64| {
            let decision = owner.stop_hook_decision(off);
            let mut boundary = parse_transcript_value(val).unwrap().boundary.unwrap();
            match decision {
                ClaudeStopHookDecision::SuppressStale => return None,
                ClaudeStopHookDecision::EndsTurn { turn_key } => match &mut boundary {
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
                },
                ClaudeStopHookDecision::PassThrough => {}
            }
            let ev = turn_boundary_event(&boundary);
            Some((ws.clone(), session.clone(), ev))
        };

        // Turn 1: opens and closes with 13d6773d using its opaque turn key.
        let (_, s1) = mk_submit("13d6773d", 100, 1_000);
        owner.observe_hooks(&[s1], Some(100), true);
        let key_a = owner.submit_turn_key(100).expect("Turn A opaque key");
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "A", "producerTurnId": key_a }),
        })
        .await;
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "A1" }),
        })
        .await;
        let (v_stop1, r_stop1) = mk_stop("13d6773d", 200, 2_000);
        owner.observe_hooks(&[r_stop1], Some(200), true);
        if let Some((w, s, ev)) = emit_stop(&ws, &session, &owner, &v_stop1, 200) {
            assert_eq!(ev.data["producerTurnId"], key_a);
            w.emit(WsEvent::AgentUpdate {
                session_id: s,
                kind: ev.kind,
                data: ev.data,
            })
            .await;
        }
        assert!(ws.active_foreground_turn_id(&session).is_none());

        // Turn 2 (B): UserPromptSubmit reuses closed prompt_id `13d6773d`, gets fresh opaque key.
        let (_, s2) = mk_submit("13d6773d", 300, 2_014);
        owner.observe_hooks(&[s2], Some(300), true);
        let key_b = owner.submit_turn_key(300).expect("Turn B opaque key");
        assert_ne!(
            key_a, key_b,
            "reused prompt_id must still mint a distinct opaque key"
        );
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "B", "producerTurnId": key_b }),
        })
        .await;
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "B1" }),
        })
        .await;
        let turn_b = ws
            .active_foreground_turn_id(&session)
            .expect("Turn B active");

        // Optional delayed duplicate Stop(13d6773d, at=2000 < submit_at=2014): must be suppressed
        // and NEVER close B early.
        if with_stale_duplicate {
            let (v_dup, r_dup) = mk_stop("13d6773d", 350, 2_000);
            owner.observe_hooks(&[r_dup], Some(350), true);
            assert_eq!(
                owner.stop_hook_decision(350),
                ClaudeStopHookDecision::SuppressStale
            );
            assert!(emit_stop(&ws, &session, &owner, &v_dup, 350).is_none());
            assert_eq!(
                ws.active_foreground_turn_id(&session).as_deref(),
                Some(turn_b.as_str()),
                "delayed duplicate Stop(13d6773d) must not close B"
            );
        }

        // B continues with B2, then finishes with Stop carrying fresh prompt_id `a17fa1b1`.
        ws.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "B2" }),
        })
        .await;
        let (v_stop2, r_stop2) = mk_stop("a17fa1b1", 400, 10_000);
        owner.observe_hooks(&[r_stop2], Some(400), true);
        let (w, s, ev) = emit_stop(&ws, &session, &owner, &v_stop2, 400)
            .expect("fresh renamed Stop(a17fa1b1) must emit for B");
        assert_eq!(ev.data["producerTurnId"], key_b);
        w.emit(WsEvent::AgentUpdate {
            session_id: s,
            kind: ev.kind,
            data: ev.data,
        })
        .await;

        assert!(
            ws.active_foreground_turn_id(&session).is_none(),
            "fresh renamed Stop(a17fa1b1) must close B cleanly (with_stale_duplicate={with_stale_duplicate})"
        );
        assert!(ws.is_foreground_turn_sealed(&session, &turn_b));
    }
}

#[tokio::test]
async fn single_pass_stop_a_and_submit_b_and_mid_turn_steer_and_generation_reset() {
    use crate::daemon::core_events::{CoreEventFilter, CoreEventHub};
    use crate::daemon::services::ws_sink::WsSink;
    use nexus_contracts::{AgentUpdateKind, EventSink, SessionId, WsEvent};
    use nexus_harness_claude::native::codec::turn_boundary_event;
    use nexus_harness_claude::native::forwarder::{
        ClaudeHookObservationSink, ClaudeStopHookDecision,
    };
    use nexus_harness_claude::native::transcript::{
        parse_hook_record, parse_transcript_value, TurnBoundary,
    };
    use nexus_store::Store;
    use std::collections::HashSet;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_single_pass_stop_submit".to_string());
    let hub = Arc::new(CoreEventHub::new());
    let ws = WsSink::new(64, Some(store));
    ws.attach_core_events(hub.clone());
    let _sub = hub.subscribe(CoreEventFilter {
        events: ["live.piece"]
            .into_iter()
            .map(str::to_string)
            .collect::<HashSet<_>>(),
        sessions: None,
        agents: None,
    });

    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let mk_submit = |pid: &str, offset: u64, at: u64| {
        let val = json!({
            "event": "UserPromptSubmit",
            "at": at,
            "payload": {"session_id": "native", "prompt_id": pid, "prompt": format!("prompt {pid}")}
        });
        (val.clone(), parse_hook_record(&val, offset))
    };
    let mk_stop = |pid: &str, offset: u64, at: u64| {
        let val = json!({
            "event": "Stop",
            "at": at,
            "payload": {"session_id": "native", "prompt_id": pid, "stop_hook_active": false, "reason": "end_turn"}
        });
        (val.clone(), parse_hook_record(&val, offset))
    };

    // 1. Open Turn A and send a mid-answer steer carrying the SAME prompt_id: must keep ONE key.
    let (_, submit_a) = mk_submit("pA", 100, 1_000);
    let (_, steer_a) = mk_submit("pA", 150, 1_500);
    owner.observe_hooks(&[submit_a, steer_a], Some(150), true);
    let key_a = owner.submit_turn_key(100).expect("A key");
    let key_a_steer = owner.submit_turn_key(150).expect("steer key");
    assert_eq!(
        key_a, key_a_steer,
        "mid-answer steer must keep the same opaque key"
    );

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "A", "producerTurnId": key_a }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "A1" }),
    })
    .await;
    let turn_a = ws
        .active_foreground_turn_id(&session)
        .expect("Turn A active");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "A steer", "producerTurnId": key_a_steer }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_a.as_str()),
        "mid-answer steer must stay in Turn A"
    );

    // 2. Stop A AND Submit B arrive in ONE observe_hooks pass!
    let (v_stop_a, r_stop_a) = mk_stop("pA", 200, 2_000);
    let (_, r_submit_b) = mk_submit("pB", 300, 2_100);
    owner.observe_hooks(&[r_stop_a, r_submit_b], Some(300), true);

    assert_eq!(
        owner.stop_hook_decision(200),
        ClaudeStopHookDecision::EndsTurn {
            turn_key: key_a.clone(),
        }
    );
    let key_b = owner.submit_turn_key(300).expect("B key");
    assert_ne!(key_a, key_b);

    // Emit Stop A then Submit B to WsSink: A seals cleanly and B opens distinctly.
    let mut bnd_a = parse_transcript_value(&v_stop_a).unwrap().boundary.unwrap();
    if let TurnBoundary::Stop {
        producer_turn_id, ..
    } = &mut bnd_a
    {
        *producer_turn_id = Some(key_a.clone());
    }
    let stop_a_ev = turn_boundary_event(&bnd_a);
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: stop_a_ev.kind,
        data: stop_a_ev.data,
    })
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());
    assert!(ws.is_foreground_turn_sealed(&session, &turn_a));

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "B", "producerTurnId": key_b }),
    })
    .await;
    let turn_b = ws
        .active_foreground_turn_id(&session)
        .expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    // 3. Delayed transcript Interrupted(pA) while B is open resolves to EndsTurn { key_a } (so
    //    WsSink seals A if still open or drops it strictly because key_a != key_b, never touching
    //    B), while genuine Interrupted(pB) resolves to EndsTurn { key_b }.
    assert_eq!(
        owner.interrupted_turn_decision(Some("pA")),
        ClaudeStopHookDecision::EndsTurn {
            turn_key: key_a.clone(),
        }
    );
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted", "producerTurnId": key_a }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "Interrupted(key_a) must never close active Turn B"
    );
    assert_eq!(
        owner.interrupted_turn_decision(Some("pB")),
        ClaudeStopHookDecision::EndsTurn {
            turn_key: key_b.clone(),
        }
    );

    // 4. Absent Stop(A) -> B submits with different prompt_id (setting ambiguous=true, singleton=None),
    //    then a keyless Stop(B) (prompt_id: None) stays PassThrough rather than SuppressStale.
    let (_, r_submit_c) = mk_submit("pC", 350, 2_500);
    owner.observe_hooks(&[r_submit_c], Some(350), true);
    let keyless_stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "at": 3_000,
            "payload": {"session_id": "native", "stop_hook_active": false, "reason": "end_turn"}
        }),
        380,
    );
    owner.observe_hooks(&[keyless_stop], Some(380), true);
    assert_eq!(
        owner.stop_hook_decision(380),
        ClaudeStopHookDecision::PassThrough,
        "unproven keyless Stop under ambiguous overlap must stay PassThrough, not SuppressStale"
    );

    // 5. Absent Stop(C) -> D submits reusing closed prompt_id "pA" (reused_open=true while
    //    ambiguous=true, singleton=None): delayed Stop("pA", at=1900 < submit_at=4000) MUST still
    //    be suppressed (never bypassing stop_after_submit), and D's own Interrupted("pA") resolves
    //    to EndsTurn { key_d }.
    let (_, r_submit_d) = mk_submit("pA", 420, 4_000);
    owner.observe_hooks(&[r_submit_d], Some(420), true);
    let key_d = owner.submit_turn_key(420).expect("D key");
    let (_, r_stale_stop_a) = mk_stop("pA", 450, 1_900);
    owner.observe_hooks(&[r_stale_stop_a], Some(450), true);
    assert_eq!(
        owner.stop_hook_decision(450),
        ClaudeStopHookDecision::SuppressStale,
        "delayed Stop(pA) with stop_at < submit_at must be suppressed even when singleton is None"
    );
    assert_eq!(
        owner.interrupted_turn_decision(Some("pA")),
        ClaudeStopHookDecision::EndsTurn {
            turn_key: key_d.clone(),
        },
        "reused-prompt-id turn D's own Interrupted must resolve to D's key"
    );

    // 6. Hook log truncation / offset reset bumps hook_generation so old offsets cannot collide.
    owner.observe_hooks(&[], Some(0), true);
    assert_eq!(owner.submit_turn_key(100), None);
    assert_eq!(
        owner.stop_hook_decision(200),
        ClaudeStopHookDecision::PassThrough
    );
}

//! T-1050 (Nexus 7.3 real binary): a headed Claude turn interrupted mid-reply (Esc from
//! `session/cancel`, Lens Stop or the terminal) fires no `Stop` hook. Claude's only native record
//! of the turn ending is the structured interrupted `user` row it appends to the transcript
//! (`rowSource: "harness"`, `interruptedMessageId` naming the partial assistant message, the
//! prompt's `promptId`, a parent link). That row must be a turn boundary, or nothing downstream
//! (the headed ACP bridge, Lens) ever sees the turn end. Recognition is structural, never by text.

use nexus_contracts::AgentUpdateKind;
use nexus_harness_claude::native::codec::turn_boundary_event;
use nexus_harness_claude::native::transcript::parse_transcript_value;
use serde_json::{json, Value};

/// The exact shape of the row Claude Code 2.1.334 wrote on the 7.3 run (ids shortened).
fn interrupted_row() -> Value {
    json!({
        "type": "user",
        "isSidechain": false,
        "rowSource": "harness",
        "interruptedMessageId": "msg_011ChrH1CmY4ACaauAVStfHz",
        "promptId": "dcb559b2-9d15-412b-8133-1f4836a6d8df",
        "parentUuid": "d5317657-f8fd-4d4c-abeb-6437145d4655",
        "uuid": "f7d37fbb-ebd5-4bac-b94f-b39f89992a2b",
        "sessionId": "041315b4-31e5-49a3-8d91-f534925242ef",
        "timestamp": "2026-12-09T14:03:20.650Z",
        "userType": "external",
        "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user]"}]}
    })
}

#[test]
fn structured_interrupted_row_is_an_interrupted_turn_end() {
    let record = parse_transcript_value(&interrupted_row()).expect("record");
    let boundary = record
        .boundary
        .expect("an interrupted row ends the turn: there is no Stop hook for it");
    let event = turn_boundary_event(&boundary);
    assert_eq!(event.kind, AgentUpdateKind::TurnEnd);
    assert_eq!(event.data["status"], "interrupted");
}

#[test]
fn interruption_text_or_partial_structure_alone_is_not_a_boundary() {
    // The rendered text without the structured marker (e.g. typed by a user) is not evidence.
    let mut plain = interrupted_row();
    let obj = plain.as_object_mut().unwrap();
    obj.remove("rowSource");
    obj.remove("interruptedMessageId");
    let record = parse_transcript_value(&plain);
    assert!(record.and_then(|r| r.boundary).is_none());

    // Sidechain (subagent) interruptions never end the root turn.
    let mut side = interrupted_row();
    side["isSidechain"] = json!(true);
    assert!(parse_transcript_value(&side)
        .and_then(|r| r.boundary)
        .is_none());

    // A marker that is not from the harness is not evidence either.
    let mut forged = interrupted_row();
    forged["rowSource"] = json!("user");
    assert!(parse_transcript_value(&forged)
        .and_then(|r| r.boundary)
        .is_none());

    // Hook wrappers never carry it.
    let wrapped = json!({"event": "UserPromptSubmit", "payload": interrupted_row()});
    assert!(parse_transcript_value(&wrapped)
        .and_then(|r| r.boundary)
        .is_none());
}

#[test]
fn recorded_task_notification_user_row_parses_as_input_while_harness_row_stays_link() {
    use nexus_harness_claude::native::turn_observation::{
        parse_native_turn_record, ClaudeNativeTurnRecordKind,
    };

    let task_notification_root = json!({
        "parentUuid": "2bddfcdd-8a29-4451-abf5-d2fd67d7d835",
        "isSidechain": false,
        "promptId": "d40f6144-6696-45ae-964e-07870f238598",
        "type": "user",
        "message": {
            "role": "user",
            "content": "<task-notification>\n<task-id>bzohw8iic</task-id>\n<status>completed</status>\n</task-notification>"
        },
        "uuid": "1879e164-6af2-4e9c-9a00-b9520790a1db",
        "timestamp": "2026-12-25T19:25:59.118Z",
        "origin": {"kind": "task-notification", "producer": "session-task"},
        "promptSource": "system",
        "rowSource": "recorded",
        "turnOrigin": "task_notification",
        "turnPromptId": "d40f6144-6696-45ae-964e-07870f238598",
        "sessionId": "f84ed695-df63-4fc1-b22a-49203cfbd12d"
    });
    let parsed = parse_native_turn_record(&task_notification_root).expect("recorded root parses");
    assert_eq!(
        parsed.kind,
        ClaudeNativeTurnRecordKind::Input {
            prompt_id: "d40f6144-6696-45ae-964e-07870f238598".into()
        }
    );

    // Non-interruption harness/other rowSource values must remain Link, never Input.
    let mut harness_user = task_notification_root.clone();
    harness_user["rowSource"] = json!("harness");
    assert_eq!(
        parse_native_turn_record(&harness_user)
            .expect("harness user parses")
            .kind,
        ClaudeNativeTurnRecordKind::Link
    );

    let mut forged_source = task_notification_root.clone();
    forged_source["rowSource"] = json!("user");
    assert_eq!(
        parse_native_turn_record(&forged_source)
            .expect("forged user parses")
            .kind,
        ClaudeNativeTurnRecordKind::Link
    );

    let mut meta_recorded = task_notification_root;
    meta_recorded["isMeta"] = json!(true);
    assert_eq!(
        parse_native_turn_record(&meta_recorded)
            .expect("meta recorded parses")
            .kind,
        ClaudeNativeTurnRecordKind::Link
    );
}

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

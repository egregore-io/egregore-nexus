//! Integration tests for durable `.pact` turn-saved verification (`session.turn_saved`)
//! and `live.turn_recorded` `clientMessageId` propagation.

#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::config::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::Sessions;
use nexus_store::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::UnixStream;

const FAKE_HOOK_SERVICE_PY: &str = r#"#!/usr/bin/env python3
import base64, json, os, sys

def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

def b64url_decode(text: str) -> bytes:
    pad = "=" * ((4 - len(text) % 4) % 4)
    return base64.urlsafe_b64decode(text + pad)

def encode_cursor(row, source, identity, snapshot):
    payload = {
        "cursor": {
            "ordinal": row["ordinal"],
            "record_id": row["record"]["record_id"],
            "revision": row["revision"],
        },
        "identity": identity,
        "snapshot": snapshot,
        "source": source,
        "version": 1,
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return b64url_encode(raw)

def main():
    args = sys.argv[1:]
    if not args or args[0] != "hook-service":
        sys.exit(2)
    root = None
    read_only = False
    i = 1
    while i < len(args):
        if args[i] == "--root" and i + 1 < len(args):
            root = args[i + 1]
            i += 2
        elif args[i] == "--read-only":
            read_only = True
            i += 1
        else:
            i += 1
    if not root or not read_only:
        sys.exit(2)

    line = sys.stdin.readline()
    if not line:
        sys.exit(1)
    req = json.loads(line)
    binding = req["binding"]
    query = req["query"]
    agent_id = binding["agentId"]
    session_id = binding["sessionId"]
    direction = query["direction"]
    limit = int(query["limit"])
    cursor_str = query.get("cursor")

    fixture_path = os.path.join(root, f"{agent_id}__{session_id}.json")
    if not os.path.exists(fixture_path):
        print(json.dumps({
            "version": 1,
            "request_id": req["request_id"],
            "ok": True,
            "result": {
                "version": 1,
                "binding": binding,
                "recordingId": f"rec_{agent_id}_{session_id}",
                "nativeVersion": {"fileIdentity": "empty", "branchId": "main", "revision": 0},
                "records": [],
                "before": None,
                "after": None,
                "has_before": False,
                "has_after": False,
            },
        }), flush=True)
        return

    with open(fixture_path, "r", encoding="utf-8") as f:
        rows = json.load(f)

    def row_key(r):
        return (int(r["revision"]), int(r["ordinal"]))

    rows.sort(key=row_key)
    source = f"src_{agent_id}"
    identity = f"id_{agent_id}"
    snapshot = rows[-1]["revision"] if rows else 0

    if cursor_str is None:
        if direction == "before":
            start = max(0, len(rows) - limit)
            selected = rows[start:]
            has_before = start > 0
            has_after = False
        else:
            selected = rows[:limit]
            has_before = False
            has_after = len(rows) > len(selected)
    else:
        dec = json.loads(b64url_decode(cursor_str).decode("utf-8"))
        c = dec["cursor"]
        ckey = (int(c["revision"]), int(c["ordinal"]))
        if direction == "before":
            older = [r for r in rows if row_key(r) < ckey]
            start = max(0, len(older) - limit)
            selected = older[start:]
            has_before = start > 0
            has_after = any(row_key(r) >= ckey for r in rows)
        else:
            newer = [r for r in rows if row_key(r) > ckey]
            selected = newer[:limit]
            has_before = any(row_key(r) <= ckey for r in rows)
            has_after = len(newer) > len(selected)

    before_cur = encode_cursor(selected[0], source, identity, snapshot) if selected else None
    after_cur = encode_cursor(selected[-1], source, identity, snapshot) if selected else None
    print(json.dumps({
        "version": 1,
        "request_id": req["request_id"],
        "ok": True,
        "result": {
            "version": 1,
            "binding": binding,
            "recordingId": f"rec_{agent_id}_{session_id}",
            "nativeVersion": {"fileIdentity": identity, "branchId": "main", "revision": snapshot},
            "records": selected,
            "before": before_cur,
            "after": after_cur,
            "has_before": has_before,
            "has_after": has_after,
        },
    }), flush=True)

if __name__ == "__main__":
    main()
"#;

fn hex_sha256(path: &Path) -> String {
    let bytes = fs::read(path).expect("read bin for sha256");
    let digest = Sha256::digest(&bytes);
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn mk_row(rev: u64, ord: u64, kind: &str, data: Value, ts_ms: i64) -> Value {
    json!({
        "branch_id": "main",
        "revision": rev,
        "ordinal": ord,
        "created_at_ms": ts_ms,
        "record": {
            "record_id": format!("rec_{rev}_{ord}"),
        },
        "hook": {
            "protocol": "nexus.recording.hook.v1",
            "document": {
                "kind": kind,
                "data": data,
            }
        }
    })
}

fn local_operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn non_admin_agent_caller(agent_id: &str, session_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("worker".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(session_id.into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

async fn send_query(
    sock_path: &Path,
    token: &str,
    caller: DaemonIpcCaller,
    method: &str,
    params: Value,
) -> nexus_contracts::DaemonIpcResponse {
    let mut stream = UnixStream::connect(sock_path).await.unwrap();
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: token.to_string(),
        request_id: format!("req-{method}"),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    daemon_ipc::write_request_frame(&mut stream, &req)
        .await
        .unwrap();
    daemon_ipc::read_response_frame(&mut stream).await.unwrap()
}

fn install_fake_recorder(nexus_home: &Path) -> PathBuf {
    let root = nexus_home.join("existing chat archive");
    fs::write(
        nexus_home.join("nexus.toml"),
        format!("[recording]\nroot = {}\n", json!(root)),
    ).unwrap();
    let hooks_root = root.join("hooks");
    let plugin_dir = nexus_home.join("plugins").join("example-recorder");
    let bin_dir = plugin_dir.join("bin");
    fs::create_dir_all(&hooks_root).unwrap();
    fs::create_dir_all(&bin_dir).unwrap();

    let bin_path = bin_dir.join("recorder");
    fs::write(&bin_path, FAKE_HOOK_SERVICE_PY).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o755)).unwrap();
    let bin_sha = hex_sha256(&bin_path);

    let reg_path = nexus_home.join("plugins").join("registry.json");
    let registry_json = json!({
        "schemaVersion": 1,
        "plugins": {
            "example-recorder": {
                "id": "example-recorder",
                "state": "enabled",
                "stateDir": nexus_home.join("plugin-state").join("example-recorder").to_string_lossy(),
                "installDir": plugin_dir.to_string_lossy(),
                "installedAt": 1000,
                "updatedAt": 1000,
                "manifest": {
                    "schemaVersion": 1,
                    "id": "example-recorder",
                    "package": "example-recorder",
                    "version": "1.0.0",
                    "binary": "bin/recorder",
                    "capabilities": ["recording.pact"],
                    "files": { "bin/recorder": bin_sha }
                }
            }
        }
    });
    fs::write(&reg_path, serde_json::to_vec_pretty(&registry_json).unwrap()).unwrap();
    fs::set_permissions(&reg_path, fs::Permissions::from_mode(0o600)).unwrap();
    hooks_root
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_turn_saved_verifies_finalized_turns_and_fails_closed() {
    let home = tempfile::tempdir().unwrap();
    let hooks_root = install_fake_recorder(home.path());
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let session_id = SessionId("s_saved_check".into());
    let agent_id = "ag_saved_check";
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, session_id.0.clone()],
        )
        .await
        .unwrap();

    // Seed PACT recording:
    // - Main Turn 1 (turnId turn_10, complete 1..=3 + identical retry of piece 2): SAVED.
    // - Helper Turn (helperId h_sub, turnId turn_h3, complete 1..=2): SAVED on helper lane.
    // - Main Turn 2 (turnId turn_11, pieces 1..=2, NO turn_end): INCOMPLETE (`turn_not_finalized`).
    // - Main Turn 3 (turnId turn_gap, pieces 1 and 3(turn_end, pieceCount=3), missing piece 2): INCOMPLETE (`missing_pieces`).
    // - Main Turn 4 (turnId turn_conf, conflicting piece 2): INCOMPLETE (`conflicting_piece_seq`).
    // - Main Turn 5 (turnId turn_cont, marked incompleteContinuation: true): INCOMPLETE (`incomplete_turn`).
    // - Plus 1,400 filler rows AFTER an old complete turn (`turn_deep`) to prove NO 6x200 cap!
    let mut rows = vec![
        mk_row(1, 0, "user_input", json!({ "text": "deep prompt", "stepNumber": 1, "turnId": "turn_deep", "pieceSeq": 1 }), 5_000),
        mk_row(1, 1, "text", json!({ "text": "deep reply", "stepNumber": 1, "turnId": "turn_deep", "pieceSeq": 2 }), 5_100),
        mk_row(1, 2, "turn_end", json!({ "ok": true, "stepNumber": 1, "turnId": "turn_deep", "pieceSeq": 3, "pieceCount": 3 }), 5_200),
    ];
    for i in 0..1_400u64 {
        rows.push(mk_row(
            2,
            i,
            "text",
            json!({ "text": format!("filler-{i}"), "stepNumber": 2, "turnId": "turn_filler", "pieceSeq": i + 1 }),
            6_000 + i as i64,
        ));
    }
    rows.extend(vec![
        mk_row(3, 0, "user_input", json!({ "text": "hello", "clientMessageId": "cmsg_10", "stepNumber": 10, "turnId": "turn_10", "pieceSeq": 1 }), 10_000),
        mk_row(3, 1, "text", json!({ "text": "world", "stepNumber": 10, "stepId": "step_10", "turnId": "turn_10", "pieceSeq": 2 }), 10_100),
        // Identical retry of piece 2 counted once.
        mk_row(3, 2, "text", json!({ "text": "world", "stepNumber": 10, "stepId": "step_10", "turnId": "turn_10", "pieceSeq": 2 }), 10_100),
        mk_row(3, 3, "turn_end", json!({ "ok": true, "stepNumber": 10, "turnId": "turn_10", "pieceSeq": 3, "pieceCount": 3 }), 10_200),
        mk_row(4, 0, "text", json!({ "text": "helper out", "helperId": "h_sub", "stepNumber": 3, "turnId": "turn_h3", "pieceSeq": 1 }), 10_300),
        mk_row(4, 1, "turn_end", json!({ "ok": true, "helperId": "h_sub", "stepNumber": 3, "turnId": "turn_h3", "pieceSeq": 2, "pieceCount": 2 }), 10_350),
        mk_row(5, 0, "user_input", json!({ "text": "next", "clientMessageId": "cmsg_11", "stepNumber": 11, "turnId": "turn_11", "pieceSeq": 1 }), 11_000),
        mk_row(5, 1, "text", json!({ "text": "streaming...", "stepNumber": 11, "stepId": "step_11", "turnId": "turn_11", "pieceSeq": 2 }), 11_100),
        // Partial >120s gap turn: piece 1 + turn_end(pieceSeq=3, pieceCount=3), piece 2 missing!
        mk_row(6, 0, "user_input", json!({ "text": "before gap", "stepNumber": 12, "turnId": "turn_gap", "pieceSeq": 1 }), 12_000),
        mk_row(6, 1, "turn_end", json!({ "ok": true, "stepNumber": 12, "turnId": "turn_gap", "pieceSeq": 3, "pieceCount": 3 }), 12_200),
        // Conflicting repeat at piece 2.
        mk_row(7, 0, "text", json!({ "text": "a", "stepNumber": 13, "turnId": "turn_conf", "pieceSeq": 1 }), 13_000),
        mk_row(7, 1, "text", json!({ "text": "first-2", "stepNumber": 13, "turnId": "turn_conf", "pieceSeq": 2 }), 13_050),
        mk_row(7, 2, "text", json!({ "text": "conflict-2", "stepNumber": 13, "turnId": "turn_conf", "pieceSeq": 2 }), 13_060),
        mk_row(7, 3, "turn_end", json!({ "ok": true, "stepNumber": 13, "turnId": "turn_conf", "pieceSeq": 3, "pieceCount": 3 }), 13_100),
        // Mid-turn post-restart continuation marked incompleteContinuation: true.
        mk_row(8, 0, "text", json!({ "text": "tail", "stepNumber": 14, "turnId": "turn_cont", "pieceSeq": 1, "incompleteContinuation": true }), 14_000),
        mk_row(8, 1, "turn_end", json!({ "ok": true, "stepNumber": 14, "turnId": "turn_cont", "pieceSeq": 2, "pieceCount": 2, "incompleteContinuation": true }), 14_100),
    ]);
    fs::write(
        hooks_root.join(format!("{agent_id}__{}.json", session_id.0)),
        serde_json::to_vec(&rows).unwrap(),
    )
    .unwrap();

    // Separate legacy session with pre-turnId rows: MUST return status="unknown", saved=false!
    let legacy_session = SessionId("s_legacy_no_tid".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: legacy_session.clone(),
            name: Some("legacy".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, legacy_session.0.clone()],
        )
        .await
        .unwrap();
    let legacy_rows = vec![
        mk_row(1, 0, "user_input", json!({ "text": "old prompt", "stepNumber": 1 }), 1_000),
        mk_row(1, 1, "text", json!({ "text": "old reply", "stepNumber": 1 }), 1_100),
        mk_row(1, 2, "turn_end", json!({ "ok": true, "stepNumber": 1 }), 1_200),
    ];
    fs::write(
        hooks_root.join(format!("{agent_id}__{}.json", legacy_session.0)),
        serde_json::to_vec(&legacy_rows).unwrap(),
    )
    .unwrap();

    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-turn-saved".into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = PathBuf::from(&ipc.endpoint().path);
    let tok = ipc.endpoint().token.as_str();

    // 1. Complete 1..=3 turn matches strictly by turnId (with identical retry counted once).
    let ok = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_10" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(ok["status"], "saved");
    assert_eq!(ok["saved"], true);
    assert_eq!(ok["source"], "pact");
    assert_eq!(ok["reason"], "complete_1_to_n");
    assert_eq!(ok["expectedPieces"], 3);
    assert_eq!(ok["recordedPieces"], 3);
    assert_eq!(ok["missingPieces"], json!([]));
    assert_eq!(ok["finalizedAt"], 10_200);

    // 1b. Deep turn buried behind 1,400+ newer rows (> 6x200!) is still found and confirmed saved.
    let deep = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_deep" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(deep["status"], "saved");
    assert_eq!(deep["saved"], true);
    assert_eq!(deep["expectedPieces"], 3);

    // 1c. Conflicting IDs on same step number: saved turn_10 at step 10 MUST NEVER confirm unsaved turn_other at step 10!
    let conflicting_step = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_other_on_step_10", "step": 10, "stepId": "step_10", "clientMessageId": "cmsg_10" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(conflicting_step["saved"], false);
    assert_eq!(conflicting_step["status"], "not_found");

    // 2. Partial Main Turn 2 (no turn_end) fails closed with `turn_not_finalized`.
    let partial = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_11" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(partial["status"], "incomplete");
    assert_eq!(partial["saved"], false);
    assert_eq!(partial["reason"], "turn_not_finalized");

    // 2b. Partial turn with missing middle piece (after >120s Gateway gap) fails closed with missingPieces=[2].
    let gap = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_gap" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(gap["status"], "incomplete");
    assert_eq!(gap["saved"], false);
    assert_eq!(gap["reason"], "missing_pieces");
    assert_eq!(gap["expectedPieces"], 3);
    assert_eq!(gap["recordedPieces"], 2);
    assert_eq!(gap["missingPieces"], json!([2]));

    // 2c. Conflicting repeat at piece 2 fails closed with `conflicting_piece_seq`.
    let conf = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_conf" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(conf["status"], "incomplete");
    assert_eq!(conf["saved"], false);
    assert_eq!(conf["reason"], "conflicting_piece_seq");

    // 2d. Mid-turn continuation marked incompleteContinuation: true fails closed.
    let cont = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_cont" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(cont["status"], "incomplete");
    assert_eq!(cont["saved"], false);
    assert_eq!(cont["reason"], "incomplete_turn");

    // 3. Helper stream isolation: helper turn h_sub matches with helperId="h_sub", NOT on main stream.
    let helper_ok = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "helperId": "h_sub", "turnId": "turn_h3" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(helper_ok["status"], "saved");
    assert_eq!(helper_ok["saved"], true);
    assert_eq!(helper_ok["reason"], "complete_1_to_n");

    let helper_on_main = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_h3" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(helper_on_main["saved"], false);
    assert_eq!(helper_on_main["status"], "not_found");

    // 4. Legacy pre-turnId recording answers `status: "unknown", saved: false`, NEVER `saved: true`.
    let legacy = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": legacy_session.0, "turnId": "turn_any", "step": 1 }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(legacy["status"], "unknown");
    assert_eq!(legacy["saved"], false);
    assert_eq!(legacy["reason"], "legacy_no_turn_id");

    // 5. Missing turnId (even if step/clientMessageId passed) fails closed with `unknown`.
    let anon = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "step": 10, "clientMessageId": "cmsg_10" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(anon["status"], "unknown");
    assert_eq!(anon["saved"], false);
    assert_eq!(anon["reason"], "missing_turn_id");

    // 6. Unknown session with no recording fails closed.
    let missing = send_query(
        &sock,
        tok,
        local_operator(),
        "session.turn_saved",
        json!({ "sessionId": "s_no_such", "turnId": "turn_1" }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(missing["status"], "not_found");
    assert_eq!(missing["saved"], false);
    assert_eq!(missing["reason"], "no_recording");

    // 7. Standard agent caller is refused with FORBIDDEN.
    let denied = send_query(
        &sock,
        tok,
        non_admin_agent_caller(agent_id, &session_id.0),
        "session.turn_saved",
        json!({ "sessionId": session_id.0, "turnId": "turn_10" }),
    )
    .await;
    assert!(denied.error.is_some(), "agent must be refused session.turn_saved");

    // 8. `live.turn_recorded` carries complete/expectedPieces/recordedPieces/missingPieces/dropped/reason.
    let rec_resp = send_query(
        &sock,
        tok,
        local_operator(),
        "live.turn_recorded",
        json!({
            "sessionId": session_id.0,
            "step": 10,
            "turnId": "turn_10",
            "stepId": "step_10",
            "clientMessageId": "cmsg_10",
            "complete": true,
            "expectedPieces": 3,
            "recordedPieces": 3,
            "missingPieces": [],
            "dropped": false,
            "reason": "complete",
        }),
    )
    .await;
    assert!(rec_resp.error.is_none(), "live.turn_recorded failed: {:?}", rec_resp.error);
    let (_sub, snap) = state.core_events.subscribe(Default::default());
    let recorded = snap
        .recorded_turns
        .iter()
        .find(|r| r.session_id == session_id.0 && r.turn_id.as_deref() == Some("turn_10"))
        .expect("recordedTurns entry present");
    assert!(recorded.complete);
    assert_eq!(recorded.expected_pieces, Some(3));
    assert_eq!(recorded.recorded_pieces, Some(3));
    assert!(recorded.missing_pieces.is_empty());
    assert!(!recorded.dropped);
    assert_eq!(recorded.reason, "complete");
    assert_eq!(recorded.client_message_id.as_deref(), Some("cmsg_10"));
    assert_eq!(recorded.step, Some(10));
    assert_eq!(recorded.step_id.as_deref(), Some("step_10"));
}

#[tokio::test]
async fn interrupted_plain_turn_never_claims_a_complete_receipt() {
    use nexus::daemon::core_events::{CoreEventFilter, SubscriberDelivery};
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    let home = tempfile::tempdir().unwrap();
    let open = || async {
        let db = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(Arc::new(db.compatibility_store()), &Config::default())
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
    };
    let mut ids = vec![];
    {
        let state = open().await;
        let (sub, _) = state.core_events.subscribe(CoreEventFilter {
            events: ["live.piece".into()].into(),
            ..Default::default()
        });
        for helper in [None, Some("helper")] {
            for (kind, data) in [
                (
                    AgentUpdateKind::Text,
                    json!({"helperId":helper,"text":"partial"}),
                ),
                (
                    AgentUpdateKind::TurnEnd,
                    json!({"helperId":helper,"incompleteContinuation":true,"status":"interrupted"}),
                ),
            ] {
                state
                    .ws
                    .emit(WsEvent::AgentUpdate {
                        session_id: SessionId("s_partial".into()),
                        kind,
                        data,
                    })
                    .await;
            }
            let frame = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                        if frame.data["pieceKind"] == "turn_recorded" {
                            break frame;
                        }
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(frame.data["complete"], false);
            ids.push((helper, frame.data["turnId"].clone()));
        }
    }
    let state = open().await;
    let ipc = daemon_ipc::spawn_daemon_ipc(state, "boot-partial".into(), home.path()).unwrap();
    let sock = PathBuf::from(&ipc.endpoint().path);
    let token = ipc.endpoint().token.as_str();
    for (helper, id) in ids {
        let result = send_query(
            &sock,
            token,
            local_operator(),
            "session.turn_saved",
            json!({"sessionId":"s_partial","turnId":id,"helperId":helper}),
        )
        .await
        .result
        .unwrap();
        assert_eq!(result["saved"], false);
        assert_eq!(result["status"], "incomplete");
        assert_eq!(result["source"], "sqlite");
    }
    let page = send_query(
        &sock,
        token,
        local_operator(),
        "session.history",
        json!({"sessionId":"s_partial"}),
    )
    .await
    .result
    .unwrap();
    assert_eq!(page["turns"].as_array().unwrap().len(), 2);
    for turn in page["turns"].as_array().unwrap() {
        assert_eq!(turn["incomplete"], true);
    }
}

//! Integration tests for durable `.pact` turn-saved verification (`session.turn_saved`)
//! and `live.turn_recorded` `clientMessageId` propagation.

#![cfg(unix)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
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

fn encode_cursor(row: &Value, source: &str, identity: &str, snapshot: u64) -> String {
    let payload = json!({
        "cursor": {
            "ordinal": row["ordinal"],
            "record_id": row["record"]["record_id"],
            "revision": row["revision"],
        },
        "identity": identity,
        "snapshot": snapshot,
        "source": source,
        "version": 1,
    });
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap())
}

fn handle_turn_saved_read_request(hooks_root: &Path, req: &Value) -> Value {
    let req_id = req["request_id"].as_str().unwrap_or("req");
    let binding = &req["binding"];
    let query = &req["query"];
    let agent_id = binding["agentId"].as_str().unwrap_or("");
    let session_id = binding["sessionId"].as_str().unwrap_or("");
    let direction = query["direction"].as_str().unwrap_or("before");
    let limit = query["limit"].as_u64().unwrap_or(60) as usize;
    let cursor_str = query["cursor"].as_str();

    let fixture_path = hooks_root.join(format!("{agent_id}__{session_id}.json"));
    let Ok(raw) = fs::read(&fixture_path) else {
        return json!({
            "version": 1,
            "request_id": req_id,
            "ok": true,
            "result": {
                "version": 1,
                "binding": binding,
                "recordingId": format!("rec_{agent_id}_{session_id}"),
                "nativeVersion": {"fileIdentity": "empty", "branchId": "main", "revision": 0},
                "records": [],
                "before": Value::Null,
                "after": Value::Null,
                "has_before": false,
                "has_after": false,
            }
        });
    };
    let mut rows: Vec<Value> = serde_json::from_slice(&raw).unwrap_or_default();
    let row_key = |r: &Value| -> (u64, u64) {
        (
            r["revision"].as_u64().unwrap_or(0),
            r["ordinal"].as_u64().unwrap_or(0),
        )
    };
    rows.sort_by_key(row_key);
    let source = format!("src_{agent_id}");
    let identity = format!("id_{agent_id}");
    let snapshot = rows.last().and_then(|r| r["revision"].as_u64()).unwrap_or(0);

    let (selected, has_before, has_after): (Vec<Value>, bool, bool) = if let Some(cs) = cursor_str {
        let dec_bytes = URL_SAFE_NO_PAD.decode(cs.as_bytes()).unwrap_or_default();
        let dec: Value = serde_json::from_slice(&dec_bytes).unwrap_or(Value::Null);
        let c = &dec["cursor"];
        let ckey = (
            c["revision"].as_u64().unwrap_or(0),
            c["ordinal"].as_u64().unwrap_or(0),
        );
        if direction == "before" {
            let older: Vec<Value> = rows.iter().filter(|r| row_key(r) < ckey).cloned().collect();
            let start = older.len().saturating_sub(limit);
            let sel = older[start..].to_vec();
            let hb = start > 0;
            let ha = rows.iter().any(|r| row_key(r) >= ckey);
            (sel, hb, ha)
        } else {
            let newer: Vec<Value> = rows.iter().filter(|r| row_key(r) > ckey).cloned().collect();
            let sel: Vec<Value> = newer.iter().take(limit).cloned().collect();
            let hb = rows.iter().any(|r| row_key(r) <= ckey);
            let ha = newer.len() > sel.len();
            (sel, hb, ha)
        }
    } else if direction == "before" {
        let start = rows.len().saturating_sub(limit);
        (rows[start..].to_vec(), start > 0, false)
    } else {
        let sel: Vec<Value> = rows.iter().take(limit).cloned().collect();
        let ha = rows.len() > sel.len();
        (sel, false, ha)
    };

    let before_cur = selected
        .first()
        .map(|r| encode_cursor(r, &source, &identity, snapshot));
    let after_cur = selected
        .last()
        .map(|r| encode_cursor(r, &source, &identity, snapshot));
    json!({
        "version": 1,
        "request_id": req_id,
        "ok": true,
        "result": {
            "version": 1,
            "binding": binding,
            "recordingId": format!("rec_{agent_id}_{session_id}"),
            "nativeVersion": {"fileIdentity": identity, "branchId": "main", "revision": snapshot},
            "records": selected,
            "before": before_cur,
            "after": after_cur,
            "has_before": has_before,
            "has_after": has_after,
        }
    })
}

struct ReadServerGuard {
    shutdown: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
    sock_path: PathBuf,
    endpoint_path: PathBuf,
}

impl Drop for ReadServerGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let _ = fs::remove_file(&self.sock_path);
        let _ = fs::remove_file(&self.endpoint_path);
    }
}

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

fn test_operator_probe() -> Arc<dyn nexus::operator_provenance::ProcessProvenanceProbe> {
    struct TestOperatorProbe {
        peer_pid: u32,
        euid: u32,
    }
    impl nexus::operator_provenance::ProcessProvenanceProbe for TestOperatorProbe {
        fn current_euid(&self) -> Option<u32> {
            Some(self.euid)
        }
        fn process_start_ticks(&self, pid: u32) -> Option<u64> {
            nexus::operator_provenance::OsProcessProvenanceProbe.process_start_ticks(pid)
        }
        fn process_tty(&self, pid: u32) -> Option<nexus::operator_provenance::ProcessTtyInfo> {
            (pid == self.peer_pid).then_some(nexus::operator_provenance::ProcessTtyInfo {
                tty_nr: 34817,
                pgrp: pid as i32,
                tpgid: pid as i32,
            })
        }
        fn inspect_process(
            &self,
            pid: u32,
        ) -> Result<nexus::operator_provenance::ProcessSnapshot, String> {
            let shell_pid = u32::MAX;
            if pid == shell_pid {
                return Ok(nexus::operator_provenance::ProcessSnapshot {
                    pid,
                    ppid: Some(1),
                    comm: Some("bash".into()),
                    cmdline: vec!["-bash".into()],
                    cgroup_text: Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
                });
            }
            if pid == self.peer_pid {
                return Ok(nexus::operator_provenance::ProcessSnapshot {
                    pid,
                    ppid: Some(shell_pid),
                    comm: Some("nexus-cli".into()),
                    cmdline: vec!["nexus-cli".into()],
                    cgroup_text: Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
                });
            }
            if pid != 1 {
                return nexus::operator_provenance::OsProcessProvenanceProbe.inspect_process(pid);
            }
            Ok(nexus::operator_provenance::ProcessSnapshot {
                pid,
                ppid: None,
                comm: Some("systemd".into()),
                cmdline: vec!["/sbin/init".into()],
                cgroup_text: Some("0::/init.scope\n".into()),
            })
        }
    }
    Arc::new(TestOperatorProbe {
        peer_pid: std::process::id(),
        euid: unsafe { libc::geteuid() },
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

fn install_fake_recorder(
    nexus_home: &Path,
) -> (
    PathBuf,
    ReadServerGuard,
    nexus::daemon::pact_recorder::ReadGrantIssuer,
) {
    let root = nexus_home.join("existing chat archive");
    fs::write(
        nexus_home.join("nexus.toml"),
        format!("[recording]\nroot = {}\n", json!(root)),
    )
    .unwrap();
    let hooks_root = root.join("hooks");
    let plugin_dir = nexus_home.join("plugins").join("example-recorder");
    let bin_dir = plugin_dir.join("bin");
    fs::create_dir_all(&hooks_root).unwrap();
    fs::create_dir_all(&bin_dir).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&hooks_root, fs::Permissions::from_mode(0o700)).unwrap();

    let bin_path = bin_dir.join("recorder");
    fs::write(&bin_path, "#!/bin/sh\nexit 0\n").unwrap();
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

    let candidate_sock = hooks_root.join("recorder-read.sock");
    let sock_path = if candidate_sock.as_os_str().len() > 96 {
        std::env::temp_dir().join(format!(
            "nexus-fake-ts-{}.sock",
            uuid::Uuid::new_v4().simple()
        ))
    } else {
        candidate_sock
    };
    let _ = fs::remove_file(&sock_path);
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();

    let grant_issuer = nexus::daemon::pact_recorder::ReadGrantIssuer::new(
        "gen-turn-saved".to_string(),
        [0x33u8; 32],
    );
    let endpoint_path = hooks_root.join(nexus::daemon::pact_history::RECORDER_READ_ENDPOINT_FILENAME);
    fs::write(
        &endpoint_path,
        serde_json::to_vec(&json!({
            "version": 1,
            "transport": "unix",
            "address": sock_path.to_string_lossy(),
            "generation": "gen-turn-saved",
            "pid": std::process::id(),
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&endpoint_path, fs::Permissions::from_mode(0o600)).unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let shut_bg = Arc::clone(&shutdown);
    let root_bg = hooks_root.clone();
    let verifier_bg = grant_issuer.clone();
    let seen_nonces = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<String>::new()));
    let handle = std::thread::spawn(move || {
        while !shut_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let root_w = root_bg.clone();
                    let ver_w = verifier_bg.clone();
                    let nonces_w = Arc::clone(&seen_nonces);
                    let shut_w = Arc::clone(&shut_bg);
                    std::thread::spawn(move || {
                        let mut writer = stream.try_clone().unwrap();
                        let mut reader = BufReader::new(stream);
                        let mut line = String::new();
                        loop {
                            if shut_w.load(Ordering::Acquire) {
                                break;
                            }
                            line.clear();
                            let Ok(n) = reader.read_line(&mut line) else {
                                break;
                            };
                            if n == 0 {
                                break;
                            }
                            let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                                break;
                            };
                            let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                            let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                            let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                            let op = req["op"].as_str().unwrap_or("");
                            let rid = req["request_id"].as_str().unwrap_or("");
                            let auth_ok = match ver_w.verify_grant_for_request(
                                &req["grant"],
                                gw,
                                aid,
                                sid,
                                op,
                                rid,
                            ) {
                                Ok(nonce) => nonces_w.lock().unwrap().insert(nonce),
                                Err(_) => false,
                            };
                            let resp = if !auth_ok {
                                json!({ "version": 1, "request_id": req["request_id"], "ok": false, "error": { "code": "unauthorized" } })
                            } else {
                                handle_turn_saved_read_request(&root_w, &req)
                            };
                            let mut out = serde_json::to_vec(&resp).unwrap();
                            out.push(b'\n');
                            if writer.write_all(&out).is_err() || writer.flush().is_err() {
                                break;
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    let guard = ReadServerGuard {
        shutdown,
        handle: Some(handle),
        sock_path,
        endpoint_path,
    };
    (hooks_root, guard, grant_issuer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_turn_saved_verifies_finalized_turns_and_fails_closed() {
    let home = tempfile::tempdir().unwrap();
    let (hooks_root, _read_server, grant_issuer) = install_fake_recorder(home.path());
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned())
        .with_pact_read_grant_issuer(None, grant_issuer);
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

    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state.clone(),
        "boot-turn-saved".into(),
        home.path(),
        test_operator_probe(),
    )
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
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-partial".into(),
        home.path(),
        test_operator_probe(),
    )
    .unwrap();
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

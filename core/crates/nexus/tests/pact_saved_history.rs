//! Integration tests for direct read-only PACT saved history via `session.history`
//! and `session.history.block` (backwards pagination, SQLite/openTurn seam dedup,
//! active-branch rewind pruning, legacy unnumbered chats, and O(1) full-block fetch).

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ids::SessionId;
use nexus_contracts::{AgentId, Caller, Request, Tier, JSONRPC_VERSION};
use nexus_store::repos::{AgentSessionMessages, NewAgentSessionMessage};
use nexus_store::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn migrated() -> Arc<Store> {
    let store = Store::open(":memory:").await.expect("open store");
    store.migrate().await.expect("migrate store");
    Arc::new(store)
}

async fn call_rpc(state: &AppState, method: &str, params: Value) -> Value {
    let resp = route_request(
        state,
        Some(operator_caller()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: method.to_string(),
            params: Some(params),
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "rpc {method} failed: {:?}",
        resp.error
    );
    resp.result.expect("rpc result")
}

fn encode_fake_cursor(row: &Value, source: &str, identity: &str, snapshot: u64) -> String {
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

fn handle_fake_read_request(hooks_root: &Path, req: &Value) -> Value {
    let req_id = req["request_id"].as_str().unwrap_or("req");
    let binding = &req["binding"];
    let query = &req["query"];
    let agent_id = binding["agentId"].as_str().unwrap_or("");
    let session_id = binding["sessionId"].as_str().unwrap_or("");
    let direction = query["direction"].as_str().unwrap_or("before");
    let limit = query["limit"].as_u64().unwrap_or(60) as usize;
    let cursor_str = query["cursor"].as_str();

    let log_path = hooks_root.join("queries.jsonl");
    if let Ok(mut lf) = fs::OpenOptions::new().create(true).append(true).open(&log_path) {
        let _ = writeln!(
            lf,
            "{}",
            json!({
                "agentId": agent_id,
                "sessionId": session_id,
                "direction": direction,
                "limit": limit,
                "hasCursor": cursor_str.is_some(),
            })
        );
    }

    let empty_resp = || {
        json!({
            "version": 1,
            "request_id": req_id,
            "ok": true,
            "result": {
                "version": 1,
                "binding": binding,
                "recordingId": format!("rec_{agent_id}_{session_id}"),
                "nativeVersion": Value::Null,
                "records": [],
                "before": Value::Null,
                "after": Value::Null,
                "has_before": false,
                "has_after": false,
            }
        })
    };

    let fixture_path = hooks_root.join(format!("{agent_id}__{session_id}.json"));
    let Ok(raw) = fs::read(&fixture_path) else {
        return empty_resp();
    };
    let Ok(data) = serde_json::from_slice::<Value>(&raw) else {
        return empty_resp();
    };
    if let Some(obj) = data.as_object() {
        if obj.get("failRead").and_then(Value::as_bool) == Some(true) {
            return json!({
                "version": 1,
                "request_id": req_id,
                "ok": false,
                "error": {
                    "code": "io_error",
                    "message": obj
                        .get("failMessage")
                        .and_then(Value::as_str)
                        .unwrap_or("simulated read error"),
                }
            });
        }
        if let Some(max_limit) = obj.get("maxLimit").and_then(Value::as_u64) {
            if (limit as u64) > max_limit {
                return json!({
                    "version": 1,
                    "request_id": req_id,
                    "ok": false,
                    "error": {
                        "code": "frame_too_large",
                        "message": "chunk exceeds frame limit",
                    }
                });
            }
        }
    }

    let rows: Vec<Value> = if let Some(by_gw) = data.get("byGateway").and_then(Value::as_object) {
        let gw = binding["gateway"].as_str().unwrap_or("");
        match by_gw.get(gw).and_then(Value::as_array) {
            Some(arr) if !arr.is_empty() => arr.clone(),
            _ => return empty_resp(),
        }
    } else if let Some(req_gw) = data.get("requiredGateway").and_then(Value::as_str) {
        if binding["gateway"].as_str() != Some(req_gw) {
            return empty_resp();
        }
        data.get("rows")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    } else if let Some(arr) = data.get("rows").and_then(Value::as_array) {
        arr.clone()
    } else if let Some(arr) = data.as_array() {
        arr.clone()
    } else {
        Vec::new()
    };

    let source = format!("src_{agent_id}");
    let identity = format!("fid_{session_id}");
    let snapshot = rows
        .iter()
        .filter_map(|r| r["revision"].as_u64())
        .max()
        .unwrap_or(0);
    let row_key = |r: &Value| -> (u64, u64) {
        (
            r["revision"].as_u64().unwrap_or(0),
            r["ordinal"].as_u64().unwrap_or(0),
        )
    };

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
        .map(|r| encode_fake_cursor(r, &source, &identity, snapshot));
    let after_cur = selected
        .last()
        .map(|r| encode_fake_cursor(r, &source, &identity, snapshot));
    json!({
        "version": 1,
        "request_id": req_id,
        "ok": true,
        "result": {
            "version": 1,
            "binding": binding,
            "recordingId": format!("rec_{agent_id}_{session_id}"),
            "nativeVersion": {
                "fileIdentity": identity,
                "branchId": "main",
                "revision": snapshot,
            },
            "records": selected,
            "before": before_cur,
            "after": after_cur,
            "has_before": has_before,
            "has_after": has_after,
        }
    })
}

struct FakeReadServerGuard {
    shutdown: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
    sock_path: PathBuf,
    endpoint_path: PathBuf,
}

impl Drop for FakeReadServerGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let _ = fs::remove_file(&self.sock_path);
        let _ = fs::remove_file(&self.endpoint_path);
    }
}

#[cfg(unix)]
fn start_fake_read_server(
    hooks_root: &Path,
    grant_issuer: nexus::daemon::pact_recorder::ReadGrantIssuer,
    kill_mid_read: Arc<AtomicBool>,
    read_delay_ms: Arc<std::sync::atomic::AtomicU64>,
    read_started: Option<Arc<AtomicBool>>,
    disconnect_observed: Option<Arc<AtomicBool>>,
) -> FakeReadServerGuard {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener;

    let candidate_sock = hooks_root.join("recorder-read.sock");
    let sock_path = if candidate_sock.as_os_str().len() > 96 {
        std::env::temp_dir().join(format!(
            "nexus-fake-rr-{}.sock",
            uuid::Uuid::new_v4().simple()
        ))
    } else {
        candidate_sock
    };
    let _ = fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path).expect("bind fake recorder read sock");
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();

    let endpoint_path = hooks_root.join(nexus::daemon::pact_history::RECORDER_READ_ENDPOINT_FILENAME);
    fs::write(
        &endpoint_path,
        serde_json::to_vec(&json!({
            "version": 1,
            "transport": "unix",
            "address": sock_path.to_string_lossy(),
            "generation": grant_issuer.generation(),
            "pid": std::process::id(),
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&endpoint_path, fs::Permissions::from_mode(0o600)).unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let shut_bg = Arc::clone(&shutdown);
    let root_bg = hooks_root.to_path_buf();
    let seen_nonces = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<String>::new()));
    let handle = std::thread::spawn(move || {
        while !shut_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let root_w = root_bg.clone();
                    let verifier_w = grant_issuer.clone();
                    let nonces_w = Arc::clone(&seen_nonces);
                    let shut_w = Arc::clone(&shut_bg);
                    let kill_w = Arc::clone(&kill_mid_read);
                    let delay_w = Arc::clone(&read_delay_ms);
                    let started_w = read_started.clone();
                    let disc_w = disconnect_observed.clone();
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
                            if let Some(ref flag) = started_w {
                                flag.store(true, Ordering::Release);
                            }
                            if kill_w.load(Ordering::Acquire) {
                                // Simulate recorder killed during an in-flight read: drop socket!
                                break;
                            }
                            let delay = delay_w.load(Ordering::Acquire);
                            if delay > 0 {
                                // Sleep in short slices while checking if peer closed the socket.
                                let started = std::time::Instant::now();
                                let _ = reader.get_ref().set_nonblocking(true);
                                let mut probe = [0u8; 1];
                                while started.elapsed() < Duration::from_millis(delay)
                                    && !shut_w.load(Ordering::Acquire)
                                {
                                    use std::io::Read as _;
                                    match reader.get_mut().read(&mut probe) {
                                        Ok(0) => {
                                            if let Some(ref flag) = disc_w {
                                                flag.store(true, Ordering::Release);
                                            }
                                            return;
                                        }
                                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                            std::thread::sleep(Duration::from_millis(10));
                                        }
                                        Err(_) => {
                                            if let Some(ref flag) = disc_w {
                                                flag.store(true, Ordering::Release);
                                            }
                                            return;
                                        }
                                        Ok(_) => {}
                                    }
                                }
                                let _ = reader.get_ref().set_nonblocking(false);
                            }
                            let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                                break;
                            };
                            let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                            let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                            let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                            let op = req["op"].as_str().unwrap_or("");
                            let rid = req["request_id"].as_str().unwrap_or("");
                            let auth_ok = match verifier_w.verify_grant_for_request(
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
                                json!({
                                    "version": 1,
                                    "request_id": req["request_id"],
                                    "ok": false,
                                    "error": { "code": "unauthorized" }
                                })
                            } else {
                                handle_fake_read_request(&root_w, &req)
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
    FakeReadServerGuard {
        shutdown,
        handle: Some(handle),
        sock_path,
        endpoint_path,
    }
}

struct PactTestFixture {
    _temp: tempfile::TempDir,
    nexus_home: PathBuf,
    hooks_root: PathBuf,
    bin_sha: String,
    plugin_dir: PathBuf,
    grant_issuer: nexus::daemon::pact_recorder::ReadGrantIssuer,
    kill_mid_read: Arc<AtomicBool>,
    read_delay_ms: Arc<std::sync::atomic::AtomicU64>,
    read_server: Option<FakeReadServerGuard>,
}

impl PactTestFixture {
    fn create() -> Self {
        let temp = tempfile::tempdir().expect("tempdir");
        let nexus_home = temp.path().to_path_buf();
        let hooks_root = nexus_home.join("recordings").join("hooks");
        let plugin_dir = nexus_home.join("plugins").join("example-recorder");
        let bin_dir = plugin_dir.join("bin");
        fs::create_dir_all(&hooks_root).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&hooks_root, fs::Permissions::from_mode(0o700)).unwrap();
        }

        let bin_path = bin_dir.join("recorder");
        fs::write(&bin_path, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let bin_sha = hex_sha256(&bin_path);
        let grant_issuer = nexus::daemon::pact_recorder::ReadGrantIssuer::new(
            format!("gen-fake-{}", uuid::Uuid::new_v4().simple()),
            [0x2au8; 32],
        );
        let kill_mid_read = Arc::new(AtomicBool::new(false));
        let read_delay_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        #[cfg(unix)]
        let read_server = Some(start_fake_read_server(
            &hooks_root,
            grant_issuer.clone(),
            Arc::clone(&kill_mid_read),
            Arc::clone(&read_delay_ms),
            None,
            None,
        ));
        #[cfg(not(unix))]
        let read_server = None;

        let fx = Self {
            _temp: temp,
            nexus_home,
            hooks_root,
            bin_sha,
            plugin_dir,
            grant_issuer,
            kill_mid_read,
            read_delay_ms,
            read_server,
        };
        fx.set_plugin_enabled(true);
        fx
    }

    fn set_plugin_enabled(&self, enabled: bool) {
        let registry_json = json!({
            "schemaVersion": 1,
            "plugins": {
                "example-recorder": {
                    "id": "example-recorder",
                    "state": if enabled { "enabled" } else { "disabled" },
                    "stateDir": self.nexus_home.join("plugin-state").join("example-recorder").to_string_lossy(),
                    "installDir": self.plugin_dir.to_string_lossy(),
                    "installedAt": 1000,
                    "updatedAt": 1000,
                    "manifest": {
                        "schemaVersion": 1,
                        "id": "example-recorder",
                        "package": "example-recorder",
                        "version": "1.0.0",
                        "binary": "bin/recorder",
                        "capabilities": ["recording.pact"],
                        "files": {
                            "bin/recorder": self.bin_sha
                        }
                    }
                }
            }
        });
        let reg_path = self.nexus_home.join("plugins").join("registry.json");
        fs::write(&reg_path, serde_json::to_vec_pretty(&registry_json).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&reg_path, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    fn stop_read_server(&mut self) {
        self.read_server.take();
    }

    #[cfg(unix)]
    fn restart_read_server(
        &mut self,
        read_started: Option<Arc<AtomicBool>>,
        disconnect_observed: Option<Arc<AtomicBool>>,
    ) {
        self.read_server.take();
        self.read_server = Some(start_fake_read_server(
            &self.hooks_root,
            self.grant_issuer.clone(),
            Arc::clone(&self.kill_mid_read),
            Arc::clone(&self.read_delay_ms),
            read_started,
            disconnect_observed,
        ));
    }

    fn write_pact_rows(&self, agent_id: &str, session_id: &str, rows: &[Value]) {
        let p = self.hooks_root.join(format!("{agent_id}__{session_id}.json"));
        fs::write(p, serde_json::to_vec(rows).unwrap()).unwrap();
    }

    fn read_query_log(&self) -> Vec<Value> {
        let p = self.hooks_root.join("queries.jsonl");
        let Ok(raw) = fs::read_to_string(p) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect()
    }

    fn state_with(&self, store: Arc<Store>) -> AppState {
        AppState::wire(store, &Config::default())
            .with_nexus_home(self.nexus_home.to_string_lossy().into_owned())
            .with_pact_read_grant_issuer(None, self.grant_issuer.clone())
    }
}

fn hex_sha256(path: &Path) -> String {
    let bytes = fs::read(path).unwrap();
    let digest = Sha256::digest(&bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn mk_row(rev: u64, ord: u64, rec_id: &str, kind: &str, data: Value) -> Value {
    json!({
        "branch_id": "main",
        "revision": rev,
        "ordinal": ord,
        "created_at_ms": 1_700_000_000_000i64 + (rev as i64) * 1000 + (ord as i64) * 10,
        "record": {
            "record_id": rec_id,
            "kind": "nexus.recording.hook.v1",
            "payload": {
                "event": {
                    "protocol": "nexus.agent-hook/v1",
                    "document": {
                        "kind": kind,
                        "data": data,
                    }
                }
            }
        }
    })
}

async fn insert_session(store: &Store, session_id: &str, agent_id: &str, name: &str) {
    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at, metadata_json, metadata_revision) \
             VALUES (?1, 'default', ?2, 'claude', 'agent', 1000, '{}', 1)",
            (agent_id, name),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat) \
             VALUES (?1, ?2, 'claude', 'acp', 'offline', 0, 1000, 1500)",
            (session_id, agent_id),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, created_at) \
             VALUES (?1, ?2, ?3, 'claude', 'agent', 'acp', 'default', 'offline', 1000)",
            (session_id, agent_id, name),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn pact_history_paginates_back_to_first_turn_with_zero_drops_or_duplicates() {
    let mut fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_long", "ag_long", "longchat").await;

    let mut rows = Vec::new();
    for turn in 1u64..=12 {
        let user_step = turn * 2 - 1;
        let asst_step = turn * 2;
        rows.push(mk_row(
            turn,
            0,
            &format!("rec_u_{turn}"),
            "user_input",
            json!({
                "text": format!("prompt number {turn}"),
                "clientMessageId": format!("cm_turn_{turn}"),
                "stepNumber": user_step,
                "stepId": format!("st_{user_step}"),
            }),
        ));
        rows.push(mk_row(
            turn,
            1,
            &format!("rec_a_{turn}"),
            "text",
            json!({
                "text": format!("answer number {turn}"),
                "stepNumber": asst_step,
                "stepId": format!("st_{asst_step}"),
            }),
        ));
        rows.push(mk_row(
            turn,
            2,
            &format!("rec_end_{turn}"),
            "turn_end",
            json!({ "ok": true }),
        ));
    }
    fx.write_pact_rows("ag_long", "sess_long", &rows);

    // Upgrade leaves the original recordings in place, outside the default tree.
    let custom = fx.nexus_home.join("existing chat archive");
    fx.stop_read_server();
    fs::rename(fx.hooks_root.parent().unwrap(), &custom).unwrap();
    fx.hooks_root = custom.join("hooks");
    #[cfg(unix)]
    fx.restart_read_server(None, None);
    fs::write(fx.nexus_home.join("nexus.toml"),
        format!("[recording]\nroot = {}\n", json!(custom))).unwrap();
    let state = fx.state_with(store);
    let mut collected_prompts: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0usize;

    loop {
        pages += 1;
        assert!(pages <= 10, "pagination loop did not terminate");
        let params = match &cursor {
            Some(c) => json!({ "agentId": "ag_long", "limitTurns": 3, "before": c }),
            None => json!({ "agentId": "ag_long", "limitTurns": 3 }),
        };
        let res = call_rpc(&state, "session.history", params).await;
        assert_eq!(res["recordingSource"], "pact");
        let turns = res["turns"].as_array().expect("turns array");
        for t in turns {
            let prompt = t["messages"][0]["blocks"][0]["text"]
                .as_str()
                .expect("user text")
                .to_string();
            collected_prompts.push(prompt);
        }
        let has_more = res["hasMore"].as_bool().unwrap();
        cursor = res["nextBefore"].as_str().map(str::to_string);
        if !has_more {
            assert!(cursor.is_none());
            break;
        }
        assert!(cursor.is_some());
    }

    assert_eq!(pages, 4);
    let expected: Vec<String> = (1u64..=12)
        .rev()
        .map(|n| format!("prompt number {n}"))
        .collect();
    assert_eq!(collected_prompts, expected);
    fs::rename(&custom, fx.nexus_home.join("offline")).unwrap();
    let fallback = call_rpc(&state, "session.history", json!({"agentId":"ag_long"})).await;
    assert_eq!(fallback["historySource"], "plain");
    assert_eq!(fallback["historySourceReason"], "recorder_not_running");
    assert!(!custom.exists());
}

#[tokio::test]
async fn pact_history_joins_seamlessly_behind_sqlite_and_open_turn_without_duplicates() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_seam", "ag_seam", "seamer").await;

    // PACT has all 6 finalized turns (steps 10..21).
    let mut pact_rows = Vec::new();
    for turn in 1u64..=6 {
        let u_step = 8 + turn * 2;
        let a_step = u_step + 1;
        pact_rows.push(mk_row(
            turn,
            0,
            &format!("rec_su_{turn}"),
            "user_input",
            json!({
                "text": format!("turn {turn} question"),
                "clientMessageId": format!("cm_seam_{turn}"),
                "stepNumber": u_step,
                "stepId": format!("sid_{u_step}"),
            }),
        ));
        pact_rows.push(mk_row(
            turn,
            1,
            &format!("rec_sa_{turn}"),
            "text",
            json!({
                "text": format!("turn {turn} answer"),
                "stepNumber": a_step,
                "stepId": format!("sid_{a_step}"),
            }),
        ));
        pact_rows.push(mk_row(
            turn,
            2,
            &format!("rec_se_{turn}"),
            "turn_end",
            json!({ "ok": true }),
        ));
    }
    fx.write_pact_rows("ag_seam", "sess_seam", &pact_rows);

    // SQLite hot window holds only the newest 2 turns (turns 5 & 6, steps 18..21).
    let sid = SessionId("sess_seam".into());
    let repo = AgentSessionMessages::new(&store);
    for (idx, turn) in [(1i64, 5u64), (2i64, 6u64)] {
        let u_step = 8 + turn * 2;
        let a_step = u_step + 1;
        let ts = 1_700_000_000_000i64 + (turn as i64) * 1000;
        repo.begin_or_get_open_turn(&sid, idx * 2 - 1, ts)
            .await
            .unwrap();
        let turn_id = format!("turn_{}_{}", sid.0, idx * 2 - 1);
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_u_{turn}"),
            session_id: sid.0.clone(),
            turn_id: turn_id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{
                    "type": "text",
                    "text": format!("turn {turn} question"),
                    "clientMessageId": format!("cm_seam_{turn}"),
                    "stepNumber": u_step,
                    "stepId": format!("sid_{u_step}"),
                }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: idx * 2 - 1,
            last_stream_event_id: idx * 2 - 1,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_a_{turn}"),
            session_id: sid.0.clone(),
            turn_id,
            ordinal: 1,
            role: "assistant".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{
                    "type": "text",
                    "text": format!("turn {turn} answer"),
                    "stepNumber": a_step,
                    "stepId": format!("sid_{a_step}"),
                }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: idx * 2,
            last_stream_event_id: idx * 2,
            created_at: ts + 10,
            updated_at: ts + 10,
            finalized_at: Some(ts + 10),
        })
        .await
        .unwrap();
        repo.finalize_turn(&sid, idx * 2, ts + 20, "finalized")
            .await
            .unwrap();
    }

    let state = fx.state_with(store);
    // Live open turn running on step 22.
    state.core_events.publish_live_piece(
        Some("ag_seam".into()),
        "sess_seam",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(22),
        Some("sid_22".into()),
        Some("turn_open_live".into()),
        Some(99),
        1_700_000_099_000,
        json!({ "text": "streaming now" }),
    );

    // Case A: Page spanning the seam (limitTurns = 4 -> 2 from SQLite + 2 from PACT).
    let page_one = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_seam", "limitTurns": 4 }),
    )
    .await;
    assert_eq!(page_one["contiguousFinishedStep"].as_u64(), Some(21));
    assert!(page_one["openTurn"].is_object());
    assert_eq!(page_one["hasMore"], true);
    let prompts_one: Vec<&str> = page_one["turns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["messages"][0]["blocks"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(
        prompts_one,
        vec![
            "turn 6 question",
            "turn 5 question",
            "turn 4 question",
            "turn 3 question",
        ]
    );

    let next_before = page_one["nextBefore"].as_str().expect("nextBefore cursor");
    let page_two = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_seam", "limitTurns": 4, "before": next_before }),
    )
    .await;
    assert_eq!(page_two["openTurn"], Value::Null);
    assert_eq!(page_two["hasMore"], false);
    assert_eq!(page_two["nextBefore"], Value::Null);
    let prompts_two: Vec<&str> = page_two["turns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["messages"][0]["blocks"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(prompts_two, vec!["turn 2 question", "turn 1 question"]);

    // Case B: Exact SQLite page boundary (limitTurns = 2 -> SQLite fills page 1, nextBefore hops cleanly into PACT).
    let exact_one = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_seam", "limitTurns": 2 }),
    )
    .await;
    assert_eq!(exact_one["hasMore"], true);
    let exact_cur = exact_one["nextBefore"].as_str().expect("pact seam cursor");
    let exact_two = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_seam", "limitTurns": 2, "before": exact_cur }),
    )
    .await;
    let exact_prompts: Vec<&str> = exact_two["turns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["messages"][0]["blocks"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(exact_prompts, vec!["turn 4 question", "turn 3 question"]);
}

#[tokio::test]
async fn pact_history_prunes_rewound_branches_including_assistant_replies_across_pages() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_rewind", "ag_rewind", "rewinder").await;

    let rows = vec![
        mk_row(1, 0, "rec_u_alpha", "user_input", json!({ "text": "first prompt", "clientMessageId": "cm_alpha" })),
        mk_row(1, 1, "rec_a_alpha", "text", json!({ "text": "first answer" })),
        mk_row(1, 2, "rec_e_alpha", "turn_end", json!({ "ok": true })),
        // Two turns that will be rewound:
        mk_row(2, 0, "rec_u_beta_old", "user_input", json!({ "text": "rewound prompt beta", "clientMessageId": "cm_beta_old", "parentUuid": "cm_alpha" })),
        mk_row(2, 1, "rec_a_beta_old", "text", json!({ "text": "rewound answer beta" })),
        mk_row(2, 2, "rec_e_beta_old", "turn_end", json!({ "ok": true })),
        mk_row(3, 0, "rec_u_gamma_old", "user_input", json!({ "text": "rewound prompt gamma", "clientMessageId": "cm_gamma_old", "parentUuid": "cm_beta_old" })),
        mk_row(3, 1, "rec_a_gamma_old", "text", json!({ "text": "rewound answer gamma" })),
        mk_row(3, 2, "rec_e_gamma_old", "turn_end", json!({ "ok": true })),
        // Replacement branch superseding both rewound turns:
        mk_row(
            4,
            0,
            "rec_u_beta_new",
            "user_input",
            json!({
                "text": "replacement prompt beta",
                "clientMessageId": "cm_beta_new",
                "parentUuid": "cm_alpha",
                "supersedesClientMessageId": "cm_beta_old",
                "supersedesClientMessageIds": ["cm_beta_old", "cm_gamma_old"],
            }),
        ),
        mk_row(4, 1, "rec_a_beta_new", "text", json!({ "text": "replacement answer beta" })),
        mk_row(4, 2, "rec_e_beta_new", "turn_end", json!({ "ok": true })),
        mk_row(5, 0, "rec_u_delta", "user_input", json!({ "text": "latest active prompt", "clientMessageId": "cm_delta", "parentUuid": "cm_beta_new" })),
        mk_row(5, 1, "rec_a_delta", "text", json!({ "text": "latest active answer" })),
        mk_row(5, 2, "rec_e_delta", "turn_end", json!({ "ok": true })),
    ];
    fx.write_pact_rows("ag_rewind", "sess_rewind", &rows);

    let state = fx.state_with(store);
    let mut collected: Vec<(String, String)> = Vec::new();
    let mut cursor: Option<String> = None;

    loop {
        let params = match &cursor {
            Some(c) => json!({ "sessionId": "sess_rewind", "limitTurns": 1, "before": c }),
            None => json!({ "sessionId": "sess_rewind", "limitTurns": 1 }),
        };
        let res = call_rpc(&state, "session.history", params).await;
        for t in res["turns"].as_array().unwrap() {
            let u = t["messages"][0]["blocks"][0]["text"].as_str().unwrap().to_string();
            let a = t["messages"][1]["blocks"][0]["text"].as_str().unwrap().to_string();
            // Ensure no rewound assistant reply leaked onto an earlier turn.
            assert_eq!(t["messages"][1]["blocks"].as_array().unwrap().len(), 1);
            collected.push((u, a));
        }
        if !res["hasMore"].as_bool().unwrap() {
            break;
        }
        cursor = res["nextBefore"].as_str().map(str::to_string);
    }

    assert_eq!(
        collected,
        vec![
            ("latest active prompt".into(), "latest active answer".into()),
            ("replacement prompt beta".into(), "replacement answer beta".into()),
            ("first prompt".into(), "first answer".into()),
        ]
    );
}

#[tokio::test]
async fn pact_history_keeps_legacy_steps_null_and_fetches_truncated_blocks_in_o1_with_auth() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_legacy_pact", "ag_legacy_pact", "legacypact").await;

    let big_answer = "A".repeat(24 * 1024);
    let big_tool_output = "T".repeat(20 * 1024);
    let rows = vec![
        mk_row(1, 0, "rec_leg_u", "user_input", json!({ "text": "old unnumbered prompt", "clientMessageId": "cm_leg" })),
        mk_row(1, 1, "rec_leg_t_start", "tool_call", json!({ "id": "call_big", "tool": "Read", "input": { "path": "big.txt" }, "status": "running" })),
        mk_row(1, 2, "rec_leg_t_done", "tool_call", json!({ "id": "call_big", "tool": "Read", "output": big_tool_output, "status": "completed" })),
        mk_row(1, 3, "rec_leg_a", "text", json!({ "text": big_answer })),
        // Paired compaction kept; orphan ended compaction dropped fail-closed.
        mk_row(1, 4, "rec_leg_c_start", "compaction", json!({ "operationId": "cmp_ok", "phase": "started", "source": "seen", "startedAt": 1000 })),
        mk_row(1, 5, "rec_leg_c_end", "compaction", json!({ "operationId": "cmp_ok", "phase": "ended", "source": "seen", "startedAt": 1000, "endedAt": 1500, "summary": "context compacted" })),
        mk_row(1, 6, "rec_leg_c_orphan", "compaction", json!({ "operationId": "cmp_orphan", "phase": "ended", "source": "seen", "endedAt": 1600 })),
        mk_row(1, 7, "rec_leg_end", "turn_end", json!({ "ok": true })),
    ];
    fx.write_pact_rows("ag_legacy_pact", "sess_legacy_pact", &rows);

    let state = fx.state_with(store);
    let res = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_legacy_pact", "limitTurns": 5 }),
    )
    .await;
    assert_eq!(res["contiguousFinishedStep"], Value::Null);
    let turn = &res["turns"][0];
    assert_eq!(turn["firstStep"], Value::Null);
    assert_eq!(turn["lastStep"], Value::Null);
    let blocks = turn["messages"][1]["blocks"].as_array().unwrap();
    // Merged tool_call + truncated text + paired compaction = 3 blocks (orphan compaction dropped!).
    assert_eq!(blocks.len(), 3);
    assert_eq!(blocks[0]["type"], "tool_call");
    assert_eq!(blocks[0]["stepNumber"], Value::Null);
    assert_eq!(blocks[0]["truncated"], true);
    assert_eq!(blocks[0]["fullBytes"].as_u64(), Some((20 * 1024) as u64));
    assert_eq!(blocks[1]["type"], "text");
    assert_eq!(blocks[1]["stepNumber"], Value::Null);
    assert_eq!(blocks[1]["truncated"], true);
    assert_eq!(blocks[1]["fullBytes"].as_u64(), Some((24 * 1024) as u64));
    assert_eq!(blocks[2]["type"], "compaction");
    assert_eq!(blocks[2]["phase"], "ended");
    assert_eq!(blocks[2]["summary"], "context compacted");

    let queries_before_block = fx.read_query_log().len();

    // Fetch both oversized blocks in full via `session.history.block`.
    let tool_block_id = blocks[0]["blockId"].as_str().unwrap();
    let text_block_id = blocks[1]["blockId"].as_str().unwrap();
    assert!(tool_block_id.starts_with("pact:"));
    assert!(text_block_id.starts_with("pact:"));

    let full_tool = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "sess_legacy_pact", "blockId": tool_block_id }),
    )
    .await;
    assert_eq!(full_tool["block"]["truncated"], false);
    assert_eq!(
        full_tool["block"]["output"].as_str().unwrap().len(),
        20 * 1024
    );

    let full_text = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "sess_legacy_pact", "blockId": text_block_id }),
    )
    .await;
    assert_eq!(full_text["block"]["truncated"], false);
    assert_eq!(
        full_text["block"]["text"].as_str().unwrap().len(),
        24 * 1024
    );

    // Verify both block fetches were O(1) cursor seeks (limit <= 2, hasCursor = true).
    let log = fx.read_query_log();
    let block_queries = &log[queries_before_block..];
    assert_eq!(block_queries.len(), 2);
    for q in block_queries {
        assert_eq!(q["hasCursor"], true);
        assert!(q["limit"].as_u64().unwrap() <= 2);
    }

    // Verify authorization: an unrelated agent caller is refused with FORBIDDEN.
    let intruder = Caller {
        agent_id: Some(AgentId("ag_other".into())),
        session: SessionId("sess_other".into()),
        name: "other".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let denied = route_request(
        &state,
        Some(intruder),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "session.history.block".to_string(),
            params: Some(json!({ "sessionId": "sess_legacy_pact", "blockId": text_block_id })),
        },
    )
    .await;
    let err = denied.error.expect("intruder must be denied");
    assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN);
}

#[tokio::test]
async fn pact_history_discovers_recording_from_alternate_gateway_port_when_gateway_is_off() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_alt_port", "ag_alt_port", "altport").await;

    // Simulate a legacy recording created while Gateway ran on port 4195 (not default 4100),
    // with no Gateway currently running (no .gateway-recording.json).
    let manifest_dir = fx.hooks_root.join("nexus_agent_altport_hash");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(
        manifest_dir.join("manifest.json"),
        serde_json::to_vec(&json!({
            "gateway": "http://127.0.0.1:4195",
            "agent_id": "ag_alt_port",
            "file_identity": "fid_alt_port"
        }))
        .unwrap(),
    )
    .unwrap();

    let big_body = "G".repeat(20 * 1024);
    let rows = vec![
        mk_row(1, 0, "rec_alt_u_one", "user_input", json!({ "text": "alt port turn one", "clientMessageId": "cm_alt_one" })),
        mk_row(1, 1, "rec_alt_a_one", "text", json!({ "text": "alt port reply one" })),
        mk_row(1, 2, "rec_alt_e_one", "turn_end", json!({ "ok": true })),
        mk_row(2, 0, "rec_alt_u_two", "user_input", json!({ "text": "alt port turn two", "clientMessageId": "cm_alt_two" })),
        mk_row(2, 1, "rec_alt_a_two", "text", json!({ "text": big_body })),
        mk_row(2, 2, "rec_alt_e_two", "turn_end", json!({ "ok": true })),
    ];
    let fixture_path = fx.hooks_root.join("ag_alt_port__sess_alt_port.json");
    fs::write(
        fixture_path,
        serde_json::to_vec(&json!({
            "requiredGateway": "http://127.0.0.1:4195",
            "rows": rows
        }))
        .unwrap(),
    )
    .unwrap();

    let state = fx.state_with(store);
    let p_one = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_alt_port", "limitTurns": 1 }),
    )
    .await;
    assert_eq!(p_one["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p_one["turns"][0]["messages"][0]["blocks"][0]["text"], "alt port turn two");
    assert_eq!(p_one["hasMore"], true);

    // Fetch oversized block in full via session.history.block using the carried gateway origin.
    let block_id = p_one["turns"][0]["messages"][1]["blocks"][0]["blockId"]
        .as_str()
        .unwrap();
    let whole = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "sess_alt_port", "blockId": block_id }),
    )
    .await;
    assert_eq!(whole["block"]["truncated"], false);
    assert_eq!(whole["block"]["text"].as_str().unwrap().len(), 20 * 1024);

    // Page 2 uses carried gateway origin from nextBefore cursor cleanly.
    let cur = p_one["nextBefore"].as_str().expect("nextBefore cursor");
    let p_two = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_alt_port", "limitTurns": 1, "before": cur }),
    )
    .await;
    assert_eq!(p_two["hasMore"], false);
    assert_eq!(p_two["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p_two["turns"][0]["messages"][0]["blocks"][0]["text"], "alt port turn one");
}

#[tokio::test]
async fn pact_history_halves_chunk_limit_on_frame_too_large_for_dense_chats() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_dense", "ag_dense", "densechat").await;

    let mut rows = Vec::new();
    for turn in 1u64..=6 {
        rows.push(mk_row(
            turn,
            0,
            &format!("rec_du_{turn}"),
            "user_input",
            json!({ "text": format!("dense prompt {turn}"), "clientMessageId": format!("cm_d_{turn}") }),
        ));
        rows.push(mk_row(
            turn,
            1,
            &format!("rec_da_{turn}"),
            "text",
            json!({ "text": format!("dense answer {turn}") }),
        ));
        rows.push(mk_row(turn, 2, &format!("rec_de_{turn}"), "turn_end", json!({ "ok": true })));
    }
    let fixture_path = fx.hooks_root.join("ag_dense__sess_dense.json");
    fs::write(
        fixture_path,
        serde_json::to_vec(&json!({ "maxLimit": 12, "rows": rows })).unwrap(),
    )
    .unwrap();

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_dense", "limitTurns": 4 }),
    )
    .await;
    let prompts: Vec<&str> = page["turns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["messages"][0]["blocks"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(
        prompts,
        vec!["dense prompt 6", "dense prompt 5", "dense prompt 4", "dense prompt 3"]
    );
    assert_eq!(page["hasMore"], true);
}

#[tokio::test]
async fn pact_history_opens_offline_runtime_after_restart_without_sessions_row() {
    let fx = PactTestFixture::create();
    let store = migrated().await;

    // Simulate yesterday's chat after a daemon restart: durable `agents` + `agent_runtimes`
    // exist in `nexus.db`, while the ephemeral in-memory `sessions` table has ZERO row.
    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at, metadata_json, metadata_revision) \
             VALUES (?1, 'default', ?2, 'claude', 'agent', 1000, '{}', 1)",
            ("ag_offline", "offlinechat"),
        )
        .await
        .expect("insert agent");
    store
        .conn
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat, stopped_at) \
             VALUES (?1, ?2, 'claude', 'acp', 'offline', 0, 1000, 2000, 2500)",
            ("sess_offline_prev", "ag_offline"),
        )
        .await
        .expect("insert offline runtime");

    let big_output = "R".repeat(22 * 1024);
    fx.write_pact_rows(
        "ag_offline",
        "sess_offline_prev",
        &[
            mk_row(
                1,
                0,
                "rec_off_u",
                "user_input",
                json!({ "text": "check status", "author": "operator", "clientMessageId": "cm_off_a" }),
            ),
            mk_row(
                1,
                1,
                "rec_off_tool",
                "tool_call",
                json!({ "id": "call_off", "tool": "Read", "args": { "path": "Cargo.toml" }, "rawOutput": big_output, "isError": true }),
            ),
            mk_row(
                1,
                2,
                "rec_off_err",
                "turn_error",
                json!({ "message": "upstream rate limited", "code": "rate_limit" }),
            ),
            mk_row(1, 3, "rec_off_end", "turn_end", json!({ "ok": false })),
        ],
    );

    let state = fx.state_with(store);

    // Caller passes ONLY `sessionId` (no `agentId`), and `sessions` has no row for it.
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_offline_prev", "limitTurns": 10 }),
    )
    .await;
    assert_eq!(page["agentId"], "ag_offline");
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["status"], "aborted");
    assert_eq!(turns[0]["messages"][0]["author"], "operator");
    let blocks = turns[0]["messages"][1]["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0]["type"], "tool_call");
    assert_eq!(blocks[0]["isError"], true);
    assert_eq!(blocks[0]["input"]["path"], "Cargo.toml");
    assert_eq!(blocks[0]["truncated"], true);
    assert_eq!(blocks[1]["type"], "turn_error");
    assert_eq!(blocks[1]["text"], "upstream rate limited");

    // Non-admin caller matching `ag_offline` fetches the truncated block via `session.history.block`
    // passing ONLY `{ sessionId, blockId }` (no `agentId`, no row in `sessions`).
    let block_id = blocks[0]["blockId"].as_str().unwrap();
    let agent_caller = Caller {
        agent_id: Some(AgentId("ag_offline".into())),
        session: SessionId("sess_newer_incarnation".into()),
        name: "offlinechat".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let resp = route_request(
        &state,
        Some(agent_caller),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "session.history.block".to_string(),
            params: Some(json!({ "sessionId": "sess_offline_prev", "blockId": block_id })),
        },
    )
    .await;
    assert!(resp.error.is_none(), "offline runtime block fetch failed: {:?}", resp.error);
    let block = &resp.result.unwrap()["block"];
    assert_eq!(block["truncated"], false);
    assert_eq!(block["output"].as_str().unwrap().len(), 22 * 1024);
}

#[tokio::test]
async fn pact_history_works_on_real_split_daemon_store_for_recent_sql_and_older_pact_seam() {
    let fx = PactTestFixture::create();
    let db_path = fx.nexus_home.join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open real split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());

    // Durable identity rows live in `nexus.db` (identity_conn), NOT `transport.db`.
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at, metadata_json, metadata_revision) \
             VALUES (?1, 'default', ?2, 'claude', 'agent', 1000, '{}', 1)",
            ("ag_split", "splitchat"),
        )
        .await
        .expect("insert durable agent");
    store
        .identity_conn()
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at, last_heartbeat, stopped_at) \
             VALUES (?1, ?2, 'claude', 'acp', 'offline', 0, 1000, 2000, 2500)",
            ("sess_split_hist", "ag_split"),
        )
        .await
        .expect("insert durable offline runtime");

    // Recent <48h materialized turn lives in `transport.db` (`agent_session_turns`/`messages`).
    let repo = AgentSessionMessages::new(&store);
    let sid = SessionId("sess_split_hist".into());
    let turn = repo
        .begin_or_get_open_turn(&sid, 10, 5000)
        .await
        .expect("begin recent turn in transport.db");
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_split_u".into(),
        session_id: "sess_split_hist".into(),
        turn_id: turn.id.clone(),
        ordinal: 0,
        role: "user".into(),
        author: Some("operator".into()),
        content_json: json!({
            "blocks": [{ "type": "text", "text": "recent turn prompt", "stepNumber": 3, "clientMessageId": "cm_split_recent" }]
        })
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 10,
        last_stream_event_id: 10,
        created_at: 5000,
        updated_at: 5000,
        finalized_at: Some(5000),
    })
    .await
    .expect("upsert user msg");
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_split_a".into(),
        session_id: "sess_split_hist".into(),
        turn_id: turn.id.clone(),
        ordinal: 1,
        role: "assistant".into(),
        author: Some("splitchat".into()),
        content_json: json!({
            "blocks": [{ "type": "text", "text": "recent turn answer", "stepNumber": 4 }]
        })
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 11,
        last_stream_event_id: 11,
        created_at: 5050,
        updated_at: 5050,
        finalized_at: Some(5050),
    })
    .await
    .expect("upsert assistant msg");
    repo.finalize_turn(&sid, 11, 5100, "final")
        .await
        .expect("finalize recent turn");

    // PACT holds older turn (steps 1..2) plus duplicate of recent turn (steps 3..4).
    let oversized_older = "S".repeat(20 * 1024);
    fx.write_pact_rows(
        "ag_split",
        "sess_split_hist",
        &[
            mk_row(1, 0, "rec_sp_u1", "user_input", json!({ "text": "older pact prompt", "clientMessageId": "cm_split_old", "stepNumber": 1 })),
            mk_row(1, 1, "rec_sp_a1", "text", json!({ "text": oversized_older, "stepNumber": 2 })),
            mk_row(1, 2, "rec_sp_e1", "turn_end", json!({ "ok": true })),
            mk_row(2, 0, "rec_sp_u2", "user_input", json!({ "text": "recent turn prompt", "clientMessageId": "cm_split_recent", "stepNumber": 3 })),
            mk_row(2, 1, "rec_sp_a2", "text", json!({ "text": "recent turn answer", "stepNumber": 4 })),
            mk_row(2, 2, "rec_sp_e2", "turn_end", json!({ "ok": true })),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_split_hist", "limitTurns": 10 }),
    )
    .await;
    assert_eq!(page["agentId"], "ag_split");
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2, "expected 1 recent SQL turn + 1 older PACT turn without duplicate");
    assert_eq!(turns[0]["messages"][0]["blocks"][0]["text"], "recent turn prompt");
    assert_eq!(turns[1]["messages"][0]["blocks"][0]["text"], "older pact prompt");
    let older_blk = &turns[1]["messages"][1]["blocks"][0];
    assert_eq!(older_blk["truncated"], true);

    let whole = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "sess_split_hist", "blockId": older_blk["blockId"].as_str().unwrap() }),
    )
    .await;
    assert_eq!(whole["block"]["truncated"], false);
    assert_eq!(whole["block"]["text"].as_str().unwrap().len(), 20 * 1024);
}

#[tokio::test]
async fn full_last_sql_page_with_over_32x60_overlapping_pact_records_still_pages_older_pact_turns() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    let sid = SessionId("sess_deep_overlap".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, last_heartbeat, created_at) \
             VALUES ('sess_deep_overlap', 'ag_deep', 'deepchat', 'claude', 'agent', 'acp', 'default', 'online', 1000, 1000)",
            (),
        )
        .await
        .unwrap();

    // Seed 2 finalized SQL turns (full page when limitTurns = 2).
    let repo = AgentSessionMessages::new(&store);
    for (idx, (cid, ev_start, ts, step_u, step_a)) in [
        ("cm_sql_1", 10_i64, 2000_i64, 10_u64, 11_u64),
        ("cm_sql_2", 20_i64, 3000_i64, 12_u64, 13_u64),
    ]
    .into_iter()
    .enumerate()
    {
        let turn = repo
            .begin_or_get_open_turn(&sid, ev_start, ts)
            .await
            .unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_do_u_{idx}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("sql prompt {idx}"), "stepNumber": step_u, "clientMessageId": cid }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev_start,
            last_stream_event_id: ev_start,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_do_a_{idx}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 1,
            role: "assistant".into(),
            author: Some("deepchat".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("sql answer {idx}"), "stepNumber": step_a }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev_start + 1,
            last_stream_event_id: ev_start + 1,
            created_at: ts + 50,
            updated_at: ts + 50,
            finalized_at: Some(ts + 50),
        })
        .await
        .unwrap();
        repo.finalize_turn(&sid, ev_start + 1, ts + 100, "final")
            .await
            .unwrap();
    }

    // PACT holds 2 older turns (steps 1..4) followed by > 32 * 60 (= 1,980) raw records
    // that all belong to the 2 overlapping SQL turns (steps 10..13).
    let mut pact_rows = vec![
        mk_row(1, 0, "rec_old_u1", "user_input", json!({ "text": "older prompt 1", "clientMessageId": "cm_old_1", "stepNumber": 1 })),
        mk_row(1, 1, "rec_old_a1", "text", json!({ "text": "older answer 1", "stepNumber": 2 })),
        mk_row(1, 2, "rec_old_e1", "turn_end", json!({ "ok": true })),
        mk_row(2, 0, "rec_old_u2", "user_input", json!({ "text": "older prompt 2", "clientMessageId": "cm_old_2", "stepNumber": 3 })),
        mk_row(2, 1, "rec_old_a2", "text", json!({ "text": "older answer 2", "stepNumber": 4 })),
        mk_row(2, 2, "rec_old_e2", "turn_end", json!({ "ok": true })),
    ];

    // Add 33 * 60 = 1,980 raw overlapping records across the two SQL turns (990 records each).
    for (rev, (cid, step_u, step_a)) in [
        (3_u64, ("cm_sql_1", 10_u64, 11_u64)),
        (4_u64, ("cm_sql_2", 12_u64, 13_u64)),
    ] {
        pact_rows.push(mk_row(
            rev,
            0,
            &format!("rec_ov_{rev}_u"),
            "user_input",
            json!({ "text": format!("sql prompt {}", rev - 3), "clientMessageId": cid, "stepNumber": step_u }),
        ));
        for ord in 1..989_u64 {
            pact_rows.push(mk_row(
                rev,
                ord,
                &format!("rec_ov_{rev}_c_{ord}"),
                "text",
                json!({ "text": format!("chunk {ord}"), "stepNumber": step_a }),
            ));
        }
        pact_rows.push(mk_row(
            rev,
            989,
            &format!("rec_ov_{rev}_end"),
            "turn_end",
            json!({ "ok": true }),
        ));
    }

    fx.write_pact_rows("ag_deep", "sess_deep_overlap", &pact_rows);
    let state = fx.state_with(store);

    // Full last SQL page (limitTurns = 2 == total SQL turns) must still advertise older PACT turns.
    let page1 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_deep_overlap", "limitTurns": 2 }),
    )
    .await;
    assert_eq!(page1["turns"].as_array().unwrap().len(), 2);
    assert_eq!(page1["turns"][0]["messages"][1]["blocks"][0]["text"], "sql answer 1");
    assert_eq!(page1["turns"][1]["messages"][1]["blocks"][0]["text"], "sql answer 0");
    assert_eq!(
        page1["hasMore"], true,
        "full last SQL page must not treat >32*60 overlapping PACT records as EOF"
    );
    let mut cursor = page1["nextBefore"]
        .as_str()
        .expect("nextBefore cursor must be present")
        .to_string();

    // Follow cursor until EOF and collect all older PACT turn prompts.
    let mut older_prompts: Vec<String> = Vec::new();
    for _ in 0..8 {
        let p = call_rpc(
            &state,
            "session.history",
            json!({ "sessionId": "sess_deep_overlap", "limitTurns": 5, "before": cursor }),
        )
        .await;
        for turn in p["turns"].as_array().unwrap() {
            let txt = turn["messages"][0]["blocks"][0]["text"]
                .as_str()
                .unwrap_or("")
                .to_string();
            older_prompts.push(txt);
        }
        if p["hasMore"].as_bool() != Some(true) {
            break;
        }
        cursor = p["nextBefore"].as_str().unwrap().to_string();
    }
    assert_eq!(
        older_prompts,
        vec!["older prompt 2".to_string(), "older prompt 1".to_string()],
        "all older PACT turns beyond 32*60 overlapping records must be returned newest-first without duplicates"
    );
}

#[tokio::test]
async fn pact_probe_reader_error_does_not_report_eof_and_propagates_when_paging_into_pact() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    let sid = SessionId("sess_err_probe".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, last_heartbeat, created_at) \
             VALUES ('sess_err_probe', 'ag_err', 'errchat', 'claude', 'agent', 'acp', 'default', 'online', 1000, 1000)",
            (),
        )
        .await
        .unwrap();

    let repo = AgentSessionMessages::new(&store);
    let turn = repo.begin_or_get_open_turn(&sid, 10, 5000).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_ep_u".into(),
        session_id: sid.0.clone(),
        turn_id: turn.id.clone(),
        ordinal: 0,
        role: "user".into(),
        author: Some("operator".into()),
        content_json: json!({
            "blocks": [{ "type": "text", "text": "sql recent prompt", "stepNumber": 3, "clientMessageId": "cm_ep_sql" }]
        })
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 10,
        last_stream_event_id: 10,
        created_at: 5000,
        updated_at: 5000,
        finalized_at: Some(5000),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 10, 5050, "final").await.unwrap();

    // Configure fake hook-service to fail reads transiently.
    let fixture_path = fx.hooks_root.join("ag_err__sess_err_probe.json");
    let older_rows = vec![
        mk_row(1, 0, "rec_ep_old_u", "user_input", json!({ "text": "older recovered prompt", "clientMessageId": "cm_ep_old", "stepNumber": 1 })),
        mk_row(1, 1, "rec_ep_old_a", "text", json!({ "text": "older recovered answer", "stepNumber": 2 })),
        mk_row(1, 2, "rec_ep_old_e", "turn_end", json!({ "ok": true })),
    ];
    fs::write(
        &fixture_path,
        serde_json::to_vec(&json!({ "failRead": true, "failMessage": "transient pact io error", "rows": older_rows }))
            .unwrap(),
    )
    .unwrap();

    let state = fx.state_with(store);

    // PACT-first reading order: while PACT reader fails, session.history must return an explicit
    // RPC error instead of reporting false EOF or serving stale legacy SQL out of order.
    let err_resp = route_request(
        &state,
        Some(operator_caller()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "session.history".to_string(),
            params: Some(json!({
                "sessionId": "sess_err_probe",
                "limitTurns": 5,
            })),
        },
    )
    .await;
    assert!(
        err_resp.error.is_some(),
        "PACT reader failure must return an RPC error rather than false EOF or scrambled order"
    );

    // Once transient error clears, retrying loads both the SQL turn and the older PACT turn.
    fx.write_pact_rows("ag_err", "sess_err_probe", &older_rows);
    let recovered = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_err_probe", "limitTurns": 5 }),
    )
    .await;
    let recovered_turns = recovered["turns"].as_array().unwrap();
    assert_eq!(recovered_turns.len(), 2);
    assert!(
        recovered_turns
            .iter()
            .any(|t| t["messages"][0]["blocks"][0]["text"] == "older recovered prompt"),
        "recovered response must include the older PACT turn"
    );
    assert_eq!(recovered["hasMore"], false);
}

#[tokio::test]
async fn unstamped_sql_and_pact_pagination_with_limit_one_preserves_order_and_deduplicates_earlier_sql_pages() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    let sid = SessionId("sess_unstamped_seq".into());

    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, transport, project, presence, last_heartbeat, created_at) \
             VALUES ('sess_unstamped_seq', 'ag_unstamped', 'legacychat', 'claude', 'agent', 'acp', 'default', 'online', 1000, 1000)",
            (),
        )
        .await
        .unwrap();

    // Unstamped SQL turns A (older) and B (newer): no stepNumber on any block.
    let repo = AgentSessionMessages::new(&store);
    for (id_suffix, ev, ts, text, cid, step_id) in [
        ("a", 10_i64, 2000_i64, "turn A", "cm_turn_a", "st_turn_a"),
        ("b", 20_i64, 3000_i64, "turn B", "cm_turn_b", "st_turn_b"),
    ] {
        let turn = repo.begin_or_get_open_turn(&sid, ev, ts).await.unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_us_u_{id_suffix}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": text, "clientMessageId": cid }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev,
            last_stream_event_id: ev,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_us_a_{id_suffix}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 1,
            role: "assistant".into(),
            author: Some("legacychat".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("reply {text}"), "stepId": step_id }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev + 1,
            last_stream_event_id: ev + 1,
            created_at: ts + 50,
            updated_at: ts + 50,
            finalized_at: Some(ts + 50),
        })
        .await
        .unwrap();
        repo.finalize_turn(&sid, ev + 1, ts + 100, "final")
            .await
            .unwrap();
    }

    // PACT has C, A, B oldest-first (all unstamped, stepNumber = null).
    fx.write_pact_rows(
        "ag_unstamped",
        "sess_unstamped_seq",
        &[
            mk_row(1, 0, "rec_c_u", "user_input", json!({ "text": "turn C", "clientMessageId": "cm_turn_c" })),
            mk_row(1, 1, "rec_c_a", "text", json!({ "text": "reply turn C", "stepId": "st_turn_c" })),
            mk_row(1, 2, "rec_c_e", "turn_end", json!({ "ok": true })),
            mk_row(2, 0, "rec_a_u", "user_input", json!({ "text": "turn A", "clientMessageId": "cm_turn_a" })),
            mk_row(2, 1, "rec_a_a", "text", json!({ "text": "reply turn A", "stepId": "st_turn_a" })),
            mk_row(2, 2, "rec_a_e", "turn_end", json!({ "ok": true })),
            mk_row(3, 0, "rec_b_u", "user_input", json!({ "text": "turn B", "clientMessageId": "cm_turn_b" })),
            mk_row(3, 1, "rec_b_a", "text", json!({ "text": "reply turn B", "stepId": "st_turn_b" })),
            mk_row(3, 2, "rec_b_e", "turn_end", json!({ "ok": true })),
        ],
    );

    let state = fx.state_with(store);

    // Page backwards with limitTurns = 1: must yield strictly B, then A, then C, then EOF.
    let mut emitted: Vec<String> = Vec::new();
    let mut before: Option<String> = None;
    for _ in 0..6 {
        let mut params = json!({ "sessionId": "sess_unstamped_seq", "limitTurns": 1 });
        if let Some(ref b) = before {
            params["before"] = json!(b);
        }
        let page = call_rpc(&state, "session.history", params).await;
        for t in page["turns"].as_array().unwrap() {
            emitted.push(
                t["messages"][0]["blocks"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        if page["hasMore"].as_bool() != Some(true) {
            before = None;
            break;
        }
        before = page["nextBefore"].as_str().map(str::to_string);
    }

    assert_eq!(
        emitted,
        vec![
            "turn B".to_string(),
            "turn A".to_string(),
            "turn C".to_string()
        ],
        "limit=1 across unstamped SQL [A,B] + PACT [C,A,B] must return B, A, C without duplicating B"
    );
    assert!(before.is_none(), "pagination should terminate at EOF after C");
}

#[tokio::test]
async fn split_store_ws_sink_records_one_plain_turn_without_legacy_materialization() {
    use std::time::Duration;
    use nexus::daemon::core_events::{CoreEventFilter, CoreEventHub, SubscriberDelivery};
    use nexus::daemon::services::ws_sink::WsSink;
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    use nexus_store::DaemonStore;

    let fixture = PactTestFixture::create();
    let tmp = &fixture._temp;
    let daemon_store = DaemonStore::open_with_transport(
        &tmp.path().join("nexus.db").to_string_lossy(),
        &tmp.path().join("transport.db").to_string_lossy(),
    )
    .await
    .expect("open split DaemonStore");
    let store = Arc::new(daemon_store.compatibility_store());
    assert!(
        store.has_split_authority(),
        "test requires split-authority store"
    );

    let hub = Arc::new(CoreEventHub::new());
    let (live_sub, _snap) = hub.subscribe(CoreEventFilter {
        events: ["live.piece".into()].into(),
        ..Default::default()
    });
    let sink = WsSink::new(64, Some(Arc::clone(&store)));
    sink.attach_core_events(hub.clone());
    let sid = SessionId("sess_split_guard".into());

    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "hello split", "clientMessageId": "cm_split_1" }),
    })
    .await;
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer split" }),
    })
    .await;
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "ok": true }),
    })
    .await;

    let (turns, _) = AgentSessionMessages::new(&store)
        .turns_page_for_session(&sid, None, 20)
        .await
        .expect("query turns");
    assert!(
        turns.is_empty(),
        "split-authority WsSink must not write turns into agent_session_turns"
    );

    let mut receipts = Vec::new();
    while let Ok(delivery) = tokio::time::timeout(Duration::from_millis(50), live_sub.next()).await {
        if let SubscriberDelivery::Frame { frame, .. } = delivery {
            if frame.data["pieceKind"] == "turn_recorded" {
                assert_eq!(frame.session_id.as_deref(), Some(sid.0.as_str()));
                receipts.push(frame.data);
            }
        }
    }
    assert_eq!(receipts.len(), 1, "expected one plain turn receipt");
    let receipt = &receipts[0];
    assert_eq!(receipt["complete"], true);
    assert_eq!(receipt["recordedPieces"], 3);

    // No live session row or recorder is needed to read the plain copy.
    let state = fixture.state_with(store);
    let page = call_rpc(&state, "session.history", json!({"sessionId": sid.0})).await;
    assert_eq!(page["recordingSource"], "sqlite");
    assert_eq!(page["turns"].as_array().unwrap().len(), 1);
    let turn = &page["turns"][0];
    assert_eq!(turn["turnId"], receipt["turnId"].as_str().unwrap());
    assert_eq!(turn["complete"], true);
    assert_eq!(turn["messages"][0]["blocks"][0]["text"], "hello split");
    assert_eq!(turn["messages"][1]["blocks"][0]["text"], "answer split");
}

#[tokio::test]
async fn pact_first_reading_order_never_hides_newer_pact_step_behind_legacy_sql() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_pact_first", "ag_pact_first", "pactfirst").await;

    // Seed legacy SQL with step 10 (started_at = 1_700_000_002_000) and an older SQL-only
    // step 8 (started_at = 1_700_000_000_500).
    let sid = SessionId("sess_pact_first".into());
    let repo = AgentSessionMessages::new(&store);
    for (suffix, ev, ts, step_u, step_a, cid, sid_a, text) in [
        (
            "old8",
            10i64,
            1_700_000_000_500i64,
            7u64,
            8u64,
            "cm_step8",
            "st_step8",
            "legacy step 8",
        ),
        (
            "old10",
            20i64,
            1_700_000_002_000i64,
            9u64,
            10u64,
            "cm_step10",
            "st_step10",
            "shared step 10",
        ),
    ] {
        let turn = repo
            .begin_or_get_open_turn(&sid, ev, ts)
            .await
            .expect("ensure legacy turn");
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_pf_u_{suffix}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": text, "clientMessageId": cid, "stepNumber": step_u }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev,
            last_stream_event_id: ev,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .unwrap();
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_pf_a_{suffix}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 1,
            role: "assistant".into(),
            author: Some("pactfirst".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("reply {text}"), "stepId": sid_a, "stepNumber": step_a }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev + 1,
            last_stream_event_id: ev + 1,
            created_at: ts + 50,
            updated_at: ts + 50,
            finalized_at: Some(ts + 50),
        })
        .await
        .unwrap();
        repo.finalize_turn(&sid, ev + 1, ts + 100, "final")
            .await
            .unwrap();
    }

    // PACT has shared step 10 (rev 2 -> ts 1_700_000_002_000) AND new step 11/12
    // (rev 3 -> ts 1_700_000_003_000), which is strictly newer than legacy SQL step 10.
    fx.write_pact_rows(
        "ag_pact_first",
        "sess_pact_first",
        &[
            mk_row(
                2,
                0,
                "rec_10_u",
                "user_input",
                json!({ "text": "shared step 10", "clientMessageId": "cm_step10", "stepNumber": 9 }),
            ),
            mk_row(
                2,
                1,
                "rec_10_a",
                "text",
                json!({ "text": "reply shared step 10", "stepId": "st_step10", "stepNumber": 10 }),
            ),
            mk_row(2, 2, "rec_10_e", "turn_end", json!({ "ok": true })),
            mk_row(
                3,
                0,
                "rec_11_u",
                "user_input",
                json!({ "text": "new pact step 11", "clientMessageId": "cm_step11", "stepNumber": 11 }),
            ),
            mk_row(
                3,
                1,
                "rec_11_a",
                "text",
                json!({ "text": "reply new pact step 11", "stepId": "st_step11", "stepNumber": 12 }),
            ),
            mk_row(3, 2, "rec_11_e", "turn_end", json!({ "ok": true })),
        ],
    );

    let state = fx.state_with(store);

    // Paginate with limitTurns = 1: must return [new pact step 11, shared step 10, legacy step 8]
    // with zero drops and zero duplicates.
    let mut emitted: Vec<String> = Vec::new();
    let mut before: Option<String> = None;
    for _ in 0..6 {
        let mut params = json!({ "sessionId": "sess_pact_first", "limitTurns": 1 });
        if let Some(ref b) = before {
            params["before"] = json!(b);
        }
        let page = call_rpc(&state, "session.history", params).await;
        for t in page["turns"].as_array().unwrap() {
            emitted.push(
                t["messages"][0]["blocks"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        if page["hasMore"].as_bool() != Some(true) {
            before = None;
            break;
        }
        before = page["nextBefore"].as_str().map(str::to_string);
    }

    assert_eq!(
        emitted,
        vec![
            "new pact step 11".to_string(),
            "shared step 10".to_string(),
            "legacy step 8".to_string(),
        ],
        "PACT-first reading order must never hide newer PACT step 11 behind legacy SQL step 10"
    );
    assert!(before.is_none());
}

#[tokio::test]
async fn mid_session_recorder_origin_switch_merges_one_canonical_recording_per_turn() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_multi_orig", "ag_multi_orig", "multiorig").await;

    // Create two manifest directories for the same agent under two different recorder origins.
    let dir_a = fx.hooks_root.join("nexus_agent_ag_multi_orig_a");
    let dir_b = fx.hooks_root.join("nexus_agent_ag_multi_orig_b");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(
        dir_a.join("manifest.json"),
        serde_json::to_vec(&json!({
            "agentId": "ag_multi_orig",
            "gateway": "http://127.0.0.1:4100",
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        dir_b.join("manifest.json"),
        serde_json::to_vec(&json!({
            "agentId": "ag_multi_orig",
            "gateway": "nexus://local",
        }))
        .unwrap(),
    )
    .unwrap();

    // Origin A recorded turns 1 and 2; Origin B recorded turns 2 (overlap) and 3.
    let fixture = json!({
        "byGateway": {
            "http://127.0.0.1:4100": [
                mk_row(1, 0, "rec_a1_u", "user_input", json!({ "text": "turn 1 from A", "clientMessageId": "cm_mo_1", "stepNumber": 1 })),
                mk_row(1, 1, "rec_a1_a", "text", json!({ "text": "reply 1", "stepId": "st_mo_1", "stepNumber": 2 })),
                mk_row(1, 2, "rec_a1_e", "turn_end", json!({ "ok": true })),
                mk_row(2, 0, "rec_a2_u", "user_input", json!({ "text": "turn 2 overlap", "clientMessageId": "cm_mo_2", "stepNumber": 3 })),
                mk_row(2, 1, "rec_a2_a", "text", json!({ "text": "reply 2", "stepId": "st_mo_2", "stepNumber": 4 })),
                mk_row(2, 2, "rec_a2_e", "turn_end", json!({ "ok": true })),
            ],
            "nexus://local": [
                mk_row(2, 0, "rec_b2_u", "user_input", json!({ "text": "turn 2 overlap", "clientMessageId": "cm_mo_2", "stepNumber": 3 })),
                mk_row(2, 1, "rec_b2_a", "text", json!({ "text": "reply 2", "stepId": "st_mo_2", "stepNumber": 4 })),
                mk_row(2, 2, "rec_b2_e", "turn_end", json!({ "ok": true })),
                mk_row(3, 0, "rec_b3_u", "user_input", json!({ "text": "turn 3 from B", "clientMessageId": "cm_mo_3", "stepNumber": 5 })),
                mk_row(3, 1, "rec_b3_a", "text", json!({ "text": "reply 3", "stepId": "st_mo_3", "stepNumber": 6 })),
                mk_row(3, 2, "rec_b3_e", "turn_end", json!({ "ok": true })),
            ],
        }
    });
    let p = fx
        .hooks_root
        .join("ag_multi_orig__sess_multi_orig.json");
    fs::write(p, serde_json::to_vec(&fixture).unwrap()).unwrap();

    let state = fx.state_with(store);

    // Paginate with limitTurns = 2: must return [turn 3 from B, turn 2 overlap, turn 1 from A]
    // with exactly one canonical copy of turn 2.
    let mut emitted: Vec<String> = Vec::new();
    let mut before: Option<String> = None;
    for _ in 0..6 {
        let mut params = json!({ "sessionId": "sess_multi_orig", "limitTurns": 2 });
        if let Some(ref b) = before {
            params["before"] = json!(b);
        }
        let page = call_rpc(&state, "session.history", params).await;
        for t in page["turns"].as_array().unwrap() {
            emitted.push(
                t["messages"][0]["blocks"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        if page["hasMore"].as_bool() != Some(true) {
            before = None;
            break;
        }
        before = page["nextBefore"].as_str().map(str::to_string);
    }

    assert_eq!(
        emitted,
        vec![
            "turn 3 from B".to_string(),
            "turn 2 overlap".to_string(),
            "turn 1 from A".to_string(),
        ],
        "mid-session recorder origin switch must merge all turns with one canonical recording per turn"
    );
    assert!(before.is_none());
}

#[tokio::test]
async fn non_contiguous_duplicate_in_sql_never_drops_unemitted_intervening_turn() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_noncontig", "ag_noncontig", "noncontig").await;

    // PACT has P3 (ts = 1_700_000_003_000, cid = "cm_nc_3").
    // Legacy SQL has S_mid (idx 0, ts = 1_700_000_002_000, cid = "cm_nc_mid") and
    // S3 (idx 1, ts = 1_700_000_001_500, cid = "cm_nc_3" — slightly older timestamp than S_mid).
    // With limitTurns = 1, Page 1 emits P3 and sees S3 as a duplicate at idx 1, while S_mid at
    // idx 0 was NOT emitted; SQL cursor must NOT jump past S_mid.
    let sid = SessionId("sess_noncontig".into());
    let repo = AgentSessionMessages::new(&store);
    for (suffix, ev, ts, cid, text) in [
        ("s3", 10i64, 1_700_000_001_500i64, "cm_nc_3", "dup turn 3"),
        ("smid", 20i64, 1_700_000_002_000i64, "cm_nc_mid", "middle sql turn"),
    ] {
        let turn = repo
            .begin_or_get_open_turn(&sid, ev, ts)
            .await
            .expect("ensure sql turn");
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_nc_u_{suffix}"),
            session_id: sid.0.clone(),
            turn_id: turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": text, "clientMessageId": cid }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev,
            last_stream_event_id: ev,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .unwrap();
        repo.finalize_turn(&sid, ev, ts + 50, "final").await.unwrap();
    }

    fx.write_pact_rows(
        "ag_noncontig",
        "sess_noncontig",
        &[
            mk_row(
                3,
                0,
                "rec_nc3_u",
                "user_input",
                json!({ "text": "pact turn 3", "clientMessageId": "cm_nc_3" }),
            ),
            mk_row(3, 1, "rec_nc3_e", "turn_end", json!({ "ok": true })),
        ],
    );

    let state = fx.state_with(store);

    let mut emitted: Vec<String> = Vec::new();
    let mut before: Option<String> = None;
    for _ in 0..6 {
        let mut params = json!({ "sessionId": "sess_noncontig", "limitTurns": 1 });
        if let Some(ref b) = before {
            params["before"] = json!(b);
        }
        let page = call_rpc(&state, "session.history", params).await;
        for t in page["turns"].as_array().unwrap() {
            emitted.push(
                t["messages"][0]["blocks"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        if page["hasMore"].as_bool() != Some(true) {
            before = None;
            break;
        }
        before = page["nextBefore"].as_str().map(str::to_string);
    }

    assert_eq!(
        emitted,
        vec!["pact turn 3".to_string(), "middle sql turn".to_string()],
        "non-contiguous duplicate at idx 1 must never drop un-emitted S_mid at idx 0"
    );
    assert!(before.is_none());
}

#[tokio::test]
async fn giant_single_turn_over_32x60_records_returns_newest_slice_immediately_and_pages_back_to_start()
{
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_giant", "ag_giant", "giantchat").await;

    let mut rows = Vec::with_capacity(1927);
    rows.push(mk_row(
        1,
        0,
        "rec_giant_u",
        "user_input",
        json!({ "text": "giant prompt", "clientMessageId": "cm_giant_1", "stepNumber": 1 }),
    ));
    for i in 1u64..=1925 {
        rows.push(mk_row(
            1,
            i,
            &format!("rec_giant_t_{i}"),
            "text",
            json!({ "text": format!("c{i} "), "stepId": "st_giant_a", "stepNumber": 2 }),
        ));
    }
    rows.push(mk_row(1, 1926, "rec_giant_end", "turn_end", json!({ "ok": true })));
    fx.write_pact_rows("ag_giant", "sess_giant", &rows);

    let state = fx.state_with(store);
    let t0 = std::time::Instant::now();
    let page1 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_giant", "limitTurns": 5 }),
    )
    .await;
    assert!(
        fx.read_query_log().len() <= 5,
        "first page of giant turn must return within page chunk budget without scanning all chunks, saw {} queries",
        fx.read_query_log().len()
    );
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "first page of giant turn took too long: {:?}",
        t0.elapsed()
    );
    assert_eq!(page1["historySource"], "recorder");
    assert_eq!(page1["hasMore"], true);
    let turns1 = page1["turns"].as_array().unwrap();
    assert_eq!(turns1.len(), 1);
    let shared_turn_id = turns1[0]["turnId"].as_str().unwrap().to_string();
    assert_eq!(turns1[0]["continuesBefore"], true);
    assert_eq!(turns1[0]["status"], "finalized");
    assert!(turns1[0]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|m| m["role"] != "user"));

    // Walk backwards through `nextBefore` slices until reaching the original prompt (`c1 `).
    let mut cursor = page1["nextBefore"].clone();
    let mut seen_msg_ids = std::collections::HashSet::new();
    seen_msg_ids.insert(turns1[0]["messages"][0]["id"].as_str().unwrap().to_string());
    let mut reached_start = false;
    for _ in 0..40 {
        let p = call_rpc(
            &state,
            "session.history",
            json!({ "sessionId": "sess_giant", "limitTurns": 5, "before": cursor }),
        )
        .await;
        let ts = p["turns"].as_array().unwrap();
        assert_eq!(ts.len(), 1);
        assert_eq!(
            ts[0]["turnId"], shared_turn_id,
            "every slice of a giant turn must share the same turnId"
        );
        assert_eq!(ts[0]["continuesAfter"], true);
        for m in ts[0]["messages"].as_array().unwrap() {
            assert!(
                seen_msg_ids.insert(m["id"].as_str().unwrap().to_string()),
                "slice message IDs must stay distinct"
            );
        }
        if p["hasMore"] == false {
            assert!(ts[0].get("continuesBefore").is_none());
            assert_eq!(ts[0]["messages"][0]["role"], "user");
            assert_eq!(ts[0]["messages"][0]["blocks"][0]["text"], "giant prompt");
            let assistant_text = ts[0]["messages"][1]["blocks"][0]["text"]
                .as_str()
                .expect("assistant text");
            assert!(
                assistant_text.starts_with("c1 "),
                "oldest slice must contain the beginning of the answer"
            );
            reached_start = true;
            break;
        }
        assert_eq!(ts[0]["continuesBefore"], true);
        cursor = p["nextBefore"].clone();
    }
    assert!(reached_start, "paging backwards must reach the turn start");
}

#[tokio::test]
async fn legacy_sql_tail_stamped_1ms_later_never_displaces_full_pact_turn() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_skew", "ag_skew", "skewchat").await;

    // Legacy SQL has a partial tail stamped 1ms LATER than PACT (1_700_000_002_001 vs 1_700_000_002_000).
    let sid = SessionId("sess_skew".into());
    let repo = AgentSessionMessages::new(&store);
    let turn = repo
        .begin_or_get_open_turn(&sid, 10, 1_700_000_002_001)
        .await
        .unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_skew_u".into(),
        session_id: sid.0.clone(),
        turn_id: turn.id.clone(),
        ordinal: 0,
        role: "user".into(),
        author: Some("operator".into()),
        content_json: json!({
            "blocks": [{ "type": "text", "text": "prompt skew", "clientMessageId": "cm_skew_1" }]
        })
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 10,
        last_stream_event_id: 10,
        created_at: 1_700_000_002_001,
        updated_at: 1_700_000_002_001,
        finalized_at: Some(1_700_000_002_001),
    })
    .await
    .unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_skew_a".into(),
        session_id: sid.0.clone(),
        turn_id: turn.id.clone(),
        ordinal: 1,
        role: "assistant".into(),
        author: Some("skewchat".into()),
        content_json: json!({
            "blocks": [{ "type": "text", "text": "truncated sql tail" }]
        })
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 11,
        last_stream_event_id: 11,
        created_at: 1_700_000_002_002,
        updated_at: 1_700_000_002_002,
        finalized_at: Some(1_700_000_002_002),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 11, 1_700_000_002_005, "final")
        .await
        .unwrap();

    fx.write_pact_rows(
        "ag_skew",
        "sess_skew",
        &[
            mk_row(
                2,
                0,
                "rec_sk_u",
                "user_input",
                json!({ "text": "prompt skew", "clientMessageId": "cm_skew_1" }),
            ),
            mk_row(2, 1, "rec_sk_a", "text", json!({ "text": "full pact answer" })),
            mk_row(2, 2, "rec_sk_e", "turn_end", json!({ "ok": true })),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_skew", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0]["messages"][1]["blocks"][0]["text"],
        "full pact answer",
        "full PACT recording must always win over a 1ms-newer legacy SQL tail"
    );
}

#[tokio::test]
async fn unrelated_turns_at_rev_1_ord_0_across_origins_have_unique_turn_and_message_ids() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_orig_ids", "ag_orig_ids", "origids").await;

    let dir_a = fx.hooks_root.join("nexus_agent_ag_orig_ids_a");
    let dir_b = fx.hooks_root.join("nexus_agent_ag_orig_ids_b");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(
        dir_a.join("manifest.json"),
        serde_json::to_vec(&json!({ "agentId": "ag_orig_ids", "gateway": "http://127.0.0.1:4100" })).unwrap(),
    )
    .unwrap();
    fs::write(
        dir_b.join("manifest.json"),
        serde_json::to_vec(&json!({ "agentId": "ag_orig_ids", "gateway": "nexus://local" })).unwrap(),
    )
    .unwrap();

    // Both origins start at (revision 1, ordinal 0) for two unrelated turns.
    let fixture = json!({
        "byGateway": {
            "http://127.0.0.1:4100": [
                mk_row(1, 0, "rec_oa_u", "user_input", json!({ "text": "origin A first", "clientMessageId": "cm_oa_1" })),
                mk_row(1, 1, "rec_oa_a", "text", json!({ "text": "reply A" })),
                mk_row(1, 2, "rec_oa_e", "turn_end", json!({ "ok": true })),
            ],
            "nexus://local": [
                mk_row(1, 0, "rec_ob_u", "user_input", json!({ "text": "origin B first", "clientMessageId": "cm_ob_1" })),
                mk_row(1, 1, "rec_ob_a", "text", json!({ "text": "reply B" })),
                mk_row(1, 2, "rec_ob_e", "turn_end", json!({ "ok": true })),
            ],
        }
    });
    fs::write(
        fx.hooks_root.join("ag_orig_ids__sess_orig_ids.json"),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .unwrap();

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_orig_ids", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);
    assert_ne!(
        turns[0]["turnId"], turns[1]["turnId"],
        "turns at (rev 1, ord 0) from different origins must have unique turnIds"
    );
    assert_ne!(
        turns[0]["messages"][0]["id"], turns[1]["messages"][0]["id"],
        "user messages at (rev 1, ord 0) from different origins must have unique message ids"
    );
    assert_ne!(
        turns[0]["messages"][1]["id"], turns[1]["messages"][1]["id"],
        "assistant messages at (rev 1, ord 0) from different origins must have unique message ids"
    );
}

#[tokio::test]
async fn stamped_turn_completeness_piece_seq_gaps_and_tool_name_preservation() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_stamped_turn", "ag_stamped", "stampedchat").await;

    fx.write_pact_rows(
        "ag_stamped",
        "sess_stamped_turn",
        &[
            // Turn 1: complete 1..=4 with identical retry of piece 2 AND nameless "tool" result patch.
            mk_row(1, 0, "r1_1", "user_input", json!({ "turnId": "turn_uuid_1", "pieceSeq": 1, "text": "run ls" })),
            mk_row(1, 1, "r1_2", "tool_call", json!({ "turnId": "turn_uuid_1", "pieceSeq": 2, "id": "call_ls", "tool": "Bash", "status": "running" })),
            mk_row(1, 2, "r1_2_dup", "tool_call", json!({ "turnId": "turn_uuid_1", "pieceSeq": 2, "id": "call_ls", "tool": "Bash", "status": "running" })),
            mk_row(1, 3, "r1_3", "tool_call", json!({ "turnId": "turn_uuid_1", "pieceSeq": 3, "id": "call_ls", "tool": "tool", "status": "completed", "output": "a.txt" })),
            mk_row(1, 4, "r1_4", "turn_end", json!({ "turnId": "turn_uuid_1", "pieceSeq": 4, "pieceCount": 4, "ok": true })),
            // Turn 2: incomplete (piece 4 missing from 1..=5) — adjacent contiguous pieceSeq 2 and 3
            // must ALSO stay separate blocks (never combined into "AB" with pieceSeq=2) so Lens can
            // merge PACT and WAL by exact (turnId, pieceSeq) without overwriting or doubling text.
            mk_row(2, 0, "r2_1", "user_input", json!({ "turnId": "turn_uuid_2", "pieceSeq": 1, "text": "explain" })),
            mk_row(2, 1, "r2_2", "text", json!({ "turnId": "turn_uuid_2", "pieceSeq": 2, "text": "A" })),
            mk_row(2, 2, "r2_3", "text", json!({ "turnId": "turn_uuid_2", "pieceSeq": 3, "text": "B" })),
            mk_row(2, 3, "r2_5", "turn_end", json!({ "turnId": "turn_uuid_2", "pieceSeq": 5, "pieceCount": 5, "ok": true })),
            // Turn 3: conflicting repeat at pieceSeq 2 -> must be marked incomplete.
            mk_row(3, 0, "r3_1", "user_input", json!({ "turnId": "turn_uuid_3", "pieceSeq": 1, "text": "conflict" })),
            mk_row(3, 1, "r3_2a", "text", json!({ "turnId": "turn_uuid_3", "pieceSeq": 2, "text": "alpha" })),
            mk_row(3, 2, "r3_2b", "text", json!({ "turnId": "turn_uuid_3", "pieceSeq": 2, "text": "beta" })),
            mk_row(3, 3, "r3_3", "turn_end", json!({ "turnId": "turn_uuid_3", "pieceSeq": 3, "pieceCount": 3, "ok": true })),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_stamped_turn", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 3);

    // Newest first: Turn 3 (conflict -> incomplete), Turn 2 (missing piece 3 -> incomplete), Turn 1 (complete).
    assert_eq!(turns[0]["turnId"], "turn_uuid_3");
    assert_eq!(turns[0]["complete"], false);

    assert_eq!(turns[1]["turnId"], "turn_uuid_2");
    assert_eq!(turns[1]["complete"], false);
    assert_eq!(turns[1]["expectedPieces"], 5);
    assert_eq!(turns[1]["missingPieces"], json!([4]));
    let t2_blocks = turns[1]["messages"][1]["blocks"].as_array().unwrap();
    assert_eq!(
        t2_blocks.len(),
        2,
        "adjacent pieceSeq 2 and 3 in an incomplete turn must stay separate blocks for WAL merge"
    );
    assert_eq!(t2_blocks[0]["pieceSeq"], 2);
    assert_eq!(t2_blocks[0]["text"], "A");
    assert!(t2_blocks[0].get("pieceSeqs").is_none());
    assert_eq!(t2_blocks[1]["pieceSeq"], 3);
    assert_eq!(t2_blocks[1]["text"], "B");
    assert!(t2_blocks[1].get("pieceSeqs").is_none());

    assert_eq!(turns[2]["turnId"], "turn_uuid_1");
    assert_eq!(turns[2]["complete"], true);
    let t1_tool = &turns[2]["messages"][1]["blocks"][0];
    assert_eq!(
        t1_tool["tool"], "Bash",
        "nameless/generic tool result patch must preserve original Bash tool name"
    );
    assert_eq!(t1_tool["output"], "a.txt");
    assert_eq!(t1_tool["pieceSeq"], 2);
}

#[tokio::test]
async fn multi_origin_same_turn_id_prefers_complete_recording_over_incomplete() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_pref_comp", "ag_pref_comp", "prefcomp").await;

    let dir_a = fx.hooks_root.join("nexus_agent_ag_pref_comp_a");
    let dir_b = fx.hooks_root.join("nexus_agent_ag_pref_comp_b");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(
        dir_a.join("manifest.json"),
        serde_json::to_vec(&json!({ "agentId": "ag_pref_comp", "gateway": "http://127.0.0.1:4100" })).unwrap(),
    )
    .unwrap();
    fs::write(
        dir_b.join("manifest.json"),
        serde_json::to_vec(&json!({ "agentId": "ag_pref_comp", "gateway": "nexus://local" })).unwrap(),
    )
    .unwrap();

    // Origin A (default, listed first) has incomplete turn_shared (missing piece 2);
    // Origin B has complete 1..=3 for the same turnId. Complete recording must win.
    let fixture = json!({
        "byGateway": {
            "http://127.0.0.1:4100": [
                mk_row(2, 0, "ra_1", "user_input", json!({ "turnId": "turn_shared", "pieceSeq": 1, "text": "hello" })),
                mk_row(2, 1, "ra_3", "turn_end", json!({ "turnId": "turn_shared", "pieceSeq": 3, "pieceCount": 3, "ok": true })),
            ],
            "nexus://local": [
                mk_row(1, 0, "rb_1", "user_input", json!({ "turnId": "turn_shared", "pieceSeq": 1, "text": "hello" })),
                mk_row(1, 1, "rb_2", "text", json!({ "turnId": "turn_shared", "pieceSeq": 2, "text": "complete answer" })),
                mk_row(1, 2, "rb_3", "turn_end", json!({ "turnId": "turn_shared", "pieceSeq": 3, "pieceCount": 3, "ok": true })),
            ],
        }
    });
    fs::write(
        fx.hooks_root.join("ag_pref_comp__sess_pref_comp.json"),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .unwrap();

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_pref_comp", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["turnId"], "turn_shared");
    assert_eq!(turns[0]["complete"], true);
    assert_eq!(turns[0]["messages"][1]["blocks"][0]["text"], "complete answer");
}

#[test]
fn randomized_multi_source_paging_emits_exact_set_once_in_order_or_fails() {
    use std::collections::HashSet;
    use nexus::daemon::pact_history::{merge_k_way_page, MergeStreamEntry};

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn range(&mut self, lo: usize, hi_inclusive: usize) -> usize {
            lo + (self.next() as usize % (hi_inclusive - lo + 1))
        }
    }

    #[derive(Clone)]
    struct SimTurn {
        id: usize,
        turn_id: Option<String>,
        complete: bool,
        started_at: i64,
        last_step: Option<u64>,
        cids: Vec<String>,
        step_ids: Vec<(String, String)>,
        step_nums: Vec<(String, u64)>,
    }

    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);

    for case_idx in 0..2000usize {
        let num_sources = if case_idx % 2 == 0 { 2 } else { 3 };
        let page_size = (case_idx % 50) + 1;
        let total_turns = if case_idx % 7 == 0 {
            rng.range(135, 220)
        } else {
            rng.range(1, 60)
        };
        let fail_source: Option<usize> = if case_idx % 19 == 0 {
            Some(rng.range(0, num_sources - 1))
        } else {
            None
        };

        let mut sources: Vec<Vec<SimTurn>> = vec![Vec::new(); num_sources];
        let mut expected_ids: HashSet<usize> = HashSet::new();

        for t in 0..total_turns {
            let base_ts = 1_700_000_000_000i64 + (t as i64) * 1000;
            let stamped = (t % 2) == 0;
            let turn_id = if stamped {
                Some(format!("turn_{case_idx}_{t}"))
            } else {
                None
            };
            let cid = format!("cid_{case_idx}_{t}");
            let sid = (String::new(), format!("sid_{case_idx}_{t}"));
            let step = (t as u64) + 1;

            let mut assigned = false;
            for s in 0..num_sources {
                let include = (rng.next() % 10) < 6;
                if include || (!assigned && s == num_sources - 1) {
                    assigned = true;
                    let jitter = (rng.next() % 1800) as i64 - 900;
                    sources[s].push(SimTurn {
                        id: t,
                        turn_id: turn_id.clone(),
                        complete: (rng.next() % 4) != 0,
                        started_at: base_ts + jitter,
                        last_step: Some(step),
                        cids: vec![cid.clone()],
                        step_ids: vec![sid.clone()],
                        step_nums: vec![(String::new(), step)],
                    });
                }
            }
            expected_ids.insert(t);
        }

        for src in &mut sources {
            src.sort_by(|a, b| {
                b.started_at
                    .cmp(&a.started_at)
                    .then_with(|| b.id.cmp(&a.id))
            });
        }

        let mut offsets = vec![0usize; num_sources];
        let mut seen_turn_ids_order: Vec<String> = Vec::new();
        let mut seen_cids_order: Vec<String> = Vec::new();
        let mut seen_step_ids_order: Vec<(String, String)> = Vec::new();
        let mut seen_step_nums_order: Vec<(String, u64)> = Vec::new();

        let mut emitted_ids: Vec<usize> = Vec::new();
        let mut saw_error = false;

        for _page_guard in 0..(total_turns + 16) {
            let mut page_slices: Vec<&[SimTurn]> = Vec::with_capacity(num_sources);
            let mut failed = false;
            for s in 0..num_sources {
                if offsets[s] < sources[s].len() {
                    if fail_source == Some(s) {
                        failed = true;
                        break;
                    }
                    let end = (offsets[s] + page_size).min(sources[s].len());
                    page_slices.push(&sources[s][offsets[s]..end]);
                } else {
                    page_slices.push(&[]);
                }
            }
            if failed {
                saw_error = true;
                break;
            }

            let stream_lens: Vec<usize> = page_slices.iter().map(|sl| sl.len()).collect();
            let mut candidates = Vec::new();
            for (s, sl) in page_slices.iter().enumerate() {
                for (idx, item) in sl.iter().enumerate() {
                    candidates.push(MergeStreamEntry {
                        stream_idx: s,
                        item_idx: idx,
                        turn_id: item.turn_id.as_deref(),
                        complete: item.complete,
                        continues_before: false,
                        started_at: item.started_at,
                        last_step: item.last_step,
                        cids: &item.cids,
                        step_ids: &item.step_ids,
                        step_nums: &item.step_nums,
                    });
                }
            }

            let mut seen_turn_ids: HashSet<String> = seen_turn_ids_order.iter().cloned().collect();
            let mut seen_cids: HashSet<String> = seen_cids_order.iter().cloned().collect();
            let mut seen_step_ids: HashSet<(String, String)> =
                seen_step_ids_order.iter().cloned().collect();
            let mut seen_step_nums: HashSet<(String, u64)> =
                seen_step_nums_order.iter().cloned().collect();

            let (emitted, prefixes) = merge_k_way_page(
                num_sources,
                &stream_lens,
                candidates,
                page_size,
                &mut seen_turn_ids,
                &mut seen_turn_ids_order,
                &mut seen_cids,
                &mut seen_cids_order,
                &mut seen_step_ids,
                &mut seen_step_ids_order,
                &mut seen_step_nums,
                &mut seen_step_nums_order,
                512,
            );

            for (s, idx) in emitted {
                emitted_ids.push(page_slices[s][idx].id);
            }
            let mut any_progress = false;
            for s in 0..num_sources {
                if prefixes[s] > 0 {
                    offsets[s] += prefixes[s];
                    any_progress = true;
                }
            }
            if (0..num_sources).all(|s| offsets[s] >= sources[s].len()) {
                break;
            }
            assert!(
                any_progress,
                "case {case_idx}: pagination must always make progress when sources remain"
            );
        }

        if let Some(fs) = fail_source {
            if !sources[fs].is_empty() {
                assert!(
                    saw_error,
                    "case {case_idx}: failing active source {fs} must propagate an error"
                );
                continue;
            }
        }

        let emitted_set: HashSet<usize> = emitted_ids.iter().copied().collect();
        assert_eq!(
            emitted_ids.len(),
            emitted_set.len(),
            "case {case_idx} (sources={num_sources}, page={page_size}, turns={total_turns}): duplicate emitted"
        );
        assert_eq!(
            emitted_set,
            expected_ids,
            "case {case_idx} (sources={num_sources}, page={page_size}, turns={total_turns}): dropped or extra turn"
        );
    }
}

#[tokio::test]
async fn interleaved_helper_turn_never_splits_or_drops_foreground_beginning_even_across_pages() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_interleaved", "ag_interleaved", "interleaved").await;

    // Foreground turn A is interrupted in the middle by helper turn H spanning >65 rows
    // (crossing the 60-row PACT fetch chunk boundary), then A resumes and finishes.
    let mut rows = vec![
        mk_row(
            1,
            0,
            "a_1",
            "user_input",
            json!({ "turnId": "turn_fg_A", "pieceSeq": 1, "text": "build it" }),
        ),
        mk_row(
            1,
            1,
            "a_2",
            "text",
            json!({ "turnId": "turn_fg_A", "pieceSeq": 2, "text": "left " }),
        ),
    ];
    let helper_count: u64 = 66;
    for seq in 1..helper_count {
        rows.push(mk_row(
            2,
            seq,
            &format!("h_{seq}"),
            "text",
            json!({ "turnId": "turn_helper_H", "pieceSeq": seq, "helperId": "h_sub", "text": "h" }),
        ));
    }
    rows.push(mk_row(
        2,
        helper_count,
        "h_end",
        "turn_end",
        json!({ "turnId": "turn_helper_H", "pieceSeq": helper_count, "pieceCount": helper_count, "helperId": "h_sub", "ok": true }),
    ));
    rows.push(mk_row(
        3,
        0,
        "a_3",
        "text",
        json!({ "turnId": "turn_fg_A", "pieceSeq": 3, "text": "right" }),
    ));
    rows.push(mk_row(
        3,
        1,
        "a_4",
        "turn_end",
        json!({ "turnId": "turn_fg_A", "pieceSeq": 4, "pieceCount": 4, "ok": true }),
    ));

    fx.write_pact_rows("ag_interleaved", "sess_interleaved", &rows);
    let state = fx.state_with(store);

    // 1. Single-page read (limitTurns = 5): both A (complete "left right") and H appear once.
    let full_page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_interleaved", "limitTurns": 5 }),
    )
    .await;
    let turns = full_page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["turnId"], "turn_fg_A");
    assert_eq!(turns[0]["complete"], true);
    let assert_exact_interleaved_blocks = |turn: &Value| {
        let blocks = turn["messages"][1]["blocks"].as_array().unwrap();
        assert_eq!(
            blocks.len(),
            2,
            "foreground turn A must have exactly 2 text blocks across the 66 intervening helper rows"
        );
        assert_eq!(blocks[0]["pieceSeq"], 2);
        assert_eq!(blocks[0]["text"], "left ");
        assert_eq!(blocks[1]["pieceSeq"], 3);
        assert_eq!(blocks[1]["text"], "right");
    };
    assert_exact_interleaved_blocks(&turns[0]);
    assert_eq!(turns[1]["turnId"], "turn_helper_H");
    assert_eq!(turns[1]["complete"], true);

    // 2. Paginated read (limitTurns = 1): page 1 emits complete A, page 2 emits complete H, zero drops/dups.
    let p1 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_interleaved", "limitTurns": 1 }),
    )
    .await;
    assert_eq!(p1["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p1["turns"][0]["turnId"], "turn_fg_A");
    assert_exact_interleaved_blocks(&p1["turns"][0]);
    assert_eq!(p1["hasMore"], true);

    let p2 = call_rpc(
        &state,
        "session.history",
        json!({
            "sessionId": "sess_interleaved",
            "limitTurns": 1,
            "before": p1["nextBefore"].as_str().unwrap(),
        }),
    )
    .await;
    assert_eq!(p2["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p2["turns"][0]["turnId"], "turn_helper_H");
    assert_eq!(p2["hasMore"], false);
}

#[tokio::test]
async fn identical_piece_seq_retry_never_doubles_text_and_incomplete_flag_marks_turn_incomplete() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_retry_dedup", "ag_retry_dedup", "retrydedup").await;

    fx.write_pact_rows(
        "ag_retry_dedup",
        "sess_retry_dedup",
        &[
            // Turn 1: identical pieceSeq=1 text "x" recorded twice + pieceSeq=2 turn_end.
            mk_row(1, 0, "r1_1a", "text", json!({ "turnId": "turn_retry_1", "pieceSeq": 1, "text": "x" })),
            mk_row(1, 1, "r1_1b", "text", json!({ "turnId": "turn_retry_1", "pieceSeq": 1, "text": "x" })),
            mk_row(1, 2, "r1_2", "turn_end", json!({ "turnId": "turn_retry_1", "pieceSeq": 2, "pieceCount": 2, "ok": true })),
            // Turn 2: explicit incomplete flag on turn_end must yield complete: false.
            mk_row(2, 0, "r2_1", "text", json!({ "turnId": "turn_flagged_inc", "pieceSeq": 1, "text": "tail" })),
            mk_row(2, 1, "r2_2", "turn_end", json!({ "turnId": "turn_flagged_inc", "pieceSeq": 2, "pieceCount": 2, "ok": true, "incomplete": true })),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_retry_dedup", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);

    assert_eq!(turns[0]["turnId"], "turn_flagged_inc");
    assert_eq!(turns[0]["complete"], false);

    assert_eq!(turns[1]["turnId"], "turn_retry_1");
    assert_eq!(turns[1]["complete"], true);
    assert_eq!(
        turns[1]["messages"][0]["blocks"][0]["text"], "x",
        "identical pieceSeq retry must render once as 'x', never doubled as 'xx'"
    );

    // Merged multi-piece long text expansion via session.history.block must preserve `pieceSeqs: [1, 2]`.
    let chunk_a = "A".repeat(10_240);
    let chunk_b = "B".repeat(10_240);
    fx.write_pact_rows(
        "ag_retry_dedup",
        "sess_retry_dedup",
        &[
            mk_row(3, 0, "r3_1", "text", json!({ "turnId": "turn_long_merged", "pieceSeq": 1, "text": chunk_a })),
            mk_row(3, 1, "r3_2", "text", json!({ "turnId": "turn_long_merged", "pieceSeq": 2, "text": chunk_b })),
            mk_row(3, 2, "r3_3", "turn_end", json!({ "turnId": "turn_long_merged", "pieceSeq": 3, "pieceCount": 3, "ok": true })),
        ],
    );
    let long_page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_retry_dedup", "limitTurns": 1 }),
    )
    .await;
    let preview = &long_page["turns"][0]["messages"][0]["blocks"][0];
    assert_eq!(preview["truncated"], true);
    assert_eq!(preview["pieceSeqs"], json!([1, 2]));
    let block_id = preview["blockId"].as_str().unwrap();
    let expanded = call_rpc(
        &state,
        "session.history.block",
        json!({ "sessionId": "sess_retry_dedup", "blockId": block_id }),
    )
    .await;
    assert_eq!(expanded["block"]["truncated"], false);
    assert_eq!(expanded["block"]["pieceSeq"], 1);
    assert_eq!(expanded["block"]["pieceSeqs"], json!([1, 2]));
    assert_eq!(expanded["block"]["text"].as_str().unwrap().len(), 20_480);
}

#[tokio::test]
async fn stopped_turn_end_reason_stop_reason_and_outcome_preserve_aborted_status() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_stopped_kinds", "ag_stopped_kinds", "stoppedkinds").await;

    fx.write_pact_rows(
        "ag_stopped_kinds",
        "sess_stopped_kinds",
        &[
            mk_row(1, 0, "s1_1", "user_input", json!({ "turnId": "turn_sr_cancel", "pieceSeq": 1, "text": "run 1" })),
            mk_row(1, 1, "s1_2", "turn_end", json!({ "turnId": "turn_sr_cancel", "pieceSeq": 2, "pieceCount": 2, "stopReason": "cancelled" })),
            mk_row(2, 0, "s2_1", "user_input", json!({ "turnId": "turn_reason_cancel", "pieceSeq": 1, "text": "run 2" })),
            mk_row(2, 1, "s2_2", "turn_end", json!({ "turnId": "turn_reason_cancel", "pieceSeq": 2, "pieceCount": 2, "reason": "cancelled" })),
            mk_row(3, 0, "s3_1", "user_input", json!({ "turnId": "turn_outcome_int", "pieceSeq": 1, "text": "run 3" })),
            mk_row(3, 1, "s3_2", "turn_end", json!({ "turnId": "turn_outcome_int", "pieceSeq": 2, "pieceCount": 2, "outcome": "interrupted" })),
            mk_row(4, 0, "s4_1", "user_input", json!({ "turnId": "turn_status_stopped", "pieceSeq": 1, "text": "run 4" })),
            mk_row(4, 1, "s4_2", "turn_end", json!({ "turnId": "turn_status_stopped", "pieceSeq": 2, "pieceCount": 2, "status": "stopped" })),
            mk_row(5, 0, "s5_1", "user_input", json!({ "turnId": "turn_normal_end", "pieceSeq": 1, "text": "run 5" })),
            mk_row(5, 1, "s5_2", "text", json!({ "turnId": "turn_normal_end", "pieceSeq": 2, "text": "done" })),
            mk_row(5, 2, "s5_3", "turn_end", json!({ "turnId": "turn_normal_end", "pieceSeq": 3, "pieceCount": 3, "stopReason": "end_turn" })),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_stopped_kinds", "limitTurns": 10 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 5);

    let status_by_id: std::collections::HashMap<&str, &str> = turns
        .iter()
        .map(|t| (t["turnId"].as_str().unwrap(), t["status"].as_str().unwrap()))
        .collect();
    assert_eq!(status_by_id.get("turn_sr_cancel"), Some(&"aborted"));
    assert_eq!(status_by_id.get("turn_reason_cancel"), Some(&"aborted"));
    assert_eq!(status_by_id.get("turn_outcome_int"), Some(&"aborted"));
    assert_eq!(status_by_id.get("turn_status_stopped"), Some(&"aborted"));
    assert_eq!(status_by_id.get("turn_normal_end"), Some(&"finalized"));
}

#[tokio::test]
async fn numbered_delivery_status_and_started_completed_tool_preserve_all_pieces() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_ds_tools", "ag_ds_tools", "dstools").await;

    fx.write_pact_rows(
        "ag_ds_tools",
        "sess_ds_tools",
        &[
            // Turn 1: started + completed tool_call share callId (merge into one block covering [2, 3]),
            // plus a numbered delivery_status turn_error with `reason`.
            mk_row(
                1,
                0,
                "r1_1",
                "user_input",
                json!({ "turnId": "turn_tool_and_err", "pieceSeq": 1, "text": "run shell" }),
            ),
            mk_row(
                1,
                1,
                "r1_2",
                "tool_call",
                json!({
                    "turnId": "turn_tool_and_err",
                    "pieceSeq": 2,
                    "id": "cmd-merge-1",
                    "tool": "shell",
                    "title": "echo hi",
                    "status": "in_progress",
                    "input": { "command": "echo hi", "cwd": "/work" }
                }),
            ),
            mk_row(
                1,
                2,
                "r1_3",
                "tool_call",
                json!({
                    "turnId": "turn_tool_and_err",
                    "pieceSeq": 3,
                    "id": "cmd-merge-1",
                    "tool": "shell",
                    "title": "echo hi",
                    "status": "completed",
                    "input": { "command": "echo hi", "cwd": "/work" },
                    "output": "hi\n"
                }),
            ),
            mk_row(
                1,
                3,
                "r1_4",
                "delivery_status",
                json!({
                    "turnId": "turn_tool_and_err",
                    "pieceSeq": 4,
                    "kind": "turn_error",
                    "reason": "upstream stream ended early"
                }),
            ),
            mk_row(
                1,
                4,
                "r1_5",
                "turn_end",
                json!({
                    "turnId": "turn_tool_and_err",
                    "pieceSeq": 5,
                    "pieceCount": 5,
                    "status": "interrupted"
                }),
            ),
            // Turn 2: legacy recorded numbered delivery_status(proxy_error) with `reason` must not
            // be silently dropped into a "Missing piece 2" hole on reopen.
            mk_row(
                2,
                0,
                "r2_1",
                "user_input",
                json!({ "turnId": "turn_legacy_proxy_err", "pieceSeq": 1, "text": "stop me" }),
            ),
            mk_row(
                2,
                1,
                "r2_2",
                "delivery_status",
                json!({
                    "turnId": "turn_legacy_proxy_err",
                    "pieceSeq": 2,
                    "kind": "proxy_error",
                    "errorKind": "network",
                    "reason": "openai connection error (mid-stream)"
                }),
            ),
            mk_row(
                2,
                2,
                "r2_3",
                "turn_end",
                json!({
                    "turnId": "turn_legacy_proxy_err",
                    "pieceSeq": 3,
                    "pieceCount": 3,
                    "status": "interrupted"
                }),
            ),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_ds_tools", "limitTurns": 10 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);

    let turn1 = turns
        .iter()
        .find(|t| t["turnId"] == "turn_tool_and_err")
        .expect("turn 1 present");
    assert_eq!(turn1["complete"], true);
    assert_eq!(turn1["expectedPieces"], 5);
    let t1_assistant_blocks = turn1["messages"][1]["blocks"].as_array().unwrap();
    let t1_tools: Vec<&Value> = t1_assistant_blocks
        .iter()
        .filter(|b| b["type"] == "tool_call")
        .collect();
    assert_eq!(
        t1_tools.len(),
        1,
        "started + completed tool_call sharing callId must merge into one block: {t1_assistant_blocks:?}"
    );
    assert_eq!(t1_tools[0]["status"], "completed");
    assert_eq!(t1_tools[0]["pieceSeqs"], json!([2, 3]));
    let t1_err = t1_assistant_blocks
        .iter()
        .find(|b| b["type"] == "turn_error")
        .expect("numbered delivery_status(turn_error) must be emitted so piece 4 is never missing");
    assert_eq!(t1_err["pieceSeq"], 4);
    assert_eq!(t1_err["text"], "upstream stream ended early");

    let turn2 = turns
        .iter()
        .find(|t| t["turnId"] == "turn_legacy_proxy_err")
        .expect("turn 2 present");
    assert_eq!(turn2["complete"], true);
    assert_eq!(turn2["expectedPieces"], 3);
    let t2_assistant_blocks = turn2["messages"][1]["blocks"].as_array().unwrap();
    let t2_err = t2_assistant_blocks
        .iter()
        .find(|b| b["type"] == "turn_error")
        .expect("legacy numbered delivery_status(proxy_error) must be preserved so piece 2 is never missing");
    assert_eq!(t2_err["pieceSeq"], 2);
    assert_eq!(t2_err["text"], "openai connection error (mid-stream)");
}

#[tokio::test]
async fn scrolling_back_two_thousand_turns_across_multi_origin_and_sql_keeps_cursor_bounded_and_reaches_first_turn()
{
    let fx = PactTestFixture::create();
    let store = migrated().await;
    let agent_id = "ag_two_thousand_turns";
    let session_id = "sess_two_thousand_turns";
    insert_session(&store, session_id, agent_id, "longscroll").await;

    // Two recorder origins for the same agent (exercises nested `multi_origins` cursor) plus
    // recent SQLite rows (exercises outer `MergedHistoryCursor`).
    let dir_a = fx.hooks_root.join("nexus_agent_longscroll_origin_a");
    let dir_b = fx.hooks_root.join("nexus_agent_longscroll_origin_b");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(
        dir_a.join("manifest.json"),
        serde_json::to_vec(&json!({
            "agentId": agent_id,
            "gateway": "http://127.0.0.1:4100",
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        dir_b.join("manifest.json"),
        serde_json::to_vec(&json!({
            "agentId": agent_id,
            "gateway": "nexus://local",
        }))
        .unwrap(),
    )
    .unwrap();

    const TOTAL_TURNS: usize = 2_000;
    let mut rows_a = Vec::with_capacity(1_050 * 3);
    let mut rows_b = Vec::with_capacity(1_050 * 3);

    for idx in 1..=TOTAL_TURNS {
        let rev = idx as u64;
        let ts = 1_700_000_000_000i64 + (idx as i64) * 10_000;
        let turn_id = format!("turn_00000000-0000-4000-8000-{idx:012}");
        let cid = format!("cmsg_00000000-0000-4000-8000-{idx:012}");
        let step_id = format!("step_00000000-0000-4000-8000-{idx:012}");
        let step_num = (idx as u64) * 2;
        let u_row = mk_row(
            rev,
            0,
            &format!("rec_u_{idx}"),
            "user_input",
            json!({
                "text": format!("prompt #{idx}"),
                "turnId": turn_id,
                "pieceSeq": 1,
                "clientMessageId": cid,
                "stepNumber": step_num - 1,
                "createdAt": ts,
            }),
        );
        let a_row = mk_row(
            rev,
            1,
            &format!("rec_a_{idx}"),
            "text",
            json!({
                "text": format!("reply #{idx}"),
                "turnId": turn_id,
                "pieceSeq": 2,
                "stepId": step_id,
                "stepNumber": step_num,
                "createdAt": ts + 100,
            }),
        );
        let e_row = mk_row(
            rev,
            2,
            &format!("rec_e_{idx}"),
            "turn_end",
            json!({
                "turnId": turn_id,
                "pieceSeq": 3,
                "pieceCount": 3,
                "ok": true,
                "createdAt": ts + 200,
            }),
        );

        // Origin A holds turns 1..=1050; Origin B holds turns 951..=2000 (100-turn overlap).
        if idx <= 1_050 {
            rows_a.push(u_row.clone());
            rows_a.push(a_row.clone());
            rows_a.push(e_row.clone());
        }
        if idx >= 951 {
            rows_b.push(u_row);
            rows_b.push(a_row);
            rows_b.push(e_row);
        }
    }

    let fixture = json!({
        "byGateway": {
            "http://127.0.0.1:4100": rows_a,
            "nexus://local": rows_b,
        }
    });
    fs::write(
        fx.hooks_root.join(format!("{agent_id}__{session_id}.json")),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .unwrap();

    // Also seed the newest 5 turns in SQLite so `handle_session_history` uses `MergedHistoryCursor`.
    let repo = AgentSessionMessages::new(&store);
    let sid = SessionId(session_id.to_string());
    for idx in (TOTAL_TURNS - 4)..=TOTAL_TURNS {
        let ts = 1_700_000_000_000i64 + (idx as i64) * 10_000;
        let cid = format!("cmsg_00000000-0000-4000-8000-{idx:012}");
        let step_num = (idx as u64) * 2;
        let ev_u = (idx as i64) * 10;
        let ev_a = ev_u + 1;
        let turn = repo
            .begin_or_get_open_turn(&sid, ev_u, ts)
            .await
            .expect("begin sql turn");
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_u_{idx}"),
            session_id: session_id.to_string(),
            turn_id: turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("prompt #{idx}"), "stepNumber": step_num - 1, "clientMessageId": cid }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev_u,
            last_stream_event_id: ev_u,
            created_at: ts,
            updated_at: ts,
            finalized_at: Some(ts),
        })
        .await
        .expect("upsert sql user");
        repo.upsert_message(NewAgentSessionMessage {
            id: format!("msg_a_{idx}"),
            session_id: session_id.to_string(),
            turn_id: turn.id.clone(),
            ordinal: 1,
            role: "assistant".into(),
            author: Some("longscroll".into()),
            content_json: json!({
                "blocks": [{ "type": "text", "text": format!("reply #{idx}"), "stepNumber": step_num }]
            })
            .to_string(),
            status: "final".into(),
            first_stream_event_id: ev_a,
            last_stream_event_id: ev_a,
            created_at: ts + 100,
            updated_at: ts + 100,
            finalized_at: Some(ts + 100),
        })
        .await
        .expect("upsert sql assistant");
        repo.finalize_turn(&sid, ev_a, ts + 200, "final")
            .await
            .expect("finalize sql turn");
    }

    let state = fx.state_with(store);
    let mut before: Option<String> = None;
    let mut collected_prompts: Vec<String> = Vec::with_capacity(TOTAL_TURNS);
    let mut max_cursor_len: usize = 0;

    for page_num in 0..120 {
        let mut params = json!({ "sessionId": session_id, "limitTurns": 25 });
        if let Some(ref cur) = before {
            params["before"] = json!(cur);
        }
        let page = call_rpc(&state, "session.history", params).await;
        let turns = page["turns"].as_array().expect("turns array");
        for t in turns {
            let prompt = t["messages"][0]["blocks"][0]["text"]
                .as_str()
                .expect("prompt text")
                .to_string();
            collected_prompts.push(prompt);
        }
        let has_more = page["hasMore"].as_bool().unwrap_or(false);
        let next_before = page["nextBefore"].as_str().map(str::to_string);
        if let Some(ref cur) = next_before {
            max_cursor_len = max_cursor_len.max(cur.len());
            assert!(
                cur.len() <= 64 * 1024,
                "page {page_num}: nextBefore cursor exceeded 64 KiB cap ({} bytes)",
                cur.len()
            );
        }
        if !has_more {
            break;
        }
        before = next_before;
        assert!(before.is_some(), "hasMore=true must supply nextBefore");
    }

    let expected: Vec<String> = (1..=TOTAL_TURNS)
        .rev()
        .map(|i| format!("prompt #{i}"))
        .collect();
    assert_eq!(
        collected_prompts.len(),
        TOTAL_TURNS,
        "must scroll back through all 2,000 turns without early EOF or duplicates (max_cursor_len={max_cursor_len})"
    );
    assert_eq!(collected_prompts, expected, "turns must be strictly ordered #2000 down to #1");
}

use nexus::daemon::gateway_stream_socket::{
    serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    GatewayStreamPublisher,
};
use tokio::io::{AsyncReadExt, DuplexStream};

async fn recorder_frame(stream: &mut DuplexStream) -> Value {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let mut bytes = vec![0; stream.read_u32().await.unwrap() as usize];
            stream.read_exact(&mut bytes).await.unwrap();
            let frame: Value = serde_json::from_slice(&bytes).unwrap();
            if !matches!(frame["t"].as_str(), Some("projection" | "projection.batch")) {
                return frame;
            }
        }
    })
    .await
    .expect("recorder frame")
}

async fn attach_recorder(
    state: &mut AppState,
) -> (
    DuplexStream,
    tokio::task::JoinHandle<Result<(), nexus_common::NexusError>>,
) {
    let publisher = GatewayStreamPublisher::new(32);
    state.ws = state.ws.clone().with_gateway_stream(publisher.clone());
    let (mut stream, server) = tokio::io::duplex(65536);
    let task = tokio::spawn(serve_gateway_stream_connection(
        server,
        state.store.clone(),
        publisher,
        "secret".into(),
        "boot".into(),
    ));
    write_gateway_client_frame(
        &mut stream,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "secret".into(),
            subscriptions: vec![],
            hooks: Some(nexus_contracts::GatewayHookCapabilities {
                protocol_version: 1,
                generation: "recorder".into(),
                events: vec!["agent.output".into()],
                ..Default::default()
            }),
        },
    )
    .await
    .unwrap();
    assert_eq!(recorder_frame(&mut stream).await["t"], "ready");
    assert_eq!(recorder_frame(&mut stream).await["t"], "agent.hook.ready");
    (stream, task)
}

#[tokio::test]
async fn installed_recorder_owns_only_turns_started_while_attached() {
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    use nexus_store::repos::{
        AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };
    async fn bind_session(store: &Store, program: &str, sid: &str, aid: &str) {
        Sessions::new(store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some("hook-fixture".into()),
                agent: Some(program.into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("hook-fixture-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .unwrap();
    }
    for program in ["claude", "codex", "opencode", "agy"] {
        let fx = PactTestFixture::create();
        let db = fx.nexus_home.join("nexus.db");
        let open = || async {
            let split = nexus_store::DaemonStore::open(db.to_str().unwrap())
                .await
                .unwrap();
            fx.state_with(Arc::new(split.compatibility_store()))
        };
        let sid = "s_saved";
        let aid = "a_saved";
        let mut state = open().await;
        {
            let store = &state.store;

            Agents::new(store)
                .create(NewAgent {
                    agent_id: aid.into(),
                    project: "default".into(),
                    name: Some("hook-fixture".into()),
                    default_harness: Some(program.into()),
                    role: None,
                    tier: Some("agent".into()),
                    owner: None,
                })
                .await
                .unwrap();
            bind_session(store, program, sid, aid).await;
            AgentRuntimes::new(store)
                .create(NewAgentRuntime {
                    runtime_id: sid.into(),
                    agent_id: aid.into(),
                    harness: program.into(),
                    cwd: None,
                    transport: None,
                    presence: Some("busy".into()),
                    active: true,
                })
                .await
                .unwrap();
        }
        let emit = |kind, text: &str| WsEvent::AgentUpdate {
            session_id: SessionId(sid.into()),
            kind,
            data: match kind {
                AgentUpdateKind::UserInput => {
                    json!({"text":text, "clientMessageId":text, "program":program})
                }
                AgentUpdateKind::Text => {
                    json!({"text":format!("answer {text}"), "program":program})
                }
                _ => json!({"status":"completed","program":program}),
            },
        };
        let read =
            |before: Value| json!({"sessionId":sid,"agentId":aid,"before":before,"limitTurns":1});
        let mut rows = Vec::new();
        let mut ids = Vec::new();
        let mut recorder = Some(attach_recorder(&mut state).await);
        for (index, text) in ["start", "one", "two", "three", "four", "five"]
            .into_iter()
            .enumerate()
        {
            if index == 1 || index == 3 {
                let (stream, task) = recorder.take().unwrap();
                drop(stream);
                task.await.unwrap().unwrap();
            }
            if index == 4 {
                drop(state);
                state = open().await;
                let mut before = Value::Null;
                for i in (0..4).rev() {
                    let page = call_rpc(&state, "session.history", read(before)).await;
                    assert_eq!(
                        page["recordingSource"],
                        if i == 0 { "pact" } else { "sqlite" }
                    );
                    assert_eq!(page["turns"][0]["turnId"], ids[i]);
                    assert_eq!(page["turns"][0]["complete"], true);
                    before = page["nextBefore"].clone();
                    assert_eq!(before.is_string(), i > 0);
                }
                // Boot reconciliation clears live sessions. Rebind the returning
                // harness only after checking history with no live process.
                bind_session(&state.store, program, sid, aid).await;
                recorder = Some(attach_recorder(&mut state).await);
            }
            for (ord, kind) in [
                AgentUpdateKind::UserInput,
                AgentUpdateKind::Text,
                AgentUpdateKind::TurnEnd,
            ]
            .into_iter()
            .enumerate()
            {
                state.ws.emit(emit(kind, text)).await;
                if index == 2 && ord == 0 {
                    // A recorder arriving after the prompt must not take the answer.
                    let (stream, task) = attach_recorder(&mut state).await;
                    recorder = Some((stream, task));
                }
                if index == 2 {
                    continue;
                }
                if let Some((stream, _)) = &mut recorder {
                    let frame = recorder_frame(stream).await;
                    let doc = &frame["event"]["document"];
                    if ord == 0 {
                        assert_eq!(doc["data"]["text"], text);
                    }
                    rows.push(mk_row(
                        index as u64 + 1,
                        ord as u64,
                        &format!("{text}_{ord}"),
                        doc["kind"].as_str().unwrap(),
                        doc["data"].clone(),
                    ));
                }
            }
            let row = state
                .store
                .identity_conn()
                .query(
                    "SELECT turn_id,owner FROM chat_turn_owners ORDER BY position DESC LIMIT 1",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                row.get::<String>(1).unwrap(),
                if (1..=3).contains(&index) {
                    "sqlite"
                } else {
                    "pact"
                }
            );
            ids.push(row.get::<String>(0).unwrap());
            fx.write_pact_rows(aid, sid, &rows);
        }
        let mut before = Value::Null;
        for i in (0..6).rev() {
            let page = call_rpc(&state, "session.history", read(before)).await;
            assert_eq!(
                page["recordingSource"],
                if (1..=3).contains(&i) {
                    "sqlite"
                } else {
                    "pact"
                }
            );
            assert_eq!(page["turns"].as_array().unwrap().len(), 1);
            assert_eq!(page["turns"][0]["turnId"], ids[i], "{program} turn {i}");
            before = page["nextBefore"].clone();
            assert_eq!(before.is_string(), i > 0);
        }
    }
}

#[tokio::test]
async fn plain_interval_keeps_both_archive_boundaries_after_reopen() {
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    let fx = PactTestFixture::create();
    let settings = fx.nexus_home.join("nexus.toml");
    let db = fx.nexus_home.join("nexus.db");
    let open = || async {
        let split = nexus_store::DaemonStore::open(db.to_str().unwrap())
            .await
            .unwrap();
        fx.state_with(Arc::new(split.compatibility_store()))
    };
    let sid = "s_saved";
    let aid = "a_saved";
    let mut rows = Vec::new();
    let mut ids = Vec::new();
    let mut anchor = Value::Null;
    {
        let mut state = open().await;
        use nexus_store::repos::{
            AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
        };
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("saved-fixture".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&state.store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("busy".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some("saved-fixture".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("saved-fixture-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .unwrap();
        let _recorder = attach_recorder(&mut state).await;
        for (rev, text) in [
            (1, "older"),
            (2, "pact_old"),
            (3, "plain_old"),
            (4, "plain"),
            (5, "superseded"),
            (6, "newer"),
        ] {
            let pact = !matches!(rev, 3 | 4);
            let replaced: &[&str] = match rev {
                4 => &["pact_old"],
                6 => &["plain_old", "superseded"],
                _ => &[],
            };
            fs::write(&settings, format!("[recording]\nenabled={}\n", pact)).unwrap();
            for (kind, data) in [
                (
                    AgentUpdateKind::UserInput,
                    json!({"text":text,"clientMessageId":text,"supersedesClientMessageIds":replaced}),
                ),
                (AgentUpdateKind::TurnEnd, json!({"ok":true})),
            ] {
                state
                    .ws
                    .emit(WsEvent::AgentUpdate {
                        session_id: SessionId(sid.into()),
                        kind,
                        data,
                    })
                    .await;
            }
            let id = state
                .store
                .identity_conn()
                .query(
                    "SELECT turn_id FROM chat_turn_owners ORDER BY position DESC LIMIT 1",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap();
            if pact {
                rows.push(mk_row(
                    rev,
                    0,
                    text,
                    "user_input",
                    json!({"turnId":id,"pieceSeq":1,"text":text,"clientMessageId":text,
                        "supersedesClientMessageIds":replaced}),
                ));
                rows.push(mk_row(
                    rev,
                    1,
                    &format!("{text}_end"),
                    "turn_end",
                    json!({"turnId":id,"pieceSeq":2,"pieceCount":2,"ok":true}),
                ));
            }
            if matches!(rev, 1 | 4 | 6) {
                ids.push(id);
            }
            if rev == 4 {
                let page = call_rpc(
                    &state,
                    "session.history",
                    json!({"sessionId":sid,"agentId":aid}),
                )
                .await;
                assert_eq!(page["recordingSource"], "sqlite");
                anchor = page["nextBefore"].clone();
                assert!(anchor.is_string());
            }
        }
        fx.write_pact_rows(aid, sid, &rows);
    }
    let state = open().await;
    let params =
        |before: Value| json!({"sessionId":sid,"agentId":aid,"before":before,"limitTurns":1});
    let newest = call_rpc(&state, "session.history", params(Value::Null)).await;
    fs::rename(&fx.hooks_root, fx.nexus_home.join("paused")).unwrap();
    let middle = call_rpc(
        &state,
        "session.history",
        params(newest["nextBefore"].clone()),
    )
    .await;
    fs::rename(fx.nexus_home.join("paused"), &fx.hooks_root).unwrap();
    let oldest = call_rpc(
        &state,
        "session.history",
        params(middle["nextBefore"].clone()),
    )
    .await;
    for (i, page) in [&oldest, &middle, &newest].into_iter().enumerate() {
        assert_eq!(
            page["recordingSource"],
            if i == 1 { "sqlite" } else { "pact" }
        );
        assert_eq!(page["turns"].as_array().unwrap().len(), 1);
        assert_eq!(page["turns"][0]["turnId"], ids[i]);
    }
    assert_eq!(oldest["hasMore"], false);
    let anchored = call_rpc(&state, "session.history", params(anchor)).await;
    assert_eq!(anchored["turns"], oldest["turns"]);
    assert_ne!(oldest["recordingSegmentId"], newest["recordingSegmentId"]);
    fs::rename(&fx.hooks_root, fx.nexus_home.join("offline")).unwrap();
    let still_readable = call_rpc(
        &state,
        "session.history",
        params(newest["nextBefore"].clone()),
    )
    .await;
    assert_eq!(still_readable["turns"], middle["turns"]);
    let resp = route_request(
        &state,
        Some(operator_caller()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "session.history".into(),
            params: Some(params(middle["nextBefore"].clone())),
        },
    )
    .await;
    assert_eq!(
        resp.error.unwrap().data.unwrap()["reason"],
        "recording_segment_unavailable"
    );
}

#[tokio::test]
async fn plain_rewinds_filter_legacy_pact_prompts_only_in_their_own_lane() {
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    let fx = PactTestFixture::create();
    let sid = "s_saved";
    let aid = "a_saved";
    let db = fx.nexus_home.join("nexus.db");
    let open = || async {
        let store = nexus_store::DaemonStore::open(db.to_str().unwrap())
            .await
            .unwrap();
        fx.state_with(Arc::new(store.compatibility_store()))
    };
    // These records predate the ownership index and have no turnId.
    let mut rows = vec![];
    for (rev, text, helper, client, parent) in [
        (1, "keep foreground", None, "shared", "another"),
        (2, "keep sibling", Some("sibling"), "shared", "branch"),
        (3, "replace helper", Some("child"), "shared", "child-parent"),
        (4, "replace by parent", None, "old", "branch"),
        (5, "keep helper", Some("child"), "foreground-only", "other"),
        (6, "replace by client", None, "foreground-only", "last"),
    ] {
        rows.push(mk_row(
            rev,
            0,
            text,
            "user_input",
            json!({"text":text,"helperId":helper,"clientMessageId":client,"parentUuid":parent}),
        ));
        rows.push(mk_row(
            rev,
            1,
            &format!("end_{rev}"),
            "turn_end",
            json!({"helperId":helper,"ok":true}),
        ));
    }
    fx.write_pact_rows(aid, sid, &rows);
    fs::write(
        fx.nexus_home.join("nexus.toml"),
        "[recording]\nenabled=false\n",
    )
    .unwrap();
    {
        let state = open().await;
        use nexus_store::repos::{
            AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
        };
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some("saved-rewind-fixture".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&state.store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("busy".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some("saved-rewind-fixture".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("saved-rewind-fixture-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .unwrap();
        for (helper, client, parent, replaced) in [
            (None, "new", "branch", None),
            (None, "explicit", "replacement", Some("foreground-only")),
            (Some("child"), "new-child", "another", Some("shared")),
        ] {
            let mut prompt = json!({"text":client,"helperId":helper,"clientMessageId":client,"parentUuid":parent});
            if let Some(id) = replaced {
                prompt["supersedesClientMessageId"] = json!(id);
            }
            for (kind, data) in [
                (AgentUpdateKind::UserInput, prompt),
                (
                    AgentUpdateKind::TurnEnd,
                    json!({"helperId":helper,"ok":true}),
                ),
            ] {
                state
                    .ws
                    .emit(WsEvent::AgentUpdate {
                        session_id: SessionId(sid.into()),
                        kind,
                        data,
                    })
                    .await;
            }
        }
    }
    let mut before = Value::Null;
    let mut archive = vec![];
    for _ in 0..10 {
        let state = open().await;
        let page = call_rpc(
            &state,
            "session.history",
            json!({"sessionId":sid,"agentId":aid,"limitTurns":1,"before":before}),
        )
        .await;
        assert_eq!(page["turns"].as_array().unwrap().len(), 1, "{page}");
        if page["recordingSource"] == "pact" {
            archive.push(
                page["turns"][0]["messages"][0]["blocks"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        before = page["nextBefore"].clone();
        if before.is_null() {
            break;
        }
    }
    assert!(before.is_null());
    assert_eq!(archive, ["keep helper", "keep sibling", "keep foreground"]);
}

#[tokio::test]
async fn legacy_sql_helper_matches_only_its_own_pact_prompt_without_step_keys() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    let sid = SessionId("sess_shared".into());
    insert_session(&store, &sid.0, "ag_shared", "shared").await;
    let repo = AgentSessionMessages::new(&store);
    let ts = 1_700_000_002_001;
    let turn = repo.begin_or_get_open_turn(&sid, 10, ts).await.unwrap();
    repo.upsert_message(NewAgentSessionMessage {
        id: "msg_helper".into(),
        session_id: sid.0.clone(),
        turn_id: turn.id,
        ordinal: 0,
        role: "user".into(),
        author: Some("operator".into()),
        content_json: json!({"blocks": [{
            "type": "text", "text": "SQL tail", "clientMessageId": "shared", "helperId": "child"
        }]})
        .to_string(),
        status: "final".into(),
        first_stream_event_id: 10,
        last_stream_event_id: 10,
        created_at: ts,
        updated_at: ts,
        finalized_at: Some(ts),
    })
    .await
    .unwrap();
    repo.finalize_turn(&sid, 10, ts, "final").await.unwrap();

    let mut rows = vec![];
    for (rev, text, helper) in [
        (1, "foreground", None),
        (2, "child", Some("child")),
        (3, "sibling", Some("sibling")),
    ] {
        rows.push(mk_row(
            rev,
            0,
            text,
            "user_input",
            json!({
                "text": text, "clientMessageId": "shared", "helperId": helper
            }),
        ));
        rows.push(mk_row(
            rev,
            1,
            &format!("end_{rev}"),
            "turn_end",
            json!({"ok":true,"helperId":helper}),
        ));
    }
    fx.write_pact_rows("ag_shared", &sid.0, &rows);
    let state = fx.state_with(store);
    for limit in [1, 5] {
        let mut before = Value::Null;
        let mut prompts = vec![];
        for _ in 0..6 {
            let page = call_rpc(
                &state,
                "session.history",
                json!({
                    "sessionId":sid.0, "limitTurns":limit, "before":before
                }),
            )
            .await;
            for turn in page["turns"].as_array().unwrap() {
                let message = &turn["messages"][0];
                assert_eq!(message["clientMessageId"], "shared");
                prompts.push(message["blocks"][0]["text"].as_str().unwrap().to_owned());
            }
            before = page["nextBefore"].clone();
            if before.is_null() {
                break;
            }
        }
        assert!(before.is_null());
        assert_eq!(prompts, ["sibling", "child", "foreground"], "limit={limit}");
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_history_handles_recorder_on_off_toggle_while_open_and_killed_mid_read() {
    use nexus_contracts::{AgentUpdateKind, EventSink, WsEvent};
    use nexus_store::repos::{
        AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
    };

    let mut fx = PactTestFixture::create();
    let settings = fx.nexus_home.join("nexus.toml");
    let db = fx.nexus_home.join("nexus.db");
    let split = nexus_store::DaemonStore::open(db.to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(split.compatibility_store());
    let sid = SessionId("sess_toggle_live".into());
    let aid = "ag_toggle";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: "default".into(),
            name: Some("togglechat".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("togglechat".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("toggle-fixture-key".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, aid)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: aid.into(),
            harness: "claude".into(),
            cwd: None,
            transport: None,
            presence: Some("busy".into()),
            active: true,
        })
        .await
        .unwrap();

    let mut state = fx.state_with(store.clone());
    let _recorder = attach_recorder(&mut state).await;

    async fn emit_turn(
        state: &AppState,
        sid: &SessionId,
        prompt: &str,
        reply: &str,
    ) -> String {
        for (kind, data) in [
            (
                AgentUpdateKind::UserInput,
                json!({ "text": prompt, "clientMessageId": prompt }),
            ),
            (AgentUpdateKind::Text, json!({ "text": reply })),
            (AgentUpdateKind::TurnEnd, json!({ "ok": true })),
        ] {
            state
                .ws
                .emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(),
                    kind,
                    data,
                })
                .await;
        }
        state
            .store
            .identity_conn()
            .query(
                "SELECT turn_id FROM chat_turn_owners ORDER BY position DESC LIMIT 1",
                (),
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap()
    }

    // 1. Recorder ON: record turn 1 via recorder & verify `historySource == "recorder"`.
    fs::write(&settings, "[recording]\nenabled=true\n").unwrap();
    let turn_id_1 = emit_turn(&state, &sid, "recorded while on", "recorder reply one").await;
    let rec_rows_1 = vec![
        mk_row(
            1,
            0,
            "r_t1_1",
            "user_input",
            json!({ "turnId": turn_id_1, "pieceSeq": 1, "text": "recorded while on", "clientMessageId": "recorded while on" }),
        ),
        mk_row(
            1,
            1,
            "r_t1_2",
            "text",
            json!({ "turnId": turn_id_1, "pieceSeq": 2, "text": "recorder reply one" }),
        ),
        mk_row(
            1,
            2,
            "r_t1_3",
            "turn_end",
            json!({ "turnId": turn_id_1, "pieceSeq": 3, "pieceCount": 3, "ok": true }),
        ),
    ];
    fx.write_pact_rows("ag_toggle", &sid.0, &rec_rows_1);

    let p_on = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": sid.0, "limitTurns": 10 }),
    )
    .await;
    assert_eq!(p_on["historySource"], "recorder");
    assert!(p_on["historySourceReason"].is_null());
    assert_eq!(p_on["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p_on["turns"][0]["turnId"], turn_id_1);

    // 2. Switch recorder plugin OFF while chat is open (no restart!):
    //    `session.history` must NOT error or wait 15s; it answers immediately from plain history
    //    with `historySource == "plain"` and `historySourceReason == "recorder_disabled"`.
    fx.set_plugin_enabled(false);
    fx.stop_read_server();
    fs::write(&settings, "[recording]\nenabled=false\n").unwrap();
    let t_off = std::time::Instant::now();
    let p_off_before_plain = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": sid.0, "limitTurns": 10 }),
    )
    .await;
    assert!(t_off.elapsed() < Duration::from_millis(250));
    assert_eq!(p_off_before_plain["historySource"], "plain");
    assert_eq!(p_off_before_plain["historySourceReason"], "recorder_disabled");

    // Record turn 2 in plain history while recorder is OFF -> served cleanly in the same shape.
    let turn_id_2 = emit_turn(&state, &sid, "recorded while off", "plain reply two").await;
    let p_off_plain = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": sid.0, "limitTurns": 10 }),
    )
    .await;
    assert_eq!(p_off_plain["historySource"], "plain");
    assert_eq!(p_off_plain["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p_off_plain["turns"][0]["turnId"], turn_id_2);

    // 3. Switch recorder plugin BACK ON while chat is open (no restart!):
    //    record turn 3 via recorder -> newest page serves turn 3 from recorder, and older page
    //    still loads plain turn 2 cleanly!
    fx.set_plugin_enabled(true);
    fx.restart_read_server(None, None);
    fs::write(&settings, "[recording]\nenabled=true\n").unwrap();
    let turn_id_3 = emit_turn(&state, &sid, "recorded back on", "recorder reply three").await;
    let mut rec_rows_3 = rec_rows_1;
    rec_rows_3.extend([
        mk_row(
            2,
            0,
            "r_t3_1",
            "user_input",
            json!({ "turnId": turn_id_3, "pieceSeq": 1, "text": "recorded back on", "clientMessageId": "recorded back on" }),
        ),
        mk_row(
            2,
            1,
            "r_t3_2",
            "text",
            json!({ "turnId": turn_id_3, "pieceSeq": 2, "text": "recorder reply three" }),
        ),
        mk_row(
            2,
            2,
            "r_t3_3",
            "turn_end",
            json!({ "turnId": turn_id_3, "pieceSeq": 3, "pieceCount": 3, "ok": true }),
        ),
    ]);
    fx.write_pact_rows("ag_toggle", &sid.0, &rec_rows_3);

    let p_back_on = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": sid.0, "limitTurns": 10 }),
    )
    .await;
    assert_eq!(p_back_on["historySource"], "recorder");
    assert!(p_back_on["historySourceReason"].is_null());
    assert_eq!(p_back_on["turns"][0]["turnId"], turn_id_3);

    // 4. Recorder KILLED during an in-flight read: socket drops before replying ->
    //    `session.history` returns immediately (< 500ms, no 15s wait) from plain history!
    fx.kill_mid_read.store(true, Ordering::Release);
    let t_kill = std::time::Instant::now();
    let p_killed = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": sid.0, "limitTurns": 10 }),
    )
    .await;
    assert!(
        t_kill.elapsed() < Duration::from_millis(500),
        "killed recorder mid-read must fail fast without waiting 15s, took {:?}",
        t_kill.elapsed()
    );
    assert_eq!(p_killed["historySource"], "plain");
    assert_eq!(p_killed["historySourceReason"], "recorder_unavailable");
    assert_eq!(
        p_killed["turns"][0]["turnId"], turn_id_2,
        "plain fallback after recorder kill must still return plain history turns"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_session_history_ipc_request_stops_reading_immediately() {
    use nexus::daemon::daemon_ipc;
    use nexus_contracts::{
        DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Tier, DAEMON_IPC_PROTOCOL_VERSION,
    };

    let mut fx = PactTestFixture::create();
    let read_started = Arc::new(AtomicBool::new(false));
    let disconnect_observed = Arc::new(AtomicBool::new(false));
    fx.read_delay_ms.store(5_000, Ordering::Release);
    fx.restart_read_server(
        Some(Arc::clone(&read_started)),
        Some(Arc::clone(&disconnect_observed)),
    );

    let store = migrated().await;
    insert_session(&store, "sess_cancel", "ag_cancel", "cancelchat").await;
    fx.write_pact_rows(
        "ag_cancel",
        "sess_cancel",
        &[
            mk_row(
                1,
                0,
                "c_1",
                "user_input",
                json!({ "turnId": "turn-cancel-1", "pieceSeq": 1, "text": "hello" }),
            ),
            mk_row(
                1,
                1,
                "c_2",
                "turn_end",
                json!({ "turnId": "turn-cancel-1", "pieceSeq": 2, "pieceCount": 2, "ok": true }),
            ),
        ],
    );
    let state = fx.state_with(store);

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
    let probe = Arc::new(TestOperatorProbe {
        peer_pid: std::process::id(),
        euid: unsafe { libc::geteuid() },
    });

    let ipc_handle = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-cancel".into(),
        &fx.nexus_home,
        probe,
    )
    .expect("start daemon ipc");
    let ipc_sock = ipc_handle.endpoint().path.clone();
    let token = ipc_handle.endpoint().token.clone();

    let mut stream = tokio::net::UnixStream::connect(&ipc_sock).await.unwrap();
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token,
        request_id: "req-cancel-hist".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("operator".into()),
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
        }),
        call: DaemonIpcCall::Query {
            method: "session.history".into(),
            params: json!({ "sessionId": "sess_cancel", "limitTurns": 5 }),
        },
    };
    daemon_ipc::write_request_frame(&mut stream, &req)
        .await
        .unwrap();

    // Wait until Nexus has actually dispatched the slow read to the recorder, then cancel by
    // closing the IPC client socket.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !read_started.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("session.history IPC query must reach the recorder read server");
    drop(stream);

    // Nexus must drop the in-flight `session.history` future and close the recorder read socket
    // well before the 5s recorder delay finishes!
    let t0 = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !disconnect_observed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("cancelling IPC client must abort in-flight session.history read immediately");
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "cancellation propagation took too long: {:?}",
        t0.elapsed()
    );

    ipc_handle.shutdown().await;
}

#[tokio::test]
async fn history_and_steps_enforce_authoritative_session_owner_before_reading() {
    use nexus_contracts::codes;

    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_owner_a", "ag_owner_a", "worker_a").await;
    insert_session(&store, "sess_owner_b", "ag_owner_b", "worker_b").await;

    // Seed saved SQLite message + block + conversation step + PACT rows + live open turn for B.
    let msg_repo = AgentSessionMessages::new(&store);
    msg_repo
        .upsert_message(NewAgentSessionMessage {
            id: "msg_b_1".into(),
            session_id: "sess_owner_b".into(),
            turn_id: "turn_sql_b_1".into(),
            ordinal: 0,
            role: "assistant".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{ "type": "text", "text": "confidential beta reply" }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: 1,
            last_stream_event_id: 1,
            created_at: 2000,
            updated_at: 2005,
            finalized_at: Some(2005),
        })
        .await
        .unwrap();
    msg_repo
        .upsert_message(NewAgentSessionMessage {
            id: "msg_a_1".into(),
            session_id: "sess_owner_a".into(),
            turn_id: "turn_sql_a_1".into(),
            ordinal: 0,
            role: "assistant".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{ "type": "text", "text": "alpha own reply" }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: 1,
            last_stream_event_id: 1,
            created_at: 2000,
            updated_at: 2005,
            finalized_at: Some(2005),
        })
        .await
        .unwrap();

    fx.write_pact_rows(
        "ag_owner_b",
        "sess_owner_b",
        &[
            mk_row(
                1,
                0,
                "rec_iso_b_1",
                "user_input",
                json!({ "turnId": "turn-b-1", "pieceSeq": 1, "text": "secret beta prompt" }),
            ),
            mk_row(
                1,
                1,
                "rec_iso_b_2",
                "turn_end",
                json!({ "turnId": "turn-b-1", "pieceSeq": 2, "pieceCount": 2, "ok": true }),
            ),
        ],
    );

    let state = fx.state_with(store);
    // Attach an active live open turn on B so any pre-auth open_turn leak would be observable.
    state.core_events.publish_live_piece(
        Some("ag_owner_b".into()),
        "sess_owner_b",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(1),
        Some("sid_b_live".into()),
        Some("turn_b_live".into()),
        Some(1),
        3000,
        json!({ "text": "live secret prompt on beta" }),
    );

    let ordinary_agent_a = Caller {
        agent_id: Some(AgentId("ag_owner_a".into())),
        session: SessionId("sess_owner_a".into()),
        name: "worker_a".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let privileged_agent_a = Caller {
        tier: Tier::Admin,
        ..ordinary_agent_a.clone()
    };
    let local_program_reader = Caller {
        agent_id: Some(AgentId("sys_reader".into())),
        session: SessionId("sys:reader".into()),
        name: "reader-tool".into(),
        project: "default".into(),
        tier: Tier::System,
        locality: nexus_contracts::Locality::Local,
        access: Some("system:local_program_read".into()),
        principal_id: None,
    };
    let gateway_owner = Caller {
        agent_id: None,
        session: SessionId("dvs_owner_session".into()),
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::Trusted,
        access: Some("owner".into()),
        principal_id: Some("owner:primary".into()),
    };

    let call_as = |caller: Caller, method: &str, params: Value| {
        let state = state.clone();
        let method = method.to_string();
        async move {
            route_request(
                &state,
                Some(caller),
                Request {
                    jsonrpc: JSONRPC_VERSION.to_string(),
                    id: None,
                    method,
                    params: Some(params),
                },
            )
            .await
        }
    };

    // Every non-operator caller (ordinary agent, privileged Tier::Admin agent, local_program_read
    // system principal) must be refused BEFORE reading SQL, live open turn, or PACT for:
    // 1. another agent's sessionId with attacker's own/fabricated agentId
    // 2. another agent's sessionId alone
    // 3. another agent's name
    // 4. unknown/unowned sessionId (with or without fabricated agentId)
    // 5. session.history.block on another agent's session
    // 6. conversation.steps.list and conversation.steps.helpers on another agent's session
    for caller in [ordinary_agent_a.clone(), privileged_agent_a.clone(), local_program_reader] {
        for (method, params) in [
            (
                "session.history",
                json!({ "sessionId": "sess_owner_b", "agentId": "ag_owner_a" }),
            ),
            ("session.history", json!({ "sessionId": "sess_owner_b" })),
            ("session.history", json!({ "name": "worker_b" })),
            ("session.history", json!({ "agentId": "ag_owner_b" })),
            (
                "session.history",
                json!({ "sessionId": "sess_unknown_owner", "agentId": "ag_owner_a" }),
            ),
            ("session.history", json!({ "sessionId": "sess_unknown_owner" })),
            (
                "session.history.block",
                json!({ "sessionId": "sess_owner_b", "blockId": "msg_b_1:0" }),
            ),
            (
                "conversation.steps.list",
                json!({ "sessionId": "sess_owner_b" }),
            ),
            (
                "conversation.steps.helpers",
                json!({ "sessionId": "sess_owner_b" }),
            ),
        ] {
            let resp = call_as(caller.clone(), method, params.clone()).await;
            let err = resp
                .error
                .unwrap_or_else(|| panic!("expected FORBIDDEN for {method} {params} by {:?}", caller.name));
            assert_eq!(
                err.code, codes::FORBIDDEN,
                "wrong error code for {method} {params}: {err:?}"
            );
            assert!(resp.result.is_none());
        }
    }
    // Refusals must happen BEFORE touching the PACT recorder.
    assert!(
        fx.read_query_log().is_empty(),
        "unauthorized history reads must never reach the PACT reader"
    );

    // Agent A (ordinary and privileged) can still read its OWN verified session.
    for caller in [ordinary_agent_a, privileged_agent_a] {
        for (method, params) in [
            (
                "session.history",
                json!({ "sessionId": "sess_owner_a", "agentId": "ag_owner_a" }),
            ),
            ("session.history", json!({ "sessionId": "sess_owner_a" })),
            ("session.history", json!({ "name": "worker_a" })),
            (
                "session.history.block",
                json!({ "sessionId": "sess_owner_a", "blockId": "msg_a_1:0" }),
            ),
            (
                "conversation.steps.list",
                json!({ "sessionId": "sess_owner_a" }),
            ),
        ] {
            let resp = call_as(caller.clone(), method, params.clone()).await;
            assert!(
                resp.error.is_none(),
                "self-read {method} {params} failed: {:?}",
                resp.error
            );
        }
    }

    // Genuine local operator (person / authenticated live.stream Lens bridge) and verified
    // Gateway owner can read B's history, block, and steps, while inconsistent (sessionId, agentId)
    // pairs are still rejected before reading.
    for op in [operator_caller(), gateway_owner] {
        let mismatch = call_as(
            op.clone(),
            "session.history",
            json!({ "sessionId": "sess_owner_b", "agentId": "ag_owner_a" }),
        )
        .await;
        assert_eq!(mismatch.error.expect("mismatch error").code, codes::FORBIDDEN);

        let hist = call_as(op.clone(), "session.history", json!({ "sessionId": "sess_owner_b" })).await;
        assert!(hist.error.is_none(), "operator history failed: {:?}", hist.error);
        let hist_val = hist.result.unwrap();
        assert_eq!(hist_val["agentId"], "ag_owner_b");
        assert!(hist_val["openTurn"].is_object());

        let blk = call_as(
            op.clone(),
            "session.history.block",
            json!({ "sessionId": "sess_owner_b", "blockId": "msg_b_1:0" }),
        )
        .await;
        assert!(blk.error.is_none(), "operator block failed: {:?}", blk.error);
        assert_eq!(blk.result.unwrap()["block"]["text"], "confidential beta reply");

        let steps = call_as(
            op,
            "conversation.steps.list",
            json!({ "sessionId": "sess_owner_b" }),
        )
        .await;
        assert!(steps.error.is_none(), "operator steps failed: {:?}", steps.error);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_newest_then_older_pact_disable_before_page_two_never_repeats_sqlite() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_sql_dis", "ag_sql_dis", "sqldis").await;

    // Seed newest turn S in SQLite (created_at = 2_000_000_000_000) and older turn P in PACT.
    let msg_repo = AgentSessionMessages::new(&store);
    let sid = SessionId("sess_sql_dis".into());
    let sql_turn = msg_repo
        .begin_or_get_open_turn(&sid, 1, 2_000_000_000_000)
        .await
        .unwrap();
    msg_repo
        .upsert_message(NewAgentSessionMessage {
            id: "msg_sql_s_u".into(),
            session_id: "sess_sql_dis".into(),
            turn_id: sql_turn.id.clone(),
            ordinal: 0,
            role: "user".into(),
            author: Some("operator".into()),
            content_json: json!({
                "schema": 1,
                "blocks": [{ "type": "text", "text": "newest sqlite prompt S" }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: 1,
            last_stream_event_id: 1,
            created_at: 2_000_000_000_000,
            updated_at: 2_000_000_000_001,
            finalized_at: Some(2_000_000_000_001),
        })
        .await
        .unwrap();
    msg_repo
        .upsert_message(NewAgentSessionMessage {
            id: "msg_sql_s_a".into(),
            session_id: "sess_sql_dis".into(),
            turn_id: sql_turn.id.clone(),
            ordinal: 1,
            role: "assistant".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{ "type": "text", "text": "newest sqlite reply S" }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: 2,
            last_stream_event_id: 2,
            created_at: 2_000_000_000_010,
            updated_at: 2_000_000_000_011,
            finalized_at: Some(2_000_000_000_011),
        })
        .await
        .unwrap();
    msg_repo
        .finalize_turn(&sid, 2, 2_000_000_000_011, "final")
        .await
        .unwrap();

    fx.write_pact_rows(
        "ag_sql_dis",
        "sess_sql_dis",
        &[
            mk_row(
                1,
                0,
                "rec_p_1",
                "user_input",
                json!({ "turnId": "turn-pact-p", "pieceSeq": 1, "text": "older pact prompt P" }),
            ),
            mk_row(
                1,
                1,
                "rec_p_2",
                "text",
                json!({ "turnId": "turn-pact-p", "pieceSeq": 2, "text": "older pact reply P" }),
            ),
            mk_row(
                1,
                2,
                "rec_p_3",
                "turn_end",
                json!({ "turnId": "turn-pact-p", "pieceSeq": 3, "pieceCount": 3, "ok": true }),
            ),
        ],
    );

    let state = fx.state_with(store);

    // Page 1 with limitTurns = 1 returns newest SQLite turn S, with nextBefore pointing to older PACT.
    let p1 = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_sql_dis", "limitTurns": 1 }),
    )
    .await;
    assert_eq!(p1["turns"].as_array().unwrap().len(), 1);
    assert_eq!(p1["turns"][0]["turnId"], sql_turn.id);
    assert_eq!(p1["hasMore"], true);
    let cursor1 = p1["nextBefore"].as_str().expect("nextBefore cursor").to_string();

    // Disable recorder plugin before Page 2 -> Page 2 must NOT restart exhausted SQLite from None!
    fx.set_plugin_enabled(false);
    let p2_disabled = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_sql_dis", "limitTurns": 1, "before": cursor1 }),
    )
    .await;
    assert_eq!(p2_disabled["historySource"], "plain");
    assert_eq!(p2_disabled["historySourceReason"], "recorder_disabled");
    assert!(
        p2_disabled["turns"].as_array().unwrap().is_empty(),
        "disabling recorder before page 2 must never repeat exhausted SQLite turn S: {p2_disabled}"
    );
    assert_eq!(p2_disabled["hasMore"], false);

    // Re-enable recorder, then simulate recorder outage (kill server) before Page 2 -> STILL never repeat S!
    fx.set_plugin_enabled(true);
    let mut fx_mut = fx;
    fx_mut.stop_read_server();
    let p2_outage = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_sql_dis", "limitTurns": 1, "before": cursor1 }),
    )
    .await;
    assert_eq!(p2_outage["historySource"], "plain");
    assert!(
        p2_outage["turns"].as_array().unwrap().is_empty(),
        "recorder outage before page 2 must never repeat exhausted SQLite turn S: {p2_outage}"
    );
    assert_eq!(p2_outage["hasMore"], false);
}

#[cfg(unix)]
#[tokio::test]
async fn active_recorder_root_pins_reads_until_restart_despite_config_change() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_pin_root", "ag_pin_root", "pinroot").await;
    fx.write_pact_rows(
        "ag_pin_root",
        "sess_pin_root",
        &[
            mk_row(
                1,
                0,
                "rec_pin_1",
                "user_input",
                json!({ "turnId": "turn-pinned-1", "pieceSeq": 1, "text": "live pinned turn" }),
            ),
            mk_row(
                1,
                1,
                "rec_pin_2",
                "turn_end",
                json!({ "turnId": "turn-pinned-1", "pieceSeq": 2, "pieceCount": 2, "ok": true }),
            ),
        ],
    );

    // Pin the running recorder's active hooks_root on AppState (matching startup-only lifecycle).
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(fx.nexus_home.to_string_lossy().into_owned())
        .with_pact_read_grant_issuer(Some(fx.hooks_root.clone()), fx.grant_issuer.clone());

    // Change `[recording] root` in nexus.toml to a brand new empty directory B while running.
    let new_root = fx.nexus_home.join("recordings-next");
    fs::create_dir_all(new_root.join("hooks")).unwrap();
    fs::write(
        fx.nexus_home.join("nexus.toml"),
        format!("[recording]\nroot = {}\n", json!(new_root)),
    )
    .unwrap();

    // Reads must stay bound to the active running recorder's root until daemon restart.
    let res = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_pin_root", "limitTurns": 5 }),
    )
    .await;
    assert_eq!(res["historySource"], "recorder");
    assert_eq!(res["turns"].as_array().unwrap().len(), 1);
    assert_eq!(res["turns"][0]["turnId"], "turn-pinned-1");
}

#[cfg(unix)]
#[tokio::test]
async fn recorder_read_grants_stay_off_disk_and_reject_mismatched_or_missing_issuer() {
    let fx = PactTestFixture::create();
    // Endpoint file on disk must never contain any token or secret.
    let ep_raw = fs::read_to_string(
        fx.hooks_root
            .join(nexus::daemon::pact_history::RECORDER_READ_ENDPOINT_FILENAME),
    )
    .unwrap();
    let ep_json: Value = serde_json::from_str(&ep_raw).unwrap();
    assert!(ep_json.get("token").is_none());
    assert!(ep_json.get("secret").is_none());
    assert!(ep_json.get("secretHex").is_none());

    let store = migrated().await;
    insert_session(&store, "sess_grant_check", "ag_grant_check", "grantcheck").await;
    fx.write_pact_rows(
        "ag_grant_check",
        "sess_grant_check",
        &[
            mk_row(
                1,
                0,
                "rec_g_1",
                "user_input",
                json!({ "turnId": "turn-grant-1", "pieceSeq": 1, "text": "protected" }),
            ),
            mk_row(
                1,
                1,
                "rec_g_2",
                "turn_end",
                json!({ "turnId": "turn-grant-1", "pieceSeq": 2, "pieceCount": 2, "ok": true }),
            ),
        ],
    );

    // 1. State without an active off-disk ReadGrantIssuer fails closed to plain history.
    let state_no_issuer = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(fx.nexus_home.to_string_lossy().into_owned());
    let res_no = call_rpc(
        &state_no_issuer,
        "session.history",
        json!({ "sessionId": "sess_grant_check", "limitTurns": 5 }),
    )
    .await;
    assert_eq!(res_no["historySource"], "plain");
    assert_eq!(res_no["historySourceReason"], "recorder_not_running");
    assert!(res_no["turns"].as_array().unwrap().is_empty());

    // 2. State with a mismatched secret fails closed on the recorder's HMAC verification.
    let wrong_secret_issuer = nexus::daemon::pact_recorder::ReadGrantIssuer::new(
        fx.grant_issuer.generation().to_string(),
        [0x99u8; 32],
    );
    let state_wrong = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(fx.nexus_home.to_string_lossy().into_owned())
        .with_pact_read_grant_issuer(None, wrong_secret_issuer);
    let res_wrong = call_rpc(
        &state_wrong,
        "session.history",
        json!({ "sessionId": "sess_grant_check", "limitTurns": 5 }),
    )
    .await;
    assert_eq!(res_wrong["historySource"], "plain");
    assert_eq!(res_wrong["historySourceReason"], "recorder_unavailable");
    assert!(res_wrong["turns"].as_array().unwrap().is_empty());

    // 3. State with the matching off-disk issuer succeeds cleanly.
    let state_ok = fx.state_with(store);
    let res_ok = call_rpc(
        &state_ok,
        "session.history",
        json!({ "sessionId": "sess_grant_check", "limitTurns": 5 }),
    )
    .await;
    assert_eq!(res_ok["historySource"], "recorder");
    assert_eq!(res_ok["turns"].as_array().unwrap().len(), 1);
    assert_eq!(res_ok["turns"][0]["turnId"], "turn-grant-1");
}

#[cfg(unix)]
#[tokio::test]
async fn mixed_sqlite_and_sliced_pact_turn_preserves_all_older_pieces_once() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_mix_slice", "ag_mix_slice", "mixslice").await;

    // Seed a newer complete SQLite turn S plus a 400-piece PACT turn A (larger than one page
    // chunk budget of 240 rows) so page 1 merges SQLite S + PACT A's newest slice (`continuesBefore: true`),
    // and page 2 must still deliver every older piece of A down to `pieceSeq == 1`!
    let msg_repo = AgentSessionMessages::new(&store);
    let sid = SessionId("sess_mix_slice".into());
    let sql_turn = msg_repo
        .begin_or_get_open_turn(&sid, 1, 2_000_000_000_000)
        .await
        .unwrap();
    msg_repo
        .upsert_message(NewAgentSessionMessage {
            id: "msg_mix_s".into(),
            session_id: "sess_mix_slice".into(),
            turn_id: sql_turn.id.clone(),
            ordinal: 0,
            role: "assistant".into(),
            author: None,
            content_json: json!({
                "schema": 1,
                "blocks": [{ "type": "text", "text": "newest sql turn" }]
            })
            .to_string(),
            status: "finalized".into(),
            first_stream_event_id: 1,
            last_stream_event_id: 1,
            created_at: 2_000_000_000_000,
            updated_at: 2_000_000_000_001,
            finalized_at: Some(2_000_000_000_001),
        })
        .await
        .unwrap();
    msg_repo
        .finalize_turn(&sid, 1, 2_000_000_000_001, "final")
        .await
        .unwrap();

    let total_pieces = 400u64;
    let mut rows = Vec::with_capacity(total_pieces as usize);
    for seq in 1..=total_pieces {
        let kind = if seq == 1 {
            "user_input"
        } else if seq == total_pieces {
            "turn_end"
        } else {
            "text"
        };
        let data = if seq == 1 {
            json!({ "turnId": "turn-mix-giant", "pieceSeq": 1, "text": "giant start" })
        } else if seq == total_pieces {
            json!({ "turnId": "turn-mix-giant", "pieceSeq": seq, "pieceCount": total_pieces, "ok": true })
        } else {
            json!({ "turnId": "turn-mix-giant", "pieceSeq": seq, "text": format!("seg-{seq}") })
        };
        rows.push(mk_row(seq, 0, &format!("rmix_{seq}"), kind, data));
    }
    fx.write_pact_rows("ag_mix_slice", "sess_mix_slice", &rows);

    let state = fx.state_with(store);
    let mut before: Option<String> = None;
    let mut sql_seen = 0usize;
    let mut pact_piece_counts: std::collections::HashMap<u64, usize> =
        std::collections::HashMap::new();
    let mut pages = 0usize;
    loop {
        let params = match before.as_deref() {
            Some(c) => json!({ "sessionId": "sess_mix_slice", "limitTurns": 2, "before": c }),
            None => json!({ "sessionId": "sess_mix_slice", "limitTurns": 2 }),
        };
        let res = call_rpc(&state, "session.history", params).await;
        pages += 1;
        assert!(pages <= 20, "mixed pagination did not terminate");
        for turn in res["turns"].as_array().unwrap() {
            match turn["turnId"].as_str().unwrap_or("") {
                id if id == sql_turn.id => sql_seen += 1,
                "turn-mix-giant" => {
                    for msg in turn["messages"].as_array().into_iter().flatten() {
                        for blk in msg["blocks"].as_array().into_iter().flatten() {
                            if let Some(arr) = blk.get("pieceSeqs").and_then(Value::as_array) {
                                for v in arr {
                                    if let Some(s) = v.as_u64() {
                                        *pact_piece_counts.entry(s).or_insert(0) += 1;
                                    }
                                }
                            } else if let Some(s) = blk.get("pieceSeq").and_then(Value::as_u64) {
                                *pact_piece_counts.entry(s).or_insert(0) += 1;
                            }
                        }
                    }
                }
                other => panic!("unexpected turnId: {other}"),
            }
        }
        if res["hasMore"].as_bool() != Some(true) {
            break;
        }
        before = res["nextBefore"].as_str().map(str::to_string);
        assert!(before.is_some());
    }
    assert_eq!(sql_seen, 1, "SQLite turn must appear exactly once");
    assert_eq!(
        pact_piece_counts.len(),
        (total_pieces - 1) as usize,
        "all 399 content pieces of sliced PACT turn must survive mixed SQL+PACT pagination"
    );
    for seq in 1..total_pieces {
        assert_eq!(
            pact_piece_counts.get(&seq).copied().unwrap_or(0),
            1,
            "pieceSeq {seq} must appear exactly once across mixed SQL+PACT pages"
        );
    }
}

#[tokio::test]
async fn pact_turn_carries_incomplete_and_dropped_flags_from_rows() {
    let fx = PactTestFixture::create();
    let store = migrated().await;
    insert_session(&store, "sess_drop_flags", "ag_drop_flags", "dropflags").await;

    fx.write_pact_rows(
        "ag_drop_flags",
        "sess_drop_flags",
        &[
            mk_row(
                1,
                0,
                "rec_inc_1",
                "text",
                json!({ "turnId": "turn-drop-1", "pieceSeq": 1, "text": "partial reply" }),
            ),
            mk_row(
                1,
                1,
                "rec_inc_2",
                "turn_end",
                json!({
                    "turnId": "turn-drop-1",
                    "pieceSeq": 2,
                    "pieceCount": 2,
                    "ok": true,
                    "incomplete": true,
                    "dropped": true,
                    "droppedCount": 1
                }),
            ),
            mk_row(
                2,
                0,
                "rec_dc_1",
                "text",
                json!({ "turnId": "turn-drop-2", "pieceSeq": 1, "text": "count only" }),
            ),
            mk_row(
                2,
                1,
                "rec_dc_2",
                "turn_end",
                json!({
                    "turnId": "turn-drop-2",
                    "pieceSeq": 2,
                    "pieceCount": 2,
                    "ok": true,
                    "droppedCount": 3
                }),
            ),
        ],
    );

    let state = fx.state_with(store);
    let page = call_rpc(
        &state,
        "session.history",
        json!({ "sessionId": "sess_drop_flags", "limitTurns": 5 }),
    )
    .await;
    let turns = page["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);

    // Turns are returned newest-first (`turn-drop-2` then `turn-drop-1`).
    let t2 = &turns[0];
    assert_eq!(t2["turnId"], "turn-drop-2");
    assert_eq!(
        t2["complete"], false,
        "droppedCount > 0 must mark turn incomplete"
    );
    assert_eq!(t2["incomplete"], true);
    assert_eq!(t2["dropped"], true);

    let t1 = &turns[1];
    assert_eq!(t1["turnId"], "turn-drop-1");
    assert_eq!(t1["complete"], false);
    assert_eq!(t1["incomplete"], true);
    assert_eq!(t1["dropped"], true);
}

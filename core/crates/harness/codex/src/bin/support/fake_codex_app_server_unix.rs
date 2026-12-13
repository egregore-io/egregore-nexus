//! Hermetic fake Codex app-server for integration tests.
//!
//! Supports cross-connection thread broadcast so a
//! `turn/start` on connection B delivers notifications to ALL connections
//! that did `thread/resume` or `thread/start` on the same threadId.
//!
//! # Invocation (same shape as the real `codex app-server`)
//!
//!   fake_codex_app_server app-server --listen unix://<sock>
//!
//! # Wire framing
//! WebSocket Text frames carrying JSON-RPC 2.0, same as the real server.
//!
//! # Scripting (`FAKE_CODEX_SCRIPT`)
//! Set `FAKE_CODEX_SCRIPT` to a JSON array of `{method, params}` objects.
//! Those notifications are emitted after `turn/start`, pushed to ALL
//! connections subscribed to that thread.
//!
//! DEFAULT (env unset): one `item/agentMessage/delta {delta:"hello"}` then
//! `turn/completed {threadId:"<actual_thread_id>", turnId:"t1"}`.
//! `FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS=1` sends the `turn/start` response before broadcasting
//! turn notifications, and `FAKE_CODEX_NOTIFICATION_DELAY_MS=<ms>` delays that broadcast. Together
//! they model the real app-server race where a `turn/start` request can return before the turn has
//! completed.
//! With reply-before-notifications enabled, `FAKE_CODEX_NOTIFICATION_ENTERED=<path>` and
//! `FAKE_CODEX_NOTIFICATION_RELEASE=<path>` replace timing assumptions with a post-reply gate.
//! The fake writes entered, then waits for release before broadcasting. Its 30-second watchdog
//! fails closed (no notifications), and the independent outbound writer can send acceptance
//! while the gate is held.
//! `FAKE_CODEX_RESUME_RESPONSE=<json>` overrides the `thread/resume` result so restart tests can
//! model a persisted in-progress native turn.
//! `FAKE_CODEX_RESUME_DELAY_MS=<ms>` delays the `thread/resume` response so readiness tests can
//! prove a known-thread launch does not return before the transport is actually bound.
//!
//! # Test probes
//! If `FAKE_CODEX_CWD_PROBE` is set, the fake writes its process current directory to that path at
//! startup. Supervisor tests use this to assert launch cwd propagation.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(windows)]
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{mpsc, Mutex};
use tokio::time::Duration;
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Mirror of `MAX_WS_MESSAGE_SIZE` in jsonrpc.rs (128 MiB).
const MAX_WS_MESSAGE_SIZE: usize = 128 << 20;

fn ws_config() -> WebSocketConfig {
    WebSocketConfig {
        max_frame_size: Some(MAX_WS_MESSAGE_SIZE),
        max_message_size: Some(MAX_WS_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    }
}

/// A subscriber registered for a thread: holds the thread_id and a sender
/// that feeds the connection's outbound ws writer task.
struct Subscriber {
    thread_id: String,
    tx: mpsc::UnboundedSender<String>,
}

/// Process-global registry of subscribers (thread_id → outbound tx).
type Registry = Arc<Mutex<Vec<Subscriber>>>;

/// Process-global loaded/archived thread table mirroring real Codex 0.174.0 app-server behavior:
/// `thread/start` and cold `thread/resume` capture `params.config`; a warm `thread/resume` on an
/// already-loaded thread silently ignores `params.config`; `thread/archive` unloads the thread
/// from memory; `thread/unarchive` clears the archived marker so a subsequent `thread/resume`
/// cold-loads with its `params.config`.
#[derive(Default)]
struct ThreadTable {
    loaded: BTreeMap<String, Option<Value>>,
    archived: HashSet<String>,
}

type SharedThreadTable = Arc<Mutex<ThreadTable>>;

fn write_effective_config_probe(table: &ThreadTable) {
    let Ok(path) = std::env::var("FAKE_CODEX_EFFECTIVE_CONFIG_PROBE") else {
        return;
    };
    let mut archived: Vec<&String> = table.archived.iter().collect();
    archived.sort();
    let payload = json!({
        "loaded": table.loaded,
        "archived": archived,
    });
    let _ = std::fs::write(path, serde_json::to_string(&payload).unwrap_or_default());
}

/// Load the notification script from `FAKE_CODEX_SCRIPT` or return the
/// default two-notification sequence. Notifications use a placeholder
/// threadId "THREAD_ID" that gets replaced at broadcast time with the
/// actual thread_id from the turn/start request.
fn load_script() -> Vec<Value> {
    match std::env::var("FAKE_CODEX_SCRIPT") {
        Ok(raw) => serde_json::from_str(&raw).expect("FAKE_CODEX_SCRIPT: invalid JSON array"),
        Err(_) => vec![
            json!({ "method": "item/agentMessage/delta", "params": { "delta": "hello", "threadId": "THREAD_ID", "turnId": "t1", "itemId": "i1" } }),
            json!({ "method": "turn/completed", "params": { "threadId": "THREAD_ID", "turnId": "t1" } }),
        ],
    }
}

/// Per-thread script sequences from `FAKE_CODEX_THREAD_SCRIPTS`: a JSON object keyed by
/// threadId whose values are arrays of scripts; the n-th `turn/start` on that thread, counted
/// across every connection of this fake, broadcasts the n-th script, the last one repeating.
/// Threads without an entry use `FAKE_CODEX_SCRIPT` / the default.
fn thread_script_for(thread_id: &str) -> Option<Vec<Value>> {
    static TURN_COUNTS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, usize>>,
    > = std::sync::OnceLock::new();
    let raw = std::env::var("FAKE_CODEX_THREAD_SCRIPTS").ok()?;
    let table: Value = serde_json::from_str(&raw).expect("FAKE_CODEX_THREAD_SCRIPTS: invalid JSON");
    let sequences = table.get(thread_id)?.as_array()?;
    if sequences.is_empty() {
        return None;
    }
    let mut counts = TURN_COUNTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap();
    let n = counts.entry(thread_id.to_string()).or_insert(0);
    let script = sequences[(*n).min(sequences.len() - 1)].as_array()?.clone();
    *n += 1;
    Some(script)
}

/// Build a JSON-RPC notification frame string.
fn notification_frame(method: &str, params: &Value) -> String {
    serde_json::to_string(&json!({ "jsonrpc": "2.0", "method": method, "params": params })).unwrap()
}

/// Build a JSON-RPC response frame string.
fn response_frame(id: &Value, result: Value) -> String {
    serde_json::to_string(&json!({ "jsonrpc": "2.0", "id": id, "result": result })).unwrap()
}

fn error_frame_with_code(id: &Value, code: i64, message: &str, data: Option<Value>) -> String {
    serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message, "data": data }
    }))
    .unwrap()
}

fn error_frame(id: &Value, message: &str, data: Option<Value>) -> String {
    error_frame_with_code(id, -32600, message, data)
}

fn input_parts_text(parts: Option<&Value>) -> String {
    let Some(items) = parts.and_then(Value::as_array) else {
        return String::new();
    };
    let mut out = String::new();
    for item in items {
        if item.get("type").and_then(Value::as_str) == Some("text") {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                out.push_str(text);
            }
        }
    }
    out
}

fn append_rollout_user_message(thread_id: &str, message: &str) {
    if std::env::var_os("FAKE_CODEX_NO_ROLLOUT").is_some() || message.is_empty() {
        return;
    }
    let Ok(codex_home) = std::env::var("CODEX_HOME") else {
        return;
    };
    let sessions_dir = std::path::Path::new(&codex_home).join("sessions");
    if std::fs::create_dir_all(&sessions_dir).is_err() {
        return;
    }
    let safe_id: String = thread_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let rollout_path = sessions_dir.join(format!("rollout-{safe_id}.jsonl"));
    use std::io::Write as _;
    let needs_meta = !rollout_path.exists();
    let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&rollout_path)
    else {
        return;
    };
    let now = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    if needs_meta {
        let meta = json!({
            "timestamp": now,
            "type": "session_meta",
            "payload": { "id": thread_id }
        });
        let _ = writeln!(file, "{meta}");
    }
    let entry = json!({
        "timestamp": now,
        "type": "event_msg",
        "payload": {
            "type": "user_message",
            "message": message
        }
    });
    let _ = writeln!(file, "{entry}");
    let _ = file.flush();
}

#[path = "../../../tests/support/fake_steer_gate.rs"]
mod steer_gate;
use steer_gate::{steer_gate_action, SteerGateAction};

/// Serve a single WebSocket connection.
///
/// Runs two concurrent loops:
/// - A reader loop that handles incoming JSON-RPC requests.
/// - A writer task that drains an mpsc channel → ws Text frames.
///
/// When `thread/start` or `thread/resume` is received, registers a
/// Subscriber for that threadId in the registry.
///
/// When `turn/start { threadId }` is received, pushes the scripted
/// notifications to ALL subscribers for that threadId (cross-connection
/// broadcast), then sends the `{result:{}}` reply on THIS connection only.
async fn handle_conn<S>(
    stream: S,
    script: Arc<Vec<Value>>,
    registry: Registry,
    threads: SharedThreadTable,
) -> Result<(), BoxError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ws = accept_async_with_config(stream, Some(ws_config())).await?;
    let (mut ws_sink, mut ws_stream) = ws.split();

    // Per-connection outbound channel: the reader pushes serialized frames
    // here; the writer task drains them to the ws sink.
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    // Spawn the writer task.
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            let method = serde_json::from_str::<Value>(&frame)
                .ok()
                .and_then(|value| value["method"].as_str().map(str::to_owned))
                .unwrap_or_else(|| "reply".into());
            let result = ws_sink.send(Message::Text(frame.into())).await;
            if std::env::var_os("FAKE_CODEX_TRACE_TURN").is_some() {
                eprintln!(
                    "fake-trace {:?} write {method} result={result:?}",
                    std::time::SystemTime::now()
                );
            }
            if result.is_err() {
                break;
            }
        }
    });

    // Per-connection set of thread_ids already registered in the registry.
    // Prevents double-registration when a connection does both thread/start
    // and thread/resume for the same thread (which the forwarder does).
    let mut subscribed_threads: HashSet<String> = HashSet::new();
    let mut steer_calls = 0_u32;

    // Reader loop: handles incoming requests.
    loop {
        let msg = match ws_stream.next().await {
            Some(Ok(m)) => m,
            _ => break,
        };

        let text = match msg {
            Message::Text(t) => t,
            Message::Close(_) => break,
            _ => continue,
        };

        let req: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => continue,
        };

        let id = match req.get("id") {
            Some(v) => v.clone(),
            None => continue, // incoming notification — ignore
        };

        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        if let Ok(path) = std::env::var("FAKE_CODEX_REQUEST_LOG") {
            use std::io::Write as _;
            writeln!(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?,
                "{req}"
            )?;
        }

        if let Ok(control) = std::env::var("FAKE_CODEX_NATIVE_CONTROL_DIR") {
            while std::path::Path::new(&control).join("unresponsive").exists() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        match method {
            "thread/read" => {
                let result = if let Ok(path) = std::env::var("FAKE_CODEX_SAVED_READ") {
                    match std::fs::read_to_string(path) {
                        Ok(raw) => serde_json::from_str::<Value>(&raw)?,
                        Err(_) => {
                            let _ =
                                out_tx.send(error_frame(&id, "no rollout found for thread", None));
                            continue;
                        }
                    }
                } else {
                    json!({"thread":{"id":req["params"]["threadId"],"path":"/fixture/rollout.jsonl","ephemeral":false,"turns":[{"id":"t1","items":[]}]}})
                };
                let _ = out_tx.send(response_frame(&id, result));
            }
            "initialize" => {
                static PROBE_GATE_USED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                if let Ok(entered) = std::env::var("FAKE_CODEX_PROBE_ENTERED") {
                    if !PROBE_GATE_USED.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        let release = std::env::var("FAKE_CODEX_PROBE_RELEASE")?;
                        std::fs::write(entered, std::process::id().to_string())?;
                        while !std::path::Path::new(&release).exists() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
                if let Ok(script) = std::env::var("FAKE_CODEX_INITIALIZE_SCRIPT") {
                    for note in serde_json::from_str::<Vec<Value>>(&script)? {
                        let _ = out_tx.send(note.to_string());
                    }
                }
                let _ = out_tx.send(response_frame(&id, json!({})));
            }
            "thread/start" => {
                static NEXT_THREAD_SEQ: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(1);
                let start_result = std::env::var("FAKE_CODEX_START_RESPONSE")
                    .ok()
                    .map(|raw| {
                        serde_json::from_str::<Value>(&raw)
                            .expect("FAKE_CODEX_START_RESPONSE: invalid JSON")
                    })
                    .unwrap_or_else(|| {
                        if std::env::var_os("FAKE_CODEX_UNIQUE_THREADS").is_some() {
                            let n =
                                NEXT_THREAD_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let id = format!("fake-thread-{n}");
                            json!({"thread":{"id":id,"sessionId":id}})
                        } else {
                            json!({"thread":{"id":"fake-thread","sessionId":"fake-thread"}})
                        }
                    });
                let thread_id = start_result["thread"]["id"]
                    .as_str()
                    .unwrap_or("fake-thread")
                    .to_string();
                {
                    let mut table = threads.lock().await;
                    table.archived.remove(&thread_id);
                    table
                        .loaded
                        .insert(thread_id.clone(), req.pointer("/params/config").cloned());
                    write_effective_config_probe(&table);
                }
                // Register this connection as a subscriber for this thread,
                // but only if this connection has not already subscribed to it.
                if subscribed_threads.insert(thread_id.clone()) {
                    registry.lock().await.push(Subscriber {
                        thread_id: thread_id.clone(),
                        tx: out_tx.clone(),
                    });
                }
                // Match real codex: ThreadStartResponse nests the id at
                // `thread.id`, NOT a flat `threadId`. (A flat-shape fake is what
                // let the bridge ship a bug that only real codex exposed.)
                let _ = out_tx.send(response_frame(&id, start_result));
            }
            "thread/loaded/list" => {
                let mode = std::env::var("FAKE_CODEX_LOADED_LIST_MODE_FILE")
                    .ok()
                    .and_then(|path| std::fs::read_to_string(path).ok())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| std::env::var("FAKE_CODEX_LOADED_LIST_MODE").ok());
                match mode.as_deref() {
                    Some("unsupported") => {
                        let _ = out_tx.send(error_frame_with_code(
                            &id,
                            -32601,
                            "Method not found: thread/loaded/list",
                            None,
                        ));
                    }
                    Some("malformed_missing_data") => {
                        let _ = out_tx.send(response_frame(&id, json!({ "items": [] })));
                    }
                    Some("malformed_entry") => {
                        let _ = out_tx.send(response_frame(
                            &id,
                            json!({ "data": [123], "nextCursor": Value::Null }),
                        ));
                    }
                    Some("malformed_cursor") => {
                        let _ = out_tx
                            .send(response_frame(&id, json!({ "data": [], "nextCursor": 99 })));
                    }
                    Some("repeated_cursor") => {
                        let _ = out_tx.send(response_frame(
                            &id,
                            json!({ "data": ["other-thread"], "nextCursor": "cur-loop" }),
                        ));
                    }
                    Some("page_cap") => {
                        let page: usize = req
                            .pointer("/params/cursor")
                            .and_then(Value::as_str)
                            .and_then(|c| c.strip_prefix("page-"))
                            .and_then(|n| n.parse().ok())
                            .unwrap_or(0);
                        let _ = out_tx.send(response_frame(
                            &id,
                            json!({
                                "data": [format!("other-page-{page}")],
                                "nextCursor": format!("page-{}", page + 1),
                            }),
                        ));
                    }
                    _ => {
                        let data: Vec<String> = {
                            let table = threads.lock().await;
                            table.loaded.keys().cloned().collect()
                        };
                        let _ = out_tx.send(response_frame(
                            &id,
                            json!({ "data": data, "nextCursor": Value::Null }),
                        ));
                    }
                }
            }
            "thread/archive" => {
                let thread_id = req
                    .get("params")
                    .and_then(|p| p.get("threadId"))
                    .and_then(Value::as_str)
                    .unwrap_or("fake-thread")
                    .to_string();
                let refuse_path = std::env::var("FAKE_CODEX_ARCHIVE_REFUSE_FILE")
                    .ok()
                    .filter(|p| std::path::Path::new(p).exists());
                if let Some(refuse_file) = refuse_path {
                    if let Ok(next_resume) = std::fs::read_to_string(&refuse_file) {
                        if next_resume.trim_start().starts_with('{') {
                            if let Ok(resume_path) =
                                std::env::var("FAKE_CODEX_RESUME_RESPONSE_FILE")
                            {
                                let _ = std::fs::write(resume_path, next_resume);
                            }
                        }
                    }
                    let _ = out_tx.send(error_frame_with_code(
                        &id,
                        -32000,
                        "cannot archive thread with active turn",
                        None,
                    ));
                } else {
                    {
                        let mut table = threads.lock().await;
                        table.loaded.remove(&thread_id);
                        table.archived.insert(thread_id);
                        write_effective_config_probe(&table);
                    }
                    if let (Ok(entered), Ok(release)) = (
                        std::env::var("FAKE_CODEX_ARCHIVE_ENTERED"),
                        std::env::var("FAKE_CODEX_ARCHIVE_RELEASE"),
                    ) {
                        std::fs::write(entered, b"entered")?;
                        while !std::path::Path::new(&release).exists() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    let _ = out_tx.send(response_frame(&id, json!({})));
                    if let Ok(close_flag) = std::env::var("FAKE_CODEX_CLOSE_AFTER_ARCHIVE_FILE") {
                        if std::path::Path::new(&close_flag).exists() {
                            let _ = std::fs::remove_file(&close_flag);
                            break;
                        }
                    }
                }
            }
            "thread/unarchive" => {
                let thread_id = req
                    .get("params")
                    .and_then(|p| p.get("threadId"))
                    .and_then(Value::as_str)
                    .unwrap_or("fake-thread")
                    .to_string();
                let fail = std::env::var("FAKE_CODEX_UNARCHIVE_FAIL_FILE")
                    .ok()
                    .is_some_and(|p| std::path::Path::new(&p).exists());
                let active_writer = std::env::var("FAKE_CODEX_UNARCHIVE_ACTIVE_WRITER_FILE")
                    .ok()
                    .is_some_and(|p| std::path::Path::new(&p).exists());
                let not_archived = std::env::var("FAKE_CODEX_UNARCHIVE_NOT_ARCHIVED_FILE")
                    .ok()
                    .is_some_and(|p| std::path::Path::new(&p).exists());
                let stall = std::env::var("FAKE_CODEX_UNARCHIVE_STALL_FILE")
                    .ok()
                    .is_some_and(|p| std::path::Path::new(&p).exists());
                if stall {
                    // Simulate a hung thread/unarchive (T-1285: request timed out).
                } else if fail {
                    let _ = out_tx.send(error_frame_with_code(
                        &id,
                        -32001,
                        "transient unarchive failure",
                        None,
                    ));
                } else if active_writer {
                    let _ = out_tx.send(error_frame_with_code(
                        &id,
                        -32600,
                        &format!("thread {thread_id} already has an active writer"),
                        None,
                    ));
                } else if not_archived {
                    let _ = out_tx.send(error_frame_with_code(
                        &id,
                        -32600,
                        &format!("no archived rollout found for thread {thread_id}"),
                        None,
                    ));
                } else {
                    {
                        let mut table = threads.lock().await;
                        table.archived.remove(&thread_id);
                        write_effective_config_probe(&table);
                    }
                    let _ = out_tx.send(response_frame(
                        &id,
                        json!({ "thread": { "id": thread_id } }),
                    ));
                }
            }
            "thread/resume" => {
                // Register this connection as a subscriber for the given thread,
                // but only if this connection has not already subscribed to it.
                let thread_id = req
                    .get("params")
                    .and_then(|p| p.get("threadId"))
                    .and_then(Value::as_str)
                    .unwrap_or("fake-thread")
                    .to_string();
                {
                    let mut table = threads.lock().await;
                    // Real Codex 0.174.0 ignores params.config when thread_id is already loaded.
                    table
                        .loaded
                        .entry(thread_id.clone())
                        .or_insert_with(|| req.pointer("/params/config").cloned());
                    write_effective_config_probe(&table);
                }
                if subscribed_threads.insert(thread_id.clone()) {
                    registry.lock().await.push(Subscriber {
                        thread_id: thread_id.clone(),
                        tx: out_tx.clone(),
                    });
                }
                let resume_result = if let Some(raw) =
                    std::env::var("FAKE_CODEX_RESUME_RESPONSE_FILE")
                        .ok()
                        .and_then(|path| std::fs::read_to_string(path).ok())
                        .filter(|s| !s.trim().is_empty())
                {
                    serde_json::from_str::<Value>(&raw)
                        .expect("FAKE_CODEX_RESUME_RESPONSE_FILE: invalid JSON")
                } else if let Ok(raw) = std::env::var("FAKE_CODEX_RESUME_RESPONSES") {
                    serde_json::from_str::<Value>(&raw)?
                        .get(&thread_id)
                        .expect("explicit resume response missing requested fixture root")
                        .clone()
                } else {
                    std::env::var("FAKE_CODEX_RESUME_RESPONSE")
                        .ok()
                        .map(|raw| {
                            serde_json::from_str::<Value>(&raw)
                                .expect("FAKE_CODEX_RESUME_RESPONSE: invalid JSON")
                        })
                        .unwrap_or_else(|| json!({}))
                };
                if let Ok(script) = std::env::var("FAKE_CODEX_RESUME_SCRIPT") {
                    for note in serde_json::from_str::<Vec<Value>>(&script)? {
                        let _ = out_tx.send(note.to_string());
                    }
                }
                if std::env::var("FAKE_CODEX_RESUME_GATE_THREAD")
                    .ok()
                    .as_deref()
                    == Some(&thread_id)
                {
                    let entered = std::env::var("FAKE_CODEX_RESUME_ENTERED")?;
                    let release = std::env::var("FAKE_CODEX_RESUME_RELEASE")?;
                    std::fs::write(entered, b"entered")?;
                    while !std::path::Path::new(&release).exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                if let Some(delay_ms) = std::env::var("FAKE_CODEX_RESUME_DELAY_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let _ = out_tx.send(response_frame(&id, resume_result));
                if std::env::var("FAKE_CODEX_RESUME_GATE_THREAD")
                    .ok()
                    .as_deref()
                    == Some(&thread_id)
                {
                    if let Ok(replied) = std::env::var("FAKE_CODEX_RESUME_REPLIED") {
                        std::fs::write(replied, b"reply-attempted")?;
                    }
                }
            }
            "turn/start" => {
                native_fixture_journal("input", req["params"]["threadId"].as_str().unwrap_or(""));
                if let (Ok(entered), Ok(release)) = (
                    std::env::var("FAKE_CODEX_TURN_ENTERED"),
                    std::env::var("FAKE_CODEX_TURN_RELEASE"),
                ) {
                    std::fs::write(entered, b"entered")?;
                    while !std::path::Path::new(&release).exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                // Get the threadId from the request params.
                let thread_id = req
                    .get("params")
                    .and_then(|p| p.get("threadId"))
                    .and_then(Value::as_str)
                    .unwrap_or("fake-thread")
                    .to_string();
                if let Ok(log_path) = std::env::var("FAKE_CODEX_TURN_START_CONFIG_LOG") {
                    let effective = {
                        let table = threads.lock().await;
                        table.loaded.get(&thread_id).cloned().flatten()
                    };
                    if let Ok(mut file) = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(log_path)
                    {
                        use std::io::Write;
                        let _ = writeln!(
                            file,
                            "{}",
                            json!({ "threadId": thread_id, "config": effective })
                        );
                    }
                }
                let turn_id = "t1";
                let reply_before_notifications =
                    std::env::var_os("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS").is_some();
                let notification_delay_ms = std::env::var("FAKE_CODEX_NOTIFICATION_DELAY_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(0);

                if reply_before_notifications {
                    let _ = out_tx.send(response_frame(&id, json!({"turn": {"id": turn_id}})));
                    if std::env::var_os("FAKE_CODEX_TRACE_TURN").is_some() {
                        eprintln!(
                            "fake-trace {:?} accepted; delay={notification_delay_ms}",
                            std::time::SystemTime::now()
                        );
                    }
                    if let Some(entered) = std::env::var_os("FAKE_CODEX_NOTIFICATION_ENTERED") {
                        let release = std::env::var_os("FAKE_CODEX_NOTIFICATION_RELEASE")
                            .ok_or("notification gate requires a release path")?;
                        std::fs::write(entered, b"entered")?;
                        tokio::time::timeout(Duration::from_secs(30), async {
                            let mut poll = tokio::time::interval(Duration::from_millis(5));
                            while !std::path::Path::new(&release).exists() {
                                poll.tick().await;
                            }
                        })
                        .await
                        .map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "post-reply notification gate was not released",
                            )
                        })?;
                    }
                    if notification_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(notification_delay_ms)).await;
                    }
                }

                // Broadcast scripted notifications to ALL subscribers for this thread.
                {
                    let reg = registry.lock().await;
                    let subs: Vec<_> = reg.iter().filter(|s| s.thread_id == thread_id).collect();
                    if std::env::var_os("FAKE_CODEX_TRACE_TURN").is_some() {
                        eprintln!(
                            "fake-trace {:?} broadcast subscribers={} entries={}",
                            std::time::SystemTime::now(),
                            subs.len(),
                            script.len()
                        );
                    }

                    // Opt-in native acceptance receipt for an ACTUAL turn/start request. Opening,
                    // resuming or probing this fixture never emits a user item or writes a rollout.
                    // Existing scripts retain their exact behavior unless explicitly enabled.
                    if std::env::var("FAKE_CODEX_NATIVE_INPUT_RECEIPT").as_deref() == Ok("1") {
                        let input = req["params"]["input"].clone();
                        append_rollout_user_message(&thread_id, &input_parts_text(Some(&input)));
                        let started = notification_frame(
                            "turn/started",
                            &json!({
                                "threadId":thread_id, "turn":{"id":turn_id}
                            }),
                        );
                        let receipt = notification_frame(
                            "item/completed",
                            &json!({
                                "threadId":thread_id, "turnId":turn_id,
                                "item":{"id":"t636-native-user", "type":"userMessage", "content":input}
                            }),
                        );
                        for sub in &subs {
                            let _ = sub.tx.send(started.clone());
                            let _ = sub.tx.send(receipt.clone());
                        }
                    }
                    let script = thread_script_for(&thread_id).unwrap_or_else(|| (*script).clone());
                    for entry in script.iter() {
                        let m = entry
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown");
                        // Replace THREAD_ID placeholder with actual thread_id.
                        let mut p = entry.get("params").cloned().unwrap_or(json!({}));
                        if let Some(obj) = p.as_object_mut() {
                            for v in obj.values_mut() {
                                if v.as_str() == Some("THREAD_ID") {
                                    *v = Value::String(thread_id.clone());
                                }
                            }
                        }
                        if m == "item/completed"
                            && p.get("item")
                                .and_then(|item| item.get("type"))
                                .and_then(Value::as_str)
                                == Some("userMessage")
                        {
                            let msg =
                                input_parts_text(p.get("item").and_then(|i| i.get("content")));
                            append_rollout_user_message(&thread_id, &msg);
                        }
                        if m == "turn/completed" {
                            native_fixture_journal("completed", &thread_id);
                        }
                        let frame = notification_frame(m, &p);
                        for sub in &subs {
                            let _ = sub.tx.send(frame.clone());
                        }
                    }
                }

                // Reply only on the originating connection.
                if !reply_before_notifications {
                    let _ = out_tx.send(response_frame(&id, json!({"turn": {"id": turn_id}})));
                }
            }
            "turn/steer" => {
                native_fixture_journal("input", req["params"]["threadId"].as_str().unwrap_or(""));
                steer_calls += 1;
                let expected_turn_id = req
                    .get("params")
                    .and_then(|p| p.get("expectedTurnId"))
                    .and_then(Value::as_str)
                    .unwrap_or("t1");
                match std::env::var("FAKE_CODEX_STEER_MODE").as_deref() {
                    Ok("missing") => {
                        let _ = out_tx.send(error_frame(&id, "no active turn to steer", None));
                    }
                    Ok("mismatch_once") if steer_calls == 1 => {
                        let _ = out_tx.send(error_frame(
                            &id,
                            &format!("expected active turn id `{expected_turn_id}` but found `t2`"),
                            None,
                        ));
                    }
                    Ok("non_steerable") => {
                        let _ = out_tx.send(error_frame(
                            &id,
                            "cannot steer a review turn",
                            Some(json!({
                                "message": "cannot steer a review turn",
                                "codexErrorInfo": {
                                    "activeTurnNotSteerable": { "turnKind": "review" }
                                }
                            })),
                        ));
                    }
                    _ => {
                        let turn_id = if std::env::var("FAKE_CODEX_STEER_MODE").as_deref()
                            == Ok("mismatch_once")
                        {
                            "t2"
                        } else {
                            expected_turn_id
                        };
                        let _ = out_tx.send(response_frame(&id, json!({"turnId": turn_id})));
                        if let Ok(gate) = std::env::var("FAKE_CODEX_STEER_CONSUME_GATE") {
                            let thread_id = req["params"]["threadId"].as_str().unwrap();
                            let subscribers = registry.lock().await;
                            let targets: Vec<_> = subscribers
                                .iter()
                                .filter(|sub| sub.thread_id == thread_id)
                                .map(|sub| sub.tx.clone())
                                .collect();
                            drop(subscribers);
                            // Native acknowledgement precedes input consumption. An unrelated
                            // active-turn notification must not claim delivery of the new input.
                            let busy = notification_frame(
                                "item/agentMessage/delta",
                                &json!({
                                    "threadId": thread_id, "turnId": turn_id,
                                    "itemId": "busy-output", "delta": "still working before input"
                                }),
                            );
                            for tx in &targets {
                                let _ = tx.send(busy.clone());
                            }
                            // File creation/truncation precedes command publication. Never
                            // turn an empty/partial write into a fabricated native receipt.
                            let action = loop {
                                match std::fs::read(&gate) {
                                    Ok(bytes) => {
                                        if let Some(action) = steer_gate_action(&bytes) {
                                            break action;
                                        }
                                    }
                                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                                    Err(error) => return Err(error.into()),
                                }
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            };
                            let receipt = if action == SteerGateAction::Abort {
                                notification_frame(
                                    "turn/completed",
                                    &json!({
                                        "threadId": thread_id,
                                        "turn": {"id": turn_id, "status": "interrupted"}
                                    }),
                                )
                            } else {
                                let msg = input_parts_text(
                                    req.get("params").and_then(|p| p.get("input")),
                                );
                                append_rollout_user_message(thread_id, &msg);
                                notification_frame(
                                    "item/completed",
                                    &json!({
                                        "threadId": thread_id, "turnId": turn_id,
                                        "item": {"id": format!("steer-input-{steer_calls}"),
                                            "type": "userMessage", "content": req["params"]["input"]}
                                    }),
                                )
                            };
                            for tx in &targets {
                                let _ = tx.send(receipt.clone());
                            }
                        }
                    }
                }
            }
            "turn/interrupt" => {
                if std::env::var_os("FAKE_CODEX_INTERRUPT_ERROR").is_some() {
                    let _ = out_tx.send(error_frame(
                        &id,
                        "simulated native turn/interrupt refusal",
                        None,
                    ));
                    continue;
                }
                let thread_id = req
                    .get("params")
                    .and_then(|p| p.get("threadId"))
                    .and_then(Value::as_str)
                    .unwrap_or("fake-thread")
                    .to_string();
                let turn_id = req
                    .get("params")
                    .and_then(|p| p.get("turnId"))
                    .and_then(Value::as_str)
                    .unwrap_or("t1")
                    .to_string();
                let _ = out_tx.send(response_frame(&id, json!({})));
                // The ACK above is only acceptance. Hold the independent native terminal so
                // tests can prove the owner remains until actual settlement.
                if let (Ok(entered), Ok(release)) = (
                    std::env::var("FAKE_CODEX_INTERRUPT_ENTERED"),
                    std::env::var("FAKE_CODEX_INTERRUPT_RELEASE"),
                ) {
                    std::fs::write(entered, b"entered")?;
                    while !std::path::Path::new(&release).exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                if std::env::var_os("FAKE_CODEX_INTERRUPT_NO_SETTLE").is_none() {
                    let reg = registry.lock().await;
                    let completed = notification_frame(
                        "turn/completed",
                        &json!({
                            "threadId": thread_id,
                            "turn": { "id": turn_id, "status": "interrupted" }
                        }),
                    );
                    for sub in reg.iter().filter(|s| s.thread_id == thread_id) {
                        let _ = sub.tx.send(completed.clone());
                    }
                }
            }
            _ => {
                let _ = out_tx.send(response_frame(&id, json!({})));
            }
        }
    }

    // Detach this connection from the subscriber registry before dropping `out_tx` so
    // `writer_task` drains pending frames, exits, and actually closes the socket.
    registry
        .lock()
        .await
        .retain(|sub| !sub.tx.same_channel(&out_tx));
    // Close the outbound channel so the writer task exits.
    drop(out_tx);
    let _ = writer_task.await;
    Ok(())
}

// Optional native-process controls for isolated T-636 qualification. These never issue a model
// request: unavailable means a fixture process refuses to open, not provider allowance truth.
fn native_fixture_journal(phase: &str, thread_id: &str) {
    let Ok(path) = std::env::var("FAKE_CODEX_NATIVE_JOURNAL") else {
        return;
    };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        use std::io::Write;
        let _ = writeln!(
            file,
            "{}",
            json!({"harness":"codex", "phase":phase,
            "nativeId":thread_id, "pid":std::process::id()})
        );
    }
}

fn install_native_fixture_controls() {
    let Ok(raw) = std::env::var("FAKE_CODEX_NATIVE_CONTROL_DIR") else {
        return;
    };
    let control = std::path::PathBuf::from(raw);
    std::fs::create_dir_all(&control).unwrap();
    if control.join("unavailable").exists() {
        native_fixture_journal("unavailable-open", "");
        std::process::exit(42);
    }
    std::thread::spawn(move || loop {
        if let Ok(reason) = std::fs::read_to_string(control.join("self-exit")) {
            let _ = std::fs::remove_file(control.join("self-exit"));
            native_fixture_journal(reason.trim(), "");
            std::process::exit(if reason.trim() == "simulated-quota" {
                42
            } else {
                0
            });
        }
        std::thread::sleep(Duration::from_millis(25));
    });
}

#[tokio::main]
pub(super) async fn run() {
    install_native_fixture_controls();
    if let (Ok(entered), Ok(release)) = (
        std::env::var("FAKE_CODEX_START_ENTERED"),
        std::env::var("FAKE_CODEX_START_RELEASE"),
    ) {
        std::fs::write(entered, b"parked").unwrap();
        while !std::path::Path::new(&release).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    #[cfg(unix)]
    if let (Ok(entered), Ok(release)) = (
        std::env::var("FAKE_CODEX_TERM_ENTERED"),
        std::env::var("FAKE_CODEX_TERM_RELEASE"),
    ) {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::spawn(async move {
            term.recv().await;
            let _ = std::fs::write(entered, b"retiring");
            while !std::path::Path::new(&release).exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            std::process::exit(0);
        });
    }
    if let Ok(path) = std::env::var("FAKE_CODEX_CWD_PROBE") {
        if let Ok(cwd) = std::env::current_dir() {
            let _ = std::fs::write(path, cwd.to_string_lossy().as_bytes());
        }
    }
    if let Ok(path) = std::env::var("FAKE_CODEX_ARGV_PROBE") {
        let argv: Vec<String> = std::env::args().collect();
        let _ = std::fs::write(path, serde_json::to_string(&argv).unwrap_or_default());
    }
    if let Ok(path) = std::env::var("FAKE_CODEX_ENV_PROBE") {
        let env: std::collections::BTreeMap<String, String> = std::env::vars().collect();
        let _ = std::fs::write(path, serde_json::to_string(&env).unwrap_or_default());
    }

    #[cfg(unix)]
    let listener = {
        let sock_path: String = std::env::args()
            .rev()
            .find(|arg| arg.starts_with("unix://"))
            .expect("Usage: fake_codex_app_server app-server --listen unix://<sock>")
            .strip_prefix("unix://")
            .unwrap()
            .to_owned();
        let _ = std::fs::remove_file(&sock_path);
        UnixListener::bind(&sock_path).expect("failed to bind UnixListener")
    };

    #[cfg(windows)]
    let listener = {
        let address = std::env::args()
            .rev()
            .find_map(|arg| arg.strip_prefix("ws://").map(str::to_owned))
            .expect("Usage: fake_codex_app_server app-server --listen ws://<address>")
            .parse::<std::net::SocketAddr>()
            .expect("invalid loopback WebSocket listen address");
        assert!(address.ip().is_loopback(), "fake server must bind loopback");
        let listener = TcpListener::bind(address)
            .await
            .expect("failed to bind loopback TcpListener");
        let address = listener.local_addr().expect("read loopback listen address");
        eprintln!("Codex app-server listening on ws://{address}");
        listener
    };

    // Load the notification script once — shared across all connections.
    let script = Arc::new(load_script());

    // Process-global subscriber registry and loaded-thread table.
    let registry: Registry = Arc::new(Mutex::new(Vec::new()));
    let threads: SharedThreadTable = Arc::new(Mutex::new(ThreadTable::default()));

    if let Ok(trigger_path) = std::env::var("FAKE_CODEX_COMPLETE_ACTIVE_FILE") {
        let reg = Arc::clone(&registry);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                if let Ok(raw) = std::fs::read_to_string(&trigger_path) {
                    let _ = std::fs::remove_file(&trigger_path);
                    if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                        let thread_id = v
                            .get("threadId")
                            .and_then(Value::as_str)
                            .unwrap_or("fake-thread")
                            .to_string();
                        let turn_id = v
                            .get("turnId")
                            .and_then(Value::as_str)
                            .unwrap_or("turn-live")
                            .to_string();
                        let frame = notification_frame(
                            "turn/completed",
                            &json!({
                                "threadId": thread_id,
                                "turn": { "id": turn_id, "status": "completed" }
                            }),
                        );
                        let subscribers = reg.lock().await;
                        for sub in subscribers.iter().filter(|s| s.thread_id == thread_id) {
                            let _ = sub.tx.send(frame.clone());
                        }
                    }
                }
            }
        });
    }

    loop {
        let (stream, _addr) = listener.accept().await.expect("accept failed");

        let script = Arc::clone(&script);
        let registry = Arc::clone(&registry);
        let threads = Arc::clone(&threads);
        tokio::spawn(async move {
            let _ = handle_conn(stream, script, registry, threads).await;
        });
    }
}

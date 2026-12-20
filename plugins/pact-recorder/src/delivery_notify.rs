// SPDX-License-Identifier: Apache-2.0
//! Non-blocking daemon IPC notifier for committed PACT `user_input` records (T-1456).

use serde_json::{Value, json};
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MAX_QUEUE_SIZE: usize = 256;
const SOCKET_TIMEOUT_MS: u64 = 500;
const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

pub fn default_daemon_endpoint_path() -> PathBuf {
    if let Ok(explicit) = std::env::var("NEXUS_DAEMON_IPC_ENDPOINT") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(nexus_home) = std::env::var("NEXUS_HOME") {
        let trimmed = nexus_home.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("daemon-ipc-endpoint.json");
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    PathBuf::from(home)
        .join(".nexus")
        .join("daemon-ipc-endpoint.json")
}

fn load_daemon_endpoint(path: &Path) -> Option<(String, String)> {
    let raw = std::fs::read_to_string(path).ok()?;
    let parsed: Value = serde_json::from_str(&raw).ok()?;
    let sock = parsed.get("path")?.as_str()?.trim();
    let token = parsed.get("token")?.as_str()?.trim();
    if sock.is_empty() || token.is_empty() {
        return None;
    }
    Some((sock.to_string(), token.to_string()))
}

fn encode_daemon_ipc_request(token: &str, event: &Value) -> Option<Vec<u8>> {
    let req = json!({
        "version": 1,
        "token": token,
        "requestId": format!("pact-{}", uuid::Uuid::new_v4().simple()),
        "caller": {
            "name": "pact-recorder",
            "project": "default",
            "kind": "human",
            "locality": "local",
            "sessionId": "local-operator",
            "access": "local-operator",
            "tier": "admin",
        },
        "call": {
            "mode": "query",
            "method": "proxy.event",
            "params": event,
        }
    });
    let payload = serde_json::to_vec(&req).ok()?;
    if payload.len() > MAX_FRAME_LEN {
        return None;
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Some(frame)
}

fn send_event(endpoint_path: &Path, event: &Value) {
    let Some((sock_path, token)) = load_daemon_endpoint(endpoint_path) else {
        return;
    };
    let Some(frame) = encode_daemon_ipc_request(&token, event) else {
        return;
    };
    let Ok(mut stream) = UnixStream::connect(&sock_path) else {
        return;
    };
    let _ = stream.set_write_timeout(Some(Duration::from_millis(SOCKET_TIMEOUT_MS)));
    let _ = stream.write_all(&frame);
    let _ = stream.shutdown(std::net::Shutdown::Write);
}

pub fn extract_user_input_notifications(binding: &Value, events: &[Value]) -> Vec<Value> {
    let Some(agent_id) = binding
        .get("agentId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Vec::new();
    };
    let Some(session_id) = binding
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Vec::new();
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut out = Vec::new();
    for ev in events {
        let Some(doc) = ev.get("document").and_then(Value::as_object) else {
            continue;
        };
        if doc.get("kind").and_then(Value::as_str) != Some("user_input") {
            continue;
        }
        let Some(data) = doc.get("data").and_then(Value::as_object) else {
            continue;
        };
        let Some(client_message_id) = data
            .get("clientMessageId")
            .or_else(|| data.get("client_message_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let trace_id = data
            .get("traceId")
            .or_else(|| data.get("trace_id"))
            .or_else(|| ev.get("traceId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mut payload = serde_json::Map::new();
        payload.insert("kind".to_string(), json!("pact_recorded"));
        payload.insert("tier".to_string(), json!("pact"));
        payload.insert("agentId".to_string(), json!(agent_id));
        payload.insert("sessionId".to_string(), json!(session_id));
        payload.insert("clientMessageId".to_string(), json!(client_message_id));
        if let Some(tid) = trace_id {
            payload.insert("traceId".to_string(), json!(tid));
        }
        payload.insert("ts".to_string(), json!(now_ms));
        out.push(Value::Object(payload));
    }
    out
}

pub struct PactDeliveryNotifier {
    tx: Option<SyncSender<Value>>,
    handle: Option<JoinHandle<()>>,
}

impl PactDeliveryNotifier {
    pub fn start() -> Self {
        let endpoint_path = default_daemon_endpoint_path();
        let (tx, rx) = mpsc::sync_channel::<Value>(MAX_QUEUE_SIZE);
        let handle = thread::Builder::new()
            .name("pact-delivery-notify".to_string())
            .spawn(move || {
                while let Ok(ev) = rx.recv() {
                    send_event(&endpoint_path, &ev);
                }
            })
            .ok();
        Self {
            tx: Some(tx),
            handle,
        }
    }

    pub fn notify(&self, event: Value) {
        if let Some(tx) = &self.tx {
            // Best-effort non-blocking send; never block PACT recording.
            let _ = tx.try_send(event);
        }
    }
}

impl Drop for PactDeliveryNotifier {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

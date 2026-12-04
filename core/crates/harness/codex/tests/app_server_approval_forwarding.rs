#![cfg(unix)]

//! T-473: headed Codex app-server approvals reach the operator's decision port instead of being
//! auto-accepted.
//!
//! Each test drives the real forwarder against an in-process fake app-server that emits native
//! `item/*/requestApproval` server requests, and a scripted [`HookDecisionPort`] standing in for
//! the daemon broker that relays `session/request_permission` to Lens.
//!
//! Wire shapes are pinned to the `codex 0.172.0` app-server schema
//! (`codex app-server generate-json-schema`):
//! - command / file-change responses: `{ decision: "accept" | "acceptForSession" | "decline" | ... }`
//! - permissions response: `{ permissions: GrantedPermissionProfile, scope?: "turn" | "session" }`
//! - `serverRequest/resolved { requestId, threadId }`: the request was answered elsewhere.
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_approval_forwarding`

use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_harness_codex::app_server::spawn_codex_forwarder;
use nexus_harness_codex::{BrokeredApprovals, CodexTurnTracker};
use nexus_harness_core::{
    DecisionCancelReason, HarnessMode, HookDecisionPort, HookPortError, PermissionDecisionOutcome,
    PermissionOptionKindSpec, PermissionRequestRecord,
};
use serde_json::{json, Value};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, Notify};
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

const MAX_WS_MESSAGE_SIZE: usize = 128 << 20;
const THREAD: &str = "fake-thread";

fn ws_cfg() -> WebSocketConfig {
    WebSocketConfig {
        max_frame_size: Some(MAX_WS_MESSAGE_SIZE),
        max_message_size: Some(MAX_WS_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    }
}

fn tmp_sock(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "nexus-t473-{}-{}-{}.sock",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ))
}

/// Event sink that forwards every emitted event to a channel.
struct ChannelSink(mpsc::UnboundedSender<WsEvent>);

#[async_trait]
impl EventSink for ChannelSink {
    async fn emit(&self, e: WsEvent) {
        let _ = self.0.send(e);
    }
}

/// Handle to the fake app-server: push server frames, read client responses.
struct FakeServer {
    push: mpsc::UnboundedSender<Value>,
    responses: mpsc::UnboundedReceiver<Value>,
}

/// Fake app-server: answers `initialize` / `thread/start`, then forwards frames pushed by the test
/// and reports every client response (frames without a `method`).
fn spawn_fake_server(sock_path: std::path::PathBuf) -> FakeServer {
    let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Value>();
    let (resp_tx, resp_rx) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).expect("bind");
        let (stream, _) = listener.accept().await.expect("accept");
        let ws = accept_async_with_config(stream, Some(ws_cfg()))
            .await
            .expect("ws handshake");
        let (mut sink, mut stream) = ws.split();
        loop {
            tokio::select! {
                pushed = push_rx.recv() => {
                    let Some(frame) = pushed else { break };
                    let _ = sink.send(Message::Text(frame.to_string().into())).await;
                }
                incoming = stream.next() => {
                    let Some(Ok(Message::Text(text))) = incoming else { break };
                    let Ok(frame) = serde_json::from_str::<Value>(&text) else { continue };
                    let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
                    if method.is_empty() {
                        let _ = resp_tx.send(frame);
                        continue;
                    }
                    if let Some(id) = frame.get("id").cloned() {
                        let result = if method == "thread/start" {
                            json!({ "thread": { "id": THREAD, "sessionId": THREAD } })
                        } else {
                            json!({})
                        };
                        let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                        let _ = sink.send(Message::Text(reply.to_string().into())).await;
                    }
                }
            }
        }
    });
    FakeServer {
        push: push_tx,
        responses: resp_rx,
    }
}

async fn wait_for_socket(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "socket {path:?} never appeared"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// What the scripted port does with the next request.
#[derive(Clone)]
enum Script {
    Select(&'static str),
    Cancel,
    Fail,
    /// Wait until released, then select the option.
    Hold(Arc<Notify>, &'static str),
}

#[derive(Default)]
struct PortLog {
    requests: Vec<PermissionRequestRecord>,
    dismissed: Vec<String>,
    retired: Vec<String>,
}

struct ScriptedPort {
    script: Script,
    log: Arc<StdMutex<PortLog>>,
    seen: mpsc::UnboundedSender<PermissionRequestRecord>,
}

#[async_trait]
impl HookDecisionPort for ScriptedPort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.log.lock().unwrap().requests.push(request.clone());
        let _ = self.seen.send(request);
        match &self.script {
            Script::Select(option) => Ok(PermissionDecisionOutcome::Selected {
                option_id: (*option).into(),
                answered_by: "lens".into(),
            }),
            Script::Cancel => Ok(PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Refused,
                answered_by: "lens".into(),
            }),
            Script::Fail => Err(HookPortError::DecisionTimeout { deadline_ms: 1 }),
            Script::Hold(release, option) => {
                release.notified().await;
                Ok(PermissionDecisionOutcome::Selected {
                    option_id: (*option).into(),
                    answered_by: "lens".into(),
                })
            }
        }
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.log
            .lock()
            .unwrap()
            .dismissed
            .push(request_id.to_string());
        true
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.log
            .lock()
            .unwrap()
            .retired
            .push(request_id.to_string());
        true
    }
}

struct Harness {
    server: FakeServer,
    events: mpsc::UnboundedReceiver<WsEvent>,
    log: Arc<StdMutex<PortLog>>,
    seen: mpsc::UnboundedReceiver<PermissionRequestRecord>,
    _fwd: tokio::task::JoinHandle<()>,
    sock: std::path::PathBuf,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.sock);
    }
}

/// Start the fake server, connect a client, start the bound thread and spawn the forwarder with
/// `BrokeredApprovals` over `script` (or no port at all when `script` is `None`).
async fn start(tag: &str, script: Option<Script>) -> Harness {
    let sock = tmp_sock(tag);
    let server = spawn_fake_server(sock.clone());
    wait_for_socket(&sock).await;
    let client = nexus_harness_codex::CodexAppServerClient::connect(&sock, "nexus-test")
        .await
        .expect("connect");
    client.thread_start().await.expect("thread_start");

    let log = Arc::new(StdMutex::new(PortLog::default()));
    let (seen_tx, seen_rx) = mpsc::unbounded_channel();
    let port = script.map(|script| {
        Arc::new(ScriptedPort {
            script,
            log: log.clone(),
            seen: seen_tx,
        }) as Arc<dyn HookDecisionPort>
    });
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let fwd = spawn_codex_forwarder(
        SessionId("s_codex".into()),
        Arc::new(client),
        Arc::new(ChannelSink(ev_tx)),
        Arc::new(BrokeredApprovals::new(port)),
        CodexTurnTracker::default(),
    );
    Harness {
        server,
        events: ev_rx,
        log,
        seen: seen_rx,
        _fwd: fwd,
        sock,
    }
}

fn cmd_request(id: u64, thread: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "item/commandExecution/requestApproval",
        "params": {
            "threadId": thread,
            "turnId": "turn-1",
            "itemId": "item-cmd",
            "startedAtMs": 1,
            "command": "rm -rf build",
            "cwd": "/work"
        }
    })
}

fn file_request(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "item/fileChange/requestApproval",
        "params": {
            "threadId": THREAD,
            "turnId": "turn-1",
            "itemId": "item-file",
            "startedAtMs": 1,
            "reason": "edit src/main.rs"
        }
    })
}

fn permissions_request(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "item/permissions/requestApproval",
        "params": {
            "threadId": THREAD,
            "turnId": "turn-1",
            "itemId": "item-perm",
            "startedAtMs": 1,
            "cwd": "/work",
            "reason": "needs network",
            "permissions": { "network": { "enabled": true } }
        }
    })
}

async fn next_response(h: &mut Harness) -> Value {
    tokio::time::timeout(Duration::from_secs(3), h.server.responses.recv())
        .await
        .expect("timed out waiting for a client response")
        .expect("fake server closed")
}

async fn no_response_within(h: &mut Harness, wait: Duration) {
    if let Ok(Some(frame)) = tokio::time::timeout(wait, h.server.responses.recv()).await {
        panic!("expected no response to codex, got {frame}");
    }
}

#[tokio::test]
async fn command_approval_is_offered_to_the_decision_port_and_its_answer_is_sent() {
    let mut h = start("cmd-accept", Some(Script::Select("allow_once"))).await;
    h.server.push.send(cmd_request(41, THREAD)).unwrap();

    let response = next_response(&mut h).await;
    assert_eq!(response["id"], json!(41));
    assert_eq!(response["result"], json!({ "decision": "accept" }));

    let log = h.log.lock().unwrap();
    assert_eq!(
        log.requests.len(),
        1,
        "exactly one offer per native request"
    );
    let req = &log.requests[0];
    assert_eq!(req.session_id, "s_codex");
    assert_eq!(req.runtime_id, "s_codex");
    assert_eq!(req.harness, "codex");
    assert_eq!(req.mode, HarnessMode::AppServer);
    assert_eq!(req.tool_call_id, "item-cmd");
    let title = req.tool_title.clone().unwrap_or_default();
    assert!(
        title.contains("rm -rf build"),
        "title names the command: {title}"
    );
    let kinds: Vec<_> = req.options.iter().map(|o| o.kind).collect();
    assert!(kinds.contains(&PermissionOptionKindSpec::AllowOnce));
    assert!(kinds.contains(&PermissionOptionKindSpec::AllowAlways));
    assert!(kinds.contains(&PermissionOptionKindSpec::RejectOnce));
}

#[tokio::test]
async fn command_approval_rejected_by_operator_declines() {
    let mut h = start("cmd-reject", Some(Script::Select("reject_once"))).await;
    h.server.push.send(cmd_request(42, THREAD)).unwrap();
    let response = next_response(&mut h).await;
    assert_eq!(response["result"], json!({ "decision": "decline" }));
}

#[tokio::test]
async fn cancelled_or_failed_decisions_fail_closed() {
    let mut h = start("cmd-cancel", Some(Script::Cancel)).await;
    h.server.push.send(cmd_request(43, THREAD)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "decline" })
    );

    let mut h = start("cmd-fail", Some(Script::Fail)).await;
    h.server.push.send(cmd_request(44, THREAD)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "decline" })
    );
}

#[tokio::test]
async fn no_decision_port_declines_every_approval_kind() {
    let mut h = start("no-port", None).await;
    h.server.push.send(cmd_request(1, THREAD)).unwrap();
    h.server.push.send(file_request(2)).unwrap();
    h.server.push.send(permissions_request(3)).unwrap();
    let mut by_id = std::collections::HashMap::new();
    for _ in 0..3 {
        let r = next_response(&mut h).await;
        by_id.insert(r["id"].as_u64().unwrap(), r["result"].clone());
    }
    assert_eq!(by_id[&1], json!({ "decision": "decline" }));
    assert_eq!(by_id[&2], json!({ "decision": "decline" }));
    assert_eq!(by_id[&3], json!({ "permissions": {} }));
}

#[tokio::test]
async fn file_change_allow_always_accepts_for_session() {
    let mut h = start("file-always", Some(Script::Select("allow_always"))).await;
    h.server.push.send(file_request(50)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "acceptForSession" })
    );
}

#[tokio::test]
async fn permissions_grant_exactly_what_was_requested_and_reject_grants_nothing() {
    let mut h = start("perm-allow", Some(Script::Select("allow_once"))).await;
    h.server.push.send(permissions_request(60)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "permissions": { "network": { "enabled": true } }, "scope": "turn" })
    );

    let mut h = start("perm-reject", Some(Script::Select("reject_once"))).await;
    h.server.push.send(permissions_request(61)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "permissions": {} })
    );
}

#[tokio::test]
async fn child_or_unowned_thread_request_never_reaches_parent_authority() {
    let mut h = start("child", Some(Script::Select("allow_once"))).await;
    h.server.push.send(cmd_request(70, "child-thread")).unwrap();
    let mut missing = cmd_request(71, THREAD);
    missing["params"]
        .as_object_mut()
        .unwrap()
        .remove("threadId");
    h.server.push.send(missing).unwrap();

    let mut by_id = std::collections::HashMap::new();
    for _ in 0..2 {
        let r = next_response(&mut h).await;
        by_id.insert(r["id"].as_u64().unwrap(), r["result"].clone());
    }
    assert_eq!(by_id[&70], json!({ "decision": "decline" }));
    assert_eq!(by_id[&71], json!({ "decision": "decline" }));
    assert!(
        h.log.lock().unwrap().requests.is_empty(),
        "a foreign or unowned request must not open a parent offer"
    );
}

#[tokio::test]
async fn waiting_for_an_operator_does_not_block_the_notification_reader() {
    let release = Arc::new(Notify::new());
    let mut h = start(
        "nonblocking",
        Some(Script::Hold(release.clone(), "allow_once")),
    )
    .await;
    h.server.push.send(cmd_request(80, THREAD)).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), h.seen.recv())
        .await
        .expect("offer opened");

    // While the operator decides, ordinary notifications keep flowing.
    h.server
        .push
        .send(json!({
            "jsonrpc": "2.0",
            "method": "item/agentMessage/delta",
            "params": { "threadId": THREAD, "turnId": "turn-1", "itemId": "m1", "delta": "still streaming" }
        }))
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(3), h.events.recv())
        .await
        .expect("reader blocked behind the pending approval")
        .expect("sink closed");
    let _ = ev;
    no_response_within(&mut h, Duration::from_millis(100)).await;

    release.notify_one();
    let response = next_response(&mut h).await;
    assert_eq!(response["id"], json!(80));
    assert_eq!(response["result"], json!({ "decision": "accept" }));
}

#[tokio::test]
async fn answered_in_the_tui_first_dismisses_the_offer_and_sends_nothing() {
    let release = Arc::new(Notify::new());
    let mut h = start(
        "tui-first",
        Some(Script::Hold(release.clone(), "allow_once")),
    )
    .await;
    h.server.push.send(cmd_request(90, THREAD)).unwrap();
    let offered = tokio::time::timeout(Duration::from_secs(3), h.seen.recv())
        .await
        .expect("offer opened")
        .expect("port dropped");

    h.server
        .push
        .send(json!({
            "jsonrpc": "2.0",
            "method": "serverRequest/resolved",
            "params": { "threadId": THREAD, "requestId": 90 }
        }))
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while h.log.lock().unwrap().dismissed.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "offer was not dismissed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(h.log.lock().unwrap().dismissed, vec![offered.request_id]);

    // A late operator answer must not write a second response for a settled native request.
    release.notify_one();
    no_response_within(&mut h, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn permission_offer_shows_every_requested_grant() {
    let mut h = start("perm-detail", Some(Script::Select("allow_once"))).await;
    let mut req = permissions_request(62);
    req["params"]["permissions"] = json!({
        "fileSystem": { "write": ["/secret/area", "/other/place"], "read": ["/etc/hosts"] },
        "network": { "enabled": true }
    });
    h.server.push.send(req).unwrap();
    let response = next_response(&mut h).await;
    let title = h.log.lock().unwrap().requests[0]
        .tool_title
        .clone()
        .unwrap_or_default();
    for shown in ["/secret/area", "/other/place", "/etc/hosts", "network"] {
        assert!(
            title.contains(shown),
            "{shown} missing from the Lens title: {title}"
        );
    }
    assert_eq!(
        response["result"]["permissions"]["fileSystem"]["write"],
        json!(["/secret/area", "/other/place"])
    );
}

#[tokio::test]
async fn oversized_permission_request_offers_deny_only_and_grants_nothing() {
    let mut h = start("perm-huge", Some(Script::Select("allow_once"))).await;
    let paths: Vec<String> = (0..200)
        .map(|i| format!("/very/long/path/number/{i}"))
        .collect();
    let mut req = permissions_request(63);
    req["params"]["permissions"] = json!({ "fileSystem": { "write": paths } });
    h.server.push.send(req).unwrap();
    let response = next_response(&mut h).await;
    assert_eq!(response["result"], json!({ "permissions": {} }));
    let log = h.log.lock().unwrap();
    let kinds: Vec<_> = log.requests[0].options.iter().map(|o| o.kind).collect();
    assert_eq!(kinds, vec![PermissionOptionKindSpec::RejectOnce]);
}

#[tokio::test]
async fn retired_forwarder_retires_its_open_offer_without_answering() {
    let release = Arc::new(Notify::new());
    let mut h = start("abort", Some(Script::Hold(release.clone(), "allow_once"))).await;
    h.server.push.send(cmd_request(95, THREAD)).unwrap();
    let offered = tokio::time::timeout(Duration::from_secs(3), h.seen.recv())
        .await
        .expect("offer opened")
        .expect("port dropped");

    h._fwd.abort();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while h.log.lock().unwrap().retired.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "offer was not retired"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(h.log.lock().unwrap().retired, vec![offered.request_id]);
    assert!(h.log.lock().unwrap().dismissed.is_empty());
    release.notify_one();
    no_response_within(&mut h, Duration::from_millis(300)).await;
}

fn cmd_request_offering(id: u64, offered: Value) -> Value {
    let mut req = cmd_request(id, THREAD);
    req["params"]["availableDecisions"] = offered;
    req
}

/// prism (d6e4608): honour Codex's `availableDecisions`. With the live 0.172.0 list
/// `[accept, acceptWithExecpolicyAmendment, cancel]`, no session-wide allow is offered and the
/// operator's deny maps to the offered native negative `cancel`.
#[tokio::test]
async fn only_natively_offered_decisions_are_advertised_and_sent() {
    let live = json!([
        "accept",
        { "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["ls"] } },
        "cancel"
    ]);
    let mut h = start("offered-deny", Some(Script::Select("reject_once"))).await;
    h.server
        .push
        .send(cmd_request_offering(100, live.clone()))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "cancel" })
    );
    let options: Vec<String> = h.log.lock().unwrap().requests[0]
        .options
        .iter()
        .map(|o| o.option_id.clone())
        .collect();
    assert_eq!(options, vec!["allow_once", "reject_once"]);

    // An unoffered session-wide allow is never sent, even if chosen.
    let mut h = start("offered-always", Some(Script::Select("allow_always"))).await;
    h.server
        .push
        .send(cmd_request_offering(101, live.clone()))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "cancel" })
    );

    // Fail-closed paths use the offered negative too.
    let mut h = start("offered-no-port", None).await;
    h.server.push.send(cmd_request_offering(102, live)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "cancel" })
    );
}

#[tokio::test]
async fn offered_session_allow_and_decline_are_used_when_listed() {
    let offered = json!(["accept", "acceptForSession", "decline", "cancel"]);
    let mut h = start("offered-session", Some(Script::Select("allow_always"))).await;
    h.server
        .push
        .send(cmd_request_offering(110, offered.clone()))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "acceptForSession" })
    );
    let mut h = start("offered-decline", Some(Script::Select("reject_once"))).await;
    h.server
        .push
        .send(cmd_request_offering(111, offered))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "decline" })
    );
}

#[tokio::test]
async fn no_offered_negative_means_no_native_response_is_invented() {
    let mut h = start("offered-accept-only", None).await;
    h.server
        .push
        .send(cmd_request_offering(120, json!(["accept"])))
        .unwrap();
    no_response_within(&mut h, Duration::from_millis(400)).await;
}

fn options_for(h: &Harness) -> Vec<String> {
    h.log.lock().unwrap().requests[0]
        .options
        .iter()
        .map(|o| o.option_id.clone())
        .collect()
}

/// prism (d6e4608) N1 coverage: cancel-only, amendment-only, empty and unknown lists, and a
/// direct selection of an option Codex did not offer.
#[tokio::test]
async fn offered_decision_edge_cases() {
    // Cancel only: no local allow; deny maps to cancel.
    let mut h = start("cancel-only", Some(Script::Select("reject_once"))).await;
    h.server
        .push
        .send(cmd_request_offering(130, json!(["cancel"])))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "cancel" })
    );
    assert_eq!(options_for(&h), vec!["reject_once"]);

    // Direct API selection of an unoffered allow is revalidated to the offered negative.
    let mut h = start("cancel-only-allow", Some(Script::Select("allow_once"))).await;
    h.server
        .push
        .send(cmd_request_offering(131, json!(["cancel"])))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "cancel" })
    );

    // Amendment offered without plain accept: never turned into another grant.
    let mut h = start("amend-only", Some(Script::Select("allow_once"))).await;
    h.server
        .push
        .send(cmd_request_offering(
            132,
            json!([{ "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["ls"] } }, "decline"]),
        ))
        .unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "decline" })
    );
    assert_eq!(options_for(&h), vec!["reject_once"]);

    // Empty or unknown-only lists: nothing to offer, no negative to send, no response invented.
    for (id, list) in [(133, json!([])), (134, json!(["somethingNew"]))] {
        let mut h = start("empty-list", Some(Script::Select("allow_once"))).await;
        h.server.push.send(cmd_request_offering(id, list)).unwrap();
        no_response_within(&mut h, Duration::from_millis(300)).await;
        assert!(h.log.lock().unwrap().requests.is_empty(), "no offer opened");
    }

    // Absent list (legacy): plain schema decisions.
    let mut h = start("legacy", Some(Script::Select("allow_always"))).await;
    h.server.push.send(cmd_request(135, THREAD)).unwrap();
    assert_eq!(
        next_response(&mut h).await["result"],
        json!({ "decision": "acceptForSession" })
    );
    assert_eq!(
        options_for(&h),
        vec!["allow_once", "allow_always", "reject_once"]
    );
}

/// prism (bbb45cd review): admission happens in notification order, before any answer runs, so
/// native resolutions that arrive ahead of late answer tasks are never forgotten (no bounded
/// early-resolution memory). 200 admissions, 200 resolutions, then 200 late answers.
#[tokio::test]
async fn resolutions_before_late_answers_never_open_or_write() {
    use nexus_harness_codex::ApprovalHandler;
    let log = Arc::new(StdMutex::new(PortLog::default()));
    let (seen_tx, _seen_rx) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let port = Arc::new(ScriptedPort {
        script: Script::Hold(release, "allow_once"),
        log: log.clone(),
        seen: seen_tx,
    }) as Arc<dyn HookDecisionPort>;
    let handler = Arc::new(BrokeredApprovals::new(Some(port)));
    let session = SessionId("s_codex".into());
    let method = "item/commandExecution/requestApproval";
    for i in 0..200u64 {
        handler.admit(&session, &json!(i), method);
    }
    for i in 0..200u64 {
        handler.resolved_elsewhere(&session, &json!(i));
    }
    for i in 0..200u64 {
        let native = handler
            .answer(
                &session,
                &json!(i),
                method,
                &cmd_request(i, THREAD)["params"],
            )
            .await;
        assert_eq!(
            native, None,
            "request {i}: no native write after its resolution"
        );
    }
    assert!(
        log.lock().unwrap().requests.is_empty(),
        "no offer may open for a natively resolved request"
    );
}

/// Wraps the real handler so every answer task is deferred until released, while admission and
/// resolution run as the forwarder calls them.
struct DeferredAnswers {
    inner: Arc<BrokeredApprovals>,
    gate: tokio::sync::watch::Receiver<bool>,
    resolved: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl nexus_harness_codex::ApprovalHandler for DeferredAnswers {
    async fn ask(&self, session: &SessionId, method: &str, params: &Value) -> Value {
        self.inner.ask(session, method, params).await
    }

    async fn answer(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Value> {
        let mut gate = self.gate.clone();
        let _ = gate.wait_for(|open| *open).await;
        self.inner.answer(session, rpc_id, method, params).await
    }

    async fn answer_with_audit(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<nexus_harness_codex::ApprovalAnswer> {
        let mut gate = self.gate.clone();
        let _ = gate.wait_for(|open| *open).await;
        self.inner
            .answer_with_audit(session, rpc_id, method, params)
            .await
    }

    fn resolved_elsewhere(&self, session: &SessionId, rpc_id: &Value) {
        self.inner.resolved_elsewhere(session, rpc_id);
        self.resolved
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    fn admit(&self, session: &SessionId, rpc_id: &Value, method: &str) {
        self.inner.admit(session, rpc_id, method);
    }
}

/// prism (HOLD 93689ed): an actual 200-request burst through the real forwarder with every answer
/// task deferred until all 200 `serverRequest/resolved` notifications were read. Zero offers
/// open and zero native responses are written.
#[tokio::test]
async fn forwarder_burst_with_deferred_answers_opens_and_writes_nothing() {
    let sock = tmp_sock("burst");
    let mut server = spawn_fake_server(sock.clone());
    wait_for_socket(&sock).await;
    let client = nexus_harness_codex::CodexAppServerClient::connect(&sock, "nexus-test")
        .await
        .expect("connect");
    client.thread_start().await.expect("thread_start");
    let log = Arc::new(StdMutex::new(PortLog::default()));
    let (seen_tx, _seen_rx) = mpsc::unbounded_channel();
    let port = Arc::new(ScriptedPort {
        script: Script::Select("allow_once"),
        log: log.clone(),
        seen: seen_tx,
    }) as Arc<dyn HookDecisionPort>;
    let (open_gate, gate) = tokio::sync::watch::channel(false);
    let handler = Arc::new(DeferredAnswers {
        inner: Arc::new(BrokeredApprovals::new(Some(port))),
        gate,
        resolved: std::sync::atomic::AtomicUsize::new(0),
    });
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let _fwd = spawn_codex_forwarder(
        SessionId("s_codex".into()),
        Arc::new(client),
        Arc::new(ChannelSink(ev_tx)),
        handler.clone(),
        CodexTurnTracker::default(),
    );
    for i in 0..200u64 {
        server.push.send(cmd_request(2000 + i, THREAD)).unwrap();
    }
    for i in 0..200u64 {
        server
            .push
            .send(json!({
                "jsonrpc": "2.0",
                "method": "serverRequest/resolved",
                "params": { "threadId": THREAD, "requestId": 2000 + i }
            }))
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handler.resolved.load(std::sync::atomic::Ordering::SeqCst) < 200 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "resolutions not all read"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Only now may the 200 deferred answer tasks run.
    open_gate.send(true).unwrap();
    if let Ok(Some(frame)) =
        tokio::time::timeout(Duration::from_millis(800), server.responses.recv()).await
    {
        panic!("no native response may be written, got {frame}");
    }
    assert!(
        log.lock().unwrap().requests.is_empty(),
        "no offer may open for a natively resolved request"
    );
    let _ = std::fs::remove_file(&sock);
}

#[tokio::test]
async fn untimed_brokered_approvals_omits_deadline_and_accepts_delayed_decision() {
    use nexus_harness_codex::ApprovalHandler;
    let log = Arc::new(StdMutex::new(PortLog::default()));
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let port = Arc::new(ScriptedPort {
        script: Script::Hold(release.clone(), "allow_once"),
        log: log.clone(),
        seen: seen_tx,
    }) as Arc<dyn HookDecisionPort>;

    // Default BrokeredApprovals::new -> untimed (`deadline_ms: None`).
    let handler = Arc::new(BrokeredApprovals::new(Some(port)));
    let session = SessionId("s_codex_untimed".into());
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &session,
            &json!(77),
            "item/commandExecution/requestApproval",
            &cmd_request(77, THREAD)["params"],
        )
        .await
    });

    let req = tokio::time::timeout(Duration::from_secs(2), seen_rx.recv())
        .await
        .expect("port saw request")
        .expect("request received");
    assert_eq!(
        req.deadline_ms, None,
        "default BrokeredApprovals must be untimed (deadline_ms: None)"
    );

    // Wait >120ms without declining on any timer, then release allow_once.
    tokio::time::sleep(Duration::from_millis(120)).await;
    release.notify_one();

    let native = tokio::time::timeout(Duration::from_secs(2), answer)
        .await
        .expect("answer returned")
        .expect("native response");
    assert_eq!(native, Some(json!({ "decision": "accept" })));
}

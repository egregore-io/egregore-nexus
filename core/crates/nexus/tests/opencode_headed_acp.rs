use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use nexus::daemon::opencode_plugin_bridge::{
    OpenCodeHeadedAcpPolicy, OpenCodePluginBridge, OpenCodePluginBridgeOptions,
};
use nexus_contracts::{
    acp::AcpMessage, AcpPortError, AcpSessionTarget, AgentId, EventSink, SessionId, WsEvent,
};
use nexus_pty::HarnessInput;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Sink;
#[async_trait]
impl EventSink for Sink {
    async fn emit(&self, _: WsEvent) {}
}
fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: AgentId("agent".into()),
        runtime_id: SessionId("runtime".into()),
        session_id: SessionId("runtime".into()),
        conversation_id: Some("primary".into()),
    }
}
fn rpc(raw: &str) -> AcpMessage {
    AcpMessage::parse(1, raw).unwrap()
}
async fn bridge(grant: bool) -> OpenCodePluginBridge {
    OpenCodePluginBridge::start_with_acp_policy(
        SessionId("runtime".into()),
        AgentId("agent".into()),
        Arc::new(Sink),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
        None,
        if grant {
            OpenCodeHeadedAcpPolicy::ExistingNativePolicy
        } else {
            OpenCodeHeadedAcpPolicy::Deny
        },
    )
    .await
    .unwrap()
}
async fn http(
    bridge: &OpenCodePluginBridge,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let mut stream =
        tokio::net::TcpStream::connect(bridge.endpoint().base_url().trim_start_matches("http://"))
            .await
            .unwrap();
    let body = body.map(|v| v.to_string()).unwrap_or_default();
    let request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", bridge.endpoint().token(), body.len());
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8(response).unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap_or(Value::Null),
    )
}
async fn initialized(bridge: &OpenCodePluginBridge) -> nexus_contracts::AcpAttachment {
    let mut scope = bridge.input().attach_acp(&target()).await.unwrap();
    scope.sender().send(rpc(r#"{"jsonrpc":"2.0","id":null,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#)).await.unwrap();
    assert_eq!(
        scope.recv().await.unwrap().unwrap().message().value()["result"]["protocolVersion"],
        1
    );
    scope
}

struct ManagedInput {
    bridge: Arc<nexus::daemon::opencode_plugin_bridge::OpenCodePluginInput>,
    alive: std::sync::atomic::AtomicBool,
    probes: std::sync::atomic::AtomicUsize,
    retired: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl HarnessInput for ManagedInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.bridge.send_turn(text).await
    }
    async fn attach_acp(
        &self,
        target: &AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.bridge.attach_acp(target).await
    }
    fn is_alive(&self) -> bool {
        self.probes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn invalidate_observation_owner(&self) {
        self.retired
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.bridge.invalidate_observation_owner();
    }
}
fn managed(bridge: &OpenCodePluginBridge) -> Arc<ManagedInput> {
    Arc::new(ManagedInput {
        bridge: bridge.input(),
        alive: true.into(),
        probes: 0.into(),
        retired: 0.into(),
    })
}
fn operator() -> nexus_contracts::Caller {
    nexus_contracts::Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "default".into(),
        tier: nexus_contracts::Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}
#[derive(Default)]
struct NoFallback(std::sync::atomic::AtomicUsize);
#[async_trait]
impl nexus_contracts::AcpSessionPort for NoFallback {
    async fn attach_acp(
        &self,
        _: &nexus_contracts::Caller,
        _: &AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(AcpPortError::Unsupported)
    }
}

#[tokio::test]
async fn explicit_invalidation_revokes_existing_bridge_scopes_without_poisoning_new_owners() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut old = initialized(&bridge).await;
    let (id, binding, native) = submit(&bridge, &old).await;
    old.sender()
        .send(prompt(8, "queued old work"))
        .await
        .unwrap();
    bridge.input().invalidate_observation_owner();
    assert_eq!(
        old.sender().send(prompt(9, "retired")).await,
        Err(AcpPortError::Closed)
    );
    assert!(old.recv().await.unwrap().is_none());
    let mut fresh = initialized(&bridge).await;
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/acp-result"),
            Some(json!({"binding":binding,"status":200,"rawHttpBody":native.to_string()}))
        )
        .await
        .0,
        204
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), fresh.recv())
            .await
            .is_err()
    );
    fresh.sender().send(prompt(10, "fresh only")).await.unwrap();
    let (_, turn) = http(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(turn["acp"]["parts"][0]["text"], "fresh only");
    fresh.close().await.unwrap();
    old.close().await.unwrap();
}

#[tokio::test]
async fn known_false_existing_probe_retires_exact_binding_keeps_tombstone_and_same_arc_successor() {
    use nexus_contracts::{AcpSessionPort, AgentTurnExecutionPort};
    use std::sync::atomic::Ordering;
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let input = managed(&bridge);
    let pty = nexus::daemon::pty_transport::PtyTransport::default();
    pty.bind(target().session_id, input.clone());
    let lower = Arc::new(NoFallback::default());
    let routed = nexus::daemon::routed_acp_sessions::RoutedAcpSessionPort::new(
        pty.clone(),
        lower.clone(),
        |_| false,
    );
    let peer = OpenCodePluginBridge::start_with_acp_policy(
        SessionId("peer".into()),
        AgentId("peer-agent".into()),
        Arc::new(Sink),
        Default::default(),
        None,
        OpenCodeHeadedAcpPolicy::ExistingNativePolicy,
    )
    .await
    .unwrap();
    peer.bind_child_root("ses_peer");
    let peer_input = managed(&peer);
    let peer_target = AcpSessionTarget {
        agent_id: AgentId("peer-agent".into()),
        runtime_id: SessionId("peer".into()),
        session_id: SessionId("peer".into()),
        conversation_id: Some("primary".into()),
    };
    pty.bind(peer_target.session_id.clone(), peer_input.clone());
    let mut peer_scope = routed.attach_acp(&operator(), &peer_target).await.unwrap();
    peer_scope.sender().send(rpc(r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#)).await.unwrap();
    peer_scope.recv().await.unwrap().unwrap();
    let mut old = routed.attach_acp(&operator(), &target()).await.unwrap();
    old.sender().send(rpc(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#)).await.unwrap();
    old.recv().await.unwrap().unwrap();
    let (id, binding, _) = submit(&bridge, &old).await;
    old.sender().send(prompt(7, "queued stale")).await.unwrap();
    input.alive.store(false, Ordering::SeqCst);
    assert_eq!(pty.is_harness_alive(&target().session_id), Some(false));
    assert!(
        old.is_revoked(),
        "known operational unavailability must retire the captured scope"
    );
    assert_eq!(input.retired.load(Ordering::SeqCst), 1);
    assert_eq!(pty.is_harness_alive(&target().session_id), Some(false));
    assert_eq!(
        input.probes.load(Ordering::SeqCst),
        1,
        "tombstone must not reprobe"
    );
    assert!(pty.is_bound(&target().session_id));
    assert!(matches!(
        routed.attach_acp(&operator(), &target()).await,
        Err(AcpPortError::StaleBinding)
    ));
    assert_eq!(lower.0.load(Ordering::SeqCst), 0);
    assert!(!peer_scope.is_revoked());
    assert_eq!(
        peer_input.retired.load(Ordering::SeqCst),
        0,
        "a false probe cannot retire a peer owner"
    );
    peer_scope
        .sender()
        .send(prompt(12, "peer still usable"))
        .await
        .unwrap();
    let (_, peer_turn) = http(&peer, "GET", "/turn/next", None).await;
    assert_eq!(peer_turn["acp"]["parts"][0]["text"], "peer still usable");
    assert_eq!(
        http(&bridge, "POST", &format!("/turn/{id}/bind"), Some(binding))
            .await
            .0,
        409
    );
    input.alive.store(true, Ordering::SeqCst);
    pty.bind(target().session_id, input.clone());
    let mut fresh = routed.attach_acp(&operator(), &target()).await.unwrap();
    fresh.sender().send(rpc(r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#)).await.unwrap();
    fresh.recv().await.unwrap().unwrap();
    fresh
        .sender()
        .send(prompt(8, "successor only"))
        .await
        .unwrap();
    let (_, turn) = http(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(turn["acp"]["parts"][0]["text"], "successor only");
    assert_eq!(input.retired.load(Ordering::SeqCst), 1);
    fresh.close().await.unwrap();
    old.close().await.unwrap();
    peer_scope.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn denied_and_idle_granted_bridges_never_add_runtime_probes() {
    use nexus_contracts::AgentTurnExecutionPort;
    use std::sync::atomic::Ordering;
    let mut failures = Vec::new();
    for grant in [false, true] {
        let bridge = bridge(grant).await;
        bridge.bind_child_root("ses_root");
        let input = managed(&bridge);
        let pty = nexus::daemon::pty_transport::PtyTransport::default();
        pty.bind(target().session_id, input.clone());
        let scope = if grant {
            Some(initialized(&bridge).await)
        } else {
            None
        };
        for _ in 0..5 {
            tokio::time::advance(Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
        }
        let calls = input.probes.load(Ordering::SeqCst);
        if calls != 0 {
            failures.push(format!(
                "grant={grant}: bridge added {calls} runtime probes"
            ));
        }
        assert_eq!(pty.is_harness_alive(&target().session_id), Some(true));
        assert_eq!(
            input.probes.load(Ordering::SeqCst),
            calls + 1,
            "only the existing Core probe should inspect native health"
        );
        if let Some(scope) = scope {
            scope.close().await.unwrap();
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_existing_core_probe_does_not_block_scope_or_bridge_http() {
    use nexus_contracts::AgentTurnExecutionPort;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct Held {
        bridge: Arc<nexus::daemon::opencode_plugin_bridge::OpenCodePluginInput>,
        armed: AtomicBool,
        calls: AtomicUsize,
        release: (std::sync::Mutex<bool>, std::sync::Condvar),
        core: std::sync::Mutex<Option<std::thread::ThreadId>>,
        entered: tokio::sync::Notify,
        extra: tokio::sync::Notify,
    }
    #[async_trait]
    impl HarnessInput for Held {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.bridge.send_turn(text).await
        }
        fn is_alive(&self) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.armed.load(Ordering::SeqCst) {
                if self.core.lock().unwrap().as_ref() == Some(&std::thread::current().id()) {
                    self.entered.notify_one();
                } else {
                    self.extra.notify_one();
                }
                let (lock, wake) = &self.release;
                let guard = lock.lock().unwrap();
                let _ = wake
                    .wait_timeout_while(guard, Duration::from_secs(2), |released| !*released)
                    .unwrap();
            }
            true
        }
        fn invalidate_observation_owner(&self) {
            self.bridge.invalidate_observation_owner();
        }
    }
    struct Release(Arc<Held>);
    impl Drop for Release {
        fn drop(&mut self) {
            *self.0.release.0.lock().unwrap() = true;
            self.0.release.1.notify_all();
        }
    }
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let runtime = Arc::new(Held {
        bridge: bridge.input(),
        armed: false.into(),
        calls: 0.into(),
        release: (false.into(), std::sync::Condvar::new()),
        core: None.into(),
        entered: tokio::sync::Notify::new(),
        extra: tokio::sync::Notify::new(),
    });
    let pty = nexus::daemon::pty_transport::PtyTransport::default();
    pty.bind(target().session_id, runtime.clone());
    let scope = initialized(&bridge).await;
    runtime.calls.store(0, Ordering::SeqCst);
    runtime.armed.store(true, Ordering::SeqCst);
    let release = Release(runtime.clone());
    let core_runtime = runtime.clone();
    let probing = pty.clone();
    let core = std::thread::spawn(move || {
        *core_runtime.core.lock().unwrap() = Some(std::thread::current().id());
        probing.is_harness_alive(&target().session_id)
    });
    runtime.entered.notified().await;
    // Old maintenance enters this second probe on the server task; the new
    // implementation must make no such call across several timer intervals.
    let _ = tokio::time::timeout(Duration::from_millis(250), runtime.extra.notified()).await;
    let sender = scope.sender();
    let sending = tokio::spawn(async move {
        sender
            .send(prompt(11, "queued while Core probe held"))
            .await
    });
    let http_done = AtomicBool::new(false);
    let response = tokio::time::timeout(Duration::from_millis(300), async {
        let response = http(
            &bridge,
            "POST",
            "/event",
            Some(json!({"kind":"text","data":{"text":"responsive"}})),
        )
        .await;
        http_done.store(true, Ordering::SeqCst);
        response
    })
    .await;
    drop(release);
    assert_eq!(core.join().unwrap(), Some(true));
    let sent = tokio::time::timeout(Duration::from_secs(1), sending)
        .await
        .unwrap()
        .unwrap();
    let calls = runtime.calls.load(Ordering::SeqCst);
    scope.close().await.unwrap();
    assert!(
        response.is_ok(),
        "held existing Core probe stalled new bridge HTTP; additional probes={calls}"
    );
    assert!(http_done.load(Ordering::SeqCst));
    assert_eq!(response.unwrap().0, 204);
    assert!(sent.is_ok());
    assert_eq!(
        calls, 1,
        "bridge/scope paths must never invoke runtime probing"
    );
}

#[tokio::test]
async fn grant_root_and_exact_public_target_are_required_before_native_effects() {
    let denied = bridge(false).await;
    denied.bind_child_root("ses_root");
    assert!(matches!(
        denied.input().attach_acp(&target()).await,
        Err(AcpPortError::Unsupported)
    ));
    let bridge = bridge(true).await;
    assert!(matches!(
        bridge.input().attach_acp(&target()).await,
        Err(AcpPortError::StaleBinding)
    ));
    bridge.bind_child_root("ses_root");
    for lane in 0..4 {
        let mut wrong = target();
        match lane {
            0 => wrong.agent_id = AgentId("foreign".into()),
            1 => wrong.runtime_id = SessionId("new".into()),
            2 => wrong.session_id = SessionId("new".into()),
            _ => wrong.conversation_id = Some("foreign".into()),
        }
        assert!(matches!(
            bridge.input().attach_acp(&wrong).await,
            Err(AcpPortError::InvalidTarget)
        ));
    }
    let scope = initialized(&bridge).await;
    assert_eq!(scope.sender().send(rpc(r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"hello"},{"type":"image","data":"eA==","mimeType":"image/png"}]}}"#)).await, Err(AcpPortError::UnsupportedMethod));
    scope.close().await.unwrap();
}

#[tokio::test]
async fn ordered_text_requires_owned_synchronous_assistant_result_not_idle() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut scope = initialized(&bridge).await;
    scope.sender().send(rpc(r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"α\n"},{"type":"text","text":"second"}],"_meta":{"exact":1.00000000000000001}}}"#)).await.unwrap();
    let (status, turn) = http(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(status, 200);
    let native_id = turn["acp"]["messageID"].as_str().unwrap();
    assert_eq!(
        native_id.len(),
        30,
        "preserve the native chronological ID spelling"
    );
    assert!(native_id[4..].bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        turn["acp"]["parts"],
        json!([{"type":"text","text":"α\n"},{"type":"text","text":"second"}])
    );
    let id = turn["id"].as_str().unwrap();
    let binding = json!({"sessionID":"ses_root","messageID":turn["acp"]["messageID"]});
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/bind"),
            Some(json!({"sessionID":"ses_foreign","messageID":binding["messageID"]}))
        )
        .await
        .0,
        409
    );
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/bind"),
            Some(binding.clone())
        )
        .await
        .0,
        204
    );
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/complete"),
            Some(json!({}))
        )
        .await
        .0,
        409
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), scope.recv())
            .await
            .is_err()
    );
    let raw = format!(
        r#"{{"info":{{"id":"msg_assistant","role":"assistant","sessionID":"ses_root","parentID":{},"time":{{"completed":123}},"finish":"stop"}},"parts":[{{"id":"prt_one","messageID":"msg_assistant","sessionID":"ses_root","type":"text","text":"answer 🦀"}}],"opaque":900719925474099312345}}"#,
        binding["messageID"]
    );
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/acp-result"),
            Some(json!({"binding":binding,"status":200,"rawHttpBody":raw}))
        )
        .await
        .0,
        204
    );
    let update = scope.recv().await.unwrap().unwrap();
    assert_eq!(
        update.message().value()["params"]["update"]["content"]["text"],
        "answer 🦀"
    );
    let result = scope.recv().await.unwrap().unwrap();
    assert!(result
        .message()
        .raw_json()
        .contains("900719925474099312345"));
    assert!(result.message().raw_json().contains("1.00000000000000001"));
    assert_eq!(
        result.message().id().unwrap().to_string(),
        "9007199254740993"
    );
    assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
    assert_eq!(
        result.message().value()["result"]["_meta"]["nexus"]["opencodeNative"]["rawHttpBody"],
        raw
    );
    scope.close().await.unwrap();
}

fn prompt(id: usize, text: &str) -> AcpMessage {
    rpc(&json!({"jsonrpc":"2.0","id":id,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":text}]}}).to_string())
}
async fn submit(
    bridge: &OpenCodePluginBridge,
    scope: &nexus_contracts::AcpAttachment,
) -> (String, Value, Value) {
    scope.sender().send(prompt(9, "text")).await.unwrap();
    let (_, turn) = http(bridge, "GET", "/turn/next", None).await;
    let id = turn["id"].as_str().unwrap().to_owned();
    let binding = json!({"sessionID":"ses_root","messageID":turn["acp"]["messageID"]});
    let native = json!({"info":{"id":"msg_assistant","role":"assistant","sessionID":"ses_root","parentID":binding["messageID"],"time":{"completed":123},"finish":"stop"},"parts":[{"id":"prt_one","messageID":"msg_assistant","sessionID":"ses_root","type":"text","text":"answer"}]});
    (id, binding, native)
}

#[tokio::test]
async fn native_evidence_matrix_never_invents_success() {
    for case in [
        "user",
        "parent",
        "session",
        "missing-completed",
        "zero-completed",
        "error",
        "unknown",
        "tool-calls",
        "filter",
        "missing-finish",
        "part-session",
        "part-message",
        "duplicate-parts",
        "http-error",
        "duplicate-keys",
        "length",
    ] {
        let bridge = bridge(true).await;
        bridge.bind_child_root("ses_root");
        let mut scope = initialized(&bridge).await;
        let (id, binding, mut native) = submit(&bridge, &scope).await;
        match case {
            "user" => native["info"]["role"] = json!("user"),
            "parent" => native["info"]["parentID"] = json!("msg_manual"),
            "session" => native["info"]["sessionID"] = json!("ses_foreign"),
            "missing-completed" => {
                native["info"]["time"]
                    .as_object_mut()
                    .unwrap()
                    .remove("completed");
            }
            "zero-completed" => native["info"]["time"]["completed"] = json!(0),
            "error" => {
                native["info"]["error"] =
                    json!({"name":"PermissionDenied","data":{"message":"denied"}})
            }
            "unknown" => native["info"]["finish"] = json!("future-finish"),
            "tool-calls" => native["info"]["finish"] = json!("tool-calls"),
            "filter" => native["info"]["finish"] = json!("content-filter"),
            "missing-finish" => {
                native["info"].as_object_mut().unwrap().remove("finish");
            }
            "part-session" => native["parts"][0]["sessionID"] = json!("ses_foreign"),
            "part-message" => native["parts"][0]["messageID"] = json!("msg_foreign"),
            "duplicate-parts" => {
                let part = native["parts"][0].clone();
                native["parts"].as_array_mut().unwrap().push(part);
            }
            "length" => native["info"]["finish"] = json!("length"),
            _ => {}
        }
        let raw = if case == "duplicate-keys" {
            native.to_string().replace(
                "\"role\":\"assistant\"",
                "\"role\":\"user\",\"role\":\"assistant\"",
            )
        } else {
            native.to_string()
        };
        assert_eq!(http(&bridge,"POST",&format!("/turn/{id}/acp-result"),Some(json!({"binding":binding,"status":if case == "http-error" {403} else {200},"rawHttpBody":raw}))).await.0,204);
        let result = loop {
            let message = scope.recv().await.unwrap().unwrap().into_parts().0;
            if message.method().is_none() {
                break message;
            }
        };
        if case == "length" {
            assert_eq!(result.value()["result"]["stopReason"], "max_tokens");
        } else {
            assert!(
                result.value().get("error").is_some(),
                "{case}: {}",
                result.raw_json()
            );
        }
        assert!(result.raw_json().contains("rawHttpBody"), "{case}");
        scope.close().await.unwrap();
    }
}

#[tokio::test]
async fn closed_dispatched_work_keeps_global_reservation_until_exact_late_reply() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut late = Vec::new();
    for _ in 0..8 {
        let scope = initialized(&bridge).await;
        let tuple = submit(&bridge, &scope).await;
        scope.close().await.unwrap();
        late.push(tuple);
    }
    assert!(matches!(
        bridge.input().attach_acp(&target()).await,
        Err(AcpPortError::StreamGap)
    ));
    let (id, binding, native) = late.remove(0);
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/acp-result"),
            Some(json!({"binding":binding,"status":200,"rawHttpBody":native.to_string()}))
        )
        .await
        .0,
        204
    );
    let mut fresh = initialized(&bridge).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), fresh.recv())
            .await
            .is_err(),
        "late result cannot be adopted"
    );
    fresh.close().await.unwrap();
}

#[tokio::test]
async fn initialization_and_queued_requests_share_global_bounds_and_close_releases() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut scopes = Vec::new();
    for _ in 0..8 {
        scopes.push(initialized(&bridge).await);
    }
    for (i, scope) in scopes.iter().enumerate() {
        scope.sender().send(prompt(i, "queued")).await.unwrap();
    }
    assert_eq!(
        scopes[0].sender().send(prompt(99, "over")).await,
        Err(AcpPortError::StreamGap)
    );
    let first = scopes.remove(0);
    first.close().await.unwrap();
    scopes[0]
        .sender()
        .send(prompt(100, "replacement"))
        .await
        .unwrap();
    for scope in scopes {
        scope.close().await.unwrap();
    }
    let mut scope = initialized(&bridge).await;
    let too_big = "🦀".repeat(32768);
    assert_eq!(
        scope.sender().send(prompt(3, &too_big)).await,
        Err(AcpPortError::StreamGap)
    );
    scope.revoke();
    assert_eq!(
        scope.sender().send(prompt(4, "closed")).await,
        Err(AcpPortError::Closed)
    );
    assert!(scope.recv().await.unwrap().is_none());
    scope.close().await.unwrap();
}

#[tokio::test]
async fn actual_generated_plugin_uses_authenticated_synchronous_native_http_and_final_parts() {
    for mode in ["success", "denied"] {
        let bridge = bridge(true).await;
        bridge.bind_child_root("ses_root");
        let mut scope = initialized(&bridge).await;
        let tmp = tempfile::tempdir().unwrap();
        let files = nexus::daemon::opencode_plugin_bridge::write_opencode_plugin_files(
            tmp.path(),
            &SessionId("fixture".into()),
        )
        .unwrap();
        let child = tokio::process::Command::new("node")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/opencode_acp_peer.mjs"
            ))
            .arg(files.plugin_path)
            .arg(bridge.endpoint().base_url())
            .arg(bridge.endpoint().token())
            .arg(mode)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        scope.sender().send(rpc(r#"{"jsonrpc":"2.0","id":null,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"α\n"},{"type":"text","text":"second"}]}}"#)).await.unwrap();
        let mut updates = Vec::new();
        let result = loop {
            let message = tokio::time::timeout(Duration::from_secs(5), scope.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_parts()
                .0;
            if message.method().is_none() {
                break message;
            }
            updates.push(message);
        };
        let output = child.wait_with_output().await.unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(result.raw_json().contains("900719925474099312345"));
        assert!(result.raw_json().contains("1.00000000000000001"));
        assert_eq!(result.id(), Some(&Value::Null));
        if mode == "success" {
            assert_eq!(result.value()["result"]["stopReason"], "end_turn");
            assert_eq!(updates.len(), 2);
            assert_eq!(
                updates[0].value()["params"]["update"]["content"]["text"],
                "answer 🦀"
            );
            assert_eq!(
                updates[1].value()["params"]["update"]["rawInput"]["nullable"],
                Value::Null
            );
            assert_eq!(
                updates[1].value()["params"]["update"]["rawOutput"],
                "tool output"
            );
        } else {
            assert!(updates.is_empty());
            assert_eq!(result.value()["error"]["message"], "native turn failed");
            assert!(result.raw_json().contains("native permission denied"));
        }
        scope.close().await.unwrap();
    }
}

#[tokio::test]
async fn exact_utf8_public_frame_and_raw_native_body_caps_fail_visibly_over_limit() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let scope = initialized(&bridge).await;
    let prefix = "🦀\n\"".repeat(100);
    let base = prompt(1, &prefix).raw_json().len();
    let exact = format!("{prefix}{}", "x".repeat(128 * 1024 - base));
    assert_eq!(prompt(1, &exact).raw_json().len(), 128 * 1024);
    assert_eq!(
        scope.sender().send(prompt(1, &format!("{exact}x"))).await,
        Err(AcpPortError::StreamGap)
    );
    scope.sender().send(prompt(1, &exact)).await.unwrap();
    let (_, turn) = http(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(turn["acp"]["parts"][0]["text"], exact);
    scope.close().await.unwrap();
    for over in [false, true] {
        let mut scope = initialized(&bridge).await;
        let (id, binding, mut native) = submit(&bridge, &scope).await;
        native["opaque"] = json!("");
        let n = native.to_string().len();
        native["opaque"] = json!("x".repeat(128 * 1024 - n + usize::from(over)));
        let raw = native.to_string();
        assert_eq!(raw.len(), 128 * 1024 + usize::from(over));
        assert_eq!(
            http(
                &bridge,
                "POST",
                &format!("/turn/{id}/acp-result"),
                Some(json!({"binding":binding,"status":200,"rawHttpBody":raw}))
            )
            .await
            .0,
            204
        );
        if over {
            assert!(matches!(scope.recv().await, Err(AcpPortError::StreamGap)));
        } else {
            assert!(scope.recv().await.unwrap().is_some());
            assert_eq!(
                scope.recv().await.unwrap().unwrap().message().value()["result"]["stopReason"],
                "end_turn"
            );
        }
        scope.close().await.unwrap();
    }
}

#[tokio::test]
async fn unread_results_and_initializations_share_the_bridge_wide_frame_limit() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut owner = initialized(&bridge).await;
    let mut other = initialized(&bridge).await;
    for _ in 0..4 {
        let (id, binding, mut native) = submit(&bridge, &owner).await;
        let template = native["parts"][0].clone();
        native["parts"] = Value::Array(
            (0..15)
                .map(|i| {
                    let mut p = template.clone();
                    p["id"] = json!(format!("prt_{i}"));
                    p
                })
                .collect(),
        );
        assert_eq!(
            http(
                &bridge,
                "POST",
                &format!("/turn/{id}/acp-result"),
                Some(json!({"binding":binding,"status":200,"rawHttpBody":native.to_string()}))
            )
            .await
            .0,
            204
        );
    }
    let (id, binding, native) = submit(&bridge, &other).await;
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/acp-result"),
            Some(json!({"binding":binding,"status":200,"rawHttpBody":native.to_string()}))
        )
        .await
        .0,
        204
    );
    assert!(matches!(other.recv().await, Err(AcpPortError::StreamGap)));
    other.close().await.unwrap();
    let mut third = bridge.input().attach_acp(&target()).await.unwrap();
    third.sender().send(rpc(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#)).await.unwrap();
    assert!(matches!(third.recv().await, Err(AcpPortError::StreamGap)));
    third.close().await.unwrap();
    for _ in 0..64 {
        assert!(owner.recv().await.unwrap().is_some());
    }
    owner.close().await.unwrap();
    initialized(&bridge).await.close().await.unwrap();
}

#[tokio::test]
async fn source_shutdown_and_explicit_retirement_wake_reader_without_killing_native() {
    for retire in [true, false] {
        let bridge = bridge(true).await;
        bridge.bind_child_root("ses_root");
        let mut scope = initialized(&bridge).await;
        let sender = scope.sender();
        if retire {
            bridge.input().invalidate_observation_owner();
        } else {
            bridge.shutdown();
        }
        assert!(tokio::time::timeout(Duration::from_secs(1), scope.recv())
            .await
            .unwrap()
            .unwrap()
            .is_none());
        assert!(sender.send(prompt(1, "no effects")).await.is_err());
        scope.close().await.unwrap();
    }
}

#[tokio::test]
async fn close_before_native_bind_refuses_the_claimed_payload_without_fallback() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let scope = initialized(&bridge).await;
    let (id, binding, _) = submit(&bridge, &scope).await;
    scope.close().await.unwrap();
    assert_eq!(
        http(&bridge, "POST", &format!("/turn/{id}/bind"), Some(binding))
            .await
            .0,
        409
    );
    initialized(&bridge).await.close().await.unwrap();
}

#[tokio::test]
async fn timeout_is_visible_unknown_and_late_callback_cannot_become_a_new_result() {
    let bridge = OpenCodePluginBridge::start_with_acp_policy(
        SessionId("runtime".into()),
        AgentId("agent".into()),
        Arc::new(Sink),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_millis(50),
        },
        None,
        OpenCodeHeadedAcpPolicy::ExistingNativePolicy,
    )
    .await
    .unwrap();
    bridge.bind_child_root("ses_root");
    let mut scope = initialized(&bridge).await;
    let (id, binding, native) = submit(&bridge, &scope).await;
    let error = tokio::time::timeout(Duration::from_secs(1), scope.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_parts()
        .0;
    assert!(error.value().get("error").is_some());
    assert!(error.raw_json().contains("inference may still be running"));
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/acp-result"),
            Some(json!({"binding":binding,"status":200,"rawHttpBody":native.to_string()}))
        )
        .await
        .0,
        404
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), scope.recv())
            .await
            .is_err()
    );
    scope.close().await.unwrap();
}

#[tokio::test]
async fn typed_plugin_failure_is_exact_bounded_and_generic_error_cannot_settle_acp() {
    let bridge = bridge(true).await;
    bridge.bind_child_root("ses_root");
    let mut scope = initialized(&bridge).await;
    let (id, binding, _) = submit(&bridge, &scope).await;
    assert_eq!(
        http(
            &bridge,
            "POST",
            &format!("/turn/{id}/error"),
            Some(json!({"error":"foreign generic error"}))
        )
        .await
        .0,
        409
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), scope.recv())
            .await
            .is_err()
    );
    assert_eq!(http(&bridge,"POST",&format!("/turn/{id}/acp-error"),Some(json!({"binding":binding,"error":"connection failed after possible admission","providerError":{"code":"denied"}}))).await.0,204);
    let error = scope.recv().await.unwrap().unwrap().into_parts().0;
    assert_eq!(
        error.value()["error"]["data"]["receivedTypedPluginError"]["providerError"]["code"],
        "denied"
    );
    assert!(error.value().get("result").is_none());
    scope.close().await.unwrap();
}

#[test]
fn trusted_core_policy_is_exact_and_never_inferred_from_native_approval_defaults() {
    use std::ffi::OsStr;
    assert_eq!(
        OpenCodeHeadedAcpPolicy::from_core_setting(None).unwrap(),
        OpenCodeHeadedAcpPolicy::Deny
    );
    assert_eq!(
        OpenCodeHeadedAcpPolicy::from_core_setting(Some(OsStr::new("deny"))).unwrap(),
        OpenCodeHeadedAcpPolicy::Deny
    );
    assert_eq!(
        OpenCodeHeadedAcpPolicy::from_core_setting(Some(OsStr::new("existing-native-policy")))
            .unwrap(),
        OpenCodeHeadedAcpPolicy::ExistingNativePolicy
    );
    for bad in [
        "",
        "true",
        "allow",
        "existing-unattended",
        " existing-native-policy",
    ] {
        assert!(OpenCodeHeadedAcpPolicy::from_core_setting(Some(OsStr::new(bad))).is_err());
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        assert!(
            OpenCodeHeadedAcpPolicy::from_core_setting(Some(OsStr::from_bytes(b"\xff"))).is_err()
        );
    }
}

#[test]
fn generated_plugin_enforces_actual_encoded_native_request_and_streamed_response_bounds() {
    let tmp = tempfile::tempdir().unwrap();
    let files = nexus::daemon::opencode_plugin_bridge::write_opencode_plugin_files(
        tmp.path(),
        &SessionId("bounds".into()),
    )
    .unwrap();
    for mode in ["exact", "request-over", "response-over", "deferred-ready"] {
        let output = std::process::Command::new("node")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/opencode_acp_bounds.mjs"
            ))
            .arg(&files.plugin_path)
            .arg(mode)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn generated_plugin_bounds_strict_acp_config_and_provider_basis_without_legacy_cache_adoption() {
    let tmp = tempfile::tempdir().unwrap();
    let files = nexus::daemon::opencode_plugin_bridge::write_opencode_plugin_files(
        tmp.path(),
        &SessionId("config-bounds".into()),
    )
    .unwrap();
    let mut failures = Vec::new();
    for mode in [
        "small",
        "explicit",
        "config-exact",
        "config-exact-tiny",
        "config-over",
        "config-header-over",
        "config-malformed",
        "config-malformed-json",
        "config-malformed-utf8",
        "config-malformed-length",
        "config-http",
        "providers-exact",
        "providers-over",
        "providers-header-over",
        "providers-malformed",
        "providers-malformed-json",
        "providers-malformed-prototype",
        "providers-http",
        "providers-empty",
        "cached-acp",
        "cold-fail-cache",
        "legacy-then-acp",
        "legacy-fallback",
    ] {
        let output = std::process::Command::new("node")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/opencode_acp_config.mjs"
            ))
            .arg(&files.plugin_path)
            .arg(mode)
            .output()
            .unwrap();
        if !output.status.success() {
            failures.push(format!(
                "{mode}: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#![cfg(unix)]
//! Real existing-client WebSocket fixtures; never launches an installed provider.
use futures::{SinkExt, StreamExt};
use nexus_contracts::{
    acp::AcpMessage, AcpAttachment, AcpPortError, AcpSessionPort, AcpSessionTarget, Caller, Tier,
};
use nexus_harness_codex::{CodexAcpSessionPort, CodexAppServerClient, CodexAppServerTransport};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "a".into(),
        runtime_id: "r".into(),
        session_id: "r".into(),
        conversation_id: Some("primary".into()),
    }
}
fn caller() -> Caller {
    Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "test".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}
fn parse(raw: &str) -> AcpMessage {
    AcpMessage::parse(1, raw).unwrap()
}
async fn next(a: &mut AcpAttachment) -> AcpMessage {
    tokio::time::timeout(Duration::from_secs(3), a.recv())
        .await
        .expect("fixture deadline")
        .unwrap()
        .unwrap()
        .into_parts()
        .0
}
struct Fixture {
    transport: CodexAppServerTransport,
    client: Arc<CodexAppServerClient>,
    seen: mpsc::Receiver<String>,
    incoming: mpsc::Sender<String>,
    task: tokio::task::JoinHandle<()>,
}
async fn fixture() -> Fixture {
    let path =
        std::env::temp_dir().join(format!("nexus-acp-{}.sock", nexus_common::new_binding_id()));
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let server_path = path.clone();
    let (seen, requests) = mpsc::channel(32);
    let (incoming, mut outgoing) = mpsc::channel::<String>(8);
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        loop {
            tokio::select! {
                frame = outgoing.recv() => match frame {
                    Some(frame) => if socket.send(Message::Text(frame.into())).await.is_err() { break; },
                    None => { let _ = socket.close(None).await; break; },
                },
                frame = socket.next() => match frame {
                    Some(Ok(Message::Text(text))) => {
                        let v: Value = serde_json::from_str(&text).unwrap();
                        let result = match v["method"].as_str() {
                            Some("initialize") => Some(r#"{"userAgent":"fixture"}"#),
                            Some("initialized") => continue,
                            Some("thread/start") => Some(r#"{"thread":{"id":"private-thread"}}"#),
                            _ => None,
                        };
                        if let Some(result) = result {
                            socket.send(Message::Text(format!(r#"{{"id":{},"result":{result}}}"#, v["id"]).into())).await.unwrap();
                        } else if seen.send(text.to_string()).await.is_err() { break; }
                    },
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    _ => {},
                }
            }
        }
        let _ = std::fs::remove_file(server_path);
    });
    let client = Arc::new(
        CodexAppServerClient::connect(&path, "fixture")
            .await
            .unwrap(),
    );
    let thread = client.thread_start().await.unwrap();
    let transport = CodexAppServerTransport::new();
    transport.bind(target().runtime_id, client.clone(), thread);
    Fixture {
        transport,
        client,
        seen: requests,
        incoming,
        task,
    }
}
async fn attached(f: &Fixture) -> AcpAttachment {
    f.transport
        .acp_session_port_from_setting(Some("existing-unattended"))
        .unwrap()
        .attach_acp(&caller(), &target())
        .await
        .unwrap()
}
async fn initialized(f: &Fixture) -> AcpAttachment {
    let mut a = attached(f).await;
    a.sender()
        .send(parse(
            r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}"#,
        ))
        .await
        .unwrap();
    next(&mut a).await;
    a
}
fn prompt() -> AcpMessage {
    parse(
        r#"{"jsonrpc":"2.0","id":null,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"test"}]}}"#,
    )
}
async fn start(f: &mut Fixture, a: &AcpAttachment) -> u64 {
    a.sender().send(prompt()).await.unwrap();
    serde_json::from_str::<Value>(&f.seen.recv().await.unwrap()).unwrap()["id"]
        .as_u64()
        .unwrap()
}

fn native_tool_item(kind: &str, status: Option<Value>) -> Value {
    let mut item = match kind {
        "commandExecution" => {
            serde_json::json!({"type":kind,"id":"tool","command":"pwd","cwd":"/fixture","commandActions":[],"aggregatedOutput":null,"exitCode":null,"durationMs":null})
        }
        "fileChange" => serde_json::json!({"type":kind,"id":"tool","changes":[]}),
        "mcpToolCall" => {
            serde_json::json!({"type":kind,"id":"tool","server":"fixture","tool":"lookup","arguments":{},"result":null,"error":null,"durationMs":null})
        }
        "webSearch" => serde_json::json!({"type":kind,"id":"tool","query":"fixture","action":null}),
        _ => unreachable!("fixture kind"),
    };
    if let Some(status) = status {
        item["status"] = status;
    }
    item
}

async fn malformed_tool_status_is_unknown(kind: &str, method: &str, status: Option<Value>) {
    let mut f = fixture().await;
    let mut a = initialized(&f).await;
    let id = start(&mut f, &a).await;
    f.incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    f.incoming.send(serde_json::json!({"method":method,"params":{"threadId":"private-thread","turnId":"owned","item":native_tool_item(kind, status.clone())}}).to_string()).await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(3), a.recv())
        .await
        .expect("actual owned malformed tool event must settle fail-closed");
    a.close().await.unwrap();
    assert!(
        f.seen.try_recv().is_err(),
        "no retry or native interruption after malformed tool evidence"
    );
    drop(f.incoming);
    f.task.await.unwrap();
    assert!(
        matches!(received, Err(AcpPortError::Rpc(error)) if error.code == -32004 && error.message == "Codex native outcome unknown"),
        "{kind} {method} {status:?} must disclose unknown, not a fabricated tool status"
    );
}

macro_rules! required_tool_status_control {
    ($test:ident, $statuses:expr) => {
        #[tokio::test]
        async fn $test() {
            for kind in ["commandExecution", "fileChange", "mcpToolCall"] {
                for method in ["item/completed", "item/started"] {
                    for status in $statuses {
                        malformed_tool_status_is_unknown(kind, method, status).await;
                    }
                }
            }
        }
    };
}
required_tool_status_control!(required_tool_status_missing_is_unknown, [None]);
required_tool_status_control!(required_tool_status_null_is_unknown, [Some(Value::Null)]);
required_tool_status_control!(
    required_tool_status_nonstring_is_unknown,
    [
        Some(serde_json::json!(true)),
        Some(serde_json::json!(123)),
        Some(serde_json::json!({})),
        Some(serde_json::json!([]))
    ]
);
required_tool_status_control!(
    required_tool_status_unknown_enum_is_unknown,
    [
        Some(serde_json::json!("future-status")),
        Some(serde_json::json!(""))
    ]
);

#[tokio::test]
async fn required_tool_status_in_progress_is_not_completion() {
    for kind in ["commandExecution", "fileChange", "mcpToolCall"] {
        malformed_tool_status_is_unknown(
            kind,
            "item/completed",
            Some(serde_json::json!("inProgress")),
        )
        .await;
    }
}
#[tokio::test]
async fn required_tool_status_mcp_declined_is_unknown_not_a_native_enum() {
    for method in ["item/completed", "item/started"] {
        malformed_tool_status_is_unknown(
            "mcpToolCall",
            method,
            Some(serde_json::json!("declined")),
        )
        .await;
    }
}

#[tokio::test]
async fn per_kind_native_tool_statuses_and_statusless_web_search_remain_distinct() {
    let mut f = fixture().await;
    let mut a = initialized(&f).await;
    let id = start(&mut f, &a).await;
    f.incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    for kind in ["commandExecution", "fileChange", "mcpToolCall", "webSearch"] {
        let statuses = match kind {
            "commandExecution" | "fileChange" => vec![
                Some("inProgress"),
                Some("completed"),
                Some("failed"),
                Some("declined"),
            ],
            "mcpToolCall" => vec![Some("inProgress"), Some("completed"), Some("failed")],
            "webSearch" => vec![None],
            _ => unreachable!(),
        };
        for method in ["item/started", "item/completed"] {
            for status in &statuses {
                if method == "item/completed" && *status == Some("inProgress") {
                    continue;
                }
                let item = native_tool_item(kind, status.map(|s| serde_json::json!(s)));
                let raw = serde_json::json!({"method":method,"params":{"threadId":"private-thread","turnId":"owned","item":item}}).to_string();
                f.incoming.send(raw.clone()).await.unwrap();
                let mapped = next(&mut a).await;
                let expected = if method == "item/started" {
                    "in_progress"
                } else if matches!(status, Some("failed" | "declined")) {
                    "failed"
                } else {
                    "completed"
                };
                assert_eq!(
                    mapped.value()["params"]["update"]["status"],
                    expected,
                    "{kind} {method} {status:?}"
                );
                assert!(
                    mapped.raw_json().contains(&raw),
                    "original native status/evidence is not rewritten"
                );
                if kind == "webSearch" {
                    assert!(
                        mapped.value()["params"]["update"]["_meta"]["nexus"]["codexNative"]
                            ["params"]["item"]
                            .get("status")
                            .is_none()
                    );
                }
            }
        }
    }
    let mut pending = Box::pin(a.recv());
    assert!(
        futures::poll!(&mut pending).is_pending(),
        "tool completion is never prompt completion"
    );
    drop(pending);
    f.incoming.send(r#"{"method":"turn/completed","params":{"threadId":"private-thread","turn":{"id":"owned","status":"completed"}}}"#.into()).await.unwrap();
    assert_eq!(
        next(&mut a).await.value()["result"]["stopReason"],
        "end_turn"
    );
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn unsupported_content_context_methods_and_stale_before_send_have_zero_effects() {
    let mut f = fixture().await;
    let a = initialized(&f).await;
    for raw in [
        r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"private-thread","prompt":[{"type":"text","text":"no"}]}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"no"},{"type":"image","mimeType":"image/png","data":"AA=="}]}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"resource_link","uri":"file:///tmp/no","name":"no"}]}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"_unoffered","params":{}}"#,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    ] {
        assert!(a.sender().send(parse(raw)).await.is_err());
    }
    f.transport.unbind(&target().session_id);
    assert_eq!(
        a.sender().send(prompt()).await,
        Err(AcpPortError::StaleBinding)
    );
    assert!(f.seen.try_recv().is_err());
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn terminal_before_ack_and_native_failures_are_distinct_with_exact_evidence() {
    for status in ["completed", "failed", "startError", "errorNotification"] {
        let mut f = fixture().await;
        let mut a = initialized(&f).await;
        let id = start(&mut f, &a).await;
        let terminal = if status == "errorNotification" {
            r#"{"method":"error","params":{"threadId":"private-thread","turnId":"owned","willRetry":false,"error":{"message":"native final error","codexErrorInfo":"other","additionalDetails":null}}}"#.to_owned()
        } else {
            format!(
                r#"{{"method":"turn/completed","params":{{"threadId":"private-thread","turn":{{"id":"owned","status":"{status}","error":{{"detail":null,"number":1e0,"$serde_json::private::Number":"ordinary"}}}}}}}}"#
            )
        };
        if status != "startError" {
            f.incoming.send(terminal.clone()).await.unwrap();
        }
        let response = if status == "startError" {
            format!(
                r#"{{"id":{id},"error":{{"code":-32042,"message":"native denied","data":{{"n":1e0,"null":null}}}}}}"#
            )
        } else {
            format!(r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#)
        };
        f.incoming.send(response.clone()).await.unwrap();
        let result = next(&mut a).await;
        result.validate_response_to(&prompt()).unwrap();
        let evidence = if status == "completed" {
            &result.value()["result"]["_meta"]["nexus"]["codexNative"]
        } else {
            &result.value()["error"]["data"]["nexus"]["codexNative"]
        };
        if status == "startError" {
            assert_eq!(evidence["startError"]["error"]["message"], "native denied");
        } else {
            assert_eq!(
                evidence["terminal"]["method"],
                if status == "errorNotification" {
                    "error"
                } else {
                    "turn/completed"
                }
            );
        }
        assert!(result.raw_json().contains(r#""id":null"#));
        assert!(result.raw_json().contains(&response));
        if status == "completed" {
            assert_eq!(result.value()["result"]["stopReason"], "end_turn");
        } else {
            assert!(result.value().get("error").is_some());
            assert!(result.value().get("result").is_none());
        }
        if status != "startError" {
            assert!(result.raw_json().contains(&terminal));
        }
        a.close().await.unwrap();
        drop(f.incoming);
        f.task.await.unwrap();
    }
}

#[tokio::test]
async fn eof_malformed_and_ambiguous_identity_are_unknown_not_success() {
    for failure in ["eof", "malformed", "ambiguous"] {
        let mut f = fixture().await;
        let mut a = initialized(&f).await;
        let id = start(&mut f, &a).await;
        if failure == "eof" {
            drop(f.incoming);
            let error = tokio::time::timeout(Duration::from_secs(3), a.recv())
                .await
                .unwrap()
                .unwrap_err();
            assert!(matches!(error, AcpPortError::Rpc(_)));
        } else {
            f.incoming.send(if failure == "malformed" { "{broken".into() } else { r#"{"method":"item/agentMessage/delta","params":{"threadId":"private-thread","itemId":"no-turn","delta":"ambiguous"}}"#.into() }).await.unwrap();
            // A correlated ACK ensures prior frames were observed even if mapping
            // had already failed. No timers are used as absence evidence.
            f.incoming
                .send(format!(
                    r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
                ))
                .await
                .unwrap();
            let error = tokio::time::timeout(Duration::from_secs(3), a.recv())
                .await
                .unwrap()
                .unwrap_err();
            assert!(matches!(error, AcpPortError::Rpc(_)));
            drop(f.incoming);
        }
        a.close().await.unwrap();
        f.task.await.unwrap();
    }
}

#[tokio::test]
async fn close_joins_before_native_ack_without_interrupt_and_unsettled_start_blocks_successor() {
    let mut f = fixture().await;
    let a = initialized(&f).await;
    let id = start(&mut f, &a).await;
    tokio::time::timeout(Duration::from_secs(3), a.close())
        .await
        .unwrap()
        .unwrap();
    let mut successor = initialized(&f).await;
    assert!(successor.sender().send(prompt()).await.is_err());
    assert!(f
        .transport
        .prompt(&target().session_id, "legacy".into())
        .await
        .is_err());
    assert!(
        f.seen.try_recv().is_err(),
        "no successor emission or native interrupt"
    );
    f.incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    f.incoming.send(r#"{"method":"turn/completed","params":{"threadId":"private-thread","turn":{"id":"owned","status":"completed"}}}"#.into()).await.unwrap();
    // Actual native tracker observation is the reader barrier, not a delay or
    // another attach/start request on the published connection.
    f.incoming.send(r#"{"method":"turn/started","params":{"threadId":"private-thread","turn":{"id":"barrier"}}}"#.into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while f
            .transport
            .turn_tracker()
            .active_turn_id("private-thread")
            .as_deref()
            != Some("barrier")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(f.seen.try_recv().is_err());
    assert!(
        futures::poll!(Box::pin(successor.recv())).is_pending(),
        "old result must not be adopted by successor"
    );
    successor.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn stale_after_emit_suppresses_disclosure_and_revoke_wakes_recv() {
    let mut f = fixture().await;
    let mut a = initialized(&f).await;
    let _ = start(&mut f, &a).await;
    f.transport.unbind(&target().session_id);
    assert_eq!(a.recv().await.unwrap_err(), AcpPortError::StaleBinding);
    a.close().await.unwrap();
    assert!(f.seen.try_recv().is_err());
    drop(f.incoming);
    f.task.await.unwrap();
    let f = fixture().await;
    let mut a = initialized(&f).await;
    let sender = a.sender();
    let mut pending = Box::pin(a.recv());
    assert!(futures::poll!(&mut pending).is_pending());
    sender.revoke();
    assert!(pending.await.unwrap().is_none());
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn raw_and_legacy_starts_share_the_existing_busy_boundary() {
    let mut f = fixture().await;
    let a = initialized(&f).await;
    let transport = f.transport.clone();
    let legacy = tokio::spawn(async move {
        transport
            .prompt(&target().session_id, "legacy".into())
            .await
    });
    let wire = f.seen.recv().await.unwrap();
    let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
        .as_u64()
        .unwrap();
    assert!(
        a.sender().send(prompt()).await.is_err(),
        "existing legacy start owns the same lock"
    );
    assert!(f.seen.try_recv().is_err());
    f.incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"legacy"}}}}}}"#
        ))
        .await
        .unwrap();
    legacy.await.unwrap().unwrap();
    assert!(
        a.sender().send(prompt()).await.is_err(),
        "actual native active turn, not just mutex, excludes raw start"
    );
    assert!(f.seen.try_recv().is_err());
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

struct DiscardEvents;
#[async_trait::async_trait]
impl nexus_contracts::ports::EventSink for DiscardEvents {
    async fn emit(&self, _: nexus_contracts::WsEvent) {}
}
struct CountApprovals(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl nexus_harness_codex::ApprovalHandler for CountApprovals {
    async fn ask(&self, _: &nexus_contracts::SessionId, _: &str, _: &Value) -> Value {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        serde_json::json!({"decision":"decline"})
    }
}
#[tokio::test]
async fn native_callback_is_answered_only_once_by_the_existing_forwarder() {
    let mut f = fixture().await;
    let approvals = Arc::new(CountApprovals(std::sync::atomic::AtomicUsize::new(0)));
    let forwarder = nexus_harness_codex::app_server::spawn_codex_forwarder(
        target().session_id,
        f.client.clone(),
        Arc::new(DiscardEvents),
        approvals.clone(),
        f.transport.turn_tracker(),
    );
    let mut a = initialized(&f).await;
    let id = start(&mut f, &a).await;
    f.incoming.send(r#"{"id":1234,"method":"item/commandExecution/requestApproval","params":{"threadId":"private-thread","turnId":"owned","itemId":"tool","command":"pwd"}}"#.into()).await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(3), f.seen.recv())
        .await
        .unwrap()
        .unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["id"], 1234);
    assert_eq!(answer["result"]["decision"], "decline");
    f.incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    f.incoming.send(r#"{"method":"turn/completed","params":{"threadId":"private-thread","turn":{"id":"owned","status":"completed"}}}"#.into()).await.unwrap();
    assert_eq!(
        next(&mut a).await.value()["result"]["stopReason"],
        "end_turn"
    );
    assert_eq!(approvals.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(f.seen.try_recv().is_err());
    a.close().await.unwrap();
    forwarder.abort();
    let _ = forwarder.await;
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn early_candidate_count_bytes_and_frame_overflow_are_visible_stream_gaps() {
    for (count, bytes) in [(70, 1), (9, 4 << 20), (1, (16 << 20) + 1)] {
        let mut f = fixture().await;
        let mut a = initialized(&f).await;
        let id = start(&mut f, &a).await;
        let delta = "x".repeat(bytes);
        for index in 0..count {
            f.incoming.send(format!(r#"{{"method":"item/agentMessage/delta","params":{{"threadId":"private-thread","turnId":"foreign-{index}","itemId":"i","delta":"{delta}"}}}}"#)).await.unwrap();
        }
        f.incoming
            .send(format!(
                r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
            ))
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(15), a.recv())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error,
            AcpPortError::StreamGap,
            "count={count}, bytes={bytes}"
        );
        a.close().await.unwrap();
        drop(f.incoming);
        f.task.await.unwrap();
    }
}

#[tokio::test]
async fn default_denial_has_no_native_effect_and_trusted_attach_is_a_limited_profile() {
    let mut f = fixture().await;
    for setting in [None, Some("deny")] {
        assert!(matches!(
            f.transport
                .acp_session_port_from_setting(setting)
                .unwrap()
                .attach_acp(&caller(), &target())
                .await,
            Err(AcpPortError::Unsupported)
        ));
    }
    for setting in [
        "",
        "true",
        "existing-unattended ",
        "auto-approve",
        "danger-full-access",
    ] {
        assert!(f
            .transport
            .acp_session_port_from_setting(Some(setting))
            .is_err());
    }
    assert!(matches!(
        CodexAcpSessionPort::new(f.transport.clone())
            .attach_acp(&caller(), &target())
            .await,
        Err(AcpPortError::Unsupported)
    ));
    assert!(f.seen.try_recv().is_err());
    let mut mismatch = target();
    mismatch.session_id = "different".into();
    assert!(matches!(
        CodexAcpSessionPort::with_unattended_policy(f.transport.clone(), Arc::new(|_, _| true))
            .attach_acp(&caller(), &mismatch)
            .await,
        Err(AcpPortError::InvalidTarget)
    ));
    let a = attached(&f).await;
    assert_eq!(
        a.profile().backend,
        nexus_contracts::AcpSessionBackend::StructuredBridge
    );
    assert_eq!(
        a.profile()
            .send_methods
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["initialize", "session/prompt"]
    );
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

#[tokio::test]
async fn ordered_text_tools_and_correlated_terminal_are_not_start_ack() {
    let mut f = fixture().await;
    let mut a = attached(&f).await;
    let init = parse(
        r#"{"jsonrpc":"2.0","id":1e0,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}"#,
    );
    a.sender().send(init.clone()).await.unwrap();
    let initialized = next(&mut a).await;
    initialized.validate_response_to(&init).unwrap();
    assert!(initialized.raw_json().contains(r#""id":1e0"#));
    let prompt = parse(
        r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"first 🦀"},{"type":"text","text":"second"}],"_meta":{"n":1e0,"null":null,"$serde_json::private::Number":"ordinary"}}}"#,
    );
    a.sender().send(prompt.clone()).await.unwrap();
    let wire = f.seen.recv().await.unwrap();
    let native: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(native["params"]["threadId"], "private-thread");
    assert_eq!(native["params"]["input"][0]["text"], "first 🦀");
    assert_eq!(native["params"]["input"][1]["text"], "second");
    let early = r#"{"method":"item/agentMessage/delta","params":{"threadId":"private-thread","turnId":"owned","itemId":"i","delta":"early 🦀","_meta":{"n":1e0,"null":null}}}"#;
    f.incoming.send(r#"{"method":"error","params":{"threadId":"private-thread","turnId":"owned","willRetry":true,"error":{"message":"retry is not terminal"}}}"#.into()).await.unwrap();
    f.incoming.send(early.into()).await.unwrap();
    f.incoming.send(r#"{"method":"item/agentMessage/delta","params":{"threadId":"private-thread","turnId":"human","itemId":"h","delta":"NEVER"}}"#.into()).await.unwrap();
    let tool = r#"{"method":"item/started","params":{"threadId":"private-thread","turnId":"owned","item":{"id":"tool","type":"commandExecution","command":"pwd","status":"inProgress"}}}"#;
    f.incoming.send(tool.into()).await.unwrap();
    let ack = format!(
        r#"{{"id":{},"result":{{"turn":{{"id":"owned","status":"inProgress"}}}}}}"#,
        native["id"]
    );
    f.incoming.send(ack.clone()).await.unwrap();
    let update = next(&mut a).await;
    assert_eq!(
        update.value()["params"]["update"]["_meta"]["nexus"]["codexNative"]["method"],
        "item/agentMessage/delta"
    );
    assert!(update.value()["params"]["update"]["_meta"]
        .get("codexNative")
        .is_none());
    assert_eq!(
        update.value()["params"]["update"]["content"]["text"],
        "early 🦀"
    );
    assert!(update.raw_json().contains(early));
    let update = next(&mut a).await;
    assert_eq!(
        update.value()["params"]["update"]["sessionUpdate"],
        "tool_call"
    );
    // Later owned updates are streamed once, untruncated. Neither child-thread,
    // human-turn nor an unknown native item kind is invented as assistant text.
    for foreign in [
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"child","turnId":"owned","itemId":"c","delta":"NEVER CHILD"}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"private-thread","turnId":"human","itemId":"h","delta":"NEVER HUMAN"}}"#,
        r#"{"method":"item/started","params":{"threadId":"private-thread","turnId":"owned","item":{"id":"future","type":"futureNativeKind","text":"NEVER INVENT"}}}"#,
    ] {
        f.incoming.send(foreign.into()).await.unwrap();
    }
    let long_text = "🦀".repeat(3000);
    f.incoming.send(format!(r#"{{"method":"item/agentMessage/delta","params":{{"threadId":"private-thread","turnId":"owned","itemId":"later","delta":"{long_text}"}}}}"#)).await.unwrap();
    let completed = r#"{"method":"item/completed","params":{"threadId":"private-thread","turnId":"owned","item":{"id":"tool","type":"commandExecution","status":"completed","aggregatedOutput":"complete output","_meta":{"n":1e0,"null":null}}}}"#;
    f.incoming.send(completed.into()).await.unwrap();
    assert_eq!(
        next(&mut a).await.value()["params"]["update"]["content"]["text"],
        long_text
    );
    let tool_result = next(&mut a).await;
    assert_eq!(
        tool_result.value()["params"]["update"]["_meta"]["nexus"]["codexNative"]["method"],
        "item/completed"
    );
    assert_eq!(
        tool_result.value()["params"]["update"]["sessionUpdate"],
        "tool_call_update"
    );
    assert_eq!(
        tool_result.value()["params"]["update"]["status"],
        "completed"
    );
    assert!(tool_result.raw_json().contains(completed));
    let mut pending = Box::pin(a.recv());
    assert!(
        futures::poll!(&mut pending).is_pending(),
        "start ACK must not produce prompt response after observed updates"
    );
    drop(pending);
    let terminal = r#"{"method":"turn/completed","params":{"threadId":"private-thread","turn":{"id":"owned","status":"interrupted","error":null,"_meta":{"n":1e0}}}}"#;
    f.incoming.send(terminal.into()).await.unwrap();
    let response = next(&mut a).await;
    response.validate_response_to(&prompt).unwrap();
    assert_eq!(response.value()["result"]["stopReason"], "cancelled");
    assert!(response.raw_json().contains(terminal));
    assert!(response.raw_json().contains(&ack));
    assert!(response.raw_json().contains(r#""id":9007199254740993"#));
    assert_eq!(f.client.attached_threads(), vec!["private-thread"]);
    assert!(
        f.seen.try_recv().is_err(),
        "no duplicate, new thread or interrupt"
    );
    a.close().await.unwrap();
    drop(f.incoming);
    f.task.await.unwrap();
}

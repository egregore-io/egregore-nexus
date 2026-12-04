// Pending tests for raw_turn.rs, unconnected while the Cargo target is leased.
use super::super::super::client::CodexAppServerClient;
use super::super::super::raw_requests::{NativeReply, RawRequestError};
use super::super::super::raw_terminal::{NativeOutcome, TerminalStatus};
use super::super::super::turn_completion::CodexTurnTracker;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn older_bound_terminal_cannot_free_another_unacknowledged_raw_start() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let raw = client.capture_raw_turn().unwrap();
    let params = r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#;
    let mut first = raw.prepare(params).unwrap();
    first.emit().await.unwrap();
    let id = serde_json::from_str::<Value>(&seen.recv().await.unwrap()).unwrap()["id"]
        .as_u64()
        .unwrap();
    incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"first"}}}}}}"#
        ))
        .await
        .unwrap();
    first.reply().await.unwrap();
    let mut second = raw.prepare(params).unwrap();
    second.emit().await.unwrap();
    let id = serde_json::from_str::<Value>(&seen.recv().await.unwrap()).unwrap()["id"]
        .as_u64()
        .unwrap();
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"first","status":"completed"}}}"#.into()).await.unwrap();
    first.terminal().await.unwrap();
    assert!(
        raw.start_unsettled(),
        "another actual allocated start is still awaiting its own proof"
    );
    incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"second"}}}}}}"#
        ))
        .await
        .unwrap();
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"second","status":"completed"}}}"#.into()).await.unwrap();
    second.terminal().await.unwrap();
    assert!(!raw.start_unsettled());
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn ordered_updates_wait_for_exact_start_proof_and_precede_terminal() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    let mut turn = captured
        .prepare(r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#)
        .unwrap();
    turn.emit().await.unwrap();
    let wire = seen.recv().await.unwrap();
    let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
        .as_u64()
        .unwrap();
    let early = r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread","turnId":"owned","itemId":"i","delta":"early 🦀","_meta":{"n":1e0,"null":null}}}"#;
    let tool = r#"{"method":"item/started","params":{"threadId":"thread","turnId":"owned","item":{"type":"commandExecution","id":"tool","command":"pwd"}}}"#;
    incoming.send(early.to_owned()).await.unwrap();
    incoming.send(r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread","turnId":"human","itemId":"h","delta":"never"}}"#.to_owned()).await.unwrap();
    incoming.send(tool.to_owned()).await.unwrap();
    incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    turn.reply().await.unwrap(); // actual observer barrier, not a timer
    assert_eq!(turn.next_update().await.unwrap().unwrap().raw(), early);
    assert_eq!(turn.next_update().await.unwrap().unwrap().raw(), tool);
    let late = r#"{"method":"item/completed","params":{"threadId":"thread","turnId":"owned","item":{"type":"commandExecution","id":"tool","status":"completed","aggregatedOutput":"done"}}}"#;
    incoming.send(late.to_owned()).await.unwrap();
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"completed"}}}"#.to_owned()).await.unwrap();
    assert_eq!(turn.next_update().await.unwrap().unwrap().raw(), late);
    assert!(turn.next_update().await.unwrap().is_none());
    assert!(matches!(
        turn.terminal().await,
        Ok(NativeOutcome::Terminal {
            status: TerminalStatus::Completed,
            ..
        })
    ));
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
async fn fixture() -> (
    Arc<CodexAppServerClient>,
    CodexTurnTracker,
    mpsc::Receiver<String>,
    mpsc::Sender<String>,
    tokio::task::JoinHandle<()>,
) {
    let (client, owner, requests, incoming, task, _) = published_fixture().await;
    (client, owner, requests, incoming, task)
}

#[cfg(unix)]
async fn published_fixture() -> (
    Arc<CodexAppServerClient>,
    CodexTurnTracker,
    mpsc::Receiver<String>,
    mpsc::Sender<String>,
    tokio::task::JoinHandle<()>,
    crate::CodexAppServerTransport,
) {
    let path = std::env::temp_dir().join(format!(
        "nexus-raw-turn-{}.sock",
        nexus_common::new_binding_id()
    ));
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let server_path = path.clone();
    let (seen, requests) = mpsc::channel(32);
    let (incoming, mut outgoing) = mpsc::channel::<String>(4);
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        loop {
            tokio::select! {
                frame = outgoing.recv() => match frame {
                    Some(frame) => if socket.send(Message::Text(frame.into())).await.is_err() { break; },
                    None => { let _ = socket.close(None).await; break; }
                },
                frame = socket.next() => match frame {
                    Some(Ok(Message::Text(text))) => {
                        let value: Value = serde_json::from_str(&text).unwrap();
                        match value["method"].as_str() {
                            Some("initialize") => socket.send(Message::Text(format!(r#"{{"id":{},"result":{{"userAgent":"fixture"}}}}"#, value["id"]).into())).await.unwrap(),
                            Some("initialized") => {},
                            Some("thread/start") => socket.send(Message::Text(format!(r#"{{"id":{},"result":{{"thread":{{"id":"thread"}}}}}}"#, value["id"]).into())).await.unwrap(),
                            _ => if seen.send(text.to_string()).await.is_err() { break; },
                        }
                    },
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }
        let _ = std::fs::remove_file(server_path);
    });
    let transport = crate::CodexAppServerTransport::new();
    let session = nexus_contracts::SessionId("runtime".into());
    let owner = transport.begin_binding(&session, None);
    let client = Arc::new(
        CodexAppServerClient::connect_with_tracker(&path, "fixture", owner.clone())
            .await
            .unwrap(),
    );
    assert_eq!(client.thread_start().await.unwrap(), "thread");
    assert!(transport.publish_binding(&session, &owner, client.clone(), "thread".into()));
    (client, owner, requests, incoming, task, transport)
}

#[cfg(unix)]
#[tokio::test]
async fn denied_port_never_activates_raw_and_ack_releases_native_start_lock_before_terminal() {
    use nexus_contracts::{acp::AcpMessage, AcpSessionPort, AcpSessionTarget, Caller, Tier};
    let (client, _owner, mut seen, incoming, task, transport) = published_fixture().await;
    let target = AcpSessionTarget {
        agent_id: "a".into(),
        runtime_id: "runtime".into(),
        session_id: "runtime".into(),
        conversation_id: Some("primary".into()),
    };
    let caller = Caller {
        agent_id: None,
        session: "op".into(),
        name: "op".into(),
        project: "test".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    assert!(client.raw_turns.lock().unwrap().is_none());
    assert!(crate::CodexAcpSessionPort::new(transport.clone())
        .attach_acp(&caller, &target)
        .await
        .is_err());
    assert!(
        client.raw_turns.lock().unwrap().is_none(),
        "default denial installs zero observers"
    );
    assert!(seen.try_recv().is_err());
    let mut invalid = target.clone();
    invalid.agent_id = "".into();
    assert!(crate::CodexAcpSessionPort::with_unattended_policy(
        transport.clone(),
        Arc::new(|_, _| true)
    )
    .attach_acp(&caller, &invalid)
    .await
    .is_err());
    assert!(
        client.raw_turns.lock().unwrap().is_none(),
        "invalid public target also installs zero observers"
    );
    let mut a = crate::CodexAcpSessionPort::with_unattended_policy(
        transport.clone(),
        Arc::new(|_, _| true),
    )
    .attach_acp(&caller, &target)
    .await
    .unwrap();
    a.sender()
        .send(
            AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}"#,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    a.recv().await.unwrap().unwrap();
    a.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"go"}]}}"#).unwrap()).await.unwrap();
    let wire = seen.recv().await.unwrap();
    let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
        .as_u64()
        .unwrap();
    let binding = transport.capture_acp_binding(&target.session_id).unwrap();
    assert!(binding.start_lock.try_lock().is_err());
    incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned"}}}}}}"#
        ))
        .await
        .unwrap();
    incoming.send(r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread","turnId":"owned","itemId":"i","delta":"ACK barrier"}}"#.into()).await.unwrap();
    a.recv().await.unwrap().unwrap();
    assert!(
        binding.start_lock.try_lock().is_ok(),
        "native ACK releases legacy start mutex even during a long turn"
    );
    assert_eq!(
        binding.tracker.active_turn_id("thread").as_deref(),
        Some("owned")
    );
    a.close().await.unwrap();
    assert!(
        seen.try_recv().is_err(),
        "close never interrupts the live native turn"
    );
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn actual_same_client_raw_start_returns_native_terminal_not_start_ack() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    let raw_params = r#"{"threadId":"thread","input":[{"type":"text","text":"first"},{"type":"text","text":"second"}],"_meta":{"exact":9007199254740993,"spelling":1e0,"nullable":null}}"#;
    let mut turn = captured.prepare(raw_params).unwrap();
    turn.emit().await.unwrap();
    let wire = tokio::time::timeout(Duration::from_secs(2), seen.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(wire.contains(raw_params));
    let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
        .as_u64()
        .unwrap();
    let start = format!(
        r#"{{"id":{id},"result":{{"turn":{{"id":"owned","status":"inProgress","items":[]}}}}}}"#
    );
    incoming.send(start.clone()).await.unwrap();
    let NativeReply::Result(reply) = turn.reply().await.unwrap() else {
        panic!("start result")
    };
    assert_eq!(reply.raw(), start);
    let mut terminal = Box::pin(turn.terminal());
    assert!(futures::poll!(terminal.as_mut()).is_pending());
    let foreign = r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"legacy","status":"completed"}}}"#;
    incoming.send(foreign.to_owned()).await.unwrap();
    assert!(futures::poll!(terminal.as_mut()).is_pending());
    let exact = r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"interrupted","error":null,"_meta":{"number":1e0}}}}"#;
    incoming.send(exact.to_owned()).await.unwrap();
    let NativeOutcome::Terminal {
        status,
        request,
        start: actual_start,
        terminal: actual_terminal,
    } = tokio::time::timeout(Duration::from_secs(2), terminal)
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("terminal")
    };
    assert_eq!(status, TerminalStatus::Interrupted);
    assert_eq!(request.raw(), wire);
    assert_eq!(actual_start.raw(), start);
    assert_eq!(actual_terminal.raw(), exact);
    assert_eq!(client.attached_threads(), vec!["thread"]);
    assert!(
        seen.try_recv().is_err(),
        "no new thread/runtime or implicit cancel"
    );
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn terminal_before_start_reply_and_native_start_failure_are_exact_not_synthetic() {
    for native_error in [false, true] {
        let (client, _owner, mut seen, incoming, task) = fixture().await;
        let captured = client.capture_raw_turn().unwrap();
        let mut turn = captured
            .prepare(r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#)
            .unwrap();
        turn.emit().await.unwrap();
        let wire = seen.recv().await.unwrap();
        let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
            .as_u64()
            .unwrap();
        let terminal = r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"failed","error":{"message":"exact failure","data":{"nullable":null,"number":1e0}}}}}"#;
        incoming.send(terminal.to_owned()).await.unwrap();
        let response = if native_error {
            format!(
                r#"{{"id":{id},"error":{{"code":-32000,"message":"native denied","data":{{"exact":9007199254740993}}}}}}"#
            )
        } else {
            format!(r#"{{"id":{id},"result":{{"turn":{{"id":"owned","status":"inProgress"}}}}}}"#)
        };
        incoming.send(response.clone()).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), turn.terminal())
            .await
            .unwrap()
            .unwrap();
        match result {
            NativeOutcome::Terminal {
                status: TerminalStatus::Failed,
                terminal: evidence,
                ..
            } if !native_error => assert_eq!(evidence.raw(), terminal),
            NativeOutcome::StartRejected {
                response: evidence, ..
            } if native_error => assert_eq!(evidence.raw(), response),
            _ => panic!("exact native terminal or native start error"),
        }
        drop(incoming);
        task.await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stale_capture_and_unsupported_content_or_context_submit_nothing() {
    let (client, owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    for invalid in [
        r#"{"threadId":"other","input":[{"type":"text","text":"no"}]}"#,
        r#"{"threadId":"thread","input":[{"type":"text","text":"no"},{"type":"image","url":"data:image/png;base64,AA=="}]}"#,
    ] {
        assert!(captured.prepare(invalid).is_err());
    }
    let mut turn = captured
        .prepare(r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#)
        .unwrap();
    owner.revoke_owner();
    assert!(matches!(turn.emit().await, Err(RawRequestError::Closed)));
    assert!(seen.try_recv().is_err());
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn reply_and_terminal_evidence_share_one_operation_charge_without_early_release() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    let params = r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#;
    let mut turns = Vec::new();
    let mut replies = Vec::new();
    for number in 0..8 {
        let mut turn = captured.prepare(params).unwrap();
        turn.emit().await.unwrap();
        let wire = seen.recv().await.unwrap();
        let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
            .as_u64()
            .unwrap();
        incoming.send(format!(r#"{{"id":{id},"result":{{"turn":{{"id":"owned-{number}","status":"inProgress"}}}}}}"#)).await.unwrap();
        replies.push(turn.reply().await.unwrap());
        turns.push(turn);
    }
    assert!(matches!(
        captured.prepare(params),
        Err(RawRequestError::Capacity)
    ));
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned-0","status":"completed"}}}"#.into()).await.unwrap();
    let first = turns.remove(0);
    let outcome = tokio::time::timeout(Duration::from_secs(2), first.terminal())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        captured.prepare(params),
        Err(RawRequestError::Capacity)
    ));
    replies.remove(0);
    assert!(
        matches!(captured.prepare(params), Err(RawRequestError::Capacity)),
        "terminal evidence still holds the shared operation slot"
    );
    drop(outcome);
    drop(captured.prepare(params).unwrap());
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn dropped_admitted_turns_keep_shared_slots_after_start_reply_until_native_terminal() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    let params = r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#;
    for number in 0..8 {
        let mut turn = captured.prepare(params).unwrap();
        turn.emit().await.unwrap();
        let wire = seen.recv().await.unwrap();
        let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
            .as_u64()
            .unwrap();
        incoming.send(format!(r#"{{"id":{id},"result":{{"turn":{{"id":"abandoned-{number}","status":"inProgress"}}}}}}"#)).await.unwrap();
        drop(turn.reply().await.unwrap());
        drop(turn);
    }
    assert!(matches!(
        captured.prepare(params),
        Err(RawRequestError::Capacity)
    ));
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"abandoned-0","status":"completed"}}}"#.into()).await.unwrap();
    let mut reusable = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while reusable.is_none() {
            match captured.prepare(params) {
                Ok(turn) => reusable = Some(turn),
                Err(RawRequestError::Capacity) => tokio::task::yield_now().await,
                _ => panic!("slot release"),
            }
        }
    })
    .await
    .unwrap();
    drop(reusable);
    assert!(
        seen.try_recv().is_err(),
        "close/drop sends no native cancel"
    );
    drop(incoming);
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn duplicate_emit_cannot_replace_the_original_terminal_waiter() {
    let (client, _owner, mut seen, incoming, task) = fixture().await;
    let captured = client.capture_raw_turn().unwrap();
    let mut turn = captured
        .prepare(r#"{"threadId":"thread","input":[{"type":"text","text":"test"}]}"#)
        .unwrap();
    turn.emit().await.unwrap();
    let wire = seen.recv().await.unwrap();
    let id = serde_json::from_str::<Value>(&wire).unwrap()["id"]
        .as_u64()
        .unwrap();
    assert!(matches!(
        turn.emit().await,
        Err(RawRequestError::AlreadyEmitted)
    ));
    incoming
        .send(format!(
            r#"{{"id":{id},"result":{{"turn":{{"id":"owned","status":"inProgress"}}}}}}"#
        ))
        .await
        .unwrap();
    incoming.send(r#"{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"completed"}}}"#.into()).await.unwrap();
    assert!(matches!(
        turn.terminal().await.unwrap(),
        NativeOutcome::Terminal {
            status: TerminalStatus::Completed,
            ..
        }
    ));
    assert!(seen.try_recv().is_err());
    drop(incoming);
    task.await.unwrap();
}

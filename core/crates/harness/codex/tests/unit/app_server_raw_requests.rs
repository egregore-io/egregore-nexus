// Pending unit tests for jsonrpc.rs; not connected while another worker owns Cargo.
use super::super::super::raw_requests::{NativeReply, RawRequestClass, RawRequestError};
use super::*;

async fn raw_pair() -> (
    JsonRpc,
    mpsc::Receiver<String>,
    mpsc::Sender<String>,
    tokio::task::JoinHandle<()>,
) {
    let (client, server) = tokio::io::duplex(1024);
    let (seen, requests) = mpsc::channel(32);
    let (incoming, mut frames) = mpsc::channel::<String>(4);
    let task = tokio::spawn(async move {
        let mut socket = tokio_tungstenite::accept_async(server).await.unwrap();
        loop {
            tokio::select! {
                frame = frames.recv() => match frame {
                    Some(frame) => if socket.send(Message::Text(frame.into())).await.is_err() { break; },
                    None => { let _ = socket.close(None).await; break; }
                },
                next = socket.next() => match next {
                    Some(Ok(Message::Text(text))) => if seen.send(text.to_string()).await.is_err() { break; },
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    });
    let rpc = JsonRpc::connect_stream(UDS_WEBSOCKET_HANDSHAKE_URL, Box::new(client), None)
        .await
        .unwrap();
    (rpc, requests, incoming, task)
}

async fn receive(requests: &mut mpsc::Receiver<String>) -> String {
    tokio::time::timeout(Duration::from_secs(2), requests.recv())
        .await
        .unwrap()
        .unwrap()
}

fn id(raw: &str) -> u64 {
    serde_json::from_str::<Value>(raw).unwrap()["id"]
        .as_u64()
        .unwrap()
}

#[tokio::test]
async fn raw_params_and_native_result_or_error_keep_original_tokens() {
    for native_error in [false, true] {
        let (rpc, mut seen, incoming, task) = raw_pair().await;
        let params = r#"{ "unknown":{"number":1e0,"exact":9007199254740993,"nullable":null,"$serde_json::private::Number":"ordinary"},"input":[] }"#;
        let mut request = rpc
            .prepare_raw_request(RawRequestClass::Data, "fixture/start", params)
            .unwrap();
        rpc.emit_raw(&mut request, |prepared, submit| {
            assert!(prepared.raw_request().contains(params));
            submit()
        })
        .await
        .unwrap();
        let wire = receive(&mut seen).await;
        assert!(wire.contains(params));
        let response = if native_error {
            format!(
                r#"{{"id":{},"error":{{"code":-32042,"message":"native denied","data":{{"number":1e0,"nullable":null}}}}}}"#,
                id(&wire)
            )
        } else {
            format!(
                r#"{{"id":{},"result":{{"number":1e0,"exact":9007199254740993,"nullable":null}}}}"#,
                id(&wire)
            )
        };
        incoming.send(response.clone()).await.unwrap();
        let reply = request.reply().await.unwrap();
        let evidence = match reply {
            NativeReply::Result(evidence) if !native_error => evidence,
            NativeReply::Error(evidence) if native_error => evidence,
            _ => panic!("native error must not become local unknown or successful result"),
        };
        assert_eq!(evidence.raw(), response);
        assert_eq!(evidence.request_raw(), wire);
        drop(evidence);
        drop(incoming);
        task.await.unwrap();
    }
}

#[tokio::test]
async fn invalid_raw_params_have_zero_native_effect_and_do_not_poison_a_following_request() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    for invalid in ["null", "[]", "true", "1", "not-json", r#"{"x":1,"x":2}"#] {
        assert!(matches!(
            rpc.prepare_raw_request(RawRequestClass::Data, "fixture/start", invalid),
            Err(RawRequestError::InvalidParams)
        ));
    }
    assert!(seen.try_recv().is_err());
    let mut valid = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut valid, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    assert_eq!(id(&wire), 1);
    incoming
        .send(format!(r#"{{"id":{},"result":null}}"#, id(&wire)))
        .await
        .unwrap();
    assert!(matches!(
        valid.reply().await.unwrap(),
        NativeReply::Result(_)
    ));
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn reversed_preparation_and_legacy_requests_share_the_checked_emission_allocator() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut first_prepared = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/first", "{}")
        .unwrap();
    let mut second_prepared = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/second", "{}")
        .unwrap();
    rpc.emit_raw(&mut second_prepared, |_, submit| submit())
        .await
        .unwrap();
    let second = receive(&mut seen).await;
    let mut legacy = Box::pin(rpc.request("fixture/legacy", Value::Null));
    assert!(futures::poll!(legacy.as_mut()).is_pending());
    let legacy_wire = receive(&mut seen).await;
    rpc.emit_raw(&mut first_prepared, |_, submit| submit())
        .await
        .unwrap();
    let first = receive(&mut seen).await;
    assert_eq!([id(&second), id(&legacy_wire), id(&first)], [1, 2, 3]);
    for wire in [&first, &second, &legacy_wire] {
        incoming
            .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(wire)))
            .await
            .unwrap();
    }
    assert!(legacy.await.unwrap().is_object());
    assert!(matches!(
        first_prepared.reply().await.unwrap(),
        NativeReply::Result(_)
    ));
    assert!(matches!(
        second_prepared.reply().await.unwrap(),
        NativeReply::Result(_)
    ));
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn abandoned_admitted_requests_keep_slots_until_actual_native_settlement() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut ids = Vec::new();
    for _ in 0..8 {
        let mut request = rpc
            .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
            .unwrap();
        rpc.emit_raw(&mut request, |_, submit| submit())
            .await
            .unwrap();
        ids.push(id(&receive(&mut seen).await));
        drop(request);
    }
    assert!(matches!(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/full", "{}"),
        Err(RawRequestError::Capacity)
    ));
    let mut control = rpc
        .prepare_raw_request(RawRequestClass::Control, "fixture/control", "{}")
        .unwrap();
    rpc.emit_raw(&mut control, |_, submit| submit())
        .await
        .unwrap();
    let control_wire = receive(&mut seen).await;
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&control_wire)))
        .await
        .unwrap();
    drop(control.reply().await.unwrap());
    incoming
        .send(format!(
            r#"{{"id":{},"error":{{"code":-32000,"message":"late failure"}}}}"#,
            ids[0]
        ))
        .await
        .unwrap();
    let mut available = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while available.is_none() {
            match rpc.prepare_raw_request(RawRequestClass::Data, "fixture/reused", "{}") {
                Ok(request) => available = Some(request),
                Err(RawRequestError::Capacity) => tokio::task::yield_now().await,
                _ => panic!("capacity release"),
            }
        }
    })
    .await
    .unwrap();
    drop(available);
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn returned_native_reply_holds_the_shared_operation_slot_until_dropped() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut held = Vec::new();
    for _ in 0..8 {
        let mut request = rpc
            .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
            .unwrap();
        rpc.emit_raw(&mut request, |_, submit| submit())
            .await
            .unwrap();
        let wire = receive(&mut seen).await;
        incoming
            .send(format!(
                r#"{{"id":{},"result":{{"nullable":null}}}}"#,
                id(&wire)
            ))
            .await
            .unwrap();
        held.push(request.reply().await.unwrap());
    }
    assert!(matches!(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/full", "{}"),
        Err(RawRequestError::Capacity)
    ));
    held.pop();
    drop(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/reusable", "{}")
            .unwrap(),
    );
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn a_same_id_server_callback_is_not_a_raw_response_and_still_reaches_legacy_ingress() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut notes = rpc.notifications();
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    incoming
        .send(format!(
            r#"{{"id":{},"method":"fixture/callback","params":{{"nullable":null}}}}"#,
            id(&wire)
        ))
        .await
        .unwrap();
    let note = tokio::time::timeout(Duration::from_secs(2), notes.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(note.method, "fixture/callback");
    assert_eq!(note.id.unwrap().as_u64(), Some(id(&wire)));
    let mut reply = Box::pin(request.reply());
    assert!(futures::poll!(reply.as_mut()).is_pending());
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&wire)))
        .await
        .unwrap();
    assert!(matches!(reply.await.unwrap(), NativeReply::Result(_)));
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn eof_is_local_unknown_not_a_native_success_or_native_error() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    receive(&mut seen).await;
    drop(incoming);
    task.await.unwrap();
    assert!(matches!(
        request.reply().await,
        Err(RawRequestError::Unknown)
    ));
}

#[tokio::test]
async fn the_shared_allocator_never_wraps_into_a_reused_id() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    rpc.next_id.store(u64::MAX - 1, Ordering::Relaxed);
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    assert_eq!(id(&wire), u64::MAX - 1);
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&wire)))
        .await
        .unwrap();
    drop(request.reply().await.unwrap());
    assert!(rpc.request("fixture/legacy", Value::Null).await.is_err());
    let mut exhausted = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/exhausted", "{}")
        .unwrap();
    assert!(matches!(
        rpc.emit_raw(&mut exhausted, |_, submit| submit()).await,
        Err(RawRequestError::Closed)
    ));
    assert!(seen.try_recv().is_err());
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn unsubmitted_preparation_is_reusable_and_does_not_spend_native_ids() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    for _ in 0..128 {
        drop(
            rpc.prepare_raw_request(RawRequestClass::Data, "fixture/unemitted", "{}")
                .unwrap(),
        );
    }
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    assert_eq!(id(&wire), 1);
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&wire)))
        .await
        .unwrap();
    drop(request.reply().await.unwrap());
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn data_byte_exhaustion_cannot_spend_the_reserved_control_pool() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let large = format!(r#"{{"padding":"{}"}}"#, "x".repeat(8 << 20));
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(
            rpc.prepare_raw_request(RawRequestClass::Data, "fixture/large", &large)
                .unwrap(),
        );
    }
    assert!(matches!(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/large", &large),
        Err(RawRequestError::Capacity)
    ));
    let mut control = rpc
        .prepare_raw_request(RawRequestClass::Control, "fixture/control", "{}")
        .unwrap();
    rpc.emit_raw(&mut control, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&wire)))
        .await
        .unwrap();
    drop(control.reply().await.unwrap());
    drop(held);
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn owner_admission_is_synchronous_after_writer_readiness_and_revocation_submits_nothing() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let root = super::super::super::turn_completion::CodexTurnTracker::default();
    let owner = root.new_owner(Some("thread".into()));
    assert!(owner.publish_owner("thread"));
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    let writer = rpc.writer.lock().await;
    let called = std::sync::atomic::AtomicBool::new(false);
    let mut emission = Box::pin(rpc.emit_raw(&mut request, |_, submit| {
        called.store(true, Ordering::SeqCst);
        owner.admit(submit)
    }));
    assert!(futures::poll!(emission.as_mut()).is_pending());
    assert!(!called.load(Ordering::SeqCst));
    owner.revoke_owner();
    drop(writer);
    assert!(matches!(emission.await, Err(RawRequestError::Closed)));
    assert!(called.load(Ordering::SeqCst));
    assert!(seen.try_recv().is_err());
    drop(request);
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn a_malformed_raw_reply_is_unknown_and_cannot_be_corrected_into_success() {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    let wire = receive(&mut seen).await;
    incoming
        .send(format!(
            r#"{{"id":{},"result":{{}},"params":null}}"#,
            id(&wire)
        ))
        .await
        .unwrap();
    incoming
        .send(format!(r#"{{"id":{},"result":{{}}}}"#, id(&wire)))
        .await
        .unwrap();
    assert!(matches!(
        request.reply().await,
        Err(RawRequestError::Unknown)
    ));
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn a_null_native_error_is_unknown_not_correctable_success() {
    malformed_native_error_is_unknown("null").await;
}

#[tokio::test]
async fn a_string_native_error_code_is_unknown_not_correctable_success() {
    malformed_native_error_is_unknown(r#"{"code":"-32000","message":"denied"}"#).await;
}

#[tokio::test]
async fn a_native_error_without_message_is_unknown_not_correctable_success() {
    malformed_native_error_is_unknown(r#"{"code":-32000}"#).await;
}

async fn malformed_native_error_is_unknown(error: &str) {
    let (rpc, mut seen, incoming, task) = raw_pair().await;
    let mut notes = rpc.notifications();
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", "{}")
        .unwrap();
    rpc.emit_raw(&mut request, |_, submit| submit())
        .await
        .unwrap();
    let wire_id = id(&receive(&mut seen).await);
    let mut held = Vec::new();
    for _ in 0..7 {
        held.push(
            rpc.prepare_raw_request(RawRequestClass::Data, "fixture/held", "{}")
                .unwrap(),
        );
    }
    let mut reply = Box::pin(request.reply());
    // Foreign response IDs and same-ID native callbacks do not settle or poison
    // the owned request, even when their payload contains an error-shaped value.
    incoming
        .send(format!(r#"{{"id":{},"error":{error}}}"#, wire_id + 100))
        .await
        .unwrap();
    incoming
        .send(format!(
            r#"{{"id":{wire_id},"method":"fixture/callback","params":{{"error":{error}}}}}"#
        ))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), notes.recv())
            .await
            .unwrap()
            .unwrap()
            .method,
        "fixture/callback"
    );
    assert!(futures::poll!(reply.as_mut()).is_pending());
    incoming
        .send(format!(r#"{{"id":{wire_id},"error":{error}}}"#))
        .await
        .unwrap();
    incoming
        .send(r#"{"method":"fixture/barrier","params":{}}"#.into())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), notes.recv())
            .await
            .unwrap()
            .unwrap()
            .method,
        "fixture/barrier"
    );
    // Unknown wakes exactly once, but does not retire the uncertain correlation.
    assert!(matches!(
        futures::poll!(reply.as_mut()),
        std::task::Poll::Ready(Err(RawRequestError::Unknown))
    ));
    drop(reply);
    assert!(matches!(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/full", "{}"),
        Err(RawRequestError::Capacity)
    ));
    // Actual later settlement may release capacity, never revise the outcome.
    incoming
        .send(format!(r#"{{"id":{wire_id},"result":{{}}}}"#))
        .await
        .unwrap();
    incoming
        .send(r#"{"method":"fixture/settled","params":{}}"#.into())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), notes.recv())
            .await
            .unwrap()
            .unwrap()
            .method,
        "fixture/settled"
    );
    drop(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/reused", "{}")
            .unwrap(),
    );
    drop(held);
    drop(incoming);
    task.await.unwrap();
}

#[tokio::test]
async fn cancelling_a_partial_flush_preserves_the_exact_admission_without_retry_or_early_release() {
    let (client, server) = tokio::io::duplex(1024);
    let gate = Arc::new(tokio::sync::Notify::new());
    let read_gate = gate.clone();
    let (seen, mut frames) = mpsc::channel(4);
    let (close, closed) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut socket = tokio_tungstenite::accept_async(server).await.unwrap();
        read_gate.notified().await;
        while let Some(Ok(Message::Text(raw))) = socket.next().await {
            let native_id = id(&raw);
            seen.send(raw.to_string()).await.unwrap();
            socket
                .send(Message::Text(
                    format!(r#"{{"id":{native_id},"result":{{}}}}"#).into(),
                ))
                .await
                .unwrap();
            closed.await.unwrap();
            break;
        }
        let _ = socket.close(None).await;
    });
    let rpc = JsonRpc::connect_stream(UDS_WEBSOCKET_HANDSHAKE_URL, Box::new(client), None)
        .await
        .unwrap();
    let params = format!(r#"{{"padding":"{}"}}"#, "x".repeat(128 << 10));
    let mut request = rpc
        .prepare_raw_request(RawRequestClass::Data, "fixture/start", &params)
        .unwrap();
    let admitted = std::sync::atomic::AtomicBool::new(false);
    let mut emission = Box::pin(rpc.emit_raw(&mut request, |_, submit| {
        let result = submit();
        admitted.store(true, Ordering::SeqCst);
        result
    }));
    assert!(futures::poll!(emission.as_mut()).is_pending());
    assert!(admitted.load(Ordering::SeqCst));
    drop(emission);
    assert!(matches!(
        rpc.emit_raw(&mut request, |_, submit| submit()).await,
        Err(RawRequestError::AlreadyEmitted)
    ));
    drop(request);
    let mut held = Vec::new();
    for _ in 0..7 {
        held.push(
            rpc.prepare_raw_request(RawRequestClass::Data, "fixture/held", "{}")
                .unwrap(),
        );
    }
    assert!(matches!(
        rpc.prepare_raw_request(RawRequestClass::Data, "fixture/full", "{}"),
        Err(RawRequestError::Capacity)
    ));
    gate.notify_one();
    // Flush the previously admitted frame; this never re-submits that request.
    rpc.notify("fixture/flush", Value::Null).await.unwrap();
    let actual = receive(&mut frames).await;
    assert_eq!(id(&actual), 1);
    assert!(actual.contains(&params));
    let mut reusable = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while reusable.is_none() {
            match rpc.prepare_raw_request(RawRequestClass::Data, "fixture/reusable", "{}") {
                Ok(request) => reusable = Some(request),
                Err(RawRequestError::Capacity) => tokio::task::yield_now().await,
                _ => panic!("slot release"),
            }
        }
    })
    .await
    .unwrap();
    drop(reusable);
    drop(held);
    close.send(()).unwrap();
    server.await.unwrap();
}

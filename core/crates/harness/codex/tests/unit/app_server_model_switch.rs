use super::*;
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

struct Request {
    method: String,
    params: Value,
    respond: oneshot::Sender<Vec<Value>>,
}

async fn bind_mock(
    transport: &CodexAppServerTransport,
    session: &SessionId,
) -> mpsc::UnboundedReceiver<Request> {
    let (client, receiver) = mock_connection().await;
    transport.bind(session.clone(), client, "root".into());
    receiver
}

async fn mock_connection() -> (Arc<CodexAppServerClient>, mpsc::UnboundedReceiver<Request>) {
    mock_connection_readback(false).await
}

async fn mock_connection_readback(
    expose_readback: bool,
) -> (Arc<CodexAppServerClient>, mpsc::UnboundedReceiver<Request>) {
    let (client, server) = tokio::io::duplex(8192);
    let (requests, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut socket = tokio_tungstenite::accept_async(server).await.unwrap();
        while let Some(Ok(Message::Text(raw))) = socket.next().await {
            let request: Value = serde_json::from_str(&raw).unwrap();
            // Old schedules have no configured readback metadata. New controls
            // expose this independent request and supply the native response.
            if !expose_readback && request["method"] == "thread/read" {
                socket
                    .send(Message::Text(
                        json!({"id":request["id"],"result":{"thread":{"id":"root"}}})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                continue;
            }
            let (respond, reply) = oneshot::channel();
            if requests
                .send(Request {
                    method: request["method"].as_str().unwrap().into(),
                    params: request["params"].clone(),
                    respond,
                })
                .is_err()
            {
                break;
            }
            for mut frame in reply.await.unwrap_or_default() {
                if frame.get("method").is_none() {
                    frame["id"] = request["id"].clone();
                }
                if socket
                    .send(Message::Text(frame.to_string().into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    });
    let client = CodexAppServerClient::from_test_stream(client).await;
    (Arc::new(client), receiver)
}

fn row(id: &str) -> Value {
    json!({"id":format!("catalog-{id}"),"model":id,"displayName":id,
        "supportedReasoningEfforts":[{"reasoningEffort":"high","description":"a label"}]})
}

async fn catalog_page(
    wire: &mut mpsc::UnboundedReceiver<Request>,
    cursor: Option<&str>,
    rows: Vec<Value>,
    next: Option<&str>,
) {
    let page = wire.recv().await.unwrap();
    assert_eq!(page.method, "model/list");
    assert_eq!(page.params["cursor"].as_str(), cursor);
    assert!(page.params["threadId"].is_null());
    assert!(page.params.get("modelProvider").is_none());
    page.respond
        .send(vec![json!({"result":{"data":rows,"nextCursor":next}})])
        .unwrap();
}

#[tokio::test]
async fn headed_catalog_uses_visible_native_models_and_follows_opaque_cursor() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("catalog".into());
    let mut wire = bind_mock(&transport, &session).await;
    let (state, ()) = tokio::join!(transport.headed_model_state(&session), async {
        let mut hidden = row("hidden");
        hidden["hidden"] = true.into();
        catalog_page(&mut wire, None, vec![row("a"), hidden], Some("opaque")).await;
        catalog_page(&mut wire, Some("opaque"), vec![row("b")], None).await;
    });
    let state = state.unwrap();
    assert_eq!(
        state["modelCatalog"]["source"],
        "codex.appserver.model/list"
    );
    assert_eq!(state["modelCatalog"]["effortAvailability"], "available");
    assert_eq!(state["modelCatalog"]["options"][0]["modelId"], "a");
    assert_eq!(
        state["modelCatalog"]["options"][1],
        json!({"modelId":"b","name":"b","efforts":["high"],"effortAvailability":"available"})
    );
    assert!(state["reportedActive"].is_null());
}

#[tokio::test]
async fn incomplete_catalog_is_unavailable_and_never_offers_partial_choices() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("bad-pages".into());
    let mut wire = bind_mock(&transport, &session).await;
    let (state, ()) = tokio::join!(transport.headed_model_state(&session), async {
        catalog_page(&mut wire, None, vec![row("a")], Some("loop")).await;
        catalog_page(&mut wire, Some("loop"), vec![row("b")], Some("loop")).await;
    });
    let state = state.unwrap();
    assert!(state["methods"].as_array().unwrap().is_empty());
    assert!(state["modelCatalog"]["options"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(state["reason"].as_str().is_some());
}

async fn queue(
    transport: &CodexAppServerTransport,
    session: &SessionId,
    wire: &mut mpsc::UnboundedReceiver<Request>,
    mut params: Value,
) -> PortResult<Value> {
    params["sessionId"] = session.0.clone().into();
    let (result, ()) = tokio::join!(
        transport.queue_model_switch(session, params, Arc::new(|| Ok(()))),
        catalog_page(wire, None, vec![row("a"), row("b")], None)
    );
    result
}

async fn read(
    transport: &CodexAppServerTransport,
    session: &SessionId,
    wire: &mut mpsc::UnboundedReceiver<Request>,
) -> Value {
    let (result, ()) = tokio::join!(
        transport.headed_model_state(session),
        catalog_page(wire, None, vec![row("a"), row("b")], None)
    );
    result.unwrap()
}

#[tokio::test]
async fn queued_choice_validates_replaces_and_only_changes_the_next_native_start() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("switch".into());
    let mut wire = bind_mock(&transport, &session).await;
    assert!(queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"catalog-a"})
    )
    .await
    .is_err());
    assert!(queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"a","effort":"absent"})
    )
    .await
    .is_err());
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let staged = queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"b","effort":"high"}),
    )
    .await
    .unwrap();
    assert_eq!(staged["modelSwitch"]["requested"]["modelId"], "b");
    assert!(staged["modelSwitch"]["sent"].is_null());
    assert!(staged["modelSwitch"]["confirmed"].is_null());
    let (started, ()) = tokio::join!(transport.prompt(&session, "hello".into()), async {
        let request = wire.recv().await.unwrap();
        assert_eq!(request.method, "turn/start");
        assert_eq!(request.params["model"], "b");
        assert_eq!(request.params["effort"], "high");
        request.respond.send(vec![
            json!({"method":"thread/settings/updated","params":{"threadId":"root","threadSettings":{"model":"b","effort":"high"}}}),
            json!({"method":"model/rerouted","params":{"threadId":"root","turnId":"t1","fromModel":"b","toModel":"fallback","reason":"native-reason"}}),
            json!({"method":"turn/completed","params":{"threadId":"root","turn":{"id":"t1","status":"completed"}}}),
            json!({"result":{"turn":{"id":"t1"}}})
        ]).unwrap();
    });
    started.unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert_eq!(state["reportedActive"]["modelId"], "b");
    assert_eq!(state["reportedActive"]["effort"], "high");
    assert_eq!(state["modelSwitch"]["sent"]["nativeTurnId"], "t1");
    assert_eq!(state["modelSwitch"]["confirmed"]["modelId"], "b");
    assert_eq!(state["modelSwitch"]["rerouted"]["toModel"], "fallback");
    let (second, ()) = tokio::join!(transport.prompt(&session, "again".into()), async {
        let request = wire.recv().await.unwrap();
        assert_eq!(request.method, "turn/start");
        assert!(request.params.get("model").is_none() && request.params.get("effort").is_none());
        request
            .respond
            .send(vec![json!({"result":{"turn":{"id":"t2"}}})])
            .unwrap();
    });
    second.unwrap();
}

#[tokio::test]
async fn retired_catalog_reply_cannot_queue_to_a_replacement_with_the_same_ids() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("replace".into());
    let mut wire = bind_mock(&transport, &session).await;
    let future = transport.queue_model_switch(
        &session,
        json!({"sessionId":session.0, "modelId":"a"}),
        Arc::new(|| Ok(())),
    );
    tokio::pin!(future);
    let page = tokio::select! { _ = &mut future => panic!("unanswered lookup"), request = wire.recv() => request.unwrap() };
    let mut replacement = bind_mock(&transport, &session).await;
    let _ = page.respond.send(vec![
        json!({"result":{"data":[row("a")],"nextCursor":null}}),
    ]);
    assert!(future.await.is_err());
    assert!(
        read(&transport, &session, &mut replacement).await["modelSwitch"]["requested"].is_null()
    );
}

#[tokio::test]
async fn interrupted_start_wait_preserves_local_admission_without_replay_or_confirmation() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("cancel".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let mut prompt = Box::pin(transport.prompt(&session, "one".into()));
    let request = tokio::select! { _ = &mut prompt => panic!("unanswered start"), r = wire.recv() => r.unwrap() };
    assert_eq!(request.params["model"], "a");
    let tracker = transport.client_for(&session).unwrap().tracker;
    let facts = tracker.with_switch_state("root", |s| s.facts()).unwrap();
    assert_eq!(facts["sent"]["evidence"], "local_admission");
    drop(prompt);
    request
        .respond
        .send(vec![
            json!({"error":{"code":-1,"message":"late rejection"}}),
        ])
        .unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert_eq!(
        state["modelSwitch"]["rejected"]["reason"],
        "turn_start_outcome_unknown"
    );
    assert!(state["modelSwitch"]["confirmed"].is_null());
    // The production uncertainty fence preserves the unsettled queued-start guard after
    // cancellation/unknown acknowledgement: a follow-up prompt must be refused locally
    // without replaying or emitting any wire request.
    let err = transport
        .prompt(&session, "again".into())
        .await
        .expect_err("unsettled prior native start must fence follow-up prompt");
    assert!(
        err.message.contains("unsettled"),
        "expected unsettled start fence refusal, got: {err:?}"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), wire.recv())
            .await
            .is_err(),
        "fenced follow-up prompt must not emit a wire request"
    );
}

#[tokio::test]
async fn active_turn_steer_retains_pending_and_native_failure_is_correlated_before_start_reply() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("steer".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let binding = transport.client_for(&session).unwrap();
    binding.tracker.observe_active_turn("root", "old");
    let (steered, ()) = tokio::join!(
        transport.steer_active(&binding.client, &binding.tracker, "root", "steer"),
        async {
            let steer = wire.recv().await.unwrap();
            assert_eq!(steer.method, "turn/steer");
            assert!(steer.params.get("model").is_none() && steer.params.get("effort").is_none());
            steer
                .respond
                .send(vec![json!({"result":{"turnId":"old"}})])
                .unwrap();
        }
    );
    steered.unwrap();
    binding.tracker.observe_terminal_turn("root", "old");
    let (prompted, ()) = tokio::join!(transport.prompt(&session, "send".into()), async {
        let start = wire.recv().await.unwrap();
        assert_eq!(start.params["model"], "a");
        start.respond.send(vec![
            json!({"method":"thread/settings/updated","params":{"threadId":"foreign","threadSettings":{"model":"a"}}}),
            json!({"method":"error","params":{"threadId":"root","turnId":"native","willRetry":false,"error":{"codexErrorInfo":"modelNotFound"}}}),
            json!({"result":{"turn":{"id":"native"}}}),
        ]).unwrap();
    });
    prompted.unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert!(state["reportedActive"].is_null() && state["modelSwitch"]["confirmed"].is_null());
    assert_eq!(state["modelSwitch"]["rejected"]["nativeTurnId"], "native");
    assert_eq!(
        state["modelSwitch"]["rejected"]["reason"],
        "model_not_found"
    );
}

#[test]
fn setup_effort_is_observed_before_publication_without_becoming_switch_confirmation() {
    let tracker = CodexTurnTracker::default().new_owner_with_reporting(Some("root".into()), None);
    assert!(tracker.observe_setup_model(
        "root",
        &json!({
            "thread":{"id":"root"},"model":"setup-model","reasoningEffort":"native-effort",
        })
    ));
    assert!(tracker.publish_owner("root"));
    let (reported, facts) = tracker
        .with_switch_state("root", |s| (s.reported_active.clone(), s.facts()))
        .unwrap();
    assert_eq!(reported["modelId"], "setup-model");
    assert_eq!(reported["effort"], "native-effort");
    assert!(reported["observedAt"].as_i64().is_some());
    assert!(facts["confirmed"].is_null());
}

#[tokio::test]
async fn rpc_rejection_preserves_sent_choice_and_catalog_outage_keeps_native_observation() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("native-rejection".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let (result, ()) = tokio::join!(transport.prompt(&session, "hello".into()), async {
        let start = wire.recv().await.unwrap();
        start.respond.send(vec![
            json!({"method":"thread/settings/updated","params":{"threadId":"root","threadSettings":{"model":"previous"}}}),
            json!({"error":{"code":-1,"message":"vendor-specific diagnostic"}}),
        ]).unwrap();
    });
    assert!(result.is_err());
    let (state, ()) = tokio::join!(transport.headed_model_state(&session), async {
        let request = wire.recv().await.unwrap();
        request
            .respond
            .send(vec![json!({"error":{"code":-1,"message":"unavailable"}})])
            .unwrap();
    });
    let state = state.unwrap();
    assert_eq!(state["reason"], "native_model_catalog_unavailable");
    assert_eq!(state["methods"], json!([]));
    assert_eq!(state["reportedActive"]["modelId"], "previous");
    assert!(state["modelSwitch"]["confirmed"].is_null());
    assert_eq!(state["modelSwitch"]["sent"]["evidence"], "native_receipt");
    assert_eq!(
        state["modelSwitch"]["rejected"]["reason"],
        "turn_start_rejected"
    );
}

#[tokio::test]
async fn native_turn_opening_while_selected_start_waits_for_writer_keeps_selection_pending() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("tui-race".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"b"}))
        .await
        .unwrap();
    let binding = transport.client_for(&session).unwrap();
    let writer = binding.client.hold_writer().await;
    let mut start = Box::pin(transport.prompt(&session, "racing".into()));
    assert!(futures::poll!(&mut start).is_pending());
    binding.tracker.ingest_native(&super::super::Notification {
        id: None,
        method: "turn/started".into(),
        params: json!({"threadId":"root","turnId":"tui"}),
    });
    drop(writer);
    tokio::select! {
        result = start => assert!(result.unwrap_err().message.contains("active turn")),
        request = wire.recv() => panic!("selected override sent to an already-open turn: {:?}",request.unwrap().params),
    }
    let state = read(&transport, &session, &mut wire).await;
    assert!(state["modelSwitch"]["sent"].is_null());
    binding.tracker.observe_terminal_turn("root", "tui");
    let (result, ()) = tokio::join!(transport.prompt(&session, "new turn".into()), async {
        let start = wire.recv().await.unwrap();
        assert_eq!(start.params["model"], "b");
        start
            .respond
            .send(vec![json!({"result":{"turn":{"id":"next"}}})])
            .unwrap();
    });
    result.unwrap();
}

#[tokio::test]
async fn catalog_timeout_drops_pagination_before_a_late_next_cursor_arrives() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("timeout".into());
    let mut wire = bind_mock(&transport, &session).await;
    let owner = transport.capture_viewer_readiness(&session).unwrap();
    let (catalog, late) = tokio::join!(owner.model_catalog(Duration::from_millis(20)), wire.recv());
    assert!(matches!(catalog, Err(CodexRpcError::Timeout)));
    late.unwrap()
        .respond
        .send(vec![json!({"result":{"data":[],"nextCursor":"late-page"}})])
        .unwrap();
    let current = read(&transport, &session, &mut wire).await;
    assert_eq!(current["modelCatalog"]["options"][0]["modelId"], "a");
}

#[tokio::test]
async fn resumed_provider_scopes_every_picker_page_and_next_switch_validation() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("provider".into());
    let (client, mut wire) = mock_connection().await;
    let owner = transport.begin_binding(&session, Some("root".into()));
    assert!(client.install_tracker(owner.clone()));
    let (resumed, ()) = tokio::join!(client.thread_resume("root"), async {
        let setup = wire.recv().await.unwrap();
        assert_eq!(setup.method, "thread/resume");
        setup.respond.send(vec![json!({"result":{"thread":{"id":"root"},"model":"original","modelProvider":"custom-provider"}})]).unwrap();
    });
    resumed.unwrap();
    assert!(transport.publish_binding(&session, &owner, client, "root".into()));
    owner.ingest_native(&super::super::Notification {
        id: None,
        method: "thread/settings/updated".into(),
        params: json!({"threadId":"root","threadSettings":{"model":"changed"}}),
    });
    async fn pages(wire: &mut mpsc::UnboundedReceiver<Request>) {
        for (cursor, next, model) in [
            (None, Some("opaque"), "first"),
            (Some("opaque"), None, "second"),
        ] {
            let page = wire.recv().await.unwrap();
            assert_eq!(page.method, "model/list");
            assert_eq!(page.params["modelProvider"], "custom-provider");
            assert_eq!(page.params["cursor"].as_str(), cursor);
            page.respond
                .send(vec![
                    json!({"result":{"data":[row(model)],"nextCursor":next}}),
                ])
                .unwrap();
        }
    }
    let (state, ()) = tokio::join!(transport.headed_model_state(&session), pages(&mut wire));
    assert_eq!(state.unwrap()["reportedActive"]["modelId"], "changed");
    let (queued, ()) = tokio::join!(
        transport.queue_model_switch(
            &session,
            json!({"sessionId":"provider","modelId":"second"}),
            Arc::new(|| Ok(()))
        ),
        pages(&mut wire)
    );
    assert_eq!(
        queued.unwrap()["modelSwitch"]["requested"]["modelId"],
        "second"
    );
}

#[tokio::test]
async fn account_refused_model_is_hidden_and_not_queued_until_account_update() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("account-refusal".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let (prompted, ()) = tokio::join!(transport.prompt(&session, "send".into()), async {
        let start = wire.recv().await.unwrap();
        start.respond.send(vec![
            json!({"method":"error","params":{"threadId":"root","turnId":"native","willRetry":false,"error":{"codexErrorInfo":"modelNotFound"}}}),
            json!({"result":{"turn":{"id":"native"}}}),
        ]).unwrap();
    });
    prompted.unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert_eq!(
        state["modelCatalog"]["options"],
        json!([{"modelId":"b","name":"b","efforts":["high"],"effortAvailability":"available"}])
    );
    assert!(
        queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
            .await
            .is_err()
    );
    let binding = transport.client_for(&session).unwrap();
    binding.tracker.ingest_native(&super::super::Notification {
        method: "account/updated".into(),
        params: json!({}),
        id: None,
    });
    let restored = read(&transport, &session, &mut wire).await;
    assert_eq!(
        restored["modelCatalog"]["options"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn structured_rpc_refusal_hides_only_this_bindings_requested_model() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("rpc-model-refusal".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let (prompted, ()) = tokio::join!(transport.prompt(&session, "send".into()), async {
        let start = wire.recv().await.unwrap();
        start.respond.send(vec![json!({"error":{"code":-1,"message":"not offered","data":{"codexErrorInfo":"modelNotFound"}}})]).unwrap();
    });
    assert!(prompted.is_err());
    assert_eq!(
        read(&transport, &session, &mut wire).await["modelCatalog"]["options"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut replacement = bind_mock(&transport, &session).await;
    assert_eq!(
        read(&transport, &session, &mut replacement).await["modelCatalog"]["options"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn unstructured_rpc_text_and_foreign_turn_error_do_not_hide_models() {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("unproven-model-refusal".into());
    let mut wire = bind_mock(&transport, &session).await;
    queue(&transport, &session, &mut wire, json!({"modelId":"a"}))
        .await
        .unwrap();
    let (prompted, ()) = tokio::join!(transport.prompt(&session, "send".into()), async {
        let start = wire.recv().await.unwrap();
        start.respond.send(vec![
            json!({"method":"error","params":{"threadId":"foreign","turnId":"native","willRetry":false,"error":{"codexErrorInfo":"modelNotFound"}}}),
            json!({"method":"error","params":{"threadId":"root","turnId":"native","willRetry":true,"error":{"codexErrorInfo":"modelNotFound"}}}),
            json!({"error":{"code":-1,"message":"model_not_found"}}),
        ]).unwrap();
    });
    assert!(prompted.is_err());
    assert_eq!(
        read(&transport, &session, &mut wire).await["modelCatalog"]["options"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn refusal_after_queue_admission_drops_the_override_before_the_next_native_write() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    let selection = || Selection {
        model_id: "a".into(),
        effort: None,
    };
    state.queue(selection(), Arc::new(|| Ok(())));
    let first = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&first, &Ok(Some("native".into())));
    state.queue(selection(), Arc::new(|| Ok(())));
    state.model_error("native", None);
    let mut submitted = None;
    let next = state
        .admit_start(json!({"input":"kept"}), false, &mut |params| {
            submitted = Some(params.clone());
            Ok(())
        })
        .unwrap();
    assert!(next.is_none());
    assert_eq!(submitted, Some(json!({"input":"kept"})));
    assert_eq!(state.facts()["rejected"]["reason"], "model_not_usable");
}

#[test]
fn old_account_refusals_cannot_hide_models_after_account_update() {
    use crate::app_server::model_switch::{Selection, State};
    for refusal_before_receipt in [false, true] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "a".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        if refusal_before_receipt {
            state.model_error("native", None);
        }
        state.account_updated();
        state.finish(&request, &Ok(Some("native".into())));
        state.model_error("native", None);
        assert!(
            !state.model_denied("a"),
            "old native-turn failure must not change the new account catalog"
        );
    }
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "a".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.account_updated();
    state.finish(
        &request,
        &Err(super::super::CodexRpcError::Rpc {
            code: -1,
            message: "refused".into(),
            data: Some(json!({"codexErrorInfo":"modelNotFound"})),
        }),
    );
    assert!(
        !state.model_denied("a"),
        "old RPC failure must not change the new account catalog"
    );
}

#[test]
fn fallback_turn_failure_does_not_establish_requested_model_is_unusable() {
    use crate::app_server::model_switch::{Selection, State};
    for failure_before_receipt in [false, true] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.reroute(&super::super::Notification {
            method: "model/rerouted".into(),
            params: json!({"turnId":"native","fromModel":"b","toModel":"fallback"}),
            id: None,
        });
        if failure_before_receipt {
            state.model_error("native", None);
        }
        state.finish(&request, &Ok(Some("native".into())));
        state.model_error("native", None);
        assert!(
            !state.model_denied("b"),
            "an unlabelled fallback failure is not refusal evidence for b"
        );
    }
}

#[test]
fn account_generation_is_captured_at_native_dispatch_not_picker_queue() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "a".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    state.account_updated();
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&request, &Ok(Some("native".into())));
    state.model_error("native", None);
    assert!(
        state.model_denied("a"),
        "a new-account native dispatch still supplies valid refusal evidence"
    );
}

#[test]
fn native_model_attribution_and_exact_rerouted_turn_control_suppression() {
    use crate::app_server::model_switch::{Selection, State};
    for (rerouted_turn, error_model, denied) in [
        ("other-turn", None, true),
        ("native", Some("b"), true),
        ("native", Some("fallback"), false),
        ("other-turn", Some("fallback"), false),
    ] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.reroute(&super::super::Notification {
            method: "model/rerouted".into(),
            params: json!({"turnId":rerouted_turn,"fromModel":"b","toModel":"fallback"}),
            id: None,
        });
        state.finish(&request, &Ok(Some("native".into())));
        state.model_error("native", error_model);
        assert_eq!(state.model_denied("b"), denied);
    }
    assert_eq!(crate::app_server::provider_limit::refusal_model(&json!({
        "error":{"codexErrorInfo":"modelNotFound","model":"fallback","message":"b is in text only"}
    })).as_deref(), Some("fallback"));
}

fn native_reroute(
    state: &mut crate::app_server::model_switch::State,
    turn: &str,
    from: &str,
    to: &str,
) {
    state.reroute(&super::super::Notification {
        method: "model/rerouted".into(),
        params: json!({"turnId":turn,"fromModel":from,"toModel":to}),
        id: None,
    });
}

#[test]
fn another_turn_reroute_cannot_overwrite_requested_turn_refusal_context() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    native_reroute(&mut state, "t1", "b", "fallback");
    native_reroute(&mut state, "t0", "other", "another");
    state.finish(&request, &Ok(Some("t1".into())));
    state.model_error("t1", None);
    assert!(
        !state.model_denied("b"),
        "t1 fallback context must survive t0's later notification"
    );
}

#[test]
fn every_native_refusal_is_folded_equally_before_and_after_start_receipt() {
    use crate::app_server::model_switch::{Selection, State};
    for before_receipt in [true, false] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        native_reroute(&mut state, "t1", "b", "fallback");
        if before_receipt {
            state.model_error("t1", None);
            state.model_error("t1", Some("b"));
        }
        state.finish(&request, &Ok(Some("t1".into())));
        if !before_receipt {
            state.model_error("t1", None);
            state.model_error("t1", Some("b"));
        }
        assert!(
            state.model_denied("b"),
            "model-specific native refusal must survive the same fold at either ordering"
        );
    }
}

#[test]
fn later_same_turn_reroute_retracts_only_inferred_refusal_evidence() {
    use crate::app_server::model_switch::{Selection, State};
    for explicit in [false, true] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.finish(&request, &Ok(Some("t1".into())));
        state.model_error("t1", explicit.then_some("b"));
        assert!(state.model_denied("b"));
        native_reroute(&mut state, "t1", "b", "fallback");
        assert_eq!(
            state.model_denied("b"),
            explicit,
            "late fallback context invalidates inference but not explicit model proof"
        );
    }
}

#[test]
fn explicit_fallback_error_blocks_unlabelled_requested_model_inference() {
    use crate::app_server::model_switch::{Selection, State};
    for before_receipt in [true, false] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        if before_receipt {
            state.model_error("t1", None);
            state.model_error("t1", Some("fallback"));
        }
        state.finish(&request, &Ok(Some("t1".into())));
        if !before_receipt {
            state.model_error("t1", None);
            state.model_error("t1", Some("fallback"));
        }
        assert!(!state.model_denied("b"));
    }
}

#[test]
fn refusal_events_before_native_dispatch_cannot_be_adopted_by_a_later_request() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.model_error("reused-native-id", Some("b"));
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&request, &Ok(Some("reused-native-id".into())));
    assert!(!state.model_denied("b"));
    state.model_error("reused-native-id", Some("b"));
    assert!(state.model_denied("b"));
}

#[test]
fn bounded_turn_history_never_turns_lost_reroute_context_into_refusal_proof() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&request, &Ok(Some("t1".into())));
    native_reroute(&mut state, "t1", "b", "fallback");
    for n in 0..65 {
        native_reroute(&mut state, &format!("other-{n}"), "other", "another");
    }
    state.model_error("t1", None);
    assert!(!state.model_denied("b"));
    state.model_error("t1", Some("b"));
    assert!(
        state.model_denied("b"),
        "explicit current-turn native proof survives bounded-history uncertainty"
    );
}

#[test]
fn malformed_or_oversized_refusal_ids_cannot_supply_model_attribution() {
    use crate::app_server::model_switch::{Selection, State};
    for model in [String::new(), "x".repeat(1025)] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.finish(&request, &Ok(Some("t1".into())));
        state.model_error("t1", Some(&model));
        state.model_error("t1", None);
        assert!(!state.model_denied("b"));
    }
}

#[test]
fn older_history_loss_does_not_disable_new_dispatch_refusals() {
    use crate::app_server::model_switch::{Selection, State};
    for rpc in [false, true] {
        let mut state = State::default();
        for n in 0..65 {
            native_reroute(&mut state, &format!("old-{n}"), "x", "y");
        }
        let choose = || Selection {
            model_id: "b".into(),
            effort: None,
        };
        state.queue(choose(), Arc::new(|| Ok(())));
        let req = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        if rpc {
            state.finish(
                &req,
                &Err(super::super::CodexRpcError::Rpc {
                    code: -1,
                    message: "refused".into(),
                    data: Some(json!({"codexErrorInfo":"modelNotFound"})),
                }),
            );
        } else {
            state.finish(&req, &Ok(Some("fresh-turn".into())));
            state.model_error("fresh-turn", None);
        }
        assert!(
            state.model_denied("b"),
            "all lost evidence predated this dispatch; rpc={rpc}"
        );
    }
}

#[test]
fn evicting_an_older_unrelated_turn_does_not_restore_a_retained_denial() {
    use crate::app_server::model_switch::{Selection, State};
    let mut s = State::default();
    native_reroute(&mut s, "old", "x", "y");
    s.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let req = s
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    s.finish(&req, &Ok(Some("kept".into())));
    s.model_error("kept", None);
    assert!(s.model_denied("b"));
    for n in 0..63 {
        native_reroute(&mut s, &format!("later-{n}"), "x", "y");
    }
    assert_eq!(s.facts()["rejected"]["nativeTurnId"], "kept");
    assert!(
        s.model_denied("b"),
        "its exact-turn evidence remains present"
    );
}

#[test]
fn foreign_turn_padding_preserves_owned_refusal_semantics_across_receipt_orderings() {
    use crate::app_server::model_switch::{Selection, State};
    for padding in [0, 64, 65, 130] {
        for phase in ["before-dispatch", "before-receipt", "after-refusal"] {
            for route in ["none", "owned", "foreign"] {
                for explicit in [false, true] {
                    for before_receipt in [false, true] {
                        let mut state = State::default();
                        let pad = |state: &mut State| {
                            for n in 0..padding {
                                native_reroute(state, &format!("padding-{n}"), "x", "y");
                            }
                        };
                        if phase == "before-dispatch" {
                            pad(&mut state);
                        }
                        state.queue(
                            Selection {
                                model_id: "b".into(),
                                effort: None,
                            },
                            Arc::new(|| Ok(())),
                        );
                        let request = state
                            .admit_start(json!({}), false, &mut |_| Ok(()))
                            .unwrap()
                            .unwrap();
                        if route != "none" {
                            native_reroute(
                                &mut state,
                                if route == "owned" { "t1" } else { "t0" },
                                "b",
                                "fallback",
                            );
                        }
                        if phase == "before-receipt" {
                            pad(&mut state);
                        }
                        if before_receipt {
                            state.model_error("t1", explicit.then_some("b"));
                        }
                        state.finish(&request, &Ok(Some("t1".into())));
                        if !before_receipt {
                            state.model_error("t1", explicit.then_some("b"));
                        }
                        if phase == "after-refusal" {
                            pad(&mut state);
                        }
                        assert_eq!(state.model_denied("b"), explicit || route != "owned",
                            "padding={padding}, phase={phase}, route={route}, explicit={explicit}, before_receipt={before_receipt}");
                    }
                }
            }
        }
    }
}

#[test]
fn foreign_padding_between_early_refusal_and_receipt_does_not_erase_explicit_proof() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.model_error("t1", Some("b"));
    for n in 0..130 {
        native_reroute(&mut state, &format!("foreign-{n}"), "x", "y");
    }
    state.finish(&request, &Ok(Some("t1".into())));
    assert!(
        state.model_denied("b"),
        "foreign traffic cannot erase explicit own-turn proof buffered before receipt"
    );
}

#[test]
fn foreign_padding_cannot_erase_unknown_attribution_buffered_before_receipt() {
    use crate::app_server::model_switch::{Selection, State};
    for padding in [0, 64, 65, 130] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let request = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.model_error("t1", Some(&"x".repeat(1025)));
        for n in 0..padding {
            native_reroute(&mut state, &format!("foreign-{n}"), "x", "y");
        }
        state.finish(&request, &Ok(Some("t1".into())));
        state.model_error("t1", None);
        assert!(
            !state.model_denied("b"),
            "unknown native attribution must survive foreign padding={padding}"
        );
    }
}

#[test]
fn model_switch_facts_are_scoped_to_native_binding_incarnation() {
    use crate::app_server::model_switch::{Selection, State};
    let mut first = State::default();
    let mut second = State::default();
    let choose = || Selection {
        model_id: "b".into(),
        effort: None,
    };
    let queued = first.queue(choose(), Arc::new(|| Ok(())));
    second.queue(choose(), Arc::new(|| Ok(())));
    let first_id = first.facts()["bindingId"]
        .as_str()
        .expect("native owner id")
        .to_owned();
    let second_id = second.facts()["bindingId"]
        .as_str()
        .expect("replacement owner id")
        .to_owned();
    assert!(!first_id.is_empty());
    assert_ne!(first_id, second_id);
    assert_eq!(
        first.facts()["requested"]["requestId"],
        second.facts()["requested"]["requestId"]
    );
    assert_eq!(queued["modelSwitch"]["bindingId"], first_id);
    first.account_updated();
    assert_eq!(first.facts()["bindingId"], first_id);
    let request = first
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    first.finish(&request, &Ok(Some("native".into())));
    first.observe(
        &nexus_contracts::ModelObservation {
            model_id: "b".into(),
            provider_id: None,
            source: nexus_contracts::ModelObservationSource::new(
                "codex.appserver.thread/settings/updated",
            )
            .unwrap(),
            observed_at: 42,
            native_session_id: Some("root".into()),
            native_turn_id: None,
            native_message_id: None,
            native_reported_at: None,
        },
        None,
    );
    first.model_error("native", Some("b"));
    for fact in ["requested", "sent", "confirmed", "rejected"] {
        assert_eq!(
            first.facts()[fact]["bindingId"],
            first_id,
            "{fact} belongs to its captured native binding"
        );
    }
    first.reject(
        &Selection {
            model_id: "unoffered".into(),
            effort: None,
        },
        "model_not_offered",
    );
    assert_eq!(first.facts()["rejected"]["bindingId"], first_id);
}

#[test]
fn same_rerouted_turn_start_rpc_does_not_prove_original_model_refusal() {
    use crate::app_server::model_switch::{Selection, State};
    for (model, expected) in [(None, false), (Some("fallback"), false), (Some("b"), true)] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let req = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        native_reroute(&mut state, "T1", "b", "fallback");
        let mut data = json!({"turnId":"T1", "codexErrorInfo":"modelNotFound"});
        if let Some(model) = model {
            data["model"] = json!(model);
        }
        state.finish(
            &req,
            &Err(super::super::CodexRpcError::Rpc {
                code: -1,
                message: "refused".into(),
                data: Some(data),
            }),
        );
        assert_eq!(
            state.model_denied("b"),
            expected,
            "native model attribution {model:?}"
        );
    }
}

#[test]
fn rpc_and_notification_refusals_share_attribution_under_foreign_padding() {
    use crate::app_server::model_switch::{Selection, State};
    for padding in [0, 64, 130] {
        for owned_route in [false, true] {
            for model in [None, Some("fallback"), Some("b")] {
                let mut observed = Vec::new();
                for rpc in [false, true] {
                    let mut state = State::default();
                    state.queue(
                        Selection {
                            model_id: "b".into(),
                            effort: None,
                        },
                        Arc::new(|| Ok(())),
                    );
                    let request = state
                        .admit_start(json!({}), false, &mut |_| Ok(()))
                        .unwrap()
                        .unwrap();
                    native_reroute(
                        &mut state,
                        if owned_route { "t1" } else { "t0" },
                        "b",
                        "fallback",
                    );
                    for n in 0..padding {
                        native_reroute(&mut state, &format!("foreign-{n}"), "x", "y");
                    }
                    if rpc {
                        let mut data = json!({"turnId":"t1","codexErrorInfo":"modelNotFound"});
                        if let Some(model) = model {
                            data["model"] = json!(model);
                        }
                        state.finish(
                            &request,
                            &Err(super::super::CodexRpcError::Rpc {
                                code: -1,
                                message: "refused".into(),
                                data: Some(data),
                            }),
                        );
                    } else {
                        state.finish(&request, &Ok(Some("t1".into())));
                        state.model_error("t1", model);
                    }
                    observed.push(state.model_denied("b"));
                }
                assert_eq!(
                    observed[0], observed[1],
                    "padding={padding}, owned_route={owned_route}, model={model:?}"
                );
            }
        }
    }
}

#[test]
fn rpc_turn_refusal_can_be_corrected_by_later_native_reroute_evidence() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let request = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(
        &request,
        &Err(super::super::CodexRpcError::Rpc {
            code: -1,
            message: "refused".into(),
            data: Some(json!({"turnId":"t1","codexErrorInfo":"modelNotFound"})),
        }),
    );
    assert!(state.model_denied("b"));
    native_reroute(&mut state, "t1", "b", "fallback");
    assert!(
        !state.model_denied("b"),
        "RPC source ownership cannot overrule later native model attribution"
    );
}

#[test]
fn rpc_error_cannot_rebind_another_requests_native_turn_for_model_inference() {
    use crate::app_server::model_switch::{Selection, State};
    for (model, expected) in [(None, false), (Some("fallback"), false), (Some("b"), true)] {
        let mut state = State::default();
        state.queue(
            Selection {
                model_id: "a".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let first = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        state.finish(&first, &Ok(Some("T0".into())));
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let second = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        let mut data = json!({"turnId":"T0","codexErrorInfo":"modelNotFound"});
        if let Some(model) = model {
            data["model"] = json!(model);
        }
        state.finish(
            &second,
            &Err(super::super::CodexRpcError::Rpc {
                code: -1,
                message: "refused".into(),
                data: Some(data),
            }),
        );
        assert_eq!(state.model_denied("b"), expected);
        assert!(!state.model_denied("a"));
    }
}

#[test]
fn rpc_error_preserves_another_requests_owner_under_foreign_padding() {
    use crate::app_server::model_switch::{Selection, State};
    for padding in [0, 64, 65, 130] {
        for (model, expected) in [(None, false), (Some("fallback"), false), (Some("b"), true)] {
            let mut state = State::default();
            state.queue(
                Selection {
                    model_id: "a".into(),
                    effort: None,
                },
                Arc::new(|| Ok(())),
            );
            let first = state
                .admit_start(json!({}), false, &mut |_| Ok(()))
                .unwrap()
                .unwrap();
            state.finish(&first, &Ok(Some("T0".into())));
            state.queue(
                Selection {
                    model_id: "b".into(),
                    effort: None,
                },
                Arc::new(|| Ok(())),
            );
            let second = state
                .admit_start(json!({}), false, &mut |_| Ok(()))
                .unwrap()
                .unwrap();
            for n in 0..padding {
                native_reroute(&mut state, &format!("foreign-{n}"), "x", "y");
            }
            let mut data = json!({"turnId":"T0","codexErrorInfo":"modelNotFound"});
            if let Some(model) = model {
                data["model"] = json!(model);
            }
            state.finish(
                &second,
                &Err(super::super::CodexRpcError::Rpc {
                    code: -1,
                    message: "refused".into(),
                    data: Some(data),
                }),
            );
            assert_eq!(state.model_denied("b"), expected);
            assert!(!state.model_denied("a"));
        }
    }
}

#[test]
fn account_update_clears_refusals_without_reassigning_native_turn_ownership() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "a".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let first = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&first, &Ok(Some("old-account-turn".into())));
    state.account_updated();
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let second = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(
        &second,
        &Err(super::super::CodexRpcError::Rpc {
            code: -1,
            message: "refused".into(),
            data: Some(json!({"turnId":"old-account-turn","codexErrorInfo":"modelNotFound"})),
        }),
    );
    assert!(!state.model_denied("b"));
}

#[test]
fn bounded_owner_loss_is_conservative_for_missing_rpc_owner_but_not_fresh_owned_turns() {
    use crate::app_server::model_switch::{Selection, State};
    for rpc in [true, false] {
        let mut state = State::default();
        for n in 0..1025 {
            state.queue(
                Selection {
                    model_id: "a".into(),
                    effort: None,
                },
                Arc::new(|| Ok(())),
            );
            let request = state
                .admit_start(json!({}), false, &mut |_| Ok(()))
                .unwrap()
                .unwrap();
            state.finish(&request, &Ok(Some(format!("past-{n}"))));
        }
        state.queue(
            Selection {
                model_id: "b".into(),
                effort: None,
            },
            Arc::new(|| Ok(())),
        );
        let current = state
            .admit_start(json!({}), false, &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        if rpc {
            state.finish(
                &current,
                &Err(super::super::CodexRpcError::Rpc {
                    code: -1,
                    message: "refused".into(),
                    data: Some(json!({"turnId":"past-0","codexErrorInfo":"modelNotFound"})),
                }),
            );
        } else {
            state.finish(&current, &Ok(Some("fresh-owned".into())));
            state.model_error("fresh-owned", None);
        }
        assert_eq!(state.model_denied("b"), !rpc);
    }
}

#[test]
fn late_native_receipt_keeps_owner_without_settling_a_newer_model_request() {
    use crate::app_server::model_switch::{Selection, State};
    let mut state = State::default();
    state.queue(
        Selection {
            model_id: "a".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let first = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&first, &Err(super::super::CodexRpcError::Closed));
    state.queue(
        Selection {
            model_id: "b".into(),
            effort: None,
        },
        Arc::new(|| Ok(())),
    );
    let second = state
        .admit_start(json!({}), false, &mut |_| Ok(()))
        .unwrap()
        .unwrap();
    state.finish(&first, &Ok(Some("late-T0".into())));
    assert_eq!(state.facts()["sent"]["requestId"], 2);
    state.finish(
        &second,
        &Err(super::super::CodexRpcError::Rpc {
            code: -1,
            message: "refused".into(),
            data: Some(json!({"turnId":"late-T0","codexErrorInfo":"modelNotFound"})),
        }),
    );
    assert!(!state.model_denied("b"));
}

struct ConfiguredReadbackSink {
    identity: nexus_contracts::model_report::ModelProfileIdentity,
    updates: std::sync::Mutex<Vec<nexus_contracts::model_report::NativeModelUpdate>>,
}
impl nexus_contracts::model_report::ModelObservationSink for ConfiguredReadbackSink {
    fn accepts_profile(
        &self,
        identity: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.identity.matches(identity)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "root"
    }
    fn observe(&self, update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        self.updates.lock().unwrap().push(update);
        true
    }
    fn revoke(&self) {}
}

async fn readback_binding() -> (
    CodexAppServerTransport,
    SessionId,
    mpsc::UnboundedReceiver<Request>,
    Arc<ConfiguredReadbackSink>,
) {
    let transport = CodexAppServerTransport::new();
    let session = SessionId("configured-readback".into());
    let (client, wire) = mock_connection_readback(true).await;
    let profile = crate::app_server::model_reporting::profile();
    assert_eq!(
        profile.response_reported(),
        nexus_contracts::ModelEvidenceCapability::Unverified
    );
    let sink = Arc::new(ConfiguredReadbackSink {
        identity: profile.identity().clone(),
        updates: Default::default(),
    });
    let owner = transport.begin_binding_with_reporting(
        &session,
        Some("root".into()),
        Some(profile.capture(sink.clone()).unwrap()),
    );
    assert!(client.install_tracker(owner.clone()));
    assert!(transport.publish_binding(&session, &owner, client, "root".into()));
    (transport, session, wire, sink)
}

fn native_configured_readback() -> Value {
    json!({"thread":{"id":"root","status":{"type":"idle"},"model":"b","modelProvider":"native-provider","reasoningEffort":"high"}})
}

async fn accept_selected_start(wire: &mut mpsc::UnboundedReceiver<Request>) -> Request {
    let start = wire.recv().await.unwrap();
    assert_eq!(start.method, "turn/start");
    assert_eq!(start.params["model"], "b");
    assert_eq!(start.params["effort"], "high");
    start
        .respond
        .send(vec![json!({"result":{"turn":{"id":"selected-turn"}}})])
        .unwrap();
    let metadata = tokio::time::timeout(std::time::Duration::from_millis(200), wire.recv())
        .await
        .expect("native start receipt must be followed by an independent configured readback")
        .expect("native connection remains open");
    assert_eq!(metadata.method, "thread/read");
    assert_eq!(metadata.params["threadId"], "root");
    assert_eq!(metadata.params["includeTurns"], false);
    metadata
}

#[tokio::test]
async fn native_configured_readback_confirms_only_configured_model_after_own_start_receipt() {
    let (transport, session, mut wire, sink) = readback_binding().await;
    let staged = queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"b","effort":"high"}),
    )
    .await
    .unwrap();
    let (started, ()) = tokio::join!(transport.prompt(&session, "one turn".into()), async {
        let metadata = accept_selected_start(&mut wire).await;
        let before = transport
            .capture_viewer_readiness(&session)
            .unwrap()
            .with_switch_state(|s| s.facts())
            .unwrap();
        assert_eq!(before["sent"]["evidence"], "native_receipt");
        assert!(
            before["confirmed"].is_null(),
            "request/receipt echo must not confirm configuration"
        );
        metadata
            .respond
            .send(vec![json!({"result":native_configured_readback()})])
            .unwrap();
    });
    started.unwrap();
    let state = read(&transport, &session, &mut wire).await;
    let confirmed = &state["modelSwitch"]["confirmed"];
    assert_eq!(confirmed["bindingId"], staged["modelSwitch"]["bindingId"]);
    assert_eq!(
        confirmed["requestId"],
        staged["modelSwitch"]["requested"]["requestId"]
    );
    assert_eq!(confirmed["modelId"], "b");
    assert_eq!(confirmed["effort"], "high");
    assert_eq!(confirmed["kind"], "configured");
    assert_eq!(confirmed["source"], "codex.appserver.thread/read");
    assert_eq!(confirmed["nativeSessionId"], "root");
    assert_eq!(confirmed["nativeTurnId"], "selected-turn");
    assert_eq!(state["reportedActive"]["kind"], "configured");
    let updates = sink.updates.lock().unwrap();
    assert_eq!(updates.len(), 1);
    assert!(matches!(
        updates[0].field,
        nexus_contracts::model_report::ModelEvidenceField::Configured
    ));
    let nexus_contracts::model_report::ModelEvidenceValue::Observed(observation) =
        &updates[0].value
    else {
        panic!("independent native configured observation")
    };
    assert_eq!(observation.model_id, "b");
    assert!(
        observation.native_turn_id.is_none(),
        "configured state is not per-turn execution evidence"
    );
}

#[tokio::test]
async fn absent_mismatched_or_unloaded_native_metadata_never_confirms_queued_model() {
    for case in [
        "missing",
        "wrong-model",
        "wrong-effort",
        "missing-effort",
        "foreign-root",
        "unloaded",
        "system-error",
        "missing-status",
        "malformed-model",
    ] {
        let (transport, session, mut wire, _) = readback_binding().await;
        queue(
            &transport,
            &session,
            &mut wire,
            json!({"modelId":"b","effort":"high"}),
        )
        .await
        .unwrap();
        let (started, ()) = tokio::join!(transport.prompt(&session, "one turn".into()), async {
            let metadata = accept_selected_start(&mut wire).await;
            let mut native = native_configured_readback();
            match case {
                "missing" => native = json!({"thread":{"id":"root","status":{"type":"idle"}}}),
                "wrong-model" => native["thread"]["model"] = "a".into(),
                "wrong-effort" => native["thread"]["reasoningEffort"] = "low".into(),
                "missing-effort" => {
                    native["thread"]
                        .as_object_mut()
                        .unwrap()
                        .remove("reasoningEffort");
                }
                "foreign-root" => native["thread"]["id"] = "foreign".into(),
                "unloaded" => native["thread"]["status"]["type"] = "notLoaded".into(),
                "system-error" => native["thread"]["status"]["type"] = "systemError".into(),
                "missing-status" => {
                    native["thread"].as_object_mut().unwrap().remove("status");
                }
                "malformed-model" => native["thread"]["model"] = 17.into(),
                _ => unreachable!(),
            }
            metadata
                .respond
                .send(vec![json!({"result":native})])
                .unwrap();
        });
        started.unwrap();
        let state = read(&transport, &session, &mut wire).await;
        assert!(state["modelSwitch"]["confirmed"].is_null(), "{case}");
    }
}

#[tokio::test]
async fn late_configured_readback_cannot_cross_account_intent_owner_or_native_observation() {
    for case in [
        "account",
        "newer-intent",
        "newer-same-choice",
        "newer-observation",
        "retired-owner",
    ] {
        let (transport, session, mut wire, sink) = readback_binding().await;
        queue(
            &transport,
            &session,
            &mut wire,
            json!({"modelId":"b","effort":"high"}),
        )
        .await
        .unwrap();
        let owner = transport.capture_viewer_readiness(&session).unwrap();
        let (started, ()) = tokio::join!(transport.prompt(&session, "one turn".into()), async {
            let metadata = accept_selected_start(&mut wire).await;
            match case {
                "account" => {
                    owner.with_switch_state(|s| s.account_updated()).unwrap();
                }
                "newer-intent" => {
                    owner
                        .with_switch_state(|s| {
                            s.queue(
                                crate::app_server::model_switch::Selection {
                                    model_id: "a".into(),
                                    effort: None,
                                },
                                Arc::new(|| Ok(())),
                            )
                        })
                        .unwrap();
                }
                "newer-same-choice" => {
                    owner
                        .with_switch_state(|s| {
                            s.queue(
                                crate::app_server::model_switch::Selection {
                                    model_id: "b".into(),
                                    effort: Some("high".into()),
                                },
                                Arc::new(|| Ok(())),
                            )
                        })
                        .unwrap();
                }
                "newer-observation" => {
                    owner
                        .binding
                        .tracker
                        .ingest_native(&crate::app_server::Notification {
                            method: "thread/settings/updated".into(),
                            id: None,
                            params: json!({"threadId":"root","threadSettings":{"model":"a"}}),
                        });
                }
                "retired-owner" => {
                    transport.unbind(&session);
                }
                _ => unreachable!(),
            }
            metadata
                .respond
                .send(vec![json!({"result":native_configured_readback()})])
                .unwrap();
        });
        started.unwrap();
        let updates = sink.updates.lock().unwrap();
        assert!(!updates.iter().any(|u| matches!(&u.value, nexus_contracts::model_report::ModelEvidenceValue::Observed(o) if o.source.as_str() == "codex.appserver.thread/read")), "{case}");
        if case != "retired-owner" {
            let state = owner.with_switch_state(|s| s.facts()).unwrap();
            assert!(state["confirmed"].is_null(), "{case}");
        }
    }
}

#[tokio::test]
async fn native_configured_readback_matches_model_without_inventing_an_effort_requirement() {
    let (transport, session, mut wire, _) = readback_binding().await;
    queue(&transport, &session, &mut wire, json!({"modelId":"b"}))
        .await
        .unwrap();
    let (started, ()) = tokio::join!(transport.prompt(&session, "one turn".into()), async {
        let start = wire.recv().await.unwrap();
        assert_eq!(start.method, "turn/start");
        assert!(start.params.get("effort").is_none());
        start
            .respond
            .send(vec![json!({"result":{"turn":{"id":"selected-turn"}}})])
            .unwrap();
        let metadata = tokio::time::timeout(std::time::Duration::from_millis(200), wire.recv())
            .await
            .expect("independent configured metadata request")
            .unwrap();
        assert_eq!(metadata.method, "thread/read");
        metadata
            .respond
            .send(vec![json!({"result":native_configured_readback()})])
            .unwrap();
    });
    started.unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert_eq!(state["modelSwitch"]["confirmed"]["modelId"], "b");
    assert_eq!(state["modelSwitch"]["confirmed"]["effort"], "high");
}

#[tokio::test]
async fn configured_readback_timeout_is_bounded_without_replaying_or_confirming_the_turn() {
    let (transport, session, mut wire, _) = readback_binding().await;
    queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"b","effort":"high"}),
    )
    .await
    .unwrap();
    let (started, metadata) = tokio::join!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            transport.prompt(&session, "one turn".into())
        ),
        accept_selected_start(&mut wire)
    );
    started
        .expect("configured readback must not hold prompt acceptance beyond its 2s bound")
        .unwrap();
    metadata
        .respond
        .send(vec![json!({"result":native_configured_readback()})])
        .unwrap();
    let state = read(&transport, &session, &mut wire).await;
    assert_eq!(
        state["modelSwitch"]["sent"]["nativeTurnId"],
        "selected-turn"
    );
    assert!(
        state["modelSwitch"]["confirmed"].is_null(),
        "late native reply must not restore timed-out confirmation"
    );
}

// Append to tests/unit/app_server_model_switch.rs on 7dedf3ad.
#[tokio::test]
async fn accepted_turn_is_active_even_if_prompt_dropped_during_metadata_read() {
    let (transport, session, mut wire, _) = readback_binding().await;
    queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"b","effort":"high"}),
    )
    .await
    .unwrap();
    let mut first = Box::pin(transport.prompt(&session, "first".into()));
    let metadata = tokio::select! {
        done = &mut first => panic!("unexpected prompt completion: {done:?}"),
        metadata = accept_selected_start(&mut wire) => metadata,
    };
    // The fixture already returned turn/start result.turn.id="selected-turn".
    // No turn/started or turn/completed notification has been sent.
    drop(first);
    assert!(transport.active_turn_sessions().contains(&session));
    let _ = metadata
        .respond
        .send(vec![json!({"result":native_configured_readback()})]);
}

#[tokio::test]
async fn cancelling_optional_readback_keeps_the_next_prompt_behind_the_accepted_turn() {
    let (transport, session, mut wire, _) = readback_binding().await;
    queue(
        &transport,
        &session,
        &mut wire,
        json!({"modelId":"b","effort":"high"}),
    )
    .await
    .unwrap();
    let tracker = transport
        .capture_viewer_readiness(&session)
        .unwrap()
        .binding
        .tracker
        .clone();
    let mut first = Box::pin(transport.prompt(&session, "first".into()));
    let metadata = tokio::select! {
        done = &mut first => panic!("unexpected prompt completion: {done:?}"),
        metadata = accept_selected_start(&mut wire) => metadata,
    };
    drop(first);
    assert_eq!(
        tracker.active_turn_id("root").as_deref(),
        Some("selected-turn")
    );
    // Release the held metadata response so socket serialization cannot mask an
    // accidental second native start. Input may progress only after T1 ends.
    let _ = metadata
        .respond
        .send(vec![json!({"result":native_configured_readback()})]);
    let mut second = Box::pin(transport.prompt(&session, "second".into()));
    tokio::select! {
        done = &mut second => panic!("next prompt completed before accepted T1 ended: {done:?}"),
        request = wire.recv() => panic!("next native request before T1 terminal: {}", request.unwrap().method),
        _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {},
    }
    tracker.complete("root", "selected-turn");
    let (done, ()) = tokio::join!(&mut second, async {
        let request = tokio::time::timeout(std::time::Duration::from_millis(200), wire.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.method, "turn/start");
        assert!(request.params.get("model").is_none());
        request
            .respond
            .send(vec![json!({"result":{"turn":{"id":"next-turn"}}})])
            .unwrap();
    });
    done.unwrap();
    assert_eq!(tracker.active_turn_id("root").as_deref(), Some("next-turn"));
}

async fn bind_native_settings(
    bus: &CodexAppServerTransport,
    session: &SessionId,
) -> (CodexViewerReadiness, mpsc::UnboundedReceiver<Request>) {
    let (mut client, wire) = mock_connection_readback(true).await;
    Arc::get_mut(&mut client).unwrap().native_settings = true;
    bus.bind(session.clone(), client, "root".into());
    (bus.capture_viewer_readiness(session).unwrap(), wire)
}

fn complete_settings_observation(owner: &CodexViewerReadiness) -> Value {
    owner.with_switch_state(|state| state.facts()).unwrap()
}

async fn settings_write(wire: &mut mpsc::UnboundedReceiver<Request>) -> Request {
    let req = tokio::time::timeout(Duration::from_secs(2), wire.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(req.method, "thread/settings/update");
    assert_eq!(
        req.params,
        json!({"threadId":"root","model":"b","effort":"high"})
    );
    req
}

async fn observe_configured_settings(wire: &mut mpsc::UnboundedReceiver<Request>, thread: &str) {
    let readback = tokio::time::timeout(Duration::from_secs(2), wire.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(readback.method, "thread/read");
    assert_eq!(
        readback.params,
        json!({"threadId":"root","includeTurns":false})
    );
    readback
        .respond
        .send(vec![json!({"result":{"thread":{
            "id":thread, "status":{"type":"idle"}, "model":"b", "reasoningEffort":"high"
        }}})])
        .unwrap();
}

#[tokio::test]
async fn direct_settings_verified_idle_and_busy_apply_without_a_turn_start() {
    for busy in [false, true] {
        let bus = CodexAppServerTransport::new();
        let session = SessionId("direct-settings".into());
        let (owner, mut wire) = bind_native_settings(&bus, &session).await;
        let tracker = &owner.binding.tracker;
        tracker.observe_active_turn("root", "held");
        if !busy {
            tracker.observe_terminal_turn("root", "held");
        }
        let reply = queue(
            &bus,
            &session,
            &mut wire,
            json!({"modelId":"b","effort":"high"}),
        )
        .await
        .unwrap();
        let id = reply["modelSwitch"]["requested"]["requestId"].clone();
        if busy {
            tracker.observe_terminal_turn("root", "different-old-turn");
            assert!(
                tokio::time::timeout(Duration::from_millis(120), wire.recv())
                    .await
                    .is_err()
            );
            assert!(complete_settings_observation(&owner)["notSent"].is_null());
            assert!(complete_settings_observation(&owner)["sent"].is_null());
            tracker.observe_terminal_turn("root", "held");
        }
        settings_write(&mut wire)
            .await
            .respond
            .send(vec![json!({"result":{}})])
            .unwrap();
        observe_configured_settings(&mut wire, "root").await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while complete_settings_observation(&owner)["confirmed"]["requestId"] != id {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let confirmed = complete_settings_observation(&owner)["confirmed"].clone();
        assert_eq!(confirmed["modelId"], "b");
        assert_eq!(confirmed["effort"], "high");
        assert!(confirmed["nativeTurnId"].is_null());
        assert!(wire.try_recv().is_err());
    }
}

#[tokio::test]
async fn direct_settings_unchanged_busy_rechecks_revoked_authority_without_sending() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let bus = CodexAppServerTransport::new();
    let session = SessionId("settings-revoked".into());
    let (owner, mut wire) = bind_native_settings(&bus, &session).await;
    owner.binding.tracker.observe_active_turn("root", "held");
    let authorized = Arc::new(AtomicBool::new(true));
    let acl = authorized.clone();
    let (result, ()) = tokio::join!(
        bus.queue_model_switch(
            &session,
            json!({"sessionId":session.0,"modelId":"b","effort":"high"}),
            Arc::new(move || acl.load(Ordering::SeqCst).then_some(()).ok_or("revoked")),
        ),
        catalog_page(&mut wire, None, vec![row("b")], None),
    );
    assert!(result.is_ok());
    authorized.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), async {
        while complete_settings_observation(&owner)["notSent"]["reason"] != "revoked" {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    owner.binding.tracker.observe_terminal_turn("root", "held");
    assert!(
        tokio::time::timeout(Duration::from_millis(120), wire.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn direct_settings_method_not_found_or_wrong_readback_never_fall_back_to_a_turn() {
    for unsupported in [false, true] {
        let bus = CodexAppServerTransport::new();
        let session = SessionId("settings-no-fallback".into());
        let (owner, mut wire) = bind_native_settings(&bus, &session).await;
        owner.binding.tracker.observe_active_turn("root", "before");
        owner
            .binding
            .tracker
            .observe_terminal_turn("root", "before");
        queue(
            &bus,
            &session,
            &mut wire,
            json!({"modelId":"b","effort":"high"}),
        )
        .await
        .unwrap();
        let write = settings_write(&mut wire).await;
        if unsupported {
            write
                .respond
                .send(vec![
                    json!({"error":{"code":-32601,"message":"not supported"}}),
                ])
                .unwrap();
        } else {
            write.respond.send(vec![json!({"result":{}})]).unwrap();
            observe_configured_settings(&mut wire, "different-root").await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let facts = complete_settings_observation(&owner);
                assert!(facts["confirmed"].is_null());
                if facts["rejected"]["reason"] == "native_thread_settings_unsupported"
                    || facts["unconfirmed"]["reason"] == "settings_readback_unconfirmed"
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            owner
                .with_switch_state(|state| state.settings_unsupported)
                .unwrap(),
            unsupported
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(120), wire.recv())
                .await
                .is_err()
        );
    }
}

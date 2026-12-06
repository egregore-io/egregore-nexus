//! The peer-failure return port cannot acquire generic peer or operator authority.
#![recursion_limit = "256"]

use nexus::daemon::peer_delivery_failure::{valid_identity, valid_request, SOURCE};
use nexus_contracts::{DaemonIpcCaller, Kind, Locality, Tier};
use nexus_store::command_kinds;
use serde_json::{json, Value};

fn caller() -> DaemonIpcCaller {
    let id = format!("peer-delivery:lnk_test:{}", "a".repeat(64));
    DaemonIpcCaller {
        name: Some(SOURCE.into()),
        project: "default".into(),
        session_id: Some(id.clone()),
        runtime_id: Some(id.clone()),
        principal_id: Some(id),
        agent_id: None,
        client_key: None,
        kind: Kind::Notification,
        locality: Locality::Trusted,
        tier: Tier::Agent,
        access: Some("peer-delivery".into()),
    }
}
fn request() -> Value {
    let report = "a".repeat(64);
    json!({
        "target": { "kind": "agent", "agentId": "a-original-sender" },
        "source": SOURCE, "idempotencyKey": format!("peer-delivery:{report}"),
        "body": json!({
            "reportId": report, "localMessageId": "m-original", "remoteMessageId": "m-remote",
            "failedRecipientAgentId": "a-failed-recipient", "senderAgentId": "a-original-sender",
            "attempt": 1, "errorCode": "receiver_delivery_failed",
        }).to_string(),
    })
}
fn key() -> String {
    format!("peer-delivery:{}", "a".repeat(64))
}

#[test]
fn exact_notification_only_identity_and_target() {
    let caller = caller();
    let params = request();
    assert!(valid_identity(&caller));
    assert!(valid_request(
        command_kinds::notification::SEND,
        &caller,
        &params,
        Some(&key())
    ));
    for kind in [
        command_kinds::message_post::SEND,
        command_kinds::harness::PROMPT,
        command_kinds::thread::CREATE,
        command_kinds::admin::DELETE,
    ] {
        assert!(
            !valid_request(kind, &caller, &params, Some(&key())),
            "{kind}"
        );
    }
    for target in [
        json!({"kind":"agent","agentId":"replacement"}),
        json!({"kind":"name","name":"operator"}),
        json!({"kind":"auto","value":"sender"}),
        json!({"kind":"group","group":"all"}),
        json!({"kind":"thread","thread":"all"}),
    ] {
        let mut changed = params.clone();
        changed["target"] = target;
        assert!(!valid_request(
            command_kinds::notification::SEND,
            &caller,
            &changed,
            Some(&key())
        ));
    }
}

#[test]
fn spoofed_authority_and_unstructured_provider_text_are_refused() {
    let original = caller();
    for field in [
        "name",
        "project",
        "sessionId",
        "runtimeId",
        "principalId",
        "agentId",
        "clientKey",
        "kind",
        "locality",
        "tier",
        "access",
    ] {
        let mut changed = serde_json::to_value(&original).unwrap();
        changed[field] = match field {
            "kind" => json!("agent"),
            "locality" => json!("local"),
            "tier" => json!("admin"),
            _ => json!("spoof"),
        };
        let changed: DaemonIpcCaller = serde_json::from_value(changed).unwrap();
        assert!(!valid_identity(&changed), "{field}");
    }
    let mut params = request();
    for body in ["raw provider credentials", "{}", &"x".repeat(4097)] {
        params["body"] = json!(body);
        assert!(!valid_request(
            command_kinds::notification::SEND,
            &original,
            &params,
            Some(&key())
        ));
    }
    let mut params = request();
    let mut body: Value = serde_json::from_str(params["body"].as_str().unwrap()).unwrap();
    body["providerError"] = json!("private provider detail");
    params["body"] = json!(body.to_string());
    assert!(!valid_request(
        command_kinds::notification::SEND,
        &original,
        &params,
        Some(&key())
    ));
    assert!(!valid_request(
        command_kinds::notification::SEND,
        &original,
        &request(),
        None
    ));

    let mut uncertain = request();
    let mut uncertain_body: Value =
        serde_json::from_str(uncertain["body"].as_str().unwrap()).unwrap();
    uncertain_body["uncertainReceipt"] = json!(true);
    uncertain["body"] = json!(uncertain_body.to_string());
    assert!(valid_request(
        command_kinds::notification::SEND,
        &original,
        &uncertain,
        Some(&key())
    ));

    let mut bad_uncertain = request();
    let mut bad_body: Value = serde_json::from_str(bad_uncertain["body"].as_str().unwrap()).unwrap();
    bad_body["uncertainReceipt"] = json!("true");
    bad_uncertain["body"] = json!(bad_body.to_string());
    assert!(!valid_request(
        command_kinds::notification::SEND,
        &original,
        &bad_uncertain,
        Some(&key())
    ));
}

#[cfg(unix)]
#[test]
fn real_ipc_worker_notification_is_idempotent_and_generic_peer_spoofs_never_persist() {
    std::thread::Builder::new()
        .name("peer_failure_ingress".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(Box::pin(async {
                    use nexus::daemon::{command_worker, daemon_ipc, AppState};
                    use nexus_common::{now, Config};
                    use nexus_contracts::{
                        DaemonIpcCall, DaemonIpcRequest, HarnessId, RegisterRequest,
                        DAEMON_IPC_PROTOCOL_VERSION,
                    };
                    use nexus_store::{repos::DaemonState, Store};
                    use std::{sync::Arc, time::Duration};

                    let store = Arc::new(Store::open(":memory:").await.unwrap());
                    store.migrate().await.unwrap();
                    let state = AppState::wire(store, &Config::default());
                    state.wait_for_runtime_identity_ready().await.unwrap();
                    let registered = state
                        .identity
                        .register(RegisterRequest {
                            agent_id: None,
                            name: Some("sender".into()),
                            harness: HarnessId::new("test").unwrap(),
                            harness_session_id: "native-inert".into(),
                            project: "default".into(),
                            client_key: "ck_inert".into(),
                            runtime_credential: None,
                            tier: Tier::Agent,
                            kind: Some(Kind::Agent),
                            locality: Locality::Local,
                            access: None,
                            role: None,
                            cwd: None,
                        })
                        .await
                        .unwrap();
                    let agent_id = registered.agent_id.unwrap().0;
                    let mut params = request();
                    params["target"]["agentId"] = json!(agent_id);
                    let mut body: Value =
                        serde_json::from_str(params["body"].as_str().unwrap()).unwrap();
                    body["senderAgentId"] = params["target"]["agentId"].clone();
                    params["body"] = json!(body.to_string());
                    let worker = command_worker::spawn(state.clone());
                    let home = tempfile::tempdir().unwrap();
                    DaemonState::new(&state.store)
                        .set_boot_epoch("boot_peer_failure", now())
                        .await
                        .unwrap();
                    let handle = daemon_ipc::spawn_daemon_ipc(
                        state.clone(),
                        "boot_peer_failure".into(),
                        home.path(),
                    )
                    .unwrap();
                    let mut first = None;
                    for n in 0..2 {
                        let response = daemon_ipc::call_daemon_ipc(
                            home.path(),
                            DaemonIpcRequest {
                                version: DAEMON_IPC_PROTOCOL_VERSION,
                                token: String::new(),
                                request_id: format!("req_{n}"),
                                caller: Some(caller()),
                                call: DaemonIpcCall::Command {
                                    command_id: format!("cmd_{n}"),
                                    kind: command_kinds::notification::SEND.into(),
                                    params: params.clone(),
                                    idempotency_key: Some(key()),
                                },
                            },
                            Duration::from_secs(5),
                        )
                        .await
                        .unwrap();
                        assert!(response.error.is_none(), "{:?}", response.error);
                        let result = response.result.unwrap();
                        assert!(result["messageId"].as_str().is_some_and(|s| !s.is_empty()));
                        if let Some(first) = &first {
                            assert_eq!(first, &result);
                        } else {
                            first = Some(result);
                        }
                    }
                    for (n, kind) in [
                        command_kinds::message_post::SEND,
                        command_kinds::harness::PROMPT,
                        command_kinds::admin::DELETE,
                    ]
                    .iter()
                    .enumerate()
                    {
                        let response = daemon_ipc::call_daemon_ipc(
                            home.path(),
                            DaemonIpcRequest {
                                version: DAEMON_IPC_PROTOCOL_VERSION,
                                token: String::new(),
                                request_id: format!("spoof_{n}"),
                                caller: Some(caller()),
                                call: DaemonIpcCall::Command {
                                    command_id: format!("spoof_{n}"),
                                    kind: (*kind).into(),
                                    params: params.clone(),
                                    idempotency_key: Some(key()),
                                },
                            },
                            Duration::from_secs(5),
                        )
                        .await
                        .unwrap();
                        assert!(response.error.is_some(), "{kind}");
                    }
                    let mut rows = state
                        .store
                        .conn
                        .query(
                            "SELECT COUNT(*) FROM command_intents WHERE command_id LIKE 'spoof_%'",
                            (),
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                        0
                    );
                    drop(rows);
                    let mut rows = state
                        .store
                        .conn
                        .query(
                            "SELECT COUNT(*) FROM messages WHERE body = ?1",
                            libsql::params![params["body"].as_str().unwrap()],
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                        1
                    );
                    drop(rows);
                    for token in ["", "wrong-boot-token"] {
                        let mut socket = tokio::net::UnixStream::connect(&handle.endpoint().path)
                            .await
                            .unwrap();
                        let request = DaemonIpcRequest {
                            version: DAEMON_IPC_PROTOCOL_VERSION,
                            token: token.into(),
                            request_id: "bad-token".into(),
                            caller: Some(caller()),
                            call: DaemonIpcCall::Command {
                                command_id: "bad-token".into(),
                                kind: command_kinds::notification::SEND.into(),
                                params: params.clone(),
                                idempotency_key: Some(key()),
                            },
                        };
                        daemon_ipc::write_request_frame(&mut socket, &request)
                            .await
                            .unwrap();
                        let response = daemon_ipc::read_response_frame(&mut socket).await.unwrap();
                        assert_eq!(
                            response.error.unwrap().code,
                            nexus_contracts::codes::UNAUTHORIZED
                        );
                    }
                    command_worker::begin_shutdown(&state).await;
                    let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
                    handle.shutdown().await;
                }))
        })
        .unwrap()
        .join()
        .unwrap();
}

//! The peer-failure return port cannot acquire generic peer or operator authority.
#![recursion_limit = "256"]

use nexus::daemon::peer_delivery_failure::{
    valid_durable_request, valid_identity, valid_request, SOURCE,
};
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
        device_authority: None,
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
    assert!(!valid_request(
        command_kinds::notification::SEND,
        &original,
        &uncertain,
        Some(&key())
    ));
    assert!(valid_durable_request(
        command_kinds::notification::SEND,
        &original,
        &uncertain,
        Some(&key())
    ));
    assert!(valid_durable_request(
        command_kinds::notification::SEND,
        &original,
        &request(),
        Some(&key())
    ));

    for bad_marker in [
        json!(false),
        json!("true"),
        json!(1),
        json!(null),
        json!({}),
    ] {
        let mut malformed = request();
        let mut malformed_body: Value =
            serde_json::from_str(malformed["body"].as_str().unwrap()).unwrap();
        malformed_body["uncertainReceipt"] = bad_marker;
        malformed["body"] = json!(malformed_body.to_string());
        assert!(!valid_request(
            command_kinds::notification::SEND,
            &original,
            &malformed,
            Some(&key())
        ));
        assert!(!valid_durable_request(
            command_kinds::notification::SEND,
            &original,
            &malformed,
            Some(&key())
        ));
    }

    let mut uncertain_with_extra = request();
    let mut extra_body: Value =
        serde_json::from_str(uncertain_with_extra["body"].as_str().unwrap()).unwrap();
    extra_body["uncertainReceipt"] = json!(true);
    extra_body["extraKey"] = json!("nope");
    uncertain_with_extra["body"] = json!(extra_body.to_string());
    assert!(!valid_durable_request(
        command_kinds::notification::SEND,
        &original,
        &uncertain_with_extra,
        Some(&key())
    ));

    let mut extra_top = uncertain.clone();
    extra_top["extraTop"] = json!(true);
    assert!(!valid_durable_request(
        command_kinds::notification::SEND,
        &original,
        &extra_top,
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

#[cfg(unix)]
fn run_large_stack_async<F>(name: &str, fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(Box::pin(fut))
        })
        .unwrap()
        .join()
        .unwrap();
}

fn legacy_request_for_report(agent_id: &str, report: &str, uncertain: Option<Value>) -> Value {
    let mut body = json!({
        "reportId": report,
        "localMessageId": "m-original",
        "remoteMessageId": "m-remote",
        "failedRecipientAgentId": "a-failed-recipient",
        "senderAgentId": agent_id,
        "attempt": 1,
        "errorCode": "receiver_delivery_failed",
    });
    if let Some(marker) = uncertain {
        body.as_object_mut()
            .unwrap()
            .insert("uncertainReceipt".into(), marker);
    }
    json!({
        "target": { "kind": "agent", "agentId": agent_id },
        "source": SOURCE,
        "idempotencyKey": format!("peer-delivery:{report}"),
        "body": body.to_string(),
    })
}

fn new_peer_delivery_intent(
    command_id: &str,
    report: &str,
    params: &Value,
) -> nexus_store::repos::NewCommandIntent {
    let identity = format!("peer-delivery:lnk_test:{report}");
    nexus_store::repos::NewCommandIntent {
        command_id: command_id.into(),
        kind: command_kinds::notification::SEND.into(),
        project: "default".into(),
        caller_name: SOURCE.into(),
        caller_session_id: Some(identity.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(identity.clone()),
        caller_client_key: None,
        caller_principal_id: Some(identity),
        caller_kind: Some("trusted.notification".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: Some(format!("peer-delivery:{report}")),
        request_json: params.to_string(),
        created_at: 1,
    }
}

#[cfg(unix)]
#[test]
fn legacy_pending_and_recoverable_claimed_rows_drain_once_without_rewriting_request() {
    run_large_stack_async("peer_failure_legacy_drain", async {
        use nexus::daemon::{command_worker, AppState};
        use nexus_common::Config;
        use nexus_contracts::{HarnessId, RegisterRequest};
        use nexus_store::{repos::CommandIntents, Store};
        use std::sync::Arc;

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
                client_key: "ck_inert_drain".into(),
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
        let commands = CommandIntents::new(&state.store);

        // 1. Seed legacy 5760ea0d pending row with uncertainReceipt: true.
        let report_pending = "1".repeat(64);
        let pending_params =
            legacy_request_for_report(&agent_id, &report_pending, Some(json!(true)));
        let pending_intent =
            new_peer_delivery_intent("cmd_legacy_pending", &report_pending, &pending_params);
        let pending_request_bytes = pending_intent.request_json.clone();
        commands.insert_pending(pending_intent).await.unwrap();

        assert!(command_worker::process_next(&state).await.unwrap());
        let pending_after = commands.get("cmd_legacy_pending").await.unwrap().unwrap();
        assert_eq!(
            pending_after.status, "done",
            "legacy pending row failed to drain: {:?}",
            pending_after.error_json
        );
        assert_eq!(pending_after.request_json, pending_request_bytes);

        // 2. Seed legacy 5760ea0d recoverable claimed row (expired lease) with uncertainReceipt: true.
        let report_claimed = "2".repeat(64);
        let claimed_params =
            legacy_request_for_report(&agent_id, &report_claimed, Some(json!(true)));
        let claimed_intent =
            new_peer_delivery_intent("cmd_legacy_claimed", &report_claimed, &claimed_params);
        let claimed_request_bytes = claimed_intent.request_json.clone();
        commands.insert_pending(claimed_intent).await.unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE command_intents SET status = 'claimed', attempts = 1, claimed_at = 1, lease_until = 1 \
                 WHERE command_id = 'cmd_legacy_claimed'",
                (),
            )
            .await
            .unwrap();

        assert!(command_worker::process_next(&state).await.unwrap());
        let claimed_after = commands.get("cmd_legacy_claimed").await.unwrap().unwrap();
        assert_eq!(
            claimed_after.status, "done",
            "legacy recoverable claimed row failed to drain: {:?}",
            claimed_after.error_json
        );
        assert_eq!(claimed_after.request_json, claimed_request_bytes);

        let mut rows = state
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM messages WHERE from_name = ?1 AND to_agent_id = ?2",
                libsql::params![SOURCE, agent_id.clone()],
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
        drop(rows);

        // 3. Seed malformed legacy markers and extra field: durable drain MUST refuse all of them.
        for (idx, (bad_marker, extra_key)) in [
            (Some(json!(false)), false),
            (Some(json!("true")), false),
            (Some(json!(1)), false),
            (Some(json!(null)), false),
            (Some(json!(true)), true),
        ]
        .into_iter()
        .enumerate()
        {
            let report_bad = format!("{:064x}", 100 + idx);
            let mut bad_params = legacy_request_for_report(&agent_id, &report_bad, bad_marker);
            if extra_key {
                let mut body: Value =
                    serde_json::from_str(bad_params["body"].as_str().unwrap()).unwrap();
                body["providerError"] = json!("must-reject");
                bad_params["body"] = json!(body.to_string());
            }
            let cmd_id = format!("cmd_legacy_bad_{idx}");
            commands
                .insert_pending(new_peer_delivery_intent(&cmd_id, &report_bad, &bad_params))
                .await
                .unwrap();
            assert!(command_worker::process_next(&state).await.unwrap());
            let bad_after = commands.get(&cmd_id).await.unwrap().unwrap();
            assert_eq!(
                bad_after.status, "error",
                "malformed legacy row {idx} must fail durable drain"
            );
        }

        let mut rows = state
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM messages WHERE from_name = ?1",
                libsql::params![SOURCE],
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
    });
}

#[cfg(unix)]
#[test]
fn upgrade_replay_after_legacy_commit_and_origin_history_recovers_same_receipt() {
    run_large_stack_async("peer_failure_upgrade_replay", async {
        use nexus::daemon::{command_worker, daemon_ipc, AppState};
        use nexus_common::{now, Config};
        use nexus_contracts::{
            DaemonIpcCall, DaemonIpcRequest, HarnessId, RegisterRequest,
            DAEMON_IPC_PROTOCOL_VERSION,
        };
        use nexus_store::{repos::CommandIntents, repos::DaemonState, Store};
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
                client_key: "ck_inert_replay".into(),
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
        let commands = CommandIntents::new(&state.store);

        // (A) Seed legacy 5760ea0d committed notification (uncertainReceipt: true) whose ACK was lost.
        let report_done = "a".repeat(64);
        let legacy_done_params =
            legacy_request_for_report(&agent_id, &report_done, Some(json!(true)));
        let legacy_done_intent = new_peer_delivery_intent(
            "cmd_legacy_done_lost_ack",
            &report_done,
            &legacy_done_params,
        );
        let legacy_done_request_bytes = legacy_done_intent.request_json.clone();
        commands.insert_pending(legacy_done_intent).await.unwrap();
        assert!(command_worker::process_next(&state).await.unwrap());
        let done_row = commands
            .get("cmd_legacy_done_lost_ack")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done_row.status, "done");
        let original_result: Value =
            serde_json::from_str(done_row.result_json.as_deref().unwrap()).unwrap();
        let original_message_id = original_result["messageId"].as_str().unwrap().to_string();

        // Commit canonical origin DM history row before the upgraded Gateway replays.
        state
            .store
            .conn
            .execute(
                "INSERT INTO messages (message_id, from_name, kind, to_name, body, project, created_at, from_agent_id) \
                 VALUES ('m-original', 'sender', 'dm', 'receiver@remote', 'origin dm', 'default', 1, ?1)",
                libsql::params![agent_id.clone()],
            )
            .await
            .unwrap();

        // (B) Seed a not-yet-terminal legacy 5760ea0d recoverable claimed row before starting worker/IPC.
        let report_claimed = "b".repeat(64);
        let legacy_claimed_params =
            legacy_request_for_report(&agent_id, &report_claimed, Some(json!(true)));
        commands
            .insert_pending(new_peer_delivery_intent(
                "cmd_legacy_claimed_replay",
                &report_claimed,
                &legacy_claimed_params,
            ))
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE command_intents SET status = 'claimed', attempts = 1, claimed_at = 1, lease_until = 1 \
                 WHERE command_id = 'cmd_legacy_claimed_replay'",
                (),
            )
            .await
            .unwrap();

        let worker = command_worker::spawn(state.clone());
        let home = tempfile::tempdir().unwrap();
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_peer_upgrade", now())
            .await
            .unwrap();
        let handle =
            daemon_ipc::spawn_daemon_ipc(state.clone(), "boot_peer_upgrade".into(), home.path())
                .unwrap();

        let make_caller = |report: &str| {
            let id = format!("peer-delivery:lnk_test:{report}");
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
                device_authority: None,
            }
        };

        // Replay completed lost-ACK row with upgraded 7-field body (no uncertainReceipt).
        let upgraded_done_params = legacy_request_for_report(&agent_id, &report_done, None);
        let response_done = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req_upgrade_done".into(),
                caller: Some(make_caller(&report_done)),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_upgrade_done_replay".into(),
                    kind: command_kinds::notification::SEND.into(),
                    params: upgraded_done_params.clone(),
                    idempotency_key: Some(format!("peer-delivery:{report_done}")),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(response_done.error.is_none(), "{:?}", response_done.error);
        assert_eq!(
            response_done.result.unwrap()["messageId"],
            original_message_id
        );
        let persisted_done = commands
            .get("cmd_legacy_done_lost_ack")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted_done.request_json, legacy_done_request_bytes);

        // Replay not-yet-terminal claimed row with upgraded 7-field body.
        let upgraded_claimed_params = legacy_request_for_report(&agent_id, &report_claimed, None);
        let response_claimed = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req_upgrade_claimed".into(),
                caller: Some(make_caller(&report_claimed)),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_upgrade_claimed_replay".into(),
                    kind: command_kinds::notification::SEND.into(),
                    params: upgraded_claimed_params,
                    idempotency_key: Some(format!("peer-delivery:{report_claimed}")),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(
            response_claimed.error.is_none(),
            "{:?}",
            response_claimed.error
        );
        let claimed_message_id = response_claimed.result.unwrap()["messageId"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(!claimed_message_id.is_empty());

        // Conflicting replay against legacy done row MUST fail closed.
        let mut mutated_done_params = upgraded_done_params;
        let mut body: Value =
            serde_json::from_str(mutated_done_params["body"].as_str().unwrap()).unwrap();
        body["remoteMessageId"] = json!("m-remote-tampered");
        mutated_done_params["body"] = json!(body.to_string());
        let conflict_resp = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req_conflict".into(),
                caller: Some(make_caller(&report_done)),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_conflict_replay".into(),
                    kind: command_kinds::notification::SEND.into(),
                    params: mutated_done_params,
                    idempotency_key: Some(format!("peer-delivery:{report_done}")),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(conflict_resp.error.is_some());

        // New IPC submission carrying uncertainReceipt: true MUST be refused at ingress.
        let report_new = "c".repeat(64);
        let new_with_legacy_marker =
            legacy_request_for_report(&agent_id, &report_new, Some(json!(true)));
        let refused_new = daemon_ipc::call_daemon_ipc(
            home.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "req_refused_legacy_ingress".into(),
                caller: Some(make_caller(&report_new)),
                call: DaemonIpcCall::Command {
                    command_id: "cmd_refused_legacy_ingress".into(),
                    kind: command_kinds::notification::SEND.into(),
                    params: new_with_legacy_marker,
                    idempotency_key: Some(format!("peer-delivery:{report_new}")),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(refused_new.error.is_some());

        let mut rows = state
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM messages WHERE from_name = ?1",
                libsql::params![SOURCE],
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
        drop(rows);

        let mut rows = state
            .store
            .conn
            .query("SELECT COUNT(*) FROM command_intents", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
        drop(rows);

        command_worker::begin_shutdown(&state).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
        handle.shutdown().await;
    });
}

#[test]
fn pre_injection_attempt_zero_failure_notification_is_valid() {
    let caller = caller();
    let report = "a".repeat(64);
    let mut params = request();
    let mut body: Value = serde_json::from_str(params["body"].as_str().unwrap()).unwrap();
    body["attempt"] = json!(0);
    params["body"] = json!(body.to_string());
    assert!(
        valid_request(
            command_kinds::notification::SEND,
            &caller,
            &params,
            Some(&format!("peer-delivery:{report}")),
        ),
        "pre-injection attempt=0 terminal failures (target_dead/target_unreachable) must be accepted"
    );
    assert!(
        valid_durable_request(
            command_kinds::notification::SEND,
            &caller,
            &params,
            Some(&format!("peer-delivery:{report}")),
        ),
        "durable pre-injection attempt=0 terminal failures must also drain cleanly"
    );
}

#[tokio::test]
async fn local_pre_injection_target_dead_and_unreachable_notify_sender() {
    use nexus::daemon::app::AppState;
    use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus_common::{now, Config};
    use nexus_contracts::{
        AgentId, GatewayProjectionKind, Message, MessageId, ProjectId, Provenance, Scope, SessionId,
    };
    use nexus_store::repos::{
        AgentRuntimes, Agents, DaemonState, Inbox, Messages, NewAgent, NewAgentRuntime, NewSession,
        Sessions,
    };
    use nexus_store::Store;
    use std::sync::Arc;
    use std::time::Duration;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    for (aid, name, sid, presence) in [
        ("a_alice_t1032", "alice", "s_alice_t1032", "online"),
        ("a_bravo_dead", "bravo-dead", "s_bravo_dead", "offline"),
        (
            "a_carol_unreach_t1032",
            "carol-unreach",
            "s_carol_unreach_t1032",
            "offline",
        ),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
                presence: Some(presence.into()),
                active: true,
            })
            .await
            .unwrap();
        let created_sid = Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some("76af2d5f-2357-4ef7-b10e-c18f0a98292c".into()),
                client_key: Some(format!("ck_{sid}")),
                cwd: Some("/tmp".into()),
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&created_sid, aid)
            .await
            .unwrap();
    }
    store
        .conn
        .execute(
            "UPDATE sessions SET cwd = '/nonexistent-t1032-cwd' WHERE session_id = 's_carol_unreach_t1032'",
            (),
        )
        .await
        .unwrap();
    Agents::new(&store)
        .mark_dead("a_bravo_dead", "operator_marked_dead")
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1032_local", now())
        .await
        .unwrap();

    let mut config = Config::default();
    config.revive_on_startup = false;
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &config, Some(publisher));
    state.wait_for_runtime_identity_ready().await.unwrap();

    let insert_dm = |msg_id: &str, to_agent: &str, to_sid: &str, body: &str| {
        let store = store.clone();
        let msg_id = msg_id.to_string();
        let to_agent = to_agent.to_string();
        let to_sid = to_sid.to_string();
        let body = body.to_string();
        async move {
            let msg = Message {
                id: MessageId(msg_id),
                project: ProjectId("default".into()),
                from: "alice".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                summary: None,
                provenance: Provenance {
                    from: "alice".into(),
                    kind: Kind::Agent,
                    locality: Locality::Local,
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                body,
                created_at: now(),
                auto_reply: false,
                relay: None,
            };
            Messages::new(&store)
                .insert_with_agents(&msg, Some("a_alice_t1032"), Some(&to_agent))
                .await
                .unwrap();
            Inbox::new(&store)
                .enqueue(&msg.id, &SessionId(to_sid))
                .await
                .unwrap();
        }
    };

    insert_dm(
        "m_local_dead",
        "a_bravo_dead",
        "s_bravo_dead",
        "hi dead bravo",
    )
    .await;
    state.wake_dm_agent(
        Some("bravo-dead".into()),
        Some(AgentId("a_bravo_dead".into())),
        "default".into(),
        MessageId("m_local_dead".into()),
    );

    // Advance carol to 3rd revive failure.
    state.record_pending_respawn_failure(&SessionId("s_carol_unreach_t1032".into()), now());
    state.record_pending_respawn_failure(&SessionId("s_carol_unreach_t1032".into()), now());
    insert_dm(
        "m_local_unreach",
        "a_carol_unreach_t1032",
        "s_carol_unreach_t1032",
        "hi unreach carol",
    )
    .await;
    state.wake_dm_agent(
        Some("carol-unreach".into()),
        Some(AgentId("a_carol_unreach_t1032".into())),
        "default".into(),
        MessageId("m_local_unreach".into()),
    );

    let mut settled = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline && settled < 2 {
        if let Ok(Ok(GatewayStreamFrame::Projection { event })) =
            tokio::time::timeout(Duration::from_millis(50), rx.recv()).await
        {
            if event.kind == GatewayProjectionKind::DeliverySettled
                && matches!(
                    event.payload["messageId"].as_str(),
                    Some("m_local_dead" | "m_local_unreach")
                )
            {
                settled += 1;
            }
        }
    }
    assert_eq!(settled, 2, "both pre-injection failures must settle");

    let alice_inbox = Inbox::new(&store)
        .pending_for(&SessionId("s_alice_t1032".into()), "default", 20)
        .await
        .unwrap();
    assert!(
        alice_inbox
            .iter()
            .any(|(_, msg)| msg.provenance.kind == Kind::Notification
                && msg.body.contains("target_dead")),
        "local sender alice must receive target_dead failure notice in inbox, got: {alice_inbox:?}"
    );
    assert!(
        alice_inbox
            .iter()
            .any(|(_, msg)| msg.provenance.kind == Kind::Notification && msg.body.contains("target_unreachable")),
        "local sender alice must receive target_unreachable failure notice in inbox, got: {alice_inbox:?}"
    );

    state.shutdown_startup_revive_coordinator().await;
}

#[tokio::test]
async fn anti_loop_notification_and_boot_dead_letter_projection() {
    use nexus::daemon::app::AppState;
    use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus_common::{now, Config};
    use nexus_contracts::{
        AgentId, GatewayProjectionKind, Message, MessageId, ProjectId, Provenance, Scope, SessionId,
    };
    use nexus_store::repos::{
        AgentRuntimes, Agents, DaemonState, Inbox, Messages, NewAgent, NewAgentRuntime, NewSession,
        Sessions,
    };
    use nexus_store::Store;
    use std::sync::Arc;
    use std::time::Duration;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    // Online sender alice + live dead-agent session for attempt=0 notification anti-loop check.
    for (aid, name, sid, presence) in [
        (
            "a_alice_boot_t1032",
            "alice",
            "s_alice_boot_t1032",
            "online",
        ),
        (
            "a_bravo_dead_notif",
            "bravo-dead-notif",
            "s_bravo_dead_notif",
            "offline",
        ),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: "claude".into(),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
                presence: Some(presence.into()),
                active: true,
            })
            .await
            .unwrap();
        let created_sid = Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some("76af2d5f-2357-4ef7-b10e-c18f0a98292c".into()),
                client_key: Some(format!("ck_{sid}")),
                cwd: Some("/tmp".into()),
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&created_sid, aid)
            .await
            .unwrap();
    }
    Agents::new(&store)
        .mark_dead("a_bravo_dead_notif", "operator_marked_dead")
        .await
        .unwrap();

    // Dead recipient with no live session or active runtime for boot dead-lettering.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_bravo_boot_dead".into(),
            project: "default".into(),
            name: Some("bravo-boot-dead".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&store)
        .mark_dead("a_bravo_boot_dead", "operator_marked_dead")
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1032_antiloop", now())
        .await
        .unwrap();

    let mut config = Config::default();
    config.revive_on_startup = false;
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &config, Some(publisher));
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Pre-injection anti-loop: Kind::Notification failing at attempt=0 MUST settle without notifying alice.
    let notif_msg = Message {
        id: MessageId("m_notif_attempt0".into()),
        project: ProjectId("default".into()),
        from: "alice".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        summary: None,
        provenance: Provenance {
            from: "alice".into(),
            kind: Kind::Notification,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        body: "prior failure notice".into(),
        created_at: now(),
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(
            &notif_msg,
            Some("a_alice_boot_t1032"),
            Some("a_bravo_dead_notif"),
        )
        .await
        .unwrap();
    Inbox::new(&store)
        .enqueue(&notif_msg.id, &SessionId("s_bravo_dead_notif".into()))
        .await
        .unwrap();
    state.wake_dm_agent(
        Some("bravo-dead-notif".into()),
        Some(AgentId("a_bravo_dead_notif".into())),
        "default".into(),
        MessageId("m_notif_attempt0".into()),
    );

    let mut notif_settled = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline && !notif_settled {
        if let Ok(Ok(GatewayStreamFrame::Projection { event })) =
            tokio::time::timeout(Duration::from_millis(50), rx.recv()).await
        {
            if event.kind == GatewayProjectionKind::DeliverySettled
                && event.payload["messageId"].as_str() == Some("m_notif_attempt0")
            {
                assert_eq!(event.payload["attempt"].as_i64(), Some(0));
                assert_eq!(event.payload["errorCode"].as_str(), Some("target_dead"));
                notif_settled = true;
            }
        }
    }
    assert!(notif_settled, "notification must settle at attempt=0");
    assert!(
        Inbox::new(&store)
            .pending_for(&SessionId("s_alice_boot_t1032".into()), "default", 20)
            .await
            .unwrap()
            .is_empty(),
        "failed Kind::Notification at attempt=0 MUST NOT emit a recursive failure notice"
    );

    // 2. Boot dead-lettering: enqueue one agent DM + one Kind::Notification DM to dead runtime-less recipient.
    for (msg_id, kind) in [
        ("m_boot_dead_dm", Kind::Agent),
        ("m_boot_dead_notif", Kind::Notification),
    ] {
        let msg = Message {
            id: MessageId(msg_id.into()),
            project: ProjectId("default".into()),
            from: "alice".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            provenance: Provenance {
                from: "alice".into(),
                kind,
                locality: Locality::Local,
                access: None,
                thread: None,
                topic: None,
                stamp: None,
                node: None,
                via: None,
            },
            body: format!("boot test {msg_id}"),
            created_at: now(),
            auto_reply: false,
            relay: None,
        };
        Messages::new(&store)
            .insert_with_agents(&msg, Some("a_alice_boot_t1032"), Some("a_bravo_boot_dead"))
            .await
            .unwrap();
        let in_flight_id = format!("if_{msg_id}");
        store
            .conn
            .execute(
                "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, state, delivery_timing)
                 VALUES (?1, ?2, 's_bravo_boot_dead', 'a_bravo_boot_dead', 'pending', 'after_tool_loop')",
                libsql::params![in_flight_id, msg_id],
            )
            .await
            .unwrap();
    }

    state.respawn_pending_agents().await;

    let mut boot_settled = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline && boot_settled.len() < 2 {
        if let Ok(Ok(GatewayStreamFrame::Projection { event })) =
            tokio::time::timeout(Duration::from_millis(50), rx.recv()).await
        {
            if event.kind == GatewayProjectionKind::DeliverySettled {
                if let Some(mid) = event.payload["messageId"].as_str() {
                    if matches!(mid, "m_boot_dead_dm" | "m_boot_dead_notif") {
                        assert_eq!(event.payload["state"].as_str(), Some("error"));
                        assert_eq!(event.payload["errorCode"].as_str(), Some("target_dead"));
                        boot_settled.push(mid.to_string());
                    }
                }
            }
        }
    }
    boot_settled.sort();
    assert_eq!(
        boot_settled,
        vec![
            "m_boot_dead_dm".to_string(),
            "m_boot_dead_notif".to_string()
        ],
        "boot dead-lettering must project delivery.settled for both rows"
    );

    let alice_boot_inbox = Inbox::new(&store)
        .pending_for(&SessionId("s_alice_boot_t1032".into()), "default", 20)
        .await
        .unwrap();
    let failure_notices: Vec<_> = alice_boot_inbox
        .iter()
        .filter(|(_, msg)| {
            msg.provenance.kind == Kind::Notification && msg.body.contains("target_dead")
        })
        .collect();
    assert_eq!(
        failure_notices.len(),
        1,
        "boot dead-lettering must notify alice once for m_boot_dead_dm and skip m_boot_dead_notif, got: {alice_boot_inbox:?}"
    );

    state.shutdown_startup_revive_coordinator().await;
}

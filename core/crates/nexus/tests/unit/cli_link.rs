#![cfg(test)]

use std::sync::{Arc, Mutex};

use crate::cli::Cli;
use axum::{
    extract::State,
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use tempfile::TempDir;

use super::*;

#[derive(Default)]
struct MockGatewayState {
    talk_enabled: bool,
    requests: Vec<(String, String, Option<Value>, bool)>,
    conflict_on_accept: bool,
}

struct TestBootstrap {
    talk_flag: Arc<Mutex<bool>>,
    started_calls: Arc<Mutex<Vec<bool>>>,
    restart_calls: Arc<Mutex<usize>>,
}

impl GatewayBootstrap for TestBootstrap {
    fn enable_talk_persisted(&self, home: &Path) -> Result<bool, LinkError> {
        let prev = allow_talk_links_configured(home);
        persist_allow_talk_links(home, true)
            .map_err(|err| LinkError::Lifecycle(err.to_string()))?;
        Ok(!prev)
    }

    fn ensure_started<'a>(
        &'a self,
        home: &'a Path,
        with_talk: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
        Box::pin(async move {
            self.started_calls.lock().unwrap().push(with_talk);
            if with_talk {
                self.enable_talk_persisted(home)?;
                *self.talk_flag.lock().unwrap() = true;
            }
            Ok(())
        })
    }

    fn restart_with_talk<'a>(
        &'a self,
        home: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
        Box::pin(async move {
            persist_allow_talk_links(home, true)
                .map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            *self.talk_flag.lock().unwrap() = true;
            *self.restart_calls.lock().unwrap() += 1;
            Ok(())
        })
    }
}

async fn spawn_mock_gateway(
    talk_enabled: bool,
) -> (
    String,
    Arc<Mutex<MockGatewayState>>,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(Mutex::new(MockGatewayState {
        talk_enabled,
        ..Default::default()
    }));

    let app = Router::new()
        .route(
            "/api/v1/links/invites",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                let mut guard = st.lock().unwrap();
                guard.requests.push(("POST".into(), "/api/v1/links/invites".into(), Some(body.clone()), has_ipc));
                if body.get("mode").and_then(Value::as_str) == Some("talk") && !guard.talk_enabled {
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(json!({ "error": { "code": "talk_mode_disabled", "message": "talk-only peer links are disabled by default" } })),
                    );
                }
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "invite": { "inviteId": "inv_1", "mode": "talk", "node": "*", "expiresAt": 1999999999000i64 },
                        "token": "nxinv_secret",
                        "inviteCode": "nxinvite_abc123"
                    })),
                )
            }),
        )
        .route(
            "/api/v1/links/accept",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                let mut guard = st.lock().unwrap();
                guard.requests.push(("POST".into(), "/api/v1/links/accept".into(), Some(body.clone()), has_ipc));
                if guard.conflict_on_accept {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "error": {
                                "code": "node_name_conflict",
                                "message": "peer node name \"owner\" conflicts with this node's own name; try renaming one node to \"owner-2\"",
                                "suggestedAlias": "owner-2"
                            }
                        })),
                    );
                }
                if !guard.talk_enabled {
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(json!({ "error": { "code": "talk_mode_disabled", "message": "talk-only peer links are disabled by default" } })),
                    );
                }
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "link": { "node": "owner", "mode": "talk", "direction": "outbound", "approvalState": "pending", "status": "connecting" }
                    })),
                )
            }),
        )
        .route(
            "/api/v1/links",
            get(|State(st): State<Arc<Mutex<MockGatewayState>>>| async move {
                st.lock().unwrap().requests.push(("GET".into(), "/api/v1/links".into(), None, false));
                Json(json!({
                    "node": "milan",
                    "nodeId": "11111111-1111-4111-8111-111111111111",
                    "ownerName": "Milan",
                    "links": [{
                        "node": "owner-2",
                        "wireNodeName": "owner",
                        "remoteNodeId": "abcdef12-3456-4789-9abc-def123456789",
                        "mode": "talk",
                        "direction": "outbound",
                        "approvalState": "approved",
                        "status": "connected"
                    }]
                }))
            }),
        )
        .route(
            "/api/v1/links/owner/approve",
            post(|| async { Json(json!({ "ok": true, "link": { "node": "owner", "mode": "talk", "direction": "inbound", "approvalState": "approved", "status": "connected" } })) }),
        )
        .route(
            "/api/v1/links/owner-2/visibility",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let ipc = headers.contains_key("x-nexus-local-ipc-token");
                st.lock().unwrap().requests.push(("POST".into(), "/api/v1/links/owner-2/visibility".into(), Some(body.clone()), ipc));
                if body["visibility"] == "old-protocol" {
                    return (StatusCode::CONFLICT, Json(json!({"error": {
                        "code":"peer_protocol_upgrade_required", "message":"Peer requires Nexus >= 0.2.3; renew the link"
                    }})));
                }
                (StatusCode::OK, Json(json!({"link":{"node":"owner-2","visibility":body["visibility"]}})))
            }),
        )
        .route(
            "/api/v1/links/owner-2/rename",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                st.lock().unwrap().requests.push(("POST".into(), "/api/v1/links/owner-2/rename".into(), Some(body.clone()), has_ipc));
                let next = body.get("label").and_then(Value::as_str).unwrap_or("owner-laptop");
                Json(json!({
                    "ok": true,
                    "from": "owner-2",
                    "to": next,
                    "link": {
                        "node": next,
                        "wireNodeName": "owner",
                        "remoteNodeId": "abcdef12-3456-4789-9abc-def123456789",
                        "mode": "talk",
                        "direction": "outbound",
                        "approvalState": "approved",
                        "status": "connected"
                    }
                }))
            }),
        )
        .route(
            "/api/v1/links/relay",
            get(|State(st): State<Arc<Mutex<MockGatewayState>>>| async move {
                st.lock()
                    .unwrap()
                    .requests
                    .push(("GET".into(), "/api/v1/links/relay".into(), None, false));
                Json(json!({
                    "relayUrl": "https://relay.example.test",
                    "source": "catalog",
                    "connected": true,
                    "authMode": "node-identity",
                    "lastError": null,
                    "publicUrl": null,
                    "catalog": [
                        { "id": "default", "url": "https://relay.example.test", "default": true }
                    ]
                }))
            })
            .put(
                |State(st): State<Arc<Mutex<MockGatewayState>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                    st.lock().unwrap().requests.push((
                        "PUT".into(),
                        "/api/v1/links/relay".into(),
                        Some(body.clone()),
                        has_ipc,
                    ));
                    if body.get("disabled").and_then(Value::as_bool) == Some(true) {
                        return Json(json!({
                            "relayUrl": null,
                            "source": "disabled",
                            "connected": false,
                            "authMode": "none",
                            "lastError": null,
                            "publicUrl": null,
                            "catalog": []
                        }));
                    }
                    if body.get("reset").and_then(Value::as_bool) == Some(true) {
                        return Json(json!({
                            "relayUrl": null,
                            "source": "unset",
                            "connected": false,
                            "authMode": "none",
                            "lastError": null,
                            "publicUrl": null,
                            "catalog": []
                        }));
                    }
                    let url = body
                        .get("relayUrl")
                        .and_then(Value::as_str)
                        .unwrap_or("https://selfhost.example.test");
                    Json(json!({
                        "relayUrl": url,
                        "source": "user",
                        "connected": true,
                        "authMode": "node-identity",
                        "lastError": null,
                        "publicUrl": null,
                        "catalog": []
                    }))
                },
            ),
        )
        .route(
            "/api/v1/links/owner",
            get(|| async {
                Json(json!({
                    "link": {
                        "node": "owner",
                        "wireNodeName": "owner",
                        "remoteNodeId": "abcdef12-3456-4789-9abc-def123456789",
                        "mode": "talk",
                        "direction": "outbound",
                        "approvalState": "approved",
                        "status": "connected"
                    },
                    "sharedThreads": [],
                    "remoteAgents": []
                }))
            })
            .delete(|| async { Json(json!({ "ok": true, "node": "owner" })) }),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state, handle)
}

#[test]
fn ttl_and_url_parsers_validate_inputs() {
    assert_eq!(parse_ttl_ms("30s").unwrap(), 30_000);
    assert_eq!(parse_ttl_ms("15m").unwrap(), 900_000);
    assert_eq!(parse_ttl_ms("2h").unwrap(), 7_200_000);
    assert_eq!(parse_ttl_ms("1d").unwrap(), 86_400_000);
    assert!(parse_ttl_ms("0s").is_err());
    assert!(parse_ttl_ms("8d").is_err());
    assert!(parse_ttl_ms("bad").is_err());

    assert_eq!(
        mask_url("http://user:pass@127.0.0.1:4100/path?token=secret#frag"),
        "http://***:***@127.0.0.1:4100/path?token=…#…"
    );
}

#[tokio::test]
async fn accept_and_invite_talk_persist_setting_and_restart_on_501() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, state, _server) = spawn_mock_gateway(false).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&json!({ "url": url, "localBusToken": "secret_ipc_tok" })).unwrap(),
    )
    .unwrap();

    let talk_flag = Arc::new(Mutex::new(false));
    let restart_calls = Arc::new(Mutex::new(0));
    let bootstrap = TestBootstrap {
        talk_flag: talk_flag.clone(),
        started_calls: Arc::new(Mutex::new(Vec::new())),
        restart_calls: restart_calls.clone(),
    };

    // Sync mock server state with TestBootstrap restart side effect:
    // first call gets 501; override TestBootstrap to flip `state.talk_enabled`.
    struct SyncBootstrap<'a> {
        inner: TestBootstrap,
        st: &'a Mutex<MockGatewayState>,
    }
    impl GatewayBootstrap for SyncBootstrap<'_> {
        fn enable_talk_persisted(&self, home: &Path) -> Result<bool, LinkError> {
            self.inner.enable_talk_persisted(home)
        }
        fn ensure_started<'a>(
            &'a self,
            home: &'a Path,
            with_talk: bool,
        ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
            self.inner.ensure_started(home, with_talk)
        }
        fn restart_with_talk<'a>(
            &'a self,
            home: &'a Path,
        ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
            let fut = self.inner.restart_with_talk(home);
            Box::pin(async move {
                fut.await?;
                self.st.lock().unwrap().talk_enabled = true;
                Ok(())
            })
        }
    }
    let sync_boot = SyncBootstrap {
        inner: bootstrap,
        st: &state,
    };

    let (_, accept_msg) = run_with(
        dir.path(),
        &sync_boot,
        LinkCmd::Accept(LinkAcceptArgs {
            invite_code: Some("nxinvite_test".into()),
            node: None,
            url: None,
            token: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    assert!(accept_msg.contains("Accepted peer link"));
    assert!(allow_talk_links_configured(dir.path()));
    assert_eq!(*restart_calls.lock().unwrap(), 1);
    // Never sends x-nexus-local-ipc-token to /api/v1/links*.
    assert!(state
        .lock()
        .unwrap()
        .requests
        .iter()
        .all(|(_, _, _, ipc)| !ipc));

    // Reset server talk flag to false and verify invite --mode talk also restarts on 501.
    state.lock().unwrap().talk_enabled = false;
    let (_, invite_msg) = run_with(
        dir.path(),
        &sync_boot,
        LinkCmd::Invite(LinkInviteArgs {
            mode: Some("talk".into()),
            node: None,
            ttl: Some("15m".into()),
            public_url: None,
            visibility: None,
        }),
    )
    .await
    .unwrap();
    assert!(invite_msg.contains("nxinvite_abc123"));
    assert!(state
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|(_, path, _, _)| path == "/api/v1/links/invites")
        .all(|(_, _, body, _)| body
            .as_ref()
            .is_some_and(|body| body.get("grants").is_none())));
    assert_eq!(*restart_calls.lock().unwrap(), 2);

    // Verify 409 node_name_conflict surfaces suggested alias.
    state.lock().unwrap().conflict_on_accept = true;
    let err = run_with(
        dir.path(),
        &sync_boot,
        LinkCmd::Accept(LinkAcceptArgs {
            invite_code: Some("nxinvite_test".into()),
            node: None,
            url: None,
            token: None,
            mode: None,
        }),
    )
    .await
    .unwrap_err();
    assert!(err.format_message().contains("node_name_conflict"));
    assert!(err.format_message().contains("owner-2"));
}

#[tokio::test]
async fn accept_bootstraps_gateway_with_talk_when_missing() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, _state, _server) = spawn_mock_gateway(true).await;

    struct MissingGatewayBootstrap {
        gateway_url: String,
        started: Mutex<Vec<bool>>,
    }
    impl GatewayBootstrap for MissingGatewayBootstrap {
        fn enable_talk_persisted(&self, home: &Path) -> Result<bool, LinkError> {
            persist_allow_talk_links(home, true)
                .map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            Ok(true)
        }
        fn ensure_started<'a>(
            &'a self,
            home: &'a Path,
            with_talk: bool,
        ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
            Box::pin(async move {
                self.started.lock().unwrap().push(with_talk);
                if with_talk {
                    self.enable_talk_persisted(home)?;
                }
                std::fs::write(
                    home.join("gateway.json"),
                    serde_json::to_string(&json!({ "url": self.gateway_url })).unwrap(),
                )
                .unwrap();
                Ok(())
            })
        }
        fn restart_with_talk<'a>(
            &'a self,
            _home: &'a Path,
        ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
            Box::pin(async { Ok(()) })
        }
    }

    let boot = MissingGatewayBootstrap {
        gateway_url: url,
        started: Mutex::new(Vec::new()),
    };
    let (_, msg) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Accept(LinkAcceptArgs {
            invite_code: Some("nxinvite_fresh".into()),
            node: None,
            url: None,
            token: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    assert!(msg.contains("Accepted peer link"));
    assert_eq!(*boot.started.lock().unwrap(), vec![true]);
    assert!(allow_talk_links_configured(dir.path()));
}

#[tokio::test]
async fn list_shows_short_node_id_show_prints_full_ids_and_rename_calls_api() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, state, _server) = spawn_mock_gateway(true).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&json!({ "url": url, "localBusToken": "secret_ipc_tok" })).unwrap(),
    )
    .unwrap();

    let boot = TestBootstrap {
        talk_flag: Arc::new(Mutex::new(true)),
        started_calls: Arc::new(Mutex::new(Vec::new())),
        restart_calls: Arc::new(Mutex::new(0)),
    };

    let (_, list_out) = run_with(dir.path(), &boot, LinkCmd::List).await.unwrap();
    assert!(list_out.contains("NODE ID"));
    assert!(list_out.contains("abcdef12"));
    assert!(list_out.contains("owner-2"));
    assert!(list_out.contains("11111111"));

    let (_, show_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Show {
            node: "owner".into(),
        },
    )
    .await
    .unwrap();
    assert!(show_out.contains("Wire node:  owner"));
    assert!(show_out.contains("Node ID:    abcdef12-3456-4789-9abc-def123456789"));

    let (rename_json, rename_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Rename {
            node: "owner-2".into(),
            label: "Owner-Laptop".into(),
        },
    )
    .await
    .unwrap();
    assert!(rename_out.contains("Renamed peer link owner-2 -> owner-laptop"));
    assert_eq!(rename_json["to"], "owner-laptop");

    let reqs = state.lock().unwrap();
    assert!(reqs.requests.iter().any(|(method, path, body, ipc)| {
        method == "POST"
            && path == "/api/v1/links/owner-2/rename"
            && body
                .as_ref()
                .and_then(|b| b.get("label"))
                .and_then(Value::as_str)
                == Some("owner-laptop")
            && !ipc
    }));
}

#[test]
fn link_rejects_retired_grant_commands_and_invite_option() {
    for args in [
        vec!["nexus", "link", "grant", "owner", "agent", "alice"],
        vec!["nexus", "link", "share", "alice", "owner"],
        vec!["nexus", "link", "revoke", "owner"],
        vec!["nexus", "link", "invite", "--grant", "agent:alice"],
    ] {
        assert!(
            Cli::try_parse_from(args.clone()).is_err(),
            "retired command accepted: {args:?}"
        );
    }
}

#[test]
fn link_keeps_invite_modes_lifecycle_and_explicit_thread_mapping_commands() {
    for args in [
        vec!["nexus", "link", "invite", "--mode", "talk"],
        vec![
            "nexus", "link", "invite", "--mode", "owner", "--node", "owner",
        ],
        vec!["nexus", "link", "accept", "nxinvite_test"],
        vec!["nexus", "link", "list"],
        vec!["nexus", "link", "show", "owner"],
        vec!["nexus", "link", "approve", "owner"],
        vec!["nexus", "link", "refuse", "owner"],
        vec!["nexus", "link", "remove", "owner"],
        vec!["nexus", "link", "rename", "owner", "owner-laptop"],
        vec!["nexus", "link", "invites"],
        vec!["nexus", "link", "invite-revoke", "inv_1"],
        vec!["nexus", "link", "share-thread", "owner", "review"],
        vec!["nexus", "link", "unshare", "owner", "review"],
    ] {
        assert!(
            Cli::try_parse_from(args.clone()).is_ok(),
            "supported command rejected: {args:?}"
        );
    }
}

#[test]
fn visibility_cli_parses_opaque_strings_and_help_has_no_side_effects() {
    let dir = TempDir::new().unwrap();
    for raw in ["all", "none", " Alice, a_immutable ; @operators "] {
        let parsed = Cli::try_parse_from(["nexus", "link", "invite", "--visibility", raw]).unwrap();
        match parsed.command {
            crate::cli::Command::Link(LinkCmd::Invite(args)) => {
                assert_eq!(args.visibility.as_deref(), Some(raw))
            }
            _ => panic!("expected invite"),
        }
        let parsed = Cli::try_parse_from(["nexus", "link", "visibility", "owner-2", raw]).unwrap();
        match parsed.command {
            crate::cli::Command::Link(LinkCmd::Visibility {
                node, visibility, ..
            }) => {
                assert_eq!(node, "owner-2");
                assert_eq!(visibility.as_deref(), Some(raw));
            }
            _ => panic!("expected visibility"),
        }
    }
    match Cli::try_parse_from(["nexus", "link", "invite"])
        .unwrap()
        .command
    {
        crate::cli::Command::Link(LinkCmd::Invite(args)) => assert!(args.visibility.is_none()),
        _ => panic!("expected invite"),
    }
    for args in [
        vec!["nexus", "link", "invite", "--help"],
        vec!["nexus", "link", "visibility", "--help"],
    ] {
        let help = Cli::try_parse_from(args).unwrap_err();
        assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(help.to_string().to_ascii_lowercase().contains("visibility"));
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn invite_visibility_is_optional_and_passed_unchanged_to_existing_api() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, state, server) = spawn_mock_gateway(true).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        json!({"url":url}).to_string(),
    )
    .unwrap();
    let boot = TestBootstrap {
        talk_flag: Arc::new(Mutex::new(true)),
        started_calls: Arc::new(Mutex::new(Vec::new())),
        restart_calls: Arc::new(Mutex::new(0)),
    };
    for visibility in [None, Some(" Alice, a_immutable ; @operators ".to_string())] {
        run_with(
            dir.path(),
            &boot,
            LinkCmd::Invite(LinkInviteArgs {
                mode: Some("owner".into()),
                node: None,
                ttl: None,
                public_url: None,
                visibility: visibility.clone(),
            }),
        )
        .await
        .unwrap();
        let captured = state.lock().unwrap().requests.last().unwrap().clone();
        assert_eq!(captured.0, "POST");
        assert_eq!(captured.1, "/api/v1/links/invites");
        assert_eq!(
            captured
                .2
                .as_ref()
                .unwrap()
                .get("visibility")
                .and_then(Value::as_str),
            visibility.as_deref()
        );
        assert!(!captured.3);
    }
    assert!(boot.started_calls.lock().unwrap().is_empty());
    assert_eq!(*boot.restart_calls.lock().unwrap(), 0);
    server.abort();
}

#[tokio::test]
async fn visibility_update_posts_raw_selector_and_keeps_gateway_version_error_actionable() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, state, server) = spawn_mock_gateway(true).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        json!({"url":url}).to_string(),
    )
    .unwrap();
    let boot = TestBootstrap {
        talk_flag: Arc::new(Mutex::new(true)),
        started_calls: Arc::new(Mutex::new(Vec::new())),
        restart_calls: Arc::new(Mutex::new(0)),
    };
    let raw = " Alice, a_immutable ; @operators ";
    run_with(
        dir.path(),
        &boot,
        LinkCmd::Visibility {
            node: "Owner-2".into(),
            visibility: Some(raw.into()),
            add: vec![],
            remove: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        state.lock().unwrap().requests.last().unwrap().clone(),
        (
            "POST".into(),
            "/api/v1/links/owner-2/visibility".into(),
            Some(json!({"visibility":raw})),
            false
        )
    );
    let error = run_with(
        dir.path(),
        &boot,
        LinkCmd::Visibility {
            node: "owner-2".into(),
            visibility: Some("old-protocol".into()),
            add: vec![],
            remove: vec![],
        },
    )
    .await
    .unwrap_err();
    assert!(error
        .format_message()
        .contains("peer_protocol_upgrade_required"));
    assert!(error
        .format_message()
        .contains("Peer requires Nexus >= 0.2.3; renew the link"));
    assert!(boot.started_calls.lock().unwrap().is_empty());
    assert_eq!(*boot.restart_calls.lock().unwrap(), 0);
    server.abort();
}

#[test]
fn link_list_and_status_keep_protocol_renewal_last_error_visible() {
    let error = "Peer requires Nexus >= 0.2.3; renew the link";
    let link = json!({"node":"owner-2","status":"error","lastError":error});
    assert!(format_links_list(&json!({"links":[link.clone()]})).contains(error));
    assert!(format_link_detail(&json!({"link":link})).contains(error));
}

#[test]
fn visibility_add_remove_parse_repeat_and_exclude_the_positional_form() {
    let parsed = Cli::try_parse_from([
        "nexus",
        "link",
        "visibility",
        "owner",
        "--add",
        "alice,bravo",
        "--add",
        "team",
        "--remove",
        "carol",
    ])
    .unwrap();
    match parsed.command {
        crate::cli::Command::Link(LinkCmd::Visibility {
            node,
            visibility,
            add,
            remove,
        }) => {
            assert_eq!(node, "owner");
            assert_eq!(visibility, None);
            assert_eq!(add, ["alice,bravo", "team"]);
            assert_eq!(remove, ["carol"]);
            assert_eq!(
                visibility_body(visibility, &add, &remove).unwrap(),
                json!({"add":"alice,bravo,team","remove":"carol"})
            );
        }
        _ => panic!("expected visibility"),
    }
    assert_eq!(
        visibility_body(None, &[], &["bravo".into()]).unwrap(),
        json!({"remove":"bravo"})
    );
    for args in [
        vec!["nexus", "link", "visibility", "owner"],
        vec![
            "nexus",
            "link",
            "visibility",
            "owner",
            "all",
            "--add",
            "alice",
        ],
        vec![
            "nexus",
            "link",
            "visibility",
            "owner",
            "none",
            "--remove",
            "alice",
        ],
    ] {
        assert!(Cli::try_parse_from(args).is_err());
    }
    let error = visibility_body(None, &["alice; bravo".into()], &["carol bravo".into()]).unwrap_err();
    assert!(error
        .format_message()
        .contains("'bravo' is in both --add and --remove"));
}

#[test]
fn visibility_change_output_names_entries_setting_and_warnings() {
    let change = json!({
        "added":[{"kind":"agent","agentId":"a_alice","name":"alice"},{"kind":"group","group":"team"}],
        "removed":[{"kind":"agent","agentId":"a_bravo"}],
        "unchanged":[{"kind":"selector","selector":"ghost"}],
        "warnings":["bravo is still visible via group team"]
    });
    let link = json!({"visibility":{"mode":"selected","agentIds":["a_alice"],"groups":["team"]}});
    assert_eq!(
        format_visibility_change("owner", &change, Some(&link)),
        "Updated peer visibility for owner: added alice, group team; removed a_bravo; unchanged ghost; now selected (1 agents, 1 groups)\nwarning: bravo is still visible via group team"
    );
    assert_eq!(
        format_visibility_change(
            "owner",
            &json!({"added":[],"removed":[],"unchanged":[]}),
            Some(&json!({"visibility":{"mode":"none","agentIds":[]}}))
        ),
        "Updated peer visibility for owner: no change; now none"
    );
}

#[test]
fn invite_formatting_shows_human_expiry_relay_and_accept_command() {
    let now_ms = 1_765_700_000_000i64;
    let one_day = format_expires_human(now_ms + 86_400_000, now_ms);
    assert!(one_day.starts_with("in 1d ("), "got: {one_day}");
    assert!(one_day.ends_with(" UTC)"), "got: {one_day}");

    let expired = format_expires_human(now_ms - 1_000, now_ms);
    assert!(expired.starts_with("expired ("), "got: {expired}");

    let out = format_invite_result(&json!({
        "invite": { "inviteId": "inv_1", "mode": "talk", "node": "*", "expiresAt": current_unix_ms() + 86_400_000 },
        "token": "nxinv_secret",
        "inviteCode": "nxinvite_demo",
        "transport": "relay",
        "relayUrl": "https://relay.example.test"
    }));
    assert!(out.contains("Expires:   in "), "out: {out}");
    assert!(out.contains("Via:       relay (https://relay.example.test)"), "out: {out}");
    assert!(out.contains("nexus link accept nxinvite_demo"), "out: {out}");
}

#[tokio::test]
async fn link_relay_subcommand_reads_sets_disables_and_resets_without_ipc_token() {
    let dir = TempDir::new().unwrap();
    let _ipc = crate::daemon::daemon_ipc::spawn_mock_operator_token_ipc(dir.path(), "nx_op_test");
    let (url, state, _server) = spawn_mock_gateway(true).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&json!({ "url": url, "localBusToken": "secret_ipc_tok" })).unwrap(),
    )
    .unwrap();
    let boot = TestBootstrap {
        talk_flag: Arc::new(Mutex::new(true)),
        started_calls: Arc::new(Mutex::new(Vec::new())),
        restart_calls: Arc::new(Mutex::new(0)),
    };

    // Parse CLI shapes for `nexus link relay`
    assert!(Cli::try_parse_from(["nexus", "link", "relay"]).is_ok());
    assert!(Cli::try_parse_from(["nexus", "link", "relay", "https://selfhost.example.test"]).is_ok());
    assert!(Cli::try_parse_from(["nexus", "link", "relay", "--off"]).is_ok());
    assert!(Cli::try_parse_from(["nexus", "link", "relay", "--reset"]).is_ok());
    assert!(Cli::try_parse_from(["nexus", "link", "relay", "--off", "--reset"]).is_err());

    let (_, show_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Relay(LinkRelayArgs {
            url: None,
            off: false,
            reset: false,
        }),
    )
    .await
    .unwrap();
    assert!(show_out.contains("Peer relay: https://relay.example.test"), "out: {show_out}");
    assert!(show_out.contains("Auth:       node-identity"), "out: {show_out}");
    assert!(show_out.contains("Source:     catalog"), "out: {show_out}");

    let (_, set_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Relay(LinkRelayArgs {
            url: Some("https://selfhost.example.test".into()),
            off: false,
            reset: false,
        }),
    )
    .await
    .unwrap();
    assert!(set_out.contains("Peer relay: https://selfhost.example.test"), "out: {set_out}");
    assert!(set_out.contains("Source:     user"), "out: {set_out}");

    let (_, off_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Relay(LinkRelayArgs {
            url: None,
            off: true,
            reset: false,
        }),
    )
    .await
    .unwrap();
    assert!(off_out.contains("Source:     disabled"), "out: {off_out}");

    let (_, reset_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Relay(LinkRelayArgs {
            url: None,
            off: false,
            reset: true,
        }),
    )
    .await
    .unwrap();
    assert!(reset_out.contains("Source:     unset"), "out: {reset_out}");

    assert!(state
        .lock()
        .unwrap()
        .requests
        .iter()
        .all(|(_, _, _, ipc)| !ipc));
}

#[test]
fn link_show_displays_peer_and_local_nexus_versions_and_queued_dms() {
    let with_versions = format_link_detail(&json!({
        "localNexusVersion": "0.2.5",
        "link": {
            "node": "milans-macbook-pro.local",
            "mode": "talk",
            "direction": "inbound",
            "approvalState": "approved",
            "status": "disconnected",
            "remoteNexusVersion": "0.2.4",
            "queuedDmCount": 2
        }
    }));
    assert!(with_versions.contains("Peer version: 0.2.4"), "out: {with_versions}");
    assert!(with_versions.contains("Our version:  0.2.5"), "out: {with_versions}");
    assert!(
        with_versions.contains("Queued DMs:   2 (waiting for peer)"),
        "out: {with_versions}"
    );

    let legacy_peer = format_link_detail(&json!({
        "link": {
            "node": "legacy-peer",
            "mode": "talk",
            "direction": "inbound",
            "approvalState": "approved",
            "status": "connected"
        }
    }));
    assert!(legacy_peer.contains("Peer version: unknown"), "out: {legacy_peer}");
    assert!(
        legacy_peer.contains(&format!("Our version:  {}", env!("CARGO_PKG_VERSION"))),
        "out: {legacy_peer}"
    );
    assert!(!legacy_peer.contains("Queued DMs:"), "out: {legacy_peer}");
}

#![cfg(test)]

use std::sync::{Arc, Mutex};

use axum::{
    extract::State,
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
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
            "/api/v1/members",
            get(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                st.lock()
                    .unwrap()
                    .requests
                    .push(("GET".into(), "/api/v1/members".into(), None, has_ipc));
                Json(json!([
                    { "name": "alice", "agentId": "a_alice_1", "kind": "agent", "remote": false },
                    { "name": "alice", "agentId": "a_remote_alice", "kind": "trusted.agent", "remote": true },
                    { "name": "earl", "kind": "human", "remote": false }
                ]))
            }),
        )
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
                        "invite": { "inviteId": "inv_1", "mode": "talk", "node": "*", "expiresAt": 1999999999000i64, "grants": body.get("grants").cloned().unwrap_or(json!([])) },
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
                                "message": "peer node name \"earl\" conflicts with this node's own name; try renaming one node to \"earl-2\"",
                                "suggestedAlias": "earl-2"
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
                        "link": { "node": "earl", "mode": "talk", "direction": "outbound", "approvalState": "pending", "status": "connecting" }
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
                        "node": "earl-2",
                        "wireNodeName": "earl",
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
            "/api/v1/links/earl/grants",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                st.lock().unwrap().requests.push(("POST".into(), "/api/v1/links/earl/grants".into(), Some(body.clone()), has_ipc));
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "grant": { "node": "earl", "subjectKind": body["subjectKind"], "subjectId": body["subjectId"], "capabilities": ["session.read", "dm"] }
                    })),
                )
            })
            .delete(|State(st): State<Arc<Mutex<MockGatewayState>>>| async move {
                st.lock().unwrap().requests.push(("DELETE".into(), "/api/v1/links/earl/grants".into(), None, false));
                Json(json!({ "ok": true, "node": "earl", "revokedCount": 1 }))
            }),
        )
        .route(
            "/api/v1/links/earl/approve",
            post(|| async { Json(json!({ "ok": true, "link": { "node": "earl", "mode": "talk", "direction": "inbound", "approvalState": "approved", "status": "connected" } })) }),
        )
        .route(
            "/api/v1/links/earl-2/rename",
            post(|State(st): State<Arc<Mutex<MockGatewayState>>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                st.lock().unwrap().requests.push(("POST".into(), "/api/v1/links/earl-2/rename".into(), Some(body.clone()), has_ipc));
                let next = body.get("label").and_then(Value::as_str).unwrap_or("earl-laptop");
                Json(json!({
                    "ok": true,
                    "from": "earl-2",
                    "to": next,
                    "link": {
                        "node": next,
                        "wireNodeName": "earl",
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
            "/api/v1/links/earl",
            get(|| async {
                Json(json!({
                    "link": {
                        "node": "earl",
                        "wireNodeName": "earl",
                        "remoteNodeId": "abcdef12-3456-4789-9abc-def123456789",
                        "mode": "talk",
                        "direction": "outbound",
                        "approvalState": "approved",
                        "status": "connected"
                    },
                    "grants": [],
                    "sharedThreads": [],
                    "remoteAgents": []
                }))
            })
            .delete(|| async { Json(json!({ "ok": true, "node": "earl" })) }),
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
fn ttl_and_grant_parsers_validate_inputs() {
    assert_eq!(parse_ttl_ms("30s").unwrap(), 30_000);
    assert_eq!(parse_ttl_ms("15m").unwrap(), 900_000);
    assert_eq!(parse_ttl_ms("2h").unwrap(), 7_200_000);
    assert_eq!(parse_ttl_ms("1d").unwrap(), 86_400_000);
    assert!(parse_ttl_ms("0s").is_err());
    assert!(parse_ttl_ms("8d").is_err());
    assert!(parse_ttl_ms("bad").is_err());

    let g = parse_grant_spec("agent:alice").unwrap();
    assert_eq!(g.subject_kind, "agent");
    assert_eq!(g.target, "alice");
    assert!(parse_grant_spec("bogus:alice").is_err());
    assert!(parse_grant_spec("agent:").is_err());

    assert!(looks_like_agent_id("a_123_abc"));
    assert!(!looks_like_agent_id("alice"));
    assert_eq!(
        mask_url("http://user:pass@127.0.0.1:4100/path?token=secret#frag"),
        "http://***:***@127.0.0.1:4100/path?token=…#…"
    );
}

#[tokio::test]
async fn accept_and_invite_talk_persist_setting_and_restart_on_501() {
    let dir = TempDir::new().unwrap();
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
    assert!(state.lock().unwrap().requests.iter().all(|(_, _, _, ipc)| !ipc));

    // Reset server talk flag to false and verify invite --mode talk also restarts on 501.
    state.lock().unwrap().talk_enabled = false;
    let (_, invite_msg) = run_with(
        dir.path(),
        &sync_boot,
        LinkCmd::Invite(LinkInviteArgs {
            mode: Some("talk".into()),
            node: None,
            grants: vec!["agent:alice".into()],
            ttl: Some("15m".into()),
            public_url: None,
        }),
    )
    .await
    .unwrap();
    assert!(invite_msg.contains("nxinvite_abc123"));
    assert_eq!(*restart_calls.lock().unwrap(), 2);

    // Verify share <agent> <node> resolves local `alice` (ignoring remote `alice`) to `a_alice_1`.
    let (_, share_msg) = run_with(
        dir.path(),
        &sync_boot,
        LinkCmd::Share(LinkShareArgs {
            agent: "alice".into(),
            node: "earl".into(),
            caps: Vec::new(),
        }),
    )
    .await
    .unwrap();
    assert!(share_msg.contains("Granted agent:a_alice_1 on earl"));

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
    assert!(err.format_message().contains("earl-2"));
}

#[tokio::test]
async fn accept_bootstraps_gateway_with_talk_when_missing() {
    let dir = TempDir::new().unwrap();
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
    assert!(list_out.contains("earl-2"));
    assert!(list_out.contains("11111111"));

    let (_, show_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Show {
            node: "earl".into(),
        },
    )
    .await
    .unwrap();
    assert!(show_out.contains("Wire node:  earl"));
    assert!(show_out.contains("Node ID:    abcdef12-3456-4789-9abc-def123456789"));

    let (rename_json, rename_out) = run_with(
        dir.path(),
        &boot,
        LinkCmd::Rename {
            node: "earl-2".into(),
            label: "Earl-Laptop".into(),
        },
    )
    .await
    .unwrap();
    assert!(rename_out.contains("Renamed peer link earl-2 -> earl-laptop"));
    assert_eq!(rename_json["to"], "earl-laptop");

    let reqs = state.lock().unwrap();
    assert!(reqs.requests.iter().any(|(method, path, body, ipc)| {
        method == "POST"
            && path == "/api/v1/links/earl-2/rename"
            && body
                .as_ref()
                .and_then(|b| b.get("label"))
                .and_then(Value::as_str)
                == Some("earl-laptop")
            && !ipc
    }));
}

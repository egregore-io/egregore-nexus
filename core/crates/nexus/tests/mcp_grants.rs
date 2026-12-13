//! T-921 integration tests: Nexus-owned MCP access grants (hub enforcement, daemon authority,
//! persistence across restart/rename, offline flock fallback, fail-closed hub-down refusal, and
//! CLI subcommand parsing).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use clap::Parser;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request as HttpRequest, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus::cli::commands::mcp_hub::McpHubCmd;
use nexus::cli::{Cli, Command};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentId, Caller, Locality, McpGrantAuditResponse, McpGrantEffect,
    McpGrantEffectiveResponse, McpGrantListResponse, McpGrantMutationResponse,
    McpGrantResetResponse, Request, Response, SessionId, Tier, JSONRPC_VERSION,
};
use nexus_mcp_hub::broker::StubBrokerClient;
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{
    HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest, ToolSpec,
    CHROME_DEVTOOLS_PROVIDER_ID,
};
use nexus_mcp_hub::{HubConfig, McpHub};
use nexus_store::repos::{Agents, NewAgent};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

struct MockProvider {
    id: String,
    tools: Vec<ToolSpec>,
    calls: Arc<AtomicUsize>,
}

impl MockProvider {
    fn new(id: &str, tool_ids: &[&str]) -> (Arc<Self>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let tools = tool_ids
            .iter()
            .map(|tid| ToolSpec {
                id: (*tid).to_string(),
                wire_name: format!("{id}__{tid}"),
                provider_id: id.to_string(),
                title: None,
                description: format!("mock {id}/{tid}"),
                input_schema: json!({ "type": "object" }),
                output_schema: None,
                effect: Default::default(),
                annotations: None,
                resource_scope: None,
                timeout_ms: 5_000,
            })
            .collect();
        (
            Arc::new(Self {
                id: id.to_string(),
                tools,
                calls: calls.clone(),
            }),
            calls,
        )
    }
}

#[async_trait]
impl McpProvider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::Dynamic
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        Ok(self.tools.clone())
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ToolCallOutcome::ok_text(format!(
            "ok:{}/{}:{}",
            self.id, req.tool_id, req.caller.agent_id
        )))
    }
}

fn operator_caller() -> Caller {
    Caller {
        session: SessionId("s_local_op".into()),
        agent_id: None,
        name: "owner".into(),
        tier: Tier::Admin,
        project: "Nexus".into(),
        locality: Locality::Local,
        access: None,
        principal_id: Some("h_owner".into()),
    }
}

async fn rpc(state: &AppState, caller: Option<Caller>, method: &str, params: Value) -> Response {
    let req = Request {
        jsonrpc: JSONRPC_VERSION.into(),
        id: Some(nexus_contracts::RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    };
    route_request(state, caller, req).await
}

async fn mcp_post(
    base_url: &str,
    bearer: &str,
    session_id: Option<&str>,
    body: Value,
) -> (StatusCode, BTreeMap<String, String>, Value) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let mut b = HttpRequest::builder()
        .method(Method::POST)
        .uri(format!("{base_url}/mcp"))
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .header(AUTHORIZATION, format!("Bearer {bearer}"));
    if let Some(sid) = session_id {
        b = b.header("mcp-session-id", sid);
    }
    let req = b
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status();
    let mut headers = BTreeMap::new();
    for (k, v) in resp.headers() {
        if let Ok(s) = v.to_str() {
            headers.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, val)
}

async fn init_mcp_session(base_url: &str, bearer: &str) -> String {
    let (status, headers, body) = mcp_post(
        base_url,
        bearer,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "test", "version": "1" } }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "initialize failed: {body}");
    headers
        .get("mcp-session-id")
        .expect("initialize must return mcp-session-id")
        .clone()
}

async fn list_wire_tools(base_url: &str, bearer: &str, session: &str) -> Vec<String> {
    let (status, _, body) = mcp_post(
        base_url,
        bearer,
        Some(session),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect()
}

async fn call_wire_tool(base_url: &str, bearer: &str, session: &str, name: &str) -> Value {
    let (status, _, body) = mcp_post(
        base_url,
        bearer,
        Some(session),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": name, "arguments": {} }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    body
}

async fn spawn_test_hub(
    nexus_home: &std::path::Path,
) -> (
    Arc<McpHub>,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
) {
    let state_dir = nexus_home.join("mcp-hub");
    std::fs::create_dir_all(&state_dir).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let admin_token = "adm_t921_test_token_0123456789abcdef".to_string();
    let cfg = HubConfig {
        node_name: "local".into(),
        bind_addr: local_addr,
        state_dir: Some(state_dir.clone()),
        admin_token: Some(admin_token.clone()),
        playwright: None,
        chrome_devtools: None,
    };
    let hub = McpHub::from_config_with_broker(&cfg, Arc::new(StubBrokerClient::new())).unwrap();
    let (demo, demo_calls) = MockProvider::new("demo", &["echo", "danger"]);
    hub.register_provider(demo).unwrap();
    let (devtools, _) = MockProvider::new(CHROME_DEVTOOLS_PROVIDER_ID, &["inspect"]);
    hub.register_provider(devtools).unwrap();

    let token_path = state_dir.join("admin.token");
    std::fs::write(&token_path, &admin_token).unwrap();
    let base_url = format!("http://{local_addr}");
    let hub_json = json!({
        "pid": std::process::id(),
        "node": "local",
        "brokerMode": "stub",
        "ready": true,
        "bindAddr": local_addr.to_string(),
        "mcpUrl": format!("{base_url}/mcp"),
        "adminBaseUrl": base_url,
        "adminTokenPath": token_path,
    });
    std::fs::write(
        state_dir.join("hub.json"),
        serde_json::to_vec_pretty(&hub_json).unwrap(),
    )
    .unwrap();

    let (tx, rx) = oneshot::channel::<()>();
    let hub_srv = Arc::clone(&hub);
    let task = tokio::spawn(async move {
        let _ = hub_srv
            .serve(listener, async move {
                let _ = rx.await;
            })
            .await;
    });
    (hub, base_url, tx, task, demo_calls)
}

#[tokio::test]
async fn live_hub_enforces_grants_on_list_and_call_across_rename_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path();
    let daemon_store =
        DaemonStore::open(nexus_home.join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_alice".into(),
            project: "Nexus".into(),
            name: Some("alice".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_bravo".into(),
            project: "Nexus".into(),
            name: Some("bravo".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let (hub, base_url, stop_tx, srv_task, demo_calls) = spawn_test_hub(nexus_home).await;
    let alice_tok = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_alice".into(),
            session_id: "s_alice".into(),
            incarnation_id: "inc_a".into(),
            name: "alice".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: Some("agy".into()),
            client_key: None,
        })
        .unwrap()
        .token;
    let peer_token = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_bravo".into(),
            session_id: "s_bravo".into(),
            incarnation_id: "inc_b".into(),
            name: "bravo".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: Some("agy".into()),
            client_key: None,
        })
        .unwrap()
        .token;

    let alice_sid = init_mcp_session(&base_url, &alice_tok).await;
    let peer_sid = init_mcp_session(&base_url, &peer_token).await;

    // 1. Default policy: both see demo__echo & demo__danger; chrome_devtools hidden by focus.
    let alice_tools = list_wire_tools(&base_url, &alice_tok, &alice_sid).await;
    assert!(alice_tools.contains(&"demo__echo".to_string()));
    assert!(alice_tools.contains(&"demo__danger".to_string()));
    assert!(!alice_tools.contains(&"chrome_devtools__inspect".to_string()));

    // 2. Owner revokes `demo/danger` for alice (by name -> resolved to immutable `a_alice`).
    let rev_resp = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.revoke",
        json!({ "agent": "alice", "target": "demo/danger", "note": "too risky", "expectedRevision": 0 }),
    )
    .await;
    assert!(rev_resp.error.is_none(), "revoke failed: {:?}", rev_resp.error);
    let rev: McpGrantMutationResponse = serde_json::from_value(rev_resp.result.unwrap()).unwrap();
    assert_eq!(rev.revision, 1);
    assert_eq!(rev.entry.agent_id, "a_alice");
    assert_eq!(rev.entry.agent_name.as_deref(), Some("alice"));
    assert_eq!(rev.entry.target, "demo/danger");
    assert_eq!(rev.entry.effect, McpGrantEffect::Deny);
    assert!(rev.changed);

    // alice cannot list or call demo__danger; upstream provider is NOT invoked.
    let alice_tools = list_wire_tools(&base_url, &alice_tok, &alice_sid).await;
    assert!(alice_tools.contains(&"demo__echo".to_string()));
    assert!(!alice_tools.contains(&"demo__danger".to_string()));

    let before_calls = demo_calls.load(Ordering::SeqCst);
    let denied = call_wire_tool(&base_url, &alice_tok, &alice_sid, "demo__danger").await;
    assert_eq!(denied["error"]["code"], json!(-32003));
    assert_eq!(demo_calls.load(Ordering::SeqCst), before_calls);

    // bravo is completely unaffected.
    let peer_ok = call_wire_tool(&base_url, &peer_token, &peer_sid, "demo__danger").await;
    assert!(peer_ok["error"].is_null());
    assert_eq!(demo_calls.load(Ordering::SeqCst), before_calls + 1);

    // 3. Revoke whole `demo` provider for alice, then explicitly grant `demo/echo`, AND grant
    // focus-disabled `chrome_devtools` so explicit grant surfaces it in tools/list.
    let _ = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.revoke",
        json!({ "agent": "a_alice", "target": "demo" }),
    )
    .await;
    let _ = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.grant",
        json!({ "agent": "alice", "target": "demo__echo" }),
    )
    .await;
    let _ = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.grant",
        json!({ "agent": "alice", "target": "chrome_devtools" }),
    )
    .await;

    let alice_tools = list_wire_tools(&base_url, &alice_tok, &alice_sid).await;
    assert!(alice_tools.contains(&"demo__echo".to_string()));
    assert!(!alice_tools.contains(&"demo__danger".to_string()));
    assert!(alice_tools.contains(&"chrome_devtools__inspect".to_string()));

    let echo_ok = call_wire_tool(&base_url, &alice_tok, &alice_sid, "demo__echo").await;
    assert!(echo_ok["error"].is_null());
    let danger_still_denied =
        call_wire_tool(&base_url, &alice_tok, &alice_sid, "demo__danger").await;
    assert_eq!(danger_still_denied["error"]["code"], json!(-32003));

    // 4. Rename alice -> alicia: grants keyed by immutable `a_alice` stay enforced.
    Agents::new(&store).rename("a_alice", "alicia").await.unwrap();
    let still_denied = call_wire_tool(&base_url, &alice_tok, &alice_sid, "demo__danger").await;
    assert_eq!(still_denied["error"]["code"], json!(-32003));

    // 5. Effective explanation, filtered list, audit trail, and stale revision conflict.
    let eff_resp = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.effective",
        json!({ "agent": "alicia" }),
    )
    .await;
    assert!(eff_resp.error.is_none());
    let eff: McpGrantEffectiveResponse = serde_json::from_value(eff_resp.result.unwrap()).unwrap();
    assert_eq!(eff.agent_id, "a_alice");
    assert_eq!(eff.agent_name.as_deref(), Some("alicia"));
    let demo_eff = eff
        .providers
        .iter()
        .find(|p| p.provider_id == "demo")
        .unwrap();
    assert!(!demo_eff.allowed);
    assert!(demo_eff
        .tools
        .iter()
        .find(|t| t.tool_id == "echo")
        .unwrap()
        .allowed);
    assert!(!demo_eff
        .tools
        .iter()
        .find(|t| t.tool_id == "danger")
        .unwrap()
        .allowed);

    let list_resp = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.list",
        json!({ "agent": "alicia", "provider": "demo" }),
    )
    .await;
    let list: McpGrantListResponse = serde_json::from_value(list_resp.result.unwrap()).unwrap();
    assert_eq!(list.grants.len(), 3); // demo, demo/danger, demo/echo

    let audit_resp = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.audit",
        json!({ "limit": 10 }),
    )
    .await;
    let audit: McpGrantAuditResponse = serde_json::from_value(audit_resp.result.unwrap()).unwrap();
    assert_eq!(audit.entries.len(), 4);
    assert_eq!(audit.entries[0].actor, "operator:Nexus:owner");

    let stale = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.grant",
        json!({ "agent": "alicia", "target": "demo/danger", "expectedRevision": 0 }),
    )
    .await;
    assert_eq!(stale.error.unwrap().code, codes::CONFLICT);

    // 6. Restart hub from the same state_dir: persisted grants.json survives restart!
    let _ = stop_tx.send(());
    let _ = srv_task.await;
    drop(hub);

    let (hub2, base_url2, stop_tx2, srv_task2, _) = spawn_test_hub(nexus_home).await;
    let alice_sid2 = init_mcp_session(&base_url2, &alice_tok).await;
    let denied_after_restart =
        call_wire_tool(&base_url2, &alice_tok, &alice_sid2, "demo__danger").await;
    assert_eq!(denied_after_restart["error"]["code"], json!(-32003));

    // 7. Reset clears all overrides for a_alice -> demo__danger allowed again.
    let reset_resp = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.reset",
        json!({ "agent": "alicia" }),
    )
    .await;
    let reset: McpGrantResetResponse = serde_json::from_value(reset_resp.result.unwrap()).unwrap();
    assert_eq!(reset.removed_count, 4);
    let ok_after_reset = call_wire_tool(&base_url2, &alice_tok, &alice_sid2, "demo__danger").await;
    assert!(ok_after_reset["error"].is_null());

    let _ = stop_tx2.send(());
    let _ = srv_task2.await;
    drop(hub2);
    state.shutdown_startup_revive_coordinator().await;
}

#[tokio::test]
async fn auth_boundaries_and_fail_closed_controls() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path();
    let daemon_store =
        DaemonStore::open(nexus_home.join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_target".into(),
            project: "Nexus".into(),
            name: Some("target".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let agent_caller = Caller {
        session: SessionId("s_agent".into()),
        agent_id: Some(AgentId("a_target".into())),
        name: "target".into(),
        tier: Tier::Agent,
        project: "Nexus".into(),
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let admin_agent_caller = Caller {
        session: SessionId("s_admin_agent".into()),
        agent_id: Some(AgentId("a_boss".into())),
        name: "boss".into(),
        tier: Tier::Admin,
        project: "Nexus".into(),
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let remote_admin_caller = Caller {
        session: SessionId("s_remote_admin".into()),
        agent_id: None,
        name: "remote-op".into(),
        tier: Tier::Admin,
        project: "Nexus".into(),
        locality: Locality::External,
        access: None,
        principal_id: Some("h_remote".into()),
    };

    let methods = [
        ("mcp_hub.grant", json!({ "extra": true })),
        ("mcp_hub.revoke", json!({ "extra": true })),
        ("mcp_hub.reset", json!({ "extra": true })),
        ("mcp_hub.list", json!({ "extra": true })),
        ("mcp_hub.effective", json!({ "extra": true })),
        ("mcp_hub.audit", json!({ "extra": true })),
    ];

    for (method, bad_params) in &methods {
        // Unauthenticated fails BEFORE payload parse.
        let unauth = rpc(&state, None, method, bad_params.clone()).await;
        assert_eq!(unauth.error.unwrap().code, codes::UNAUTHORIZED);

        // Agent, Admin-tier agent, and Remote Admin ALL fail FORBIDDEN BEFORE payload parse!
        for non_owner in [
            agent_caller.clone(),
            admin_agent_caller.clone(),
            remote_admin_caller.clone(),
        ] {
            let denied = rpc(&state, Some(non_owner), method, bad_params.clone()).await;
            assert_eq!(
                denied.error.unwrap().code,
                codes::FORBIDDEN,
                "{method} must forbid non-local-human-operator before payload validation"
            );
        }

        // Local human operator hits strict payload validation (deny_unknown_fields).
        let bad = rpc(&state, Some(operator_caller()), method, bad_params.clone()).await;
        assert_eq!(bad.error.unwrap().code, codes::INVALID_PARAMS);
    }

    // Offline hub path (no hub.json): succeeds via exclusive hub.lock and persists grants.json.
    let offline = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.revoke",
        json!({ "agent": "target", "target": "playwright" }),
    )
    .await;
    assert!(offline.error.is_none(), "offline revoke failed: {:?}", offline.error);
    assert!(nexus_home.join("mcp-hub/grants.json").exists());

    // Fail-closed when hub.json is present but hub is unreachable (must NOT edit grants.json).
    let state_dir = nexus_home.join("mcp-hub");
    let token_path = state_dir.join("admin.token");
    std::fs::write(&token_path, "adm_dead_hub_token").unwrap();
    std::fs::write(
        state_dir.join("hub.json"),
        serde_json::to_vec(&json!({
            "pid": 999999,
            "node": "local",
            "brokerMode": "stub",
            "ready": true,
            "bindAddr": "127.0.0.1:1",
            "mcpUrl": "http://127.0.0.1:1/mcp",
            "adminBaseUrl": "http://127.0.0.1:1",
            "adminTokenPath": token_path,
        }))
        .unwrap(),
    )
    .unwrap();
    let failed_closed = rpc(
        &state,
        Some(operator_caller()),
        "mcp_hub.grant",
        json!({ "agent": "target", "target": "playwright" }),
    )
    .await;
    assert!(
        failed_closed.error.is_some(),
        "must fail closed when hub.json is present but hub is unreachable"
    );

    state.shutdown_startup_revive_coordinator().await;
}

#[test]
fn cli_mcp_hub_grant_subcommands_parse() {
    let grant = Cli::try_parse_from([
        "nexus",
        "mcp-hub",
        "grant",
        "alice",
        "playwright/browser_click",
        "--note",
        "needed",
        "--expected-revision",
        "2",
    ])
    .unwrap();
    match grant.command {
        Command::McpHub(args) => match args.command.unwrap() {
            McpHubCmd::Grant {
                agent,
                target,
                note,
                expected_revision,
            } => {
                assert_eq!(agent, "alice");
                assert_eq!(target, "playwright/browser_click");
                assert_eq!(note.as_deref(), Some("needed"));
                assert_eq!(expected_revision, Some(2));
            }
            other => panic!("expected Grant, got {other:?}"),
        },
        other => panic!("expected McpHub, got {other:?}"),
    }

    let revoke = Cli::try_parse_from(["nexus", "mcp-hub", "revoke", "a_alice", "playwright"])
        .unwrap();
    assert!(matches!(
        revoke.command,
        Command::McpHub(args) if matches!(args.command, Some(McpHubCmd::Revoke { .. }))
    ));

    let reset = Cli::try_parse_from(["nexus", "mcp-hub", "reset", "alice"]).unwrap();
    assert!(matches!(
        reset.command,
        Command::McpHub(args) if matches!(args.command, Some(McpHubCmd::Reset { target: None, .. }))
    ));

    let list = Cli::try_parse_from(["nexus", "mcp-hub", "list", "alice", "--provider", "playwright"])
        .unwrap();
    assert!(matches!(
        list.command,
        Command::McpHub(args) if matches!(args.command, Some(McpHubCmd::List { .. }))
    ));

    let eff = Cli::try_parse_from(["nexus", "mcp-hub", "effective", "alice"]).unwrap();
    assert!(matches!(
        eff.command,
        Command::McpHub(args) if matches!(args.command, Some(McpHubCmd::Effective { .. }))
    ));

    let audit = Cli::try_parse_from(["nexus", "mcp-hub", "audit", "--limit", "10"]).unwrap();
    assert!(matches!(
        audit.command,
        Command::McpHub(args) if matches!(args.command, Some(McpHubCmd::Audit { limit: Some(10) }))
    ));
}

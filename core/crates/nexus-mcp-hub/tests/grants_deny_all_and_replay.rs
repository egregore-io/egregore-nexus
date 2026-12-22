//! T-1923 Slice 3 tests:
//! 1. Single grant store in Hub with per-origin scoped rules (`originScope: "local"`).
//! 2. Two-mode `DenyAll` rollout per coordinator rollout plan:
//!    - Log-Only (default, `enforceDenyAll: false`): calls `DenyAll` would refuse are allowed
//!      while flagged `wouldDeny: true` and recorded in `grants.would_deny_summary` + structured logs.
//!    - Enforce (per-gap switch, OFF by default): per-provider (`enforceDenyAllProviders`) or
//!      global (`enforceDenyAll`) switch refuses ungranted calls fail-closed (`default_deny_all`).
//! 3. One-time idempotent `AllowLocal -> explicit Local * Allow + DenyAll (log-only)` migration:
//!    - 100% identical effective access for all existing identities (Local & Remote),
//!    - ZERO `would_deny` for migrated identities,
//!    - ZERO remote escalation (`Remote` stays `remote_default_deny`),
//!    - Soft-focus defaults preserved (`*` wildcard does NOT bypass `FocusDefaults::disabled_providers`),
//!    - Idempotent across repeated migrations.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::watch;
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::grants::{
    DefaultGrantPolicy, GrantEffect, GrantStore, SetGrantRequest,
};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::ipc::{call_hub_ipc_socket, serve_hub_ipc_socket, DEFAULT_HUB_IPC_TIMEOUT};
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{
    CallerOrigin, HubError, PluginRegisteredTool, PluginToolsBridge, ToolCallOutcome, ToolEffect,
    ToolSpec, VerifiedCaller, DEFAULT_TOOL_TIMEOUT_MS,
};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

struct StaticPluginBridge {
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

impl StaticPluginBridge {
    fn tools() -> Vec<PluginRegisteredTool> {
        vec![
            PluginRegisteredTool {
                plugin_id: "pact".into(),
                plugin_display_name: Some("PACT Memory".into()),
                tool: ToolSpec {
                    id: "search".into(),
                    wire_name: "memory__search".into(),
                    provider_id: "memory".into(),
                    title: None,
                    description: "Search memory".into(),
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                    effect: ToolEffect::Read,
                    annotations: None,
                    resource_scope: Some("mcp:memory/search".into()),
                    timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
                },
            },
            PluginRegisteredTool {
                plugin_id: "pact".into(),
                plugin_display_name: Some("PACT Memory".into()),
                tool: ToolSpec {
                    id: "get".into(),
                    wire_name: "memory__get".into(),
                    provider_id: "memory".into(),
                    title: None,
                    description: "Get memory".into(),
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                    effect: ToolEffect::Read,
                    annotations: None,
                    resource_scope: Some("mcp:memory/get".into()),
                    timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
                },
            },
        ]
    }
}

#[async_trait]
impl PluginToolsBridge for StaticPluginBridge {
    async fn list_granted_plugin_tools(
        &self,
        _caller: &VerifiedCaller,
    ) -> Result<Vec<ToolSpec>, HubError> {
        Ok(Self::tools().into_iter().map(|e| e.tool).collect())
    }

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<ToolCallOutcome, HubError> {
        self.calls
            .lock()
            .unwrap()
            .push((caller.agent_id.clone(), wire_name.to_string()));
        Ok(ToolCallOutcome::ok_json(json!({
            "agentId": caller.agent_id,
            "tool": wire_name,
            "arguments": arguments,
        })))
    }

    async fn list_all_plugin_tools_catalog(&self) -> Result<Vec<PluginRegisteredTool>, HubError> {
        Ok(Self::tools())
    }
}

async fn send_mcp(
    hub: &Arc<McpHub>,
    bearer: &str,
    session_id: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let mut b = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {bearer}"))
        .header("content-type", "application/json");
    if let Some(sid) = session_id {
        b = b.header(MCP_SESSION_HEADER, sid);
    }
    let req = b
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let resp = hub.router().oneshot(req).await.unwrap();
    let status = resp.status();
    let new_sid = resp
        .headers()
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, new_sid, json)
}

#[tokio::test]
async fn two_mode_deny_all_log_only_per_gap_enforce_and_origin_scope() {
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "desk",
        "admin-secret",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");

    let calls = Arc::new(Mutex::new(Vec::new()));
    hub.set_plugin_tools_bridge(Some(Arc::new(StaticPluginBridge {
        calls: Arc::clone(&calls),
    })));

    // Existing identity `a_carol` had an explicit Deny on `playwright` before migration.
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_carol".into(),
            target: "playwright".into(),
            effect: GrantEffect::Deny,
            actor: "operator:local".into(),
            origin_scope: None,
            note: Some("pre-existing deny".into()),
            expected_revision: None,
        })
        .unwrap();

    // Issue tokens for migrated `a_vector` and post-migration ungranted `a_brand_new`.
    let agent_tok = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_reviewer".into(),
            session_id: "s_vector".into(),
            incarnation_id: "inc_1".into(),
            name: "reviewer".into(),
            project: "egregore".into(),
            role: "agent".into(),
            harness: Some("agy".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    // Start live hub.sock IPC.
    let tmp = tempfile::Builder::new().prefix("s3-").tempdir_in("/tmp").unwrap();
    let sock = tmp.path().join("hub.sock");
    let (sd_tx, sd_rx) = watch::channel(false);
    let hub_for_ipc = Arc::clone(&hub);
    let sock_for_srv = sock.clone();
    let ipc_task = tokio::spawn(async move {
        let _ = serve_hub_ipc_socket(hub_for_ipc, sock_for_srv, sd_rx).await;
    });
    for _ in 0..50 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 1. Run one-time migration over hub.sock (`a_triage` passed explicitly; `a_vector` discovered
    //    from TokenRegistry; `a_carol` discovered from existing grants.json).
    let mig1 = call_hub_ipc_socket(
        &sock,
        "grants.migrate_deny_all",
        json!({ "identityIds": ["a_triage"], "actor": "daemon:t1923-slice3-migration" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("migrate_deny_all response");
    assert_eq!(mig1["migrated"], json!(true));
    assert_eq!(mig1["defaultPolicy"], json!("deny_all"));
    assert_eq!(mig1["migrationVersion"], json!(1));
    assert_eq!(mig1["enforceDenyAll"], json!(false));
    let granted: Vec<String> = serde_json::from_value(mig1["grantedAgentIds"].clone()).unwrap();
    assert!(granted.contains(&"a_triage".to_string()));
    assert!(granted.contains(&"a_reviewer".to_string()));
    assert!(granted.contains(&"a_carol".to_string()));

    // Idempotent second call is a clean no-op!
    let mig2 = call_hub_ipc_socket(
        &sock,
        "grants.migrate_deny_all",
        json!({ "identityIds": ["a_triage", "a_late_newcomer"] }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("second migrate_deny_all");
    assert_eq!(mig2["migrated"], json!(false));
    assert_eq!(mig2["revision"], mig1["revision"]);

    // 2. Verify zero regression + zero would_deny + zero remote escalation for migrated identities:
    let agent_local = hub.grants().evaluate_for("a_reviewer", CallerOrigin::Local, "memory", Some("search"));
    assert!(agent_local.allowed && !agent_local.would_deny);
    let agent_remote = hub.grants().evaluate_for("a_reviewer", CallerOrigin::Remote, "memory", Some("search"));
    assert!(!agent_remote.allowed && agent_remote.reason == "remote_default_deny");
    let carol_pw = hub.grants().evaluate_for("a_carol", CallerOrigin::Local, "playwright", Some("click"));
    assert!(!carol_pw.allowed && carol_pw.reason == "explicit_provider_deny");
    let carol_mem = hub.grants().evaluate_for("a_carol", CallerOrigin::Local, "memory", Some("search"));
    assert!(carol_mem.allowed && !carol_mem.would_deny);
    // Soft-focus preservation: migrated `*` wildcard must NOT count as explicit provider override!
    assert!(
        !hub.grants().has_explicit_provider_allow(&agent_tok.caller, "chrome_devtools"),
        "migrated * wildcard must preserve soft-focus defaults for disabled providers"
    );

    // 3. Brand-new post-migration identity (`a_brand_new`):
    //    In default Log-Only mode (`enforceDenyAll: false`), calls SUCCEED but are logged as
    //    `would_deny` and counted in `grants.would_deny_summary`!
    let new_tok = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_brand_new".into(),
            session_id: "s_new".into(),
            incarnation_id: "inc_new".into(),
            name: "newcomer".into(),
            project: "egregore".into(),
            role: "agent".into(),
            harness: Some("claude".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let (_, sid_opt, _) = send_mcp(
        &hub,
        &new_tok.token,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let sid = sid_opt.unwrap();

    let (st, _, call_log_only) = send_mcp(
        &hub,
        &new_tok.token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "log-only" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        call_log_only["error"].is_null(),
        "Log-Only mode must still allow call while recording would_deny: {call_log_only}"
    );
    let summary = call_hub_ipc_socket(
        &sock,
        "grants.would_deny_summary",
        json!({}),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("would_deny_summary");
    assert!(summary["totalCount"].as_u64().unwrap() >= 1);
    assert_eq!(summary["enforceDenyAll"], json!(false));
    let entries = summary["entries"].as_array().unwrap();
    assert!(
        entries.iter().any(|e| {
            e["agentId"] == json!("a_brand_new")
                && e["providerId"] == json!("memory")
                && e["toolId"] == json!("search")
                && e["action"] == json!("tools/call")
        }),
        "expected would_deny entry for a_brand_new memory/search: {summary}"
    );

    // Effective grants report surfaces `wouldDeny: true` for UI visibility.
    let eff_new = hub
        .effective_grants_for("a_brand_new", CallerOrigin::Local)
        .await
        .unwrap();
    let mem_eff = eff_new
        .providers
        .iter()
        .find(|p| p.provider_id == "memory")
        .unwrap();
    assert!(mem_eff.allowed && mem_eff.would_deny);
    assert_eq!(mem_eff.reason, "would_deny_default_deny_all");

    // 4. Per-gap Enforce switch (`enforceDenyAll: false`, `enforceDenyAllProviders: ["memory"]`):
    //    `memory` is now enforced (`default_deny_all`), while `nexus_bus` remains Log-Only!
    let enf_gap = call_hub_ipc_socket(
        &sock,
        "grants.enforcement",
        json!({
            "enforceDenyAll": false,
            "enforceDenyAllProviders": ["memory"],
            "actor": "operator:local"
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("per-gap enforcement");
    assert_eq!(enf_gap["enforceDenyAll"], json!(false));
    assert_eq!(enf_gap["enforceDenyAllProviders"], json!(["memory"]));

    let (_, _, denied_mem) = send_mcp(
        &hub,
        &new_tok.token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "blocked" } }
        }),
    )
    .await;
    assert!(
        !denied_mem["error"].is_null(),
        "per-gap enforced provider 'memory' must deny ungranted caller: {denied_mem}"
    );
    // Unenforced provider `nexus_bus` stays Log-Only for `a_brand_new`.
    let bus_dec = hub
        .grants()
        .evaluate_for("a_brand_new", CallerOrigin::Local, "nexus_bus", Some("send"));
    assert!(bus_dec.allowed && bus_dec.would_deny);

    // Migrated `a_vector` STILL succeeds on enforced `memory` with zero would_deny!
    let (_, vector_sid, _) = send_mcp(
        &hub,
        &agent_tok.token,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let (_, _, vector_call) = send_mcp(
        &hub,
        &agent_tok.token,
        vector_sid.as_deref(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "migrated-ok" } }
        }),
    )
    .await;
    assert!(vector_call["error"].is_null(), "{vector_call}");

    // 5. Global Enforce switch (`enforceDenyAll: true`): blocks `nexus_bus` for `a_brand_new` too,
    //    while migrated identities retain 100% access!
    let enf_all = call_hub_ipc_socket(
        &sock,
        "grants.enforcement",
        json!({ "enforceDenyAll": true, "actor": "operator:local" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("global enforcement");
    assert_eq!(enf_all["enforceDenyAll"], json!(true));
    let bus_denied = hub
        .grants()
        .evaluate_for("a_brand_new", CallerOrigin::Local, "nexus_bus", Some("send"));
    assert!(!bus_denied.allowed && bus_denied.reason == "default_deny_all");
    let agent_bus = hub
        .grants()
        .evaluate_for("a_reviewer", CallerOrigin::Local, "nexus_bus", Some("send"));
    assert!(agent_bus.allowed && !agent_bus.would_deny);

    let _ = sd_tx.send(true);
    let _ = ipc_task.await;
}

/// Fleet replay gate: verifies 100% effective-access parity across a multi-identity fleet
/// (`a_s_*`, `h_*`, `agt_*` with mixed pre-existing denies/allows) before migration, after
/// migration (Log-Only), after a 2nd idempotent run, and under global Enforce — asserting ZERO
/// `would_deny` and ZERO remote escalation for every migrated identity.
#[test]
fn fleet_replay_zero_would_deny_and_zero_regression() {
    let dir = tempfile::tempdir().unwrap();
    let grants_path = dir.path().join("grants.json");
    let store = GrantStore::from_file(grants_path.clone()).unwrap();

    // Build a 38-identity fleet matching a representative fleet identity shape (`a_s_*`, `h_*`, `agt_*`).
    let mut fleet: Vec<String> = (0..26).map(|i| format!("a_s_fleet_{i:02}")).collect();
    fleet.push("h_owner".into());
    fleet.push("a_system".into());
    for i in 0..10 {
        fleet.push(format!("agt_01M9FLEET{i:02}"));
    }

    // Seed pre-existing explicit rules (one provider deny, one tool deny, one remote allow).
    store
        .set_grant(SetGrantRequest {
            agent_id: "a_s_fleet_03".into(),
            target: "playwright".into(),
            effect: GrantEffect::Deny,
            actor: "operator:local".into(),
            origin_scope: None,
            note: None,
            expected_revision: None,
        })
        .unwrap();
    store
        .set_grant(SetGrantRequest {
            agent_id: "a_s_fleet_07".into(),
            target: "chrome_devtools/evaluate_script".into(),
            effect: GrantEffect::Deny,
            actor: "operator:local".into(),
            origin_scope: None,
            note: None,
            expected_revision: None,
        })
        .unwrap();
    store
        .set_grant(SetGrantRequest {
            agent_id: "a_s_fleet_01".into(),
            target: "memory/search".into(),
            effect: GrantEffect::Allow,
            actor: "operator:local".into(),
            origin_scope: None,
            note: None,
            expected_revision: None,
        })
        .unwrap();

    let providers_and_tools = [
        ("nexus_bus", vec!["send", "inbox", "members", "threads"]),
        ("memory", vec!["search", "get"]),
        ("inbox", vec!["list", "search", "read"]),
        ("playwright", vec!["browser_snapshot", "browser_click"]),
        ("chrome_devtools", vec!["list_pages", "evaluate_script"]),
    ];

    let snapshot_matrix = |s: &GrantStore| -> BTreeMap<(String, String, String, String), (bool, bool)> {
        let mut m = BTreeMap::new();
        for id in &fleet {
            for (origin_name, origin) in [("local", CallerOrigin::Local), ("remote", CallerOrigin::Remote)] {
                for (prov, tools) in &providers_and_tools {
                    for tool in tools {
                        let dec = s.evaluate_for(id, origin, prov, Some(tool));
                        m.insert(
                            (id.clone(), origin_name.to_string(), (*prov).to_string(), (*tool).to_string()),
                            (dec.allowed, dec.would_deny),
                        );
                    }
                }
            }
        }
        m
    };

    let before = snapshot_matrix(&store);
    assert_eq!(store.default_policy(), DefaultGrantPolicy::AllowLocal);

    // 1. Run one-time migration.
    let res = store
        .migrate_allow_local_to_explicit_deny_all(&fleet, "migration:t1923-replay")
        .unwrap();
    assert!(res.migrated);
    assert_eq!(res.granted_agent_ids.len(), fleet.len());
    assert!(!res.enforce_deny_all);

    // 2. Reload from disk and verify 100% identical `allowed` + ZERO `would_deny`!
    let reloaded = GrantStore::from_file(grants_path.clone()).unwrap();
    let after_log_only = snapshot_matrix(&reloaded);
    for (k, (before_allowed, _)) in &before {
        let (after_allowed, after_would_deny) = after_log_only[k];
        assert_eq!(
            *before_allowed, after_allowed,
            "access parity mismatch for {k:?}"
        );
        assert!(
            !after_would_deny,
            "migrated fleet identity must have ZERO would_deny for {k:?}"
        );
    }

    // 3. Idempotent 2nd migration is a complete no-op.
    let res2 = reloaded
        .migrate_allow_local_to_explicit_deny_all(&fleet, "migration:t1923-replay")
        .unwrap();
    assert!(!res2.migrated);
    assert_eq!(res2.revision, res.revision);

    // 4. Even after flipping global Enforce ON, EVERY migrated fleet identity has 100% identical
    //    access and ZERO regressions!
    reloaded
        .set_enforcement(true, vec![], "operator:local", None)
        .unwrap();
    let after_enforce = snapshot_matrix(&reloaded);
    for (k, (before_allowed, _)) in &before {
        let (enf_allowed, enf_would_deny) = after_enforce[k];
        assert_eq!(
            *before_allowed, enf_allowed,
            "enforced DenyAll parity mismatch for migrated identity {k:?}"
        );
        assert!(!enf_would_deny);
    }

    // 5. Meanwhile, a brand-new post-migration identity is denied under Enforce (and remote).
    assert!(
        !reloaded
            .evaluate_for("a_brand_new", CallerOrigin::Local, "memory", Some("search"))
            .allowed
    );
    assert!(
        !reloaded
            .evaluate_for("a_brand_new", CallerOrigin::Remote, "memory", Some("search"))
            .allowed
    );
}

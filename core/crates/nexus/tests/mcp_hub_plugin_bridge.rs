//! T-1866 Slice 8 end-to-end integration test:
//! Proves the single-MCP-server plugin architecture end-to-end:
//! - Bundled first-party `mcp-hub` Manifest v2 template validates cleanly under `validate_manifest`.
//! - A live Nexus daemon (`AppState` + real `DaemonIpcHandle` Unix socket) hot-enables the real
//!   `nexus-identities` plugin (`mcp.tools`: `inbox__list`, `inbox__search`, `inbox__read`,
//!   `inbox__mark_handled`).
//! - A real `McpHub` wired with `LiveBrokerClient` (`PluginToolsBridge`) hosts the single MCP
//!   server per Nexus-owned process and queries core's double-gating `plugin.mcp.*` IPC:
//!   1. Before Nexus grants `inbox__*`, agent sees ONLY `nexus_bus` tools and calling `inbox__list`
//!      through `McpHub` returns `PermissionDenied`.
//!   2. After operator calls `plugin.mcp.grant("agt_alpha", "inbox__*")`, agent immediately sees
//!      `inbox__list`, `inbox__search`, `inbox__read`, `inbox__mark_handled` in `McpHub::list_tools_for_caller`
//!      and `McpHub::call_tool_for_caller` returns `agt_alpha`'s own inbox messages (and denies
//!      cross-agent access to `agt_beta`).
//!   3. After operator hot-disables `identities` (zero Hub restart, zero daemon restart), `inbox__*`
//!      immediately disappears from `McpHub::list_tools_for_caller` and calls fail cleanly.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::cli::commands::mcp_hub_broker::LiveBrokerClient;
use nexus::cli::plugin_registry::{
    add_plugin, validate_manifest, PluginManifest, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_mcp_hub::types::{CallerOrigin, HubError, VerifiedCaller};
use nexus_mcp_hub::{HubConfig, McpHub};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

struct TempDir(PathBuf);
impl TempDir {
    fn new(_tag: &str) -> Self {
        let base = {
            let tmp = std::env::temp_dir();
            if tmp.as_os_str().len() > 30 && Path::new("/tmp").is_dir() {
                PathBuf::from("/tmp")
            } else {
                tmp
            }
        };
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("nx-s8-{short_id}"));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn ipc_query(method: &str, params: Value, caller: Option<DaemonIpcCaller>) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-s8-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn locate_identities_repo() -> Option<(PathBuf, PathBuf)> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let project_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())?;
    for candidate in ["agent-identities-t1867-kernel", "agent-identities"] {
        let repo = project_root.join(candidate);
        let bin = repo.join("target/debug/nexus-identities");
        let tpl = repo.join("nexus-plugin.json.template");
        if bin.is_file() && tpl.is_file() {
            return Some((bin, tpl));
        }
    }
    None
}

fn package_identities(root: &Path, bin_src: &Path, tpl_src: &Path) -> PathBuf {
    let pkg = root.join("pkg-identities");
    let dst = pkg.join("bin/nexus-identities");
    fs::create_dir_all(dst.parent().unwrap()).unwrap();
    fs::copy(bin_src, &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(fs::read(&dst).unwrap()));
    let mut manifest: Value = serde_json::from_slice(&fs::read(tpl_src).unwrap()).unwrap();
    manifest["files"]["bin/nexus-identities"] = json!(digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

#[test]
fn mcp_hub_manifest_template_validates_cleanly() {
    let tpl_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("nexus-mcp-hub/nexus-plugin.json.template");
    let mut doc: Value = serde_json::from_slice(&fs::read(&tpl_path).unwrap()).unwrap();
    doc["files"]["bin/nexus-mcp-hub"] = json!("a".repeat(64));
    let manifest: PluginManifest = serde_json::from_value(doc).expect("parse mcp-hub manifest v2");
    validate_manifest(&manifest).expect("mcp-hub manifest v2 must validate cleanly");
    assert_eq!(manifest.schema_version, 2);
    assert_eq!(manifest.id, "mcp-hub");
    assert_eq!(manifest.storage.as_ref().unwrap().prefix, "mcphub_");
}

#[tokio::test]
async fn mcp_hub_bridges_double_gated_plugin_tools_end_to_end() {
    let Some((id_bin, id_tpl)) = locate_identities_repo() else {
        eprintln!("SKIPPED: nexus-identities binary not found");
        return;
    };

    let tmp = TempDir::new("hub");
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();

    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg).with_nexus_home(nexus_home.to_string_lossy());
    let _ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1866-s8".into(), &nexus_home)
            .expect("spawn daemon IPC");

    // Stage & hot-enable real `identities` plugin (registers inbox__* via `mcp.tools`)
    let nexus_bin = PathBuf::from("nexus");
    let id_pkg = package_identities(tmp.path(), &id_bin, &id_tpl);
    add_plugin(
        &nexus_home,
        id_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s8-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "identities", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    // Hand off one message to agt_alpha and one to agt_beta
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_hub_1",
                "agentId": "agt_alpha",
                "fromName": "triage",
                "scope": "dm",
                "body": "hello via single MCP Hub",
                "createdAtMs": 1_000_000
            }))
            .await
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_hub_2",
                "agentId": "agt_beta",
                "fromName": "triage",
                "scope": "dm",
                "body": "beta confidential",
                "createdAtMs": 1_000_001
            }))
            .await
            .unwrap(),
        Some(true)
    );

    // Boot real McpHub wired with LiveBrokerClient as both BrokerClient and PluginToolsBridge!
    let live_broker = Arc::new(LiveBrokerClient::new(nexus_home.clone()));
    let hub_cfg = HubConfig {
        node_name: "sandbox".into(),
        state_dir: Some(tmp.path().join("hub-state")),
        ..HubConfig::default()
    };
    let hub = McpHub::from_config_with_broker(&hub_cfg, live_broker.clone()).unwrap();
    hub.set_plugin_tools_bridge(Some(live_broker));

    let alpha_caller = VerifiedCaller {
        agent_id: "agt_alpha".into(),
        session_id: "s_alpha".into(),
        incarnation_id: "inc_alpha".into(),
        name: "alpha".into(),
        project: "default".into(),
        role: "member".into(),
        origin: CallerOrigin::Local,
        node: "sandbox".into(),
        client_key: Some("ck_alpha_hub".into()),
        sender_kind: "agent".into(),
        tier: "agent".into(),
        tier_version: 1,
        key_id: None,
    };

    // 1. Before Nexus grants `inbox__*`: McpHub exposes ZERO `inbox__*` tools and denies calls!
    let tools_before = hub.list_tools_for_caller(&alpha_caller).await;
    assert!(!tools_before.iter().any(|t| t.wire_name.starts_with("inbox__")));
    let err_before = hub
        .call_tool_for_caller(&alpha_caller, "inbox__list", json!({}))
        .await
        .expect_err("ungranted plugin tool must be denied");
    assert!(matches!(err_before, HubError::PermissionDenied(_)));

    // 2. Operator grants `inbox__*` to `agt_alpha` via core `plugin.mcp.grant`
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s8-tok",
        ipc_query(
            "plugin.mcp.grant",
            json!({
                "principal": "agt_alpha",
                "toolPattern": "inbox__*",
                "effect": "allow"
            }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    // Now McpHub immediately lists all 4 inbox__* tools alongside nexus_bus tools!
    let tools_after = hub.list_tools_for_caller(&alpha_caller).await;
    let inbox_names: Vec<String> = tools_after
        .iter()
        .filter(|t| t.wire_name.starts_with("inbox__"))
        .map(|t| t.wire_name.clone())
        .collect();
    assert_eq!(
        inbox_names,
        vec![
            "inbox__list",
            "inbox__search",
            "inbox__read",
            "inbox__mark_handled"
        ]
    );

    // Calling `inbox__list` through the single McpHub returns agt_alpha's message ONLY!
    let outcome = hub
        .call_tool_for_caller(&alpha_caller, "inbox__list", json!({}))
        .await
        .expect("granted inbox__list succeeds through McpHub");
    assert!(!outcome.is_error);
    let sc = outcome.structured_content.expect("structured_content");
    assert_eq!(sc["messages"].as_array().unwrap().len(), 1);
    assert_eq!(sc["messages"][0]["messageId"], json!("m_hub_1"));

    // Cross-agent inbox access through McpHub is still DENIED by identities!
    assert!(hub
        .call_tool_for_caller(&alpha_caller, "inbox__list", json!({ "agentId": "agt_beta" }))
        .await
        .is_err());

    // 2b. Revoking the Nexus grant while `identities` stays enabled ALSO immediately removes
    //     tools from McpHub and denies calls (proving BOTH halves of double gating!).
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s8-tok",
        ipc_query(
            "plugin.mcp.revoke",
            json!({
                "principal": "agt_alpha",
                "toolPattern": "inbox__*"
            }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    let tools_revoked = hub.list_tools_for_caller(&alpha_caller).await;
    assert!(
        !tools_revoked.iter().any(|t| t.wire_name.starts_with("inbox__")),
        "revoking Nexus grant must immediately hide plugin tools in McpHub"
    );
    let err_revoked = hub
        .call_tool_for_caller(&alpha_caller, "inbox__list", json!({}))
        .await
        .expect_err("revoked plugin tool call must fail closed");
    assert!(matches!(err_revoked, HubError::PermissionDenied(_)));

    // Re-grant before testing hot disable
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s8-tok",
        ipc_query(
            "plugin.mcp.grant",
            json!({
                "principal": "agt_alpha",
                "toolPattern": "inbox__*",
                "effect": "allow"
            }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    assert!(hub
        .list_tools_for_caller(&alpha_caller)
        .await
        .iter()
        .any(|t| t.wire_name == "inbox__list"));

    // 3. Hot disable `identities` (ZERO Hub restart, ZERO daemon restart!) -> inbox__* vanishes!
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s8-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "identities" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    let tools_disabled = hub.list_tools_for_caller(&alpha_caller).await;
    assert!(
        !tools_disabled.iter().any(|t| t.wire_name.starts_with("inbox__")),
        "plugin tools must immediately vanish from McpHub when plugin is disabled"
    );
}

#[tokio::test]
async fn effective_grants_and_summaries_never_stall_on_slow_provider() {
    use nexus_mcp_hub::types::{
        McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest, ToolEffect, ToolSpec,
    };
    use std::time::{Duration, Instant};

    struct SlowUncachedProvider;
    #[async_trait::async_trait]
    impl McpProvider for SlowUncachedProvider {
        fn id(&self) -> &str {
            "slow_upstream"
        }
        fn display_name(&self) -> &str {
            "Slow Upstream"
        }
        fn kind(&self) -> ProviderKind {
            ProviderKind::ManagedStdio
        }
        async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(vec![])
        }
        async fn call_tool(&self, _req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
            Err(HubError::UnknownTool("none".into()))
        }
    }

    struct BusyCachedProvider;
    #[async_trait::async_trait]
    impl McpProvider for BusyCachedProvider {
        fn id(&self) -> &str {
            "busy_chrome"
        }
        fn display_name(&self) -> &str {
            "Busy Chrome"
        }
        fn kind(&self) -> ProviderKind {
            ProviderKind::ManagedStdio
        }
        fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
            Some(vec![ToolSpec {
                id: "list_pages".into(),
                provider_id: "busy_chrome".into(),
                wire_name: "busy_chrome__list_pages".into(),
                title: None,
                description: "List pages".into(),
                input_schema: json!({ "type": "object" }),
                output_schema: None,
                effect: ToolEffect::default(),
                annotations: None,
                resource_scope: None,
                timeout_ms: 5000,
            }])
        }
        async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
            // Simulates Chrome blocked behind a long transaction — must NEVER be awaited by
            // control-plane `/grants/effective` when `cached_tools()` is populated!
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(vec![])
        }
        async fn call_tool(&self, _req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
            Err(HubError::UnknownTool("none".into()))
        }
    }

    let tmp = TempDir::new("s8-fast-grants");
    let hub_cfg = HubConfig {
        node_name: "sandbox".into(),
        state_dir: Some(tmp.path().join("hub-state")),
        ..HubConfig::default()
    };
    let hub = McpHub::from_config_with_broker(
        &hub_cfg,
        Arc::new(LiveBrokerClient::new(tmp.path().to_path_buf())),
    )
    .unwrap();
    hub.register_provider(Arc::new(SlowUncachedProvider)).unwrap();
    hub.register_provider(Arc::new(BusyCachedProvider)).unwrap();

    let started = Instant::now();
    let report = hub
        .effective_grants_for("agt_alpha", CallerOrigin::Local)
        .await
        .expect("effective_grants_for must succeed despite slow/busy providers");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "effective_grants_for must stay bounded well under 4s timeout (took {elapsed:?})"
    );
    let busy = report
        .providers
        .iter()
        .find(|p| p.provider_id == "busy_chrome")
        .expect("busy_chrome present");
    assert_eq!(busy.tools.len(), 1, "busy_chrome must serve cached_tools() instantly");
    assert_eq!(busy.tools[0].wire_name, "busy_chrome__list_pages");

    let s_start = Instant::now();
    let summaries = hub.provider_summaries().await;
    assert!(s_start.elapsed() < Duration::from_secs(2));
    assert_eq!(
        summaries
            .iter()
            .find(|s| s.id == "busy_chrome")
            .map(|s| s.tool_count),
        Some(1)
    );
}

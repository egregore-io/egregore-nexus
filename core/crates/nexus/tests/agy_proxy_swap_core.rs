//! T-1915 Slice 3: Core Path A `agy` proxy-swap launch allowance & live
//! `runtime.accountLoginHandle` updates from proxy events (`usage_observed` / `quota_observed`).

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nexus::cli::plugin_registry::{add_plugin, PLUGIN_MANIFEST_FILENAME};
use nexus::daemon::account_launch::{ProxyLaunchContext, resolve_launch_account_with_proxy_context};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus_common::Config;
use nexus_contracts::{
    Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, GatewayProjectionKind, Kind,
    Locality, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = PathBuf::from("/tmp").join(format!("{prefix}-{}-{nanos}", std::process::id()));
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

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
    }
}

async fn wire_state_with_fake_accounts_plugin(
    tmp_root: &Path,
    nexus_home: &Path,
    tag: &str,
    store: Arc<Store>,
    response_json: &str,
) -> AppState {
    let pkg_dir = tmp_root.join(format!("pkg-{tag}"));
    let bin_dir = pkg_dir.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let script = bin_dir.join("fake-accounts.py");
    let script_body = format!(
        r#"#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    print(json.dumps({{"jsonrpc":"2.0","id":req.get("id"),"result":{response_json}}}), flush=True)
"#
    );
    fs::write(&script, &script_body).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    let script_sha256 = format!("{:x}", Sha256::digest(script_body.as_bytes()));

    let manifest_val = json!({
        "schemaVersion": 2,
        "id": "accounts",
        "package": "@egregore/nexus-accounts",
        "displayName": "Accounts",
        "version": "0.3.0",
        "tier": "standard",
        "binary": "bin/fake-accounts.py",
        "capabilities": ["proxy.routing"],
        "files": {
            "bin/fake-accounts.py": script_sha256
        },
        "provides": [
            {
                "point": "session.credentials",
                "rpc": "accounts.session_credentials",
                "transport": "worker",
                "order": 100,
                "timeoutMs": 5000,
                "failMode": "closed"
            }
        ]
    });
    fs::write(
        pkg_dir.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest_val).unwrap(),
    )
    .unwrap();

    let nexus_bin = PathBuf::from("nexus");
    add_plugin(
        nexus_home,
        pkg_dir.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("add fake accounts plugin");

    let mut cfg = Config::default();
    cfg.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg).with_nexus_home(nexus_home.to_string_lossy());

    let enable_resp = daemon_ipc::handle_request(
        &state,
        "test-t1915-tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: uuid::Uuid::new_v4().to_string(),
            token: "test-t1915-tok".into(),
            caller: Some(DaemonIpcCaller {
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
            }),
            call: DaemonIpcCall::Query {
                method: "plugin.enable".into(),
                params: json!({ "pluginId": "accounts", "yes": true }),
            },
        },
    )
    .await;
    assert!(
        enable_resp.error.is_none(),
        "enable fake accounts plugin: {:?}",
        enable_resp.error
    );
    state
        .plugin_runtime
        .set_proxy_routing_endpoint(Some("http://127.0.0.1:4101".into()));
    state.plugin_runtime.set_proxy_routing_endpoint_for(
        nexus::daemon::proxy_control::lifecycle::ProxySlot::Generic,
        Some("http://127.0.0.1:4101".into()),
    );

    state
}

fn drain_runtime_upserted_handles(
    rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
) -> Vec<Option<String>> {
    let mut handles = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                handles.push(
                    ev.payload
                        .get("accountLoginHandle")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                );
            }
        }
    }
    handles
}

#[tokio::test]
async fn proxy_events_update_runtime_account_login_handle_live_without_restart() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let cfg = Config::default();
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(publisher));

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agt_agy_swap".into(),
            name: Some("agy-swap".into()),
            project: "default".into(),
            default_harness: Some("agy".into()),
            tier: Some("agent".into()),
            role: None,
            owner: None,
        })
        .await
        .expect("create agent");
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_agy_swap".into(),
            agent_id: "agt_agy_swap".into(),
            harness: "agy".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .expect("create runtime");
    store
        .conn
        .execute_batch(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, created_at)
             VALUES ('s_agy_swap', 'agt_agy_swap', 'agy-swap', 'agy', 'agent', 'agent', 'default', 1);",
        )
        .await
        .expect("insert session");
    // Initial launch probed host login (Path A shared install).
    AgentRuntimes::new(&store)
        .set_account_login_handle("s_agy_swap", Some("operator@example.com"))
        .await
        .expect("set initial host handle");
    let _ = drain_runtime_upserted_handles(&mut rx);

    let caller = local_operator();

    // 1. Proxy sends vault work token -> usage_observed reports accountLoginHandle = hello@egregorelabs.io.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_agy_swap".into()),
            session_id: Some("s_agy_swap".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_work".into()),
            account_login_handle: Some("hello@egregorelabs.io".into()),
            model: Some("gemini-4-neon-high".into()),
            status: Some(200),
            input_tokens: Some(42),
            output_tokens: Some(7),
            ..Default::default()
        },
    )
    .await
    .expect("ingest usage_observed");

    let row = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_agy_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.account_login_handle.as_deref(), Some("hello@egregorelabs.io"));
    assert_eq!(
        drain_runtime_upserted_handles(&mut rx),
        vec![Some("hello@egregorelabs.io".to_string())]
    );

    // 2. Steady-state repeat with the same handle emits NO redundant RuntimeUpserted.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_agy_swap".into()),
            session_id: Some("s_agy_swap".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_work".into()),
            account_login_handle: Some("hello@egregorelabs.io".into()),
            status: Some(200),
            ..Default::default()
        },
    )
    .await
    .expect("ingest steady-state usage_observed");
    assert!(
        drain_runtime_upserted_handles(&mut rx).is_empty(),
        "steady-state repeat must not emit redundant RuntimeUpserted"
    );

    // 3. Live switch back to personal -> quota_observed reports operator@example.com.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "quota_observed".into(),
            agent_id: Some("agt_agy_swap".into()),
            session_id: Some("s_agy_swap".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            account_login_handle: Some("operator@example.com".into()),
            windows: Some(vec![json!({ "windowId": "5h", "usedPct": 12 })]),
            ..Default::default()
        },
    )
    .await
    .expect("ingest quota_observed");

    let row = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_agy_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.account_login_handle.as_deref(),
        Some("operator@example.com")
    );
    assert_eq!(
        drain_runtime_upserted_handles(&mut rx),
        vec![Some("operator@example.com".to_string())]
    );

    // 4. Control characters / empty handles are ignored cleanly.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_agy_swap".into()),
            session_id: Some("s_agy_swap".into()),
            account_login_handle: Some("bad\nhandle".into()),
            ..Default::default()
        },
    )
    .await
    .expect("ingest invalid handle");
    let row = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_agy_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.account_login_handle.as_deref(),
        Some("operator@example.com")
    );
    assert!(drain_runtime_upserted_handles(&mut rx).is_empty());

    // 5. Stopped runtime ignores late proxy events and stays None.
    AgentRuntimes::new(&store)
        .stop("s_agy_swap")
        .await
        .expect("stop runtime");
    let _ = drain_runtime_upserted_handles(&mut rx);
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_agy_swap".into()),
            session_id: Some("s_agy_swap".into()),
            account_login_handle: Some("hello@egregorelabs.io".into()),
            ..Default::default()
        },
    )
    .await
    .expect("ingest late usage_observed");
    let row = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_agy_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.account_login_handle, None);
    assert_eq!(row.account_login_name, None);
    assert!(drain_runtime_upserted_handles(&mut rx).is_empty());
}

#[tokio::test]
async fn account_login_name_propagates_separately_and_rejects_raw_ids_and_display_text_in_handle() {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let cfg = Config::default();
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(publisher));

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agt_login_name".into(),
            name: Some("login-name-worker".into()),
            project: "default".into(),
            default_harness: Some("agy".into()),
            tier: Some("agent".into()),
            role: None,
            owner: None,
        })
        .await
        .expect("create agent");
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_login_name".into(),
            agent_id: "agt_login_name".into(),
            harness: "agy".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .expect("create runtime");
    store
        .conn
        .execute_batch(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, created_at)
             VALUES ('s_login_name', 'agt_login_name', 'login-name-worker', 'agy', 'agent', 'agent', 'default', 1);",
        )
        .await
        .expect("insert session");
    let _ = drain_runtime_upserted_handles(&mut rx);

    let caller = local_operator();

    // Display-only host login must land in accountLoginName only, never accountLoginHandle.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_login_name".into()),
            session_id: Some("s_login_name".into()),
            account_login_handle: Some("This computer's login".into()),
            account_login_name: Some("This computer's login".into()),
            status: Some(200),
            ..Default::default()
        },
    )
    .await
    .expect("ingest host-own login");
    let row = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_login_name")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.account_login_handle, None);
    assert_eq!(
        row.account_login_name.as_deref(),
        Some("This computer's login")
    );
    let mut saw_host_own_broadcast = false;
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                assert_eq!(ev.payload.get("accountLoginHandle"), Some(&serde_json::Value::Null));
                assert_eq!(
                    ev.payload.get("accountLoginName"),
                    Some(&json!("This computer's login"))
                );
                saw_host_own_broadcast = true;
            }
        }
    }
    assert!(saw_host_own_broadcast, "expected RuntimeUpserted with accountLoginName");

    // Raw IDs and unknown-login must be ignored without clobbering proven state.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_login_name".into()),
            session_id: Some("s_login_name".into()),
            account_login_handle: Some("unknown-login".into()),
            account_login_name: Some("acc_01RAWID".into()),
            status: Some(200),
            ..Default::default()
        },
    )
    .await
    .expect("ingest raw id");
    let row2 = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_login_name")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row2.account_login_handle, None);
    assert_eq!(
        row2.account_login_name.as_deref(),
        Some("This computer's login")
    );

    // ProxyRequestDecision preserves loginHandle, loginName, and projectId.
    let decision: nexus::daemon::plugin_runtime::ProxyRequestDecision =
        serde_json::from_value(json!({
            "allow": true,
            "accountRef": "acc_work",
            "loginHandle": "work@example.test",
            "loginName": "work@example.test",
            "projectId": "proj-1"
        }))
        .expect("deserialize ProxyRequestDecision");
    assert_eq!(decision.login_handle.as_deref(), Some("work@example.test"));
    assert_eq!(decision.login_name.as_deref(), Some("work@example.test"));
    assert_eq!(decision.project_id.as_deref(), Some("proj-1"));

    // Linux /proc/<pid>/environ parser extracts ONLY HOME and ignores all sibling secrets.
    let raw = b"ANTHROPIC_API_KEY=sk-ant-secret\0HOME=/srv/accounts/homes/acc_work\0NEXUS_TOKEN=nx_secret\0";
    assert_eq!(
        daemon_ipc::parse_home_only_from_proc_environ(raw).as_deref(),
        Some("/srv/accounts/homes/acc_work")
    );
    assert_eq!(
        daemon_ipc::parse_home_only_from_proc_environ(
            b"ANTHROPIC_API_KEY=sk-ant-secret\0PATH=/usr/bin\0"
        ),
        None
    );
}

#[tokio::test]
async fn path_a_shared_install_agy_allows_proxy_swapped_launch_and_clears_expected_handle() {
    let tmp = TempDir::new("t1915-path-a-launch");
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();

    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings
             (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
              env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
              signed_by, signature, updated_at)
             VALUES ('agt_agy_work', 'antigravity', 'acc_agy_work', 'accounts', 'isolated', '{}',
                     '[]', 'hello@egregorelabs.io', 'active', 1, '2026-12-21T00:00:00Z',
                     'test', 'sig', 1797790000000)",
            (),
        )
        .await
        .expect("insert account_bindings row");

    // Plugin returns Path A proxy-swapped session credentials: NO isolated HOME, just proxy placeholder.
    let resp = json!({
        "credentialScopeId": "acc_agy_work",
        "profileMode": "isolated",
        "expectedHandle": "hello@egregorelabs.io",
        "envSet": {
            "CLOUD_CODE_URL": "http://127.0.0.1:4101/a/deadbeef/antigravity",
            "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_proxy_placeholder_acc_agy_work"
        },
        "envOverrides": {
            "CLOUD_CODE_URL": "http://127.0.0.1:4101/a/deadbeef/antigravity",
            "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_proxy_placeholder_acc_agy_work"
        },
        "envUnset": []
    });
    let st = wire_state_with_fake_accounts_plugin(
        tmp.path(),
        &nexus_home,
        "agy-path-a",
        store.clone(),
        &resp.to_string(),
    )
    .await;

    // Under ProxyLaunchContext::Active, Path A shared-install launch succeeds without HOME and clears expected_handle.
    let active_res = resolve_launch_account_with_proxy_context(
        &store,
        &nexus_home,
        "agt_agy_work",
        Some("s_agy_work"),
        "agy",
        Some(&st.plugin_runtime),
        ProxyLaunchContext::Active {
            base_url: "http://127.0.0.1:4101/a/rtok/antigravity".to_string(),
        },
    )
    .await
    .expect("Path A proxied agy launch must succeed without isolated HOME");
    assert_eq!(active_res.account_ref.as_deref(), Some("acc_agy_work"));
    assert_eq!(
        active_res.expected_handle, None,
        "Path A shared-install proxied agy must clear expected_handle so host agy login does not reject launch"
    );
    assert!(
        !active_res.env_overrides.iter().any(|(k, _)| k == "HOME"),
        "Path A shared-install proxied agy must not inject an isolated HOME"
    );

    // Under ProxyLaunchContext::Inactive, missing HOME MUST still fail closed loudly!
    let inactive_err = resolve_launch_account_with_proxy_context(
        &store,
        &nexus_home,
        "agt_agy_work",
        Some("s_agy_work"),
        "agy",
        Some(&st.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect_err("non-proxied isolated agy launch without HOME must still fail closed");
    assert!(
        inactive_err.to_string().contains("HOME"),
        "expected HOME error, got: {inactive_err}"
    );
}

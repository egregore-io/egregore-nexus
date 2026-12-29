//! T-1926: Prove Core's `resolve_launch_account_with_proxy_context` preserves isolated
//! account `HOME` (Antigravity), `CODEX_HOME` (Codex), and `CLAUDE_CONFIG_DIR` (Claude),
//! propagates `expectedHandle`, and fails loudly instead of silently falling back to host login.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nexus::cli::plugin_registry::{add_plugin, ExtensionPointKind, PLUGIN_MANIFEST_FILENAME};
use nexus::daemon::account_launch::{
    resolve_launch_account_with_proxy_context, ProxyLaunchContext,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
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
        "test-t1926-tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: uuid::Uuid::new_v4().to_string(),
            token: "test-t1926-tok".into(),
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
}

#[tokio::test]
async fn isolated_antigravity_codex_and_claude_preserve_profile_env_and_fail_closed() {
    let tmp = TempDir::new("t1926-core-launch");
    let nexus_home_ok = tmp.path().join("nexus-home-ok");
    let nexus_home_bad = tmp.path().join("nexus-home-bad");
    let agy_home = nexus_home_ok.join("accounts/homes/acc_agy_work");
    let codex_home = nexus_home_ok.join("accounts/homes/acc_codex_work");
    let claude_home = nexus_home_ok.join("accounts/homes/acc_claude_work");
    fs::create_dir_all(&agy_home).unwrap();
    fs::create_dir_all(&codex_home).unwrap();
    fs::create_dir_all(&claude_home).unwrap();
    fs::create_dir_all(&nexus_home_bad).unwrap();

    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");

    for (agent_id, harness, acc_id, env_key, dir, handle) in [
        (
            "agt_agy_work",
            "antigravity",
            "acc_agy_work",
            "HOME",
            &agy_home,
            Some("hello@egregorelabs.io"),
        ),
        (
            "agt_codex_work",
            "codex",
            "acc_codex_work",
            "CODEX_HOME",
            &codex_home,
            None,
        ),
        (
            "agt_claude_work",
            "claude",
            "acc_claude_work",
            "CLAUDE_CONFIG_DIR",
            &claude_home,
            Some("work-claude@example.com"),
        ),
    ] {
        let env_json = json!({ env_key: dir.to_string_lossy() }).to_string();
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings
                 (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
                  env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
                  signed_by, signature, updated_at)
                 VALUES (?1, ?2, ?3, 'accounts', 'isolated', ?4,
                         '[]', ?5, 'active', 1, '2026-12-21T00:00:00Z',
                         'test', 'sig', 1797790000000)",
                (agent_id, harness, acc_id, env_json, handle),
            )
            .await
            .expect("insert account_bindings row");
    }

    // 1. Isolated Antigravity: preserves HOME + expectedHandle and delivers HOME to child process.
    let agy_ok_resp = json!({
        "credentialScopeId": "acc_agy_work",
        "profileMode": "isolated",
        "expectedHandle": "hello@egregorelabs.io",
        "envSet": {
            "HOME": agy_home.to_string_lossy(),
            "CLOUD_CODE_URL": "http://127.0.0.1:4101/a/deadbeef/antigravity",
            "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_proxy_placeholder_acc_agy_work"
        },
        "envOverrides": {
            "HOME": agy_home.to_string_lossy(),
            "CLOUD_CODE_URL": "http://127.0.0.1:4101/a/deadbeef/antigravity",
            "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_proxy_placeholder_acc_agy_work"
        },
        "envUnset": []
    });
    let st_agy = wire_state_with_fake_accounts_plugin(
        tmp.path(),
        &nexus_home_ok,
        "agy-ok",
        store.clone(),
        &agy_ok_resp.to_string(),
    )
    .await;
    assert!(st_agy
        .plugin_runtime
        .has_enabled_point(ExtensionPointKind::SessionCredentials));

    let res_agy = resolve_launch_account_with_proxy_context(
        &store,
        &nexus_home_ok,
        "agt_agy_work",
        Some("s_agy_work"),
        "agy",
        Some(&st_agy.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect("isolated agy launch with HOME must succeed");
    assert_eq!(res_agy.account_ref.as_deref(), Some("acc_agy_work"));
    assert_eq!(
        res_agy.expected_handle.as_deref(),
        Some("hello@egregorelabs.io")
    );
    assert!(res_agy
        .env_overrides
        .iter()
        .any(|(k, v)| k == "HOME" && v == &agy_home.to_string_lossy()));

    // Verify a child spawned with resolved env actually observes isolated HOME.
    let mut child_cmd = Command::new("/bin/sh");
    child_cmd.args(["-c", "printf '%s' \"$HOME\""]);
    for (k, v) in &res_agy.env_overrides {
        child_cmd.env(k, v);
    }
    let child_out = child_cmd.output().expect("spawn child");
    assert_eq!(
        String::from_utf8_lossy(&child_out.stdout),
        agy_home.to_string_lossy()
    );

    // 2. Isolated Codex + Isolated Claude: preserve CODEX_HOME and CLAUDE_CONFIG_DIR.
    for (tag, agent_id, harness, acc_id, env_key, dir) in [
        (
            "codex-ok",
            "agt_codex_work",
            "codex",
            "acc_codex_work",
            "CODEX_HOME",
            &codex_home,
        ),
        (
            "claude-ok",
            "agt_claude_work",
            "claude",
            "acc_claude_work",
            "CLAUDE_CONFIG_DIR",
            &claude_home,
        ),
    ] {
        let nh = tmp.path().join(format!("nh-{tag}"));
        fs::create_dir_all(&nh).unwrap();
        let resp = json!({
            "credentialScopeId": acc_id,
            "profileMode": "isolated",
            "envSet": { env_key: dir.to_string_lossy() },
            "envOverrides": { env_key: dir.to_string_lossy() },
            "envUnset": []
        });
        let st = wire_state_with_fake_accounts_plugin(
            tmp.path(),
            &nh,
            tag,
            store.clone(),
            &resp.to_string(),
        )
        .await;
        let res = resolve_launch_account_with_proxy_context(
            &store,
            &nh,
            agent_id,
            Some("s_iso"),
            harness,
            Some(&st.plugin_runtime),
            ProxyLaunchContext::Inactive,
        )
        .await
        .expect("isolated launch must succeed");
        assert!(
            res.env_overrides
                .iter()
                .any(|(k, v)| k == env_key && v == &dir.to_string_lossy()),
            "{harness} must preserve {env_key}: {:?}",
            res.env_overrides
        );
    }

    // 3. Missing required isolation env var MUST fail loudly for ALL THREE harnesses!
    let missing_env_resp = json!({
        "credentialScopeId": "acc_agy_work",
        "profileMode": "isolated",
        "envSet": {},
        "envOverrides": {},
        "envUnset": []
    });
    let st_bad = wire_state_with_fake_accounts_plugin(
        tmp.path(),
        &nexus_home_bad,
        "bad",
        store.clone(),
        &missing_env_resp.to_string(),
    )
    .await;
    for (agent_id, harness) in [
        ("agt_agy_work", "agy"),
        ("agt_codex_work", "codex"),
        ("agt_claude_work", "claude"),
    ] {
        let err = resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home_bad,
            agent_id,
            Some("s_bad"),
            harness,
            Some(&st_bad.plugin_runtime),
            ProxyLaunchContext::Inactive,
        )
        .await
        .expect_err("isolated launch missing profile env must fail loudly");
        assert!(
            err.to_string().contains("refusing fallback to host login"),
            "unexpected error for {harness}: {err}"
        );
    }
}

#[tokio::test]
async fn observed_account_login_handle_persists_active_only_and_clears_on_stop() {
    use nexus::daemon::account_launch::probe_harness_account_login;
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};

    let tmp = TempDir::new("t1927-login-handle");
    let fake_agy = tmp.path().join("fake-agy.sh");
    let fake_claude = tmp.path().join("fake-claude.sh");
    let fake_codex = tmp.path().join("fake-codex.sh");
    let fake_unsigned = tmp.path().join("fake-unsigned.sh");

    fs::write(
        &fake_agy,
        "#!/bin/sh\necho 'Signed in as operator@example.com (Google OAuth).'\n",
    )
    .unwrap();
    fs::write(
        &fake_claude,
        "#!/bin/sh\necho '{\"loggedIn\":true,\"email\":\"claude-user@example.com\"}'\n",
    )
    .unwrap();
    fs::write(
        &fake_codex,
        "#!/bin/sh\necho 'Logged in as codex-user@example.com'\n",
    )
    .unwrap();
    fs::write(&fake_unsigned, "#!/bin/sh\necho 'Not logged in'\nexit 1\n").unwrap();
    for p in [&fake_agy, &fake_claude, &fake_codex, &fake_unsigned] {
        fs::set_permissions(p, fs::Permissions::from_mode(0o755)).unwrap();
    }

    assert_eq!(
        probe_harness_account_login("agy", fake_agy.to_str().unwrap(), None, &[], &[]).await,
        Some("operator@example.com".to_string())
    );
    assert_eq!(
        probe_harness_account_login("claude", fake_claude.to_str().unwrap(), None, &[], &[]).await,
        Some("claude-user@example.com".to_string())
    );
    assert_eq!(
        probe_harness_account_login("codex", fake_codex.to_str().unwrap(), None, &[], &[]).await,
        Some("codex-user@example.com".to_string())
    );
    assert_eq!(
        probe_harness_account_login("agy", fake_unsigned.to_str().unwrap(), None, &[], &[]).await,
        None
    );

    let store = Store::open(":memory:").await.expect("open store");
    store.migrate().await.expect("migrate store");
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agt_t1927".into(),
            name: Some("t1927-agent".into()),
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
            runtime_id: "rt_t1927".into(),
            agent_id: "agt_t1927".into(),
            harness: "agy".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .expect("create runtime");

    // Record observed handle (independent of any account_bindings).
    AgentRuntimes::new(&store)
        .set_account_login_handle("rt_t1927", Some("operator@example.com"))
        .await
        .expect("set account_login_handle");
    let active_row = AgentRuntimes::new(&store)
        .find_by_runtime_id("rt_t1927")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        active_row.account_login_handle.as_deref(),
        Some("operator@example.com")
    );

    // Stopping the runtime MUST clear account_login_handle, and later writes to stopped rows are ignored.
    AgentRuntimes::new(&store)
        .stop("rt_t1927")
        .await
        .expect("stop runtime");
    let stopped_row = AgentRuntimes::new(&store)
        .find_by_runtime_id("rt_t1927")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped_row.account_login_handle, None);

    AgentRuntimes::new(&store)
        .set_account_login_handle("rt_t1927", Some("should-not-stick@example.com"))
        .await
        .expect("write to stopped runtime");
    let still_stopped = AgentRuntimes::new(&store)
        .find_by_runtime_id("rt_t1927")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_stopped.account_login_handle, None);
}

#[tokio::test]
async fn upgrade_binding_parity_rebinds_once_and_audits() {
    use nexus_store::daemon_store::reconcile_upgrade_binding_parity;

    let store = Store::open(":memory:").await.expect("open store");
    store.migrate().await.expect("migrate store");

    for (agent_id, harness, acc_id, mode) in [
        ("a_rover", "antigravity", "acc_work", "isolated"),
        ("a_vector", "antigravity", "acc_work", "isolated"),
        ("a_kernel", "antigravity", "acc_work", "isolated"),
        ("a_runner", "antigravity", "acc_work", "isolated"),
        ("a_claude", "claude", "acc_claude", "host_default"),
    ] {
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings
                 (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
                  env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
                  signed_by, signature, updated_at)
                 VALUES (?1, ?2, ?3, 'accounts', ?4, '{}', '[]', NULL, 'active', 1,
                         '2026-12-19T00:00:00Z', 'op_old', 'sig', 1797700000000)",
                (agent_id, harness, acc_id, mode),
            )
            .await
            .expect("insert binding");
    }

    // 0. Without a provider-resolved default account, parity migration waits (no marker written).
    reconcile_upgrade_binding_parity(&store, None)
        .await
        .expect("None target must be deferred no-op");
    let mut deferred_marker = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = 't1926.upgrade_binding_parity.v1'",
            (),
        )
        .await
        .unwrap();
    assert!(deferred_marker.next().await.unwrap().is_none());

    // 1. First upgrade pass rebinds all 4 isolated antigravity agents -> acc_personal and audits.
    reconcile_upgrade_binding_parity(&store, Some("acc_personal"))
        .await
        .expect("run parity migration");

    for agent_id in ["a_rover", "a_vector", "a_kernel", "a_runner"] {
        let mut rows = store
            .identity_conn()
            .query(
                "SELECT account_id, profile_mode, signed_by FROM account_bindings WHERE agent_id = ?1",
                [agent_id],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "acc_personal");
        assert_eq!(row.get::<String>(1).unwrap(), "host_default");
        assert_eq!(
            row.get::<String>(2).unwrap(),
            "system: upgrade binding parity"
        );
    }
    // Non-antigravity binding is untouched.
    let mut claude_rows = store
        .identity_conn()
        .query(
            "SELECT account_id, signed_by FROM account_bindings WHERE agent_id = 'a_claude'",
            (),
        )
        .await
        .unwrap();
    let crow = claude_rows.next().await.unwrap().unwrap();
    assert_eq!(crow.get::<String>(0).unwrap(), "acc_claude");
    assert_eq!(crow.get::<String>(1).unwrap(), "op_old");

    // Audit row exists in daemon_state stamped "system: upgrade binding parity".
    let mut audit_rows = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = 't1926.upgrade_binding_parity.v1'",
            (),
        )
        .await
        .unwrap();
    let audit_json: serde_json::Value = serde_json::from_str(
        &audit_rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(audit_json["actor"], "system: upgrade binding parity");
    assert_eq!(audit_json["changes"].as_array().unwrap().len(), 4);

    // 2. Post-upgrade intentional switch back to acc_work MUST NOT be reverted on next boot!
    store
        .identity_conn()
        .execute(
            "UPDATE account_bindings SET account_id = 'acc_work', profile_mode = 'isolated', signed_by = 'op_owner' WHERE agent_id = 'a_rover'",
            (),
        )
        .await
        .unwrap();
    reconcile_upgrade_binding_parity(&store, Some("acc_personal"))
        .await
        .expect("second pass must be no-op");
    let mut worker_agent_rows = store
        .identity_conn()
        .query(
            "SELECT account_id, profile_mode FROM account_bindings WHERE agent_id = 'a_rover'",
            (),
        )
        .await
        .unwrap();
    let rrow = worker_agent_rows.next().await.unwrap().unwrap();
    assert_eq!(rrow.get::<String>(0).unwrap(), "acc_work");
    assert_eq!(rrow.get::<String>(1).unwrap(), "isolated");
}

#[tokio::test]
async fn live_runtime_upserted_projects_observed_login_and_explicit_null_on_clear() {
    use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
    use nexus::daemon::WsSink;
    use nexus_contracts::{AgentId, EventSink, GatewayProjectionKind, SessionId};
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};

    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let publisher = GatewayStreamPublisher::new(32);
    let mut rx = publisher.subscribe();
    let ws = WsSink::new(32, Some(store.clone())).with_gateway_stream(publisher.clone());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "agt_live_login".into(),
            name: Some("live-login-agent".into()),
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
            runtime_id: "rt_live_login".into(),
            agent_id: "agt_live_login".into(),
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
             VALUES ('rt_live_login', 'agt_live_login', 'live-login-agent', 'agy', 'agent', 'agent', 'default', 1);",
        )
        .await
        .expect("insert live session");

    // 1. Initial RuntimeUpserted before login observation emits explicit null.
    ws.project_runtime_binding(
        &SessionId("rt_live_login".into()),
        &AgentId("agt_live_login".into()),
    )
    .await;
    let mut saw_initial_null = false;
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                assert_eq!(
                    ev.payload.get("accountLoginHandle"),
                    Some(&serde_json::Value::Null)
                );
                saw_initial_null = true;
            }
        }
    }
    assert!(
        saw_initial_null,
        "expected initial RuntimeUpserted with accountLoginHandle: null"
    );

    // 2. Setting observed login handle on already-registered active runtime + projecting emits handle.
    AgentRuntimes::new(&store)
        .set_account_login_handle("rt_live_login", Some("operator@example.com"))
        .await
        .expect("set observed handle");
    ws.project_runtime_binding(
        &SessionId("rt_live_login".into()),
        &AgentId("agt_live_login".into()),
    )
    .await;
    let mut saw_handle = false;
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                assert_eq!(
                    ev.payload.get("accountLoginHandle"),
                    Some(&serde_json::json!("operator@example.com"))
                );
                saw_handle = true;
            }
        }
    }
    assert!(
        saw_handle,
        "expected live RuntimeUpserted with observed accountLoginHandle"
    );

    // 3. Clearing observed login handle on active runtime emits explicit null so nowStore clears sticky state.
    AgentRuntimes::new(&store)
        .set_account_login_handle("rt_live_login", None)
        .await
        .expect("clear observed handle");
    ws.project_runtime_binding(
        &SessionId("rt_live_login".into()),
        &AgentId("agt_live_login".into()),
    )
    .await;
    let mut saw_cleared_null = false;
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                assert_eq!(
                    ev.payload.get("accountLoginHandle"),
                    Some(&serde_json::Value::Null)
                );
                saw_cleared_null = true;
            }
        }
    }
    assert!(
        saw_cleared_null,
        "expected live RuntimeUpserted with explicit null on clear"
    );
}

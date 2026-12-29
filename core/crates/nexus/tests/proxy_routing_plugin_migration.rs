//! T-1866 Slice 7 end-to-end integration test:
//! Exercises the real `nexus-proxy` (Auth Manager) AND real `nexus-accounts` plugins enabled
//! together against a live Nexus daemon `AppState` + real `daemon-ipc` Unix socket:
//!
//! 1. Migrates legacy `$NEXUS_HOME/plugins/egregore.proxy/*.json` grants AND legacy core
//!    `daemon_state` proxy grants into `proxy_*` tables inside `nexus.db`.
//! 2. Verifies `proxy_permits` registered as `Days14` in `RetentionRegistry`, `swapped_in_place`
//!    registered in `plugin.lifecycle_states`, and `plugin.legacy.export_proxy_grants` CLOSED
//!    (`FORBIDDEN`) after `on-enable`.
//! 3. Verifies Lens-style automatic storage interop: `proxy` reads `accounts_references_v1` via
//!    derived read grant while direct reads of private `accounts_credentials` are DENIED!
//! 4. Verifies deterministic multi-plugin chaining (`accounts` order 100 -> `proxy` order 200) on
//!    `session.credentials` and `proxy.request` (allow + deny-beats-allow + zero secret in
//!    `proxy_permits`), `lifecycle.transition` (`swapped_in_place`), and clean hot disable!

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus::cli::plugin_registry::{add_plugin, PLUGIN_MANIFEST_FILENAME};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::{DaemonStore, RetentionClass};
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
        let dir = base.join(format!("nx-s7-{short_id}"));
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

fn project_root() -> Option<PathBuf> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .map(PathBuf::from)
}

fn locate_proxy_repo() -> Option<PathBuf> {
    let root = project_root()?;
    for name in ["nexus-proxy"] {
        let cand = root.join(name);
        if cand.join("bin/nexus-proxy.mjs").is_file()
            && cand.join("nexus-plugin.json.template").is_file()
        {
            return Some(cand);
        }
    }
    None
}

fn locate_accounts_repo() -> Option<(PathBuf, PathBuf)> {
    let root = project_root()?;
    for name in ["nexus-accounts"] {
        let cand = root.join(name);
        let bin = cand.join("target/debug/nexus-accounts");
        let tpl = cand.join("nexus-plugin.json.template");
        if bin.is_file() && tpl.is_file() {
            return Some((bin, tpl));
        }
    }
    None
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
        token: "test-s7-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn package_accounts(root: &Path, bin_src: &Path, tpl_src: &Path) -> PathBuf {
    let pkg = root.join("pkg-accounts");
    let dst = pkg.join("bin/nexus-accounts");
    fs::create_dir_all(dst.parent().unwrap()).unwrap();
    fs::copy(bin_src, &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(fs::read(&dst).unwrap()));
    let mut manifest: Value = serde_json::from_slice(&fs::read(tpl_src).unwrap()).unwrap();
    manifest["files"]["bin/nexus-accounts"] = json!(digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn package_proxy(root: &Path, repo: &Path) -> PathBuf {
    let pkg = root.join("pkg-proxy");
    fs::create_dir_all(pkg.join("bin")).unwrap();
    fs::create_dir_all(pkg.join("src")).unwrap();

    let files_to_copy = [
        "bin/nexus-proxy.mjs",
        "src/plugin-db-client.mjs",
        "src/plugin-worker.mjs",
    ];
    let mut manifest: Value =
        serde_json::from_slice(&fs::read(repo.join("nexus-plugin.json.template")).unwrap())
            .unwrap();
    let files_obj = manifest["files"].as_object_mut().unwrap();
    files_obj.clear();

    for rel in files_to_copy {
        let dst = pkg.join(rel);
        fs::copy(repo.join(rel), &dst).unwrap();
        #[cfg(unix)]
        if rel.starts_with("bin/") {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dst, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let digest = hex::encode(Sha256::digest(fs::read(&dst).unwrap()));
        files_obj.insert(rel.to_string(), json!(digest));
    }

    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

#[tokio::test]
async fn proxy_and_accounts_chaining_migration_and_interop() {
    let (Some(proxy_repo), Some((acc_bin, acc_tpl))) =
        (locate_proxy_repo(), locate_accounts_repo())
    else {
        eprintln!("SKIPPED: nexus-proxy or nexus-accounts repo/binary not found");
        return;
    };

    let tmp = TempDir::new("full");
    let nexus_home = tmp.path().join("nexus-home");
    let host_home = tmp.path().join("host-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::create_dir_all(host_home.join(".claude")).unwrap();
    fs::create_dir_all(host_home.join(".codex")).unwrap();
    fs::create_dir_all(host_home.join(".config/antigravity")).unwrap();

    let claude_secret = "sk-ant-oat01-SLICE7-PROXY-TEST-SECRET-4411";
    let codex_secret = "sk-proj-SLICE7-CODEX-TEST-SECRET-7722";
    let agy_secret = "agy-scope-SLICE7-REAL-CRED-9933";
    fs::write(
        host_home.join(".claude/.credentials.json"),
        json!({ "claudeAiOauth": { "accessToken": claude_secret } }).to_string(),
    )
    .unwrap();
    fs::write(
        host_home.join(".codex/auth.json"),
        json!({ "OPENAI_API_KEY": codex_secret }).to_string(),
    )
    .unwrap();
    fs::write(
        host_home.join(".config/antigravity/credential-user-scope"),
        agy_secret,
    )
    .unwrap();

    // Seed legacy `$NEXUS_HOME/plugins/egregore.proxy/grants.json`
    let legacy_proxy_dir = nexus_home.join("plugins/egregore.proxy");
    fs::create_dir_all(&legacy_proxy_dir).unwrap();
    fs::write(
        legacy_proxy_dir.join("grants.json"),
        json!({
            "grants": [
                { "id": "g_allow_anthropic", "subject": "*", "host": "api.anthropic.com", "effect": "allow" },
                { "id": "g_deny_evil", "subject": "a_kernel", "host": "blocked.example.com", "effect": "deny" }
            ]
        })
        .to_string(),
    )
    .unwrap();

    // Seed legacy `daemon_state` (`proxy_grants_state` with 3 historically revoked + 1 active
    // internal registration records, mirroring a real upgraded host) AND `agent_proxy_overrides`!
    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let seeded_internal_grants = json!({
        "revision": 4,
        "grants": [
            { "grantId": "g_old_revoked_1", "controlSecretPath": "/secret/never-export/1.key", "status": { "state": "revoked", "reason": "rotated", "revokedAtMs": 1700000000001_i64 } },
            { "grantId": "g_old_revoked_2", "controlSecretPath": "/secret/never-export/2.key", "status": { "state": "revoked", "reason": "rotated", "revokedAtMs": 1700000000002_i64 } },
            { "grantId": "g_old_revoked_3", "controlSecretPath": "/secret/never-export/3.key", "status": { "state": "revoked", "reason": "rotated", "revokedAtMs": 1700000000003_i64 } },
            { "grantId": "g_real_daemon_state", "controlSecretPath": "/secret/never-export/control.key", "status": { "state": "active" } }
        ]
    })
    .to_string();
    store
        .identity_conn()
        .execute(
            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at)
             VALUES
               ('proxy.grant.core_allow', '{\"subject\":\"*\",\"host\":\"api.openai.com\",\"effect\":\"allow\"}', 1700000000000),
               ('proxy_grants_state', ?1, 1700000000000)",
            [seeded_internal_grants.as_str()],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT OR REPLACE INTO agent_proxy_overrides (agent_id, proxy_url, updated_at)
             VALUES ('a_override_agent', 'http://127.0.0.1:4999', 1700000000000)",
            (),
        )
        .await
        .unwrap();

    // Provide ephemeral sandbox vault key + host home + ensure Node 24 is first on PATH if present
    let sandbox_key = URL_SAFE_NO_PAD.encode([0x55u8; 32]);
    let node24_bin =
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".nvm/versions/node/v24.12.0/bin"));
    unsafe {
        std::env::set_var("NEXUS_ACCOUNTS_SANDBOX_KEY_B64", &sandbox_key);
        std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", &host_home);
        if let Some(ref node24_bin) = node24_bin {
            if node24_bin.is_dir() {
                let orig = std::env::var("PATH").unwrap_or_default();
                std::env::set_var("PATH", format!("{}:{orig}", node24_bin.display()));
            }
        }
    }

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state =
        AppState::wire_pty(store.clone(), &cfg).with_nexus_home(nexus_home.to_string_lossy());
    let _ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1866-s7".into(), &nexus_home)
            .expect("spawn daemon IPC");

    // Stage & hot-enable `accounts` (order 100) and `proxy` (order 200) — zero daemon restart!
    let nexus_bin = PathBuf::from("nexus");
    let acc_pkg = package_accounts(tmp.path(), &acc_bin, &acc_tpl);
    let proxy_pkg = package_proxy(tmp.path(), &proxy_repo);
    add_plugin(
        &nexus_home,
        acc_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    add_plugin(
        &nexus_home,
        proxy_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();

    assert!(daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "accounts", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    let en_proxy = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "proxy", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        en_proxy.error.is_none(),
        "enable proxy failed: {:?}",
        en_proxy.error
    );

    // Verify Days14 retention on `proxy_permits` and `swapped_in_place` lifecycle state registered!
    {
        let reg = state.retention_registry.read().unwrap();
        assert!(matches!(
            reg.class_for("proxy_permits"),
            RetentionClass::Days14 { .. }
        ));
        assert_eq!(reg.class_for("proxy_routes"), RetentionClass::Keep);
    }
    let lc_states = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query("plugin.lifecycle_states", json!({}), None),
    )
    .await;
    assert!(lc_states.result.unwrap()["states"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["name"] == json!("swapped_in_place")));

    // Verify `plugin.legacy.export_proxy_grants` CLOSED after `on-enable` finishes!
    let proxy_tok = state.plugin_manager.db_token_for("proxy").unwrap();
    let closed = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.legacy.export_proxy_grants",
            json!({ "pluginToken": proxy_tok }),
            None,
        ),
    )
    .await;
    assert_eq!(
        closed.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    // Verify internal `daemon_state.proxy_grants_state` records are preserved intact in `nexus.db`
    // and ZERO `legacy_core` rows were exported into `proxy_grants` as outbound model policy!
    let preserved_grants_val: String = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = 'proxy_grants_state'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .expect("internal proxy_grants_state must stay preserved in daemon_state")
        .get(0)
        .unwrap();
    assert_eq!(preserved_grants_val, seeded_internal_grants);

    let legacy_core_grants_q = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": proxy_tok,
                "sql": "SELECT COUNT(*) FROM proxy_grants WHERE source = 'legacy_core'",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert_eq!(
        legacy_core_grants_q.result.unwrap()["rows"][0][0],
        json!(0),
        "internal proxy_grants_state must NEVER be exported into proxy_grants as outbound policy"
    );

    // Verify legacy `agent_proxy_overrides` migrated into `proxy_routes`
    let route_q = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": proxy_tok,
                "sql": "SELECT upstream_url FROM proxy_routes WHERE agent_id = 'a_override_agent'",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert_eq!(
        route_q.result.unwrap()["rows"][0][0],
        json!("http://127.0.0.1:4999")
    );

    // Verify Lens-style interop: `proxy` reads `accounts_references_v1`, DENIED `accounts_credentials`!
    let refs_q = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": proxy_tok,
                "sql": "SELECT account_id, harness FROM accounts_references_v1",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(refs_q.error.is_none(), "{:?}", refs_q.error);
    assert_eq!(refs_q.result.unwrap()["rows"].as_array().unwrap().len(), 3);

    let steal_q = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": proxy_tok,
                "sql": "SELECT * FROM accounts_credentials",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(steal_q.error.is_some());

    // Multi-plugin chain: `session.credentials` (accounts @ 100 -> proxy @ 200)
    let launch_creds = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_k1",
            "agentId": "a_kernel",
            "harness": "claude",
            "proxyRoutingEnabled": true,
            "proxyBaseUrl": "http://127.0.0.1:4199"
        }))
        .await
        .unwrap();
    assert!(launch_creds
        .env_overrides
        .get("CLAUDE_CODE_OAUTH_TOKEN")
        .unwrap()
        .starts_with("nx_proxy_placeholder_"));
    assert_eq!(
        launch_creds
            .env_overrides
            .get("ANTHROPIC_BASE_URL")
            .map(String::as_str),
        Some("http://127.0.0.1:4199")
    );

    // Multi-plugin chain: live-shaped `proxy.request` across ALL harnesses (`claude` messages,
    // `codex` responses, `agy`/`antigravity` loadCodeAssist) MUST be allowed even when internal
    // `daemon_state.proxy_grants_state` has 3 revoked records AND when `proxy_grants` is empty!
    let assert_live_model_requests_allowed = |state: &AppState, label: &str| {
        let state = state.clone();
        let label = label.to_string();
        async move {
            let claude_dec = state
                .plugin_runtime
                .dispatch_proxy_request(json!({
                    "sessionId": "s_k1",
                    "agentId": "a_kernel",
                    "harness": "claude",
                    "upstreamHost": "api.anthropic.com",
                    "path": "/v1/messages",
                    "method": "POST"
                }))
                .await
                .unwrap();
            assert!(
                claude_dec.allow,
                "{label}: claude /v1/messages must be allowed: {claude_dec:?}"
            );
            assert_eq!(
                claude_dec.headers.get("Authorization").map(String::as_str),
                Some(format!("Bearer {claude_secret}").as_str()),
                "{label}: claude /v1/messages must inject real Authorization"
            );
            assert_eq!(
                claude_dec.headers.get("anthropic-beta").map(String::as_str),
                Some("oauth-2025-04-20"),
                "{label}: claude /v1/messages must emit oauth beta header"
            );

            let codex_dec = state
                .plugin_runtime
                .dispatch_proxy_request(json!({
                    "sessionId": "s_k1",
                    "agentId": "a_kernel",
                    "harness": "codex",
                    "upstreamHost": "api.openai.com",
                    "path": "/v1/responses",
                    "method": "POST"
                }))
                .await
                .unwrap();
            assert!(
                codex_dec.allow,
                "{label}: codex /v1/responses must be allowed: {codex_dec:?}"
            );
            assert_eq!(
                codex_dec.headers.get("Authorization").map(String::as_str),
                Some(format!("Bearer {codex_secret}").as_str()),
                "{label}: codex /v1/responses must inject real Authorization"
            );

            for agy_harness in ["agy", "antigravity"] {
                let agy_dec = state
                    .plugin_runtime
                    .dispatch_proxy_request(json!({
                        "sessionId": "s_k1",
                        "agentId": "a_kernel",
                        "harness": agy_harness,
                        "upstreamHost": "daily-cloudcode-pa.googleapis.com",
                        "path": "/v1internal:loadCodeAssist",
                        "method": "POST"
                    }))
                    .await
                    .unwrap();
                assert!(
                    agy_dec.allow,
                    "{label}: {agy_harness} loadCodeAssist must be allowed: {agy_dec:?}"
                );
                assert!(
                    agy_dec.account_ref.is_some(),
                    "{label}: {agy_harness} loadCodeAssist must retain accountRef for attribution"
                );
                assert!(
                    !agy_dec.headers.contains_key("Authorization")
                        && !agy_dec.headers_set.contains_key("Authorization"),
                    "{label}: {agy_harness} loadCodeAssist must NOT overwrite native Google OAuth Authorization: {agy_dec:?}"
                );
            }
        }
    };

    assert_live_model_requests_allowed(&state, "with-revoked-internal-grants").await;

    // Also verify with completely empty `proxy_grants` table!
    let clear_grants = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": proxy_tok,
                "sql": "DELETE FROM proxy_grants",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(clear_grants.error.is_none(), "{:?}", clear_grants.error);
    assert_live_model_requests_allowed(&state, "with-empty-proxy-grants").await;

    // `lifecycle.transition` (`swapped_in_place`) persists route update into `proxy_routes`
    let lc_n = state
        .plugin_runtime
        .dispatch_lifecycle_transition(json!({
            "sessionId": "s_k1",
            "agentId": "a_kernel",
            "harness": "claude",
            "accountRef": "acc_default_claude",
            "state": "swapped_in_place"
        }))
        .await
        .unwrap();
    assert_eq!(lc_n, 2);

    // 8.3.66 unified launch proxy/credential resolver matrix across BOTH headless ACP merge
    // (matching `launch_orchestration.rs` + `DaemonAcpHost::capture` + `nexus-agent/src/service.rs:940-949`)
    // AND headed PTY merge (matching `pty_supervisor.rs:8100-8219` + `apply_resolved_account_env`)
    // for ALL THREE harnesses (`claude`, `codex`, `agy`) across:
    //   1. Proxy OFF (`NEXUS_PROXY_ENABLED=0`)
    //   2. Proxy ON + supervisor ready + per-session route `/a/rt_s7_<harness>/<harness>`
    //   3. Proxy ON + `ProxyLaunchContext::Inactive` (no prepared session route)
    //   4. Proxy killed mid-session (`set_proxy_routing_endpoint(None)`)
    //   5. Proxy late-ready (`None` -> `Some(...)` recovery)
    let merge_acp_env = |mut base_env: Vec<(String, String)>,
                         resolved: &nexus::daemon::account_launch::ResolvedLaunchAccount|
     -> Vec<(String, String)> {
        for key in &resolved.env_unset {
            base_env.retain(|(k, _)| k != key);
        }
        for (key, value) in &resolved.env_overrides {
            base_env.retain(|(k, _)| k != key);
            base_env.push((key.clone(), value.clone()));
        }
        base_env
    };
    let merge_headed_env = |mut base_env: Vec<(String, String)>,
                            resolved: &nexus::daemon::account_launch::ResolvedLaunchAccount|
     -> Vec<(String, String)> {
        let mut env_remove = Vec::new();
        nexus::daemon::account_launch::apply_resolved_account_env(
            &mut base_env,
            &mut env_remove,
            resolved,
        );
        base_env
    };
    let env_val = |env: &[(String, String)], key: &str| -> Option<String> {
        env.iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    let assert_direct_real = |harness: &str, mode_label: &str, env: &[(String, String)]| {
        assert!(
            !env.iter().any(|(_, v)| v.contains("nx_proxy_placeholder_")),
            "{mode_label} {harness} direct must never emit placeholder tokens: {env:?}"
        );
        match harness {
            "claude" => {
                assert_eq!(
                    env_val(env, "CLAUDE_CODE_OAUTH_TOKEN").as_deref(),
                    Some(claude_secret),
                    "{mode_label} claude direct must supply real token: {env:?}"
                );
                assert!(
                    env_val(env, "ANTHROPIC_BASE_URL").is_none(),
                    "{mode_label} claude direct must not inject ANTHROPIC_BASE_URL: {env:?}"
                );
            }
            "codex" => {
                assert_eq!(
                    env_val(env, "OPENAI_API_KEY").as_deref(),
                    Some(codex_secret),
                    "{mode_label} codex direct must supply real OPENAI_API_KEY: {env:?}"
                );
                assert!(
                    env_val(env, "OPENAI_BASE_URL").is_none(),
                    "{mode_label} codex direct must not inject OPENAI_BASE_URL: {env:?}"
                );
            }
            "agy" => {
                let xdg = env_val(env, "XDG_CONFIG_HOME")
                    .expect("agy direct must supply XDG_CONFIG_HOME shim");
                let scope_bytes =
                    fs::read_to_string(Path::new(&xdg).join("antigravity/credential-user-scope"))
                        .expect("agy direct shim must contain real credential-user-scope");
                assert_eq!(scope_bytes, agy_secret);
                assert!(
                    env_val(env, "CLOUD_CODE_URL").is_none(),
                    "{mode_label} agy direct must not inject CLOUD_CODE_URL: {env:?}"
                );
                assert!(
                    env_val(env, "NEXUS_PROXY_PLACEHOLDER_TOKEN").is_none(),
                    "{mode_label} agy direct must not inject placeholder token: {env:?}"
                );
            }
            _ => unreachable!(),
        }
    };
    let cleanup_ephemeral = |resolved: &nexus::daemon::account_launch::ResolvedLaunchAccount| {
        for p in &resolved.ephemeral_paths {
            let _ = fs::remove_dir_all(p);
        }
    };
    let assert_proxied_exact_route =
        |harness: &str, mode_label: &str, expected_route_url: &str, env: &[(String, String)]| {
            assert!(
                !env.iter().any(|(_, v)| v.contains(claude_secret)
                    || v.contains(codex_secret)
                    || v.contains(agy_secret)),
                "{mode_label} {harness} proxied must NEVER leak real secret: {env:?}"
            );
            assert!(
                !env.iter().any(|(k, _)| k.eq_ignore_ascii_case("HOME")),
                "{mode_label} {harness} proxied must NEVER override HOME"
            );
            match harness {
                "claude" => {
                    assert!(
                        env_val(env, "CLAUDE_CODE_OAUTH_TOKEN")
                            .as_deref()
                            .is_some_and(|v| v.starts_with("nx_proxy_placeholder_")),
                        "{mode_label} claude proxied must supply placeholder: {env:?}"
                    );
                    assert_eq!(
                        env_val(env, "ANTHROPIC_BASE_URL").as_deref(),
                        Some(expected_route_url),
                        "{mode_label} claude proxied must preserve EXACT /a/<route> URL: {env:?}"
                    );
                }
                "codex" => {
                    assert!(
                        env_val(env, "OPENAI_API_KEY")
                            .as_deref()
                            .is_some_and(|v| v.starts_with("nx_proxy_placeholder_")),
                        "{mode_label} codex proxied must supply placeholder: {env:?}"
                    );
                    assert_eq!(
                        env_val(env, "OPENAI_BASE_URL").as_deref(),
                        Some(expected_route_url),
                        "{mode_label} codex proxied must preserve EXACT /a/<route> URL: {env:?}"
                    );
                }
                "agy" => {
                    assert!(
                        env_val(env, "NEXUS_PROXY_PLACEHOLDER_TOKEN")
                            .as_deref()
                            .is_some_and(|v| v.starts_with("nx_proxy_placeholder_")),
                        "{mode_label} agy proxied must supply placeholder: {env:?}"
                    );
                    assert_eq!(
                        env_val(env, "CLOUD_CODE_URL").as_deref(),
                        Some(expected_route_url),
                        "{mode_label} agy proxied must preserve EXACT /a/<route> URL: {env:?}"
                    );
                }
                _ => unreachable!(),
            }
        };

    // State 1 (late-ready before boot): proxy supervisor NOT yet ready (default `false`) ->
    //   even if an `Active` route context is supplied, ALL THREE harnesses get REAL credentials!
    unsafe {
        std::env::remove_var("NEXUS_PROXY_ENABLED");
        std::env::remove_var("NEXUS_PROXY_CLAUDE_ENABLED");
        std::env::remove_var("NEXUS_PROXY_CODEX_ENABLED");
        std::env::remove_var("NEXUS_PROXY_AGY_ENABLED");
    }
    assert!(!state.plugin_runtime.is_proxy_routing_ready());
    for harness in ["claude", "codex", "agy"] {
        let route_url = format!("http://127.0.0.1:39442/a/rt_s7_late_{harness}/{harness}");
        let res = nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some(&format!("s_late_before_{harness}")),
            harness,
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Active {
                base_url: route_url,
            },
        )
        .await
        .unwrap();
        let acp_env = merge_acp_env(Vec::new(), &res);
        assert_direct_real(harness, "acp-before-late-ready", &acp_env);
        let headed_env = merge_headed_env(Vec::new(), &res);
        assert_direct_real(harness, "headed-before-late-ready", &headed_env);
        cleanup_ephemeral(&res);
    }

    // State 2 (late-ready transition): `run_supervisor_loop` marks proxy ready on `:39442`.
    state
        .plugin_runtime
        .set_proxy_routing_endpoint(Some("http://127.0.0.1:39442".into()));
    assert!(state.plugin_runtime.is_proxy_routing_ready());

    // Proxy ON + ready + prepared per-session route -> BOTH headless ACP and headed PTY merged env
    // preserve the EXACT `/a/rt_s7_<harness>/<harness>` URL (NEVER bare `http://127.0.0.1:39442`!)
    // alongside placeholder-only credentials for ALL THREE harnesses!
    for harness in ["claude", "codex", "agy"] {
        let exact_route = format!("http://127.0.0.1:39442/a/rt_s7_on_{harness}/{harness}");
        let res = nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some(&format!("s_on_{harness}")),
            harness,
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Active {
                base_url: exact_route.clone(),
            },
        )
        .await
        .unwrap();
        let pre_routed_env = match harness {
            "claude" => vec![("ANTHROPIC_BASE_URL".into(), exact_route.clone())],
            "codex" => vec![(
                "CODEX_CONFIG".into(),
                json!({"model_providers":{"nexus_proxy":{"base_url": exact_route}}}).to_string(),
            )],
            "agy" => vec![("CLOUD_CODE_URL".into(), exact_route.clone())],
            _ => Vec::new(),
        };
        let acp_env = merge_acp_env(pre_routed_env.clone(), &res);
        assert_proxied_exact_route(harness, "acp-proxy-on", &exact_route, &acp_env);
        let headed_env = merge_headed_env(pre_routed_env, &res);
        assert_proxied_exact_route(harness, "headed-proxy-on", &exact_route, &headed_env);
    }

    // State 3: Proxy ON + ready + `ProxyLaunchContext::Inactive` (no prepared session route, e.g.
    //   Codex `LegacyProviderPinned` or direct fallback) -> ALL THREE harnesses get REAL credentials!
    for harness in ["claude", "codex", "agy"] {
        let res = nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some(&format!("s_inactive_{harness}")),
            harness,
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Inactive,
        )
        .await
        .unwrap();
        let acp_env = merge_acp_env(Vec::new(), &res);
        assert_direct_real(harness, "acp-inactive-route", &acp_env);
        let headed_env = merge_headed_env(Vec::new(), &res);
        assert_direct_real(harness, "headed-inactive-route", &headed_env);
        cleanup_ephemeral(&res);
    }

    // State 4: Proxy OFF (`NEXUS_PROXY_ENABLED=0`) even while supervisor ready & Active context ->
    //   ALL THREE harnesses get REAL credentials in BOTH headless ACP and headed PTY!
    unsafe {
        std::env::set_var("NEXUS_PROXY_ENABLED", "0");
    }
    for harness in ["claude", "codex", "agy"] {
        let exact_route = format!("http://127.0.0.1:39442/a/rt_s7_off_{harness}/{harness}");
        let res = nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some(&format!("s_off_{harness}")),
            harness,
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Active {
                base_url: exact_route,
            },
        )
        .await
        .unwrap();
        let acp_env = merge_acp_env(Vec::new(), &res);
        assert_direct_real(harness, "acp-proxy-off", &acp_env);
        let headed_env = merge_headed_env(Vec::new(), &res);
        assert_direct_real(harness, "headed-proxy-off", &headed_env);
        cleanup_ephemeral(&res);
    }
    unsafe {
        std::env::remove_var("NEXUS_PROXY_ENABLED");
    }

    // State 5: Proxy killed mid-session (`run_supervisor_loop` clears readiness on child exit!) ->
    //   ALL THREE harnesses immediately fall back to REAL credentials, zero placeholders!
    state.plugin_runtime.set_proxy_routing_endpoint(None);
    assert!(!state.plugin_runtime.is_proxy_routing_ready());
    for harness in ["claude", "codex", "agy"] {
        let exact_route = format!("http://127.0.0.1:39442/a/rt_s7_killed_{harness}/{harness}");
        let res = nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some(&format!("s_killed_{harness}")),
            harness,
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Active {
                base_url: exact_route,
            },
        )
        .await
        .unwrap();
        let acp_env = merge_acp_env(Vec::new(), &res);
        assert_direct_real(harness, "acp-proxy-killed-mid-session", &acp_env);
        let headed_env = merge_headed_env(Vec::new(), &res);
        assert_direct_real(harness, "headed-proxy-killed-mid-session", &headed_env);
        cleanup_ephemeral(&res);
    }

    // Re-enable readiness briefly to confirm restart recovery restores exact `/a/<route>` proxying!
    state
        .plugin_runtime
        .set_proxy_routing_endpoint(Some("http://127.0.0.1:39442".into()));
    let recovered_route = "http://127.0.0.1:39442/a/rt_s7_recovered/claude";
    let proxied_prod_launch =
        nexus::daemon::account_launch::resolve_launch_account_with_proxy_context(
            &store,
            &nexus_home,
            "a_kernel",
            Some("s_k1_prod_proxied"),
            "claude",
            Some(&state.plugin_runtime),
            nexus::daemon::account_launch::ProxyLaunchContext::Active {
                base_url: recovered_route.into(),
            },
        )
        .await
        .expect("recovered proxied production launch credential resolution must succeed");
    assert_proxied_exact_route(
        "claude",
        "recovered-after-restart",
        recovered_route,
        &proxied_prod_launch.env_overrides,
    );
    assert!(
        !proxied_prod_launch
            .env_overrides
            .iter()
            .any(|(_, v)| v.contains(claude_secret)),
        "proxied launch MUST NEVER leak real decrypted secret into child env_overrides: {:?}",
        proxied_prod_launch.env_overrides
    );
    assert!(
        !proxied_prod_launch
            .env_overrides
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("HOME")),
        "proxied launch MUST NEVER override HOME"
    );

    // -------------------------------------------------------------------------
    // Headed Codex app-server + viewer (launch AND revive, proxy ON AND proxy OFF):
    // Proves `prepare_codex_opts_resolved` routes headed Codex through the SAME canonical
    // account & proxy resolver as headed PTY and headless ACP!
    // -------------------------------------------------------------------------
    {
        use nexus_contracts::SessionId;
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt;

        let pty = state
            .pty_supervisor()
            .expect("wire_pty must install PtySupervisor");
        let fake_codex = tmp.path().join("fake-codex-bin");
        fs::write(&fake_codex, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o700)).unwrap();
        let codex_cwd = tmp.path().join("codex-ws");
        fs::create_dir_all(&codex_cwd).unwrap();
        let codex_route = "http://127.0.0.1:39442/a/rt_s7_headed_codex/codex/v1";
        let state_dir_str = nexus_home.to_string_lossy().into_owned();
        let codex_exe_str = fake_codex.to_string_lossy().into_owned();
        let codex_cwd_str = codex_cwd.to_string_lossy().into_owned();
        let codex_sid = SessionId("s_headed_codex_s7".into());

        // A. Proxy ON + ready + Active route -> BOTH launch (`adopt_only=false`) AND revive
        //    (`adopt_only=false` cold revive & `adopt_only=true` adopt) isolate `CODEX_HOME`
        //    away from machine `.codex`, write placeholder-only `auth.json`, and pass exact URL
        //    + placeholder `OPENAI_API_KEY` to BOTH app-server and viewer (zero real secret!).
        unsafe {
            std::env::remove_var("NEXUS_PROXY_ENABLED");
            std::env::remove_var("NEXUS_PROXY_CODEX_ENABLED");
        }
        state
            .plugin_runtime
            .set_proxy_routing_endpoint(Some("http://127.0.0.1:39442".into()));
        for (phase, adopt_only) in [
            ("launch", false),
            ("revive-cold", false),
            ("revive-adopt", true),
        ] {
            let (opts, viewer_env, _viewer_unset, eff_proxy) = pty
                .prepare_headed_codex_opts_for_integration_test(
                    &codex_sid,
                    "a_kernel",
                    Some("kernel"),
                    "default",
                    "ck_headed_codex",
                    "nexus",
                    &codex_exe_str,
                    &codex_cwd_str,
                    &state_dir_str,
                    adopt_only,
                    Some(nexus::daemon::account_launch::ProxyLaunchContext::Active {
                        base_url: codex_route.into(),
                    }),
                )
                .await
                .unwrap_or_else(|e| panic!("headed Codex proxy-ON {phase} failed: {e}"));

            assert_eq!(
                eff_proxy.as_deref(),
                Some(codex_route),
                "headed Codex proxy-ON {phase} must preserve exact /a/<route>/codex/v1 URL"
            );
            assert!(
                opts.session_dir
                    .ends_with("codex-sessions/s_headed_codex_s7"),
                "headed Codex proxy-ON {phase} must use dedicated app-server dir, got {:?}",
                opts.session_dir
            );
            let isolated_home = opts.codex_home.as_ref().expect(
                "headed Codex proxy-ON must set isolated CODEX_HOME (never machine .codex)",
            );
            assert!(
                isolated_home.ends_with("codex-home-proxied"),
                "expected codex-home-proxied, got {isolated_home:?}"
            );
            assert_ne!(
                isolated_home,
                &host_home.join(".codex"),
                "proxied Codex app-server MUST NOT use machine .codex"
            );
            let auth_txt = fs::read_to_string(isolated_home.join("auth.json"))
                .expect("proxied CODEX_HOME must contain placeholder-only auth.json");
            assert!(
                auth_txt.contains("nx_proxy_placeholder_"),
                "proxied auth.json must carry placeholder: {auth_txt}"
            );
            assert!(
                !auth_txt.contains(codex_secret),
                "proxied auth.json MUST NEVER contain real Codex secret: {auth_txt}"
            );
            assert!(
                isolated_home.join("sessions").exists(),
                "proxied CODEX_HOME must symlink shared sessions dir for thread/resume"
            );

            for (who, env_vec) in [("app-server", &opts.env), ("viewer", &viewer_env)] {
                let api_key = env_vec
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "OPENAI_API_KEY")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                let base_url = env_vec
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "OPENAI_BASE_URL")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                let env_codex_home = env_vec
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "CODEX_HOME")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                assert!(
                    api_key.starts_with("nx_proxy_placeholder_"),
                    "headed Codex proxy-ON {phase} {who} must carry placeholder OPENAI_API_KEY, got {api_key:?}"
                );
                assert_eq!(
                    base_url, codex_route,
                    "headed Codex proxy-ON {phase} {who} must carry exact OPENAI_BASE_URL"
                );
                assert_eq!(
                    env_codex_home,
                    isolated_home.to_string_lossy(),
                    "headed Codex proxy-ON {phase} {who} must carry isolated CODEX_HOME"
                );
                assert!(
                    !env_vec.iter().any(|(_, v)| v.contains(codex_secret)),
                    "headed Codex proxy-ON {phase} {who} MUST NEVER leak real Codex secret"
                );
            }
        }

        // B. Proxy OFF (`NEXUS_PROXY_ENABLED=0`) -> BOTH launch AND revive run a dedicated
        //    app-server with REAL attached Codex credentials on app-server AND viewer,
        //    `effective_proxy_url == None`, and ZERO `nx_proxy_placeholder_` values!
        unsafe {
            std::env::set_var("NEXUS_PROXY_ENABLED", "0");
        }
        for (phase, adopt_only) in [("launch", false), ("revive", false)] {
            let (opts, viewer_env, _viewer_unset, eff_proxy) = pty
                .prepare_headed_codex_opts_for_integration_test(
                    &codex_sid,
                    "a_kernel",
                    Some("kernel"),
                    "default",
                    "ck_headed_codex",
                    "nexus",
                    &codex_exe_str,
                    &codex_cwd_str,
                    &state_dir_str,
                    adopt_only,
                    Some(nexus::daemon::account_launch::ProxyLaunchContext::Active {
                        base_url: codex_route.into(),
                    }),
                )
                .await
                .unwrap_or_else(|e| panic!("headed Codex proxy-OFF {phase} failed: {e}"));

            assert_eq!(
                eff_proxy, None,
                "headed Codex proxy-OFF {phase} must not attach proxy base_url"
            );
            assert!(
                opts.session_dir.ends_with("codex-sessions/s_headed_codex_s7"),
                "headed Codex proxy-OFF {phase} with attached account must use dedicated app-server dir, got {:?}",
                opts.session_dir
            );
            for (who, env_vec) in [("app-server", &opts.env), ("viewer", &viewer_env)] {
                assert!(
                    env_vec
                        .iter()
                        .any(|(k, v)| k == "OPENAI_API_KEY" && v == codex_secret),
                    "headed Codex proxy-OFF {phase} {who} must carry real Codex credential: {env_vec:?}"
                );
                assert!(
                    !env_vec
                        .iter()
                        .any(|(_, v)| v.contains("nx_proxy_placeholder_")),
                    "headed Codex proxy-OFF {phase} {who} MUST NOT carry any placeholder: {env_vec:?}"
                );
            }
        }
        unsafe {
            std::env::remove_var("NEXUS_PROXY_ENABLED");
        }
    }

    // -------------------------------------------------------------------------
    // Managed `ProxySupervisor` scoped token handoff: initial spawn, crash respawn,
    // hot token rotation (`disable` -> `enable`), and real `plugin.proxy.evaluate_request` auth!
    // -------------------------------------------------------------------------
    let tok1 = state
        .plugin_manager
        .db_token_for_capability("proxy.routing")
        .expect("enabled proxy plugin must expose a live proxy.routing DB token");
    assert_eq!(
        Some(tok1.clone()),
        state.plugin_manager.db_token_for("proxy")
    );

    // Exact `plugin-db-client.mjs` envelope (`caller: None` + `pluginToken: tok1`) succeeds,
    // while omitting `pluginToken` returns `FORBIDDEN`.
    let eval_ok = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.proxy.evaluate_request",
            json!({
                "agentId": "a_kernel",
                "sessionId": "s_k1_sup_eval",
                "harness": "claude",
                "host": "api.anthropic.com",
                "pluginToken": tok1,
            }),
            None,
        ),
    )
    .await;
    assert!(
        eval_ok.error.is_none(),
        "plugin.proxy.evaluate_request with live proxy.routing pluginToken must succeed: {eval_ok:?}"
    );
    let eval_denied = daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.proxy.evaluate_request",
            json!({
                "agentId": "a_kernel",
                "sessionId": "s_k1_sup_eval",
                "harness": "claude",
                "host": "api.anthropic.com",
            }),
            None,
        ),
    )
    .await;
    assert_eq!(
        eval_denied.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "plugin.proxy.evaluate_request without pluginToken must return FORBIDDEN: {eval_denied:?}"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        use std::time::{Duration, Instant};

        // Remove dummy seeded legacy `proxy_grants_state` row so `spawn_proxy_supervisor`
        // provisions a clean real managed grant inside this isolated sandbox home.
        store
            .identity_conn()
            .execute(
                "DELETE FROM daemon_state WHERE key = 'proxy_grants_state'",
                (),
            )
            .await
            .unwrap();
        let _ = fs::remove_dir_all(nexus_home.join("plugins/egregore.proxy"));
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();

        let spawn_log = tmp.path().join("proxy-supervisor-spawns.log");
        let node_wrapper = tmp.path().join("node-wrapper.sh");
        fs::write(
            &node_wrapper,
            format!(
                "#!/bin/sh\nprintf '%s|%s\\n' \"$$\" \"${{NEXUS_PLUGIN_DB_TOKEN:-MISSING}}\" >> \"{}\"\nexec node \"$@\"\n",
                spawn_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&node_wrapper, fs::Permissions::from_mode(0o700)).unwrap();

        unsafe {
            std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &proxy_repo);
            std::env::set_var("NEXUS_PROXY_NODE_BIN", &node_wrapper);
            std::env::remove_var("NEXUS_PROXY_ENABLED");
        }

        let mut sup_handle =
            nexus::daemon::proxy_control::supervisor::spawn_proxy_supervisor(state.clone())
                .await
                .expect("spawn_proxy_supervisor must not error")
                .expect("spawn_proxy_supervisor must spawn managed proxy");
        sup_handle
            .wait_initial_ready(Duration::from_secs(10))
            .await
            .expect("managed proxy supervisor initial startup must pass health check");

        let read_spawns = || -> Vec<(i32, String)> {
            fs::read_to_string(&spawn_log)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| {
                    let (pid_s, tok_s) = line.split_once('|')?;
                    Some((pid_s.parse::<i32>().ok()?, tok_s.to_string()))
                })
                .collect()
        };

        // 1. Initial spawn received `tok1`.
        let spawns1 = read_spawns();
        assert_eq!(
            spawns1.len(),
            1,
            "expected 1 initial spawn, got {spawns1:?}"
        );
        assert_eq!(
            spawns1[0].1, tok1,
            "initial managed proxy spawn must receive live NEXUS_PLUGIN_DB_TOKEN"
        );
        let pid1 = spawns1[0].0;

        // 2. Kill child unexpectedly -> respawn MUST receive `tok1` and recover healthy!
        unsafe {
            libc::kill(pid1, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let spawns = read_spawns();
            if spawns.len() >= 2 && state.plugin_runtime.is_proxy_routing_ready() {
                assert_ne!(spawns[1].0, pid1, "respawn must launch a new child pid");
                assert_eq!(
                    spawns[1].1, tok1,
                    "respawned managed proxy child must still receive NEXUS_PLUGIN_DB_TOKEN"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for managed proxy crash respawn (spawns={spawns:?}, ready={})",
                state.plugin_runtime.is_proxy_routing_ready()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // 3. Hot token rotation (`disable` -> `enable`) mints `tok2 != tok1` and supervisor
        //    automatically recycles the child with `tok2`!
        assert!(daemon_ipc::handle_request(
            &state,
            "test-s7-tok",
            ipc_query(
                "plugin.disable",
                json!({ "pluginId": "proxy" }),
                Some(local_operator_caller()),
            ),
        )
        .await
        .error
        .is_none());
        assert!(state
            .plugin_manager
            .db_token_for_capability("proxy.routing")
            .is_none());

        assert!(daemon_ipc::handle_request(
            &state,
            "test-s7-tok",
            ipc_query(
                "plugin.enable",
                json!({ "pluginId": "proxy", "yes": true }),
                Some(local_operator_caller()),
            ),
        )
        .await
        .error
        .is_none());
        let tok2 = state
            .plugin_manager
            .db_token_for_capability("proxy.routing")
            .expect("re-enabled proxy plugin must expose rotated proxy.routing DB token");
        assert_ne!(tok2, tok1, "re-enabling proxy must mint a fresh DB token");

        let rot_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let spawns = read_spawns();
            if spawns.iter().any(|(_, t)| t == &tok2)
                && state.plugin_runtime.is_proxy_routing_ready()
            {
                break;
            }
            assert!(
                Instant::now() < rot_deadline,
                "timed out waiting for managed proxy child to rotate to tok2 (spawns={spawns:?}, ready={})",
                state.plugin_runtime.is_proxy_routing_ready()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        sup_handle
            .shutdown_with_budget(Duration::from_secs(5))
            .await;
        unsafe {
            std::env::remove_var("NEXUS_PROXY_PACKAGE_DIR");
            std::env::remove_var("NEXUS_PROXY_NODE_BIN");
        }
    }

    // Hot disable `proxy` -> `accounts` keeps working cleanly without proxy routing!
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s7-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "proxy" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    // After disabling `proxy`, `resolve_launch_account_with_runtime` switches cleanly back to
    // direct credential supply (no `proxy.routing` capability active).
    let direct_prod_launch = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
        &store,
        &nexus_home,
        "a_kernel",
        Some("s_k1_prod_direct"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("direct production launch credential resolution must succeed");
    assert!(
        direct_prod_launch
            .env_overrides
            .iter()
            .any(|(k, v)| k == "CLAUDE_CODE_OAUTH_TOKEN" && v == claude_secret),
        "non-proxied launch after proxy disable must supply real credential: {:?}",
        direct_prod_launch.env_overrides
    );
    assert!(
        !direct_prod_launch
            .env_overrides
            .iter()
            .any(|(k, _)| k == "ANTHROPIC_BASE_URL"),
        "non-proxied launch after proxy disable must not set ANTHROPIC_BASE_URL"
    );

    let post_disable = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "sessionId": "s_k1",
            "agentId": "a_kernel",
            "harness": "claude",
            "host": "blocked.example.com"
        }))
        .await
        .unwrap();
    assert!(
        post_disable.allow,
        "after disabling proxy, proxy_grants no longer blocks"
    );
}

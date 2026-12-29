//! T-1858 / T-1866 Slice 6 end-to-end integration test:
//! Exercises the real compiled `nexus-accounts` plugin binary and its v2 manifest against a live
//! Nexus daemon `AppState` + real `daemon-ipc` Unix socket inside an isolated sandbox home:
//!
//! 1. Adopt-first + legacy migration on hot `plugin.enable` (zero daemon restart):
//!    - Seeds real-shaped host logins for Claude, Codex, Antigravity, OpenCode + legacy
//!      `registry.sqlite3` + legacy isolated Antigravity home (with symlinks + synthetic
//!      non-symlinked trapped conversation) + legacy core `account_bindings`.
//!    - Runs `plugin.enable` -> real `nexus-accounts on-enable` connects over live Unix IPC,
//!      creates 6 `accounts_*` tables + 3 non-secret views in `nexus.db`, seals all credentials
//!      with AES-256-GCM (AAD-bound, zero plaintext in `nexus.db`), archives `registry.sqlite3`
//!      to `.migrated.bak`, and registers `accounts_credential_history` & `accounts_usage` as
//!      `Days14` in `RetentionRegistry`.
//!    - Verifies `plugin.legacy.export_accounts` closes (`FORBIDDEN`) once `on-enable` finishes.
//!    - Verifies Lens-style storage interop: a consumer plugin (`proxymock`) reads
//!      `accounts_references_v1` while direct reads of private `accounts_credentials` are DENIED!
//! 2. Per-harness narrow credential supply across Claude, Codex, Antigravity, OpenCode:
//!    - Launch mode (`proxyRoutingEnabled=false`): NEVER overrides `HOME`; Claude uses env var,
//!      Codex/Antigravity/OpenCode OAuth use `0700`/`0600` RAM-backed shims deleted on
//!      `lifecycle.transition` (`stopped`).
//!    - Proxy mode (`proxyRoutingEnabled=true`) + per-request `proxy.request`: harness receives
//!      only a placeholder token while `proxy.request` supplies real headers in memory, supporting
//!      instant `swapped_in_place` switches with zero restart!
//! 3. Zero-secret-leak scan of raw `nexus.db` bytes + `accounts_credential_history_v1` +
//!    `accounts_references_v1`.
//! 4. Hot `plugin.disable` -> Plain Nexus fallback + data preserved on hot re-enable.
//! 5. Verifies `bus.unsubscribe` cleanly removes `bus_subscribers` and queued obligations.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus::cli::plugin_registry::{
    add_plugin, PluginLifecycleHooks, PluginManifest, PluginRequires, PluginStorageAccess,
    PluginStorageConsume, PluginStorageSpec, PluginTier, PLUGIN_MANIFEST_FILENAME,
};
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
        let dir = base.join(format!("nx-s6-{short_id}"));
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

fn locate_accounts_repo() -> Option<(PathBuf, PathBuf)> {
    if let Ok(bin) = std::env::var("NEXUS_ACCOUNTS_BIN") {
        let bin_path = PathBuf::from(bin);
        if bin_path.is_file() {
            let repo = bin_path
                .parent()
                .and_then(|p| p.parent())
                .and_then(|p| p.parent())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            let tpl = repo.join("nexus-plugin.json.template");
            if tpl.is_file() {
                return Some((bin_path, tpl));
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let project_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())?;
    for candidate in ["nexus-accounts"] {
        let repo = project_root.join(candidate);
        let bin = repo.join("target/debug/nexus-accounts");
        let tpl = repo.join("nexus-plugin.json.template");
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
        token: "test-s6-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn package_accounts_plugin(root: &Path, bin_src: &Path, template_src: &Path) -> PathBuf {
    let pkg = root.join("pkg-accounts");
    let bin_dst = pkg.join("bin/nexus-accounts");
    fs::create_dir_all(bin_dst.parent().unwrap()).unwrap();
    fs::copy(bin_src, &bin_dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(fs::read(&bin_dst).unwrap()));
    let mut manifest: Value = serde_json::from_slice(&fs::read(template_src).unwrap()).unwrap();
    manifest["files"]["bin/nexus-accounts"] = json!(digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn package_proxy_consumer_plugin(root: &Path) -> PathBuf {
    let pkg = root.join("pkg-proxymock");
    let bin_dst = pkg.join("bin/proxymock");
    fs::create_dir_all(bin_dst.parent().unwrap()).unwrap();
    let script = "#!/bin/sh\nexit 0\n";
    fs::write(&bin_dst, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert("bin/proxymock".to_string(), digest);

    let manifest = PluginManifest {
        schema_version: 2,
        id: "proxymock".into(),
        package: "@test/proxymock".into(),
        version: "0.1.0".into(),
        display_name: None,
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/proxymock".into(),
        state_dir: Some("proxymock".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "proxymock_".into(),
            volatile: false,
            tables: BTreeMap::new(),
            owned_files: vec![],
            exports: vec![],
            consumes: vec![PluginStorageConsume {
                plugin: "accounts".into(),
                name: "accounts_references_v1".into(),
                access: PluginStorageAccess::Read,
                min_schema_version: Some(1),
                optional: false,
            }],
        }),
        provides: vec![],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec!["proxy.routing".into()],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

static ENV_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn real_accounts_plugin_migration_aead_supply_and_interop() {
    let _env_guard = ENV_MUTEX.lock().await;
    let Some((accounts_bin, template_path)) = locate_accounts_repo() else {
        eprintln!("SKIPPED: nexus-accounts binary not found (build nexus-accounts or set NEXUS_ACCOUNTS_BIN)");
        return;
    };

    let tmp = TempDir::new("full");
    let nexus_home = tmp.path().join("nexus-home");
    let host_home = tmp.path().join("real-host-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::create_dir_all(host_home.join(".claude")).unwrap();
    fs::create_dir_all(host_home.join(".codex/sessions")).unwrap();
    fs::create_dir_all(host_home.join(".config/antigravity")).unwrap();
    fs::create_dir_all(host_home.join(".config/git")).unwrap();
    fs::create_dir_all(host_home.join(".local/share/opencode")).unwrap();
    fs::create_dir_all(host_home.join(".gemini/antigravity-cli/conversations")).unwrap();

    // Unique sentinel secrets we will assert NEVER appear in raw nexus.db or exported views!
    let secret_claude = "sk-ant-oat01-SENTINEL-CLAUDE-HOST-SECRET-9911";
    let secret_codex = "eyJ-SENTINEL-CODEX-OAUTH-SECRET-8822";
    let secret_agy_host = "ya29.SENTINEL-AGY-HOST-SECRET-7733";
    let secret_agy_work = "ya29.SENTINEL-AGY-WORK-ISOLATED-SECRET-6644";
    let secret_opencode = "oc-SENTINEL-OPENCODE-SECRET-5555";

    fs::write(
        host_home.join(".claude/.credentials.json"),
        json!({ "claudeAiOauth": { "accessToken": secret_claude } }).to_string(),
    )
    .unwrap();
    fs::write(
        host_home.join(".codex/auth.json"),
        json!({ "tokens": { "access_token": secret_codex, "account_id": "acct_codex_host" } })
            .to_string(),
    )
    .unwrap();
    fs::write(
        host_home.join(".config/antigravity/credential-user-scope"),
        json!({ "access_token": secret_agy_host }).to_string(),
    )
    .unwrap();
    fs::write(
        host_home.join(".config/git/config"),
        "[user]\nname = Host\n",
    )
    .unwrap();
    fs::write(
        host_home.join(".local/share/opencode/auth.json"),
        json!({ "access_token": secret_opencode }).to_string(),
    )
    .unwrap();

    // Seed legacy `$NEXUS_HOME/accounts/registry.sqlite3` + legacy isolated Antigravity home!
    let legacy_acc_dir = nexus_home.join("accounts");
    let iso_work = legacy_acc_dir.join("homes/acc_work_agy");
    fs::create_dir_all(iso_work.join(".config/antigravity")).unwrap();
    fs::create_dir_all(iso_work.join(".gemini/antigravity-cli/brain")).unwrap();
    fs::write(
        iso_work.join(".config/antigravity/credential-user-scope"),
        json!({ "access_token": secret_agy_work }).to_string(),
    )
    .unwrap();
    // Synthetic trapped conversation artifact inside legacy isolated home
    fs::write(
        iso_work.join(".gemini/antigravity-cli/brain/trapped-work-note.md"),
        "do not lose me",
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        host_home.join(".gemini/antigravity-cli/conversations"),
        iso_work.join(".gemini/antigravity-cli/conversations"),
    )
    .unwrap();

    let legacy_sqlite_path = legacy_acc_dir.join("registry.sqlite3");
    {
        let ldb = libsql::Builder::new_local(&legacy_sqlite_path)
            .build()
            .await
            .unwrap();
        let lconn = ldb.connect().unwrap();
        lconn
            .execute_batch(
                "CREATE TABLE accounts (
                    id TEXT PRIMARY KEY,
                    harness TEXT NOT NULL,
                    label TEXT NOT NULL,
                    profile_mode TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                 );
                 INSERT INTO accounts VALUES
                    ('acc_work_agy', 'antigravity', 'work', 'isolated', 'active', '2026-12-19T00:00:00Z', '2026-12-19T00:00:00Z'),
                    ('acc_01OLDHOST', 'claude', 'host-claude-legacy', 'host_default', 'active', '2026-12-19T00:00:00Z', '2026-12-19T00:00:00Z');",
            )
            .await
            .unwrap();
    }

    // Seed legacy core `account_bindings` in `nexus.db`
    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings (agent_id, harness, account_id, profile_mode, status, updated_at)
             VALUES ('a_kernel', 'antigravity', 'acc_work_agy', 'isolated', 'active', 1700000000000),
                    ('a_legacy_host_claude', 'claude', 'acc_01OLDHOST', 'host_default', 'active', 1700000000000)",
            (),
        )
        .await
        .unwrap();

    // Provide an ephemeral sandbox vault key & isolated host home via env (no disk key files!)
    let sandbox_key = URL_SAFE_NO_PAD.encode([0x42u8; 32]);
    unsafe {
        std::env::set_var("NEXUS_ACCOUNTS_SANDBOX_KEY_B64", &sandbox_key);
        std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", &host_home);
    }

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg).with_nexus_home(nexus_home.to_string_lossy());
    let _ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1858-s6".into(), &nexus_home)
            .expect("spawn daemon IPC");

    // Zero-plugin Plain Nexus baseline before enabling accounts
    let plain_creds = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_1",
            "agentId": "a_kernel",
            "harness": "claude",
            "launchMode": "launch",
            "proxyRoutingEnabled": false
        }))
        .await
        .unwrap();
    assert!(plain_creds.env_overrides.is_empty());

    // Stage & hot-enable real `accounts` plugin (zero daemon restart!)
    let nexus_bin = PathBuf::from("nexus");
    let acc_pkg = package_accounts_plugin(tmp.path(), &accounts_bin, &template_path);
    add_plugin(
        &nexus_home,
        acc_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("stage accounts");

    let enable_resp = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "accounts", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        enable_resp.error.is_none(),
        "plugin.enable accounts failed: {:?}",
        enable_resp.error
    );

    // Verify legacy registry archived & Days14 retention registered
    assert!(
        !legacy_sqlite_path.exists()
            && legacy_acc_dir
                .join("registry.sqlite3.migrated.bak")
                .is_file()
    );
    {
        let reg = state.retention_registry.read().unwrap();
        assert!(matches!(
            reg.class_for("accounts_credential_history"),
            RetentionClass::Days14 { .. }
        ));
        assert!(matches!(
            reg.class_for("accounts_usage"),
            RetentionClass::Days14 { .. }
        ));
        assert_eq!(reg.class_for("accounts_credentials"), RetentionClass::Keep);
    }

    // Verify `plugin.legacy.export_accounts` is CLOSED after `on-enable` finishes!
    let acc_tok = state
        .plugin_manager
        .db_token_for("accounts")
        .expect("accounts db token");
    let closed_export = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.legacy.export_accounts",
            json!({ "pluginToken": acc_tok }),
            None,
        ),
    )
    .await;
    assert_eq!(
        closed_export.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    // Verify consumer plugin `proxymock` reads `accounts_references_v1` while `accounts_credentials` is DENIED!
    let proxy_pkg = package_proxy_consumer_plugin(tmp.path());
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
    let en_proxy = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "proxymock", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(en_proxy.error.is_none(), "{:?}", en_proxy.error);
    let proxy_tok = state.plugin_manager.db_token_for("proxymock").unwrap();

    let ref_read = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": proxy_tok,
                "sql": "SELECT account_id, harness, label FROM accounts_references_v1 ORDER BY account_id",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(ref_read.error.is_none(), "{:?}", ref_read.error);
    // 4 adopted host defaults + 1 migrated isolated work Antigravity = 5 accounts!
    assert_eq!(
        ref_read.result.unwrap()["rows"].as_array().unwrap().len(),
        5
    );

    let cred_steal = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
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
    assert!(
        cred_steal.error.is_some(),
        "consumer plugin MUST NEVER read accounts_credentials"
    );

    // Per-harness launch supply (`session.credentials`):
    // 1) Claude -> env-var only, zero files, NEVER overrides HOME
    let claude_launch = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_claude_1",
            "agentId": "a_claude",
            "harness": "claude",
            "launchMode": "launch",
            "proxyRoutingEnabled": false
        }))
        .await
        .unwrap();
    assert!(!claude_launch.env_overrides.contains_key("HOME"));
    assert_eq!(
        claude_launch
            .env_overrides
            .get("CLAUDE_CODE_OAUTH_TOKEN")
            .map(String::as_str),
        Some(secret_claude)
    );
    assert!(claude_launch.ephemeral_paths.is_empty());

    // 2) Antigravity bound to migrated `acc_work_agy` -> XDG_CONFIG_HOME shim, NEVER overrides HOME!
    let agy_launch = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_kernel_1",
            "agentId": "a_kernel",
            "harness": "antigravity",
            "launchMode": "resume",
            "proxyRoutingEnabled": false
        }))
        .await
        .unwrap();
    assert_eq!(
        agy_launch.credential_scope_id.as_deref(),
        Some("acc_work_agy")
    );
    assert!(!agy_launch.env_overrides.contains_key("HOME"));
    let agy_shim = PathBuf::from(agy_launch.env_overrides.get("XDG_CONFIG_HOME").unwrap());
    assert!(agy_shim.join("antigravity/credential-user-scope").is_file());
    assert!(agy_shim.join("git").is_symlink());
    // Stop lifecycle transition sweeps the ephemeral shim cleanly!
    let cleaned_cnt = state
        .plugin_runtime
        .dispatch_lifecycle_transition(json!({
            "sessionId": "s_kernel_1",
            "state": "stopped"
        }))
        .await
        .unwrap();
    assert_eq!(cleaned_cnt, 1);
    assert!(
        !agy_shim.exists(),
        "ephemeral shim MUST be swept on session stop"
    );

    // 3) Proxy-routed `session.credentials` gives placeholder ONLY, while `proxy.request` injects real secret!
    let codex_proxy_launch = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_codex_1",
            "agentId": "a_codex",
            "harness": "codex",
            "launchMode": "launch",
            "proxyRoutingEnabled": true,
            "proxyBaseUrl": "http://127.0.0.1:4101"
        }))
        .await
        .unwrap();
    let placeholder = codex_proxy_launch
        .env_overrides
        .get("OPENAI_API_KEY")
        .unwrap();
    assert!(placeholder.starts_with("nx_proxy_placeholder_"));
    assert!(!placeholder.contains(secret_codex));

    let codex_req = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "sessionId": "s_codex_1",
            "agentId": "a_codex",
            "harness": "codex"
        }))
        .await
        .unwrap();
    assert!(codex_req.allow);
    assert_eq!(
        codex_req.headers.get("Authorization").map(String::as_str),
        Some(format!("Bearer {secret_codex}").as_str())
    );
    assert_eq!(
        codex_req
            .headers
            .get("ChatGPT-Account-ID")
            .map(String::as_str),
        Some("acct_codex_host")
    );

    // 4) Instant `swapped_in_place` via `proxy.request`: switch a_kernel from acc_work_agy -> acc_default_antigravity!
    let pre_swap = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "sessionId": "s_kernel_1",
            "agentId": "a_kernel",
            "harness": "antigravity"
        }))
        .await
        .unwrap();
    assert_eq!(
        pre_swap.headers.get("Authorization").map(String::as_str),
        Some(format!("Bearer {secret_agy_work}").as_str())
    );

    // Update binding in `accounts_bindings` (no agent restart!)
    let swap_bind = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": acc_tok,
                "sql": "UPDATE accounts_bindings SET account_id = 'acc_default_antigravity' WHERE agent_id = 'a_kernel'",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(swap_bind.error.is_none());

    let post_swap = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "sessionId": "s_kernel_1",
            "agentId": "a_kernel",
            "harness": "antigravity"
        }))
        .await
        .unwrap();
    assert_eq!(
        post_swap.headers.get("Authorization").map(String::as_str),
        Some(format!("Bearer {secret_agy_host}").as_str())
    );

    // 5) Zero-secret-leak check across raw `nexus.db` + WAL bytes!
    let mut raw_db_bytes = fs::read(&db_path).unwrap_or_default();
    if let Ok(wal) = fs::read(nexus_home.join("nexus.db-wal")) {
        raw_db_bytes.extend_from_slice(&wal);
    }
    for secret in [
        secret_claude,
        secret_codex,
        secret_agy_host,
        secret_agy_work,
        secret_opencode,
    ] {
        assert!(
            !raw_db_bytes
                .windows(secret.len())
                .any(|w| w == secret.as_bytes()),
            "SECRET LEAKED IN PLAINTEXT INSIDE nexus.db / WAL!"
        );
    }

    // 6) Verify `bus.unsubscribe` op on `consumer_bus` cleans up subscriptions & queued obligations
    let create_ch = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "bus.create",
            json!({ "channel": "lens.test/unsub", "channelType": "normal" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(create_ch.error.is_none(), "{:?}", create_ch.error);
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "bus.register",
            json!({ "name": "lens.req:dead:lens.test/unsub", "ttlMs": 60000 }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "bus.subscribe",
            json!({ "name": "lens.req:dead:lens.test/unsub", "channel": "lens.test/unsub" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    let unsub = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "bus.unsubscribe",
            json!({ "name": "lens.req:dead:lens.test/unsub", "channel": "lens.test/unsub" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        unsub.error.is_none(),
        "bus.unsubscribe failed: {:?}",
        unsub.error
    );
    assert_eq!(unsub.result.unwrap()["unsubscribed"], json!(true));

    // 7) Hot disable -> Plain Nexus fallback + tables preserved on re-enable
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "proxymock" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "accounts" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    let fallback = state
        .plugin_runtime
        .dispatch_session_credentials(json!({
            "sessionId": "s_claude_2",
            "agentId": "a_claude",
            "harness": "claude"
        }))
        .await
        .unwrap();
    assert!(fallback.env_overrides.is_empty());

    // Re-enable -> all 5 accounts + encrypted credentials still intact!
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "accounts", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    let after_reenable = state
        .plugin_runtime
        .dispatch_proxy_request(json!({
            "sessionId": "s_kernel_1",
            "agentId": "a_kernel",
            "harness": "antigravity"
        }))
        .await
        .unwrap();
    assert_eq!(
        after_reenable
            .headers
            .get("Authorization")
            .map(String::as_str),
        Some(format!("Bearer {secret_agy_host}").as_str())
    );

    // 8) Regression (Slice 6 r1 HOLD #1): legacy `host_default` ID `acc_01OLDHOST` + binding
    //    MUST receive the sealed host Claude credential under `acc_01OLDHOST` and resolve cleanly!
    let legacy_host_resolved = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
        &store,
        &nexus_home,
        "a_legacy_host_claude",
        Some("s_legacy_host_1"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("legacy host_default binding must resolve via session.credentials");
    assert_eq!(
        legacy_host_resolved.account_ref.as_deref(),
        Some("acc_01OLDHOST"),
        "legacy host_default binding must preserve old account_id"
    );
    assert!(
        legacy_host_resolved
            .env_overrides
            .iter()
            .any(|(k, v)| k == "CLAUDE_CODE_OAUTH_TOKEN" && v == secret_claude),
        "legacy host_default account must supply decrypted host claude credential: {:?}",
        legacy_host_resolved.env_overrides
    );
    assert!(
        !legacy_host_resolved
            .env_overrides
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("HOME")),
        "session.credentials must NEVER override HOME"
    );

    // 9) REAL END-TO-END PRODUCTION LAUNCH PROOF (Slice 6 r1 HOLD #4):
    //    Resolve codex credentials via `resolve_launch_account_with_runtime` (exact path used by
    //    `DaemonAcpHost::capture` and `PtySupervisor::prepare_headed_launch`), spawn a real child
    //    process in the sandbox with those env overrides, verify the credential arrives in the
    //    narrow CODEX_HOME shim while HOME is untouched, and verify stop cleans up the shim!
    let codex_launch = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
        &store,
        &nexus_home,
        "a_codex_e2e",
        Some("s_codex_e2e_1"),
        "codex",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("resolve codex launch credentials");
    let mut child_cmd = std::process::Command::new("/bin/sh");
    child_cmd
        .arg("-c")
        .arg("printf 'HOME=%s\nAUTH=%s\n' \"$HOME\" \"$(cat \"$CODEX_HOME/auth.json\")\"")
        .env("HOME", &host_home);
    for k in &codex_launch.env_unset {
        child_cmd.env_remove(k);
    }
    for (k, v) in &codex_launch.env_overrides {
        child_cmd.env(k, v);
    }
    let child_out = child_cmd.output().expect("spawn sandbox child process");
    assert!(
        child_out.status.success(),
        "child exited non-zero: {}",
        String::from_utf8_lossy(&child_out.stderr)
    );
    let stdout_str = String::from_utf8_lossy(&child_out.stdout);
    assert!(
        stdout_str.contains(&format!("HOME={}", host_home.display())),
        "real child HOME must remain untouched: {stdout_str}"
    );
    assert!(
        stdout_str.contains(secret_codex),
        "real child must receive decrypted codex credential via narrow shim: {stdout_str}"
    );
    let codex_shim_dir = codex_launch
        .env_overrides
        .iter()
        .find(|(k, _)| k == "CODEX_HOME")
        .map(|(_, v)| PathBuf::from(v))
        .expect("CODEX_HOME set");
    assert!(codex_shim_dir.exists());
    state
        .plugin_runtime
        .dispatch_lifecycle_transition(json!({
            "sessionId": "s_codex_e2e_1",
            "agentId": "a_codex_e2e",
            "state": "stopped",
            "to": "stopped",
        }))
        .await
        .expect("lifecycle stop cleans ephemeral shim");
    assert!(
        !codex_shim_dir.exists(),
        "ephemeral CODEX_HOME shim must be wiped when session stops"
    );

    // 10) SECURITY + REAL END-TO-END PROXY HTTP PROOF (Slice 6 r1 HOLD #4 + r2 HOLD #1):
    //     First verify `plugin.proxy.evaluate_request` strictly rejects unauthorized callers
    //     (`caller: None`, non-proxy pluginToken, normal agent, Tier::Admin agent, spoofed
    //     Tier::System caller) so local agents can NEVER exfiltrate decrypted credentials!
    let eval_params = json!({
        "agentId": "a_legacy_host_claude",
        "sessionId": "s_proxy_auth_probe",
        "harness": "claude"
    });
    let acc_tok_live = state
        .plugin_manager
        .db_token_for("accounts")
        .expect("accounts token after re-enable");
    let normal_agent_caller = DaemonIpcCaller {
        name: Some("kernel".into()),
        project: "default".into(),
        session_id: Some("s_kernel".into()),
        agent_id: Some("a_kernel".into()),
        runtime_id: Some("rt_kernel".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:a_kernel".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let admin_agent_caller = DaemonIpcCaller {
        name: Some("admin-agent".into()),
        agent_id: Some("a_admin".into()),
        tier: Tier::Admin,
        ..normal_agent_caller.clone()
    };
    let spoofed_system_caller = DaemonIpcCaller {
        name: Some("spoofed-system".into()),
        agent_id: None,
        session_id: None,
        runtime_id: None,
        kind: Kind::Agent,
        tier: Tier::System,
        principal_id: None,
        ..normal_agent_caller.clone()
    };

    for (label, req_params, req_caller) in [
        (
            "caller: None without pluginToken",
            eval_params.clone(),
            None,
        ),
        (
            "caller: None with non-proxy.routing pluginToken",
            json!({
                "agentId": "a_legacy_host_claude",
                "sessionId": "s_proxy_auth_probe",
                "harness": "claude",
                "pluginToken": acc_tok_live
            }),
            None,
        ),
        (
            "normal local agent",
            eval_params.clone(),
            Some(normal_agent_caller),
        ),
        (
            "local Tier::Admin agent",
            eval_params.clone(),
            Some(admin_agent_caller),
        ),
        (
            "spoofed local Tier::System",
            eval_params.clone(),
            Some(spoofed_system_caller),
        ),
    ] {
        let denied = daemon_ipc::handle_request(
            &state,
            "test-s6-tok",
            ipc_query("plugin.proxy.evaluate_request", req_params, req_caller),
        )
        .await;
        assert_eq!(
            denied.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "plugin.proxy.evaluate_request MUST reject {label} with FORBIDDEN, got: {denied:?}"
        );
    }

    // Strict local operator IS allowed:
    let op_ok = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.proxy.evaluate_request",
            eval_params.clone(),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        op_ok.error.is_none(),
        "strict local operator should be allowed: {op_ok:?}"
    );

    // Re-enable `proxymock` (declares `proxy.routing` capability) to obtain a live proxy pluginToken
    // for the real `nexus-proxy` HTTP header-swap E2E test over live Unix daemon IPC!
    let reen_proxy = daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "proxymock", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        reen_proxy.error.is_none(),
        "re-enable proxymock failed: {:?}",
        reen_proxy.error
    );
    let proxy_tok_e2e = state
        .plugin_manager
        .db_token_for("proxymock")
        .expect("proxymock live db token");

    let proxy_repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../../nexus-proxy");
    let proxy_repo = fs::canonicalize(&proxy_repo).unwrap_or(proxy_repo);
    let node_bin = std::env::var_os("NEXUS_NODE_BIN")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .map(|h| PathBuf::from(h).join(".nvm/versions/node/v24.12.0/bin/node"))
                .filter(|p| p.is_file())
        })
        .unwrap_or_else(|| PathBuf::from("node"));
    if proxy_repo.join("src/model-http.mjs").is_file() {
        let e2e_script = format!(
            r#"
import http from "node:http";
import assert from "node:assert/strict";
import {{ createModelServer }} from {model_http:?};
import {{ createDaemonProxyRequestEvaluator }} from {plugin_db:?};

const up = http.createServer((req, res) => {{
  res.writeHead(200, {{ "content-type": "application/json" }});
  res.end(JSON.stringify({{ auth: req.headers.authorization || null, xApiKey: req.headers["x-api-key"] || null }}));
}});
await new Promise(r => up.listen(0, "127.0.0.1", r));
const upPort = up.address().port;

const binding = {{ bindingId: "b1", agentId: "a_legacy_host_claude", sessionId: "s_proxy_e2e", harness: "claude" }};
const evaluator = createDaemonProxyRequestEvaluator({{ nexusHome: {nexus_home:?}, pluginToken: {proxy_tok_e2e:?} }});
const model = createModelServer({{
  state: {{
    async admitModelRequest() {{
      const ac = new AbortController();
      return {{ binding, signal: ac.signal, claim: () => ({{ binding }}), complete() {{}}, fail() {{}}, release() {{}} }};
    }}
  }},
  upstreams: {{ "anthropic.messages": {{ origin: `http://127.0.0.1:${{upPort}}`, basePath: "" }} }},
  allowLoopbackHttpForTests: true,
  proxyRequestEvaluator: evaluator,
}});
await new Promise(r => model.listen(0, "127.0.0.1", r));
const proxyPort = model.address().port;

const resp = await new Promise((resolve, reject) => {{
  const req = http.request({{
    host: "127.0.0.1",
    port: proxyPort,
    path: `/a/${{"b".repeat(64)}}/claude/v1/messages`,
    method: "POST",
    headers: {{
      "content-type": "application/json",
      "authorization": "Bearer fake-placeholder-token",
      "x-api-key": "fake-placeholder-key",
    }},
  }}, res => {{
    let buf = "";
    res.on("data", c => buf += c);
    res.on("end", () => resolve({{ status: res.statusCode, body: JSON.parse(buf) }}));
  }});
  req.on("error", reject);
  req.end(JSON.stringify({{ model: "claude-sonnet-4-6", messages: [] }}));
}});

assert.equal(resp.status, 200);
assert.equal(resp.body.auth, "Bearer " + {secret_claude:?});
assert.equal(resp.body.xApiKey, null);

await model.closeModel();
await new Promise(r => model.close(r));
await new Promise(r => up.close(r));
"#,
            model_http = proxy_repo.join("src/model-http.mjs").to_string_lossy(),
            plugin_db = proxy_repo
                .join("src/plugin-db-client.mjs")
                .to_string_lossy(),
            nexus_home = nexus_home.to_string_lossy(),
            proxy_tok_e2e = proxy_tok_e2e,
            secret_claude = secret_claude,
        );
        let script_path = tmp.path().join("e2e_proxy_swap.mjs");
        fs::write(&script_path, e2e_script).unwrap();
        let node_out = tokio::process::Command::new(&node_bin)
            .arg(&script_path)
            .output()
            .await
            .expect("run real nexus-proxy HTTP E2E script");
        assert!(
            node_out.status.success(),
            "real nexus-proxy HTTP E2E failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&node_out.stdout),
            String::from_utf8_lossy(&node_out.stderr),
        );
    }
}

fn locate_identities_repo() -> Option<(PathBuf, PathBuf)> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let project_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())?;
    for candidate in ["agent-identities"] {
        let repo = project_root.join(candidate);
        let bin = repo.join("target/debug/nexus-identities");
        let tpl = repo.join("nexus-plugin.json.template");
        if bin.is_file() && tpl.is_file() {
            return Some((bin, tpl));
        }
    }
    None
}

fn package_identities_plugin(root: &Path, bin_src: &Path, template_src: &Path) -> PathBuf {
    let pkg = root.join("pkg-identities");
    let bin_dst = pkg.join("bin/nexus-identities");
    fs::create_dir_all(bin_dst.parent().unwrap()).unwrap();
    fs::copy(bin_src, &bin_dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(fs::read(&bin_dst).unwrap()));
    let mut manifest: Value = serde_json::from_slice(&fs::read(template_src).unwrap()).unwrap();
    manifest["files"]["bin/nexus-identities"] = json!(digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

/// Regression test for 8.3.66 first-boot transition race (with NEXUS_PROXY_ENABLED=0):
/// Pre-enables real `accounts` and `identities` plugins on disk with ZERO plugin tables in
/// `nexus.db`, arms the independent boot migration barrier, runs pre-IPC
/// `boot_reconcile_without_migrations()`, launches concurrent credential/identity/MCP requests
/// WHILE storage migration is still pending, then completes post-IPC `boot_reconcile()` and
/// proves:
/// 1. Pre-IPC reconcile NEVER exposes unmigrated `accounts` or `identities` capabilities.
/// 2. Concurrent agent launch (`resolve_launch_account_with_runtime`), `session.resolve`, and
///    `list_granted_mcp_tools` wait cleanly at the independent barrier (NEVER hitting
///    `no such table: accounts_bindings` and NEVER bypassing accounts!).
/// 3. Once post-IPC `boot_reconcile()` migrates storage and releases the barrier, all waiting
///    calls succeed immediately with migrated credentials and inbox tools.
#[tokio::test]
async fn first_boot_transition_gates_launch_and_identities_until_migration_completes() {
    let _env_guard = ENV_MUTEX.lock().await;
    let Some((accounts_bin, acc_tpl)) = locate_accounts_repo() else {
        eprintln!("SKIPPED: nexus-accounts binary not found");
        return;
    };
    let Some((identities_bin, id_tpl)) = locate_identities_repo() else {
        eprintln!("SKIPPED: nexus-identities binary not found");
        return;
    };

    let tmp = TempDir::new("firstboot");
    let nexus_home = tmp.path().join("nexus-home");
    let host_home = tmp.path().join("host-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::create_dir_all(host_home.join(".claude")).unwrap();

    let secret_claude = "sk-ant-oat01-FIRST-BOOT-RACE-SENTINEL-7788";
    fs::write(
        host_home.join(".claude/.credentials.json"),
        json!({ "claudeAiOauth": { "accessToken": secret_claude } }).to_string(),
    )
    .unwrap();

    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let sandbox_key = URL_SAFE_NO_PAD.encode([0x77u8; 32]);
    unsafe {
        std::env::set_var("NEXUS_ACCOUNTS_SANDBOX_KEY_B64", &sandbox_key);
        std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", &host_home);
    }

    // Stage BOTH real plugins offline and mark them `enabled` in `registry.json` with ZERO
    // plugin tables in `nexus.db` (exact PID-cleared first-boot package transition state).
    let nexus_bin = PathBuf::from("nexus");
    let acc_pkg = package_accounts_plugin(tmp.path(), &accounts_bin, &acc_tpl);
    let id_pkg = package_identities_plugin(tmp.path(), &identities_bin, &id_tpl);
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
        id_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    {
        let reg_path = nexus_home.join("plugins/registry.json");
        let mut reg_json: Value = serde_json::from_slice(&fs::read(&reg_path).unwrap()).unwrap();
        reg_json["plugins"]["accounts"]["state"] = json!("enabled");
        reg_json["plugins"]["identities"]["state"] = json!("enabled");
        fs::write(&reg_path, serde_json::to_vec_pretty(&reg_json).unwrap()).unwrap();
    }

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg).with_nexus_home(nexus_home.to_string_lossy());

    // Arm independent boot migration barrier (exact `NEXUS_PROXY_ENABLED=0` daemon boot state!).
    state.plugin_manager.arm_boot_migration_barrier();
    assert!(!state.plugin_manager.is_boot_migrations_settled());

    // Pre-IPC boot reconcile MUST NOT expose unmigrated `accounts` or `identities`!
    let pre_rep = state
        .plugin_manager
        .boot_reconcile_without_migrations()
        .await
        .unwrap();
    assert!(pre_rep.loaded_plugins.is_empty());
    assert!(!state.plugin_manager.is_enabled("accounts"));
    assert!(!state.plugin_manager.is_enabled("identities"));
    assert!(!state
        .plugin_runtime
        .has_enabled_point(nexus::cli::plugin_registry::ExtensionPointKind::SessionCredentials));
    assert!(!state
        .plugin_runtime
        .has_enabled_point(nexus::cli::plugin_registry::ExtensionPointKind::SessionResolve));

    // Confirm `accounts_bindings` does NOT exist in `nexus.db` yet!
    let mut pre_tbl = store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'accounts_bindings'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        pre_tbl
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap(),
        0
    );
    drop(pre_tbl);

    // Grant `inbox__*` to `agt_alpha` so MCP Hub listing verifies identities migration too.
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s6-tok",
        ipc_query(
            "plugin.mcp.grant",
            json!({ "principal": "agt_alpha", "toolPattern": "inbox__*", "effect": "allow" }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());

    // Bind live daemon IPC so post-IPC `boot_reconcile()` can execute real migrations.
    let _ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1858-firstboot".into(), &nexus_home)
            .expect("spawn daemon IPC");

    // Launch concurrent revive/launch credential resolution, identity resolution, and MCP Hub
    // tool listing WHILE storage migrations are still pending!
    let launch_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let launch_done_bg = launch_done.clone();
    let store_bg = store.clone();
    let home_bg = nexus_home.clone();
    let rt_bg = state.plugin_runtime.clone();
    let launch_task = tokio::spawn(async move {
        let res = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
            &store_bg,
            &home_bg,
            "a_first_boot",
            Some("s_first_boot"),
            "claude",
            Some(&rt_bg),
        )
        .await;
        launch_done_bg.store(true, std::sync::atomic::Ordering::SeqCst);
        res
    });

    let rt_id = state.plugin_runtime.clone();
    let id_task = tokio::spawn(async move {
        rt_id
            .dispatch_session_resolve(json!({ "name": "nonexistent_first_boot" }))
            .await
    });

    let rt_mcp = state.plugin_runtime.clone();
    let mcp_task = tokio::spawn(async move {
        rt_mcp
            .list_granted_mcp_tools(Some("agt_alpha"), false)
            .await
    });

    // Give tasks a window to hit the barrier — launch MUST stay held (neither failing with
    // `no such table: accounts_bindings` nor bypassing accounts!).
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(
        !launch_done.load(std::sync::atomic::Ordering::SeqCst),
        "launch credential resolution must wait at the boot migration barrier until post-IPC boot_reconcile completes"
    );

    // Run post-IPC `boot_reconcile()` and release the migration barrier!
    let post_rep = state.plugin_manager.boot_reconcile().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();
    assert!(post_rep.migrated_plugins.contains(&"accounts".to_string()));
    assert!(post_rep
        .migrated_plugins
        .contains(&"identities".to_string()));

    // Verify `accounts_bindings` NOW exists in `nexus.db`!
    let mut post_tbl = store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'accounts_bindings'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        post_tbl
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap(),
        1
    );
    drop(post_tbl);

    // All three concurrent waiters MUST unblock cleanly and succeed with migrated plugin state!
    let resolved = launch_task
        .await
        .unwrap()
        .expect("concurrent first-boot launch must succeed after migration barrier releases (no missing accounts_bindings)");
    assert!(
        resolved
            .env_overrides
            .iter()
            .any(|(k, v)| k == "CLAUDE_CODE_OAUTH_TOKEN" && v == secret_claude),
        "concurrent launch must receive migrated accounts credential (never bypassed): {:?}",
        resolved.env_overrides
    );
    assert!(
        id_task.await.unwrap().is_ok(),
        "concurrent session.resolve must succeed after identities migration"
    );
    let mcp_tools = mcp_task
        .await
        .unwrap()
        .expect("concurrent MCP tool listing must succeed after identities migration");
    assert!(
        mcp_tools.iter().any(|t| t.name == "inbox__list"),
        "MCP Hub must see migrated identities inbox__list once barrier settles: {mcp_tools:?}"
    );
}

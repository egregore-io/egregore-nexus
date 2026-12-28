//! Integration tests for the durable per-agent local model proxy switch (`proxyEnabled`).

#![recursion_limit = "256"]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use clap::Parser;
use nexus::cli::{Cli, Command};
use nexus::daemon::account_launch::{
    agent_proxy_enabled_in_store, resolve_launch_account_with_proxy_context,
    validate_agent_proxy_disable_allowed, ProxyLaunchContext,
};
use nexus::daemon::proxy_control::policy::{
    is_strict_proxy_route_for_agent, route_mode_for_agent, should_attempt_proxy_route_for_agent,
    try_prepare_route_for_agent, ProxyRouteMode,
};
use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentCreateRequest, AgentCreateResponse, AgentShowRequest, AgentShowResponse, Caller,
    HarnessId, MetadataEntityKind, MetadataGetRequest, MetadataResponse, Request, RequestId,
    SessionId, Tier,
};
use nexus_store::{DaemonStore, Store};
use serde_json::{json, Value};

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn agent_caller(agent_id: &str) -> Caller {
    Caller {
        agent_id: Some(nexus_contracts::AgentId(agent_id.to_string())),
        session: SessionId("s_self_agent".into()),
        name: "worker-agent".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn raw_rpc_req(method: &str, params: Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

async fn create_plugin_accounts_tables(store: &Store) {
    let conn = store.identity_conn();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS accounts_items (
            account_id TEXT PRIMARY KEY,
            harness TEXT NOT NULL,
            is_default INTEGER NOT NULL DEFAULT 0,
            profile_summary_json TEXT NOT NULL DEFAULT '{}'
        )",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS accounts_credentials (
            account_id TEXT PRIMARY KEY,
            format_tag TEXT NOT NULL DEFAULT ''
        )",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS accounts_bindings (
            agent_id TEXT NOT NULL,
            harness TEXT NOT NULL,
            account_id TEXT NOT NULL,
            PRIMARY KEY (agent_id, harness)
        )",
        (),
    )
    .await
    .unwrap();
}

async fn seed_plugin_account_binding(
    store: &Store,
    agent_id: &str,
    harness: &str,
    account_id: &str,
    is_default: i64,
    summary: Value,
    format_tag: &str,
) {
    let conn = store.identity_conn();
    conn.execute(
        "INSERT OR REPLACE INTO accounts_items (account_id, harness, is_default, profile_summary_json)
         VALUES (?1, ?2, ?3, ?4)",
        (account_id, harness, is_default, summary.to_string()),
    )
    .await
    .unwrap();
    if !format_tag.is_empty() {
        conn.execute(
            "INSERT OR REPLACE INTO accounts_credentials (account_id, format_tag)
             VALUES (?1, ?2)",
            (account_id, format_tag),
        )
        .await
        .unwrap();
    } else {
        conn.execute(
            "DELETE FROM accounts_credentials WHERE account_id = ?1",
            [account_id],
        )
        .await
        .unwrap();
    }
    conn.execute(
        "INSERT OR REPLACE INTO accounts_bindings (agent_id, harness, account_id)
         VALUES (?1, ?2, ?3)",
        (agent_id, harness, account_id),
    )
    .await
    .unwrap();
}

async fn create_test_agent(state: &AppState, name: &str, harness: &str) -> String {
    let resp = dispatch(
        state,
        Some(operator_caller()),
        raw_rpc_req(
            "agent.create",
            serde_json::to_value(AgentCreateRequest {
                name: name.into(),
                default_harness: Some(HarnessId::new(harness).unwrap()),
                project: Some("default".into()),
                role: None,
                auto_reply: None,
            })
            .unwrap(),
        ),
    )
    .await;
    assert!(resp.error.is_none(), "{:?}", resp.error);
    let created: AgentCreateResponse = serde_json::from_value(resp.result.unwrap()).unwrap();
    created.agent.agent_id.0
}

#[tokio::test]
async fn proxy_switch_metadata_acl_validation_and_persistence() {
    let state_dir = tempfile::Builder::new()
        .prefix("proxy-switch-")
        .tempdir_in("/tmp")
        .unwrap();
    let daemon_store = DaemonStore::open(state_dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let agent_id = create_test_agent(&state, "direct-worker", "claude").await;

    // Default is on (true) before any explicit toggle.
    assert!(agent_proxy_enabled_in_store(&store, &agent_id).await);

    // Seed unrelated metadata to ensure toggle writes preserve it.
    let seed = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "customTag": "keep-me" }
            }),
        ),
    )
    .await;
    assert!(seed.error.is_none(), "{:?}", seed.error);

    // Agent caller (even with admin tier) is refused FORBIDDEN.
    let agent_attempt = dispatch(
        &state,
        Some(agent_caller(&agent_id)),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "proxyEnabled": false }
            }),
        ),
    )
    .await;
    assert_eq!(
        agent_attempt.error.expect("agent must be refused").code,
        codes::FORBIDDEN
    );

    // Non-boolean value and conflicting camelCase/snake_case keys are rejected.
    let bad_type = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "proxyEnabled": "off" }
            }),
        ),
    )
    .await;
    assert_eq!(
        bad_type.error.expect("non-boolean must fail").code,
        codes::INVALID_PARAMS
    );

    let conflict = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "proxyEnabled": false, "proxy_enabled": true }
            }),
        ),
    )
    .await;
    assert_eq!(
        conflict.error.expect("conflicting keys must fail").code,
        codes::INVALID_PARAMS
    );

    // Operator sets snake_case `proxy_enabled: false` -> normalized to canonical `proxyEnabled: false`.
    let set_off = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "proxy_enabled": false }
            }),
        ),
    )
    .await;
    assert!(set_off.error.is_none(), "{:?}", set_off.error);
    assert!(!agent_proxy_enabled_in_store(&store, &agent_id).await);

    let get_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.get",
            serde_json::to_value(MetadataGetRequest {
                entity: MetadataEntityKind::Agent,
                id: agent_id.clone(),
                id_kind: None,
            })
            .unwrap(),
        ),
    )
    .await;
    let meta: MetadataResponse = serde_json::from_value(get_resp.result.unwrap()).unwrap();
    assert_eq!(meta.metadata.get("proxyEnabled"), Some(&json!(false)));
    assert!(meta.metadata.get("proxy_enabled").is_none());
    assert_eq!(meta.metadata.get("customTag"), Some(&json!("keep-me")));

    // AgentShow reflects `proxy_enabled: Some(false)`.
    let show_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "agent.show",
            serde_json::to_value(AgentShowRequest {
                agent_id: Some(nexus_contracts::AgentId(agent_id.clone())),
                name: None,
            })
            .unwrap(),
        ),
    )
    .await;
    let shown: AgentShowResponse = serde_json::from_value(show_resp.result.unwrap()).unwrap();
    assert_eq!(shown.agent.proxy_enabled, Some(false));

    // Toggle back on.
    let set_on = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "proxyEnabled": true }
            }),
        ),
    )
    .await;
    assert!(set_on.error.is_none(), "{:?}", set_on.error);
    assert!(agent_proxy_enabled_in_store(&store, &agent_id).await);
}

#[tokio::test]
async fn proxy_policy_per_agent_disable_overrides_strict_and_skips_prepare() {
    for harness in ["claude", "codex", "agy", "opencode", "hermes", "pi"] {
        assert_eq!(
            route_mode_for_agent(harness, false),
            ProxyRouteMode::Disabled
        );
        assert!(!should_attempt_proxy_route_for_agent(harness, false));
        assert!(!is_strict_proxy_route_for_agent(harness, false));

        let calls = AtomicUsize::new(0);
        let prepared: Option<()> = try_prepare_route_for_agent(
            harness,
            "a_direct",
            "s_direct",
            false,
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(nexus_contracts::ContractError {
                    code: -32004,
                    message: "should never be invoked when agent proxy is off".into(),
                })
            },
        )
        .await
        .expect("disabled per-agent route must return Ok(None)");
        assert!(prepared.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn attached_account_isolation_guards_both_write_time_and_launch_time() {
    let state_dir = tempfile::Builder::new()
        .prefix("proxy-acct-")
        .tempdir_in("/tmp")
        .unwrap();
    let daemon_store = DaemonStore::open(state_dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    create_plugin_accounts_tables(&store).await;
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Antigravity vault-backed account MUST refuse disabling proxy.
    let agy_vault_agent = create_test_agent(&state, "agy-vault", "agy").await;
    seed_plugin_account_binding(
        &store,
        &agy_vault_agent,
        "antigravity",
        "acc_agy_vault",
        0,
        json!({ "profileMode": "vault" }),
        "antigravity_oauth_vault",
    )
    .await;
    let err = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agy_vault_agent,
                "metadata": { "proxyEnabled": false }
            }),
        ),
    )
    .await
    .error
    .expect("antigravity vault account must refuse proxy off");
    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message.contains("Antigravity vault account")
            && err.message.contains("OAuth token refresh"),
        "unexpected refusal message: {}",
        err.message
    );
    assert!(agent_proxy_enabled_in_store(&store, &agy_vault_agent).await);

    // Null camelCase + false snake_case must NOT bypass write-time account validation.
    let bypass_err = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agy_vault_agent,
                "metadata": { "proxyEnabled": null, "proxy_enabled": false }
            }),
        ),
    )
    .await
    .error
    .expect("null proxyEnabled + false proxy_enabled must still refuse vault account");
    assert_eq!(bypass_err.code, codes::INVALID_PARAMS);
    assert!(bypass_err.message.contains("Antigravity vault account"));
    assert!(agent_proxy_enabled_in_store(&store, &agy_vault_agent).await);

    // 2. Isolated profiles with existing sign-in folders MUST succeed across all 5 harnesses.
    for (idx, harness) in ["claude", "codex", "antigravity", "opencode", "hermes"]
        .iter()
        .enumerate()
    {
        let profile_dir = state_dir.path().join(format!("iso-{harness}"));
        std::fs::create_dir_all(&profile_dir).unwrap();
        let create_harness = if *harness == "antigravity" {
            "agy"
        } else {
            *harness
        };
        let aid = create_test_agent(&state, &format!("iso-{idx}"), create_harness).await;
        seed_plugin_account_binding(
            &store,
            &aid,
            harness,
            &format!("acc_iso_{harness}"),
            0,
            json!({
                "profileMode": "isolated",
                "profileHome": profile_dir.to_string_lossy()
            }),
            "",
        )
        .await;
        let ok = dispatch(
            &state,
            Some(operator_caller()),
            raw_rpc_req(
                "metadata.set",
                json!({
                    "entity": "agent",
                    "id": aid,
                    "metadata": { "proxyEnabled": false }
                }),
            ),
        )
        .await;
        assert!(
            ok.error.is_none(),
            "isolated {harness} with existing folder should allow proxy off: {:?}",
            ok.error
        );
        assert!(
            validate_agent_proxy_disable_allowed(&store, &aid, Some(harness))
                .await
                .is_ok()
        );
    }

    // 3. Isolated profile with missing/non-existent sign-in folder MUST be refused.
    let missing_dir_agent = create_test_agent(&state, "iso-missing", "claude").await;
    let missing_path = state_dir.path().join("does-not-exist");
    seed_plugin_account_binding(
        &store,
        &missing_dir_agent,
        "claude",
        "acc_missing_dir",
        0,
        json!({
            "profileMode": "isolated",
            "profileHome": missing_path.to_string_lossy()
        }),
        "",
    )
    .await;
    let missing_err = validate_agent_proxy_disable_allowed(&store, &missing_dir_agent, Some("claude"))
        .await
        .expect_err("missing isolated dir must refuse proxy off");
    assert!(
        missing_err.to_string().contains("sign-in folder does not exist"),
        "unexpected error: {missing_err}"
    );

    // 4. Direct API key account and explicit host_default (is_default=1) are allowed;
    //    unisolated non-default managed account is refused.
    let api_key_agent = create_test_agent(&state, "api-key-agent", "claude").await;
    seed_plugin_account_binding(
        &store,
        &api_key_agent,
        "claude",
        "acc_api_key",
        0,
        json!({ "profileMode": "api_key" }),
        "api_key",
    )
    .await;
    assert!(
        validate_agent_proxy_disable_allowed(&store, &api_key_agent, Some("claude"))
            .await
            .is_ok()
    );

    let host_def_agent = create_test_agent(&state, "host-def-agent", "codex").await;
    seed_plugin_account_binding(
        &store,
        &host_def_agent,
        "codex",
        "acc_host_default",
        1,
        json!({ "profileMode": "host_default" }),
        "",
    )
    .await;
    assert!(
        validate_agent_proxy_disable_allowed(&store, &host_def_agent, Some("codex"))
            .await
            .is_ok()
    );

    let managed_other_agent = create_test_agent(&state, "managed-other", "codex").await;
    seed_plugin_account_binding(
        &store,
        &managed_other_agent,
        "codex",
        "acc_managed_vault",
        0,
        json!({ "profileMode": "vault" }),
        "codex_oauth_vault",
    )
    .await;
    let managed_err =
        validate_agent_proxy_disable_allowed(&store, &managed_other_agent, Some("codex"))
            .await
            .expect_err("non-isolated vault account without folder/api_key must be refused");
    assert!(managed_err.to_string().contains("requires the local proxy"));

    // 5. Core `account_bindings` isolated row without valid folder also refuses.
    let core_iso_agent = create_test_agent(&state, "core-iso-bad", "claude").await;
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings \
             (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json, \
              env_unset_json, expected_handle, proxy_url, status, attachments_version, \
              updated_at_iso, signed_by, signature, updated_at) \
             VALUES (?1, 'claude', 'acc_core_iso', 'accounts', 'isolated', ?2, '[]', NULL, NULL, \
                     'active', 1, '2026-01-01T00:00:00Z', 'op', 'sig', 1)",
            (
                core_iso_agent.as_str(),
                json!({
                    "CLAUDE_CONFIG_DIR": state_dir.path().join("no-such-claude-dir")
                })
                .to_string(),
            ),
        )
        .await
        .unwrap();
    assert!(
        validate_agent_proxy_disable_allowed(&store, &core_iso_agent, Some("claude"))
            .await
            .is_err()
    );

    // 6. Launch-time defense-in-depth: agent disables proxy while unattached, then gets an
    //    Antigravity vault account attached later -> launch credential resolution fails closed.
    let late_bind_agent = create_test_agent(&state, "late-bind", "agy").await;
    let disable_ok = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": late_bind_agent,
                "metadata": { "proxyEnabled": false }
            }),
        ),
    )
    .await;
    assert!(disable_ok.error.is_none(), "{:?}", disable_ok.error);

    seed_plugin_account_binding(
        &store,
        &late_bind_agent,
        "antigravity",
        "acc_late_agy_vault",
        0,
        json!({ "profileMode": "vault" }),
        "antigravity_oauth_vault",
    )
    .await;
    let launch_err = resolve_launch_account_with_proxy_context(
        &store,
        state_dir.path(),
        &late_bind_agent,
        Some("s_late"),
        "agy",
        None,
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect_err("launch must fail closed when attached account is incompatible with proxy off");
    assert!(
        launch_err.to_string().contains("Antigravity vault account"),
        "unexpected launch refusal: {launch_err}"
    );
}

#[test]
fn cli_agents_update_accepts_proxy_flag_standalone() {
    let parsed_off =
        Cli::try_parse_from(["nexus", "agents", "update", "worker-1", "--proxy", "off"])
            .expect("agents update --proxy off must parse without other flags");
    match parsed_off.command {
        Command::Agents(nexus::cli::commands::agents::AgentsCmd::Update {
            name,
            auto_reply,
            mode,
            proxy,
        }) => {
            assert_eq!(name, "worker-1");
            assert!(auto_reply.is_none());
            assert!(mode.is_none());
            assert_eq!(proxy, Some(false));
        }
        other => panic!("unexpected parsed command: {other:?}"),
    }

    let parsed_on =
        Cli::try_parse_from(["nexus", "agents", "update", "worker-1", "--proxy", "on"])
            .expect("agents update --proxy on must parse");
    match parsed_on.command {
        Command::Agents(nexus::cli::commands::agents::AgentsCmd::Update { proxy, .. }) => {
            assert_eq!(proxy, Some(true));
        }
        other => panic!("unexpected parsed command: {other:?}"),
    }

    assert!(
        Cli::try_parse_from(["nexus", "agents", "update", "worker-1", "--proxy", "maybe"])
            .is_err()
    );
}

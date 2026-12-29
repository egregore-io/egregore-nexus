//! T-1310 Phase 1 Neutral Core Seams integration tests:
//! - Seam 2 daemon IPC (`account_binding.{sync,set_account_status,set_provider_status,clear_provider,get,list}`)
//!   strictly restricted to human local operator (rejecting `privileged` agents).
//! - Two-branch stock Nexus vs active accounts.provider launch enforcement + isolated HOME preservation.
//! - Telemetry `account_ref` contract validation.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use nexus::cli::plugin_registry::{
    PluginLifecycleHooks, PluginManifest, PluginRecord, PluginRegistryFile, PluginRequires,
    PluginState, ACCOUNTS_PROVIDER_CAPABILITY, PLUGIN_REGISTRY_FILENAME,
};
use nexus::daemon::account_launch::{resolve_launch_account_binding, ResolvedLaunchAccount};
use nexus::daemon::daemon_ipc::handle_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::model_report::ModelEvidenceCapability;
use nexus_contracts::telemetry::{AccountQuotaSlot, TelemetryAvailability, TokenUsageSlot};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    canonical_account_attachments_message, operator_key_fingerprint,
    SignedAccountAttachmentsPayload,
};
use nexus_store::Store;
use serde_json::json;

fn local_human_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("owner".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        device_authority: None,
    }
}

fn privileged_agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("priv-agent".into()),
        project: "default".into(),
        session_id: Some("s_priv".into()),
        agent_id: Some("agt_01PRIV".into()),
        runtime_id: Some("s_priv".into()),
        client_key: Some("ck_priv".into()),
        kind: Kind::Agent,
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:agt_01PRIV".into()),
        device_authority: None,
    }
}

fn write_operator_pub(nexus_home: &std::path::Path, sk: &SigningKey) {
    let dir = nexus_home.join("identities");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let encoded = URL_SAFE_NO_PAD.encode(sk.verifying_key().to_bytes());
    let pub_path = dir.join("operator.pub");
    fs::write(&pub_path, encoded).unwrap();
    fs::set_permissions(&pub_path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn sign_attachments(
    sk: &SigningKey,
    agent_id: &str,
    by_harness: BTreeMap<String, String>,
    version: u64,
) -> SignedAccountAttachmentsPayload {
    let fp = operator_key_fingerprint(&sk.verifying_key().to_bytes());
    let mut payload = SignedAccountAttachmentsPayload {
        by_harness,
        version,
        updated_at: "2026-12-14T12:00:00Z".into(),
        signed_by: fp,
        signature: String::new(),
    };
    let msg = canonical_account_attachments_message(agent_id, &payload).unwrap();
    payload.signature = URL_SAFE_NO_PAD.encode(sk.sign(&msg).to_bytes());
    payload
}

async fn ipc_query(
    state: &AppState,
    caller: DaemonIpcCaller,
    method: &str,
    params: serde_json::Value,
) -> nexus_contracts::DaemonIpcResponse {
    handle_request(
        state,
        "",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: "req-1".into(),
            token: String::new(),
            caller: Some(caller),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
    )
    .await
}

#[tokio::test]
async fn account_binding_ipc_auth_and_two_branch_launch_resolution() {
    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &config);

    let sk = SigningKey::from_bytes(&[42u8; 32]);
    write_operator_pub(&nexus_home, &sk);

    // 1) Stock Nexus (no accounts.provider plugin, no binding row) launches normally.
    let stock = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "claude")
        .await
        .unwrap();
    assert_eq!(stock, ResolvedLaunchAccount::default());

    // Prepare isolated 0700 home inside $NEXUS_HOME/.
    let iso_agy = nexus_home.join("accounts").join("homes").join("acc_agy_1");
    fs::create_dir_all(&iso_agy).unwrap();
    fs::set_permissions(&iso_agy, fs::Permissions::from_mode(0o700)).unwrap();

    let mut by_h = BTreeMap::new();
    by_h.insert("antigravity".into(), "acc_agy_1".into());
    by_h.insert("claude".into(), "acc_claude_1".into());
    let signed = sign_attachments(&sk, "agt_01A", by_h, 1);

    let sync_params = json!({
        "agentId": "agt_01A",
        "providerId": "accounts",
        "signedAttachments": signed,
        "resolvedByHarness": {
            "antigravity": {
                "profileMode": "isolated",
                "envOverrides": { "HOME": iso_agy.to_string_lossy() },
                "envUnset": ["GEMINI_API_KEY"],
                "expectedHandle": "alice@example.com",
                "status": "active"
            },
            "claude": {
                "profileMode": "host_default",
                "envOverrides": {},
                "envUnset": ["ANTHROPIC_API_KEY"],
                "expectedHandle": "claude@example.com",
                "status": "pending_signin"
            }
        }
    });

    // 2) Privileged agent (Tier::Admin + agent_id) MUST be rejected on account_binding.sync.
    let denied = ipc_query(
        &state,
        privileged_agent_caller(),
        "account_binding.sync",
        sync_params.clone(),
    )
    .await;
    assert_eq!(
        denied.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    // 3) Human local operator succeeds; both bindings are stored atomically.
    let ok = ipc_query(
        &state,
        local_human_caller(),
        "account_binding.sync",
        sync_params,
    )
    .await;
    assert!(ok.error.is_none(), "{ok:?}");

    // 4) Isolated agy resolves with confined HOME + ambient API key scrub.
    let resolved_agy = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "agy")
        .await
        .unwrap();
    assert_eq!(resolved_agy.account_ref.as_deref(), Some("acc_agy_1"));
    assert_eq!(
        resolved_agy.expected_handle.as_deref(),
        Some("alice@example.com")
    );
    assert!(resolved_agy
        .env_overrides
        .iter()
        .any(|(k, v)| k == "HOME" && v.ends_with("acc_agy_1")));
    assert!(resolved_agy.env_unset.iter().any(|k| k == "GEMINI_API_KEY"));

    // 5) pending_signin fails closed with actionable message.
    let pending_err = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "claude")
        .await
        .unwrap_err();
    assert!(pending_err.to_string().contains("pending_signin"));

    // 6) provider_disabled fails closed; clear_provider restores stock launch.
    let disable_resp = ipc_query(
        &state,
        local_human_caller(),
        "account_binding.set_provider_status",
        json!({ "providerId": "accounts", "status": "provider_disabled" }),
    )
    .await;
    assert!(disable_resp.error.is_none(), "{disable_resp:?}");
    let disabled_err = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "agy")
        .await
        .unwrap_err();
    assert!(disabled_err.to_string().contains("disabled"));

    let clear_resp = ipc_query(
        &state,
        local_human_caller(),
        "account_binding.clear_provider",
        json!({ "providerId": "accounts" }),
    )
    .await;
    assert!(clear_resp.error.is_none(), "{clear_resp:?}");
    let after_clear = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "agy")
        .await
        .unwrap();
    assert_eq!(after_clear, ResolvedLaunchAccount::default());

    // 7) When an accounts.provider plugin is enabled in registry.json, unattached agents fail closed.
    let plugins_dir = nexus_home.join("plugins");
    fs::create_dir_all(&plugins_dir).unwrap();
    let reg = PluginRegistryFile {
        schema_version: 1,
        plugins: BTreeMap::from([(
            "accounts".into(),
            PluginRecord {
                id: "accounts".into(),
                state: PluginState::Enabled,
                state_dir: "accounts".into(),
                install_dir: plugins_dir.join("accounts").to_string_lossy().into_owned(),
                activated_binary: None,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
                manifest: PluginManifest {
                    schema_version: 1,
                    id: "accounts".into(),
                    package: "third-party-accounts".into(),
                    version: "0.1.0".into(),
                    display_name: None,
                    summary: None,
                    tier: nexus::cli::plugin_registry::PluginTier::Standard,
                    cli_subcommand: Some("accounts".into()),
                    commands: vec![],
                    binary: "bin/mock-provider".into(),
                    state_dir: Some("accounts".into()),
                    requires: PluginRequires::default(),
                    dependencies: vec![],
                    storage: None,
                    provides: vec![],
                    hooks: vec![],
                    lifecycle_states: vec![],
                    lifecycle: PluginLifecycleHooks::default(),
                    capabilities: vec![ACCOUNTS_PROVIDER_CAPABILITY.into()],
                    files: BTreeMap::new(),
                    provider_protocol: None,
                },
            },
        )]),
    };
    fs::write(
        plugins_dir.join(PLUGIN_REGISTRY_FILENAME),
        serde_json::to_vec(&reg).unwrap(),
    )
    .unwrap();
    let unattached_err = resolve_launch_account_binding(&store, &nexus_home, "agt_01B", "claude")
        .await
        .unwrap_err();
    assert!(unattached_err
        .to_string()
        .contains("no attached claude account"));

    // 7b) Offline `plugins disable`: re-sync an `active` row for agt_01A/claude in SQLite,
    // verify it launches while Enabled, then flip registry.json to `Disabled` WITHOUT touching
    // SQLite -> launch MUST fail closed with provider_disabled!
    let mut by_h2 = BTreeMap::new();
    by_h2.insert("claude".into(), "acc_claude_2".into());
    let signed_current = sign_attachments(&sk, "agt_01A", by_h2, 2);
    let resync_ok = ipc_query(
        &state,
        local_human_caller(),
        "account_binding.sync",
        json!({
            "agentId": "agt_01A",
            "providerId": "accounts",
            "signedAttachments": signed_current,
            "resolvedByHarness": {
                "claude": {
                    "profileMode": "host_default",
                    "envOverrides": {},
                    "envUnset": ["ANTHROPIC_API_KEY"],
                    "expectedHandle": "owner@example.com",
                    "status": "active"
                }
            }
        }),
    )
    .await;
    assert!(resync_ok.error.is_none(), "{resync_ok:?}");
    let active_while_enabled =
        resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "claude")
            .await
            .unwrap();
    assert_eq!(
        active_while_enabled.account_ref.as_deref(),
        Some("acc_claude_2")
    );

    let mut reg_disabled = reg.clone();
    reg_disabled.plugins.get_mut("accounts").unwrap().state = PluginState::Disabled;
    fs::write(
        plugins_dir.join(PLUGIN_REGISTRY_FILENAME),
        serde_json::to_vec(&reg_disabled).unwrap(),
    )
    .unwrap();
    let offline_dis_err = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "claude")
        .await
        .unwrap_err();
    assert!(
        offline_dis_err.to_string().contains("is disabled"),
        "expected fail-closed provider_disabled on offline disable, got: {offline_dis_err}"
    );

    // 7c) Offline `plugins remove`: registry.json removes provider (`plugins: {}`) while stale
    // active row remains in SQLite -> clears stale row and resumes stock launch cleanly!
    let reg_removed = PluginRegistryFile {
        schema_version: 1,
        plugins: BTreeMap::new(),
    };
    fs::write(
        plugins_dir.join(PLUGIN_REGISTRY_FILENAME),
        serde_json::to_vec(&reg_removed).unwrap(),
    )
    .unwrap();
    let resumed_stock = resolve_launch_account_binding(&store, &nexus_home, "agt_01A", "claude")
        .await
        .unwrap();
    assert_eq!(resumed_stock, ResolvedLaunchAccount::default());
    // Stale provider rows were cleaned up in SQLite.
    let after_clear = ipc_query(
        &state,
        local_human_caller(),
        "account_binding.list",
        json!({}),
    )
    .await;
    assert_eq!(
        after_clear.result.unwrap()["bindings"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // 8) Telemetry account_ref round-trip validation.
    let usage_slot = TokenUsageSlot {
        status: TelemetryAvailability::Unknown,
        capability: ModelEvidenceCapability::Supported,
        observation: None,
        account_ref: Some("acc_agy_1".into()),
    };
    let encoded = serde_json::to_string(&usage_slot).unwrap();
    assert!(encoded.contains("\"accountRef\":\"acc_agy_1\""));
    let decoded: TokenUsageSlot = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, usage_slot);

    let quota_slot = AccountQuotaSlot {
        status: TelemetryAvailability::Unknown,
        capability: ModelEvidenceCapability::Supported,
        observation: None,
        account_ref: Some("acc_agy_1".into()),
    };
    assert!(quota_slot.validate().is_ok());
}

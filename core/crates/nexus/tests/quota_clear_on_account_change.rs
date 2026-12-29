#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::daemon_ipc::handle_request;
use nexus::daemon::quota_exhausted;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    canonical_account_attachments_message, operator_key_fingerprint, AgentRuntimes, Agents,
    DaemonState, NewAgent, NewAgentRuntime, NewSession, Sessions, SignedAccountAttachmentsPayload,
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
        updated_at: "2026-12-29T00:00:00Z".into(),
        signed_by: fp,
        signature: String::new(),
    };
    let msg = canonical_account_attachments_message(agent_id, &payload).unwrap();
    payload.signature = URL_SAFE_NO_PAD.encode(sk.sign(&msg).to_bytes());
    payload
}

async fn ipc_query(
    state: &AppState,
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
            caller: Some(local_human_caller()),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
    )
    .await
}

async fn seed_agent_session(
    store: &Store,
    agent_id: &str,
    session_id: &str,
    name: &str,
    harness: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            kind: "agent".into(),
            name: Some(name.into()),
            project: "default".into(),
            client_key: None,
            agent: Some(harness.into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn account_binding_switch_detach_and_clear_provider_lift_quota_exhausted() {
    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &config);

    let sk = SigningKey::from_bytes(&[7u8; 32]);
    write_operator_pub(&nexus_home, &sk);

    let agent_id = "agt_01QUOTA";
    let sid = SessionId("s_quota_switch".into());
    seed_agent_session(&store, agent_id, &sid.0, "quota-worker", "claude").await;

    // Initial binding to acc_one.
    let mut map1 = BTreeMap::new();
    map1.insert("claude".into(), "acc_one".into());
    let resp = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map1.clone(), 1),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp.error.is_none(),
        "initial sync failed: {:?}",
        resp.error
    );

    // Mark session quota_exhausted with a future reset timer.
    quota_exhausted::report_quota_exhausted(
        &state,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid.clone(),
            agent_id: Some(agent_id.into()),
            agent_name: Some("quota-worker".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_one".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("5:09 AM".into()),
            retry_after_ms: Some(60_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: false,
            detected_at_ms: nexus_common::now(),
        },
    )
    .await;
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));

    // Re-syncing the exact same account must NOT clear quota_exhausted.
    let resp_same = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map1, 2),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp_same.error.is_none(),
        "same-account sync failed: {:?}",
        resp_same.error
    );
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));

    // Switching to acc_two with a padded agentId MUST canonicalize, clear quota_exhausted,
    // cancel its timer, and remove persisted state.
    let mut map2 = BTreeMap::new();
    map2.insert("claude".into(), "acc_two".into());
    let padded_agent_id = format!("  {agent_id}  ");
    let resp_switch = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": padded_agent_id,
            "providerId": " accounts ",
            "signedAttachments": sign_attachments(&sk, agent_id, map2.clone(), 3),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp_switch.error.is_none(),
        "switch sync failed: {:?}",
        resp_switch.error
    );
    assert!(quota_exhausted::active_for_session(&sid).is_none());
    assert!(!quota_exhausted::has_reset_timer(&sid));
    let persisted = DaemonState::new(&store)
        .list_quota_exhausted()
        .await
        .unwrap();
    assert!(persisted.iter().all(|r| r.session_id != sid.0));

    // Re-arm quota_exhausted and verify detach (empty attachments) with padded agentId lifts
    // in-memory state, cancels its timer, and deletes persisted state.
    quota_exhausted::report_quota_exhausted(
        &state,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid.clone(),
            agent_id: Some(agent_id.into()),
            agent_name: Some("quota-worker".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_two".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("5:30 AM".into()),
            retry_after_ms: Some(60_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: false,
            detected_at_ms: nexus_common::now(),
        },
    )
    .await;
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));
    let resp_detach = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": padded_agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, BTreeMap::new(), 4),
            "resolvedByHarness": {}
        }),
    )
    .await;
    assert!(
        resp_detach.error.is_none(),
        "detach sync failed: {:?}",
        resp_detach.error
    );
    assert!(quota_exhausted::active_for_session(&sid).is_none());
    assert!(!quota_exhausted::has_reset_timer(&sid));
    let persisted = DaemonState::new(&store)
        .list_quota_exhausted()
        .await
        .unwrap();
    assert!(persisted.iter().all(|r| r.session_id != sid.0));

    // Re-attach acc_two, re-arm quota_exhausted, and verify clear_provider with padded
    // providerId (" accounts ") lifts quota_exhausted, cancels its timer, and clears persisted state.
    let resp_reattach = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map2, 5),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp_reattach.error.is_none(),
        "reattach sync failed: {:?}",
        resp_reattach.error
    );
    quota_exhausted::report_quota_exhausted(
        &state,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid.clone(),
            agent_id: Some(agent_id.into()),
            agent_name: Some("quota-worker".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_two".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("6:00 AM".into()),
            retry_after_ms: Some(60_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: false,
            detected_at_ms: nexus_common::now(),
        },
    )
    .await;
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));

    let resp_clear = ipc_query(
        &state,
        "account_binding.clear_provider",
        json!({ "providerId": " accounts " }),
    )
    .await;
    assert!(
        resp_clear.error.is_none(),
        "clear_provider failed: {:?}",
        resp_clear.error
    );
    assert!(quota_exhausted::active_for_session(&sid).is_none());
    assert!(!quota_exhausted::has_reset_timer(&sid));
    let persisted = DaemonState::new(&store)
        .list_quota_exhausted()
        .await
        .unwrap();
    assert!(persisted.iter().all(|r| r.session_id != sid.0));
}

#[tokio::test]
async fn sync_response_read_failure_rolls_back_so_retry_clears_quota() {
    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &config);

    let sk = SigningKey::from_bytes(&[9u8; 32]);
    write_operator_pub(&nexus_home, &sk);

    let agent_id = "agt_01ROLLBACK";
    let sid = SessionId("s_quota_rollback".into());
    seed_agent_session(&store, agent_id, &sid.0, "rollback-worker", "claude").await;

    let mut map1 = BTreeMap::new();
    map1.insert("claude".into(), "acc_one".into());
    let resp1 = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map1, 1),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp1.error.is_none(),
        "initial sync failed: {:?}",
        resp1.error
    );

    quota_exhausted::report_quota_exhausted(
        &state,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid.clone(),
            agent_id: Some(agent_id.into()),
            agent_name: Some("rollback-worker".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_one".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("5:45 AM".into()),
            retry_after_ms: Some(60_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: false,
            detected_at_ms: nexus_common::now(),
        },
    )
    .await;
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));

    // Corrupt env_overrides_json after insert so in-txn response projection fails cleanly.
    store
        .identity_conn()
        .execute(
            "CREATE TRIGGER inject_sync_read_fail AFTER INSERT ON account_bindings \
             BEGIN UPDATE account_bindings SET env_overrides_json = 'not-json' \
             WHERE agent_id = NEW.agent_id AND harness = NEW.harness; END",
            (),
        )
        .await
        .unwrap();

    let mut map2 = BTreeMap::new();
    map2.insert("claude".into(), "acc_two".into());
    let resp_fail = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map2.clone(), 2),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(resp_fail.error.is_some(), "expected projection read error");

    // Verify full rollback: acc_one binding remains and quota state/timer stay intact.
    let kept = nexus_store::repos::AccountBindings::new(&store)
        .get(agent_id, None)
        .await
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].account_id, "acc_one");
    assert!(quota_exhausted::active_for_session(&sid).is_some());
    assert!(quota_exhausted::has_reset_timer(&sid));

    // Drop the trigger and retry the exact same switch: must commit and clear quota + timer + DB.
    store
        .identity_conn()
        .execute("DROP TRIGGER inject_sync_read_fail", ())
        .await
        .unwrap();
    let resp_retry = ipc_query(
        &state,
        "account_binding.sync",
        json!({
            "agentId": agent_id,
            "providerId": "accounts",
            "signedAttachments": sign_attachments(&sk, agent_id, map2, 2),
            "resolvedByHarness": {
                "claude": { "profileMode": "host_default", "status": "active" }
            }
        }),
    )
    .await;
    assert!(
        resp_retry.error.is_none(),
        "retry sync failed: {:?}",
        resp_retry.error
    );
    let updated = nexus_store::repos::AccountBindings::new(&store)
        .get(agent_id, None)
        .await
        .unwrap();
    assert_eq!(updated.len(), 1);
    assert_eq!(updated[0].account_id, "acc_two");
    assert!(quota_exhausted::active_for_session(&sid).is_none());
    assert!(!quota_exhausted::has_reset_timer(&sid));
    let persisted = DaemonState::new(&store)
        .list_quota_exhausted()
        .await
        .unwrap();
    assert!(persisted.iter().all(|r| r.session_id != sid.0));
}

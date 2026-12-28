//! T-1736: `account_binding.report_auth_probe` daemon IPC raises Needs-you sign-in items on
//! probe failure and clears `needs_setup`, resumes waiting sessions, and resolves Needs-you items
//! on verified success.

use std::sync::Arc;

use nexus::daemon::daemon_ipc::handle_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ids::SessionId;
use nexus_contracts::{DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier};
use nexus_store::repos::{AgentRuntimes, NewAgentRuntime, Sessions};
use nexus_store::Store;
use serde_json::json;

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("operator".into()),
        device_authority: None,
    }
}

fn agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("rover".into()),
        project: "default".into(),
        session_id: Some("s_rover".into()),
        agent_id: Some("a_rover".into()),
        runtime_id: Some("s_rover".into()),
        client_key: None,
        kind: Kind::Agent,
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("a_rover".into()),
        device_authority: None,
    }
}

#[tokio::test]
async fn report_auth_probe_raises_and_clears_sign_in_and_resumes_bound_agent() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let agent_id = "a_probe_claude";
    let sid = SessionId("s_probe_claude".into());
    let ts = nexus_common::now();
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, project, name, tier, created_at)
             VALUES (?1, 'default', 'probe-worker', 'agent', ?2)",
            (agent_id, ts),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, presence, created_at)
             VALUES (?1, ?2, 'probe-worker', 'claude', 'agent', 'agent', 'default', 'online', ?3)",
            (sid.0.as_str(), agent_id, ts),
        )
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("headed".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings
             (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
              env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
              signed_by, signature, updated_at)
             VALUES (?1, 'claude', 'acc_probe_claude', 'accounts', 'isolated', '{}',
                     '[]', 'owner@example.com', 'active', 1, '2026-12-21T00:00:00Z',
                     'test', 'sig', ?2)",
            (agent_id, ts),
        )
        .await
        .unwrap();

    let token = "test-token";

    // 1. Agent caller is rejected with FORBIDDEN (strict local operator only).
    let denied = handle_request(
        &state,
        token,
        DaemonIpcRequest {
            version: 1,
            request_id: "req_denied".into(),
            token: token.into(),
            caller: Some(agent_caller()),
            call: DaemonIpcCall::Query {
                method: "account_binding.report_auth_probe".into(),
                params: json!({
                    "harness": "claude",
                    "accountId": "acc_probe_claude",
                    "signedIn": false,
                    "reason": "401 unauthorized"
                }),
            },
        },
    )
    .await;
    assert!(
        denied.error.is_some(),
        "agent caller must be rejected: {denied:?}"
    );

    // 2. Local operator reports probe failure -> session marked needs_setup.
    let failed = handle_request(
        &state,
        token,
        DaemonIpcRequest {
            version: 1,
            request_id: "req_fail".into(),
            token: token.into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "account_binding.report_auth_probe".into(),
                params: json!({
                    "harness": "claude",
                    "accountId": "acc_probe_claude",
                    "signedIn": false,
                    "reason": "OAuth token revoked · Please run /login"
                }),
            },
        },
    )
    .await;
    assert!(
        failed.error.is_none(),
        "probe failure report must succeed: {failed:?}"
    );
    let affected = failed.result.as_ref().unwrap()["affectedSessions"]
        .as_array()
        .unwrap();
    assert_eq!(affected.len(), 1);
    assert_eq!(affected[0].as_str().unwrap(), sid.0);
    let sess_after_fail = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sess_after_fail.presence.as_deref(), Some("needs_setup"));

    // 3. Local operator reports verification success -> clears needs_setup back to online.
    let verified = handle_request(
        &state,
        token,
        DaemonIpcRequest {
            version: 1,
            request_id: "req_ok".into(),
            token: token.into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "account_binding.report_auth_probe".into(),
                params: json!({
                    "harness": "claude",
                    "accountId": "acc_probe_claude",
                    "signedIn": true,
                    "reason": "Account verified signed in"
                }),
            },
        },
    )
    .await;
    assert!(
        verified.error.is_none(),
        "probe verification success must succeed: {verified:?}"
    );
    let resumed = verified.result.as_ref().unwrap()["resumedSessions"]
        .as_array()
        .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].as_str().unwrap(), sid.0);

    let sess_after_verify = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sess_after_verify.presence.as_deref(), Some("online"));

    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

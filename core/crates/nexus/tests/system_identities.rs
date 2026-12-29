//! T-898 slice 1: SDK system identities (core registry, operator-only daemon IPC methods and
//! credential-bound `app` registration).
//!
//! A system identity is a durable `agents` row owned by the local operator, role `system`, tier
//! `system` (its own tier, all messaging and user abilities, no admin commands). It holds its OWN runtime credential (the identity's permission set) and acts as itself;
//! the owner's authority is only the cap and is never presented at request time.

// The composed daemon IPC future exceeds the default test crate layout depth.
#![recursion_limit = "256"]

use std::sync::Arc;

use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::{hash_runtime_credential, Config};
use nexus_contracts::{
    codes, AgentId, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind,
    RegisterRequest, Tier, Whoami, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    AgentCredentials, Agents, Metadata, MetadataEntity, NewAgent, NewAgentCredential, Sessions,
};
use nexus_store::Store;
use serde_json::{json, Value};

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

const METHODS: [&str; 5] = [
    "local.system.ensure",
    "local.system.list",
    "local.system.show",
    "local.system.revoke",
    "local.system.restore",
];

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

fn operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("transport".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn call(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: format!("rpc-{method}"),
            caller,
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
    )
    .await
}

async fn ok(state: &AppState, method: &str, params: Value) -> Value {
    let response = call(state, Some(operator()), method, params).await;
    assert!(
        response.error.is_none(),
        "{method} failed: {:?}",
        response.error
    );
    response.result.expect("result")
}

fn ensure_params(name: &str, path: &str, sha: &str) -> Value {
    json!({"name": name, "fingerprint": {"path": path, "sha256": sha}})
}

async fn ensure(state: &AppState, name: &str, sha: &str) -> Value {
    ok(
        state,
        "local.system.ensure",
        ensure_params(name, &format!("/opt/scripts/{name}.py"), sha),
    )
    .await
}

fn credential_of(value: &Value) -> Option<String> {
    value
        .get("credential")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn events(show: &Value) -> Vec<String> {
    show["activity"]
        .as_array()
        .expect("activity array")
        .iter()
        .map(|entry| entry["event"].as_str().expect("event").to_string())
        .collect()
}

fn app_register(name: &str, agent_id: &str, credential: Option<String>) -> RegisterRequest {
    RegisterRequest {
        agent_id: Some(AgentId(agent_id.into())),
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("harness-{name}"),
        project: "default".into(),
        client_key: format!("client-{name}"),
        runtime_credential: credential,
        tier: Tier::Agent,
        kind: Some(Kind::App),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

async fn registered_agent_caller(state: &AppState) -> DaemonIpcCaller {
    let registered = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("plain-agent".into()),
            harness: hid("other"),
            harness_session_id: "harness-plain-agent".into(),
            project: "default".into(),
            client_key: "client-plain-agent".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    DaemonIpcCaller {
        name: Some("plain-agent".into()),
        project: "default".into(),
        session_id: Some(registered.session_id.0.clone()),
        agent_id: registered.agent_id.as_ref().map(|id| id.0.clone()),
        runtime_id: Some(registered.session_id.0.clone()),
        client_key: Some("client-plain-agent".into()),
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

#[tokio::test]
async fn ensure_creates_once_then_reuses_and_returns_the_credential_only_once() {
    let state = state().await;
    let first = ensure(&state, "buildbox-watch", SHA_A).await;
    let agent_id = first["agentId"].as_str().expect("agentId").to_string();
    assert!(agent_id.starts_with("a_"), "{first}");
    assert_eq!(first["name"], "buildbox-watch");
    let secret = credential_of(&first).expect("first ensure mints the credential");

    let second = ensure(&state, "buildbox-watch", SHA_A).await;
    assert_eq!(second["agentId"], agent_id.as_str());
    assert_eq!(credential_of(&second), None, "{second}");

    // A durable agent row owned by the local operator, tier system (its own tier), role system.
    let row = Agents::new(&state.store)
        .find_by_id(&agent_id)
        .await
        .unwrap()
        .expect("identity row");
    assert_eq!(row.name.as_deref(), Some("buildbox-watch"));
    assert_eq!(row.tier, "system");
    assert_eq!(row.owner_session_id.as_deref(), Some("local-operator"));
    let metadata = Metadata::new(&state.store)
        .get("", MetadataEntity::Agent, &agent_id)
        .await
        .unwrap()
        .metadata;
    assert_eq!(metadata["role"], "system");

    // The identity's own credential: stored hashed, scoped with runtime:register, exactly one.
    let credentials = AgentCredentials::new(&state.store)
        .find_active(&agent_id)
        .await
        .unwrap();
    assert_eq!(credentials.len(), 1);
    assert_eq!(credentials[0].secret_hash, hash_runtime_credential(&secret));
    assert!(!credentials[0].secret_hash.contains(&secret));
    let scopes: Vec<String> = serde_json::from_str(&credentials[0].scopes_json).unwrap();
    assert!(
        scopes.iter().any(|scope| scope == "runtime:register"),
        "{scopes:?}"
    );

    let list = ok(&state, "local.system.list", Value::Null).await;
    assert_eq!(list.as_array().expect("list array").len(), 1, "{list}");
}

#[tokio::test]
async fn ensure_mints_a_fresh_credential_when_the_identity_has_none_active() {
    let state = state().await;
    let first = ensure(&state, "pm-notice", SHA_A).await;
    let agent_id = first["agentId"].as_str().unwrap().to_string();
    let credentials = AgentCredentials::new(&state.store);
    for credential in credentials.find_active(&agent_id).await.unwrap() {
        credentials.revoke(&credential.credential_id).await.unwrap();
    }
    let again = ensure(&state, "pm-notice", SHA_A).await;
    assert_eq!(again["agentId"], agent_id.as_str());
    let fresh = credential_of(&again).expect("missing credential is re-minted");
    assert_ne!(Some(fresh), credential_of(&first));
    assert_eq!(credentials.find_active(&agent_id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn fingerprint_change_is_recorded_and_never_rekeys() {
    let state = state().await;
    let first = ensure(&state, "stuck-watch", SHA_A).await;
    let changed = ensure(&state, "stuck-watch", SHA_B).await;
    assert_eq!(changed["agentId"], first["agentId"]);
    assert_eq!(credential_of(&changed), None);

    let show = ok(&state, "local.system.show", json!({"name": "stuck-watch"})).await;
    assert_eq!(show["agentId"], first["agentId"]);
    assert_eq!(show["fingerprint"]["sha256"], SHA_B);
    assert_eq!(show["fingerprint"]["path"], "/opt/scripts/stuck-watch.py");
    let recorded = events(&show);
    assert_eq!(
        recorded
            .iter()
            .filter(|event| *event == "fingerprint_changed")
            .count(),
        1,
        "{recorded:?}"
    );
    let entry = show["activity"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["event"] == "fingerprint_changed")
        .unwrap();
    assert_eq!(entry["from"]["sha256"], SHA_A);
    assert_eq!(entry["to"]["sha256"], SHA_B);

    // An unchanged fingerprint records nothing new.
    ensure(&state, "stuck-watch", SHA_B).await;
    let show = ok(&state, "local.system.show", json!({"name": "stuck-watch"})).await;
    assert_eq!(events(&show).len(), recorded.len());
    assert_eq!(
        Agents::new(&state.store)
            .find_all_by_name("stuck-watch")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn ensure_can_deliver_a_credential_after_the_first_record_write_failed() {
    let state = state().await;
    // Fail finalization only, after the pending marker and corresponding hash are durable.
    state
        .store
        .conn
        .execute_batch(
            r#"
        CREATE TRIGGER fixture_reject_first_system_record
        BEFORE UPDATE OF metadata_json ON agents
        WHEN NEW.name = 'record-write-fault'
          AND json_type(OLD.metadata_json, '$.nexusSystem.pendingMint') = 'text'
          AND json_extract(NEW.metadata_json, '$.nexusSystem.pendingMint') IS NULL
        BEGIN
            SELECT RAISE(ABORT, 'fixture rejected registry record write');
        END;
    "#,
        )
        .await
        .unwrap();
    let name = "record-write-fault";
    let params = ensure_params(name, "/opt/scripts/record-write-fault.py", SHA_A);
    let first = call(
        &state,
        Some(operator()),
        "local.system.ensure",
        params.clone(),
    )
    .await;
    assert!(
        first.error.is_some(),
        "the first ensure must not report success"
    );
    assert!(
        first.result.is_none(),
        "a failed call delivered no credential"
    );
    let row = Agents::new(&state.store)
        .find_all_by_name(name)
        .await
        .unwrap()
        .remove(0);
    let credentials = AgentCredentials::new(&state.store);
    let stranded = credentials.find_active(&row.agent_id).await.unwrap();
    assert_eq!(
        stranded.len(),
        1,
        "the injected failure must happen after hash creation"
    );
    let stranded_id = &stranded[0].credential_id;
    state
        .store
        .conn
        .execute_batch("DROP TRIGGER fixture_reject_first_system_record")
        .await
        .unwrap();

    let retry = ok(&state, "local.system.ensure", params).await;
    let agent_id = retry["agentId"].as_str().expect("stable identity");
    let secret = credential_of(&retry)
        .expect("retry must deliver a usable new credential, not merely an id");
    state
        .identity
        .register(app_register(name, agent_id, Some(secret)))
        .await
        .expect("recovered credential is valid for its own identity");
    assert_eq!(agent_id, row.agent_id);
    let active = credentials.find_active(agent_id).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_ne!(
        active[0].credential_id, *stranded_id,
        "only the unfinished mint is retired"
    );
}

#[tokio::test]
async fn list_show_revoke_restore_round_trip() {
    let state = state().await;
    let alpha = ensure(&state, "alpha", SHA_A).await;
    ensure(&state, "beta", SHA_B).await;
    let alpha_id = alpha["agentId"].as_str().unwrap().to_string();

    let list = ok(&state, "local.system.list", Value::Null).await;
    let list = list.as_array().expect("array");
    assert_eq!(list.len(), 2);
    for entry in list {
        assert_eq!(entry["state"], "active", "{entry}");
        assert!(
            entry["owner"].as_str().is_some_and(|o| !o.is_empty()),
            "{entry}"
        );
        assert!(entry["createdAt"].as_i64().is_some(), "{entry}");
        assert!(entry["fingerprint"]["sha256"].is_string(), "{entry}");
    }

    let revoked = ok(&state, "local.system.revoke", json!({"name": "alpha"})).await;
    assert_eq!(revoked["state"], "revoked");
    assert!(AgentCredentials::new(&state.store)
        .find_active(&alpha_id)
        .await
        .unwrap()
        .is_empty());
    let list = ok(&state, "local.system.list", Value::Null).await;
    let states: Vec<(String, String)> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["name"].as_str().unwrap().to_string(),
                entry["state"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert!(
        states.contains(&("alpha".into(), "revoked".into())),
        "{states:?}"
    );
    assert!(
        states.contains(&("beta".into(), "active".into())),
        "{states:?}"
    );

    let restored = ok(&state, "local.system.restore", json!({"name": "alpha"})).await;
    assert_eq!(restored["state"], "active");
    let again = ensure(&state, "alpha", SHA_A).await;
    assert_eq!(again["agentId"], alpha_id.as_str());
    assert!(
        credential_of(&again).is_some(),
        "restore then ensure mints a new credential: {again}"
    );

    let show = ok(&state, "local.system.show", json!({"name": "alpha"})).await;
    assert_eq!(show["state"], "active");
    assert_eq!(
        events(&show),
        vec![
            "created",
            "credential_minted",
            "revoked",
            "restored",
            "credential_minted"
        ]
    );

    let missing = call(
        &state,
        Some(operator()),
        "local.system.show",
        json!({"name": "nope"}),
    )
    .await;
    assert_eq!(missing.error.expect("not found").code, codes::NOT_FOUND);
}

#[tokio::test]
async fn revoked_identity_is_refused_and_not_recreated_by_ensure() {
    let state = state().await;
    let first = ensure(&state, "cron-job", SHA_A).await;
    ok(&state, "local.system.revoke", json!({"name": "cron-job"})).await;

    let refused = call(
        &state,
        Some(operator()),
        "local.system.ensure",
        ensure_params("cron-job", "/opt/scripts/cron-job.py", SHA_A),
    )
    .await;
    let error = refused.error.expect("revoked identity refuses ensure");
    assert!(error.message.contains("revoked"), "{error:?}");
    assert!(refused.result.is_none());

    let rows = Agents::new(&state.store)
        .find_all_by_name("cron-job")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].agent_id, first["agentId"].as_str().unwrap());
    assert!(AgentCredentials::new(&state.store)
        .find_active(&rows[0].agent_id)
        .await
        .unwrap()
        .is_empty());
    let show = ok(&state, "local.system.show", json!({"name": "cron-job"})).await;
    assert_eq!(show["state"], "revoked");
}

#[tokio::test]
async fn revoked_identity_keeps_its_last_seen_history() {
    let state = state().await;
    let name = "seen-app";
    let ensured = ensure(&state, name, SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap();
    state
        .identity
        .register(app_register(name, agent_id, credential_of(&ensured)))
        .await
        .unwrap();
    let active = ok(&state, "local.system.show", json!({"name": name})).await;
    let last_seen = active["lastSeenAt"]
        .as_i64()
        .expect("registration stamps last seen");

    ok(&state, "local.system.revoke", json!({"name": name})).await;
    let revoked = ok(&state, "local.system.show", json!({"name": name})).await;
    assert_eq!(revoked["state"], "revoked");
    assert_eq!(
        revoked["lastSeenAt"],
        json!(last_seen),
        "revocation does not erase historical activity"
    );
}

#[tokio::test]
async fn every_method_is_forbidden_without_operator_proof() {
    let state = state().await;
    ensure(&state, "guarded", SHA_A).await;
    let agent = registered_agent_caller(&state).await;
    let mut gateway_shaped = operator();
    gateway_shaped.client_key = Some("not-the-operator".into());
    for method in METHODS {
        let params = match method {
            "local.system.ensure" => ensure_params("guarded", "/opt/g.py", SHA_B),
            "local.system.list" => Value::Null,
            _ => json!({"name": "guarded"}),
        };
        for caller in [None, Some(agent.clone()), Some(gateway_shaped.clone())] {
            let response = call(&state, caller.clone(), method, params.clone()).await;
            let error = response
                .error
                .unwrap_or_else(|| panic!("{method} must be refused for {caller:?}"));
            assert_eq!(error.code, codes::FORBIDDEN, "{method}: {error:?}");
        }
    }
    // Nothing changed: still active with its original fingerprint and no extra activity.
    let show = ok(&state, "local.system.show", json!({"name": "guarded"})).await;
    assert_eq!(show["state"], "active");
    assert_eq!(show["fingerprint"]["sha256"], SHA_A);
    assert_eq!(events(&show), vec!["created", "credential_minted"]);
}

#[tokio::test]
async fn invalid_inputs_are_rejected_before_touching_the_store() {
    let state = state().await;
    let long = "x".repeat(300);
    for params in [
        json!({}),
        json!({"name": "", "fingerprint": {"path": "/a.py", "sha256": SHA_A}}),
        json!({"name": "  ", "fingerprint": {"path": "/a.py", "sha256": SHA_A}}),
        json!({"name": "bad\nname", "fingerprint": {"path": "/a.py", "sha256": SHA_A}}),
        json!({"name": long, "fingerprint": {"path": "/a.py", "sha256": SHA_A}}),
        json!({"name": "ok", "fingerprint": {"path": "relative.py", "sha256": SHA_A}}),
        json!({"name": "ok", "fingerprint": {"path": "", "sha256": SHA_A}}),
        json!({"name": "ok", "fingerprint": {"path": "/a.py", "sha256": SHA_A.to_uppercase()}}),
        json!({"name": "ok", "fingerprint": {"path": "/a.py", "sha256": "abc"}}),
        json!({"name": "ok", "fingerprint": {"path": "/a.py", "sha256": format!("{}g", &SHA_A[1..])}}),
        json!({"name": "ok"}),
    ] {
        let response = call(
            &state,
            Some(operator()),
            "local.system.ensure",
            params.clone(),
        )
        .await;
        let error = response
            .error
            .unwrap_or_else(|| panic!("accepted invalid ensure {params}"));
        assert_eq!(error.code, codes::INVALID_PARAMS, "{params}: {error:?}");
    }
    for method in [
        "local.system.show",
        "local.system.revoke",
        "local.system.restore",
    ] {
        let response = call(
            &state,
            Some(operator()),
            method,
            json!({"name": "bad\u{7}name"}),
        )
        .await;
        assert_eq!(
            response.error.expect("invalid name").code,
            codes::INVALID_PARAMS,
            "{method}"
        );
    }
    let list = ok(&state, "local.system.list", Value::Null).await;
    assert!(list.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn activity_ledger_is_bounded_to_the_last_fifty_entries() {
    let state = state().await;
    ensure(&state, "churn", SHA_A).await;
    for index in 0..60u32 {
        let sha = format!("{index:064x}");
        ensure(&state, "churn", &sha).await;
    }
    let show = ok(&state, "local.system.show", json!({"name": "churn"})).await;
    let activity = show["activity"].as_array().unwrap();
    assert_eq!(activity.len(), 50);
    let last = activity.last().unwrap();
    assert_eq!(last["event"], "fingerprint_changed");
    assert_eq!(last["to"]["sha256"], format!("{:064x}", 59));
}

#[tokio::test]
async fn upgrading_a_legacy_identity_preserves_its_issued_credential_after_activity_churn() {
    let state = state().await;
    let name = "legacy-churn";
    let original = ensure(&state, name, SHA_A).await;
    let agent_id = original["agentId"].as_str().unwrap();
    state
        .identity
        .register(app_register(name, agent_id, credential_of(&original)))
        .await
        .expect("the app was issued a working credential before upgrade");
    let credentials = AgentCredentials::new(&state.store);
    let before = credentials.find_active(agent_id).await.unwrap();
    assert_eq!(before.len(), 1);
    assert!(before[0].last_used_at.is_some());

    const CHANGES: u32 = 50;
    for index in 1..=CHANGES {
        ensure(&state, name, &format!("{index:064x}")).await;
    }
    // Keep the legitimate bounded activity history, but store it in the pre-upgrade shape.
    let legacy = Metadata::new(&state.store)
        .merge_patch(
            "",
            MetadataEntity::Agent,
            agent_id,
            &json!({"nexusSystem": {"credentialIds": null, "lastSeenAt": null}}),
            None,
        )
        .await
        .unwrap();
    let record = &legacy.metadata["nexusSystem"];
    assert!(record.get("credentialIds").is_none());
    let activity = record["activity"].as_array().unwrap();
    assert_eq!(activity.len(), CHANGES as usize);
    assert!(activity
        .iter()
        .all(|entry| entry["event"] == "fingerprint_changed"));

    let after_upgrade = ensure(&state, name, &format!("{CHANGES:064x}")).await;
    assert_eq!(after_upgrade["agentId"], agent_id);
    assert!(
        credential_of(&after_upgrade).is_none(),
        "an ordinary ensure after upgrading must not rotate a delivered credential"
    );
    let after = credentials.find_active(agent_id).await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].credential_id, before[0].credential_id);
}

#[tokio::test]
async fn ensure_preserves_an_independently_issued_credential_for_the_same_identity() {
    let state = state().await;
    let name = "separately-provisioned-worker";
    let original = ensure(&state, name, SHA_A).await;
    let agent_id = original["agentId"].as_str().unwrap();
    let credentials = AgentCredentials::new(&state.store);
    // The existing authorized admin issuer uses this row shape, with no system-mint metadata.
    let admin_issued_id = "cred_admin_provisioned_fixture";
    credentials
        .create_hash(NewAgentCredential {
            credential_id: admin_issued_id.into(),
            agent_id: agent_id.into(),
            secret_hash: hash_runtime_credential("in-memory-admin-credential-fixture"),
            purpose: Some("provisioned-worker".into()),
            label: Some("worker credential".into()),
            scopes_json: r#"["runtime:register"]"#.into(),
            metadata_json: None,
        })
        .await
        .unwrap();
    assert_eq!(credentials.find_active(agent_id).await.unwrap().len(), 2);

    let again = ensure(&state, name, SHA_B).await;
    assert_eq!(again["agentId"], agent_id);
    assert!(
        credential_of(&again).is_none(),
        "fingerprint refresh is not a rotation"
    );
    assert!(
        credentials
            .find_active(agent_id)
            .await
            .unwrap()
            .iter()
            .any(|credential| credential.credential_id == admin_issued_id),
        "ensure must not revoke an independently issued credential"
    );
}

#[tokio::test]
async fn ensure_can_mint_when_an_independent_credential_cannot_register() {
    let state = state().await;
    let name = "independently-scoped-worker";
    let original = ensure(&state, name, SHA_A).await;
    let agent_id = original["agentId"].as_str().unwrap();
    let credentials = AgentCredentials::new(&state.store);
    let original_active = credentials.find_active(agent_id).await.unwrap();
    assert_eq!(original_active.len(), 1);
    credentials
        .revoke(&original_active[0].credential_id)
        .await
        .unwrap();

    // This is an ordinary independently issued credential, scoped to a different capability.
    let independent_id = "cred_independent_read_fixture";
    credentials
        .create_hash(NewAgentCredential {
            credential_id: independent_id.into(),
            agent_id: agent_id.into(),
            secret_hash: hash_runtime_credential("in-memory-independent-read-fixture"),
            purpose: None,
            label: None,
            scopes_json: r#"["message:read"]"#.into(),
            metadata_json: None,
        })
        .await
        .unwrap();

    let retried = ensure(&state, name, SHA_A).await;
    assert_eq!(retried["agentId"], agent_id);
    let new_credential = credential_of(&retried).expect(
        "ensure must deliver a usable runtime credential when no active credential can register",
    );
    state
        .identity
        .register(app_register(name, agent_id, Some(new_credential)))
        .await
        .expect("the replacement credential must register its own identity");
    let active = credentials.find_active(agent_id).await.unwrap();
    assert_eq!(active.len(), 2);
    assert!(
        active
            .iter()
            .any(|credential| credential.credential_id == independent_id),
        "the independently scoped credential must not be revoked"
    );
}

#[tokio::test]
async fn default_script_name_can_be_a_normal_nested_absolute_path() {
    let state = state().await;
    let path = "/home/worker/projects/egregore/labs/automation/fixtures/integration/desktop-platform/observability/presence-and-runtime/reporting/scripts/watch-status.py";
    assert!(path.len() > 128);
    let first = ok(
        &state,
        "local.system.ensure",
        ensure_params(path, path, SHA_A),
    )
    .await;
    let again = ok(
        &state,
        "local.system.ensure",
        ensure_params(path, path, SHA_A),
    )
    .await;
    assert_eq!(first["name"], path);
    assert_eq!(first["agentId"], again["agentId"]);
}

#[tokio::test]
async fn long_default_names_map_to_stable_distinct_keys_and_explicit_long_names_are_rejected() {
    let state = state().await;
    let dir = "/home/worker/projects/egregore/labs/automation/fixtures/integration/desktop-platform/observability/presence-and-runtime/reporting/scripts";
    let (a, b) = (format!("{dir}/a/watch.py"), format!("{dir}/b/watch.py"));
    let first = ok(&state, "local.system.ensure", ensure_params(&a, &a, SHA_A)).await;
    let again = ok(&state, "local.system.ensure", ensure_params(&a, &a, SHA_A)).await;
    let other = ok(&state, "local.system.ensure", ensure_params(&b, &b, SHA_A)).await;
    assert_eq!(
        first["agentId"], again["agentId"],
        "same path, same identity"
    );
    assert_ne!(
        first["agentId"], other["agentId"],
        "different paths never collide"
    );
    let show = ok(&state, "local.system.show", json!({"name": a})).await;
    assert_eq!(show["agentId"], first["agentId"]);
    ok(&state, "local.system.revoke", json!({"name": a})).await;
    let long = "x".repeat(129);
    let rejected = call(
        &state,
        Some(operator()),
        "local.system.ensure",
        ensure_params(&long, "/opt/scripts/x.py", SHA_A),
    )
    .await;
    assert!(
        rejected.error.is_some(),
        "explicit over-limit names stay rejected"
    );
}

#[tokio::test]
async fn stranded_credential_recovery_leaves_other_identities_credentials_alone() {
    let state = state().await;
    let other = ensure(&state, "bystander", SHA_A).await;
    let other_id = other["agentId"].as_str().unwrap();
    state
        .store
        .conn
        .execute_batch(
            r#"
        CREATE TRIGGER fixture_reject_stranded
        BEFORE UPDATE OF metadata_json ON agents
        WHEN NEW.name = 'stranded-app' AND json_type(NEW.metadata_json, '$.nexusSystem') = 'object'
        BEGIN SELECT RAISE(ABORT, 'fixture'); END;
    "#,
        )
        .await
        .unwrap();
    let params = ensure_params("stranded-app", "/opt/scripts/stranded-app.py", SHA_A);
    assert!(call(
        &state,
        Some(operator()),
        "local.system.ensure",
        params.clone()
    )
    .await
    .error
    .is_some());
    state
        .store
        .conn
        .execute_batch("DROP TRIGGER fixture_reject_stranded")
        .await
        .unwrap();
    let retry = ok(&state, "local.system.ensure", params.clone()).await;
    assert!(credential_of(&retry).is_some());
    let next = ok(&state, "local.system.ensure", params).await;
    assert!(
        credential_of(&next).is_none(),
        "a recorded credential is never replaced"
    );
    assert_eq!(
        AgentCredentials::new(&state.store)
            .find_active(other_id)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn minted_credential_lets_an_app_registration_act_as_the_system_identity() {
    let state = state().await;
    let ensured = ensure(&state, "buildbox-watch", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let secret = credential_of(&ensured).unwrap();

    let registered = state
        .identity
        .register(app_register("buildbox-watch", &agent_id, Some(secret)))
        .await
        .expect("credential-bound app registration");
    let session = Sessions::new(&state.store)
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .expect("app session");
    assert_eq!(session.kind, "local.app");
    assert_eq!(session.tier, "system");
    assert_eq!(session.agent_id.as_deref(), Some(agent_id.as_str()));

    let app_caller = DaemonIpcCaller {
        name: Some("buildbox-watch".into()),
        project: "default".into(),
        session_id: Some(registered.session_id.0.clone()),
        agent_id: None,
        runtime_id: Some(registered.session_id.0.clone()),
        client_key: Some("client-buildbox-watch".into()),
        kind: Kind::App,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::System,
        device_authority: None,
    };
    let response = call(&state, Some(app_caller.clone()), "whoami", Value::Null).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let whoami: Whoami = serde_json::from_value(response.result.unwrap()).unwrap();
    assert_eq!(whoami.name.as_deref(), Some("buildbox-watch"));
    assert_eq!(whoami.session_id, registered.session_id);
    assert_eq!(whoami.tier, Tier::System);
    assert_ne!(whoami.session_id.0, "local-operator");

    // It acts as itself, not as its owner: operator-only methods stay closed to it.
    for method in ["local.operator.token", "local.system.list"] {
        let response = call(&state, Some(app_caller.clone()), method, Value::Null).await;
        assert_eq!(
            response
                .error
                .expect("system identity is not the owner")
                .code,
            codes::FORBIDDEN,
            "{method}"
        );
    }

    let list = ok(&state, "local.system.list", Value::Null).await;
    assert!(
        list[0]["lastSeenAt"].as_i64().is_some(),
        "registration stamps last seen: {list}"
    );
    assert_eq!(
        whoami.agent_id,
        Some(AgentId(agent_id)),
        "whoami reports the app's established durable identity"
    );
}

#[tokio::test]
async fn system_app_registration_returns_its_established_durable_id() {
    let state = state().await;
    let name = "receipt-app";
    let ensured = ensure(&state, name, SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap();

    let registered = state
        .identity
        .register(app_register(name, agent_id, credential_of(&ensured)))
        .await
        .expect("credential-bound app registration");

    assert_eq!(registered.agent_id, Some(AgentId(agent_id.into())));
}

#[tokio::test]
async fn system_app_same_key_registration_preserves_its_durable_binding() {
    let state = state().await;
    let name = "resume-app";
    let ensured = ensure(&state, name, SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap();
    let request = app_register(name, agent_id, credential_of(&ensured));

    let initial = state
        .identity
        .register(request.clone())
        .await
        .expect("credential-bound app registration");
    let sessions = Sessions::new(&state.store);
    let initial_row = sessions
        .find_by_session_id(&initial.session_id)
        .await
        .unwrap()
        .expect("initial app session");
    assert_eq!(initial_row.agent_id.as_deref(), Some(agent_id));

    let resumed = state
        .identity
        .register(request)
        .await
        .expect("credential-bound app re-registration");
    assert_eq!(resumed.session_id, initial.session_id);
    let resumed_row = sessions
        .find_by_session_id(&resumed.session_id)
        .await
        .unwrap()
        .expect("resumed app session");
    assert_eq!(resumed_row.kind, "local.app");
    assert_eq!(resumed_row.tier, "system");
    assert_eq!(
        resumed_row.agent_id.as_deref(),
        Some(agent_id),
        "successful re-registration must preserve the session's durable identity"
    );
}

#[tokio::test]
async fn app_registration_cannot_bind_an_id_without_a_verified_credential() {
    let state = state().await;
    let ensured = ensure(&state, "no-cred", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let secret = credential_of(&ensured).unwrap();

    let missing = state
        .identity
        .register(app_register("no-cred", &agent_id, None))
        .await
        .expect_err("app without credential cannot bind an agent_id");
    assert!(
        missing
            .message
            .contains("only agent registrations may bind an agent_id"),
        "{missing:?}"
    );

    let wrong = state
        .identity
        .register(app_register(
            "no-cred",
            &agent_id,
            Some("nexus_rt_wrong".into()),
        ))
        .await
        .expect_err("app with a wrong credential cannot bind");
    assert_eq!(wrong.code, codes::UNAUTHORIZED, "{wrong:?}");

    // A valid credential does not let a human registration bind an id.
    let mut human = app_register("no-cred", &agent_id, Some(secret.clone()));
    human.kind = Some(Kind::Human);
    let human = state
        .identity
        .register(human)
        .await
        .expect_err("human cannot bind an agent_id");
    assert!(
        human
            .message
            .contains("only agent registrations may bind an agent_id"),
        "{human:?}"
    );

    // A system identity never registers as admin.
    let mut admin = app_register("no-cred", &agent_id, Some(secret));
    admin.tier = Tier::Admin;
    state
        .identity
        .register(admin)
        .await
        .expect_err("system identity cannot claim admin tier");

    // A credential of an ordinary (non-system) agent does not let an app bind that agent.
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_ordinary".into(),
            project: "default".into(),
            name: Some("ordinary".into()),
            default_harness: None,
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentCredentials::new(&state.store)
        .create_hash(NewAgentCredential {
            credential_id: "cred_ordinary".into(),
            agent_id: "a_ordinary".into(),
            secret_hash: hash_runtime_credential("nexus_rt_ordinary"),
            purpose: None,
            label: None,
            scopes_json: r#"["runtime:register"]"#.into(),
            metadata_json: None,
        })
        .await
        .unwrap();
    state
        .identity
        .register(app_register(
            "ordinary",
            "a_ordinary",
            Some("nexus_rt_ordinary".into()),
        ))
        .await
        .expect_err("app cannot bind a non-system agent");

    for name in ["no-cred", "ordinary"] {
        assert!(Sessions::new(&state.store)
            .find_by_client_key_any_project(&format!("client-{name}"))
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn revoked_identity_credential_can_no_longer_register() {
    let state = state().await;
    let ensured = ensure(&state, "revoked-app", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let secret = credential_of(&ensured).unwrap();
    ok(
        &state,
        "local.system.revoke",
        json!({"name": "revoked-app"}),
    )
    .await;
    let error = state
        .identity
        .register(app_register("revoked-app", &agent_id, Some(secret)))
        .await
        .expect_err("revoked credential cannot register");
    assert_eq!(error.code, codes::UNAUTHORIZED, "{error:?}");
}

#[tokio::test]
async fn revoke_cuts_off_a_live_registered_system_session() {
    let state = state().await;
    let ensured = ensure(&state, "live-app", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let secret = credential_of(&ensured).unwrap();
    let registered = state
        .identity
        .register(app_register("live-app", &agent_id, Some(secret)))
        .await
        .unwrap();
    ok(&state, "local.system.revoke", json!({"name": "live-app"})).await;
    let session = Sessions::new(&state.store)
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.client_key, None,
        "revoke invalidates the live session's client key"
    );
}

#[tokio::test]
async fn owner_restored_app_can_register_again_with_its_fresh_credential() {
    let state = state().await;
    let name = "owner-restored-app";
    let ensured = ensure(&state, name, SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap();
    state
        .identity
        .register(app_register(name, agent_id, credential_of(&ensured)))
        .await
        .expect("first legitimate registration");

    ok(&state, "local.system.revoke", json!({"name": name})).await;
    ok(&state, "local.system.restore", json!({"name": name})).await;
    let restored = ensure(&state, name, SHA_A).await;
    assert_eq!(restored["agentId"], agent_id);
    let secret = credential_of(&restored).expect("owner restore gives the app its next credential");
    let response = state
        .identity
        .register(app_register(name, agent_id, Some(secret)))
        .await;
    assert!(
        response.is_ok(),
        "restored identity could not reconnect: {:?}",
        response.err()
    );
}

/// Creating the row and writing its system record are two writes. A crash between them leaves a
/// row with role `system` and the local-operator owner but no record. The next ensure must
/// complete that identity, not block its name forever.
#[tokio::test]
async fn ensure_completes_a_half_created_identity_instead_of_blocking_its_name() {
    let state = state().await;
    let sha = "a".repeat(64);
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_halfmade".into(),
            project: "default".into(),
            name: Some("half-made".into()),
            default_harness: None,
            role: Some("system".into()),
            tier: Some("agent".into()),
            owner: Some(nexus_store::repos::AgentOwner {
                name: "Local Operator".into(),
                project: "default".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
            }),
        })
        .await
        .unwrap();
    let ensured = ensure(&state, "half-made", &sha).await;
    assert_eq!(ensured["agentId"], "a_halfmade", "{ensured}");
    assert!(
        credential_of(&ensured).is_some(),
        "the completed identity gets its credential: {ensured}"
    );
    let shown = ok(&state, "local.system.show", json!({"name": "half-made"})).await;
    assert_eq!(shown["state"], "active", "{shown}");
}

/// A row that merely shares the name, without role `system` and the operator owner, still
/// refuses: completion never adopts someone else's identity.
#[tokio::test]
async fn ensure_never_adopts_a_same_named_non_system_row() {
    let state = state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_someone".into(),
            project: "default".into(),
            name: Some("taken".into()),
            default_harness: None,
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let response = call(
        &state,
        Some(operator()),
        "local.system.ensure",
        ensure_params("taken", "/opt/scripts/taken.py", &"b".repeat(64)),
    )
    .await;
    assert!(
        response.error.is_some(),
        "a non-system row with the same name must not be adopted"
    );
}

// ---------------------------------------------------------------------------------------------
// System tier: a system identity has its own tier, `system`, separate from `agent`
// and `admin`. It may use every messaging path (any thread, DMs across policy groups) and never
// the admin commands. Only `local.system.ensure` creates it.
// ---------------------------------------------------------------------------------------------

fn local_operator_caller() -> nexus_contracts::Caller {
    nexus_contracts::Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("local-operator".into()),
        name: "Local Operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn plain_register(name: &str, tier: Tier, kind: Kind) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("harness-{name}"),
        project: "default".into(),
        client_key: format!("client-{name}"),
        runtime_credential: None,
        tier,
        kind: Some(kind),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

/// Ensure a system identity and register its app session; returns its resolved caller.
async fn system_caller(state: &AppState, name: &str) -> nexus_contracts::Caller {
    let ensured = ensure(state, name, SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    state
        .identity
        .register(app_register(name, &agent_id, credential_of(&ensured)))
        .await
        .expect("credential-bound app registration");
    state
        .identity
        .resolve("default", name)
        .await
        .expect("resolve system identity")
}

#[tokio::test]
async fn system_identity_resolves_with_its_own_tier_and_fails_the_admin_gate() {
    let state = state().await;
    let caller = system_caller(&state, "tier-check").await;
    assert_eq!(caller.tier, Tier::System);
    assert!(nexus_identity::tier_guard(&caller, Tier::Agent).is_ok());
    assert!(
        nexus_identity::tier_guard(&caller, Tier::Admin).is_err(),
        "the system tier never passes an admin gate"
    );
}

#[tokio::test]
async fn system_app_registration_may_request_tier_system_and_is_stored_as_system() {
    let state = state().await;
    let ensured = ensure(&state, "new-sdk", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let mut request = app_register("new-sdk", &agent_id, credential_of(&ensured));
    request.tier = Tier::System;
    let registered = state
        .identity
        .register(request)
        .await
        .expect("an SDK that asks for tier system is accepted");
    let session = Sessions::new(&state.store)
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.tier, "system");
}

#[tokio::test]
async fn only_a_system_identity_can_hold_tier_system() {
    let state = state().await;
    for kind in [Kind::Agent, Kind::Human, Kind::App] {
        let name = format!("claims-system-{kind:?}").to_lowercase();
        state
            .identity
            .register(plain_register(&name, Tier::System, kind))
            .await
            .expect_err("an ordinary registration cannot claim tier system");
        assert!(Sessions::new(&state.store)
            .find_by_client_key_any_project(&format!("client-{name}"))
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn a_tier_grant_can_neither_mint_system_nor_retier_a_system_identity() {
    let state = state().await;
    let plain = state
        .identity
        .register(plain_register("plain-target", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    let operator = local_operator_caller();
    state
        .grant_agent_tier(
            &operator,
            nexus_contracts::GrantTierRequest {
                agent_id: plain.agent_id.clone(),
                name: "plain-target".into(),
                tier: Tier::System,
            },
        )
        .await
        .expect_err("tier system is never granted; only ensure creates it");
    let plain_row = Agents::new(&state.store)
        .find_by_id(&plain.agent_id.unwrap().0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(plain_row.tier, "agent");

    let ensured = ensure(&state, "no-retier", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    for tier in [Tier::Admin, Tier::Agent] {
        state
            .grant_agent_tier(
                &operator,
                nexus_contracts::GrantTierRequest {
                    agent_id: Some(AgentId(agent_id.clone())),
                    name: "no-retier".into(),
                    tier,
                },
            )
            .await
            .expect_err("a system identity's tier is not grantable (admin needs a declared grant)");
    }
    let row = Agents::new(&state.store)
        .find_by_id(&agent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.tier, "system");
}

#[tokio::test]
async fn ensure_upgrades_a_legacy_agent_tier_identity_and_its_session_to_system() {
    let state = state().await;
    let ensured = ensure(&state, "legacy", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let request = app_register("legacy", &agent_id, credential_of(&ensured));
    let registered = state.identity.register(request.clone()).await.unwrap();
    // Slices 1-2 wrote tier agent; simulate such an identity and its live session.
    Agents::new(&state.store)
        .set_tier(&agent_id, "agent")
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_tier(&registered.session_id, "agent")
        .await
        .unwrap();

    ensure(&state, "legacy", SHA_A).await;
    let row = Agents::new(&state.store)
        .find_by_id(&agent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.tier, "system", "ensure upgrades the identity row");

    // The old SDK still asks for tier agent; the re-registration lands as system.
    let resumed = state.identity.register(request).await.unwrap();
    let session = Sessions::new(&state.store)
        .find_by_session_id(&resumed.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.tier, "system");
}

#[tokio::test]
async fn completing_a_half_created_identity_sets_tier_system() {
    let state = state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_half_tier".into(),
            project: "default".into(),
            name: Some("half-tier".into()),
            default_harness: None,
            role: Some("system".into()),
            tier: Some("agent".into()),
            owner: Some(nexus_store::repos::AgentOwner {
                name: "Local Operator".into(),
                project: "default".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
            }),
        })
        .await
        .unwrap();
    ensure(&state, "half-tier", SHA_A).await;
    let row = Agents::new(&state.store)
        .find_by_id("a_half_tier")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.tier, "system");
}

#[tokio::test]
async fn system_identity_dms_across_policy_groups_and_posts_to_any_thread() {
    let state = state().await;
    let blake = state
        .identity
        .register(plain_register("blake", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    state
        .identity
        .register(plain_register("bianca", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    nexus_store::repos::AgentGroups::new(&state.store)
        .assign(
            "default",
            "backend",
            blake.agent_id.as_ref().unwrap(),
            "blake",
        )
        .await
        .unwrap();
    let blake_caller = state.identity.resolve("default", "blake").await.unwrap();
    state
        .bus
        .create_thread(
            &blake_caller,
            nexus_contracts::CreateThreadRequest {
                name: "private-lane".into(),
                members: vec!["bianca".into()],
            },
        )
        .await
        .unwrap();

    let system = system_caller(&state, "daily-reminder").await;
    nexus_store::repos::AgentGroups::new(&state.store)
        .assign(
            "default",
            "scripts",
            system
                .agent_id
                .as_ref()
                .expect("system caller has its durable id"),
            "daily-reminder",
        )
        .await
        .unwrap();
    let send = |to: nexus_contracts::SendTarget, body: &str| nexus_contracts::SendRequest {
        to,
        summary: None,
        body: body.into(),
        mention: vec![],
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    };
    state
        .bus
        .send(
            &system,
            send(
                nexus_contracts::SendTarget::dm_name("blake"),
                "reminder across groups",
            ),
        )
        .await
        .expect("a system identity DMs across policy groups");
    state
        .bus
        .send(
            &system,
            send(
                nexus_contracts::SendTarget::Post {
                    thread: "private-lane".into(),
                },
                "reminder into a lane",
            ),
        )
        .await
        .expect("a system identity posts to any thread");

    // Control: an ordinary agent in another group is still refused both.
    state
        .identity
        .register(plain_register("roman", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    let roman = state.identity.resolve("default", "roman").await.unwrap();
    nexus_store::repos::AgentGroups::new(&state.store)
        .assign(
            "default",
            "scripts",
            roman.agent_id.as_ref().unwrap(),
            "roman",
        )
        .await
        .unwrap();
    state
        .bus
        .send(
            &roman,
            send(nexus_contracts::SendTarget::dm_name("blake"), "agent dm"),
        )
        .await
        .expect_err("an agent still needs a shared group");
    state
        .bus
        .send(
            &roman,
            send(
                nexus_contracts::SendTarget::Post {
                    thread: "private-lane".into(),
                },
                "agent post",
            ),
        )
        .await
        .expect_err("an agent still needs thread membership");
}

// Owner 12-10, list A (automatic for a system identity, no declaration): thread management,
// reading what the user can see except other agents' DMs, and prompting/interrupting agents.

#[tokio::test]
async fn system_identity_renames_threads_and_an_agent_still_cannot() {
    let state = state().await;
    state
        .identity
        .register(plain_register("blake", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    let blake = state.identity.resolve("default", "blake").await.unwrap();
    state
        .bus
        .create_thread(
            &blake,
            nexus_contracts::CreateThreadRequest {
                name: "lane-a".into(),
                members: vec![],
            },
        )
        .await
        .unwrap();
    let rename = |name: &str, new_name: &str| nexus_contracts::RenameThreadRequest {
        name: name.into(),
        new_name: new_name.into(),
    };
    state
        .bus
        .rename_thread(&blake, rename("lane-a", "lane-b"))
        .await
        .expect_err("an agent still cannot rename threads");
    let system = system_caller(&state, "thread-keeper").await;
    state
        .bus
        .rename_thread(&system, rename("lane-a", "lane-b"))
        .await
        .expect("a system identity renames threads");

    // The daemon's own `thread.rename` method applies the same rule.
    let rpc = |caller: nexus_contracts::Caller, from: &str, to: &str| {
        let state = state.clone();
        let params = serde_json::to_value(rename(from, to)).unwrap();
        async move {
            nexus::daemon::dispatch(
                &state,
                Some(caller),
                nexus_contracts::Request {
                    jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
                    id: Some(nexus_contracts::RequestId::Num(1)),
                    method: "thread.rename".into(),
                    params: Some(params),
                },
            )
            .await
        }
    };
    assert!(rpc(blake, "lane-b", "lane-c").await.error.is_some());
    let renamed = rpc(system, "lane-b", "lane-c").await;
    assert!(renamed.error.is_none(), "{:?}", renamed.error);
}

#[tokio::test]
async fn system_identity_may_prompt_and_interrupt_any_agent_without_a_grant() {
    use nexus::daemon::services::acp_session::authorize;
    let state = state().await;
    let target = state
        .identity
        .register(plain_register("worker", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    let target_agent = target.agent_id.clone().unwrap().0;
    state
        .identity
        .register(plain_register("bystander", Tier::Agent, Kind::Agent))
        .await
        .unwrap();
    let bystander = state
        .identity
        .resolve("default", "bystander")
        .await
        .unwrap();
    authorize(
        &state.store,
        &bystander,
        &target_agent,
        &target.session_id,
        true,
    )
    .await
    .expect_err("an agent without a grant cannot control another agent");

    let system = system_caller(&state, "nudger").await;
    for write in [false, true] {
        authorize(
            &state.store,
            &system,
            &target_agent,
            &target.session_id,
            write,
        )
        .await
        .expect("a system identity observes and controls agents without a grant");
    }
}

// T-1234: a registered caller's kind and tier come from its registered session, never from what
// the client asserts. An over-claim gains nothing; an under-claim (an older SDK or CLI that
// does not know its tier) is not refused.

async fn whoami_as(state: &AppState, caller: DaemonIpcCaller) -> Whoami {
    let response = call(state, Some(caller), "whoami", Value::Null).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    serde_json::from_value(response.result.unwrap()).unwrap()
}

#[tokio::test]
async fn a_registered_callers_kind_and_tier_come_from_its_session() {
    let state = state().await;
    let agent = registered_agent_caller(&state).await;
    let over_claim = DaemonIpcCaller {
        kind: Kind::Human,
        tier: Tier::Admin,
        ..agent.clone()
    };
    assert_eq!(
        whoami_as(&state, over_claim.clone()).await.tier,
        Tier::Agent
    );
    let refused = call(&state, Some(over_claim), "local.system.list", Value::Null).await;
    assert_eq!(
        refused.error.expect("still not the operator").code,
        codes::FORBIDDEN
    );

    let ensured = ensure(&state, "under-claim", SHA_A).await;
    let agent_id = ensured["agentId"].as_str().unwrap().to_string();
    let registered = state
        .identity
        .register(app_register(
            "under-claim",
            &agent_id,
            credential_of(&ensured),
        ))
        .await
        .unwrap();
    let under_claim = DaemonIpcCaller {
        name: Some("under-claim".into()),
        project: "default".into(),
        session_id: Some(registered.session_id.0.clone()),
        agent_id: None,
        runtime_id: Some(registered.session_id.0.clone()),
        client_key: Some("client-under-claim".into()),
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };
    assert_eq!(whoami_as(&state, under_claim).await.tier, Tier::System);
}

/// T-1296: a privileged agent (a registered agent granted the admin tier) has operator authority
/// over system identities except `ensure`, which mints a credential; it never reaches daemon
/// shutdown or act-as-the-human methods. Its authority comes from the registered session, not the
/// tier the client claims.
#[tokio::test]
async fn privileged_agent_controls_system_identities_but_never_ensures_or_shuts_down() {
    let state = state().await;
    ensure(&state, "guarded", SHA_A).await;
    let mut agent = registered_agent_caller(&state).await;

    // Before the grant, the same caller claiming the admin tier is still refused.
    let mut claimed = agent.clone();
    claimed.tier = Tier::Admin;
    let refused = call(&state, Some(claimed), "local.system.list", Value::Null).await;
    assert_eq!(refused.error.map(|e| e.code), Some(codes::FORBIDDEN));

    let operator_rpc = nexus_contracts::Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    state
        .grant_agent_tier(
            &operator_rpc,
            nexus_contracts::GrantTierRequest {
                agent_id: None,
                name: "plain-agent".into(),
                tier: Tier::Admin,
            },
        )
        .await
        .expect("the operator grants the admin tier");
    agent.tier = Tier::Admin;

    for (method, params) in [
        ("local.system.list", Value::Null),
        ("local.system.show", json!({"name": "guarded"})),
        ("local.system.revoke", json!({"name": "guarded"})),
        ("local.system.restore", json!({"name": "guarded"})),
    ] {
        let response = call(&state, Some(agent.clone()), method, params).await;
        assert!(response.error.is_none(), "{method}: {:?}", response.error);
    }
    for (method, params) in [
        (
            "local.system.ensure",
            ensure_params("guarded", "/opt/g.py", SHA_B),
        ),
        ("local.daemon.shutdown", Value::Null),
        (
            "local.caller.resolve",
            json!({"clientKey": "client-plain-agent"}),
        ),
    ] {
        let response = call(&state, Some(agent.clone()), method, params).await;
        let error = response
            .error
            .unwrap_or_else(|| panic!("{method} must stay with the human operator"));
        assert!(
            error.code == codes::FORBIDDEN || error.code == codes::UNAUTHORIZED,
            "{method}: {error:?}"
        );
    }
    let show = ok(&state, "local.system.show", json!({"name": "guarded"})).await;
    assert_eq!(
        show["fingerprint"]["sha256"], SHA_A,
        "the refused ensure changed nothing"
    );
}

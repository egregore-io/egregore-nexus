use std::sync::Arc;

use crate::daemon::{dispatch, AppState};
use nexus_agent::adapter::provider_limit::classify_structured_provider_payload;
use nexus_common::Config;
use nexus_contracts::{
    AgentCreateRequest, AgentCreateResponse, Caller, ContractError, HarnessId, InjectError,
    ProviderLimit, ProviderLimitReason, Request, RequestId, ResetHint, SessionId,
    SpawnIdentityPolicy, SpawnRequest, Tier,
};
use nexus_store::repos::{Agents, Sessions};
use nexus_store::DaemonStore;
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

fn raw_rpc_req(method: &str, params: Value) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(params),
    }
}

#[test]
fn provider_limit_contract_error_includes_reset_at_ms_and_rfc3339_parses() {
    let reset_unix_ms = 1_798_052_400_000_i64; // 2026-12-23T19:00:00Z
    let err = ContractError::from(InjectError::ProviderLimit(ProviderLimit {
        harness: HarnessId::new("opencode").unwrap(),
        session: SessionId("s_limit_1".into()),
        reason: ProviderLimitReason::RateLimit,
        reset_hint: Some(ResetHint {
            unix_ms: reset_unix_ms,
        }),
        provider: Some("opencode".into()),
        model: Some("opencode/big-pickle".into()),
        source: "acp.prompt".into(),
    }));
    assert_eq!(
        err.message,
        format!("HarnessId(\"opencode\") provider limit for s_limit_1 (RateLimit); reset_at_ms={reset_unix_ms}")
    );

    let without_reset = ContractError::from(InjectError::ProviderLimit(ProviderLimit {
        harness: HarnessId::new("claude").unwrap(),
        session: SessionId("s_limit_2".into()),
        reason: ProviderLimitReason::UsageLimit,
        reset_hint: None,
        provider: None,
        model: None,
        source: "acp.prompt".into(),
    }));
    assert_eq!(
        without_reset.message,
        "HarnessId(\"claude\") provider limit for s_limit_2 (UsageLimit)"
    );

    // Structured payload with RFC 3339 reset timestamp parses into exact unix_ms.
    let classified = classify_structured_provider_payload(
        HarnessId::new("opencode").unwrap(),
        &json!({
            "error": {
                "code": "rate_limit_exceeded",
                "reset_at": "2026-12-23T19:00:00Z"
            }
        }),
        "acp.prompt",
    )
    .expect("structured rate limit must classify");
    let InjectError::ProviderLimit(parsed) =
        classified.into_inject_error(&SessionId("s_rfc".into()))
    else {
        panic!("expected ProviderLimit");
    };
    assert_eq!(parsed.reason, ProviderLimitReason::RateLimit);
    assert_eq!(
        parsed.reset_hint,
        Some(ResetHint {
            unix_ms: reset_unix_ms
        })
    );
}

#[tokio::test]
async fn rollback_purges_exact_new_reservation_on_provider_limit_and_signin_refusal_only() {
    let state_dir = tempfile::Builder::new()
        .prefix("launch-rollback-")
        .tempdir_in("/tmp")
        .unwrap();
    let daemon_store = DaemonStore::open(state_dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Fresh reservation across all 4 harnesses rolls back cleanly on RateLimit and frees the name.
    for harness in ["opencode", "claude", "codex", "agy"] {
        let name = format!("fresh-{harness}");
        let sid = SessionId(format!("s_rl_{harness}"));
        let req = SpawnRequest {
            kind: HarnessId::new(harness).unwrap(),
            name: Some(name.clone()),
            project: Some("default".into()),
            role: None,
            cwd: Some(state_dir.path().to_string_lossy().into_owned()),
            headless: true,
            backend: Some("acp".into()),
            initial_prompt: Some("hello".into()),
            auto_reply: None,
            identity_policy: Some(SpawnIdentityPolicy::FreshName),
            resume: None,
            harness_args: vec![],
            launch_config: None,
            model: None,
            effort: None,
            return_when_starting: false,
        };
        let identity = state
            .resolve_launch_identity_for_session(&req, "default", &sid)
            .await
            .unwrap();
        assert!(identity.created_new_agent);
        let registered = AppState::runtime_descriptor(
            &sid,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            None,
            req.cwd.clone(),
        );
        state
            .register_prepared_initial_prompt_runtime(
                &registered,
                "ck_test",
                "acp",
                Some(&operator_caller()),
            )
            .await
            .unwrap();
        assert!(Agents::new(&store)
            .find_by_id(&identity.agent_id)
            .await
            .unwrap()
            .is_some());

        let rate_limit_err = ContractError::from(InjectError::ProviderLimit(ProviderLimit {
            harness: req.kind.clone(),
            session: sid.clone(),
            reason: ProviderLimitReason::RateLimit,
            reset_hint: Some(ResetHint {
                unix_ms: 1_798_052_400_000,
            }),
            provider: None,
            model: None,
            source: "acp.prompt".into(),
        }));
        state.fail_initial_prompt_runtime(&registered).await;
        let rolled_back = state
            .rollback_new_launch_reservation_if_refused(
                &registered,
                identity.created_new_agent,
                &rate_limit_err,
            )
            .await;
        assert!(rolled_back, "{harness} new reservation must roll back on RateLimit");
        assert!(
            Agents::new(&store)
                .find_by_id(&identity.agent_id)
                .await
                .unwrap()
                .is_none(),
            "{harness} agent row must be purged"
        );
        assert!(
            Agents::new(&store)
                .find_by_name(&name)
                .await
                .unwrap()
                .is_none(),
            "{harness} name must be free again"
        );
        assert!(
            Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .is_none(),
            "{harness} session row must be purged"
        );
    }

    // 2. Proven sign-in refusal also rolls back a brand-new reservation and frees the name.
    {
        let sid = SessionId("s_signin_1".into());
        let name = "fresh-signin-refused".to_string();
        let req = SpawnRequest {
            kind: HarnessId::new("claude").unwrap(),
            name: Some(name.clone()),
            project: Some("default".into()),
            role: None,
            cwd: Some(state_dir.path().to_string_lossy().into_owned()),
            headless: true,
            backend: Some("acp".into()),
            initial_prompt: Some("hello".into()),
            auto_reply: None,
            identity_policy: Some(SpawnIdentityPolicy::FreshName),
            resume: None,
            harness_args: vec![],
            launch_config: None,
            model: None,
            effort: None,
            return_when_starting: false,
        };
        let identity = state
            .resolve_launch_identity_for_session(&req, "default", &sid)
            .await
            .unwrap();
        let registered = AppState::runtime_descriptor(
            &sid,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            None,
            req.cwd.clone(),
        );
        state
            .register_prepared_initial_prompt_runtime(
                &registered,
                "ck_signin",
                "acp",
                Some(&operator_caller()),
            )
            .await
            .unwrap();

        let signin_err = ContractError {
            code: -32603,
            message: "HarnessId(\"claude\") operator action required for s_signin_1 (acp error code -32000 requires operator action)".into(),
        };
        state.fail_initial_prompt_runtime(&registered).await;
        assert!(
            state
                .rollback_new_launch_reservation_if_refused(
                    &registered,
                    identity.created_new_agent,
                    &signin_err,
                )
                .await
        );
        assert!(Agents::new(&store)
            .find_by_name(&name)
            .await
            .unwrap()
            .is_none());
    }

    // 3. Generic timeout / uncertain failure does NOT roll back a reservation.
    {
        let sid = SessionId("s_timeout_1".into());
        let name = "keep-on-timeout".to_string();
        let req = SpawnRequest {
            kind: HarnessId::new("claude").unwrap(),
            name: Some(name.clone()),
            project: Some("default".into()),
            role: None,
            cwd: Some(state_dir.path().to_string_lossy().into_owned()),
            headless: true,
            backend: Some("acp".into()),
            initial_prompt: Some("hello".into()),
            auto_reply: None,
            identity_policy: Some(SpawnIdentityPolicy::FreshName),
            resume: None,
            harness_args: vec![],
            launch_config: None,
            model: None,
            effort: None,
            return_when_starting: false,
        };
        let identity = state
            .resolve_launch_identity_for_session(&req, "default", &sid)
            .await
            .unwrap();
        let registered = AppState::runtime_descriptor(
            &sid,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            None,
            req.cwd.clone(),
        );
        state
            .register_prepared_initial_prompt_runtime(
                &registered,
                "ck_timeout",
                "acp",
                Some(&operator_caller()),
            )
            .await
            .unwrap();

        let timeout_err = ContractError {
            code: -32603,
            message: "turn completion timed out for s_timeout_1 (acp)".into(),
        };
        assert!(
            !state
                .rollback_new_launch_reservation_if_refused(
                    &registered,
                    identity.created_new_agent,
                    &timeout_err,
                )
                .await
        );
        assert!(Agents::new(&store)
            .find_by_name(&name)
            .await
            .unwrap()
            .is_some());
    }

    // 4. Pre-existing durable agent is NEVER rolled back even on RateLimit.
    {
        let created_resp = dispatch(
            &state,
            Some(operator_caller()),
            raw_rpc_req(
                "agent.create",
                serde_json::to_value(AgentCreateRequest {
                    name: "existing-worker".into(),
                    default_harness: Some(HarnessId::new("opencode").unwrap()),
                    project: Some("default".into()),
                    role: None,
                    auto_reply: None,
                })
                .unwrap(),
            ),
        )
        .await;
        let created: AgentCreateResponse =
            serde_json::from_value(created_resp.result.unwrap()).unwrap();
        let sid = SessionId("s_existing_1".into());
        let req = SpawnRequest {
            kind: HarnessId::new("opencode").unwrap(),
            name: Some("existing-worker".into()),
            project: Some("default".into()),
            role: None,
            cwd: Some(state_dir.path().to_string_lossy().into_owned()),
            headless: true,
            backend: Some("acp".into()),
            initial_prompt: Some("hello".into()),
            auto_reply: None,
            identity_policy: None,
            resume: None,
            harness_args: vec![],
            launch_config: None,
            model: None,
            effort: None,
            return_when_starting: false,
        };
        let identity = state
            .resolve_launch_identity_for_session(&req, "default", &sid)
            .await
            .unwrap();
        assert!(!identity.created_new_agent);
        assert_eq!(identity.agent_id, created.agent.agent_id.0);
        let registered = AppState::runtime_descriptor(
            &sid,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            None,
            req.cwd.clone(),
        );
        state
            .register_prepared_initial_prompt_runtime(
                &registered,
                "ck_existing",
                "acp",
                Some(&operator_caller()),
            )
            .await
            .unwrap();
        let rate_limit_err = ContractError::from(InjectError::ProviderLimit(ProviderLimit {
            harness: req.kind.clone(),
            session: sid.clone(),
            reason: ProviderLimitReason::RateLimit,
            reset_hint: None,
            provider: None,
            model: None,
            source: "acp.prompt".into(),
        }));
        assert!(
            !state
                .rollback_new_launch_reservation_if_refused(
                    &registered,
                    identity.created_new_agent,
                    &rate_limit_err,
                )
                .await
        );
        assert!(Agents::new(&store)
            .find_by_id(&created.agent.agent_id.0)
            .await
            .unwrap()
            .is_some());
    }
}

#[tokio::test]
async fn missing_harness_binary_launch_failure_uses_internal_error_code() {
    let state_dir = tempfile::Builder::new()
        .prefix("launch-err-code-")
        .tempdir_in("/tmp")
        .unwrap();
    let missing_bin = state_dir.path().join("does-not-exist-opencode");
    let _env = crate::cli::ambient::TestEnvGuard::new(&[
        ("HOME", state_dir.path().to_str()),
        ("NEXUS_OPENCODE_BIN", missing_bin.to_str()),
    ]);
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_pty_with_gateway_stream(store, &config, None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let req: SpawnRequest = serde_json::from_value(json!({
        "kind": "opencode",
        "name": "missing-bin-probe",
        "backend": "pty",
        "headless": false,
        "cwd": state_dir.path().to_str().unwrap(),
    }))
    .unwrap();
    let err = state
        .launch_agent(req, "default", None)
        .await
        .expect_err("launch must fail when harness binary is missing");
    assert_eq!(
        err.code,
        nexus_contracts::codes::INTERNAL_ERROR,
        "launch failure must not masquerade as PROJECT_SCOPE_VIOLATION (-32004): {err:?}"
    );
    assert!(
        err.message.contains("opencode native-plugin launch failed"),
        "unexpected launch failure message: {err:?}"
    );
}

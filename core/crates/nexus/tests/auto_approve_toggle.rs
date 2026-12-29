//! End-to-end daemon integration test for the T-1918 `autoApprovePermissions` toggle fix:
//! 1. Verifies `metadata.set` rejects the legacy `{ patch: ... }` shape with `INVALID_PARAMS`
//!    (`missing field metadata`) while `{ metadata: { autoApprovePermissions: false } }` succeeds,
//!    preserves unrelated agent metadata keys, and is reflected truthfully by `metadata.get`.
//! 2. Verifies non-operator/agent callers are refused (`FORBIDDEN`) when attempting to toggle
//!    `autoApprovePermissions`.
//! 3. Verifies a real `agy` `PreToolUse` hook backed by `HookDecisionBroker` + real `DaemonStore`
//!    auto-approves by default, holds open a pending Lens approval prompt when toggled `false`,
//!    settles cleanly on Lens `allow_once`, and resumes immediate auto-approve when toggled `true`.

#![recursion_limit = "256"]

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker,
};
use nexus::daemon::{dispatch, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentCreateRequest, AgentCreateResponse, Caller, HarnessId, MetadataEntityKind,
    MetadataGetRequest, MetadataResponse, Request, RequestId, SessionId, Tier,
};
use nexus_harness_antigravity::native::bridge::{
    write_bridge_identity_with_metadata, write_launch_bridge_with_user_settings,
    AntigravityNativeBridgePaths,
};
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

fn agent_caller(agent_id: &str) -> Caller {
    Caller {
        agent_id: Some(nexus_contracts::AgentId(agent_id.to_string())),
        session: SessionId("s_self_agent".into()),
        name: "agy-worker".into(),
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

fn run_hook_pretool(
    hook_script: &std::path::Path,
    name: &str,
    session_id: &str,
    agent_id: &str,
    endpoint_path: &std::path::Path,
    payload: &Value,
) -> std::process::Output {
    let mut cmd = Command::new(hook_script);
    cmd.arg("PreToolUse")
        .env("NEXUS_NAME", name)
        .env("NEXUS_SESSION_ID", session_id)
        .env("NEXUS_AGENT_ID", agent_id)
        .env("NEXUS_HOOK_DECISIONS_ENDPOINT", endpoint_path)
        .env_remove("NEXUS_STATE_DIR")
        .env_remove("NEXUS_HOME")
        .env_remove("NEXUS_AGY_EXECUTION_MODE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn agy hook.sh");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .unwrap();
    child.wait_with_output().expect("wait agy hook.sh")
}

#[tokio::test]
async fn metadata_toggle_roundtrip_drives_real_agy_pretool_prompt_to_lens() {
    let state_dir = tempfile::Builder::new()
        .prefix("t19aa-")
        .tempdir_in("/tmp")
        .unwrap();
    let cwd = state_dir.path().join("workspace");
    std::fs::create_dir_all(&cwd).unwrap();

    let daemon_store = DaemonStore::open(state_dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &Config::default(), None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let created_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "agent.create",
            serde_json::to_value(AgentCreateRequest {
                name: "agy-toggle".into(),
                default_harness: Some(HarnessId::new("agy").unwrap()),
                project: Some("default".into()),
                role: None,
                auto_reply: None,
            })
            .unwrap(),
        ),
    )
    .await;
    assert!(created_resp.error.is_none(), "{:?}", created_resp.error);
    let created: AgentCreateResponse =
        serde_json::from_value(created_resp.result.unwrap()).unwrap();
    let agent_id = created.agent.agent_id.0;

    // Seed unrelated agent metadata that MUST be preserved across auto-approve toggles.
    let seed_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": {
                    "lens": { "project": "nexus" },
                    "customNote": "preserve-me"
                }
            }),
        ),
    )
    .await;
    assert!(seed_resp.error.is_none(), "{:?}", seed_resp.error);

    // Regression guard: legacy Gateway payload using `patch` fails deserialization with INVALID_PARAMS.
    let legacy_patch_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "patch": { "autoApprovePermissions": false }
            }),
        ),
    )
    .await;
    let patch_err = legacy_patch_resp
        .error
        .expect("legacy patch key must be rejected");
    assert_eq!(patch_err.code, codes::INVALID_PARAMS);
    assert!(
        patch_err.message.contains("missing field `metadata`"),
        "unexpected error message: {}",
        patch_err.message
    );

    // Non-operator agent caller attempting self-toggle is refused FORBIDDEN (-32015).
    let agent_toggle_resp = dispatch(
        &state,
        Some(agent_caller(&agent_id)),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "autoApprovePermissions": false }
            }),
        ),
    )
    .await;
    let agent_err = agent_toggle_resp
        .error
        .expect("agent self-toggle must be refused");
    assert_eq!(agent_err.code, codes::FORBIDDEN);

    // Set up real agy bridge + real HookDecisionBroker reading directly from `store` (no mock callback).
    let session = SessionId("s_t1918_toggle".into());
    let name = "agy-toggle";
    let paths = AntigravityNativeBridgePaths::new(state_dir.path(), &session);
    write_launch_bridge_with_user_settings(
        &paths,
        &cwd,
        &[],
        None,
        name,
        Some(&session),
        "default",
        "/usr/local/bin/nexus",
        "ck_t1918_toggle",
        "agy",
    )
    .unwrap();
    write_bridge_identity_with_metadata(&paths, name, &session, Some(&agent_id), Some("auto"))
        .unwrap();

    let broker = HookDecisionBroker::open(state_dir.path()).unwrap();
    broker.attach_consumer_bus_store(store.clone());
    broker.set_auto_approve_default_on(true);
    let server_handle =
        spawn_hook_decision_server(broker.clone(), state_dir.path()).expect("spawn hook server");
    let ep_file = state_dir
        .path()
        .join("hook-decisions")
        .join("endpoint.json");

    let cmd_payload = json!({
        "hookEventName": "PreToolUse",
        "cwd": cwd,
        "workspacePaths": [cwd],
        "toolCall": {
            "id": "call_toggle_1",
            "name": "run_command",
            "args": { "CommandLine": "python3 -c 'print(42)'" }
        }
    });

    // 1. Default ON (unset in metadata): PreToolUse auto-approves immediately.
    let initial_meta_resp = dispatch(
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
    assert!(initial_meta_resp.error.is_none());
    let initial_meta: MetadataResponse =
        serde_json::from_value(initial_meta_resp.result.unwrap()).unwrap();
    assert!(initial_meta
        .metadata
        .get("autoApprovePermissions")
        .is_none());

    let out_default = {
        let script = paths.hook_script_path.clone();
        let ep = ep_file.clone();
        let payload = cmd_payload.clone();
        let sid = session.0.clone();
        let aid = agent_id.clone();
        tokio::task::spawn_blocking(move || {
            run_hook_pretool(&script, name, &sid, &aid, &ep, &payload)
        })
        .await
        .unwrap()
    };
    assert!(
        out_default.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out_default.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&out_default.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );

    // 2. Toggle autoApprovePermissions -> false via the fixed `metadata` contract.
    let set_false_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "autoApprovePermissions": false }
            }),
        ),
    )
    .await;
    assert!(set_false_resp.error.is_none(), "{:?}", set_false_resp.error);

    let get_false_resp = dispatch(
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
    let get_false: MetadataResponse =
        serde_json::from_value(get_false_resp.result.unwrap()).unwrap();
    assert_eq!(get_false.metadata["autoApprovePermissions"], json!(false));
    assert_eq!(get_false.metadata["customNote"], json!("preserve-me"));
    assert_eq!(get_false.metadata["lens"]["project"], json!("nexus"));

    // Real PreToolUse hook MUST now pause and surface a pending Lens approval prompt.
    let hook_task = {
        let script = paths.hook_script_path.clone();
        let ep = ep_file.clone();
        let payload = cmd_payload.clone();
        let sid = session.0.clone();
        let aid = agent_id.clone();
        tokio::task::spawn_blocking(move || {
            run_hook_pretool(&script, name, &sid, &aid, &ep, &payload)
        })
    };
    let req_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let open = broker.open_pending_for_session(&session.0);
            if let Some(first) = open.first() {
                assert_eq!(
                    first.params["toolCall"]["rawInput"]["CommandLine"],
                    json!("python3 -c 'print(42)'")
                );
                break first.request_id.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "PreToolUse with autoApprovePermissions=false must reach Lens pending approvals"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };
    let reply = broker
        .respond_from_lens(
            &session.0,
            &req_id,
            DecisionReplyPayload::Permission {
                runtime_id: session.0.clone(),
                outcome: json!({
                    "outcome": "selected",
                    "optionId": "allow_once",
                }),
            },
        )
        .await;
    assert!(
        matches!(reply, DecisionReplyResult::Settled(_)),
        "expected Settled reply, got {reply:?}"
    );
    let out_after_lens = hook_task.await.unwrap();
    assert!(out_after_lens.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out_after_lens.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );

    // 3. Toggle autoApprovePermissions -> true and verify metadata preservation + immediate auto-approve.
    let set_true_resp = dispatch(
        &state,
        Some(operator_caller()),
        raw_rpc_req(
            "metadata.set",
            json!({
                "entity": "agent",
                "id": agent_id,
                "metadata": { "autoApprovePermissions": true }
            }),
        ),
    )
    .await;
    assert!(set_true_resp.error.is_none(), "{:?}", set_true_resp.error);
    let get_true_resp = dispatch(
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
    let get_true: MetadataResponse = serde_json::from_value(get_true_resp.result.unwrap()).unwrap();
    assert_eq!(get_true.metadata["autoApprovePermissions"], json!(true));
    assert_eq!(get_true.metadata["customNote"], json!("preserve-me"));
    assert_eq!(get_true.metadata["lens"]["project"], json!("nexus"));

    let out_back_on = {
        let script = paths.hook_script_path.clone();
        let ep = ep_file.clone();
        let payload = cmd_payload.clone();
        let sid = session.0.clone();
        let aid = agent_id.clone();
        tokio::task::spawn_blocking(move || {
            run_hook_pretool(&script, name, &sid, &aid, &ep, &payload)
        })
        .await
        .unwrap()
    };
    assert!(out_back_on.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out_back_on.stdout).unwrap(),
        json!({ "decision": "auto_approve" })
    );

    server_handle.shutdown();
}

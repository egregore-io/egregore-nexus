//! Production-factory integration tests for T-341 Slice C headless ACP lifecycle hook recording.
//!
//! These tests deliberately NEVER call `AcpEngine::with_hook_record_port` or
//! `AcpEngine::with_hook_context`. They wire real `AppState::wire_with_registry(...).with_hook_decisions(broker)`
//! with real production adapter factories (`OpenCodeAdapter::with_command_and_context` and
//! `HermesAdapter::with_command_and_context`) backed by `nexus_model_fixture_acp`, and prove:
//!   1. Fresh headless launches emit strictly body-free coarse lifecycle records to `broker`.
//!   2. Revived/resumed headless launches emit coarse lifecycle records with collision-free
//!      `occurrence_id`s to `broker`.
//!   3. Unattached headless ACP launches stay fail-closed (`permission_port: None` -> `cancelled`),
//!      while production launches with `with_hook_decisions(broker)` forward shell permission
//!      requests to `broker` (never silently auto-approving) and keep all lifecycle and permission
//!      audit records strictly body-free.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker,
};
use nexus::daemon::AppState;
use nexus_agent::adapter::{HarnessCommand, HermesAdapter, OpenCodeAdapter};
use nexus_agent::{Adapter, AdapterRegistry, LaunchCtx};
use nexus_common::Config;
use nexus_contracts::{BatchCounts, BatchMessage, HarnessId, Kind, MessageId, NexusBatch, Scope};
use nexus_harness_core::{
    AcpMapping, HarnessHookRecord, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
};
use nexus_store::{repos::Sessions, DaemonStore};
use serde_json::json;

fn secret_dm_batch(id: &str, body: &str) -> NexusBatch {
    NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId(id.into()),
            from: "operator".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId(id.into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId(id.into())],
    }
}

fn fixture_raw_updates() -> String {
    json!([
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "plan",
                "entries": [
                    {
                        "content": "SECRET_PROD_PLAN_ENTRY_111",
                        "priority": "high",
                        "status": "in_progress"
                    }
                ]
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_prod_1",
                "title": "SECRET_PROD_TOOL_TITLE_222",
                "kind": "execute",
                "status": "in_progress",
                "rawInput": {"command": "SECRET_PROD_TOOL_ARGS_333"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_prod_1",
                "rawOutput": "SECRET_PROD_STREAMING_STDOUT_444"
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_prod_1",
                "status": "completed",
                "rawOutput": "SECRET_PROD_TOOL_RESULT_555"
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "SECRET_PROD_REPLY_DELTA_666"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": {"type": "text", "text": "SECRET_PROD_THOUGHT_DELTA_777"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "user_message_chunk",
                "content": {"type": "text", "text": "SECRET_PROD_USER_ECHO_888"}
            }
        }
    ])
    .to_string()
}

async fn wait_for_records<F>(
    broker: &HookDecisionBroker,
    label: &str,
    predicate: F,
) -> Vec<HarnessHookRecord>
where
    F: Fn(&[HarnessHookRecord]) -> bool,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let records = broker.read_hook_records().unwrap();
            if predicate(&records) {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let observed = broker.read_hook_records().unwrap_or_default();
        panic!("timed out waiting for {label}; observed records: {observed:?}")
    })
}

fn assert_body_free_acp_listener_records(
    records: &[HarnessHookRecord],
    runtime_id: &str,
    harness: &str,
) {
    let mut occurrence_ids = HashSet::new();
    for rec in records {
        assert_eq!(rec.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(rec.harness, harness);
        assert_eq!(rec.mode, HarnessMode::HeadlessAcp);
        assert_eq!(rec.kind, HookKind::Listener);
        assert_eq!(rec.acp_mapping, AcpMapping::SessionUpdate);
        assert_eq!(
            rec.runtime_id, runtime_id,
            "production AcpHookContext must attribute records to the durable Nexus runtime id"
        );
        assert!(
            !rec.event.contains("message_chunk") && !rec.event.contains("thought_chunk"),
            "streaming token deltas must never emit hook records: {}",
            rec.event
        );
        assert!(
            occurrence_ids.insert(rec.occurrence_id.clone()),
            "duplicate occurrence_id across fresh/resumed ACP connections: {}",
            rec.occurrence_id
        );
    }

    let serialized = serde_json::to_string(records).unwrap();
    assert!(
        !serialized.contains("SECRET_PROD_") && !serialized.contains("Read README.md"),
        "ACP lifecycle hook records must stay strictly body-free: {serialized}"
    );
}

#[tokio::test]
async fn daemon_production_opencode_fresh_and_resumed_headless_acp_records_coarse_lifecycle() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let raw_updates = fixture_raw_updates();

    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(OpenCodeAdapter::with_command_and_context(
                HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    args: vec![],
                    cwd: ctx.cwd.clone(),
                    env: vec![
                        ("FAKE_ACP_REPLY".into(), "passthrough".into()),
                        ("FAKE_ACP_RAW_MODEL_UPDATES".into(), raw_updates.clone()),
                    ],
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );

    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry);
    // Verify pre-existing clones see late composition via Agent::attach_acp_host's OnceLock slot.
    let before_enrollment = state.clone();
    let state = state.with_hook_decisions(broker.clone());

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let name = "opencode-prod-hooks";
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "opencode",
                    "name": name,
                    "headless": true,
                    "cwd": private.path()
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();

        before_enrollment
            .agent
            .inject_turn(
                &launched.session_id,
                &secret_dm_batch("m_fresh_1", "SECRET_PROD_PROMPT_FRESH_999"),
            )
            .await
            .unwrap();

        let fresh_records = wait_for_records(&broker, "fresh OpenCode lifecycle records", |recs| {
            recs.iter()
                .any(|r| r.event == "session/opened" && r.payload["openKind"] == "new")
                && recs.iter().any(|r| r.event == "turn/started")
                && recs.iter().any(|r| r.event == "session/update.plan")
                && recs.iter().any(|r| r.event == "session/update.tool_call")
                && recs
                    .iter()
                    .any(|r| r.event == "session/update.tool_call_status")
                && recs
                    .iter()
                    .any(|r| r.event == "session/update.available_commands")
                && recs.iter().any(|r| r.event == "turn/completed")
        })
        .await;
        assert_body_free_acp_listener_records(&fresh_records, &launched.session_id.0, "opencode");

        let status_count = fresh_records
            .iter()
            .filter(|r| r.event == "session/update.tool_call_status")
            .count();
        assert_eq!(
            status_count, 2,
            "status-less streaming tool_call_update must be skipped; got {status_count}"
        );

        let row = Sessions::new(&store)
            .find_by_session_id(&launched.session_id)
            .await
            .unwrap()
            .unwrap();
        let native_resume_key = row
            .harness_session_id
            .clone()
            .expect("fresh ACP launch must persist native resume key");

        // Detach/kill the fresh child, then revive/resume through AppState::launch_agent.
        state.teardown_harness(name, "default").await;
        let resumed = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "opencode",
                    "name": name,
                    "headless": true,
                    "cwd": private.path(),
                    "resume": native_resume_key
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            resumed.session_id, launched.session_id,
            "resumed headless runtime must preserve the canonical session_id"
        );

        state
            .agent
            .inject_turn(
                &resumed.session_id,
                &secret_dm_batch("m_resume_2", "SECRET_PROD_PROMPT_RESUME_000"),
            )
            .await
            .unwrap();

        let all_records = wait_for_records(&broker, "resumed OpenCode lifecycle records", |recs| {
            recs.iter()
                .any(|r| r.event == "session/opened" && r.payload["openKind"] == "load")
                && recs.iter().filter(|r| r.event == "turn/started").count() >= 2
                && recs.iter().filter(|r| r.event == "turn/completed").count() >= 2
        })
        .await;
        assert_body_free_acp_listener_records(&all_records, &launched.session_id.0, "opencode");
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn daemon_production_hermes_fresh_headless_acp_records_coarse_lifecycle() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let raw_updates = fixture_raw_updates();

    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("hermes").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(HermesAdapter::with_command_and_context(
                HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    args: vec![],
                    cwd: ctx.cwd.clone(),
                    env: vec![
                        ("FAKE_ACP_REPLY".into(), "passthrough".into()),
                        ("FAKE_ACP_RAW_MODEL_UPDATES".into(), raw_updates.clone()),
                    ],
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );

    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry)
        .with_hook_decisions(broker.clone());

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "hermes",
                    "name": "hermes-prod-hooks",
                    "headless": true,
                    "cwd": private.path()
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();

        state
            .agent
            .inject_turn(
                &launched.session_id,
                &secret_dm_batch("m_hermes_1", "SECRET_PROD_HERMES_PROMPT_111"),
            )
            .await
            .unwrap();

        let records = wait_for_records(&broker, "fresh Hermes lifecycle records", |recs| {
            recs.iter()
                .any(|r| r.event == "session/opened" && r.payload["openKind"] == "new")
                && recs.iter().any(|r| r.event == "turn/started")
                && recs.iter().any(|r| r.event == "session/update.tool_call")
                && recs
                    .iter()
                    .any(|r| r.event == "session/update.tool_call_status")
                && recs.iter().any(|r| r.event == "turn/completed")
        })
        .await;
        assert_body_free_acp_listener_records(&records, &launched.session_id.0, "hermes");
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn daemon_unattached_headless_acp_permission_stays_fail_closed() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let outcome_path = private.path().join("permission-outcome.json");
    let outcome_path_for_factory = outcome_path.clone();

    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(OpenCodeAdapter::with_command_and_context(
                HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    args: vec![],
                    cwd: ctx.cwd.clone(),
                    env: vec![
                        (
                            "FAKE_ACP_PERMISSION".into(),
                            json!({
                                "toolCallId": "native-shell-unattached",
                                "title": "Run shell command",
                                "rawInput": {"command": "printf fail-closed", "cwd": "/fixture/workspace"},
                                "options": [
                                    {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                                    {"optionId": "reject-once", "name": "Reject", "kind": "reject_once"}
                                ]
                            })
                            .to_string(),
                        ),
                        (
                            "FAKE_ACP_PERMISSION_OUTCOME_PATH".into(),
                            outcome_path_for_factory.display().to_string(),
                        ),
                    ],
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );

    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry);

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "opencode",
                    "name": "opencode-perm-unattached",
                    "headless": true,
                    "cwd": private.path()
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();

        state
            .agent
            .inject_turn(
                &launched.session_id,
                &secret_dm_batch("m_perm_unattached", "SECRET_PROD_PERM_UNATTACHED_111"),
            )
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            while !outcome_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("permission outcome file must be written");

        let native: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&outcome_path).unwrap()).unwrap();
        assert_eq!(
            native["outcome"]["outcome"], "cancelled",
            "unattached headless ACP launches without permission_port must remain fail-closed: {native}"
        );
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn daemon_production_headless_acp_permission_forwards_to_broker_while_recording_lifecycle() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let outcome_path_for_factory = outcome_path.clone();

    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(OpenCodeAdapter::with_command_and_context(
                HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    args: vec![],
                    cwd: ctx.cwd.clone(),
                    env: vec![
                        (
                            "FAKE_ACP_PERMISSION".into(),
                            json!({
                                "toolCallId": "native-shell-1",
                                "title": "Run shell command",
                                "rawInput": {"command": "printf fail-closed", "cwd": "/fixture/workspace"},
                                "options": [
                                    {"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
                                    {"optionId": "reject-once", "name": "Reject", "kind": "reject_once"}
                                ]
                            })
                            .to_string(),
                        ),
                        (
                            "FAKE_ACP_PERMISSION_OUTCOME_PATH".into(),
                            outcome_path_for_factory.display().to_string(),
                        ),
                    ],
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );

    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry)
        .with_hook_decisions(broker.clone());

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "opencode",
                    "name": "opencode-perm-fail-closed",
                    "headless": true,
                    "cwd": private.path()
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();

        state
            .agent
            .inject_turn(
                &launched.session_id,
                &secret_dm_batch("m_perm_1", "SECRET_PROD_PERM_PROMPT_333"),
            )
            .await
            .unwrap();

        let pending = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(item) = broker
                    .open_pending_for_session(&launched.session_id.0)
                    .into_iter()
                    .next()
                {
                    return item;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("production headless ACP shell permission must open a broker offer");
        assert_eq!(pending.session_id, launched.session_id.0);
        assert_eq!(pending.runtime_id, launched.session_id.0);
        assert_eq!(
            pending.params["toolCall"]["rawInput"]["command"],
            "printf fail-closed"
        );
        assert!(
            !outcome_path.exists(),
            "shell permission must wait for broker decision rather than auto-allowing"
        );

        let reply = broker
            .respond_from_lens(
                &launched.session_id.0,
                &pending.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: launched.session_id.0.clone(),
                    outcome: json!({ "outcome": "cancelled" }),
                },
            )
            .await;
        assert!(matches!(reply, DecisionReplyResult::Settled(_)));

        tokio::time::timeout(Duration::from_secs(5), async {
            while !outcome_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("permission outcome file must be written");

        let native: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&outcome_path).unwrap()).unwrap();
        assert_eq!(
            native["outcome"]["outcome"], "cancelled",
            "broker-cancelled headless ACP permission must settle to cancelled: {native}"
        );
        assert!(
            broker.open_pending_all().is_empty()
                && broker
                    .open_pending_for_session(&launched.session_id.0)
                    .is_empty(),
            "zero pending offers may remain after broker cancellation"
        );

        let records = wait_for_records(&broker, "lifecycle records alongside forwarded permission", |recs| {
            recs.iter()
                .any(|r| r.event == "session/opened" && r.payload["openKind"] == "new")
                && recs.iter().any(|r| r.event == "turn/started")
                && recs.iter().any(|r| r.event == "session/update.plan")
                && recs.iter().any(|r| r.event == "turn/completed")
                && recs
                    .iter()
                    .any(|r| r.event == "session/request_permission.settled")
        })
        .await;
        let listener_records: Vec<HarnessHookRecord> = records
            .iter()
            .filter(|r| r.kind == HookKind::Listener && r.acp_mapping == AcpMapping::SessionUpdate)
            .cloned()
            .collect();
        assert_body_free_acp_listener_records(&listener_records, &launched.session_id.0, "opencode");
        let serialized = serde_json::to_string(&records).unwrap();
        assert!(
            !serialized.contains("SECRET_PROD_") && !serialized.contains("printf fail-closed"),
            "all hook_records.jsonl entries (lifecycle + permission) must remain body-free: {serialized}"
        );
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

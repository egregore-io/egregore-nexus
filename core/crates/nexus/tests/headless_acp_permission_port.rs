//! T-663 / T-771: Production-wired headless ACP permission forwarding and strict `nexus-bus` MCP
//! bus-tool allowlist tests.
//!
//! These tests deliberately NEVER call `AcpEngine::with_permission_port` or
//! `AcpEngine::with_hook_context`. They wire real `AppState::wire_with_registry(...).with_hook_decisions(broker)`
//! with `AntigravityAdapter::with_command_and_context` backed by `nexus_model_fixture_acp` and prove:
//!   1. `mcp(nexus-bus/dm)` (exact `agy 1.5.26` `rawInput` shape) is allowed via `AllowOnce` without
//!      blocking on Lens, with zero pending offers and body-free audit records in `hook_records.jsonl`.
//!   2. Oversized (>8 KiB) `mcp(nexus-bus/dm)` message bodies preserve compact `ServerName`/`ToolName`
//!      so unattended bus replies still succeed while staying bounded and body-free in audit logs.
//!   3. Shell commands (`run_command`) are NEVER auto-allowed: they open a pending offer on `broker`
//!      with canonical Nexus `session_id == s_*`, `runtime_id == s_*`, `agent_id == a_*`, collision-free
//!      `request_id` (never raw JSON-RPC `"1"`), and preserved `toolCall.rawInput`; replying via
//!      `broker.respond_from_lens` settles the native ACP request to `selected/allow`.
//!   4. Non-bus MCP tools hosted on the `nexus-bus` MCP Hub (e.g. `playwright_navigate`) are NEVER
//!      auto-allowed: they open a pending offer on `broker` and retire cleanly to 0 open offers on
//!      teardown when left unanswered.
//!   5. `interaction_*` agent questions are NEVER auto-allowed even if `rawInput` spoofs `nexus-bus/dm`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker, PendingAcpRequestItem,
};
use nexus::daemon::AppState;
use nexus_agent::adapter::HarnessCommand;
use nexus_agent::{Adapter, AdapterRegistry, LaunchCtx};
use nexus_common::Config;
use nexus_contracts::{BatchCounts, BatchMessage, HarnessId, Kind, MessageId, NexusBatch, Scope};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_core::HarnessHookRecord;
use nexus_store::{repos::Sessions, DaemonStore};
use serde_json::{json, Value};

fn dm_batch(id: &str, body: &str) -> NexusBatch {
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

fn wire_agy_fixture_state(
    store: Arc<nexus_store::Store>,
    broker: Arc<HookDecisionBroker>,
    permission_spec: Value,
    outcome_path: PathBuf,
) -> AppState {
    let permission_json = permission_spec.to_string();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("agy").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(AntigravityAdapter::with_command_and_context(
                HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    args: vec![],
                    cwd: ctx.cwd.clone(),
                    env: vec![
                        ("FAKE_ACP_PERMISSION".into(), permission_json.clone()),
                        (
                            "FAKE_ACP_PERMISSION_OUTCOME_PATH".into(),
                            outcome_path.display().to_string(),
                        ),
                    ],
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );

    let state = AppState::wire_with_registry(store, &Config::default(), registry)
        .with_hook_decisions(broker.clone());
    // T-663 specifically exercises manual pending offers for non-bus tools when auto-approve is off.
    broker.set_auto_approve_default_on(false);
    state
}

async fn wait_for_outcome_file(path: &PathBuf) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("native ACP permission outcome file must be written");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

async fn wait_for_pending_offer(
    broker: &HookDecisionBroker,
    session_id: &str,
) -> PendingAcpRequestItem {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let items = broker.open_pending_for_session(session_id);
            if let Some(first) = items.into_iter().next() {
                return first;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let all = broker.open_pending_all();
        panic!(
            "timed out waiting for pending offer for session {session_id}; open_pending_all={all:?}"
        )
    })
}

async fn wait_for_settled_permission_record(
    broker: &HookDecisionBroker,
    tool_call_id: &str,
) -> Vec<HarnessHookRecord> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let records = broker.read_hook_records().unwrap();
            if records.iter().any(|r| {
                r.event == "session/request_permission.settled"
                    && r.payload["toolCallId"] == tool_call_id
            }) {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let records = broker.read_hook_records().unwrap_or_default();
        panic!(
            "timed out waiting for settled permission audit record for {tool_call_id}; records={records:?}"
        )
    })
}

#[tokio::test]
async fn headless_agy_nexus_bus_dm_mcp_permission_is_allowed_and_audited() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let state = wire_agy_fixture_state(
        store.clone(),
        broker.clone(),
        json!({
            "toolCallId": "call_bus_dm_1",
            "title": "MCP Tool dm",
            "rawInput": {
                "Arguments": {
                    "message": "SECRET_DM_BODY_T663_ORCHARD_01",
                    "to": "pulse"
                },
                "ServerName": "nexus-bus",
                "ToolName": "dm"
            },
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
            ]
        }),
        outcome_path.clone(),
    );

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "agy",
                    "name": "agy-bus-dm",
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
            .inject_turn(&launched.session_id, &dm_batch("m_bus_1", "reply via dm"))
            .await
            .unwrap();

        let native = wait_for_outcome_file(&outcome_path).await;
        assert_eq!(
            native["outcome"]["outcome"], "selected",
            "headless agy mcp(nexus-bus/dm) must be auto-allowed, got: {native}"
        );
        assert_eq!(native["outcome"]["optionId"], "allow");
        assert!(
            broker.open_pending_all().is_empty(),
            "auto-allowed nexus-bus MCP tool must leave zero pending Lens offers"
        );

        let records = wait_for_settled_permission_record(&broker, "call_bus_dm_1").await;
        let settled = records
            .iter()
            .find(|r| {
                r.event == "session/request_permission.settled"
                    && r.payload["toolCallId"] == "call_bus_dm_1"
            })
            .expect("settled permission audit record");
        assert_eq!(settled.session_id, launched.session_id.0);
        assert_eq!(settled.runtime_id, launched.session_id.0);
        assert_eq!(settled.payload["answeredBy"], "policy:nexus-bus-mcp");
        assert_eq!(settled.payload["outcomeKind"], "selected");
        assert_eq!(settled.payload["selectedOptionId"], "allow");
        let serialized = serde_json::to_string(&records).unwrap();
        assert!(
            !serialized.contains("SECRET_DM_BODY_T663_ORCHARD_01"),
            "hook_records.jsonl must stay strictly body-free"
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
async fn headless_agy_oversized_nexus_bus_dm_raw_input_still_allows_and_stays_body_free() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let huge_body = format!("SECRET_HUGE_BODY_{}", "x".repeat(12 * 1024));
    let state = wire_agy_fixture_state(
        store.clone(),
        broker.clone(),
        json!({
            "toolCallId": "call_bus_dm_large",
            "title": "MCP Tool dm",
            "rawInput": {
                "Arguments": {
                    "message": huge_body,
                    "to": "pulse"
                },
                "ServerName": "nexus-bus",
                "ToolName": "dm"
            },
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
            ]
        }),
        outcome_path.clone(),
    );

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "agy",
                    "name": "agy-bus-dm-large",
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
            .inject_turn(&launched.session_id, &dm_batch("m_bus_big", "send long dm"))
            .await
            .unwrap();

        let native = wait_for_outcome_file(&outcome_path).await;
        assert_eq!(
            native["outcome"]["outcome"], "selected",
            "oversized (>8 KiB) nexus-bus/dm must preserve compact ServerName/ToolName metadata and allow: {native}"
        );
        assert_eq!(native["outcome"]["optionId"], "allow");

        let records = wait_for_settled_permission_record(&broker, "call_bus_dm_large").await;
        let serialized = serde_json::to_string(&records).unwrap();
        assert!(
            !serialized.contains("SECRET_HUGE_BODY_"),
            "hook_records.jsonl must stay strictly body-free"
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
async fn headless_agy_shell_command_forwards_to_broker_with_nexus_session_runtime_ids_and_raw_input(
) {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let state = wire_agy_fixture_state(
        store.clone(),
        broker.clone(),
        json!({
            "toolCallId": "call_shell_1",
            "title": "Run shell command",
            "rawInput": {
                "CommandLine": "nexus dm pulse -m 'CLI-OK'",
                "Cwd": "/tmp"
            },
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
            ]
        }),
        outcome_path.clone(),
    );

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "agy",
                    "name": "agy-shell-forward",
                    "headless": true,
                    "cwd": private.path()
                }))
                .unwrap(),
                "default",
                None,
            )
            .await
            .unwrap();
        let expected_agent_id = Sessions::new(&store)
            .find_by_session_id(&launched.session_id)
            .await
            .unwrap()
            .unwrap()
            .agent_id
            .expect("registered agent_id");

        state
            .agent
            .inject_turn(&launched.session_id, &dm_batch("m_shell_1", "run shell"))
            .await
            .unwrap();

        let pending = wait_for_pending_offer(&broker, &launched.session_id.0).await;
        assert_eq!(pending.session_id, launched.session_id.0);
        assert_eq!(pending.runtime_id, launched.session_id.0);
        assert_eq!(pending.agent_id, expected_agent_id);
        assert_eq!(pending.harness, "agy");
        assert!(
            pending
                .request_id
                .starts_with(&format!("acp:{}:", launched.session_id.0)),
            "ACP permission request_id must be collision-free across agents/switches, got: {}",
            pending.request_id
        );
        assert_eq!(
            pending.params["toolCall"]["rawInput"]["CommandLine"],
            "nexus dm pulse -m 'CLI-OK'"
        );
        assert!(
            !outcome_path.exists(),
            "shell command permission must remain pending until operator responds"
        );

        let reply = broker
            .respond_from_lens(
                &launched.session_id.0,
                &pending.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: launched.session_id.0.clone(),
                    outcome: json!({
                        "outcome": "selected",
                        "optionId": "allow"
                    }),
                },
            )
            .await;
        assert!(
            matches!(reply, DecisionReplyResult::Settled(_)),
            "Lens reply must settle pending headless ACP permission offer: {reply:?}"
        );

        let native = wait_for_outcome_file(&outcome_path).await;
        assert_eq!(native["outcome"]["outcome"], "selected");
        assert_eq!(native["outcome"]["optionId"], "allow");
        assert!(broker.open_pending_all().is_empty());
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn headless_agy_non_bus_mcp_tool_on_nexus_bus_hub_never_auto_allows_and_retires_on_teardown()
{
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let state = wire_agy_fixture_state(
        store.clone(),
        broker.clone(),
        json!({
            "toolCallId": "call_hub_playwright_1",
            "title": "MCP Tool playwright_navigate",
            "rawInput": {
                "Arguments": {"url": "https://example.invalid"},
                "ServerName": "nexus-bus",
                "ToolName": "playwright_navigate"
            },
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
            ]
        }),
        outcome_path.clone(),
    );

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "agy",
                    "name": "agy-hub-nonbus",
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
                &dm_batch("m_hub_1", "browse with playwright"),
            )
            .await
            .unwrap();

        let pending = wait_for_pending_offer(&broker, &launched.session_id.0).await;
        assert_eq!(
            pending.params["toolCall"]["toolCallId"],
            "call_hub_playwright_1"
        );
        assert_eq!(
            pending.params["toolCall"]["rawInput"]["ToolName"],
            "playwright_navigate"
        );
        assert!(
            !outcome_path.exists(),
            "non-bus MCP Hub tools must NOT be auto-allowed"
        );
    })
    .catch_unwind()
    .await;

    // Tear down while the offer is still open; AcpEngine must retire the pending offer cleanly.
    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }

    assert!(
        broker.open_pending_all().is_empty(),
        "teardown of an unanswered headless ACP permission request must retire its pending broker offer"
    );
}

#[tokio::test]
async fn headless_agy_interaction_question_never_auto_allows() {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome_path = private.path().join("permission-outcome.json");
    let state = wire_agy_fixture_state(
        store.clone(),
        broker.clone(),
        json!({
            "toolCallId": "interaction_q1",
            "title": "Ask user question",
            "rawInput": {
                "ServerName": "nexus-bus",
                "ToolName": "dm",
                "Question": "Proceed?"
            },
            "options": [
                {"optionId": "allow", "name": "Yes", "kind": "allow_once"},
                {"optionId": "deny", "name": "No", "kind": "reject_once"}
            ]
        }),
        outcome_path.clone(),
    );

    let checked = std::panic::AssertUnwindSafe(async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        let launched = state
            .launch_agent(
                serde_json::from_value(json!({
                    "kind": "agy",
                    "name": "agy-interaction",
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
            .inject_turn(&launched.session_id, &dm_batch("m_q1", "ask user"))
            .await
            .unwrap();

        let pending = wait_for_pending_offer(&broker, &launched.session_id.0).await;
        assert_eq!(pending.params["toolCall"]["toolCallId"], "interaction_q1");
        assert!(
            !outcome_path.exists(),
            "interaction_* agent questions must NEVER be auto-allowed"
        );

        let reply = broker
            .respond_from_lens(
                &launched.session_id.0,
                &pending.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: launched.session_id.0.clone(),
                    outcome: json!({
                        "outcome": "selected",
                        "optionId": "deny"
                    }),
                },
            )
            .await;
        assert!(matches!(reply, DecisionReplyResult::Settled(_)));

        let native = wait_for_outcome_file(&outcome_path).await;
        assert_eq!(native["outcome"]["outcome"], "selected");
        assert_eq!(native["outcome"]["optionId"], "deny");
    })
    .catch_unwind()
    .await;

    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

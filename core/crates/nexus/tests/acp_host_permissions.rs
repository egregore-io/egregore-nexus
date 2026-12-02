//! Real daemon composition and a disposable ACP peer: operator requests must be enrolled by the
//! host, attributed to the durable agent, and retain the action the operator is asked to approve.
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker,
};
use nexus::daemon::AppState;
use nexus_agent::{adapter::OpenCodeAdapter, Adapter, AdapterRegistry, LaunchCtx};
use nexus_contracts::{BatchCounts, HarnessId, NexusBatch};
use nexus_store::{repos::Sessions, DaemonStore};
use serde_json::json;

async fn exercise(enrolled: bool) {
    let private = tempfile::tempdir().unwrap();
    let store = Arc::new(
        DaemonStore::open(private.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap()
            .compatibility_store(),
    );
    let broker = HookDecisionBroker::open(private.path()).unwrap();
    let outcome = private.path().join("native-outcome.json");
    let outcome_path = outcome.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            Arc::new(OpenCodeAdapter::with_command_and_context(
                nexus_agent::adapter::HarnessCommand {
                    program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                    env: vec![
                ("FAKE_ACP_PERMISSION".into(), json!({
                    "toolCallId":"native-shell-1", "title":"Run shell command",
                    "rawInput":{"command":"printf parity", "cwd":"/fixture/workspace"},
                    "options":[
                        {"optionId":"allow-once","name":"Allow once","kind":"allow_once"},
                        {"optionId":"reject-once","name":"Reject","kind":"reject_once"}
                    ]
                }).to_string()),
                ("FAKE_ACP_PERMISSION_OUTCOME_PATH".into(), outcome_path.display().to_string()),
            ],
                    ..Default::default()
                },
                ctx,
            )) as Arc<dyn Adapter>
        }),
    );
    let mut state =
        AppState::wire_with_registry(store.clone(), &nexus_common::Config::default(), registry);
    // A pre-existing service clone must see late composition, as the daemon's routing executor
    // and background lifecycle owners are cloned before with_hook_decisions is called.
    let before_enrollment = state.clone();
    if enrolled {
        state = state.with_hook_decisions(broker.clone());
    }
    state.wait_for_runtime_identity_ready().await.unwrap();
    let launched = state
        .launch_agent(
            serde_json::from_value(json!({
                "kind":"opencode", "name":"permission-fixture", "headless":true,
                "cwd":private.path()
            }))
            .unwrap(),
            "default",
            None,
        )
        .await
        .unwrap();
    let row = Sessions::new(&store)
        .find_by_session_id(&launched.session_id)
        .await
        .unwrap()
        .unwrap();
    let executor = before_enrollment.agent.clone();
    let sid = launched.session_id.clone();
    let task = tokio::spawn(async move {
        executor
            .inject_turn(
                &sid,
                &NexusBatch {
                    counts: BatchCounts {
                        dms: 0,
                        thread: 0,
                        total: 0,
                    },
                    dms: vec![],
                    threads: vec![],
                    dm_message_ids: vec![],
                    thread_message_ids: vec![],
                    message_ids: vec![],
                },
            )
            .await
    });
    if enrolled {
        let pending = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(item) = broker.open_pending_all().into_iter().next() {
                    break item;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        let item = match pending {
            Ok(item) => item,
            Err(_) => {
                state.teardown_owned_transports_for_shutdown().await;
                task.abort();
                let _ = task.await;
                panic!("native permission must reach the Lens broker");
            }
        };
        assert_eq!(item.agent_id, row.agent_id.unwrap());
        assert_eq!(item.runtime_id, launched.session_id.0);
        assert_eq!(
            item.session_id, launched.session_id.0,
            "permission cards must route through the canonical Lens session subscription"
        );
        assert_eq!(item.params["sessionId"], launched.session_id.0);
        assert_eq!(
            broker
                .open_pending_for_session(&launched.session_id.0)
                .len(),
            1
        );
        assert_ne!(
            row.harness_session_id.as_deref(),
            Some(item.session_id.as_str()),
            "native root remains separate from the Lens routing session"
        );
        assert_eq!(
            item.params["toolCall"]["rawInput"]["command"],
            "printf parity"
        );
        // Wrong-runtime replies cannot authorize this native request.
        assert!(matches!(
            broker
                .respond_from_lens(
                    &item.session_id,
                    &item.request_id,
                    DecisionReplyPayload::Permission {
                        runtime_id: "wrong-runtime".into(),
                        outcome: json!({"outcome":"selected","optionId":"allow-once"})
                    }
                )
                .await,
            DecisionReplyResult::Invalid(_)
        ));
        assert!(matches!(
            broker
                .respond_from_lens(
                    &item.session_id,
                    &item.request_id,
                    DecisionReplyPayload::Permission {
                        runtime_id: item.runtime_id.clone(),
                        outcome: json!({"outcome":"selected","optionId":"allow-once"})
                    }
                )
                .await,
            DecisionReplyResult::Settled(_)
        ));
    }
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !outcome.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let native: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&outcome).unwrap()).unwrap();
    if enrolled {
        assert_eq!(native["outcome"]["optionId"], "allow-once");
        assert!(
            !broker.read_hook_records().unwrap().is_empty(),
            "record before native answer"
        );
    } else {
        assert_eq!(native["outcome"]["outcome"], "cancelled");
        assert!(broker.open_pending_all().is_empty());
    }
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn daemon_enrols_the_exact_headless_runtime_in_the_existing_lens_broker() {
    exercise(true).await;
}

#[tokio::test]
async fn headless_native_permission_without_host_enrolment_stays_cancelled() {
    exercise(false).await;
}

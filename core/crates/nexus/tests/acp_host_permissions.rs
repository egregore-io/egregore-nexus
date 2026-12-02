//! Real daemon composition and a disposable ACP peer: operator requests must be enrolled by the
//! host, attributed to the durable agent, and retain the action the operator is asked to approve.
use futures::FutureExt;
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

const QUESTION_PEER: &str = r#"
import json,os,sys
prompt=None
for line in sys.stdin:
    v=json.loads(line)
    if v.get('method')=='initialize':
        print(json.dumps({'jsonrpc':'2.0','id':v['id'],'result':{'protocolVersion':1,'agentCapabilities':{}}}),flush=True)
    elif v.get('method')=='session/new':
        print(json.dumps({'jsonrpc':'2.0','id':v['id'],'result':{'sessionId':'native-question-root'}}),flush=True)
    elif v.get('method')=='session/prompt':
        prompt=v['id']
        print(json.dumps({'jsonrpc':'2.0','id':17,'method':'elicitation/create','params':{'sessionId':'native-question-root','mode':'form','message':'Choose fixture','requestedSchema':{'type':'object','properties':{'choice':{'type':'string'}}}}}),flush=True)
    elif v.get('id')==17 and 'method' not in v:
        with open(os.environ['FAKE_ACP_PERMISSION_OUTCOME_PATH'],'w') as f:
            json.dump(v.get('result',v.get('error')),f)
        print(json.dumps({'jsonrpc':'2.0','id':prompt,'result':{'stopReason':'end_turn'}}),flush=True)
"#;

async fn exercise(enrolled: bool, question: bool) {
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
                    program: if question {
                        "python3".into()
                    } else {
                        env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into()
                    },
                    args: if question {
                        vec!["-u".into(), "-c".into(), QUESTION_PEER.into()]
                    } else {
                        vec![]
                    },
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
    let checked = std::panic::AssertUnwindSafe(async {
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
            if question {
                assert_eq!(item.method, "elicitation/create");
                assert_eq!(item.params["message"], "Choose fixture");
            } else {
                assert_eq!(
                    item.params["toolCall"]["rawInput"]["command"],
                    "printf parity"
                );
            }
            let observed = broker.read_hook_records().unwrap();
            assert!(observed.iter().any(|record| {
                record.event == item.method
                    && record.runtime_id == item.runtime_id
                    && record.payload["requestId"] == item.request_id
            }), "the production record port must persist observation before the offer is actionable");
            assert!(!outcome.exists(), "native callback must still be waiting before the Lens decision");
            let recorded = serde_json::to_string(&observed).unwrap();
            assert!(!recorded.contains("printf parity") && !recorded.contains("Choose fixture"),
                "record-first evidence must not retain action/question bodies");
            let reply = |runtime_id: String| {
                if question {
                    DecisionReplyPayload::Elicitation {
                        runtime_id,
                        action: "accept".into(),
                        content: Some(json!({"choice":"fixture"})),
                    }
                } else {
                    DecisionReplyPayload::Permission {
                        runtime_id,
                        outcome: json!({"outcome":"selected","optionId":"allow-once"}),
                    }
                }
            };
            // Wrong-runtime replies cannot authorize this native request.
            assert!(matches!(
                broker
                    .respond_from_lens(
                        &item.session_id,
                        &item.request_id,
                        reply("wrong-runtime".into())
                    )
                    .await,
                DecisionReplyResult::Invalid(_)
            ));
            assert!(matches!(
                broker
                    .respond_from_lens(
                        &item.session_id,
                        &item.request_id,
                        reply(item.runtime_id.clone())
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
            if question {
                assert_eq!(
                    native,
                    json!({"action":"accept","content":{"choice":"fixture"}})
                );
            } else {
                assert_eq!(native["outcome"]["optionId"], "allow-once");
            }
            assert!(
                !broker.read_hook_records().unwrap().is_empty(),
                "record before native answer"
            );
        } else {
            assert_eq!(native["outcome"]["outcome"], "cancelled");
            assert!(broker.open_pending_all().is_empty());
        }
    })
    .catch_unwind()
    .await;
    // The intended RED assertion must not strand a native peer or its pending question.
    state.teardown_owned_transports_for_shutdown().await;
    if let Err(payload) = checked {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn daemon_enrols_the_exact_headless_runtime_in_the_existing_lens_broker() {
    exercise(true, false).await;
}

#[tokio::test]
async fn headless_native_permission_without_host_enrolment_stays_cancelled() {
    exercise(false, false).await;
}

#[tokio::test]
async fn daemon_questions_reach_the_canonical_lens_session_without_changing_native_answers() {
    exercise(true, true).await;
}

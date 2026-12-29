//! T-465 (prism P2 on a38beef): the broker must refuse a Lens form answer the offered Codex
//! question schema does not allow, without consuming or settling the offer and without any
//! native write, and must still pass valid answers through exactly.
//!
//! Run: `cargo test -p egregore-nexus --test codex_question_content`

#![cfg(unix)]

use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker,
};
use nexus_harness_codex::app_server::questions::{
    codex_request_user_input_response, codex_request_user_input_to_acp_records,
};
use nexus_harness_core::{ElicitationDecisionOutcome, ElicitationRequestRecord};
use serde_json::{json, Value};

const SESSION: &str = "s_t465_content";
const AGENT: &str = "a_t465_content";

fn question_params() -> Value {
    json!({
        "threadId": "thread-main",
        "turnId": "turn-1",
        "itemId": "item-q",
        "questions": [
            {
                "id": "target",
                "header": "Target",
                "question": "Where should this deploy?",
                "isOther": false,
                "isSecret": false,
                "options": [
                    { "label": "staging", "description": "Staging" },
                    { "label": "production", "description": "Production" }
                ]
            },
            {
                "id": "note",
                "header": "Note",
                "question": "Anything else?",
                "isOther": false,
                "isSecret": false,
                "options": null
            }
        ]
    })
}

async fn open_offer(
    broker: &std::sync::Arc<HookDecisionBroker>,
    params: Value,
) -> (
    tokio::task::JoinHandle<Result<ElicitationDecisionOutcome, nexus_harness_core::HookPortError>>,
    String,
) {
    open_offer_with(broker, params, |_| {}).await
}

async fn open_offer_with(
    broker: &std::sync::Arc<HookDecisionBroker>,
    params: Value,
    edit_schema: impl FnOnce(&mut Value),
) -> (
    tokio::task::JoinHandle<Result<ElicitationDecisionOutcome, nexus_harness_core::HookPortError>>,
    String,
) {
    let request_id = "codex-q:s_t465_content:7:1".to_string();
    let (hook_record, permission_record, acp_params) = codex_request_user_input_to_acp_records(
        &params,
        SESSION,
        SESSION,
        &request_id,
        1,
        Some(5_000),
    )
    .expect("translate question");
    let mut acp_params = acp_params;
    edit_schema(&mut acp_params);
    let request = ElicitationRequestRecord {
        hook_record,
        permission_record,
        acp_params,
        agent_id: AGENT.to_string(),
    };
    let b = broker.clone();
    let waiter = tokio::spawn(async move { b.request_elicitation_for_agent(request, None).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while broker.open_pending_for_session(SESSION).is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "offer never opened");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (waiter, request_id)
}

async fn reply(
    broker: &HookDecisionBroker,
    request_id: &str,
    content: Value,
) -> DecisionReplyResult {
    broker
        .respond_from_lens(
            SESSION,
            request_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: SESSION.into(),
                action: "accept".into(),
                content: Some(content),
            },
        )
        .await
}

#[tokio::test]
async fn invalid_form_content_is_refused_without_settling_and_a_valid_answer_still_lands_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let params = question_params();
    let (waiter, request_id) = open_offer(&broker, params.clone()).await;

    for (label, content) in [
        // isOther=false: no Other field was shown, so it must not override the choice.
        (
            "unshown other",
            json!({ "question_0": "staging", "question_0_other": "UNSHOWN_OTHER" }),
        ),
        (
            "unlisted choice",
            json!({ "question_0": "UNLISTED_CHOICE" }),
        ),
        (
            "bool for string",
            json!({ "question_0": "staging", "question_1": true }),
        ),
        ("array for choice", json!({ "question_0": ["staging"] })),
        ("unknown field", json!({ "question_9": "x" })),
    ] {
        let result = reply(&broker, &request_id, content).await;
        assert!(
            matches!(result, DecisionReplyResult::Invalid(_)),
            "{label}: {result:?}"
        );
        assert_eq!(
            broker.open_pending_for_session(SESSION).len(),
            1,
            "{label}: the offer stays open"
        );
        assert!(
            !waiter.is_finished(),
            "{label}: nothing is answered natively"
        );
    }

    let valid = json!({ "question_0": "production", "question_1": "  exact note  " });
    let result = reply(&broker, &request_id, valid.clone()).await;
    assert!(
        matches!(result, DecisionReplyResult::Settled(_)),
        "{result:?}"
    );

    let outcome = tokio::time::timeout(Duration::from_secs(3), waiter)
        .await
        .expect("waiter resolves")
        .unwrap()
        .expect("answered");
    let ElicitationDecisionOutcome::Answered {
        action, content, ..
    } = &outcome
    else {
        panic!("expected an answer, got {outcome:?}");
    };
    assert_eq!(action, "accept");
    assert_eq!(content.as_ref(), Some(&valid));
    assert_eq!(
        codex_request_user_input_response(&params, &outcome),
        Some(json!({
            "answers": {
                "target": { "answers": ["production"] },
                "note": { "answers": ["  exact note  "] }
            }
        }))
    );
}

#[tokio::test]
async fn shown_other_field_is_accepted_and_overrides_the_choice() {
    let dir = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let mut params = question_params();
    params["questions"][0]["isOther"] = json!(true);
    let (waiter, request_id) = open_offer(&broker, params.clone()).await;

    let content = json!({ "question_0": "staging", "question_0_other": "canary" });
    let result = reply(&broker, &request_id, content).await;
    assert!(
        matches!(result, DecisionReplyResult::Settled(_)),
        "{result:?}"
    );
    let outcome = waiter.await.unwrap().expect("answered");
    assert_eq!(
        codex_request_user_input_response(&params, &outcome).unwrap()["answers"]["target"],
        json!({ "answers": ["canary"] })
    );
}

#[test]
fn secret_question_marks_its_other_field_secret() {
    let mut params = question_params();
    params["questions"][1]["isSecret"] = json!(true);
    params["questions"][1]["isOther"] = json!(true);
    let (_, _, acp) = codex_request_user_input_to_acp_records(
        &params,
        SESSION,
        SESSION,
        "codex-q:x:1:1",
        1,
        Some(1),
    )
    .unwrap();
    let props = &acp["requestedSchema"]["properties"];
    assert_eq!(props["question_1"]["_meta"]["isSecret"], true, "{props}");
    assert_eq!(
        props["question_1_other"]["_meta"]["isSecret"], true,
        "{props}"
    );
    assert!(
        props["question_0_other"].is_null(),
        "no Other field unless isOther"
    );
}

#[test]
fn native_mapping_writes_nothing_for_content_the_question_did_not_offer() {
    let params = question_params();
    let accept = |content: Value| ElicitationDecisionOutcome::Answered {
        action: "accept".into(),
        content: Some(content),
        answered_by: "lens".into(),
    };
    for content in [
        json!({ "question_0": "staging", "question_0_other": "UNSHOWN_OTHER" }),
        json!({ "question_0": "UNLISTED_CHOICE" }),
        json!({ "question_0": true }),
        json!({ "question_1": 7 }),
        json!({ "question_9": "x" }),
    ] {
        assert_eq!(
            codex_request_user_input_response(&params, &accept(content.clone())),
            None,
            "{content}"
        );
    }
    assert_eq!(
        codex_request_user_input_response(&params, &accept(json!({ "question_0": "staging" }))),
        Some(json!({ "answers": { "target": { "answers": ["staging"] } } }))
    );
}

async fn socket_respond(
    endpoint: &nexus::daemon::hook_decisions::HookDecisionEndpoint,
    request_id: &str,
    content: Value,
) -> Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let stream = tokio::net::UnixStream::connect(&endpoint.socket_path)
        .await
        .unwrap();
    let (r, mut w) = tokio::io::split(stream);
    let req = json!({
        "token": endpoint.token,
        "op": "respond",
        "sessionId": SESSION,
        "requestId": request_id,
        "body": {
            "runtimeId": SESSION,
            "method": "elicitation/create",
            "action": "accept",
            "content": content,
        }
    });
    w.write_all(format!("{req}\n").as_bytes()).await.unwrap();
    w.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        BufReader::new(r).read_line(&mut line),
    )
    .await
    .expect("respond timeout")
    .unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test]
async fn refusals_over_the_socket_never_echo_submitted_values_even_for_secret_fields() {
    let dir = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let mut params = question_params();
    params["questions"][0]["isSecret"] = json!(true);
    let (waiter, request_id) = open_offer_with(&broker, params.clone(), |acp| {
        // A secret multi-select field, as a Claude form would offer one.
        acp["requestedSchema"]["properties"]["question_2"] = json!({
            "type": "array",
            "title": "Keys",
            "items": { "anyOf": [{ "const": "k1", "title": "k1" }] },
            "_meta": { "isSecret": true }
        });
    })
    .await;

    for content in [
        json!({ "question_0": "SCALAR_SECRET_SENTINEL" }),
        json!({ "question_2": ["k1", "ARRAY_SECRET_SENTINEL"] }),
        json!({ "UNOFFERED_KEY_SENTINEL": "VALUE_SENTINEL" }),
        json!({ "question_1": { "nested": "OBJECT_SENTINEL" } }),
    ] {
        let resp = socket_respond(server.endpoint(), &request_id, content.clone()).await;
        assert_eq!(resp["status"], 400, "{content}: {resp}");
        let text = resp.to_string();
        for sentinel in [
            "SCALAR_SECRET_SENTINEL",
            "ARRAY_SECRET_SENTINEL",
            "UNOFFERED_KEY_SENTINEL",
            "VALUE_SENTINEL",
            "OBJECT_SENTINEL",
        ] {
            assert!(!text.contains(sentinel), "{sentinel} echoed: {text}");
        }
        assert_eq!(
            broker.open_pending_for_session(SESSION).len(),
            1,
            "{content}"
        );
        assert!(
            !waiter.is_finished(),
            "{content}: nothing answered natively"
        );
    }

    let audits = serde_json::to_string(&broker.read_audit_records().unwrap()).unwrap();
    assert!(!audits.contains("SENTINEL"), "{audits}");

    let resp = socket_respond(
        server.endpoint(),
        &request_id,
        json!({ "question_0": "production" }),
    )
    .await;
    assert_eq!(resp["status"], 200, "{resp}");
    let outcome = waiter.await.unwrap().expect("answered");
    assert_eq!(
        codex_request_user_input_response(&params, &outcome).unwrap()["answers"]["target"],
        json!({ "answers": ["production"] })
    );
    server.shutdown().await;
}

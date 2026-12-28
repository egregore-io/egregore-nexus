//! Live snapshot wire-budget tests ensuring `LiveSnapshot::to_bounded_wire_json`
//! always stays within its wire budget (including when `openQuestions` or non-turn
//! sections alone exceed it) and explicitly marks omitted items rather than dropping
//! them silently or disconnecting subscribers.

use std::collections::HashSet;
use std::sync::Arc;

use nexus::daemon::core_events::{
    CoreEventFilter, CoreEventHub, EVENT_LIVE_AGENT_HEALTH, EVENT_LIVE_AGENT_STATUS,
    EVENT_LIVE_PIECE, EVENT_LIVE_QUESTION, EVENT_LIVE_QUEUE, EVENT_LIVE_SETTLED,
};
use serde_json::json;

fn all_live_filter() -> CoreEventFilter {
    CoreEventFilter {
        events: [
            EVENT_LIVE_PIECE,
            EVENT_LIVE_AGENT_STATUS,
            EVENT_LIVE_AGENT_HEALTH,
            EVENT_LIVE_QUEUE,
            EVENT_LIVE_QUESTION,
            EVENT_LIVE_SETTLED,
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<HashSet<_>>(),
        sessions: None,
        agents: None,
    }
}

#[tokio::test]
async fn bounded_snapshot_sheds_oversized_open_questions_and_never_exceeds_budget() {
    let hub = Arc::new(CoreEventHub::new());
    let big_prompt = "Q".repeat(90 * 1024);
    for s_idx in 0..8usize {
        let sid = format!("s_q_{s_idx}");
        assert!(hub.publish_live_piece(
            Some(format!("a_q_{s_idx}")),
            &sid,
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1),
            None,
            Some(format!("turn_q_{s_idx}")),
            Some(1),
            1_000,
            json!({ "text": "waiting for permission" }),
        ));
        for q_idx in 0..16usize {
            hub.publish_question(
                Some(format!("a_q_{s_idx}")),
                &sid,
                Some(1),
                json!({
                    "questionId": format!("q_{s_idx}_{q_idx}"),
                    "prompt": big_prompt,
                }),
                1_001 + q_idx as i64,
            );
        }
    }

    let (_sub, snap) = hub.subscribe(all_live_filter());
    let budget = 256 * 1024;
    let bounded = snap.to_bounded_wire_json(budget);
    let encoded_len = serde_json::to_vec(&bounded).unwrap().len();
    assert!(
        encoded_len <= budget,
        "bounded snapshot must stay within {budget} bytes even when open questions alone exceed it (got {encoded_len})"
    );
    assert_eq!(
        bounded["data"]["truncated"].as_bool(),
        Some(true),
        "shedding open questions must mark snapshot truncated"
    );
    let omitted = bounded["data"]["omittedSessions"]
        .as_array()
        .expect("omittedSessions array");
    assert!(
        !omitted.is_empty(),
        "shedding open questions must list affected sessions in omittedSessions"
    );
    let any_q_omitted = bounded["data"]["openTurns"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| {
            t["framesTruncated"].as_bool() == Some(true)
                && t["openQuestionsOmitted"].as_u64().unwrap_or(0) > 0
        });
    assert!(
        any_q_omitted,
        "affected open turns must explicitly report openQuestionsOmitted > 0 and framesTruncated"
    );
}

#[tokio::test]
async fn bounded_snapshot_never_exceeds_budget_when_non_turn_sections_dominate() {
    let hub = Arc::new(CoreEventHub::new());
    let big_blob = "H".repeat(64 * 1024);
    for i in 0..12usize {
        let sid = format!("s_sec_{i}");
        hub.publish_queue_state(
            Some(format!("a_sec_{i}")),
            &sid,
            json!({ "pending": [{ "text": big_blob }] }),
            2_000 + i as i64,
        );
        hub.publish_agent_health(
            Some(format!("a_sec_{i}")),
            &sid,
            2_100 + i as i64,
            json!({ "sessionId": sid, "healthy": false, "detail": big_blob }),
        );
    }

    let (_sub, snap) = hub.subscribe(all_live_filter());
    let budget = 128 * 1024;
    let bounded = snap.to_bounded_wire_json(budget);
    let encoded_len = serde_json::to_vec(&bounded).unwrap().len();
    assert!(
        encoded_len <= budget,
        "bounded snapshot must stay within {budget} bytes when queues/health exceed it (got {encoded_len})"
    );
    assert_eq!(
        bounded["data"]["truncated"].as_bool(),
        Some(true),
        "shedding snapshot sections must mark snapshot truncated"
    );
}

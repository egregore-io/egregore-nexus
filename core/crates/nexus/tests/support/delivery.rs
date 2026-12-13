//! Shared T-1293 oracle: drive real agent DM admission and wait for native acceptance.
//! The fixtures use a single in-memory store so projected rows remain queryable.
use super::AppState;
use nexus_contracts::{AgentId, Caller, Locality, SessionId, Tier};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use std::time::Duration;

pub(super) async fn seed(state: &AppState, harness: &str, id: &str, sid: &SessionId) {
    let name = id.trim_start_matches("a_");
    let transport = if harness == "codex" {
        "codex-appserver"
    } else {
        "pty"
    };
    let store = &state.store;
    Agents::new(store)
        .create(NewAgent {
            agent_id: id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let sessions = Sessions::new(store);
    sessions
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("key_{name}")),
            cwd: None,
            project: "default".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    sessions.set_agent_id(sid, id).await.unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: id.into(),
            harness: harness.into(),
            cwd: None,
            transport: Some(transport.into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

pub(super) async fn deliver(state: &AppState, id: &str, sid: &SessionId) -> String {
    let sender = Caller {
        agent_id: Some(AgentId("a_sender".into())),
        session: SessionId("s_sender".into()),
        name: "sender".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    seed(state, "claude", "a_sender", &sender.session).await;
    state.wake_session_loop_for_test(sid, "default").await;
    let ack = nexus_bus::agent::send(
        state.bus.as_ref(),
        &sender,
        AgentId(id.into()),
        &serde_json::json!({"payload":"VDEyOTMtYnVz", "headers":{"priority":"normal"},
                             "ttlMs":60_000, "idempotencyKey":"only-once"}),
    )
    .await
    .expect("send via the opaque agent adapter");
    assert_eq!(ack.fanout, Some(1));
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let mut rows = state.store.conn.query(
                "SELECT state FROM in_flight WHERE message_id=?1 AND recipient_agent_id=?2 AND recipient_session=?3",
                (ack.message_id.0.as_str(), id, sid.0.as_str()),
            ).await.unwrap();
            let row = rows.next().await.unwrap().expect("one delivery");
            let status: String = row.get(0).unwrap();
            match status.as_str() {
                "delivered" | "acked" => break,
                "pending" | "notified" | "injecting" => (),
                other => panic!("{sid:?}: unexpected delivery outcome {other}"),
            }
            drop(rows);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("native receipt did not settle agent bus delivery");
    ack.message_id.0
}

pub(super) fn check(prompts: &[String], id: &str) {
    assert_eq!(prompts.len(), 1, "one admission must cause one injection");
    let prompt = &prompts[0];
    assert!(prompt.contains("<nexus-batch"), "{prompt}");
    assert!(prompt.contains(id), "{prompt}");
    assert_eq!(prompt.matches("T1293-bus").count(), 1, "{prompt}");
}

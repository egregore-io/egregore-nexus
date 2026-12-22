use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus_common::config::Config;
use nexus_common::provenance::{
    render_batch, render_batch_for, render_identified_input_for, render_injected_turn_for,
};
use nexus_contracts::{
    BatchCounts, BatchMessage, Caller, Kind, Locality, MessageId, MessageRelay, NexusBatch, Scope,
    SendRequest, SendTarget, SessionId, Tier,
};
use nexus_dispatch::drain::InboxDrainer;
use nexus_store::repos::{Inbox, Messages, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Map};

#[test]
fn relayed_human_dm_renders_via_action_board_and_never_unwraps_plain() {
    let envelope = r#"{"type":"message-thread","source":"action-board","payload":{"discussionRef":"D-118/TH-617","body":"Looks good"}}"#;
    let relayed_batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId("m_relay_1".into()),
            from: "Operator User".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: envelope.into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: Some(MessageRelay {
                source: "action-board".into(),
                thread: "D-118/TH-617".into(),
                author: "Operator \"O\" <User>".into(),
            }),
        }],
        threads: Vec::new(),
        dm_message_ids: vec![MessageId("m_relay_1".into())],
        thread_message_ids: Vec::new(),
        message_ids: vec![MessageId("m_relay_1".into())],
    };

    let injected = render_injected_turn_for(&relayed_batch, "s_kernel");
    assert!(
        injected.starts_with("<nexus-batch "),
        "relayed human DM must never unwrap as bare text: {injected}"
    );
    assert!(
        injected.contains(r#"via="action-board" author="Operator &quot;O&quot; &lt;User&gt;""#),
        "delivered <nexus> line must carry escaped via and author attributes: {injected}"
    );
    assert!(injected.contains(envelope));

    let native = render_identified_input_for(&relayed_batch, "s_kernel");
    assert!(native.contains(r#"via="action-board" author="Operator &quot;O&quot; &lt;User&gt;""#));

    let plain = render_batch(&relayed_batch);
    assert!(plain.contains(r#"via="action-board" author="Operator &quot;O&quot; &lt;User&gt;""#));

    // Control check: an ordinary non-relayed local human DM still unwraps as bare text.
    let mut direct_batch = relayed_batch.clone();
    direct_batch.dms[0].relay = None;
    direct_batch.dms[0].body = "hey there".into();
    assert_eq!(
        render_injected_turn_for(&direct_batch, "s_kernel"),
        "hey there"
    );
}

#[tokio::test]
async fn bus_send_persists_relay_metadata_and_drains_via_action_board_on_test_home() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(
        Store::open(db_path.to_str().expect("utf-8 db path"))
            .await
            .expect("open store"),
    );
    store.migrate().await.expect("migrate");

    let cfg = Config {
        db_path: db_path.display().to_string(),
        ..Config::default()
    };
    let state = AppState::wire_pty(store.clone(), &cfg);

    let operator_session = SessionId("s_owner_relay".into());
    let memory_agent_session = SessionId("s_kernel_relay".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: operator_session.clone(),
            name: Some("Operator User".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_relay".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .expect("insert owner session");
    Sessions::new(&store)
        .create(NewSession {
            session_id: memory_agent_session.clone(),
            name: Some("kernel".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_kernel_relay".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .expect("insert kernel session");

    let caller = Caller {
        agent_id: None,
        session: operator_session,
        name: "Operator User".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    let envelope = r#"{"type":"message-thread","source":"action-board","payload":{"discussionRef":"D-118/TH-617","body":"Please ship this."}}"#;
    let mut metadata = Map::new();
    metadata.insert(
        "relay".into(),
        json!({
            "source": "action-board",
            "thread": "D-118/TH-617",
            "author": "Operator User",
        }),
    );

    let ack = state
        .bus
        .send(
            &caller,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("kernel".into()),
                    agent_id: None,
                },
                summary: None,
                body: envelope.into(),
                mention: Vec::new(),
                metadata: Some(metadata),
                idempotency_key: Some("t1734-test-dm-1".into()),
                auto_reply: false,
            },
        )
        .await
        .expect("bus send");

    let stored = Messages::new(&store)
        .get("default", &ack.message_id)
        .await
        .expect("get message")
        .expect("message exists");
    assert_eq!(
        stored.relay,
        Some(MessageRelay {
            source: "action-board".into(),
            thread: "D-118/TH-617".into(),
            author: "Operator User".into(),
        })
    );

    let effects = Messages::new(&store)
        .gateway_projection_effects(&ack.message_id)
        .await
        .expect("projection effects");
    let projected_meta = effects
        .first()
        .and_then(|e| e.payload.get("metadata"))
        .and_then(|m| m.get("relay"));
    assert_eq!(
        projected_meta,
        Some(&json!({
            "source": "action-board",
            "thread": "D-118/TH-617",
            "author": "Operator User",
        }))
    );

    let inbox = Inbox::new(&store);
    let batch = InboxDrainer::drain_once(&inbox, &memory_agent_session, "default", 10, 4000)
        .await
        .expect("drain batch");
    assert_eq!(batch.dms.len(), 1);
    assert_eq!(batch.dms[0].relay, stored.relay);

    let delivered_for = render_batch_for(&batch, &memory_agent_session.0);
    let delivered_injected = render_injected_turn_for(&batch, &memory_agent_session.0);
    assert_eq!(delivered_injected, delivered_for);
    assert!(
        delivered_injected.contains(r#"via="action-board" author="Operator User""#),
        "expected via=\"action-board\" author=\"Operator User\" in delivered line:\n{delivered_injected}"
    );
    assert!(delivered_injected.contains(envelope));
}

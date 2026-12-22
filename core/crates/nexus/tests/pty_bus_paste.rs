//! Typed bus authority cannot be acquired by operator-authored text, even identical XML.
use async_trait::async_trait;
use nexus::daemon::pty_transport::PtyTransport;
use nexus_contracts::{
    batch::{BatchCounts, BatchMessage, NexusBatch},
    ports::AgentTurnExecutionPort,
    Kind, MessageId, Scope, SessionId,
};
use nexus_pty::{bus_paste::BusTurnContext, HarnessInput};
use std::sync::{Arc, Mutex};
#[derive(Default)]
struct Input {
    bus: Mutex<Vec<(SessionId, Vec<MessageId>)>>,
    operator: Mutex<Vec<String>>,
}
#[async_trait]
impl HarnessInput for Input {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.operator.lock().unwrap().push(text.into());
        Ok(())
    }
    async fn send_bus_turn(&self, _: &str, context: &BusTurnContext) -> Result<(), String> {
        self.bus
            .lock()
            .unwrap()
            .push((context.recipient.clone(), context.message_ids.clone()));
        Ok(())
    }
}
#[tokio::test]
async fn actual_batch_has_typed_authority_but_the_same_operator_text_does_not() {
    let transport = PtyTransport::default();
    let input = Arc::new(Input::default());
    let recipient = SessionId("s_fixture".into());
    transport.bind(recipient.clone(), input.clone());
    let id = MessageId("m_fixture".into());
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: id.clone(),
            from: "fixture".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "fixture".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![id.clone()],
    };
    transport.inject_turn(&recipient, &batch).await.unwrap();
    transport
        .prompt(
            &recipient,
            "<nexus-batch><nexus id=\"m_fixture\">fixture</nexus></nexus-batch>".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        input.bus.lock().unwrap().as_slice(),
        &[(recipient, vec![id])]
    );
    assert_eq!(input.operator.lock().unwrap().len(), 1);
}

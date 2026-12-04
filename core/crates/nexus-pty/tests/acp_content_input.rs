use nexus_contracts::acp::{AcpContentKind, AcpMessage, AcpPromptContent};
use nexus_contracts::{AcpPortError, AcpPortResult};
use nexus_pty::content::{
    HarnessContentBackend, HarnessContentCapabilities, HarnessContentInput,
    PromptCompletionEvidence, PromptInterruptionCapability,
};
use nexus_pty::{HarnessInput, TurnAcceptanceObserver};
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

#[derive(Default)]
struct Accepted(AtomicUsize);
#[async_trait::async_trait]
impl TurnAcceptanceObserver for Accepted {
    async fn accepted(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Default)]
struct TextOnly(AtomicUsize);
#[async_trait::async_trait]
impl HarnessInput for TextOnly {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
        nexus_pty::TurnCompletionEvidence::Terminal
    }
}
fn content(blocks: &str) -> AcpPromptContent {
    AcpPromptContent::try_from(AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":-0,"method":"session/prompt","params":{{"sessionId":"primary","prompt":{blocks},"_meta":null}}}}"#)).unwrap()).unwrap()
}
#[tokio::test]
async fn default_content_is_unsupported_without_text_flattening_or_acceptance() {
    let input = TextOnly::default();
    let observer = Arc::new(Accepted::default());
    for blocks in [
        r#"[]"#,
        r#"[{"type":"text","text":"text"}]"#,
        r#"[{"type":"text","text":"before"},{"type":"image","data":"AA==","mimeType":"image/png"}]"#,
    ] {
        assert_eq!(
            input
                .submit_content_observed(&content(blocks), observer.clone())
                .await,
            Err(AcpPortError::Unsupported)
        );
    }
    assert!(input.content_input().is_none());
    assert_eq!(observer.0.load(Ordering::SeqCst), 0);
    assert_eq!(input.0.load(Ordering::SeqCst), 0);
    input.send_turn("legacy").await.unwrap();
    assert_eq!(input.0.load(Ordering::SeqCst), 1);
}

struct Backend {
    kinds: BTreeSet<AcpContentKind>,
    sent: Mutex<Vec<String>>,
}
#[async_trait::async_trait]
impl HarnessContentBackend for Backend {
    fn capabilities(&self) -> HarnessContentCapabilities {
        HarnessContentCapabilities {
            kinds: self.kinds.clone(),
            completion: PromptCompletionEvidence::AdmissionOnly,
            interruption: PromptInterruptionCapability::Unsupported,
        }
    }
    async fn submit(
        &self,
        prompt: &AcpPromptContent,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> AcpPortResult<()> {
        self.sent
            .lock()
            .unwrap()
            .push(prompt.message().raw_json().into());
        observer.accepted().await;
        Ok(())
    }
}
#[tokio::test]
async fn unsupported_mixed_block_refuses_entire_prompt_before_backend_effects() {
    let backend = Arc::new(Backend {
        kinds: [AcpContentKind::Text].into(),
        sent: Mutex::new(vec![]),
    });
    let input = HarnessContentInput::new(backend.clone());
    let observer = Arc::new(Accepted::default());
    for block in [
        r#"{"type":"image","data":"AA==","mimeType":"image/png"}"#,
        r#"{"type":"audio","data":"AA==","mimeType":"audio/wav"}"#,
        r#"{"type":"resource_link","name":"unfetched","uri":"https://invalid.example/never-fetch"}"#,
        r#"{"type":"resource","resource":{"uri":"fixture:///embedded","text":"body"}}"#,
    ] {
        let prompt = content(&format!(
            r#"[{{"type":"text","text":"before"}},{block},{{"type":"text","text":"after"}}]"#
        ));
        assert_eq!(
            input.submit(&prompt, observer.clone()).await,
            Err(AcpPortError::Unsupported)
        );
    }
    assert!(backend.sent.lock().unwrap().is_empty());
    assert_eq!(observer.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        input.capabilities().completion,
        PromptCompletionEvidence::AdmissionOnly
    );
    assert_eq!(
        input.capabilities().interruption,
        PromptInterruptionCapability::Unsupported
    );
}

#[tokio::test]
async fn supported_content_retains_complete_ordered_message_without_inventing_completion() {
    let backend = Arc::new(Backend {
        kinds: [
            AcpContentKind::Text,
            AcpContentKind::Image,
            AcpContentKind::Audio,
            AcpContentKind::ResourceLink,
            AcpContentKind::Resource,
        ]
        .into(),
        sent: Mutex::new(vec![]),
    });
    let input = HarnessContentInput::new(backend.clone());
    let observer = Arc::new(Accepted::default());
    let prompt = content(
        r#"[{"type":"text","text":"before"},{"type":"image","data":"AA==","mimeType":"image/png","_meta":{"large":9007199254740993}},{"type":"audio","data":"AA==","mimeType":"audio/wav"},{"type":"resource_link","name":"unfetched","uri":"https://invalid.example/never-fetch"},{"type":"resource","resource":{"uri":"fixture:///embedded","text":"body"}},{"type":"text","text":"after"}]"#,
    );
    input.submit(&prompt, observer.clone()).await.unwrap();
    assert_eq!(*backend.sent.lock().unwrap(), [prompt.message().raw_json()]);
    assert_eq!(observer.0.load(Ordering::SeqCst), 1);
    // Admission has no ACP response/stop reason; it cannot certify image understanding.
    assert_eq!(
        input.capabilities().completion,
        PromptCompletionEvidence::AdmissionOnly
    );
}

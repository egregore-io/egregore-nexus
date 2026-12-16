use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, Agent, StreamEvent};
use nexus_common::NexusError;
use nexus_contracts::{
    codes, AgentTurnExecutionPort, AgentUpdateKind, AssignProjectResponse, Caller, ContractError,
    EventSink, HeartbeatResponse, IdentityPort, MemberListRequest, MemberListResponse,
    RegisterRequest, RegisterResponse, SessionId, StatusRequest, StatusResponse, Whoami, WsEvent,
};

struct StubIdentity;

#[async_trait]
impl IdentityPort for StubIdentity {
    async fn register(&self, _req: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }
    async fn whoami(&self, _caller: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }
    async fn resolve(&self, _project: &str, name: &str) -> Result<Caller, ContractError> {
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("no such name: {name}"),
        })
    }
    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }
    async fn status(
        &self,
        _caller: &Caller,
        _req: StatusRequest,
    ) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }
    async fn heartbeat(&self, _caller: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}

#[derive(Clone, Default)]
struct RecordingSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<WsEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

struct CompactingAdapter {
    events_to_emit: Vec<StreamEvent>,
    fail: bool,
}

#[async_trait]
impl Adapter for CompactingAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }
    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }
    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }
    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }
    async fn compact_with_owned_live_relay(
        &self,
        on_turn_owned: Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
    ) -> Result<(), AdapterInjectError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        on_turn_owned(rx);
        for ev in &self.events_to_emit {
            let _ = tx.send(ev.clone());
        }
        drop(tx);
        if self.fail {
            Err(NexusError::Adapter("compact failed".into()).into())
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn agent_service_compact_relays_compaction_lifecycle_and_filters_stray_text() {
    let sink = RecordingSink::default();
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(sink.clone()),
    );
    let session = SessionId("s_codex_compact_1".into());
    agent.bind_session(
        session.clone(),
        "codex-worker",
        "proj",
        Arc::new(CompactingAdapter {
            events_to_emit: vec![
                StreamEvent {
                    kind: AgentUpdateKind::Compaction,
                    data: serde_json::json!({
                        "operationId": "codex-acp-manual-1",
                        "phase": "started",
                        "source": "codex-acp",
                        "trigger": "manual",
                        "startedAt": 1000,
                    }),
                },
                StreamEvent::text("stray echo"),
                StreamEvent {
                    kind: AgentUpdateKind::Compaction,
                    data: serde_json::json!({
                        "operationId": "codex-acp-manual-1",
                        "phase": "ended",
                        "source": "codex-acp",
                        "trigger": "manual",
                        "startedAt": 1000,
                        "endedAt": 1500,
                        "durationMs": 500,
                    }),
                },
            ],
            fail: false,
        }),
        false,
    );

    agent.compact(&session).await.expect("compact");

    let updates: Vec<(AgentUpdateKind, serde_json::Value)> = sink
        .events()
        .into_iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate { kind, data, .. } => Some((kind, data)),
            _ => None,
        })
        .collect();
    assert_eq!(updates.len(), 2);
    assert_eq!(updates[0].0, AgentUpdateKind::Compaction);
    assert_eq!(updates[0].1["phase"], "started");
    assert_eq!(updates[1].0, AgentUpdateKind::Compaction);
    assert_eq!(updates[1].1["phase"], "ended");
    assert_eq!(updates[1].1["operationId"], "codex-acp-manual-1");
}

#[tokio::test]
async fn agent_service_compact_relays_cleared_on_failure() {
    let sink = RecordingSink::default();
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(sink.clone()),
    );
    let session = SessionId("s_codex_compact_2".into());
    agent.bind_session(
        session.clone(),
        "codex-worker",
        "proj",
        Arc::new(CompactingAdapter {
            events_to_emit: vec![
                StreamEvent {
                    kind: AgentUpdateKind::Compaction,
                    data: serde_json::json!({
                        "operationId": "codex-acp-manual-2",
                        "phase": "started",
                        "source": "codex-acp",
                        "trigger": "manual",
                        "startedAt": 2000,
                    }),
                },
                StreamEvent {
                    kind: AgentUpdateKind::Compaction,
                    data: serde_json::json!({
                        "operationId": "codex-acp-manual-2",
                        "phase": "cleared",
                        "source": "codex-acp",
                        "trigger": "manual",
                        "startedAt": 2000,
                        "endedAt": 2100,
                        "detail": "compact failed",
                    }),
                },
            ],
            fail: true,
        }),
        false,
    );

    assert!(agent.compact(&session).await.is_err());

    let phases: Vec<String> = sink
        .events()
        .into_iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Compaction,
                data,
                ..
            } => data["phase"].as_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(phases, vec!["started".to_string(), "cleared".to_string()]);
}

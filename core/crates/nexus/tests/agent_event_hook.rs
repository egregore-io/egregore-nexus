//! Private, optional live observation through the actual authenticated socket and daemon sink.

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::gateway_stream_socket::{
    serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    GatewayStreamFrame, GatewayStreamLane, GatewayStreamPublisher, GatewayStreamSubscription,
};
use nexus::daemon::WsSink;
use nexus_contracts::{
    AgentUpdateKind, ChildResolution, ChildStream, EventSink, GatewayHookCapabilities,
    HookBeforeSendRequest, HookEvaluationRequest, HookEvaluationResponse, HookMessage, HookSender,
    SendTarget, SessionId, WsEvent,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions, StreamEvents,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const SESSION: &str = "s_agent_hook";
const AGENT: &str = "a_agent_hook";

struct Fixture {
    store: Arc<Store>,
    publisher: GatewayStreamPublisher,
    sink: WsSink,
}

impl Fixture {
    async fn new() -> Self {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        assert!(
            store.stream_db_path().is_none(),
            "hook fixture requires anonymous stream storage"
        );
        store.migrate().await.unwrap();
        Self::with_store(store).await
    }

    async fn with_store(store: Arc<Store>) -> Self {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: AGENT.into(),
                project: "default".into(),
                name: Some("hook-fixture".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(SESSION.into()),
                name: Some("hook-fixture".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("hook-fixture-key".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&SessionId(SESSION.into()), AGENT)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: SESSION.into(),
                agent_id: AGENT.into(),
                harness: "claude".into(),
                cwd: None,
                transport: None,
                presence: Some("busy".into()),
                active: true,
            })
            .await
            .unwrap();
        let publisher = GatewayStreamPublisher::new(16);
        let sink = WsSink::new(16, Some(store.clone())).with_gateway_stream(publisher.clone());
        Self {
            store,
            publisher,
            sink,
        }
    }

    async fn emit(&self, data: Value) {
        self.emit_kind(AgentUpdateKind::Plan, data).await;
    }

    async fn emit_kind(&self, kind: AgentUpdateKind, data: Value) {
        timeout(
            Duration::from_secs(2),
            self.sink.emit(WsEvent::AgentUpdate {
                session_id: SessionId(SESSION.into()),
                kind,
                data,
            }),
        )
        .await
        .expect("optional hook must not hold ordinary emission");
    }

    async fn row_count(&self) -> usize {
        StreamEvents::new(&self.store)
            .since(&SessionId(SESSION.into()), 0)
            .await
            .unwrap()
            .len()
    }

    async fn connect(
        &self,
        hooks: Option<GatewayHookCapabilities>,
        token: &str,
        subscriptions: Vec<GatewayStreamSubscription>,
        capacity: usize,
    ) -> Connection {
        self.connect_version(hooks, token, subscriptions, capacity, 1)
            .await
    }

    async fn connect_version(
        &self,
        hooks: Option<GatewayHookCapabilities>,
        token: &str,
        subscriptions: Vec<GatewayStreamSubscription>,
        capacity: usize,
        version: u32,
    ) -> Connection {
        self.connect_transport(hooks, token, subscriptions, capacity, version, |stream| {
            stream
        })
        .await
    }

    async fn connect_transport<
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    >(
        &self,
        hooks: Option<GatewayHookCapabilities>,
        token: &str,
        subscriptions: Vec<GatewayStreamSubscription>,
        capacity: usize,
        version: u32,
        transport: impl FnOnce(DuplexStream) -> S,
    ) -> Connection {
        let hook_requested = version == 1
            && hooks.as_ref().is_some_and(|hooks| {
                hooks.protocol_version == 1
                    && hooks.events.iter().any(|event| event == "agent.output")
            });
        let (client, server) = duplex(capacity);
        let task = tokio::spawn(serve_gateway_stream_connection(
            transport(server),
            self.store.clone(),
            self.publisher.clone(),
            "private-token".into(),
            "boot-hook".into(),
        ));
        let (reader, mut writer) = tokio::io::split(client);
        write_gateway_client_frame(
            &mut writer,
            &GatewayStreamClientFrame::Hello {
                version,
                token: token.into(),
                subscriptions,
                hooks,
            },
        )
        .await
        .unwrap();
        Connection {
            reader,
            writer,
            task,
            hook_requested,
        }
    }
}

struct Connection {
    reader: ReadHalf<DuplexStream>,
    writer: WriteHalf<DuplexStream>,
    task: JoinHandle<Result<(), nexus_common::NexusError>>,
    hook_requested: bool,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Connection {
    async fn frame(&mut self) -> Value {
        timeout(Duration::from_secs(1), self.read())
            .await
            .expect("expected private hook frame")
    }

    async fn read(&mut self) -> Value {
        loop {
            let len = self.reader.read_u32().await.unwrap() as usize;
            let mut bytes = vec![0; len];
            self.reader.read_exact(&mut bytes).await.unwrap();
            let frame: Value = serde_json::from_slice(&bytes).unwrap();
            // Gateway stream connections unconditionally forward canonical projection frames
            // even with empty session subscriptions; skip them when inspecting hook frames.
            if matches!(
                frame.get("t").and_then(Value::as_str),
                Some("projection" | "projection.batch")
            ) {
                continue;
            }
            return frame;
        }
    }

    async fn read_large_hook_len(&mut self, min_bytes: usize) -> usize {
        loop {
            let len = self.reader.read_u32().await.unwrap() as usize;
            if len >= min_bytes {
                return len;
            }
            let mut skipped = vec![0; len];
            self.reader.read_exact(&mut skipped).await.unwrap();
            let frame: Value = serde_json::from_slice(&skipped).unwrap();
            assert!(
                matches!(
                    frame.get("t").and_then(Value::as_str),
                    Some("projection" | "projection.batch")
                ),
                "unexpected small frame before large hook: {frame}"
            );
        }
    }

    async fn ready(&mut self) {
        assert_eq!(self.frame().await["t"], "ready");
        if self.hook_requested {
            assert_eq!(
                self.frame().await,
                json!({"t": "agent.hook.ready", "protocol": "nexus.agent-hook/v1"})
            );
        }
    }

    async fn quiet(&mut self) {
        assert!(
            timeout(Duration::from_millis(50), self.read())
                .await
                .is_err(),
            "unexpected hook frame"
        );
    }

    async fn ping(&mut self) {
        write_gateway_client_frame(
            &mut self.writer,
            &GatewayStreamClientFrame::Ping {
                id: Some("alive".into()),
            },
        )
        .await
        .unwrap();
    }
}

fn capabilities(version: u32, events: &[&str]) -> GatewayHookCapabilities {
    GatewayHookCapabilities {
        protocol_version: version,
        generation: "hook-fixture-v1".into(),
        events: events.iter().map(|event| (*event).into()).collect(),
        active_events: None,
        ..Default::default()
    }
}

fn output_hook() -> Option<GatewayHookCapabilities> {
    Some(capabilities(1, &["agent.output"]))
}

fn assert_hook(frame: &Value, data: &Value) {
    assert_hook_kind(frame, AgentUpdateKind::Plan, data);
}

fn assert_hook_kind(frame: &Value, kind: AgentUpdateKind, data: &Value) {
    assert_eq!(frame["t"], "agent.hook");
    let event = &frame["event"];
    assert_eq!(event["protocol"], "nexus.agent-hook/v1");
    uuid::Uuid::parse_str(event["invocationId"].as_str().unwrap())
        .expect("opaque fresh invocation UUID");
    assert_eq!(
        event["binding"],
        json!({"agentId": AGENT, "runtimeId": SESSION, "sessionId": SESSION})
    );
    assert_eq!(event["document"], json!({"kind": kind, "data": data}));
    assert_eq!(event.as_object().unwrap().len(), 4);
    let typed: GatewayStreamFrame =
        serde_json::from_value(frame.clone()).expect("private frame decodes");
    assert_eq!(serde_json::to_value(typed).unwrap(), *frame);
}

#[tokio::test]
async fn authenticated_emit_delivers_original_documents_without_subscription_or_ack() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    socket.ready().await;
    let mut ids = std::collections::HashSet::new();
    for data in [
        json!({"text": "", "entries": [], "optional": null}),
        json!({"text": "source stamp", "streamEventId": 0}),
        json!({}),
        Value::Null,
    ] {
        fixture.emit(data.clone()).await;
        let frame = socket.frame().await;
        assert_hook(&frame, &data);
        assert!(ids.insert(frame["event"]["invocationId"].as_str().unwrap().to_owned()));
        assert_eq!(
            frame["event"]["document"]["data"].get("streamEventId"),
            data.get("streamEventId")
        );
    }
    assert_eq!(fixture.row_count().await, 4);
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
}

#[tokio::test]
async fn output_before_the_observer_attaches_reaches_it_once_and_in_order() {
    async fn observed_until_pong(socket: &mut Connection) -> Vec<Value> {
        socket.ping().await;
        let mut texts = Vec::new();
        loop {
            let frame = socket.frame().await;
            match frame["t"].as_str() {
                Some("agent.hook") => {
                    texts.push(frame["event"]["document"]["data"]["text"].clone())
                }
                Some("pong") => return texts,
                _ => {}
            }
        }
    }
    let fixture = Fixture::new().await;
    // An answer the harness finished while the daemon was down, read back at start.
    fixture.emit(json!({"text": "finished while away"})).await;
    fixture.emit(json!({"text": "turn end"})).await;
    let mut first = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    first.ready().await;
    fixture.emit(json!({"text": "live"})).await;
    let mut seen = Vec::new();
    for _ in 0..20 {
        seen.extend(observed_until_pong(&mut first).await);
    }
    assert_eq!(seen, ["finished while away", "turn end", "live"]);
    first.task.abort();
    let _ = (&mut first.task).await;
    let mut next = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    next.ready().await;
    for _ in 0..20 {
        assert!(observed_until_pong(&mut next).await.is_empty());
    }
}

#[tokio::test]
async fn ordinary_catchup_never_replays_agent_hooks() {
    let fixture = Fixture::new().await;
    let mut observer = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    observer.ready().await;
    fixture.emit(json!({"text": "historical"})).await;
    observer.frame().await;
    observer.task.abort();
    let _ = (&mut observer.task).await;
    let mut socket = fixture
        .connect(
            output_hook(),
            "private-token",
            vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::Agent,
                session_id: SESSION.into(),
                after_id: 0,
            }],
            16 * 1024,
        )
        .await;
    socket.ready().await;
    let replay = socket.frame().await;
    assert_eq!(replay["t"], "agent.update");
    assert_eq!(replay["data"]["text"], "historical");
    assert_eq!(socket.frame().await["t"], "catchup.end");
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
    socket.quiet().await;
}

#[tokio::test]
async fn hook_admission_does_not_require_successful_volatile_append() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    socket.ready().await;
    fixture.store.stream_conn().execute_batch(
        "CREATE TRIGGER mem.reject_hook_test BEFORE INSERT ON stream_events BEGIN SELECT RAISE(FAIL, 'test append refused'); END;"
    ).await.unwrap();
    let data = json!({"text": "before-append"});
    fixture.emit(data.clone()).await;
    assert_hook(&socket.frame().await, &data);
    assert_eq!(fixture.row_count().await, 0);
}

#[tokio::test]
async fn absent_unsupported_or_unauthenticated_owner_does_not_change_emission() {
    let fixture = Fixture::new().await;
    for hooks in [
        None,
        Some(capabilities(2, &["agent.output"])),
        Some(capabilities(1, &["before_send"])),
    ] {
        let mut socket = fixture
            .connect(hooks, "private-token", vec![], 16 * 1024)
            .await;
        socket.ready().await;
        fixture.emit(json!({"text": "ordinary"})).await;
        socket.ping().await;
        assert_eq!(socket.frame().await["t"], "pong");
        socket.quiet().await;
    }
    let mut denied = fixture
        .connect(output_hook(), "wrong-token", vec![], 16 * 1024)
        .await;
    assert_eq!(denied.frame().await["code"], "unauthorized");
    fixture.emit(json!({"text": "after denied hello"})).await;
    assert_eq!(fixture.row_count().await, 4);
}

#[tokio::test]
async fn duplicate_owner_is_rejected_without_displacing_the_live_owner() {
    let fixture = Fixture::new().await;
    let mut first = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    first.ready().await;
    let mut duplicate = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    let denied = duplicate.frame().await;
    assert_eq!(denied["t"], "error");
    assert_eq!(denied["code"], "agent_hook_owned");
    let data = json!({"text": "retained owner"});
    fixture.emit(data.clone()).await;
    assert_hook(&first.frame().await, &data);
    first.task.abort();
    let _ = (&mut first.task).await;
    let mut successor = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    successor.ready().await;
    fixture.emit(data.clone()).await;
    assert_hook(&successor.frame().await, &data);
}

#[tokio::test]
async fn daemon_owned_recorder_refuses_legacy_gateway_agent_hook_with_distinct_code() {
    let fixture = Fixture::new().await;
    fixture.publisher.set_agent_hook_superseded_by_daemon(true);

    let mut legacy = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    let denied = legacy.frame().await;
    assert_eq!(denied["t"], "error");
    assert_eq!(denied["code"], "agent_hook_owned_by_daemon");

    // Ordinary stream emission continues normally even though legacy Gateway hook is refused.
    fixture.emit(json!({"text": "daemon owns recording"})).await;
    assert_eq!(fixture.row_count().await, 1);
}

#[tokio::test]
async fn missing_and_mismatched_runtime_ownership_refuse_hooks_but_keep_ordinary_rows() {
    for mutation in [
        "DELETE FROM agent_runtimes",
        "UPDATE sessions SET agent_id = NULL",
        "UPDATE sessions SET agent_id = 'foreign'",
        "UPDATE sessions SET kind = 'human'",
        "DELETE FROM sessions",
    ] {
        let fixture = Fixture::new().await;
        fixture.store.conn.execute_batch(mutation).await.unwrap();
        let mut socket = fixture
            .connect(output_hook(), "private-token", vec![], 16 * 1024)
            .await;
        socket.ready().await;
        fixture.emit(json!({"text": "unbound"})).await;
        socket.ping().await;
        assert_eq!(socket.frame().await["t"], "pong", "{mutation}");
        socket.quiet().await;
        assert_eq!(fixture.row_count().await, 1, "{mutation}");
    }
}

#[tokio::test]
async fn child_updates_are_not_parent_hook_observations() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    socket.ready().await;
    fixture
        .sink
        .emit(WsEvent::ChildAgentUpdate {
            session_id: SessionId(SESSION.into()),
            child: ChildStream {
                harness: "claude".into(),
                root: "native-root".into(),
                id: Some("child".into()),
                locator: "claude:child#0".into(),
                parent: None,
                parent_ref: None,
                depth: None,
                resolution: ChildResolution::RootVerified,
                evidence: None,
            },
            kind: AgentUpdateKind::Plan,
            source_ref: "child-source".into(),
            data: json!({"text": "child"}),
        })
        .await;
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
    socket.quiet().await;
    assert_eq!(fixture.row_count().await, 0);
}

#[tokio::test]
async fn immediate_three_observation_burst_survives_a_held_writer() {
    immediate_observation_burst(3).await;
}

#[tokio::test]
async fn immediate_ten_observation_burst_survives_a_held_writer() {
    immediate_observation_burst(10).await;
}

async fn immediate_observation_burst(count: usize) {
    let fixture = Fixture::new().await;
    // TurnEnd materialization legitimately clears the volatile lane. Audit actual appends
    // inside this anonymous test store, rather than mistaking that cleanup for lost input.
    fixture
        .store
        .stream_conn()
        .execute_batch(
            "CREATE TABLE mem.hook_test_appends (kind TEXT, data TEXT); \
         CREATE TRIGGER mem.audit_hook_test AFTER INSERT ON stream_events \
         BEGIN INSERT INTO hook_test_appends VALUES (NEW.kind, NEW.data); END;",
        )
        .await
        .unwrap();
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    let documents = if count == 3 {
        vec![
            (
                AgentUpdateKind::UserInput,
                json!({"text": "input".repeat(16 * 1024)}),
            ),
            (AgentUpdateKind::Text, json!({"text": "canonical reply"})),
            (AgentUpdateKind::TurnEnd, json!({})),
        ]
    } else {
        (0..count)
            .map(|index| {
                (
                    AgentUpdateKind::Text,
                    json!({"text": format!("observation-{index}:{}", "x".repeat(64 * 1024))}),
                )
            })
            .collect()
    };
    for (kind, data) in &documents {
        fixture.emit_kind(*kind, data.clone()).await;
    }
    // All ordinary appends finish before the first hook read. No pacing or receipts may
    // rescue the hook admission path while this canonical observation burst is produced.
    let mut appended = fixture
        .store
        .stream_conn()
        .query(
            "SELECT kind, data FROM mem.hook_test_appends ORDER BY rowid",
            (),
        )
        .await
        .unwrap();
    for (kind, data) in &documents {
        let row = appended
            .next()
            .await
            .unwrap()
            .expect("ordinary append completed before hook reads");
        assert_eq!(
            row.get::<String>(0).unwrap(),
            serde_json::to_value(kind).unwrap().as_str().unwrap()
        );
        let mut stored: Value =
            serde_json::from_str(&row.get::<String>(1).unwrap()).unwrap();
        if matches!(
            *kind,
            AgentUpdateKind::Text
                | AgentUpdateKind::Thinking
                | AgentUpdateKind::ToolCall
                | AgentUpdateKind::UserInput
                | AgentUpdateKind::Plan
                | AgentUpdateKind::Compaction
                | AgentUpdateKind::DeliveryStatus
        ) && data.get("createdAt").is_none()
        {
            if let Some(obj) = stored.as_object_mut() {
                assert!(
                    obj.remove("createdAt").is_some_and(|v| v.is_number()),
                    "persisted {kind:?} row should stamp numeric createdAt"
                );
            }
        }
        if let Some(obj) = stored.as_object_mut() {
            if data.get("stepNumber").is_none() {
                if let Some(step_num) = obj.remove("stepNumber") {
                    assert!(
                        step_num.is_u64(),
                        "persisted {kind:?} row stepNumber must be an unsigned integer"
                    );
                }
            }
            if data.get("stepId").is_none() {
                if let Some(step_id) = obj.remove("stepId") {
                    assert!(
                        step_id.is_string(),
                        "persisted {kind:?} row stepId must be a string"
                    );
                }
            }
        }
        assert_eq!(stored, *data);
    }
    assert!(appended.next().await.unwrap().is_none());
    let mut observed = Vec::new();
    while let Ok(frame) = timeout(Duration::from_millis(100), socket.read()).await {
        let (kind, data) = &documents[observed.len()];
        assert_hook_kind(&frame, *kind, data);
        observed.push(observed.len());
    }
    assert_eq!(
        observed,
        (0..count).collect::<Vec<_>>(),
        "burst lost hook frames"
    );
}

fn data_with_wire_size(wire_bytes: usize, prefix: &str) -> Value {
    let mut data = json!({"text": prefix});
    let empty_wire_bytes = 4 + serde_json::to_vec(&json!({
        "t": "agent.hook",
        "event": {
            "protocol": "nexus.agent-hook/v1",
            "invocationId": "00000000-0000-0000-0000-000000000000",
            "binding": {"agentId": AGENT, "runtimeId": SESSION, "sessionId": SESSION},
            "document": {"kind": "plan", "data": data},
        }
    }))
    .unwrap()
    .len();
    data["text"] = Value::String(format!(
        "{prefix}{}",
        "x".repeat(wire_bytes - empty_wire_bytes)
    ));
    data
}

#[tokio::test]
async fn exact_eight_mib_wire_limit_counts_prefix_utf8_and_json_escaping() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    let data = data_with_wire_size(8 * 1024 * 1024, "🙂\"\\\n\u{0001}");
    fixture.emit(data.clone()).await;
    fixture
        .emit(data_with_wire_size(8 * 1024 * 1024 + 1, "🙂\"\\\n\u{0001}"))
        .await;
    assert_eq!(fixture.row_count().await, 2);
    let frame = timeout(Duration::from_secs(5), socket.read())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&frame).unwrap().len() + 4,
        8 * 1024 * 1024
    );
    assert_hook(&frame, &data);
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
    let recovery = json!({"text": "after boundary rejection"});
    fixture.emit(recovery.clone()).await;
    assert_hook(&socket.frame().await, &recovery);
}

#[tokio::test]
async fn sixteen_mib_aggregate_includes_active_frame_and_releases_after_write() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    let data = data_with_wire_size(8 * 1024 * 1024, "aggregate");
    fixture.emit(data.clone()).await;
    // Prefix receipt is an explicit active-write barrier in this separate boundary test.
    // Skip any small canonical projection frame racing ahead of the 8 MiB hook frame.
    let first_len = socket.read_large_hook_len(1024 * 1024).await;
    fixture.emit(data.clone()).await;
    fixture.emit(json!({"text": "byte overflow"})).await;
    assert_eq!(fixture.row_count().await, 3);
    let mut first = vec![0; first_len];
    timeout(Duration::from_secs(5), socket.reader.read_exact(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert_hook(&serde_json::from_slice(&first).unwrap(), &data);
    assert_hook(
        &timeout(Duration::from_secs(5), socket.read())
            .await
            .unwrap(),
        &data,
    );
    socket.ping().await;
    assert_eq!(
        socket.frame().await["t"],
        "pong",
        "byte overflow must not be admitted"
    );
    fixture.emit(data.clone()).await;
    assert_hook(
        &timeout(Duration::from_secs(5), socket.read())
            .await
            .unwrap(),
        &data,
    );
}

#[tokio::test]
async fn active_write_holds_count_lease_until_completion() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    let first = json!({"text": "x".repeat(64 * 1024), "index": 0});
    fixture.emit(first.clone()).await;
    let first_len = socket.read_large_hook_len(32 * 1024).await;
    for index in 1..17 {
        fixture
            .emit(json!({"text": "queued", "index": index}))
            .await;
    }
    assert_eq!(fixture.row_count().await, 17);
    let mut bytes = vec![0; first_len];
    socket.reader.read_exact(&mut bytes).await.unwrap();
    assert_hook(&serde_json::from_slice(&bytes).unwrap(), &first);
    for index in 1..16 {
        assert_hook(
            &socket.frame().await,
            &json!({"text": "queued", "index": index}),
        );
    }
    socket.ping().await;
    assert_eq!(
        socket.frame().await["t"],
        "pong",
        "the seventeenth must be dropped"
    );
    for index in 0..16 {
        fixture
            .emit(json!({"text": "reused", "index": index}))
            .await;
    }
    for index in 0..16 {
        assert_hook(
            &socket.frame().await,
            &json!({"text": "reused", "index": index}),
        );
    }
}

#[tokio::test]
async fn cancelled_partial_write_and_queued_frames_release_both_budgets() {
    dropped_partial_write_releases_budgets(true).await;
}

#[tokio::test]
async fn failed_partial_write_and_queued_frames_release_both_budgets() {
    dropped_partial_write_releases_budgets(false).await;
}

async fn dropped_partial_write_releases_budgets(cancel: bool) {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    let data = data_with_wire_size(1024 * 1024, "cancelled");
    fixture.emit(data.clone()).await;
    socket.read_large_hook_len(512 * 1024).await;
    for _ in 1..16 {
        fixture.emit(data.clone()).await;
    }
    if cancel {
        socket.task.abort();
        assert!((&mut socket.task).await.unwrap_err().is_cancelled());
    } else {
        // Close the real peer while the server is mid-frame, without aborting its task.
        let (dummy, _) = duplex(1);
        let (reader, writer) = tokio::io::split(dummy);
        drop(std::mem::replace(&mut socket.reader, reader));
        drop(std::mem::replace(&mut socket.writer, writer));
        let error = timeout(Duration::from_secs(2), &mut socket.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        let msg = error.to_string();
        assert!(
            msg.contains("write agent hook") || msg.contains("write projection"),
            "{error}"
        );
    }
    let mut successor = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    successor.ready().await;
    for _ in 0..16 {
        fixture.emit(data.clone()).await;
    }
    assert_eq!(fixture.row_count().await, 32);
    for _ in 0..16 {
        assert_hook(
            &timeout(Duration::from_secs(5), successor.read())
                .await
                .unwrap(),
            &data,
        );
    }
    successor.ping().await;
    assert_eq!(successor.frame().await["t"], "pong");
}

#[derive(Default)]
struct FlushGate {
    held: std::sync::atomic::AtomicBool,
    hold_after_bytes: std::sync::atomic::AtomicUsize,
    written_bytes: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Notify,
    waker: futures::task::AtomicWaker,
}

struct HeldFlushStream {
    stream: DuplexStream,
    gate: Arc<FlushGate>,
}

impl tokio::io::AsyncRead for HeldFlushStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for HeldFlushStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let res = std::pin::Pin::new(&mut self.stream).poll_write(cx, bytes);
        if let std::task::Poll::Ready(Ok(n)) = res {
            self.gate
                .written_bytes
                .fetch_add(n, std::sync::atomic::Ordering::Release);
        }
        res
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.gate.waker.register(cx.waker());
        let threshold = self
            .gate
            .hold_after_bytes
            .load(std::sync::atomic::Ordering::Acquire);
        let written = self
            .gate
            .written_bytes
            .load(std::sync::atomic::Ordering::Acquire);
        if self.gate.held.load(std::sync::atomic::Ordering::Acquire) && written >= threshold {
            self.gate.entered.notify_one();
            std::task::Poll::Pending
        } else {
            std::pin::Pin::new(&mut self.stream).poll_flush(cx)
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn completed_body_keeps_its_leases_until_flush_finishes() {
    let fixture = Fixture::new().await;
    let gate = Arc::new(FlushGate::default());
    let mut socket = fixture
        .connect_transport(output_hook(), "private-token", vec![], 128, 1, |stream| {
            HeldFlushStream {
                stream,
                gate: gate.clone(),
            }
        })
        .await;
    socket.ready().await;
    gate.hold_after_bytes
        .store(1024 * 1024, std::sync::atomic::Ordering::Release);
    gate.held.store(true, std::sync::atomic::Ordering::Release);
    let data = data_with_wire_size(1024 * 1024, "held flush");
    fixture.emit(data.clone()).await;
    assert_hook(
        &timeout(Duration::from_secs(5), socket.read())
            .await
            .unwrap(),
        &data,
    );
    timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    for _ in 1..16 {
        fixture.emit(data.clone()).await;
    }
    fixture.emit(json!({"text": "flush overflow"})).await;
    assert_eq!(fixture.row_count().await, 17);
    gate.held.store(false, std::sync::atomic::Ordering::Release);
    gate.waker.wake();
    for _ in 1..16 {
        assert_hook(
            &timeout(Duration::from_secs(5), socket.read())
                .await
                .unwrap(),
            &data,
        );
    }
    socket.ping().await;
    assert_eq!(
        socket.frame().await["t"],
        "pong",
        "flush retains count and bytes after body write"
    );
    // Pong is selected independently of queued observations. A new FIFO sentinel must be
    // next even if pong won the select while an erroneously admitted overflow was queued.
    let recovery = json!({"text": "recovered after held flush"});
    fixture.emit(recovery.clone()).await;
    assert_hook(&socket.frame().await, &recovery);
}

/// Pause a real Store query on its dedicated test thread, not through a production test hook.
/// The release channel disconnects on unwind and the callback has a deadline as a final guard.
struct PausedObservation {
    release: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct PauseQuery {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

thread_local! {
    static QUERY_PAUSE: std::cell::RefCell<Option<PauseQuery>> = const { std::cell::RefCell::new(None) };
}

fn install_query_trace() {
    static INSTALLED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    INSTALLED.get_or_init(|| {
        struct QuerySubscriber;
        impl tracing::Subscriber for QuerySubscriber {
            fn register_callsite(
                &self,
                _: &'static tracing::Metadata<'static>,
            ) -> tracing::subscriber::Interest {
                tracing::subscriber::Interest::sometimes()
            }
            fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
                Some(tracing::level_filters::LevelFilter::TRACE)
            }
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                struct Query(bool);
                impl tracing::field::Visit for Query {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        if field.name() == "message" {
                            let message = format!("{value:?}");
                            self.0 = message.starts_with("preparing `")
                                && message.contains("FROM sessions WHERE session_id");
                        }
                    }
                }
                let mut query = Query(false);
                event.record(&mut query);
                if query.0 {
                    QUERY_PAUSE.with_borrow_mut(|pause| {
                        if let Some(pause) = pause {
                            if let Some(entered) = pause.entered.take() {
                                let _ = entered.send(());
                                let _ = pause.release.recv_timeout(Duration::from_secs(10));
                            }
                        }
                    });
                }
            }
        }
        tracing::dispatcher::set_global_default(tracing::Dispatch::new(QuerySubscriber)).unwrap();
    });
}

/// Install tracing before any SQL in a disposable child. Per-thread default subscribers
/// proved unreliable under parallel callsite initialization; no production seam is added.
async fn in_query_test_child(name: &str) -> bool {
    const CHILD: &str = "NEXUS_AGENT_HOOK_QUERY_TEST_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(name) {
        install_query_trace();
        return true;
    }
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, name)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let output = tokio::spawn(async move {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let (a, b) = tokio::join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut err));
        a.unwrap();
        b.unwrap();
        (out, err)
    });
    let result = timeout(Duration::from_secs(20), child.wait()).await;
    if result.is_err() {
        // Explicitly kill AND reap, rather than relying only on kill-on-drop's signal.
        child.kill().await.unwrap();
        child.wait().await.unwrap();
    }
    let (out, err) = output.await.unwrap();
    let status = result
        .expect("query-test child timed out and was reaped")
        .unwrap();
    let out = String::from_utf8_lossy(&out);
    let err = String::from_utf8_lossy(&err);
    assert!(status.success(), "{name}: {status}\n{out}\n{err}");
    assert!(
        out.contains("1 passed; 0 failed"),
        "child must actually execute its test: {out}"
    );
    println!("{name}: {status}\n{out}");
    false
}

impl PausedObservation {
    async fn start(sink: WsSink) -> Self {
        let (paused, waiting) = Self::spawn(sink, json!({"text": "old owner validation"}));
        timeout(Duration::from_secs(2), waiting)
            .await
            .expect("real Store validation started")
            .unwrap();
        paused
    }

    fn spawn(sink: WsSink, data: Value) -> (Self, tokio::sync::oneshot::Receiver<()>) {
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            QUERY_PAUSE.set(Some(PauseQuery {
                entered: Some(entered),
                release: released,
            }));
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(sink.emit(WsEvent::AgentUpdate {
                    session_id: SessionId(SESSION.into()),
                    kind: AgentUpdateKind::Plan,
                    data,
                }));
            // This is a dedicated thread: TLS is destroyed even if runtime execution panics.
            QUERY_PAUSE.take();
        });
        let paused = Self {
            release: Some(release),
            thread: Some(thread),
        };
        (paused, waiting)
    }

    fn finish(mut self) {
        let _ = self.release.take().unwrap().send(());
        self.thread.take().unwrap().join().unwrap();
    }
}

impl Drop for PausedObservation {
    fn drop(&mut self) {
        self.release.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[tokio::test]
async fn old_owner_validation_shares_successor_budget_and_never_redirects() {
    if !in_query_test_child("old_owner_validation_shares_successor_budget_and_never_redirects")
        .await
    {
        return;
    }
    let fixture = Fixture::new().await;
    fixture.emit(json!({"text": "warm-presence"})).await;
    let mut first = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    first.ready().await;
    let pending = PausedObservation::start(fixture.sink.clone()).await;
    first.task.abort();
    assert!((&mut first.task).await.unwrap_err().is_cancelled());
    let mut successor = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    successor.ready().await;
    for index in 0..16 {
        fixture
            .emit(json!({"text": "successor", "index": index}))
            .await;
    }
    assert_eq!(fixture.row_count().await, 17);
    // Finishing validation targets the captured closed sender, not the successor. Its failed
    // send must return the final count lease and any byte lease exactly once.
    pending.finish();
    assert_eq!(fixture.row_count().await, 18);
    for index in 0..15 {
        assert_hook(
            &successor.frame().await,
            &json!({"text": "successor", "index": index}),
        );
    }
    successor.ping().await;
    assert_eq!(successor.frame().await["t"], "pong");
    let recovered = data_with_wire_size(1024 * 1024, "recovered after closed sender");
    for _ in 0..16 {
        fixture.emit(recovered.clone()).await;
    }
    for _ in 0..16 {
        assert_hook(
            &timeout(Duration::from_secs(5), successor.read())
                .await
                .unwrap(),
            &recovered,
        );
    }
}

#[tokio::test]
async fn sixteen_preparing_observations_exhaust_count_before_more_store_queries() {
    if !in_query_test_child(
        "sixteen_preparing_observations_exhaust_count_before_more_store_queries",
    )
    .await
    {
        return;
    }
    let fixture = Fixture::new().await;
    // Warm WsSink's turn_presence_cache before attaching the hook so PausedObservation
    // intercepts only observe_agent_output's Store validation query.
    fixture.emit(json!({"text": "warm-presence"})).await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    // Drain the pre-connect warm-presence observation buffered in the waiting lane.
    assert_hook(&socket.frame().await, &json!({"text": "warm-presence"}));
    let mut preparing = Vec::new();
    for _ in 0..16 {
        preparing.push(PausedObservation::start(fixture.sink.clone()).await);
    }
    let (overflow, queried) = PausedObservation::spawn(
        fixture.sink.clone(),
        json!({"text": "preparation overflow"}),
    );
    assert!(
        timeout(Duration::from_secs(2), queried)
            .await
            .unwrap()
            .is_err(),
        "overflow must skip Store validation entirely"
    );
    overflow.finish();
    assert_eq!(
        fixture.row_count().await,
        2,
        "ordinary emission finishes while all preparations are held"
    );
    for pending in preparing {
        pending.finish();
    }
    assert_eq!(fixture.row_count().await, 18);
    for _ in 0..16 {
        assert_hook(
            &socket.frame().await,
            &json!({"text": "old owner validation"}),
        );
    }
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
}

#[tokio::test]
async fn stalled_writer_bounds_all_outstanding_hooks_at_sixteen_without_blocking_append() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 128)
        .await;
    socket.ready().await;
    for index in 0..17 {
        fixture
            .emit(json!({"text": "x".repeat(64 * 1024), "index": index}))
            .await;
    }
    assert_eq!(fixture.row_count().await, 17);
    let mut observed = Vec::new();
    while let Ok(frame) = timeout(Duration::from_millis(50), socket.read()).await {
        assert_eq!(frame["t"], "agent.hook");
        observed.push(
            frame["event"]["document"]["data"]["index"]
                .as_u64()
                .unwrap(),
        );
    }
    assert_eq!(observed, (0..16).collect::<Vec<_>>());
    drop(socket);
    fixture.emit(json!({"text": "after disconnect"})).await;
    assert_eq!(fixture.row_count().await, 18);
}

#[tokio::test]
async fn oversized_hook_is_dropped_without_changing_append_or_poisoning_owner() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    socket.ready().await;
    fixture
        .emit(json!({"text": "x".repeat(8 * 1024 * 1024)}))
        .await;
    assert_eq!(fixture.row_count().await, 1);
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
    socket.quiet().await;
    let data = json!({"text": "after oversize"});
    fixture.emit(data.clone()).await;
    assert_hook(&socket.frame().await, &data);
}

#[tokio::test]
async fn unsupported_hello_version_does_not_acknowledge_observer_attachment() {
    let fixture = Fixture::new().await;
    let mut socket = fixture
        .connect_version(output_hook(), "private-token", vec![], 16 * 1024, 2)
        .await;
    socket.ready().await;
    fixture.emit(json!({"text": "unsupported version"})).await;
    socket.ping().await;
    assert_eq!(socket.frame().await["t"], "pong");
    socket.quiet().await;
    assert_eq!(fixture.row_count().await, 1);
}

#[tokio::test]
async fn observer_attachment_does_not_displace_legacy_message_hook_owner() {
    let fixture = Fixture::new().await;
    let mut legacy = fixture
        .connect(
            Some(capabilities(1, &["before_send"])),
            "private-token",
            vec![],
            16 * 1024,
        )
        .await;
    legacy.ready().await;
    let mut observer = fixture
        .connect(output_hook(), "private-token", vec![], 16 * 1024)
        .await;
    observer.ready().await;
    let request = HookBeforeSendRequest {
        evaluation_id: "legacy-evaluation".into(),
        message: HookMessage {
            sender: HookSender {
                agent_id: None,
                name: "fixture".into(),
            },
            target: SendTarget::Post {
                thread: "fixture-thread".into(),
            },
            body: "legacy-body".into(),
            summary: None,
            mention: vec![],
            metadata: Default::default(),
            answers: Vec::new(),
        },
    };
    let bridge = fixture.publisher.hook_bridge();
    let message = request.message.clone();
    let pending = tokio::spawn(async move {
        bridge
            .evaluate(
                HookEvaluationRequest::BeforeSend(request),
                Duration::from_secs(1),
            )
            .await
    });
    let frame = legacy.frame().await;
    assert_eq!(frame["t"], "hook.evaluate");
    write_gateway_client_frame(
        &mut legacy.writer,
        &GatewayStreamClientFrame::HookResult {
            correlation_id: frame["evaluation"]["correlationId"]
                .as_str()
                .unwrap()
                .into(),
            result: Some(HookEvaluationResponse::BeforeSend(
                nexus_contracts::HookBeforeSendResult {
                    evaluation_id: "legacy-evaluation".into(),
                    action: nexus_contracts::HookAction::Continue,
                    message,
                    timing: None,
                    executed_by: vec![],
                },
            )),
            error: None,
        },
    )
    .await
    .unwrap();
    pending.await.unwrap().unwrap();
    observer.quiet().await;
}

#[tokio::test]
async fn hook_delivery_preserves_partially_read_client_header_and_body() {
    for split in [2, 6] {
        let fixture = Fixture::new().await;
        let mut socket = fixture
            .connect(output_hook(), "private-token", vec![], 16 * 1024)
            .await;
        socket.ready().await;
        let payload = serde_json::to_vec(&json!({"t": "ping", "id": "partial"})).unwrap();
        let mut wire = (payload.len() as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(&payload);
        socket.writer.write_all(&wire[..split]).await.unwrap();
        tokio::task::yield_now().await;
        let data = json!({"text": "while client frame is partial"});
        fixture.emit(data.clone()).await;
        assert_hook(&socket.frame().await, &data);
        socket.writer.write_all(&wire[split..]).await.unwrap();
        assert_eq!(socket.frame().await, json!({"t": "pong", "id": "partial"}));
    }
}

/// Opt-in process fixture for the connected Gateway/SDK/PACT qualification. The parent owns
/// the temporary root and cleanup; this helper never discovers or connects to a host daemon.
#[cfg(unix)]
#[tokio::test]
#[ignore = "requires a parent-created NEXUS_AGENT_HOOK_FIXTURE_ROOT and JSONL stdin"]
async fn gateway_hook_fixture() {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::path::PathBuf;

    use nexus::daemon::gateway_stream_socket::GatewayStreamEndpoint;
    use tokio::io::AsyncBufReadExt;
    use tokio::net::UnixListener;
    use tokio::task::JoinSet;

    let root = PathBuf::from(
        std::env::var_os("NEXUS_AGENT_HOOK_FIXTURE_ROOT")
            .expect("explicit temporary fixture root is required"),
    );
    let temporary = std::env::temp_dir().canonicalize().unwrap();
    assert!(root.is_absolute() && root.is_dir());
    assert_eq!(
        root.canonicalize().unwrap(),
        root,
        "fixture root must not traverse symlinks"
    );
    assert!(root.starts_with(&temporary) && root != temporary);
    assert!(root
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("nexus-agent-hook-"));

    let fixture = Fixture::new().await;
    let socket = root.join("core.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let endpoint = GatewayStreamEndpoint {
        version: 1,
        path: socket,
        token: "private-token".into(),
        daemon_boot_id: "boot-hook".into(),
        created_at: nexus_common::now(),
    };
    let mut manifest = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join("gateway-stream-endpoint.json"))
        .unwrap();
    manifest
        .write_all(&serde_json::to_vec(&endpoint).unwrap())
        .unwrap();
    manifest.flush().unwrap();
    let store = fixture.store.clone();
    let publisher = fixture.publisher.clone();
    let serving = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept(), if connections.len() < 4 => {
                    let (stream, _) = accepted.unwrap();
                    connections.spawn(serve_gateway_stream_connection(
                        stream, store.clone(), publisher.clone(), "private-token".into(), "boot-hook".into(),
                    ));
                }
                completed = connections.join_next(), if !connections.is_empty() => {
                    completed.unwrap().unwrap().unwrap();
                }
            }
        }
    });
    fn marker(op: &str) {
        println!("HOOK_FIXTURE:{}", json!({"op": op}));
        std::io::stdout().flush().unwrap();
    }
    marker("ready");
    let mut commands = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = commands.next_line().await.unwrap() {
        let command: Value = serde_json::from_str(&line).expect("JSONL fixture command");
        match command.get("op").and_then(Value::as_str) {
            Some("emit") => {
                let kind: AgentUpdateKind =
                    serde_json::from_value(command.get("kind").expect("emit kind").clone())
                        .expect("known agent update kind");
                let data = command.get("data").expect("emit original data").clone();
                fixture
                    .sink
                    .emit(WsEvent::AgentUpdate {
                        session_id: SessionId(SESSION.into()),
                        kind,
                        data,
                    })
                    .await;
                marker("emitted");
            }
            Some("stop") => break,
            _ => panic!("unsupported fixture operation"),
        }
    }
    serving.abort();
    let _ = serving.await;
    marker("stopped");
    // Endpoint and socket files remain inside the parent-owned temporary root for inspection.
}

#[tokio::test]
async fn tool_observer_receives_plain_turn_and_returning_recorder_never_gets_late_result() {
    let home = tempfile::tempdir().unwrap();
    let db = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let fixture = Fixture::with_store(Arc::new(db.compatibility_store())).await;
    let mut tool = fixture
        .connect(
            Some(capabilities(
                1,
                &["agent.output", "agent.output.observeOnly"],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    tool.ready().await;
    for key in ["absent", "disabled"] {
        if key == "disabled" {
            std::fs::write(
                home.path().join("nexus.toml"),
                "[recording]\nenabled=false\n",
            )
            .unwrap();
        }
        fixture
            .emit_kind(
                AgentUpdateKind::ToolCall,
                json!({"id":key,"tool":"read","status":"running"}),
            )
            .await;
        assert_eq!(tool.frame().await["event"]["document"]["data"]["id"], key);
        fixture
            .emit_kind(AgentUpdateKind::TurnEnd, json!({"ok":true}))
            .await;
        assert_eq!(tool.frame().await["event"]["document"]["kind"], "turn_end");
    }
    drop(tool);
    std::fs::write(
        home.path().join("nexus.toml"),
        "[recording]\nenabled=true\n",
    )
    .unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    drop(fixture);
    drop(db);
    let restarted = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(restarted.compatibility_store());
    let sink = WsSink::new(16, Some(store.clone())).with_gateway_stream(publisher.clone());
    let attached = Fixture {
        store,
        sink,
        publisher,
    };
    let mut pact = attached
        .connect(output_hook(), "private-token", vec![], 16384)
        .await;
    pact.ready().await;
    attached
        .emit_kind(
            AgentUpdateKind::ToolCall,
            json!({"id":"disabled","status":"completed","output":"late result"}),
        )
        .await;
    pact.ping().await;
    assert_eq!(pact.frame().await["t"], "pong");
    let row=attached.store.identity_conn().query("SELECT COUNT(DISTINCT turn_position), COUNT(*), MAX(data LIKE '%late result%') FROM chat_plain_pieces",()).await.unwrap().next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<i64>(2).unwrap()
        ),
        (2, 5, 1)
    );
}

#[tokio::test]
async fn tool_observer_never_consumes_waiting_or_continuing_recorder_frames() {
    let fixture = Fixture::new().await;
    fixture.emit(json!({"text":"waiting"})).await;
    let mut observer = fixture
        .connect(
            Some(capabilities(
                1,
                &["agent.output", "agent.output.observeOnly"],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    observer.ready().await;
    fixture.emit(json!({"text":"continuing"})).await;
    observer.ping().await;
    assert_eq!(observer.frame().await["t"], "pong");
    observer.task.abort();
    let _ = (&mut observer.task).await;
    let mut recorder = fixture
        .connect(output_hook(), "private-token", vec![], 16384)
        .await;
    recorder.ready().await;
    for expected in ["waiting", "continuing"] {
        assert_eq!(
            recorder.frame().await["event"]["document"]["data"]["text"],
            expected
        );
    }
}

#[tokio::test]
async fn oversized_observer_frame_cannot_downgrade_a_committed_plain_turn() {
    use nexus::daemon::core_events::{CoreEventFilter, CoreEventHub, SubscriberDelivery};
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("nexus.toml"),
        "[recording]\nenabled=false\n",
    )
    .unwrap();
    let db = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let fixture = Fixture::with_store(Arc::new(db.compatibility_store())).await;
    let hub = Arc::new(CoreEventHub::new());
    fixture.sink.attach_core_events(hub.clone());
    let mut observer = fixture
        .connect(
            Some(capabilities(
                1,
                &["agent.output", "agent.output.observeOnly"],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    observer.ready().await;
    fixture
        .sink
        .emit(WsEvent::AgentUpdate {
            session_id: SessionId(SESSION.into()),
            kind: AgentUpdateKind::ToolCall,
            data: json!({"id":"large","status":"completed","output":"x".repeat(8*1024*1024+1)}),
        })
        .await;
    let (sub, _) = hub.subscribe(CoreEventFilter {
        events: ["live.piece".into()].into(),
        ..Default::default()
    });
    fixture
        .emit_kind(AgentUpdateKind::TurnEnd, json!({"ok":true}))
        .await;
    assert_eq!(
        observer.frame().await["event"]["document"]["kind"],
        "turn_end"
    );
    let frame = timeout(Duration::from_secs(3), async {
        loop {
            if let SubscriberDelivery::Frame { frame, .. } = sub.next().await {
                if frame.data["pieceKind"] == "turn_recorded" {
                    break frame;
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(frame.data["complete"], true, "{:?}", frame.data);
}

#[tokio::test]
async fn daemon_supersession_preserves_tool_observer_refuses_probe_and_writer_and_keeps_probe_non_recording() {
    let home = tempfile::tempdir().unwrap();
    let db = nexus_store::DaemonStore::open(home.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(db.compatibility_store());
    let fixture = Fixture::with_store(store.clone()).await;

    // 1. Before daemon supersession: an ownership probe (`agent.output.probeOwner`) connects
    //    cleanly as non-recording so turns emitted during Gateway setup persist to plain SQLite.
    let mut probe_before = fixture
        .connect(
            Some(capabilities(
                1,
                &[
                    "agent.output",
                    "agent.output.observeOnly",
                    "agent.output.probeOwner",
                ],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    probe_before.ready().await;
    fixture.emit(json!({"text": "during-probe-setup"})).await;
    fixture
        .emit_kind(AgentUpdateKind::TurnEnd, json!({"ok": true}))
        .await;
    assert_eq!(
        probe_before.frame().await["event"]["document"]["data"]["text"],
        "during-probe-setup"
    );
    assert_eq!(
        probe_before.frame().await["event"]["document"]["kind"],
        "turn_end"
    );
    let setup_owner: String = store
        .identity_conn()
        .query(
            "SELECT owner FROM chat_turn_owners WHERE session_id = ?1 LIMIT 1",
            libsql::params![SESSION],
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .expect("turn during probe setup must claim owner")
        .get(0)
        .unwrap();
    assert_eq!(
        setup_owner, "sqlite",
        "probe during setup must remain non-recording so turns persist to plain SQLite"
    );
    drop(probe_before);
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 2. Enable daemon supersession: a genuine `observeOnly` tool observer connects and receives
    //    actual emitted frames while probes and legacy writers are refused BEFORE `ready`, even
    //    while the genuine tool observer holds the lane.
    fixture.publisher.set_agent_hook_superseded_by_daemon(true);

    let mut tool = fixture
        .connect(
            Some(capabilities(
                1,
                &["agent.output", "agent.output.observeOnly"],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    tool.ready().await;

    // Probe refused with `agent_hook_owned_by_daemon` before `ready` while tool holds the lane.
    let mut refused_probe = fixture
        .connect(
            Some(capabilities(
                1,
                &[
                    "agent.output",
                    "agent.output.observeOnly",
                    "agent.output.probeOwner",
                ],
            )),
            "private-token",
            vec![],
            16384,
        )
        .await;
    let probe_err = refused_probe.frame().await;
    assert_eq!(probe_err["t"], "error");
    assert_eq!(probe_err["code"], "agent_hook_owned_by_daemon");

    // Legacy recorder writer refused with `agent_hook_owned_by_daemon` before `ready`.
    let mut refused_writer = fixture
        .connect(
            Some(capabilities(1, &["agent.output"])),
            "private-token",
            vec![],
            16384,
        )
        .await;
    let writer_err = refused_writer.frame().await;
    assert_eq!(writer_err["t"], "error");
    assert_eq!(writer_err["code"], "agent_hook_owned_by_daemon");

    // Genuine tool observer stays connected and receives live emitted frames (both plain and
    // daemon-PACT-owned `plain == false` frames)!
    fixture
        .emit(json!({"text": "observed-under-daemon-recording"}))
        .await;
    let delivered = tool.frame().await;
    assert_eq!(
        delivered["event"]["document"]["data"]["text"],
        "observed-under-daemon-recording"
    );
    fixture
        .publisher
        .observe_agent_output(
            &store,
            &SessionId(SESSION.into()),
            AgentUpdateKind::Text,
            &json!({"text": "observed-pact-owned-piece"}),
            false,
        )
        .await;
    let pact_delivered = tool.frame().await;
    assert_eq!(
        pact_delivered["event"]["document"]["data"]["text"],
        "observed-pact-owned-piece"
    );
}

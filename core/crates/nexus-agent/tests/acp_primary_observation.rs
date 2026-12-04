//! Canonical primary projection through public Agent attachment and a disposable native peer.
use async_trait::async_trait;
use nexus_agent::{
    adapter::{engine::HarnessCommand, spawn_spec::SpawnSpecAdapter},
    Adapter, AdapterRegistry, Agent, LaunchCtx,
};
use nexus_contracts::{acp::AcpMessage, *};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: AgentId("fixture-agent".into()),
        runtime_id: "fixture-runtime".into(),
        session_id: "fixture-runtime".into(),
        conversation_id: None,
    }
}
fn caller() -> Caller {
    Caller {
        agent_id: Some(AgentId("trusted-caller".into())),
        session: "caller-runtime".into(),
        name: "operator".into(),
        project: "label".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: Some("SECRET-NOT-EVIDENCE".into()),
        principal_id: Some("principal".into()),
    }
}
struct Identity;
#[async_trait]
impl IdentityPort for Identity {
    async fn register(&self, _: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }
    async fn whoami(&self, _: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }
    async fn resolve(&self, _: &str, _: &str) -> Result<Caller, ContractError> {
        Ok(Caller {
            agent_id: Some(target().agent_id),
            session: target().session_id,
            ..caller()
        })
    }
    async fn members(
        &self,
        _: &Caller,
        _: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }
    async fn status(&self, _: &Caller, _: StatusRequest) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }
    async fn heartbeat(&self, _: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _: &str,
        _: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}
struct Events {
    events: Mutex<Vec<(AgentUpdateKind, serde_json::Value)>>,
    changed: tokio::sync::Notify,
    blocked: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    started: AtomicUsize,
    inflight: AtomicUsize,
    inflight_keys: Mutex<std::collections::BTreeSet<String>>,
    lifecycle_changed: tokio::sync::Notify,
}
impl Default for Events {
    fn default() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            changed: tokio::sync::Notify::new(),
            blocked: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            started: AtomicUsize::new(0),
            inflight: AtomicUsize::new(0),
            inflight_keys: Mutex::new(std::collections::BTreeSet::new()),
            lifecycle_changed: tokio::sync::Notify::new(),
        }
    }
}
struct InflightEvent<'a>(&'a Events, Option<String>);
impl Drop for InflightEvent<'_> {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::AcqRel);
        if let Some(key) = &self.1 {
            self.0.inflight_keys.lock().unwrap().remove(key);
        }
        self.0.lifecycle_changed.notify_waiters();
    }
}
#[async_trait]
impl EventSink for Events {
    async fn emit(&self, event: WsEvent) {
        if let WsEvent::AgentUpdate {
            session_id,
            kind,
            data,
        } = event
        {
            let _inflight;
            if self.blocked.load(Ordering::Acquire) {
                self.started.fetch_add(1, Ordering::AcqRel);
                self.inflight.fetch_add(1, Ordering::AcqRel);
                let key = data["_meta"]["io.egregore.nexus/acpObservation"]["nativeRequestIdJson"]
                    .as_str()
                    .map(str::to_owned);
                if let Some(key) = &key {
                    self.inflight_keys.lock().unwrap().insert(key.clone());
                }
                _inflight = Some(InflightEvent(self, key));
                self.lifecycle_changed.notify_waiters();
                self.entered.notify_one();
                self.release.acquire().await.unwrap().forget();
            } else {
                _inflight = None;
            }
            assert_eq!(session_id, target().session_id);
            self.events.lock().unwrap().push((kind, data));
            self.changed.notify_one();
        }
    }
}
impl Events {
    async fn inflight_native_keys(&self, expected: &std::collections::BTreeSet<String>) -> bool {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let changed = self.lifecycle_changed.notified();
                if *self.inflight_keys.lock().unwrap() == *expected {
                    break;
                }
                changed.await;
            }
        })
        .await
        .is_ok()
    }
    async fn inflight_count(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let changed = self.lifecycle_changed.notified();
                if self.inflight.load(Ordering::Acquire) == expected {
                    break;
                }
                changed.await;
            }
        })
        .await
        .expect("bounded sink emission/cancellation progress");
    }
    async fn count(&self, count: usize) {
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let changed = self.changed.notified();
                if self.events.lock().unwrap().len() >= count {
                    break;
                }
                changed.await;
            }
        })
        .await;
        assert!(
            result.is_ok(),
            "missing canonical primary observations: {:?}",
            self.events.lock().unwrap()
        );
    }
}
async fn fixture(
    flags: &[(&str, &str)],
    events: Arc<dyn EventSink>,
) -> (Agent, Arc<SpawnSpecAdapter>) {
    fixture_context(flags, events, LaunchCtx::default()).await
}
async fn fixture_context(
    flags: &[(&str, &str)],
    events: Arc<dyn EventSink>,
    ctx: LaunchCtx,
) -> (Agent, Arc<SpawnSpecAdapter>) {
    let native = Arc::new(SpawnSpecAdapter::new(
        HarnessId::new("fixture").unwrap(),
        HarnessCommand {
            program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
            env: std::iter::once(("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()))
                .chain(flags.iter().map(|(k, v)| ((*k).into(), (*v).into())))
                .collect(),
            ..Default::default()
        },
        ctx,
    ));
    native.open_session().await.unwrap();
    let agent = Agent::new(AdapterRegistry::new(), Arc::new(Identity), events);
    agent.bind_session(
        target().session_id,
        "fixture",
        "label",
        native.clone(),
        false,
    );
    (agent, native)
}
fn prompt(content: &str) -> AcpMessage {
    AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":"raw-prompt","method":"session/prompt","params":{{"sessionId":"primary","prompt":{content},"_meta":{{"caller":"SPOOFED"}}}}}}"#)).unwrap()
}
async fn next(attachment: &mut AcpAttachment) -> AcpInboundMessage {
    tokio::time::timeout(Duration::from_secs(3), attachment.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn native_primary_public_agent_attachment_projects_input_text_tool_terminal_exactly_once() {
    let events = Arc::new(Events::default());
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"native answer"}}},{"sessionId":"fake-session-1","update":{"sessionUpdate":"tool_call","toolCallId":"tool-1","title":"Read","kind":"read","status":"pending","rawInput":{"path":"file"}}}]"#;
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_UPDATES", updates)], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let content = r#"[ {"type":"text","text":"inspect","_meta":{"exact":1e0,"big":9007199254740993,"unknown":null}} ]"#;
    attached.sender().send(prompt(content)).await.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["content"]["text"],
        "native answer"
    );
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["toolCallId"],
        "tool-1"
    );
    let result = next(&mut attached).await;
    assert_eq!(result.message().value()["id"], "raw-prompt");
    assert!(result.message().value()["result"]["_meta"]["raw_request"]
        .as_str()
        .unwrap()
        .contains(content));
    events.count(4).await;
    let recorded = events.events.lock().unwrap();
    assert_eq!(
        recorded
            .iter()
            .map(|(kind, _)| kind.clone())
            .collect::<Vec<_>>(),
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::TurnEnd
        ]
    );
    assert_eq!(recorded[0].1["text"], "inspect");
    assert_eq!(recorded[0].1["originalContentJson"], content);
    assert_eq!(
        recorded[0].1["_meta"]["io.egregore.nexus/acpObservation"]["caller"]["name"],
        "operator"
    );
    assert_eq!(
        recorded[0].1["_meta"]["io.egregore.nexus/acpObservation"]["boundary"],
        "local_write_flushed"
    );
    assert!(!serde_json::to_string(&recorded[0].1)
        .unwrap()
        .contains("SECRET-NOT-EVIDENCE"));
    assert_eq!(recorded[3].1["stopReason"], "end_turn");
    drop(recorded);
    native.kill().await;
}

#[tokio::test]
async fn escaped_object_keys_preserve_primary_projection_and_lexical_prompt_evidence() {
    for (case, params_key, prompt_key, root_extra, params_extra) in [
        ("ordinary", "params", "prompt", "", ""),
        ("escaped root params", r"par\u0061ms", "prompt", "", ""),
        ("escaped prompt", "params", r"pro\u006dpt", "", ""),
        ("escaped both", r"par\u0061ms", r"pro\u006dpt", "", ""),
        (
            "escaped unrelated root key",
            "params",
            "prompt",
            r#", "extr\u0061":{"opaque":null}"#,
            "",
        ),
        (
            "escaped unrelated params key",
            "params",
            "prompt",
            "",
            r#", "prob\u0065":{"opaque":null}"#,
        ),
        (
            "escaped metadata keys",
            "params",
            "prompt",
            r#", "_m\u0065ta":{"probe\u004bey":"root"}"#,
            r#", "_m\u0065ta":{"probe\u004bey":"params"}"#,
        ),
    ] {
        let events = Arc::new(Events::default());
        let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"native answer"}}}]"#;
        let (agent, native) =
            fixture(&[("FAKE_ACP_PROTOCOL_UPDATES", updates)], events.clone()).await;
        let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        let content = r#"[ {"ty\u0070e":"text","te\u0078t":"escaped \u0070ayload","_m\u0065ta":{"probe\u004bey":"v\u0061lue","exact":1e0,"escaped":"quote: \" slash: \\"}} ]"#;
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":"escaped-key-probe","method":"session/prompt"{root_extra},"{params_key}":{{"sessionId":"primary","{prompt_key}":{content}{params_extra}}}}}"#
        );
        let request = AcpMessage::parse(1, &wire).expect(case);
        attached.sender().send(request).await.unwrap();
        let raw_update = next(&mut attached).await;
        let raw_reply = next(&mut attached).await;
        let observed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let changed = events.changed.notified();
                if events.events.lock().unwrap().len() >= 3 {
                    break;
                }
                changed.await;
            }
        })
        .await
        .is_ok();
        let recorded = events.events.lock().unwrap().clone();
        native.kill().await;

        assert_eq!(
            raw_update.message().value()["params"]["update"]["content"]["text"],
            "native answer",
            "raw progress: {case}"
        );
        assert_eq!(raw_reply.message().value()["id"], "escaped-key-probe");
        assert!(
            raw_reply.message().value()["result"]["_meta"]["raw_request"]
                .as_str()
                .unwrap()
                .contains(content),
            "native lexical prompt array: {case}"
        );
        assert!(
            observed,
            "valid escaped object keys must not silently disable primary observation: {case}"
        );
        assert_eq!(
            recorded.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
            vec![
                AgentUpdateKind::UserInput,
                AgentUpdateKind::Text,
                AgentUpdateKind::TurnEnd
            ],
            "exactly-once ordered projection: {case}"
        );
        assert_eq!(recorded[0].1["text"], "escaped payload");
        assert_eq!(
            recorded[0].1["originalContentJson"], content,
            "lexical key/content escapes: {case}"
        );
        assert_eq!(recorded[2].1["stopReason"], "end_turn");
        let escaped_content = serde_json::to_string(content).unwrap();
        let fragment = &escaped_content[1..escaped_content.len() - 1];
        assert!(
            raw_reply.message().raw_json().contains(fragment),
            "raw reply lexical escapes: {case}"
        );
        assert!(
            recorded[2].1["_meta"]["io.egregore.nexus/acpObservation"]["originalMessageJson"]
                .as_str()
                .unwrap()
                .contains(fragment),
            "opaque native result lexical escapes: {case}"
        );
    }
}

#[tokio::test]
async fn native_connection_retirement_cancels_blocked_optional_projection() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], events.clone()).await;
    let attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"held"}]"#))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), events.entered.notified())
        .await
        .unwrap();
    native.kill().await;
    events.release.add_permits(16);
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        events.events.lock().unwrap().is_empty(),
        "known native retirement must stop a still-cooperative sink future"
    );
    assert!(agent.active_turn_sessions().is_empty());
}

#[tokio::test]
async fn changed_native_primary_root_retires_old_completed_projection_but_fresh_root_is_usable() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[], events.clone()).await;
    let mut old = agent.attach_acp(&caller(), &target()).await.unwrap();
    old.sender()
        .send(prompt(r#"[{"type":"text","text":"old root"}]"#))
        .await
        .unwrap();
    next(&mut old).await;
    tokio::time::timeout(Duration::from_secs(2), events.entered.notified())
        .await
        .unwrap();
    native.new_session_only().await.unwrap();
    events.release.add_permits(16);
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        events.events.lock().unwrap().is_empty(),
        "changed native primary root is known old-source retirement"
    );
    events.blocked.store(false, Ordering::Release);
    let mut fresh = agent.attach_acp(&caller(), &target()).await.unwrap();
    fresh
        .sender()
        .send(prompt(r#"[{"type":"text","text":"fresh root"}]"#))
        .await
        .unwrap();
    assert_eq!(
        next(&mut fresh).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    events.count(2).await;
    assert_eq!(events.events.lock().unwrap()[0].1["text"], "fresh root");
    native.kill().await;
}

#[tokio::test]
async fn tool_projection_keeps_nonportable_and_private_token_evidence_opaque() {
    let events = Arc::new(Events::default());
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"tool_call","toolCallId":"tool-opaque","title":"Read","kind":"read","status":"pending","rawInput":{"$serde_json::private::Number":"ordinary","huge":1e400,"negativeZero":-0,"exact":9007199254740993}}}]"#;
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_UPDATES", updates)], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"inspect"}]"#))
        .await
        .unwrap();
    next(&mut attached).await;
    next(&mut attached).await;
    events.count(3).await;
    let recorded = events.events.lock().unwrap();
    assert_eq!(recorded[1].0, AgentUpdateKind::ToolCall);
    assert_eq!(recorded[1].1["id"], "tool-opaque");
    let metadata = &recorded[1].1["_meta"]["io.egregore.nexus/acpObservation"];
    assert_eq!(metadata["selectedProjectionOmittedNonportableValues"], true);
    assert!(metadata["originalMessageJson"]
        .as_str()
        .unwrap()
        .contains("1e400"));
    assert!(!serde_json::to_string(&recorded[1].1["input"])
        .unwrap()
        .contains("1e400"));
    drop(recorded);
    native.kill().await;
}

#[tokio::test]
async fn numeric_projection_uses_exact_decimal_magnitude_and_preserves_raw_lexemes() {
    for (lexeme, omitted) in [
        ("9007199254740991.1", true),
        ("-9007199254740991.1", true),
        ("90071992547409911e-1", true),
        ("-90071992547409911e-1", true),
        ("9.0071992547409911E+15", true),
        ("-9.0071992547409911E+15", true),
        ("0.90071992547409911e16", true),
        ("9007199254740991.0000000000000000001", true),
        ("-9007199254740991.0000000000000000001", true),
        ("9007199254740992", true),
        ("-9007199254740992", true),
        ("9007199254740991", false),
        ("-9007199254740991", false),
        ("9007199254740991.0000", false),
        ("-9007199254740991.0000", false),
        ("9007199254740991000e-3", false),
        ("-9007199254740991000e-3", false),
        ("9.007199254740991e15", false),
        ("9007199254740990.9999999999999999999", false),
        ("-9007199254740990.9999999999999999999", false),
        ("90071992547409909999e-4", false),
        ("9.00719925474099099999e15", false),
        ("0.1", false),
        ("-0.1", false),
        ("0", false),
        ("0.0", false),
        ("0e100", false),
        ("0e-100", false),
        // The stable Value decoder already normalizes integer -0 to portable 0;
        // this projection must not claim an omission it did not perform.
        ("-0", false),
        ("-0.0", true),
        ("-0e100", true),
    ] {
        let events = Arc::new(Events::default());
        let params = format!(
            r#"{{"sessionId":"fake-session-1","update":{{"sessionUpdate":"tool_call","toolCallId":"numeric-probe","title":"Read","kind":"read","status":"pending","rawInput":{{"value":{lexeme}}}}}}}"#
        );
        let updates = format!("[{params}]");
        let (agent, native) =
            fixture(&[("FAKE_ACP_PROTOCOL_UPDATES", &updates)], events.clone()).await;
        let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        let content = format!(
            r#"[ {{"type":"text","text":"numeric domain","_meta":{{"numericProbe":{lexeme}}}}} ]"#
        );
        attached.sender().send(prompt(&content)).await.unwrap();
        let raw_update = next(&mut attached).await;
        let raw_reply = next(&mut attached).await;
        events.count(3).await;
        let recorded = events.events.lock().unwrap().clone();
        native.kill().await;

        assert!(
            raw_update
                .message()
                .raw_json()
                .contains(&format!(r#""value":{lexeme}"#)),
            "raw update lexeme {lexeme}"
        );
        assert!(
            raw_reply.message().value()["result"]["_meta"]["raw_request"]
                .as_str()
                .unwrap()
                .contains(&content),
            "raw native request/result evidence {lexeme}"
        );
        assert_eq!(recorded[0].1["originalContentJson"], content);
        let update_metadata = &recorded[1].1["_meta"]["io.egregore.nexus/acpObservation"];
        let exact_update =
            format!(r#"{{"jsonrpc":"2.0","method":"session/update","params":{params}}}"#);
        assert_eq!(
            update_metadata["originalMessageJson"], exact_update,
            "opaque update {lexeme}"
        );
        assert_eq!(
            update_metadata["selectedProjectionOmittedNonportableValues"], omitted,
            "exact mathematical magnitude for {lexeme}"
        );
        if omitted {
            assert_eq!(
                recorded[1].1["input"]["value"], "[omitted: nonportable projection]",
                "selected omission for {lexeme}"
            );
        } else {
            assert!(
                recorded[1].1["input"]["value"].is_number(),
                "inside/boundary value must remain selected numeric for {lexeme}"
            );
            let selected = recorded[1].1["input"]["value"].as_f64().unwrap();
            assert!(
                selected != 0.0 || !selected.is_sign_negative(),
                "selected outer negative zero for {lexeme}"
            );
        }
        let escaped_probe = serde_json::to_string(&format!(r#""numericProbe":{lexeme}"#)).unwrap();
        let fragment = &escaped_probe[1..escaped_probe.len() - 1];
        assert!(
            raw_reply.message().raw_json().contains(fragment),
            "raw reply lexical evidence {lexeme}"
        );
        assert!(
            recorded[2].1["_meta"]["io.egregore.nexus/acpObservation"]["originalMessageJson"]
                .as_str()
                .unwrap()
                .contains(fragment),
            "opaque terminal lexical evidence {lexeme}"
        );
    }
}

#[tokio::test]
async fn blocked_completed_prompt_drains_share_binding_capacity_across_public_reattach() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let mut native_ids = std::collections::BTreeSet::new();
    for index in 0..12 {
        attached
            .sender()
            .send(prompt(&format!(
                r#"[{{"type":"text","text":"native prompt {index}"}}]"#
            )))
            .await
            .unwrap();
        let result = next(&mut attached).await;
        assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
        assert!(native_ids
            .insert(result.message().value()["result"]["_meta"]["request"]["id"].to_string()));
        agent
            .wait_for_turn_completion(&target().session_id)
            .await
            .unwrap();
        assert!(agent.active_turn_sessions().is_empty());
        if index < 8 {
            events.inflight_count(index + 1).await;
        }
        if index == 3 {
            attached.close().await.unwrap();
            attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        }
    }
    // All twelve native requests/results have progressed while eight input emissions
    // are blocked and their eight terminal events remain queued. The public reattach
    // must not replenish those sixteen binding-owned observation reservations.
    tokio::task::yield_now().await;
    let started = events.started.load(Ordering::Acquire);
    let inflight = events.inflight.load(Ordering::Acquire);
    assert!(agent.detach_session(&target().session_id, false).await);
    events.inflight_count(0).await;
    assert!(events.events.lock().unwrap().is_empty());

    // Known binding retirement cancels the old payload futures. A fresh binding can
    // capture again without changing/restarting the already usable native runtime.
    agent.bind_session(
        target().session_id,
        "fixture",
        "label",
        native.clone(),
        false,
    );
    let mut fresh = agent.attach_acp(&caller(), &target()).await.unwrap();
    fresh
        .sender()
        .send(prompt(r#"[{"type":"text","text":"fresh binding"}]"#))
        .await
        .unwrap();
    assert_eq!(
        next(&mut fresh).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    events.inflight_count(1).await;
    assert!(agent.detach_session(&target().session_id, false).await);
    events.inflight_count(0).await;
    native.kill().await;
    assert_eq!(
        started, 8,
        "completed native prompts cannot create unbounded blocked drains"
    );
    assert_eq!(
        inflight, 8,
        "shared queued-plus-inflight capacity includes old public scopes"
    );
}

#[tokio::test]
async fn completed_prompt_drains_share_byte_capacity_while_item_slots_remain_available() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_PERMISSION", "1")], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let content = format!(r#"[{{"type":"text","text":"{}"}}]"#, "x".repeat(500 * 1024));
    let mut old_keys = std::collections::BTreeSet::new();
    for index in 0..3 {
        attached.sender().send(prompt(&content)).await.unwrap();
        let callback = next(&mut attached).await;
        assert_eq!(
            callback.message().method(),
            Some("session/request_permission")
        );
        // Permission holds native completion until THIS input is inside emit. This
        // makes the later byte-pressure cancellation distinguishable from a task
        // which simply never entered, or an earlier sink's unrelated timeout.
        events.inflight_count(index + 1).await;
        let response = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, callback.message().id().unwrap())).unwrap();
        attached
            .sender()
            .answer(callback.request_ticket().unwrap().clone(), response)
            .await
            .unwrap();
        let result = next(&mut attached).await;
        assert_eq!(result.message().value()["result"]["stopReason"], "end_turn");
        agent
            .wait_for_turn_completion(&target().session_id)
            .await
            .unwrap();
        assert!(agent.active_turn_sessions().is_empty());
        if index < 2 {
            old_keys
                .insert(result.message().value()["result"]["_meta"]["request"]["id"].to_string());
            assert!(events.inflight_native_keys(&old_keys).await);
        }
        if index == 0 {
            attached.close().await.unwrap();
            attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        }
    }
    // Only two old input/terminal pairs (four slots) plus the third input/terminal
    // attempt (at most two more) exist: the sixteen-item policy cannot cause this
    // pressure. Exact old keys must remain while ONLY the third input is dropped.
    let byte_pressure_retired_only_third = events.inflight_native_keys(&old_keys).await;
    let inflight = events.inflight.load(Ordering::Acquire);
    assert!(agent.detach_session(&target().session_id, false).await);
    events.inflight_count(0).await;
    native.kill().await;
    assert!(byte_pressure_retired_only_third, "new bytes pool per prompt would retain all three completed drains despite the shared binding byte limit");
    assert_eq!(inflight, 2);
    assert_eq!(events.started.load(Ordering::Acquire), 3);
    assert!(events.events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn raw_owned_updates_do_not_steal_or_duplicate_the_legacy_live_slot() {
    let events = Arc::new(Events::default());
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"only raw owner"}}}]"#;
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_UPDATES", updates)], events.clone()).await;
    let mut legacy = native.install_live().unwrap();
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"inspect"}]"#))
        .await
        .unwrap();
    next(&mut attached).await;
    next(&mut attached).await;
    events.count(3).await;
    assert!(matches!(
        legacy.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    native.clear_live();
    native.kill().await;
}

#[tokio::test]
async fn legacy_tolerated_invalid_raw_update_cannot_leak_into_waiting_legacy_live_slot() {
    let events = Arc::new(Events::default());
    let update = r#"{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"not stable-v1 admitted","annotations":"invalid-but-old-sdk-defaults"}}}"#;
    assert!(
        serde_json::from_str::<agent_client_protocol::schema::v1::SessionNotification>(update)
            .is_ok(),
        "fixture must exercise a real legacy SDK tolerated fallback"
    );
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_RAW_UPDATE", update)], events).await;
    let mut legacy = native.install_live().unwrap();
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"inspect"}]"#))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), attached.recv())
            .await
            .unwrap()
            .is_err()
    );
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    assert!(
        matches!(
            legacy.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "legacy fallback must not borrow a raw-owned turn's output"
    );
    native.clear_live();
    native.kill().await;
}

#[tokio::test]
async fn agent_binding_replacement_stops_blocked_old_projection_without_successor_attribution() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], events.clone()).await;
    let attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"old source"}]"#))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), events.entered.notified())
        .await
        .unwrap();
    agent.bind_session(
        target().session_id,
        "replacement",
        "label",
        Arc::new(nexus_agent::MockAdapter::new()),
        false,
    );
    events.release.add_permits(16);
    native.interrupt_active_turn().await.unwrap();
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert!(events.events.lock().unwrap().is_empty());
    native.kill().await;
}

#[tokio::test]
async fn blocked_sink_pressure_does_not_block_native_frames_result_or_activity_settlement() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(
        &[
            ("FAKE_ACP_PROTOCOL_FLOOD_UPDATES", "32"),
            ("FAKE_ACP_PROTOCOL_PERMISSION", "1"),
        ],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"flood"}]"#))
        .await
        .unwrap();
    for _ in 0..32 {
        assert_eq!(
            next(&mut attached).await.message().method(),
            Some("session/update")
        );
    }
    let request = next(&mut attached).await;
    let answer = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, request.message().id().unwrap())).unwrap();
    attached
        .sender()
        .answer(request.request_ticket().unwrap().clone(), answer)
        .await
        .unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    assert!(events.events.lock().unwrap().is_empty());
    events.release.add_permits(64);
    tokio::task::yield_now().await;
    assert!(events.events.lock().unwrap().len() <= 16);
    native.kill().await;
}

#[tokio::test]
async fn replacement_public_scope_cannot_borrow_old_prompt_or_retire_its_observation() {
    let events = Arc::new(Events::default());
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], events.clone()).await;
    let old = agent.attach_acp(&caller(), &target()).await.unwrap();
    old.sender()
        .send(prompt(r#"[{"type":"text","text":"old"}]"#))
        .await
        .unwrap();
    events.count(1).await;
    old.close().await.unwrap();
    let mut successor = caller();
    successor.name = "successor".into();
    let mut new = agent.attach_acp(&successor, &target()).await.unwrap();
    assert!(new
        .sender()
        .send(prompt(
            r#"[{"type":"text","text":"refused while old owns native"}]"#
        ))
        .await
        .is_err());
    native.interrupt_active_turn().await.unwrap();
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    events.count(2).await;
    assert_eq!(
        events.events.lock().unwrap()[1].1["_meta"]["io.egregore.nexus/acpObservation"]["caller"]
            ["name"],
        "operator"
    );
    new.sender()
        .send(prompt(r#"[{"type":"text","text":"new"}]"#))
        .await
        .unwrap();
    events.count(3).await;
    new.sender()
        .send(
            AcpMessage::parse(
                1,
                r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        next(&mut new).await.message().value()["result"]["stopReason"],
        "cancelled"
    );
    events.count(4).await;
    let recorded = events.events.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[2].1["text"], "new");
    assert_eq!(
        recorded[3].1["_meta"]["io.egregore.nexus/acpObservation"]["caller"]["name"],
        "successor"
    );
    drop(recorded);
    native.kill().await;
}

#[tokio::test]
async fn secondary_native_context_remains_raw_only_not_primary_activity_or_transcript() {
    let events = Arc::new(Events::default());
    let (agent, native) = fixture_context(
        &[("FAKE_ACP_PROTOCOL_FLOOD_UPDATES", "2")],
        events.clone(),
        LaunchCtx {
            cwd: Some("/tmp".into()),
            acp_session_creation:
                nexus_agent::adapter::engine::AcpSessionCreation::RestrictedWorkspace,
            ..Default::default()
        },
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"initialize","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).unwrap()).await.unwrap();
    next(&mut attached).await;
    attached.sender().send(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"new","method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap()).await.unwrap();
    let created = next(&mut attached).await;
    let alias = created.message().value()["result"]["sessionId"]
        .as_str()
        .unwrap();
    attached.sender().send(AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":"child","method":"session/prompt","params":{{"sessionId":"{alias}","prompt":[{{"type":"text","text":"secondary"}}]}}}}"#)).unwrap()).await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            next(&mut attached).await.message().method(),
            Some("session/update")
        );
    }
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    assert!(agent.active_turn_sessions().is_empty());
    assert!(events.events.lock().unwrap().is_empty());
    native.kill().await;
}

#[tokio::test]
async fn eof_and_native_error_never_synthesize_successful_turn_end() {
    for flag in [
        ("FAKE_ACP_PROTOCOL_EOF", "prompt"),
        ("FAKE_ACP_PROTOCOL_ERROR", "null"),
    ] {
        let events = Arc::new(Events::default());
        let (agent, native) = fixture(&[flag], events.clone()).await;
        let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        attached
            .sender()
            .send(prompt(r#"[{"type":"text","text":"no success"}]"#))
            .await
            .unwrap();
        if flag.0 == "FAKE_ACP_PROTOCOL_ERROR" {
            assert!(next(&mut attached)
                .await
                .message()
                .value()
                .get("error")
                .is_some());
        }
        agent
            .wait_for_turn_completion(&target().session_id)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert!(!events
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(kind, _)| *kind == AgentUpdateKind::TurnEnd));
        native.kill().await;
    }
}

#[tokio::test]
async fn full_encoded_input_envelope_at_limit_is_observed_and_one_byte_over_is_optional_loss() {
    const LIMIT: usize = 8 * 1024 * 1024;
    let probe = Arc::new(Events::default());
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], probe.clone()).await;
    let attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":""}]"#))
        .await
        .unwrap();
    probe.count(1).await;
    let data = probe.events.lock().unwrap()[0].1.clone();
    let base = serde_json::to_vec(&WsEvent::AgentUpdate {
        session_id: target().session_id,
        kind: AgentUpdateKind::UserInput,
        data,
    })
    .unwrap()
    .len();
    native.kill().await;
    for size in [LIMIT, LIMIT + 1] {
        let events = Arc::new(Events::default());
        events.blocked.store(true, Ordering::Release);
        let (agent, native) =
            fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], events.clone()).await;
        let attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        let text = "x".repeat((size - base) / 2);
        let padding = if (size - base) % 2 == 1 { " " } else { "" };
        let content = format!(r#"[{padding}{{"type":"text","text":"{text}"}}]"#);
        tokio::time::timeout(
            Duration::from_secs(10),
            attached.sender().send(prompt(&content)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(agent.active_turn_sessions(), vec![target().session_id]);
        let entered =
            tokio::time::timeout(Duration::from_millis(150), events.entered.notified()).await;
        assert_eq!(
            entered.is_ok(),
            size == LIMIT,
            "full encoded event boundary {size}"
        );
        native.kill().await;
        assert!(agent.active_turn_sessions().is_empty());
    }
}

#[tokio::test]
async fn actual_result_then_ordinary_eof_preserves_queued_facts_while_sink_is_held() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_EOF", "result")], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"known completed fact"}]"#))
        .await
        .unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), attached.recv())
        .await
        .unwrap()
        .expect_err("ordinary native EOF retires raw observer");
    events.release.add_permits(16);
    events.count(2).await;
    assert_eq!(events.events.lock().unwrap()[1].0, AgentUpdateKind::TurnEnd);
    native.kill().await;
}

#[tokio::test]
async fn trailing_native_update_after_actual_result_does_not_cancel_or_join_finished_projection() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let trailing = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"unowned trailing"}}}]"#;
    let (agent, native) = fixture(
        &[("FAKE_ACP_PROTOCOL_AFTER_RESULT_UPDATES", trailing)],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    attached
        .sender()
        .send(prompt(r#"[{"type":"text","text":"owned"}]"#))
        .await
        .unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["content"]["text"],
        "unowned trailing"
    );
    events.release.add_permits(16);
    events.count(2).await;
    assert_eq!(
        events
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|(k, _)| *k)
            .collect::<Vec<_>>(),
        vec![AgentUpdateKind::UserInput, AgentUpdateKind::TurnEnd]
    );
    native.kill().await;
}

#[cfg(unix)]
#[tokio::test]
async fn raw_reader_before_write_flush_is_gated_input_first_and_callback_control_ingress_progresses(
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let socket = directory.join("prefix.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let events = Arc::new(Events::default());
    let updates = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"received before flush"}}}]"#;
    let (agent, native) = fixture(
        &[
            ("FAKE_ACP_PROTOCOL_PREFIX_BARRIER", socket.to_str().unwrap()),
            ("FAKE_ACP_PROTOCOL_PREFIX_UPDATES", updates),
            ("FAKE_ACP_PROTOCOL_PREFIX_PERMISSION", "1"),
            ("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1"),
        ],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let sender = attached.sender();
    let request = prompt(&format!(
        r#"[{{"type":"text","text":"{}"}}]"#,
        "x".repeat(256 * 1024)
    ));
    let send = sender.send(request);
    tokio::pin!(send);
    let (mut control, _) = tokio::select! {
        result = &mut send => panic!("prefix barrier must hold native write: {result:?}"),
        result = listener.accept() => result.unwrap(),
    };
    let mut byte = [0];
    control.read_exact(&mut byte).await.unwrap();
    assert_eq!(byte[0], b'P');
    assert_eq!(
        next(&mut attached).await.message().method(),
        Some("_fixture/native_write_held")
    );
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["content"]["text"],
        "received before flush"
    );
    let callback = next(&mut attached).await;
    assert_eq!(
        callback.message().method(),
        Some("session/request_permission")
    );
    assert!(
        events.events.lock().unwrap().is_empty(),
        "raw reader ran before flush; no canonical input/output may escape the gate"
    );
    let response = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, callback.message().id().unwrap())).unwrap();
    let answer = sender.answer(callback.request_ticket().unwrap().clone(), response);
    let cancel = sender.send(
        AcpMessage::parse(
            1,
            r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
        )
        .unwrap(),
    );
    tokio::pin!(answer, cancel);
    tokio::select! {
        result = &mut send => panic!("native write still held: {result:?}"),
        result = &mut answer => panic!("callback write correctly queues behind held native write: {result:?}"),
        result = &mut cancel => panic!("cancel write correctly queues behind held native write: {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(20)) => {},
    }
    assert!(events.events.lock().unwrap().is_empty());
    control.write_all(b"R").await.unwrap();
    let (sent, answered, cancelled) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(send, answer, cancel)
    })
    .await
    .unwrap();
    sent.unwrap();
    answered.unwrap();
    cancelled.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "cancelled"
    );
    events.count(3).await;
    assert_eq!(
        events
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|(kind, _)| *kind)
            .collect::<Vec<_>>(),
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd
        ]
    );
    native.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn uncertain_partial_native_write_never_emits_false_input_or_turn_end() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let socket = directory.join("prefix.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let events = Arc::new(Events::default());
    let (agent, native) = fixture(
        &[("FAKE_ACP_PROTOCOL_PREFIX_BARRIER", socket.to_str().unwrap())],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let sender = attached.sender();
    let send = sender.send(prompt(&format!(
        r#"[{{"type":"text","text":"{}"}}]"#,
        "x".repeat(256 * 1024)
    )));
    tokio::pin!(send);
    let (mut control, _) = tokio::select! { result = &mut send => panic!("native write must be held: {result:?}"), result = listener.accept() => result.unwrap() };
    let mut byte = [0];
    control.read_exact(&mut byte).await.unwrap();
    assert_eq!(
        next(&mut attached).await.message().method(),
        Some("_fixture/native_write_held")
    );
    control.write_all(b"X").await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(3), send)
        .await
        .unwrap()
        .is_err());
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    assert!(events.events.lock().unwrap().is_empty());
    native.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn sixteen_item_budget_includes_the_inflight_blocked_sink_event() {
    for (flood, expected) in [(14, 16), (15, 0)] {
        let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&directory).unwrap();
        let gate = directory.join("read");
        let events = Arc::new(Events::default());
        events.blocked.store(true, Ordering::Release);
        let (agent, native) = fixture(
            &[
                ("FAKE_ACP_PROTOCOL_READ_GATE", gate.to_str().unwrap()),
                ("FAKE_ACP_PROTOCOL_FLOOD_UPDATES", &flood.to_string()),
            ],
            events.clone(),
        )
        .await;
        let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
        attached
            .sender()
            .send(prompt(r#"[{"type":"text","text":"small buffered write"}]"#))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), events.entered.notified())
            .await
            .unwrap();
        // The native peer has not consumed the prompt yet. The first reserved event is
        // deterministically dequeued and inside emit when the remaining events arrive.
        std::fs::write(gate.with_extension("release"), b"release").unwrap();
        for _ in 0..flood {
            next(&mut attached).await;
        }
        assert_eq!(
            next(&mut attached).await.message().value()["result"]["stopReason"],
            "end_turn"
        );
        events.release.add_permits(32);
        if expected > 0 {
            events.count(expected).await;
        } else {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            events.events.lock().unwrap().len(),
            expected,
            "input + {flood} text events + terminal includes in-flight input"
        );
        native.kill().await;
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn revoked_queued_unemitted_prompt_has_no_canonical_input_or_terminal() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let socket = directory.join("prefix.sock");
    let trigger = directory.join("trigger");
    let witness = directory.join("prompt");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let events = Arc::new(Events::default());
    let callback = r#"[{"jsonrpc":"2.0","id":"opaque-callback","method":"_fixture/request","params":{"sessionId":"fake-session-1"}}]"#;
    let (agent, native) = fixture(
        &[
            ("FAKE_ACP_PROTOCOL_PREFIX_BARRIER", socket.to_str().unwrap()),
            ("FAKE_ACP_PROTOCOL_GATED_CALLBACKS", callback),
            (
                "FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER",
                trigger.to_str().unwrap(),
            ),
            (
                "FAKE_ACP_PROTOCOL_PROMPT_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let sender = attached.sender();
    std::fs::write(&trigger, b"emit").unwrap();
    let callback = next(&mut attached).await;
    let answer = AcpMessage::parse(
        1,
        &format!(
            r#"{{"jsonrpc":"2.0","id":"opaque-callback","result":{{"padding":"{}"}}}}"#,
            "x".repeat(256 * 1024)
        ),
    )
    .unwrap();
    let answer = sender.answer(callback.request_ticket().unwrap().clone(), answer);
    tokio::pin!(answer);
    let (mut control, _) = tokio::select! { result = &mut answer => panic!("native answer write must be held: {result:?}"), result = listener.accept() => result.unwrap() };
    let mut byte = [0];
    control.read_exact(&mut byte).await.unwrap();
    next(&mut attached).await; // Native prefix witness belongs to the held callback answer.
    let send = sender.send(prompt(
        r#"[{"type":"text","text":"definitively not emitted"}]"#,
    ));
    tokio::pin!(send);
    tokio::select! { result = &mut send => panic!("prompt must queue behind native answer: {result:?}"), _ = tokio::time::sleep(Duration::from_millis(20)) => {} }
    assert_eq!(agent.active_turn_sessions(), vec![target().session_id]);
    sender.revoke();
    control.write_all(b"R").await.unwrap();
    let (answered, sent) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(answer, send) })
            .await
            .unwrap();
    answered.unwrap();
    assert!(sent.is_err());
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    assert!(
        !witness.exists(),
        "revoked queued request never reaches native prompt parser"
    );
    assert!(events.events.lock().unwrap().is_empty());
    native.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn sequential_prompts_have_exact_distinct_native_correlation_even_when_drains_overlap() {
    let events = Arc::new(Events::default());
    events.blocked.store(true, Ordering::Release);
    let (agent, native) = fixture(&[], events.clone()).await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let mut native_ids = Vec::new();
    for text in ["first native prompt", "second native prompt"] {
        attached
            .sender()
            .send(prompt(&format!(r#"[{{"type":"text","text":"{text}"}}]"#)))
            .await
            .unwrap();
        let result = next(&mut attached).await;
        native_ids.push(result.message().value()["result"]["_meta"]["request"]["id"].to_string());
        agent
            .wait_for_turn_completion(&target().session_id)
            .await
            .unwrap();
    }
    assert_ne!(native_ids[0], native_ids[1]);
    assert!(events.events.lock().unwrap().is_empty());
    events.release.add_permits(16);
    events.count(4).await;
    let recorded = events.events.lock().unwrap();
    for (index, native_id) in native_ids.iter().enumerate() {
        let owned: Vec<_> = recorded
            .iter()
            .filter(|(_, data)| {
                data["_meta"]["io.egregore.nexus/acpObservation"]["nativeRequestIdJson"].as_str()
                    == Some(native_id)
            })
            .collect();
        assert_eq!(
            owned.len(),
            2,
            "each drain must carry its actual native request key"
        );
        assert_eq!(
            owned.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
            vec![AgentUpdateKind::UserInput, AgentUpdateKind::TurnEnd]
        );
        assert_eq!(
            owned[0].1["text"],
            if index == 0 {
                "first native prompt"
            } else {
                "second native prompt"
            }
        );
        assert_eq!(
            owned[0].1["_meta"]["io.egregore.nexus/acpObservation"]["nativeRoot"],
            "fake-session-1"
        );
    }
    drop(recorded);
    native.kill().await;
}

#[cfg(unix)]
#[tokio::test]
async fn primary_update_before_queued_prompts_own_native_write_is_not_owned_output() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&directory).unwrap();
    let socket = directory.join("prefix.sock");
    let trigger = directory.join("trigger");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let events = Arc::new(Events::default());
    let callback = r#"[{"jsonrpc":"2.0","id":"opaque-callback","method":"_fixture/request","params":{"sessionId":"fake-session-1"}}]"#;
    let unrelated = r#"[{"sessionId":"fake-session-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"before prompt native write"}}}]"#;
    let (agent, native) = fixture(
        &[
            ("FAKE_ACP_PROTOCOL_PREFIX_BARRIER", socket.to_str().unwrap()),
            ("FAKE_ACP_PROTOCOL_GATED_CALLBACKS", callback),
            (
                "FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER",
                trigger.to_str().unwrap(),
            ),
            ("FAKE_ACP_PROTOCOL_PREFIX_CONTROL_UPDATES", unrelated),
        ],
        events.clone(),
    )
    .await;
    let mut attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let sender = attached.sender();
    std::fs::write(&trigger, b"emit").unwrap();
    let callback = next(&mut attached).await;
    let response = AcpMessage::parse(
        1,
        &format!(
            r#"{{"jsonrpc":"2.0","id":"opaque-callback","result":{{"padding":"{}"}}}}"#,
            "x".repeat(256 * 1024)
        ),
    )
    .unwrap();
    let answer = sender.answer(callback.request_ticket().unwrap().clone(), response);
    tokio::pin!(answer);
    let (mut control, _) = tokio::select! { result = &mut answer => panic!("native answer must be held: {result:?}"), result = listener.accept() => result.unwrap() };
    let mut byte = [0];
    control.read_exact(&mut byte).await.unwrap();
    next(&mut attached).await;
    let send = sender.send(prompt(r#"[{"type":"text","text":"actual queued prompt"}]"#));
    tokio::pin!(send);
    assert!(matches!(
        futures::poll!(&mut send),
        std::task::Poll::Pending
    ));
    assert_eq!(
        agent.active_turn_sessions(),
        vec![target().session_id],
        "native Pending is admitted before its write begins"
    );
    control.write_all(b"U").await.unwrap();
    control.read_exact(&mut byte).await.unwrap();
    assert_eq!(byte[0], b'U');
    assert_eq!(
        next(&mut attached).await.message().value()["params"]["update"]["content"]["text"],
        "before prompt native write"
    );
    assert!(events.events.lock().unwrap().is_empty());
    control.write_all(b"R").await.unwrap();
    let (answered, sent) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(answer, send) })
            .await
            .unwrap();
    answered.unwrap();
    sent.unwrap();
    assert_eq!(
        next(&mut attached).await.message().value()["result"]["stopReason"],
        "end_turn"
    );
    events.count(2).await;
    assert_eq!(
        events
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|(kind, _)| *kind)
            .collect::<Vec<_>>(),
        vec![AgentUpdateKind::UserInput, AgentUpdateKind::TurnEnd]
    );
    native.kill().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn native_primary_active_accounting_and_observation_survive_public_close_until_result() {
    let events = Arc::new(Events::default());
    let (agent, native) = fixture(&[("FAKE_ACP_PROTOCOL_HOLD_PROMPT", "1")], events.clone()).await;
    let attached = agent.attach_acp(&caller(), &target()).await.unwrap();
    let sender = attached.sender();
    sender
        .send(prompt(r#"[{"type":"text","text":"held"}]"#))
        .await
        .unwrap();
    assert_eq!(agent.active_turn_sessions(), vec![target().session_id]);
    events.count(1).await;
    attached.close().await.unwrap();
    assert_eq!(agent.active_turn_sessions(), vec![target().session_id]);
    native.interrupt_active_turn().await.unwrap();
    agent
        .wait_for_turn_completion(&target().session_id)
        .await
        .unwrap();
    events.count(2).await;
    assert_eq!(
        events.events.lock().unwrap()[1].1["stopReason"],
        "cancelled"
    );
    native.kill().await;
}

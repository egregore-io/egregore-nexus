//! T-473: headed Codex approvals through the real daemon broker.
//!
//! `BrokeredApprovals` (Codex adapter) over `AgentDecisionPort` (daemon) must open a standard
//! ACP `session/request_permission` offer attributed to the Nexus agent the Gateway matches on,
//! map the operator's Lens answer back to the native Codex response, and retire the offer
//! without answering when Codex reports the request resolved elsewhere (the TUI).
//!
//! Run: `cargo test -p egregore-nexus --test t473_codex_approval_port`

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    AgentDecisionPort, BrokerCheckpoint, DecisionReplyPayload, DecisionReplyResult,
    HookDecisionBroker,
};
use nexus_contracts::ids::SessionId;
use nexus_harness_codex::{ApprovalHandler, BrokeredApprovals};
use nexus_harness_core::HookDecisionPort;
use serde_json::json;

const SESSION: &str = "s_codex_t473";
const AGENT: &str = "a_codex_t473";

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t473-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

fn cmd_params() -> serde_json::Value {
    json!({
        "threadId": "thread-main",
        "turnId": "turn-1",
        "itemId": "item-cmd",
        "startedAtMs": 1,
        "command": "touch marker",
        "cwd": "/work"
    })
}

async fn wait_open(
    broker: &HookDecisionBroker,
) -> nexus::daemon::hook_decisions::PendingAcpRequestItem {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(item) = broker.open_pending_for_session(SESSION).into_iter().next() {
            return item;
        }
        assert!(tokio::time::Instant::now() < deadline, "no offer opened");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn approvals(broker: &Arc<HookDecisionBroker>) -> Arc<BrokeredApprovals> {
    let port = Arc::new(AgentDecisionPort::new(broker.clone(), AGENT)) as Arc<dyn HookDecisionPort>;
    Arc::new(BrokeredApprovals::new(Some(port)).with_deadline_ms(5_000))
}

#[tokio::test]
async fn lens_answer_reaches_codex_through_the_agent_scoped_broker_offer() {
    let dir = temp_state_dir("accept");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);

    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(7),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });

    let item = wait_open(&broker).await;
    assert_eq!(item.method, "session/request_permission");
    assert_eq!(item.agent_id, AGENT, "offer carries the Nexus agent id");
    assert_eq!(item.session_id, SESSION);
    assert_eq!(item.runtime_id, SESSION);
    assert_eq!(item.harness, "codex");
    assert_eq!(item.params["toolCall"]["toolCallId"], "item-cmd");
    let title = item.params["toolCall"]["title"]
        .as_str()
        .unwrap_or_default();
    assert!(title.contains("touch marker"), "{title}");

    let reply = broker
        .respond_from_lens(
            SESSION,
            &item.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: SESSION.into(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(reply, DecisionReplyResult::Settled(..)),
        "{reply:?}"
    );

    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned")
        .unwrap();
    assert_eq!(native, Some(json!({ "decision": "accept" })));
}

#[tokio::test]
async fn lens_reject_declines_natively() {
    let dir = temp_state_dir("reject");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(8),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let item = wait_open(&broker).await;
    let _ = broker
        .respond_from_lens(
            SESSION,
            &item.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: SESSION.into(),
                outcome: json!({ "outcome": "selected", "optionId": "reject_once" }),
            },
        )
        .await;
    assert_eq!(
        answer.await.unwrap(),
        Some(json!({ "decision": "decline" }))
    );
}

#[tokio::test]
async fn tui_answer_first_dismisses_the_lens_offer_and_writes_nothing() {
    let dir = temp_state_dir("tui-first");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(9),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let item = wait_open(&broker).await;

    handler.resolved_elsewhere(&SessionId(SESSION.into()), &json!(9));

    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned after dismissal")
        .unwrap();
    assert_eq!(native, None, "no native response after the TUI answered");
    assert!(broker.open_pending_for_session(SESSION).is_empty());

    let late = broker
        .respond_from_lens(
            SESSION,
            &item.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: SESSION.into(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await;
    assert!(
        matches!(late, DecisionReplyResult::AlreadySettled(..)),
        "late Lens click is refused: {late:?}"
    );
}

async fn late_lens_allow(broker: &HookDecisionBroker, request_id: &str) -> DecisionReplyResult {
    broker
        .respond_from_lens(
            SESSION,
            request_id,
            DecisionReplyPayload::Permission {
                runtime_id: SESSION.into(),
                outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
            },
        )
        .await
}

/// prism HOLD (33fd28c) case 3: a retired runtime drops its pending answer; the offer must be
/// retired with it, so a late Lens click is refused instead of reported as delivered.
#[tokio::test]
async fn dropped_answer_retires_the_offer_and_refuses_a_late_lens_click() {
    let dir = temp_state_dir("abort");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(12),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let item = wait_open(&broker).await;

    // An unrelated live offer on the same lane must survive the retirement.
    let h2 = handler.clone();
    let other = tokio::spawn(async move {
        h2.answer(
            &SessionId(SESSION.into()),
            &json!(13),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while broker.open_pending_for_session(SESSION).len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "second offer never opened"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    answer.abort();
    assert!(answer.await.unwrap_err().is_cancelled());

    let open = broker.open_pending_for_session(SESSION);
    assert_eq!(open.len(), 1, "only the retired runtime's offer is gone");
    assert_ne!(open[0].request_id, item.request_id);
    other.abort();
    match late_lens_allow(&broker, &item.request_id).await {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "cancelled");
        }
        other => panic!("late Lens click must be refused, got {other:?}"),
    }
}

/// prism HOLD (33fd28c) case 4: Codex resolves the request natively after the adapter registered
/// it but before the broker inserted the offer. The offer must still be retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_resolution_racing_the_open_still_retires_the_offer() {
    let dir = temp_state_dir("race");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);

    let gate = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    let hook_gate = gate.clone();
    broker.set_checkpoint_hook(Some(Arc::new(move |point, request_id: &str| {
        if point == BrokerCheckpoint::BeforeOpenLock && request_id.starts_with("codex:") {
            let (lock, cvar) = &*hook_gate;
            let mut state = lock.lock().unwrap();
            state.0 = true;
            cvar.notify_all();
            while !state.1 {
                state = cvar.wait(state).unwrap();
            }
        }
    })));

    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(11),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let wait_gate = gate.clone();
    tokio::task::spawn_blocking(move || {
        let (lock, cvar) = &*wait_gate;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = cvar.wait(state).unwrap();
        }
    })
    .await
    .unwrap();

    // Registered, not yet inserted: Codex reports the request resolved in the TUI.
    handler.resolved_elsewhere(&SessionId(SESSION.into()), &json!(11));
    {
        let (lock, cvar) = &*gate;
        lock.lock().unwrap().1 = true;
        cvar.notify_all();
    }

    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned")
        .unwrap();
    broker.set_checkpoint_hook(None);
    assert_eq!(native, None, "no native response after the TUI answered");
    assert!(
        broker.open_pending_for_session(SESSION).is_empty(),
        "no stale offer left open"
    );
}

/// prism (d6e4608) residual R4: native resolution at pre-open admission, then an immediate Lens
/// reply. The broker must refuse the open, so no Lens answer is ever reported as applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_open_native_resolution_never_lets_a_lens_reply_settle() {
    let dir = temp_state_dir("race-lens");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let gate = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    let hook_gate = gate.clone();
    let opened = Arc::new(std::sync::Mutex::new(None::<String>));
    let opened_hook = opened.clone();
    broker.set_checkpoint_hook(Some(Arc::new(move |point, request_id: &str| {
        if point == BrokerCheckpoint::BeforeOpenLock && request_id.starts_with("codex:") {
            *opened_hook.lock().unwrap() = Some(request_id.to_string());
            let (lock, cvar) = &*hook_gate;
            let mut state = lock.lock().unwrap();
            state.0 = true;
            cvar.notify_all();
            while !state.1 {
                state = cvar.wait(state).unwrap();
            }
        }
    })));
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(31),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let wait_gate = gate.clone();
    tokio::task::spawn_blocking(move || {
        let (lock, cvar) = &*wait_gate;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = cvar.wait(state).unwrap();
        }
    })
    .await
    .unwrap();
    let request_id = opened.lock().unwrap().clone().expect("request id");

    handler.resolved_elsewhere(&SessionId(SESSION.into()), &json!(31));
    {
        let (lock, cvar) = &*gate;
        lock.lock().unwrap().1 = true;
        cvar.notify_all();
    }
    // A fast Lens reply racing the (refused) open.
    let reply = late_lens_allow(&broker, &request_id).await;
    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned")
        .unwrap();
    broker.set_checkpoint_hook(None);
    assert_eq!(native, None);
    assert!(broker.open_pending_for_session(SESSION).is_empty());
    assert!(
        !matches!(reply, DecisionReplyResult::Settled(..)),
        "a natively resolved request must not report a Lens answer as applied: {reply:?}"
    );
}

fn permission_params(write: &str) -> serde_json::Value {
    json!({
        "threadId": "thread-main",
        "turnId": "turn-1",
        "itemId": "item-perm",
        "startedAtMs": 1,
        "cwd": "/work",
        "permissions": { "fileSystem": { "write": [write] } }
    })
}

/// prism HOLD (33fd28c) R2: the Lens wire carries the exact requested profile as standard ACP
/// `toolCall.rawInput`, and two different requests are distinguishable there.
#[tokio::test]
async fn lens_wire_discloses_the_exact_requested_grant() {
    let dir = temp_state_dir("raw-input");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let mut seen = Vec::new();
    for (rpc, path) in [
        (21, "/private/secret-target"),
        (22, "/elsewhere/other-target"),
    ] {
        let h = handler.clone();
        let task = tokio::spawn(async move {
            h.answer(
                &SessionId(SESSION.into()),
                &json!(rpc),
                "item/permissions/requestApproval",
                &permission_params(path),
            )
            .await
        });
        let item = wait_open(&broker).await;
        let raw = item.params["toolCall"]["rawInput"].clone();
        assert_eq!(
            raw["permissions"]["fileSystem"]["write"],
            json!([path]),
            "{raw}"
        );
        let title = item.params["toolCall"]["title"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(title.contains(path), "{title}");
        let _ = broker
            .respond_from_lens(
                SESSION,
                &item.request_id,
                DecisionReplyPayload::Permission {
                    runtime_id: SESSION.into(),
                    outcome: json!({ "outcome": "selected", "optionId": "allow_once" }),
                },
            )
            .await;
        let native = task.await.unwrap().expect("native response");
        assert_eq!(native["permissions"]["fileSystem"]["write"], json!([path]));
        seen.push(raw);
    }
    assert_ne!(
        seen[0], seen[1],
        "different requests must differ on the wire"
    );
}

/// prism (2f69755 review concern): pre-open native resolutions must not be bounded bookkeeping
/// that can saturate. 300 requests resolved before their open never become actionable, and an
/// ordinary request afterwards still opens.
#[tokio::test]
async fn pre_open_resolutions_cannot_saturate_into_actionable_offers() {
    use std::sync::atomic::AtomicBool;
    let dir = temp_state_dir("saturation");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let port = Arc::new(AgentDecisionPort::new(broker.clone(), AGENT)) as Arc<dyn HookDecisionPort>;
    let record = |i: usize| nexus_harness_core::PermissionRequestRecord {
        request_id: format!("codex:{SESSION}:{i}:{i}"),
        session_id: SESSION.into(),
        runtime_id: SESSION.into(),
        harness: "codex".into(),
        mode: nexus_harness_core::HarnessMode::AppServer,
        tool_call_id: format!("item-{i}"),
        tool_title: Some("Run command: true".into()),
        options: vec![nexus_harness_core::PermissionOptionSpec {
            option_id: "allow_once".into(),
            name: "Allow once".into(),
            kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
        }],
        deadline_ms: Some(5_000),
        raw_input: None,
    };
    let flags: Vec<Arc<AtomicBool>> = (0..300).map(|_| Arc::new(AtomicBool::new(false))).collect();
    // Resolve all 300 natively before any of them opens.
    for (i, flag) in flags.iter().enumerate() {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        port.dismiss_answered_elsewhere(&format!("codex:{SESSION}:{i}:{i}"));
    }
    for (i, flag) in flags.iter().enumerate() {
        let outcome = port
            .request_permission_unless_resolved(record(i), flag.clone())
            .await
            .expect("refused open");
        assert!(
            matches!(
                outcome,
                nexus_harness_core::PermissionDecisionOutcome::Cancelled { .. }
            ),
            "request {i} must be refused: {outcome:?}"
        );
    }
    assert!(broker.open_pending_for_session(SESSION).is_empty());

    // An ordinary request still opens normally.
    let p = port.clone();
    let live = tokio::spawn(async move {
        p.request_permission_unless_resolved(record(1000), Arc::new(AtomicBool::new(false)))
            .await
    });
    let item = wait_open(&broker).await;
    assert_eq!(item.request_id, format!("codex:{SESSION}:1000:1000"));
    live.abort();
}

/// Pause the first codex request at `point`, resolve it natively there, and race a Lens allow.
/// Returns (Lens reply, native response, open offers left).
async fn native_resolution_at(
    point: BrokerCheckpoint,
    label: &str,
) -> (DecisionReplyResult, Option<serde_json::Value>, usize) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = temp_state_dir(label);
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let handler = approvals(&broker);
    let gate = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    let paused_once = Arc::new(AtomicBool::new(false));
    let seen_id = Arc::new(std::sync::Mutex::new(None::<String>));
    {
        let gate = gate.clone();
        let paused_once = paused_once.clone();
        let seen_id = seen_id.clone();
        broker.set_checkpoint_hook(Some(Arc::new(move |p, request_id: &str| {
            if !request_id.starts_with("codex:") {
                return;
            }
            seen_id
                .lock()
                .unwrap()
                .get_or_insert_with(|| request_id.to_string());
            if p == point && !paused_once.swap(true, Ordering::SeqCst) {
                let (lock, cvar) = &*gate;
                let mut state = lock.lock().unwrap();
                state.0 = true;
                cvar.notify_all();
                while !state.1 {
                    state = cvar.wait(state).unwrap();
                }
            }
        })));
    }
    let wait_paused = |gate: Arc<(std::sync::Mutex<(bool, bool)>, std::sync::Condvar)>| async move {
        tokio::task::spawn_blocking(move || {
            let (lock, cvar) = &*gate;
            let mut state = lock.lock().unwrap();
            while !state.0 {
                state = cvar.wait(state).unwrap();
            }
        })
        .await
        .unwrap();
    };
    let release = |gate: &Arc<(std::sync::Mutex<(bool, bool)>, std::sync::Condvar)>| {
        let (lock, cvar) = &**gate;
        lock.lock().unwrap().1 = true;
        cvar.notify_all();
    };

    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(41),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });

    let reply = if point == BrokerCheckpoint::AfterOpenLockBeforeWrite {
        // Native resolution while the open holds io_lock (journal I/O in progress).
        wait_paused(gate.clone()).await;
        let h = handler.clone();
        let resolver = tokio::task::spawn_blocking(move || {
            h.resolved_elsewhere(&SessionId(SESSION.into()), &json!(41));
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        release(&gate);
        resolver.await.unwrap();
        let request_id = seen_id.lock().unwrap().clone().expect("request id");
        late_lens_allow(&broker, &request_id).await
    } else {
        // Native resolution while a Lens reply is past Phase 1 (in flight).
        let item = wait_open(&broker).await;
        let b = broker.clone();
        let request_id = item.request_id.clone();
        let reply = tokio::spawn(async move { late_lens_allow(&b, &request_id).await });
        wait_paused(gate.clone()).await;
        handler.resolved_elsewhere(&SessionId(SESSION.into()), &json!(41));
        release(&gate);
        reply.await.unwrap()
    };
    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned")
        .unwrap();
    broker.set_checkpoint_hook(None);
    let open = broker.open_pending_for_session(SESSION).len();
    (reply, native, open)
}

/// prism (2f69755 review): the native-resolution flag is honoured through every admission phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn native_resolution_wins_at_every_admission_phase() {
    for (point, label) in [
        (BrokerCheckpoint::AfterOpenLockBeforeWrite, "during-open-io"),
        (BrokerCheckpoint::BeforeWriteIntendedLock, "after-phase1"),
        (
            BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite,
            "before-handoff",
        ),
    ] {
        let (reply, native, open) = native_resolution_at(point, label).await;
        assert!(
            !matches!(reply, DecisionReplyResult::Settled(..)),
            "{label}: a stale Lens answer must not settle: {reply:?}"
        );
        assert_eq!(
            native, None,
            "{label}: no native write after native resolution"
        );
        assert_eq!(open, 0, "{label}: no actionable offer left");
    }
}

/// Test port that reports the native resolution right after the broker has handed the Lens
/// choice to the waiter (past Phase 4 final answer authorization), before the adapter writes.
struct ResolveAfterAdmission {
    inner: Arc<dyn HookDecisionPort>,
    handler: std::sync::OnceLock<std::sync::Weak<BrokeredApprovals>>,
    rpc: serde_json::Value,
}

#[async_trait::async_trait]
impl HookDecisionPort for ResolveAfterAdmission {
    async fn request_permission(
        &self,
        request: nexus_harness_core::PermissionRequestRecord,
    ) -> Result<nexus_harness_core::PermissionDecisionOutcome, nexus_harness_core::HookPortError>
    {
        self.inner.request_permission(request).await
    }

    async fn request_permission_unless_resolved(
        &self,
        request: nexus_harness_core::PermissionRequestRecord,
        resolved: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<nexus_harness_core::PermissionDecisionOutcome, nexus_harness_core::HookPortError>
    {
        let outcome = self
            .inner
            .request_permission_unless_resolved(request, resolved)
            .await;
        if let Some(handler) = self.handler.get().and_then(std::sync::Weak::upgrade) {
            handler.resolved_elsewhere(&SessionId(SESSION.into()), &self.rpc);
        }
        outcome
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.inner.dismiss_answered_elsewhere(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.inner.retire_offer(request_id)
    }
}

/// prism (2f69755 review): the stated linearization boundary is the broker's Phase 4 final answer
/// authorization. A native resolution observed after it leaves the Lens choice committed at the
/// broker (lifecycle WriteAuthorized; reply state "settled" = choice committed, not native
/// response written or applied) and the adapter writes nothing to Codex.
#[tokio::test]
async fn native_resolution_after_final_admission_commits_the_choice_but_writes_nothing() {
    let dir = temp_state_dir("after-admission");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let wrapper = Arc::new(ResolveAfterAdmission {
        inner: Arc::new(AgentDecisionPort::new(broker.clone(), AGENT)),
        handler: std::sync::OnceLock::new(),
        rpc: json!(51),
    });
    let handler = Arc::new(
        BrokeredApprovals::new(Some(wrapper.clone() as Arc<dyn HookDecisionPort>))
            .with_deadline_ms(5_000),
    );
    let _ = wrapper.handler.set(Arc::downgrade(&handler));
    let h = handler.clone();
    let answer = tokio::spawn(async move {
        h.answer(
            &SessionId(SESSION.into()),
            &json!(51),
            "item/commandExecution/requestApproval",
            &cmd_params(),
        )
        .await
    });
    let item = wait_open(&broker).await;
    let reply = late_lens_allow(&broker, &item.request_id).await;
    let native = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("answer returned")
        .unwrap();

    // Broker: the Lens choice was admitted and handed to the waiter before the resolution.
    match &reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled", "choice committed at the broker");
            assert_eq!(ok.resolved_by, "lens");
            assert_eq!(ok.selected_option_id.as_deref(), Some("allow_once"));
        }
        other => panic!("expected the admitted Lens choice, got {other:?}"),
    }
    let audit = std::fs::read_to_string(
        dir.path()
            .join("hook-decisions")
            .join("decision_audit.jsonl"),
    )
    .unwrap_or_default();
    let record: serde_json::Value = audit
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|r| r["requestId"] == item.request_id.as_str())
        .unwrap_or_else(|| panic!("no audit record for {} in {audit}", item.request_id));
    assert_eq!(
        record["state"], "write_authorized",
        "lifecycle stops at WriteAuthorized: not a confirmed native write"
    );
    // Adapter: zero native writes after observing the native resolution.
    assert_eq!(native, None);
    assert!(broker.open_pending_for_session(SESSION).is_empty());
}

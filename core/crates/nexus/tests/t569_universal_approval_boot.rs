//! Integration tests for T-569 Universal Permission Forwarding:
//! - Boot ordering: `HookDecisionBroker` is attached to `AppState` and `PtySupervisor` BEFORE
//!   `spawn_boot_respawn()` runs (and daemon `main.rs` starts the hook-decision server before
//!   wiring `AppState`).
//! - `ScreenApprovalTracker::with_cwd` exposes `cwd` on ACP `toolCall.rawInput` while keeping
//!   `HarnessHookRecord` body-free, and `respond_from_lens_with_reason` persists optional bounded
//!   reply rationale on `DecisionReplyOk` and `DecisionAuditRecord` (`T-538` / PM decides).

use std::sync::{Arc, Mutex};

use nexus::daemon::hook_decisions::{
    DecisionReplyPayload, DecisionReplyResult, HeadedScreenSurface, HookDecisionBroker,
    ScreenApprovalTracker,
};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_store::Store;
use serde_json::json;

struct StaticSurface {
    screen: Mutex<String>,
    writes: Mutex<Vec<Vec<u8>>>,
}

impl StaticSurface {
    fn new(screen: &str) -> Arc<Self> {
        Arc::new(Self {
            screen: Mutex::new(screen.to_string()),
            writes: Mutex::new(Vec::new()),
        })
    }
}

impl HeadedScreenSurface for StaticSurface {
    fn screen_contents(&self) -> String {
        self.screen.lock().unwrap().clone()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

#[tokio::test]
async fn wire_pty_with_hook_decisions_attaches_broker_before_boot_respawn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = HookDecisionBroker::open(dir.path()).expect("open hook decision broker");
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");

    let state = AppState::wire_pty_with_gateway_stream_and_hook_decisions(
        store,
        &Config::default(),
        None,
        Some(broker.clone()),
    );

    // Immediately upon return (before even awaiting boot readiness), BOTH AppState and
    // PtySupervisor already hold the exact attached broker.
    let state_broker = state
        .hook_decisions
        .as_ref()
        .expect("AppState must hold HookDecisionBroker immediately on wire_pty");
    assert!(Arc::ptr_eq(state_broker, &broker));

    let supervisor = state
        .pty_supervisor()
        .expect("wire_pty must mount PtySupervisor");
    let sup_broker = supervisor
        .hook_decisions()
        .expect("PtySupervisor must already hold HookDecisionBroker before boot respawn runs");
    assert!(Arc::ptr_eq(&sup_broker, &broker));

    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("boot readiness completes");
    state.teardown_owned_transports_for_shutdown().await;
}

#[test]
fn daemon_main_and_app_wire_hook_decisions_before_boot_respawn() {
    let main_src = include_str!("../src/main.rs");
    let open_pos = main_src
        .find("HookDecisionBroker::open(")
        .expect("main.rs opens HookDecisionBroker");
    let server_pos = main_src
        .find("spawn_hook_decision_server(")
        .expect("main.rs spawns hook decision server");
    let wire_pos = main_src
        .find("AppState::wire_pty_with_gateway_stream_and_hook_decisions(")
        .expect("main.rs wires AppState with pre-built HookDecisionBroker");
    assert!(
        open_pos < server_pos && server_pos < wire_pos,
        "main.rs must open broker and start hook decision server BEFORE wiring AppState/boot respawn"
    );

    let app_src = include_str!("../src/daemon/app.rs");
    let inner = app_src
        .split_once("fn wire_pty_inner(")
        .expect("wire_pty_inner exists")
        .1
        .split_once("fn wire_shared(")
        .expect("wire_shared follows wire_pty_inner")
        .0;
    let attach_pos = inner
        .find("state.with_hook_decisions(broker)")
        .expect("wire_pty_inner attaches hook_decisions");
    let respawn_pos = inner
        .find("state.spawn_boot_respawn()")
        .expect("wire_pty_inner spawns boot respawn");
    assert!(
        attach_pos < respawn_pos,
        "wire_pty_inner MUST attach HookDecisionBroker BEFORE spawn_boot_respawn()"
    );
}

#[tokio::test]
async fn screen_approval_tracker_exposes_cwd_and_broker_records_optional_reply_reason() {
    let dir = tempfile::tempdir().expect("tempdir");
    let broker = HookDecisionBroker::open(dir.path()).expect("open hook decision broker");

    let edit_screen = concat!(
        "Edit: src/main.rs\n",
        "────────────────────────────────────────────────────────\n",
        "+ 1  fn main() {}\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );
    let surface = StaticSurface::new(edit_screen);
    let mut tracker = ScreenApprovalTracker::new(
        broker.clone(),
        "a_edit".to_string(),
        "s_edit".to_string(),
        "s_edit".to_string(),
        surface.clone(),
        agy_screen_approval_detector(),
    )
    .with_cwd(Some("/workspace/demo-project".to_string()));

    tracker.poll_once().await;

    let open = broker.open_pending_for_session("s_edit");
    assert_eq!(open.len(), 1);
    let item = &open[0];
    assert_eq!(item.params["toolCall"]["kind"], "edit");
    assert_eq!(item.params["toolCall"]["rawInput"]["tool"], "Edit");
    assert_eq!(item.params["toolCall"]["rawInput"]["path"], "src/main.rs");
    assert_eq!(
        item.params["toolCall"]["rawInput"]["file_path"],
        "src/main.rs"
    );
    assert_eq!(
        item.params["toolCall"]["rawInput"]["cwd"],
        "/workspace/demo-project"
    );

    // Reply with an optional PM/policy rationale (`reason`).
    let reply = broker
        .respond_from_lens_with_reason(
            "s_edit",
            &item.request_id,
            DecisionReplyPayload::Permission {
                runtime_id: "s_edit".to_string(),
                outcome: json!({
                    "outcome": "selected",
                    "optionId": "allow_once",
                }),
            },
            Some("PM approved scoped edit in demo-project".to_string()),
        )
        .await;

    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.selected_option_id.as_deref(), Some("allow_once"));
            assert_eq!(
                ok.reason.as_deref(),
                Some("PM approved scoped edit in demo-project")
            );
        }
        other => panic!("expected Settled, got {other:?}"),
    }

    assert_eq!(surface.writes.lock().unwrap().as_slice(), &[b"\r".to_vec()]);

    let audits = broker.read_audit_records().expect("read audit records");
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].reason.as_deref(),
        Some("PM approved scoped edit in demo-project")
    );
}

#[tokio::test]
async fn heartbeat_keeper_preserves_online_and_never_tears_down_while_waiting_on_permission() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::{HarnessId, InputHealth};
    use nexus_pty::HarnessInput;
    use nexus_store::repos::{Agents, NewAgent, Sessions};

    struct WaitingDialogInput {
        probes: AtomicUsize,
    }

    #[async_trait]
    impl HarnessInput for WaitingDialogInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }

        fn is_alive(&self) -> bool {
            true
        }

        fn check_input_health(&self) -> InputHealth {
            self.probes.fetch_add(1, Ordering::SeqCst);
            InputHealth::Unresponsive("permission dialog active".into())
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let broker = HookDecisionBroker::open(dir.path()).expect("open hook decision broker");
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");

    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let state = AppState::wire_pty_with_gateway_stream_and_hook_decisions(
        store.clone(),
        &config,
        None,
        Some(broker.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_t569_waiting_on_you".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t569_waiting_on_you".to_string(),
            project: "default".to_string(),
            name: Some("t569-waiting-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_t569_waiting_on_you",
            Some("t569-waiting-agent"),
            "default",
            HarnessId::new("other").unwrap(),
            None,
            "ck_t569_wait",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let input = Arc::new(WaitingDialogInput {
        probes: AtomicUsize::new(0),
    });
    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.transport().bind(sid.clone(), input.clone());

    // Open a live permission prompt in the broker so `has_pending_for_session` / `bus_delivery_held`
    // is true (`waiting on you` in Lens).
    let edit_screen = concat!(
        "Edit: src/lib.rs\n",
        "────────────────────────────────────────────────────────\n",
        "+ 1  fn ok() {}\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );
    let surface = StaticSurface::new(edit_screen);
    let mut tracker = ScreenApprovalTracker::new(
        broker.clone(),
        "a_t569_waiting_on_you".to_string(),
        sid.0.clone(),
        sid.0.clone(),
        surface,
        agy_screen_approval_detector(),
    );
    tracker.poll_once().await;
    assert_eq!(broker.open_pending_for_session(&sid.0).len(), 1);
    assert!(
        state.agent.bus_delivery_held(&sid),
        "pending permission prompt must assert bus_delivery_held"
    );

    // Across >5 heartbeat_keeper ticks with Unresponsive probes, the session must stay online,
    // bound, and never degrade to `not_responding` or tear down.
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert!(
        input.probes.load(Ordering::SeqCst) >= 3,
        "expected multiple periodic input-health probes to execute"
    );
    assert!(
        sup.transport().is_bound(&sid),
        "agent waiting on a permission prompt must never be torn down"
    );
    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.presence.as_deref(),
        Some("online"),
        "agent waiting on permission prompt must remain online (not not_responding)"
    );
    assert_eq!(broker.open_pending_for_session(&sid.0).len(), 1);

    state.teardown_owned_transports_for_shutdown().await;
}

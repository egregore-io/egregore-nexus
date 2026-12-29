//! T-1852: Headless ACP slash-command send guard + wedged-turn timeout recovery.
//!
//! Proves:
//! 1. Bare `/` and `/ ` are rejected BEFORE writing to ACP or acquiring `turn_lock` (0 wire frames,
//!    next message delivers immediately).
//! 2. Unadvertised leading-slash text (`/unknownword`, `/ hello`, `/path/to/file`) is escaped as
//!    plain text (`\/...`) so no ACP bridge parses or stalls on it.
//! 3. Advertised commands from `available_commands_update` (`/compact`, `/clear`) pass through
//!    verbatim.
//! 4. Normal text containing Unix paths passes through verbatim.
//! 5. A wedged ACP harness that never returns a `PromptResponse` AND emits periodic non-model
//!    `usage_update` notifications does NOT reset the inactivity timeout indefinitely: on timeout,
//!    `AcpEngine` sends `session/cancel`, emits a plain-fact timeout failure, releases `turn_lock`,
//!    and the next queued message delivers cleanly.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_agent::active_turns::{ActiveTurnGuard, ActiveTurnTracker};
use nexus_agent::adapter::engine::{
    classify_acp_slash_prompt, AcpEngine, AcpSlashPromptDecision, HarnessCommand, LaunchCtx,
};
use nexus_agent::adapter::{
    AdapterInjectError, NativeSteerOutcome, ProjectionCommand, SessionAcceptanceScope,
    SessionHandoffCommit, TurnErrorReason, TurnTerminalOutcome,
};
use nexus_agent::StreamEvent;
use nexus_contracts::ports::{
    PromptAcceptanceFence, PromptAcceptanceOutcome, PromptEntryFenceGuard, PromptFenceDecision,
    PromptTransportReceipt,
};
use nexus_contracts::{codes, ContractError, SessionId};
use tokio::sync::{mpsc, oneshot, Notify};

fn fake_acp_command(env: Vec<(String, String)>) -> HarnessCommand {
    HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").to_string(),
        args: Vec::new(),
        cwd: None,
        env,
    }
}

struct NoopGuard;
impl PromptEntryFenceGuard for NoopGuard {
    fn try_enter(&self) -> bool {
        true
    }
}

struct TestFence {
    released: Arc<Notify>,
}

impl TestFence {
    fn new() -> (Arc<Self>, Arc<Notify>) {
        let released = Arc::new(Notify::new());
        (
            Arc::new(Self {
                released: Arc::clone(&released),
            }),
            released,
        )
    }
}

#[async_trait]
impl PromptAcceptanceFence for TestFence {
    async fn acquire_before_shutdown(&self) -> PromptFenceDecision {
        PromptFenceDecision::Armed(Box::new(NoopGuard))
    }

    fn notify_turn_released(&self) {
        self.released.notify_waiters();
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-{prefix}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct CaptureHandoff {
    done_tx: std::sync::Mutex<Option<oneshot::Sender<(TurnTerminalOutcome, String)>>>,
    events: Arc<std::sync::Mutex<Vec<StreamEvent>>>,
}

impl SessionHandoffCommit for CaptureHandoff {
    fn commit_and_spawn_projection(
        &mut self,
        mut relay_rx: mpsc::UnboundedReceiver<StreamEvent>,
        proj_cmd_rx: oneshot::Receiver<ProjectionCommand>,
        native_done_rx: oneshot::Receiver<TurnTerminalOutcome>,
    ) -> ActiveTurnGuard {
        let done_tx = self.done_tx.lock().unwrap().take();
        let events = Arc::clone(&self.events);
        tokio::spawn(async move {
            let _ = proj_cmd_rx.await;
            let mut text = String::new();
            while let Some(ev) = relay_rx.recv().await {
                if ev.kind == nexus_contracts::AgentUpdateKind::Text {
                    if let Some(chunk) = ev.data.get("text").and_then(serde_json::Value::as_str) {
                        text.push_str(chunk);
                    }
                }
                events.lock().unwrap().push(ev);
            }
            if let (Some(tx), Ok(outcome)) = (done_tx, native_done_rx.await) {
                let _ = tx.send((outcome, text));
            }
        });
        ActiveTurnTracker::default().begin(&SessionId("s_t1852".to_string()))
    }
}

struct CaptureScope {
    handoff: CaptureHandoff,
}

impl CaptureScope {
    fn new() -> (Box<Self>, oneshot::Receiver<(TurnTerminalOutcome, String)>) {
        let (scope, rx, _) = Self::with_events();
        (scope, rx)
    }

    fn with_events() -> (
        Box<Self>,
        oneshot::Receiver<(TurnTerminalOutcome, String)>,
        Arc<std::sync::Mutex<Vec<StreamEvent>>>,
    ) {
        let (tx, rx) = oneshot::channel();
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Box::new(Self {
                handoff: CaptureHandoff {
                    done_tx: std::sync::Mutex::new(Some(tx)),
                    events: Arc::clone(&events),
                },
            }),
            rx,
            events,
        )
    }
}

impl SessionAcceptanceScope for CaptureScope {
    fn with_verified_session(
        &mut self,
        f: &mut dyn FnMut(&mut dyn SessionHandoffCommit) -> Result<(), ContractError>,
    ) -> Result<(), ContractError> {
        f(&mut self.handoff)
    }
}

#[test]
fn classify_acp_slash_prompt_handles_bare_unknown_known_and_paths() {
    let advertised: BTreeSet<String> = ["compact", "clear", "/review"]
        .into_iter()
        .map(str::to_string)
        .collect();

    // Bare slash and slash + whitespace -> rejected
    assert!(matches!(
        classify_acp_slash_prompt("/", Some(&advertised)),
        AcpSlashPromptDecision::Rejected { .. }
    ));
    assert!(matches!(
        classify_acp_slash_prompt("/ ", Some(&advertised)),
        AcpSlashPromptDecision::Rejected { .. }
    ));
    assert!(matches!(
        classify_acp_slash_prompt("  / \t\n ", Some(&advertised)),
        AcpSlashPromptDecision::Rejected { .. }
    ));
    assert!(matches!(
        classify_acp_slash_prompt("/", None),
        AcpSlashPromptDecision::Rejected { .. }
    ));

    // Unadvertised slash commands & leading paths -> escaped plain text
    assert_eq!(
        classify_acp_slash_prompt("/unknownword", Some(&advertised)),
        AcpSlashPromptDecision::EscapedPlainText("\\/unknownword".to_string())
    );
    assert_eq!(
        classify_acp_slash_prompt("/unknownword arg1", Some(&advertised)),
        AcpSlashPromptDecision::EscapedPlainText("\\/unknownword arg1".to_string())
    );
    assert_eq!(
        classify_acp_slash_prompt("/ hello", Some(&advertised)),
        AcpSlashPromptDecision::EscapedPlainText("\\/ hello".to_string())
    );
    assert_eq!(
        classify_acp_slash_prompt("/home/operator/foo.rs please check", Some(&advertised)),
        AcpSlashPromptDecision::EscapedPlainText(
            "\\/home/operator/foo.rs please check".to_string()
        )
    );
    assert_eq!(
        classify_acp_slash_prompt("/unknownword", None),
        AcpSlashPromptDecision::EscapedPlainText("\\/unknownword".to_string())
    );

    // Known advertised commands -> pass through verbatim (case-insensitive)
    assert_eq!(
        classify_acp_slash_prompt("/compact", Some(&advertised)),
        AcpSlashPromptDecision::PassThrough("/compact".to_string())
    );
    assert_eq!(
        classify_acp_slash_prompt("/COMPACT", Some(&advertised)),
        AcpSlashPromptDecision::PassThrough("/COMPACT".to_string())
    );
    assert_eq!(
        classify_acp_slash_prompt("/review main", Some(&advertised)),
        AcpSlashPromptDecision::PassThrough("/review main".to_string())
    );

    // Normal text containing Unix paths -> pass through verbatim
    let normal_with_paths = "Please inspect /home/operator/foo.rs and /etc/hosts";
    assert_eq!(
        classify_acp_slash_prompt(normal_with_paths, Some(&advertised)),
        AcpSlashPromptDecision::PassThrough(normal_with_paths.to_string())
    );

    // Already escaped text -> pass through verbatim (idempotent, zero double-escape)
    assert_eq!(
        classify_acp_slash_prompt("\\/unknownword", Some(&advertised)),
        AcpSlashPromptDecision::PassThrough("\\/unknownword".to_string())
    );
}

#[tokio::test]
async fn acp_engine_guards_bare_and_unadvertised_slash_while_preserving_known_commands_and_paths() {
    let dir = TempDir::new("t1852-slash");
    let prompt_journal = dir.path().join("prompts.log");

    let engine = AcpEngine::new().with_turn_timeout(Duration::from_secs(5));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![
            ("FAKE_ACP_ADVERTISE_COMMANDS".into(), "1".into()),
            ("FAKE_ACP_REPLY".into(), "echo".into()),
            (
                "FAKE_ACP_PROMPT_JOURNAL".into(),
                prompt_journal.to_string_lossy().into_owned(),
            ),
        ]))
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    // Wait briefly for AvailableCommandsUpdate ("compact", "clear") emitted 25ms after session/new.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. Bare "/" and "/ " are refused before writing any wire frames or locking the turn.
    for bare in ["/", "/ ", "  /\t "] {
        let (fence, _) = TestFence::new();
        let (scope, _done_rx) = CaptureScope::new();
        let outcome = engine
            .submit_prompt_for_acceptance(bare.to_string(), fence, scope)
            .await;
        match outcome {
            PromptAcceptanceOutcome::RejectedBeforeWrite(err) => {
                assert_eq!(err.code, codes::INVALID_PARAMS);
                assert!(
                    err.message.contains("Bare '/'"),
                    "expected clear bare-slash refusal, got: {}",
                    err.message
                );
            }
            other => panic!("expected RejectedBeforeWrite for {bare:?}, got {other:?}"),
        }
        assert!(
            !engine.is_turn_busy(),
            "refused bare slash must never hold turn_lock"
        );
    }

    // 2. Unknown slash command -> escaped as plain text ("\/unknownword") on the wire.
    {
        let (fence, _) = TestFence::new();
        let (scope, done_rx) = CaptureScope::new();
        let outcome = engine
            .submit_prompt_for_acceptance("/unknownword".to_string(), fence, scope)
            .await;
        let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
            panic!("expected Submitted for /unknownword, got {outcome:?}");
        };
        assert_eq!(
            receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        );
        let (terminal, echoed) = tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("turn settled")
            .expect("channel ok");
        assert_eq!(terminal, TurnTerminalOutcome::Ok);
        assert_eq!(echoed, "echo: \\/unknownword");
    }

    // 3. Known advertised command ("/compact") -> passed through verbatim.
    {
        let (fence, _) = TestFence::new();
        let (scope, done_rx) = CaptureScope::new();
        let outcome = engine
            .submit_prompt_for_acceptance("/compact".to_string(), fence, scope)
            .await;
        let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
            panic!("expected Submitted for /compact, got {outcome:?}");
        };
        assert_eq!(
            receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        );
        let (terminal, echoed) = tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("turn settled")
            .expect("channel ok");
        assert_eq!(terminal, TurnTerminalOutcome::Ok);
        assert_eq!(echoed, "echo: /compact");
    }

    // 4. Normal text with Unix paths -> passed through verbatim.
    let path_msg = "Check /home/operator/foo.rs and /etc/hosts";
    {
        let (fence, _) = TestFence::new();
        let (scope, done_rx) = CaptureScope::new();
        let outcome = engine
            .submit_prompt_for_acceptance(path_msg.to_string(), fence, scope)
            .await;
        let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
            panic!("expected Submitted for path text, got {outcome:?}");
        };
        assert_eq!(
            receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        );
        let (terminal, echoed) = tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("turn settled")
            .expect("channel ok");
        assert_eq!(terminal, TurnTerminalOutcome::Ok);
        assert_eq!(echoed, format!("echo: {path_msg}"));
    }

    // Verify exact count of prompts received on the wire: 3 (zero bare slashes reached ACP).
    let logged = std::fs::read_to_string(&prompt_journal).expect("read prompt journal");
    assert_eq!(logged.lines().count(), 3);

    engine.kill().await;
}

#[tokio::test]
async fn wedged_acp_turn_with_non_model_updates_times_out_cancels_and_recovers_queue() {
    let dir = TempDir::new("t1852-timeout");
    let no_turn_end_once = dir.path().join("hang-once.marker");
    let cancel_journal = dir.path().join("cancels.log");
    let prompt_journal = dir.path().join("prompts.log");

    let engine = AcpEngine::new().with_turn_timeout(Duration::from_millis(250));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![
            ("FAKE_ACP_REPLY".into(), "bare".into()),
            ("FAKE_ACP_REPLY_BODY".into(), "".into()),
            (
                "FAKE_ACP_NO_TURN_END_ONCE".into(),
                no_turn_end_once.to_string_lossy().into_owned(),
            ),
            ("FAKE_ACP_HANG_USAGE_INTERVAL_MS".into(), "40".into()),
            (
                "FAKE_ACP_CANCEL_JOURNAL".into(),
                cancel_journal.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_ACP_PROMPT_JOURNAL".into(),
                prompt_journal.to_string_lossy().into_owned(),
            ),
        ]))
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    let start = Instant::now();
    let (fence1, released1) = TestFence::new();
    let (scope1, done1_rx) = CaptureScope::new();
    let outcome1 = engine
        .submit_prompt_for_acceptance("wedged turn 1".to_string(), fence1, scope1)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt1) = outcome1 else {
        panic!("expected Turn 1 Submitted, got {outcome1:?}");
    };
    assert_eq!(
        receipt1.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // While Turn 1 is wedged, Turn 2 hits BusyDeferred (simulating queued follow-up).
    let (fence_busy, _) = TestFence::new();
    let (scope_busy, _done_busy) = CaptureScope::new();
    let busy = engine
        .submit_prompt_for_acceptance("queued turn 2".to_string(), fence_busy, scope_busy)
        .await;
    assert!(
        matches!(busy, PromptAcceptanceOutcome::BusyDeferred),
        "Turn 2 must observe BusyDeferred while Turn 1 holds turn_lock, got {busy:?}"
    );

    // Turn 1 must time out promptly despite periodic UsageUpdate notifications, send session/cancel,
    // fail with the plain timeout fact, and release turn_lock.
    let (terminal1, _) = tokio::time::timeout(Duration::from_secs(2), done1_rx)
        .await
        .expect("Turn 1 must time out without non-model updates resetting the timer indefinitely")
        .expect("done1 channel ok");
    let elapsed = start.elapsed();
    match terminal1 {
        TurnTerminalOutcome::Error {
            reason, message, ..
        } => {
            assert_eq!(reason, TurnErrorReason::Timeout);
            assert!(
                message.contains("timed out") && message.contains("session/cancel"),
                "expected plain-fact timeout + cancel message, got: {message}"
            );
        }
        other => panic!("expected Timeout error for wedged Turn 1, got {other:?}"),
    }
    assert!(
        elapsed < Duration::from_millis(1200),
        "non-model usage_update notifications must not extend the 250ms timeout; elapsed={elapsed:?}"
    );

    // Wait briefly for turn_lock drop notification.
    if engine.is_turn_busy() {
        let _ = tokio::time::timeout(Duration::from_millis(200), released1.notified()).await;
    }
    assert!(
        !engine.is_turn_busy(),
        "turn_lock must be released after timeout so queued turns can proceed"
    );

    // Verify session/cancel was actually sent to the ACP bridge on timeout.
    let cancels = std::fs::read_to_string(&cancel_journal).expect("read cancel journal");
    assert!(
        cancels.lines().any(|line| line.trim() == "session/cancel"),
        "expected session/cancel on timeout; cancel journal:\n{cancels}"
    );

    // Queue recovery: Turn 2 now delivers and completes cleanly!
    let (fence2, _) = TestFence::new();
    let (scope2, done2_rx) = CaptureScope::new();
    let outcome2 = engine
        .submit_prompt_for_acceptance("queued turn 2".to_string(), fence2, scope2)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt2) = outcome2 else {
        panic!("expected Turn 2 Submitted after recovery, got {outcome2:?}");
    };
    assert_eq!(
        receipt2.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );
    let (terminal2, _) = tokio::time::timeout(Duration::from_secs(5), done2_rx)
        .await
        .expect("Turn 2 must complete after Turn 1 timeout recovery")
        .expect("done2 channel ok");
    assert_eq!(terminal2, TurnTerminalOutcome::Ok);

    let prompts = std::fs::read_to_string(&prompt_journal).expect("read prompt journal");
    assert_eq!(prompts.lines().count(), 2);

    engine.kill().await;
}

#[tokio::test]
async fn steer_drain_timeout_after_primary_prompt_resolves_does_not_panic_in_submit_path() {
    let dir = TempDir::new("t1852-steer-timeout-submit");
    let gate = dir.path().join("prompt.gate");
    let cancel_journal = dir.path().join("cancels.log");

    let engine = Arc::new(AcpEngine::new().with_turn_timeout(Duration::from_millis(250)));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![
            ("FAKE_ACP_BUSY_PROMPT".into(), "1".into()),
            ("FAKE_ACP_BUSY_EMIT_FIRST_EVENT".into(), "1".into()),
            ("FAKE_ACP_BUSY_HANG_NTH_PROMPT".into(), "2".into()),
            (
                "FAKE_ACP_PROMPT_GATE".into(),
                gate.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_ACP_CANCEL_JOURNAL".into(),
                cancel_journal.to_string_lossy().into_owned(),
            ),
        ]))
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    // Turn 1 starts and blocks on `gate` (prompt #1).
    let (fence1, released1) = TestFence::new();
    let (scope1, done1_rx) = CaptureScope::new();
    let outcome1 = engine
        .submit_prompt_for_acceptance("primary turn".to_string(), fence1, scope1)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt1) = outcome1 else {
        panic!("expected Turn 1 Submitted, got {outcome1:?}");
    };
    assert_eq!(
        receipt1.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    // Wait until active_turn_steers is armed, then send a concurrent steer_via_prompt (prompt #2)
    // that never resolves.
    let steer_outcome = loop {
        match engine
            .steer_via_prompt("mid-turn hanging steer".to_string())
            .await
            .expect("steer_via_prompt")
        {
            NativeSteerOutcome::PromptRequired => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => break other,
        }
    };
    assert_eq!(steer_outcome, NativeSteerOutcome::Injected);

    // Wait until prompt #1 has entered the gate, then release it so `prompt_response` completes
    // with Ok(EndTurn) BEFORE `steers_guard.drain_and_disarm` hits `SteerDrainOutcome::TimedOut`.
    let entered = PathBuf::from(format!("{}.entered", gate.display()));
    let release = PathBuf::from(format!("{}.release", gate.display()));
    for _ in 0..100 {
        if entered.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(entered.exists(), "prompt #1 must enter fixture_gate");
    std::fs::write(&release, "go").expect("release gate");

    let (terminal1, _) = tokio::time::timeout(Duration::from_secs(3), done1_rx)
        .await
        .expect("Turn 1 must finish with timeout error instead of panicking")
        .expect("done1 channel must stay alive (supervisor task did not panic)");
    match terminal1 {
        TurnTerminalOutcome::Error {
            reason, message, ..
        } => {
            assert_eq!(reason, TurnErrorReason::Timeout);
            assert!(
                message.contains("timed out") && message.contains("session/cancel"),
                "expected plain-fact timeout + cancel message, got: {message}"
            );
        }
        other => panic!("expected Timeout error after steer drain timeout, got {other:?}"),
    }

    if engine.is_turn_busy() {
        let _ = tokio::time::timeout(Duration::from_millis(200), released1.notified()).await;
    }
    assert!(
        !engine.is_turn_busy(),
        "turn_lock must be released after steer-drain timeout"
    );

    // `session/cancel` is sent asynchronously over the child stdin pipe; wait briefly for the
    // fake agent process to observe and journal it (since `settle_if_pending` returns immediately
    // when `prompt_response` has already resolved).
    for _ in 0..100 {
        if cancel_journal.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let cancels = std::fs::read_to_string(&cancel_journal).expect("read cancel journal");
    assert!(
        cancels.lines().any(|line| line.trim() == "session/cancel"),
        "expected session/cancel on steer-drain timeout; cancel journal:\n{cancels}"
    );

    // Next turn (prompt #3) completes cleanly (`gate` already exists).
    let (fence2, _) = TestFence::new();
    let (scope2, done2_rx) = CaptureScope::new();
    let outcome2 = engine
        .submit_prompt_for_acceptance("follow-up after recovery".to_string(), fence2, scope2)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt2) = outcome2 else {
        panic!("expected Turn 2 Submitted, got {outcome2:?}");
    };
    assert_eq!(
        receipt2.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );
    let (terminal2, _) = tokio::time::timeout(Duration::from_secs(5), done2_rx)
        .await
        .expect("Turn 2 must complete after steer-drain timeout recovery")
        .expect("done2 channel ok");
    assert_eq!(terminal2, TurnTerminalOutcome::Ok);

    engine.kill().await;
}

#[tokio::test]
async fn steer_drain_timeout_after_primary_prompt_resolves_does_not_panic_in_inject_turn() {
    let dir = TempDir::new("t1852-steer-timeout-inject");
    let gate = dir.path().join("prompt.gate");
    let cancel_journal = dir.path().join("cancels.log");

    let engine = Arc::new(AcpEngine::new().with_turn_timeout(Duration::from_millis(250)));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![
            ("FAKE_ACP_BUSY_PROMPT".into(), "1".into()),
            ("FAKE_ACP_BUSY_EMIT_FIRST_EVENT".into(), "1".into()),
            ("FAKE_ACP_BUSY_HANG_NTH_PROMPT".into(), "2".into()),
            (
                "FAKE_ACP_PROMPT_GATE".into(),
                gate.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_ACP_CANCEL_JOURNAL".into(),
                cancel_journal.to_string_lossy().into_owned(),
            ),
        ]))
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");

    let engine_bg = Arc::clone(&engine);
    let inject_handle = tokio::spawn(async move {
        engine_bg
            .inject_with_accepted_event("primary inject turn".to_string(), None)
            .await
    });

    // Wait for `inject_turn` to arm `active_turn_steers`, then issue hanging steer (prompt #2).
    let steer_outcome = loop {
        match engine
            .steer_via_prompt("mid-turn hanging steer".to_string())
            .await
            .expect("steer_via_prompt")
        {
            NativeSteerOutcome::PromptRequired => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => break other,
        }
    };
    assert_eq!(steer_outcome, NativeSteerOutcome::Injected);

    // Wait until prompt #1 has entered the gate, then release it so `prompt_response` completes
    // BEFORE `drain_and_disarm` times out.
    let entered = PathBuf::from(format!("{}.entered", gate.display()));
    let release = PathBuf::from(format!("{}.release", gate.display()));
    for _ in 0..100 {
        if entered.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(entered.exists(), "prompt #1 must enter fixture_gate");
    std::fs::write(&release, "go").expect("release gate");

    let inject_res = tokio::time::timeout(Duration::from_secs(3), inject_handle)
        .await
        .expect("inject_turn must finish within timeout")
        .expect("inject_turn task must NOT panic with async fn resumed after completion");
    assert!(
        matches!(
            inject_res,
            Err(AdapterInjectError::CompletionTimeout { .. })
        ),
        "expected CompletionTimeout after steer-drain timeout, got {inject_res:?}"
    );
    assert!(
        !engine.is_turn_busy(),
        "turn_lock must be released after inject_turn steer-drain timeout"
    );

    for _ in 0..100 {
        if cancel_journal.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let cancels = std::fs::read_to_string(&cancel_journal).expect("read cancel journal");
    assert!(
        cancels.lines().any(|line| line.trim() == "session/cancel"),
        "expected session/cancel on inject_turn steer-drain timeout; cancel journal:\n{cancels}"
    );

    // Subsequent inject_turn (prompt #3) succeeds cleanly.
    tokio::time::timeout(
        Duration::from_secs(5),
        engine.inject_with_accepted_event("recovery turn".to_string(), None),
    )
    .await
    .expect("recovery inject_turn must not hang")
    .expect("recovery inject_turn must succeed");

    engine.kill().await;
}

#[tokio::test]
async fn cancelling_pending_tool_turn_does_not_leak_into_subsequent_silent_non_relay_turn() {
    let engine = Arc::new(
        AcpEngine::new()
            .with_turn_timeout(Duration::from_millis(200))
            .with_cancel_settle_grace(Duration::from_millis(40)),
    );
    engine
        .spawn_and_initialize(&fake_acp_command(vec![
            ("FAKE_ACP_PENDING_TOOL_FIRST_THEN_SILENT".into(), "1".into()),
            ("FAKE_ACP_SEND_LATE_UPDATE_ON_SILENT".into(), "1".into()),
        ]))
        .await
        .expect("spawn fake acp agent");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new session");

    // Turn A emits an InProgress tool call (`tc_fake_1`) and never sends a terminal tool update.
    // It must survive past the 200ms inactivity timeout until explicitly cancelled.
    let engine_bg = Arc::clone(&engine);
    let turn_a = tokio::spawn(async move {
        engine_bg
            .inject_with_accepted_event("turn with pending tool".to_string(), None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(320)).await;
    assert!(
        !turn_a.is_finished(),
        "turn with pending tool call must stay alive past inactivity timeout"
    );

    engine.cancel_active_turn().await.expect("cancel turn A");
    let res_a = tokio::time::timeout(Duration::from_secs(2), turn_a)
        .await
        .expect("turn A must settle on cancel")
        .expect("turn A task join");
    assert!(
        res_a.is_ok(),
        "cancelled turn A should settle cleanly: {res_a:?}"
    );

    // Turn B is silent on the same connection while the fake subprocess emits repeated
    // ToolCallUpdate(InProgress) for Turn A's ID (`tc_fake_1`) every 50 ms for 1 s.
    // Turn isolation must exclude them from B's progress, quiescence, and output so B times
    // out at the 200 ms deadline BEFORE the 1 s stream ends, with zero Turn A events in B.
    let (fence_b, _) = TestFence::new();
    let (scope_b, done_b_rx, events_b) = CaptureScope::with_events();
    let started_b = Instant::now();
    let outcome_b = engine
        .submit_prompt_for_acceptance("silent second turn".to_string(), fence_b, scope_b)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt_b) = outcome_b else {
        panic!("expected Turn B Submitted, got {outcome_b:?}");
    };
    assert_eq!(
        receipt_b.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );
    let (terminal_b, text_b) = tokio::time::timeout(Duration::from_secs(2), done_b_rx)
        .await
        .expect("silent turn B must time out despite repeated late ToolCallUpdates for A's ID")
        .expect("done_b channel ok");
    let elapsed_b = started_b.elapsed();
    assert!(
        matches!(
            terminal_b,
            TurnTerminalOutcome::Error {
                reason: TurnErrorReason::Timeout,
                ..
            }
        ),
        "expected Timeout for silent turn B, got {terminal_b:?}"
    );
    assert!(
        elapsed_b < Duration::from_millis(800),
        "silent turn B must time out before the 1s stream of 50ms stale updates finishes (elapsed={elapsed_b:?})"
    );
    assert!(
        text_b.is_empty(),
        "silent turn B must contain no text output from A: {text_b:?}"
    );
    let captured_b = events_b.lock().unwrap().clone();
    assert!(
        captured_b.is_empty(),
        "stale Turn A tool updates must not leak into Turn B output: {captured_b:?}"
    );

    // Turn C on the same connection opens a genuinely new tool ID (`tc_fake_new_b`), stays silent
    // past the 200 ms timeout (320 ms), then completes -> must still be allowed and succeed,
    // with zero stale `tc_fake_1` events leaked into Turn C either.
    let (fence_c, _) = TestFence::new();
    let (scope_c, done_c_rx, events_c) = CaptureScope::with_events();
    let outcome_c = engine
        .submit_prompt_for_acceptance("new tool third turn".to_string(), fence_c, scope_c)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt_c) = outcome_c else {
        panic!("expected Turn C Submitted, got {outcome_c:?}");
    };
    assert_eq!(
        receipt_c.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );
    let (terminal_c, text_c) = tokio::time::timeout(Duration::from_secs(3), done_c_rx)
        .await
        .expect("turn C with genuinely new tool must settle cleanly")
        .expect("done_c channel ok");
    assert_eq!(
        terminal_c,
        TurnTerminalOutcome::Ok,
        "genuinely new tool call in turn C must survive past timeout and succeed: {terminal_c:?}"
    );
    assert_eq!(text_c, "completed new tool");
    let captured_c = events_c.lock().unwrap().clone();
    fn event_tool_id(ev: &StreamEvent) -> Option<&str> {
        ev.data
            .get("id")
            .or_else(|| ev.data.get("toolCallId"))
            .and_then(serde_json::Value::as_str)
    }
    assert!(
        captured_c
            .iter()
            .any(|ev| event_tool_id(ev) == Some("tc_fake_new_b")),
        "expected Turn C fresh tool call in captured events: {captured_c:?}"
    );
    assert!(
        !captured_c
            .iter()
            .any(|ev| event_tool_id(ev) == Some("tc_fake_1")),
        "stale Turn A tool ID must not leak into Turn C either: {captured_c:?}"
    );

    engine.kill().await;
}

#[tokio::test]
async fn observed_submission_tracks_immediate_pending_tool_past_timeout() {
    let engine = AcpEngine::new().with_turn_timeout(Duration::from_millis(200));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![(
            "FAKE_ACP_IMMEDIATE_PENDING_TOOL_HOLD_MS".into(),
            "340".into(),
        )]))
        .await
        .expect("spawn fake acp agent");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new session");

    let (fence, _released) = TestFence::new();
    let (scope, done_rx) = CaptureScope::new();
    let outcome = engine
        .submit_prompt_for_acceptance("observed immediate tool".to_string(), fence, scope)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
        panic!("expected Submitted outcome, got {outcome:?}");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    let (terminal, text) = tokio::time::timeout(Duration::from_secs(3), done_rx)
        .await
        .expect("observed turn with immediate pending tool must settle cleanly")
        .expect("done channel ok");
    assert_eq!(terminal, TurnTerminalOutcome::Ok);
    assert!(
        text.contains("immediate tool finished"),
        "expected reply after immediate pending tool completed, got: {text:?}"
    );

    engine.kill().await;
}

#[tokio::test]
async fn actual_child_exit_ends_pending_tool_turn_and_hermes_queue_ack_wait() {
    // 1. Standard harness: child emits InProgress tool call, stays silent past 180ms timeout,
    //    then exits at 300ms -> turn must end immediately on process exit.
    let engine = AcpEngine::new().with_turn_timeout(Duration::from_millis(180));
    engine
        .spawn_and_initialize(&fake_acp_command(vec![(
            "FAKE_ACP_PENDING_TOOL_EXIT_MS".into(),
            "300".into(),
        )]))
        .await
        .expect("spawn fake acp agent");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new session");

    let started = Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(3),
        engine.inject_with_accepted_event("run silent tool then exit".to_string(), None),
    )
    .await
    .expect("child exit must end pending tool turn promptly");
    assert!(
        res.is_err(),
        "exited child during pending tool call must fail turn, got {res:?}"
    );
    assert!(
        !matches!(res, Err(AdapterInjectError::CompletionTimeout { .. })),
        "turn must end from disconnect/exit, not premature timeout: {res:?}"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(240),
        "pending tool must keep turn alive past 180ms until child exits at 300ms (elapsed={:?})",
        started.elapsed()
    );
    engine.kill().await;

    // 2. Hermes queue-ack harness: prompt returns immediate queue ACK, then child exits at 120ms
    //    before promotion -> observed turn must terminate promptly as Disconnected.
    let hermes = AcpEngine::for_harness(nexus_contracts::HarnessId::new("hermes").unwrap())
        .with_turn_timeout(Duration::from_secs(10));
    hermes
        .spawn_and_initialize(&fake_acp_command(vec![(
            "FAKE_ACP_HERMES_QUEUE_EXIT_MS".into(),
            "120".into(),
        )]))
        .await
        .expect("spawn hermes fake agent");
    hermes
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("open hermes session");

    let (fence, _released) = TestFence::new();
    let (scope, done_rx) = CaptureScope::new();
    let outcome = hermes
        .submit_prompt_for_acceptance("queued prompt before crash".to_string(), fence, scope)
        .await;
    let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
        panic!("expected Submitted outcome for Hermes turn, got {outcome:?}");
    };
    assert_eq!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    );

    let (terminal, _) = tokio::time::timeout(Duration::from_secs(3), done_rx)
        .await
        .expect("child exit must immediately terminate Hermes queue-ack promotion wait")
        .expect("terminal outcome channel");
    assert!(
        matches!(
            terminal,
            TurnTerminalOutcome::Error {
                reason: TurnErrorReason::Disconnected,
                ..
            }
        ),
        "expected Disconnected terminal outcome after child exit, got {terminal:?}"
    );
    hermes.kill().await;
}

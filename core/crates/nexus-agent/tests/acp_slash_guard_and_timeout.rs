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
}

impl SessionHandoffCommit for CaptureHandoff {
    fn commit_and_spawn_projection(
        &mut self,
        mut relay_rx: mpsc::UnboundedReceiver<StreamEvent>,
        proj_cmd_rx: oneshot::Receiver<ProjectionCommand>,
        native_done_rx: oneshot::Receiver<TurnTerminalOutcome>,
    ) -> ActiveTurnGuard {
        let done_tx = self.done_tx.lock().unwrap().take();
        tokio::spawn(async move {
            let _ = proj_cmd_rx.await;
            let mut text = String::new();
            while let Some(ev) = relay_rx.recv().await {
                if ev.kind == nexus_contracts::AgentUpdateKind::Text {
                    if let Some(chunk) = ev.data.get("text").and_then(serde_json::Value::as_str) {
                        text.push_str(chunk);
                    }
                }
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
        let (tx, rx) = oneshot::channel();
        (
            Box::new(Self {
                handoff: CaptureHandoff {
                    done_tx: std::sync::Mutex::new(Some(tx)),
                },
            }),
            rx,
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
        classify_acp_slash_prompt("/home/developer/foo.rs please check", Some(&advertised)),
        AcpSlashPromptDecision::EscapedPlainText(
            "\\/home/developer/foo.rs please check".to_string()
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
    let normal_with_paths = "Please inspect /home/developer/foo.rs and /etc/hosts";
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
        assert_eq!(receipt.wait().await, PromptTransportReceipt::AcceptedWritten);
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
        assert_eq!(receipt.wait().await, PromptTransportReceipt::AcceptedWritten);
        let (terminal, echoed) = tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("turn settled")
            .expect("channel ok");
        assert_eq!(terminal, TurnTerminalOutcome::Ok);
        assert_eq!(echoed, "echo: /compact");
    }

    // 4. Normal text with Unix paths -> passed through verbatim.
    let path_msg = "Check /home/developer/foo.rs and /etc/hosts";
    {
        let (fence, _) = TestFence::new();
        let (scope, done_rx) = CaptureScope::new();
        let outcome = engine
            .submit_prompt_for_acceptance(path_msg.to_string(), fence, scope)
            .await;
        let PromptAcceptanceOutcome::Submitted(receipt) = outcome else {
            panic!("expected Submitted for path text, got {outcome:?}");
        };
        assert_eq!(receipt.wait().await, PromptTransportReceipt::AcceptedWritten);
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
    assert_eq!(receipt1.wait().await, PromptTransportReceipt::AcceptedWritten);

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
    assert_eq!(receipt2.wait().await, PromptTransportReceipt::AcceptedWritten);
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
    assert_eq!(receipt1.wait().await, PromptTransportReceipt::AcceptedWritten);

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
    assert_eq!(receipt2.wait().await, PromptTransportReceipt::AcceptedWritten);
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
        matches!(inject_res, Err(AdapterInjectError::CompletionTimeout { .. })),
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

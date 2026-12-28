use super::*;
use nexus_pty::bus_paste::{BusPasteAttempt, BusPasteOutcome, BusPasteRecovery, BusTurnContext};
use std::sync::atomic::{AtomicBool, AtomicU64};

struct RecoveryOwner {
    lane: Mutex<()>,
    current: AtomicBool,
    counter: Arc<AtomicU64>,
    idle: AtomicBool,
}
impl HeadedTurnState for RecoveryOwner {
    fn raw_write_lane(&self) -> &Mutex<()> {
        &self.lane
    }
    fn is_current(&self) -> bool {
        self.current.load(Ordering::SeqCst)
    }
    fn has_open_turn(&self) -> bool {
        !self.idle.load(Ordering::SeqCst)
    }
    fn submission_snapshot(&self) -> u64 {
        self.counter.load(Ordering::SeqCst)
    }
    fn recovery_owner(&self) -> Option<String> {
        Some("pty_fixture_owner".into())
    }
    fn recovery_idle(&self) -> bool {
        self.idle.load(Ordering::SeqCst)
    }
}
struct RecoveryAudit {
    claimed: Arc<AtomicBool>,
    outcomes: Mutex<Vec<BusPasteOutcome>>,
    during_claim: Option<Arc<dyn Fn() + Send + Sync>>,
    refuse_claim: bool,
}
#[async_trait]
impl BusPasteRecovery for RecoveryAudit {
    async fn claim(&self, attempt: &BusPasteAttempt) -> Result<(), String> {
        if self.refuse_claim {
            return Err("fixture durable claim refused".into());
        }
        assert_eq!(attempt.owner, "pty_fixture_owner");
        assert_eq!(attempt.message_ids[0].0, "m_owned");
        assert!(!self.claimed.swap(true, Ordering::SeqCst));
        tokio::task::yield_now().await;
        if let Some(hook) = &self.during_claim {
            hook();
            // Let a changed terminal frame reach the shared screen reader before the await ends.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }
    async fn outcome(&self, _: &BusPasteAttempt, outcome: BusPasteOutcome) -> Result<(), String> {
        self.outcomes.lock().unwrap().push(outcome);
        Ok(())
    }
}
struct RecoveryWriter {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    prefix: &'static str,
    enters: AtomicUsize,
    claimed: Arc<AtomicBool>,
    receipt: Arc<AtomicBool>,
    accept_recovery: bool,
    background_paste: Option<bool>,
    on_first_enter: Option<Arc<dyn Fn() + Send + Sync>>,
}
impl RecoveryWriter {
    fn paint(&self, body: &str) {
        self.paint_with_banner(body, "");
    }
    fn paint_with_banner(&self, body: &str, banner: &str) {
        self.paint_with_chrome(body, banner, "");
    }
    fn paint_with_chrome(&self, body: &str, banner: &str, footer: &str) {
        let lines: Vec<_> = if body.is_empty() {
            vec![""]
        } else {
            body.trim_end_matches('\n').split('\n').collect()
        };
        let mut frame = format!(
            "\x1b[2J\x1b[H{banner}────────────────────────────────────────\r\n{} {}\r\n",
            self.prefix, lines[0]
        );
        for line in lines.iter().skip(1) {
            frame.push_str(line);
            frame.push_str("\r\n");
        }
        frame.push_str("────────────────────────────────────────\r\n");
        frame.push_str(footer);
        // A real TUI keeps its input cursor inside the owned composer, not below its border.
        frame.push_str(&format!(
            "\x1b[{};{}H",
            lines.len() + 1 + banner.lines().count(),
            lines.last().unwrap().chars().count() + 2
        ));
        let _ = self.output.send(frame.into_bytes());
    }
}
impl nexus_pty::TerminalWriter for RecoveryWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.starts_with(b"\x1b[200~") && bytes.ends_with(b"\x1b[201~") {
            if let Some(expansion_hint) = self.background_paste {
                self.paint_with_chrome(
                    "[Pasted text #11 +7 lines]",
                    "* Waiting for 1 background agent to finish\r\n",
                    if expansion_hint {
                        "paste again to expand\r\n"
                    } else {
                        ""
                    },
                );
            } else {
                self.paint(&String::from_utf8_lossy(&bytes[6..bytes.len() - 6]));
            }
        } else if bytes == b"\r" {
            let n = self.enters.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 && self.background_paste == Some(false) {
                self.paint_with_banner(
                    "[Pasted text #11 +7 lines]",
                    "✻ Waiting for 2 background agents to finish\r\n",
                );
            }
            if n == 1 {
                if let Some(action) = &self.on_first_enter {
                    action();
                }
            }
            if n >= 2 || self.background_paste == Some(true) {
                assert!(
                    self.claimed.load(Ordering::SeqCst),
                    "recovery key preceded durable claim"
                );
                let max_enters = if self.background_paste == Some(true) {
                    1
                } else {
                    2
                };
                assert_eq!(n, max_enters, "extra Enter is never permitted");
                if self.accept_recovery {
                    self.receipt.store(true, Ordering::SeqCst);
                    self.paint("");
                }
            }
        }
        Ok(())
    }
}
struct RecoveryTerminal {
    output: tokio::sync::broadcast::Sender<Vec<u8>>,
    writer: Arc<RecoveryWriter>,
}
impl TerminalBackend for RecoveryTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((120, 38))
    }
}
#[tokio::test]
async fn one_recovery_key_is_recorded_before_write_and_never_repeated() {
    for accept in [true, false] {
        for strategy in [TuiSubmitStrategy::Claude, TuiSubmitStrategy::Antigravity] {
            scenario(strategy, accept, 0).await;
        }
    }
}
#[tokio::test]
async fn claim_await_cannot_transfer_authority_after_human_input_or_retirement() {
    for drift in 1..=8 {
        scenario(TuiSubmitStrategy::Claude, true, drift).await;
    }
}
async fn scenario(strategy: TuiSubmitStrategy, accept: bool, drift: u8) {
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let receipt = Arc::new(AtomicBool::new(false));
    let claimed = Arc::new(AtomicBool::new(false));
    let counter = Arc::new(AtomicU64::new(0));
    let owner = Arc::new(RecoveryOwner {
        lane: Mutex::new(()),
        current: AtomicBool::new(true),
        counter: counter.clone(),
        idle: AtomicBool::new(true),
    });
    let writer = Arc::new(RecoveryWriter {
        output: output.clone(),
        prefix: if strategy == TuiSubmitStrategy::Claude {
            "❯"
        } else {
            ">"
        },
        enters: AtomicUsize::new(0),
        claimed: claimed.clone(),
        receipt: receipt.clone(),
        accept_recovery: accept,
        background_paste: (drift >= 9).then_some(drift == 10),
        on_first_enter: (drift == 7).then(|| {
            let owner = owner.clone();
            Arc::new(move || owner.idle.store(false, Ordering::SeqCst))
                as Arc<dyn Fn() + Send + Sync>
        }),
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(RecoveryTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.paint("");
    while !terminal.contents().contains(writer.prefix) {
        tokio::task::yield_now().await;
    }
    let during_claim: Option<Arc<dyn Fn() + Send + Sync>> =
        if (1..=5).contains(&drift) || drift == 8 {
            let terminal = terminal.clone();
            let owner = owner.clone();
            let writer = writer.clone();
            let receipt = receipt.clone();
            Some(Arc::new(move || match drift {
                1 => {
                    terminal.record_human_input();
                }
                2 => {
                    owner.current.store(false, Ordering::SeqCst);
                }
                3 => {
                    terminal.resize(100, 38).unwrap();
                }
                4 => {
                    writer.paint("a different person's draft");
                }
                5 => {
                    receipt.store(true, Ordering::SeqCst);
                }
                8 => writer.paint_with_banner(
                    "<nexus-batch>\n<nexus id=\"m_owned\">fixture</nexus>\n</nexus-batch>",
                    "An unknown new dialog is now active\r\n",
                ),
                _ => unreachable!(),
            }))
        } else {
            None
        };
    let audit = Arc::new(RecoveryAudit {
        claimed,
        outcomes: Mutex::new(Vec::new()),
        during_claim,
        refuse_claim: drift == 6,
    });
    let context = BusTurnContext::new(
        SessionId("s_owned".into()),
        vec![nexus_contracts::MessageId("m_owned".into())],
        Some(audit.clone()),
    )
    .with_receipt(
        "pty_fixture_owner".into(),
        Arc::new(move || receipt.load(Ordering::SeqCst)),
    );
    let profile = HeadedComposerProfile {
        strategy,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(1),
        label: "fixture",
    };
    let started = Instant::now();
    let result = write_headed_raw_prompt_with_recovery(
        &LivenessProbeInput { alive: true },
        &terminal,
        owner.as_ref(),
        profile,
        "<nexus-batch>\n<nexus id=\"m_owned\">fixture</nexus>\n</nexus-batch>",
        false,
        HeadedDeliveryConfig {
            poll_interval: Duration::from_millis(1),
            ..fast_t24_delivery_config()
        },
        None,
        Some(&context),
        BusRecoveryTiming {
            commit: if drift >= 9 {
                Duration::from_millis(15)
            } else {
                Duration::from_secs(2)
            },
            delay: Duration::from_millis(30),
            verify: Duration::from_millis(20),
        },
    )
    .await;
    assert_eq!(
        writer.enters.load(Ordering::SeqCst),
        match drift {
            0 | 9 => 2,
            _ => 1,
        }
    );
    if drift >= 9 {
        assert!(started.elapsed() >= Duration::from_millis(30));
    }
    let outcomes = audit.outcomes.lock().unwrap().clone();
    if (6..=7).contains(&drift) {
        assert!(result.is_err());
        assert!(outcomes.is_empty());
    } else if drift == 5 {
        assert!(result.is_ok());
        assert_eq!(outcomes, vec![BusPasteOutcome::NotNeeded]);
    } else if (1..=8).contains(&drift) {
        assert!(result.is_err());
        assert_eq!(outcomes, vec![BusPasteOutcome::Aborted]);
    } else if accept {
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            outcomes,
            vec![BusPasteOutcome::EnterSent, BusPasteOutcome::Accepted]
        );
    } else {
        assert!(result.is_err());
        assert_eq!(
            outcomes,
            vec![BusPasteOutcome::EnterSent, BusPasteOutcome::Uncertain]
        );
    }
}

#[tokio::test]
async fn background_wait_redraw_preserves_one_owned_recovery() {
    scenario(TuiSubmitStrategy::Claude, true, 9).await;
}

#[tokio::test]
async fn background_wait_with_persistent_hint_uses_recovery_as_first_enter() {
    scenario(TuiSubmitStrategy::Claude, true, 10).await;
}

#[tokio::test]
async fn bus_waits_for_prior_open_turn_before_paste_and_first_enter() {
    handoff_control(true, false).await;
}

#[tokio::test]
async fn redraw_and_foreign_receipt_cannot_count_as_bus_acceptance() {
    handoff_control(false, true).await;
}

async fn handoff_control(starts_busy: bool, foreign_receipt: bool) {
    let (output, _keepalive) = tokio::sync::broadcast::channel(64);
    let receipt = Arc::new(AtomicBool::new(false));
    let owner = Arc::new(RecoveryOwner {
        lane: Mutex::new(()),
        current: AtomicBool::new(true),
        counter: Arc::new(AtomicU64::new(0)),
        idle: AtomicBool::new(!starts_busy),
    });
    let writer = Arc::new(RecoveryWriter {
        output: output.clone(),
        prefix: "❯",
        enters: AtomicUsize::new(0),
        claimed: Arc::new(AtomicBool::new(false)),
        receipt: receipt.clone(),
        accept_recovery: false,
        background_paste: None,
        on_first_enter: Some({
            let receipt = receipt.clone();
            let owner = owner.clone();
            let output = output.clone();
            Arc::new(move || {
                if foreign_receipt {
                    owner.counter.fetch_add(1, Ordering::SeqCst);
                    let _ = output.send(b"\x1b[2J\x1b[Hredrawing".to_vec());
                } else {
                    receipt.store(true, Ordering::SeqCst);
                }
            })
        }),
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(RecoveryTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.paint("");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !terminal.contents().contains(writer.prefix) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let context = BusTurnContext::new(
        SessionId("s_handoff".into()),
        vec![nexus_contracts::MessageId("m_handoff".into())],
        None,
    )
    .with_receipt(
        "pty_fixture_owner".into(),
        Arc::new(move || receipt.load(Ordering::SeqCst)),
    );
    let deliver = write_headed_raw_prompt_with_recovery(
        &LivenessProbeInput { alive: true },
        &terminal,
        owner.as_ref(),
        HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: false,
            paste_settle: Duration::from_millis(5),
            label: "fixture",
        },
        "owned handoff payload",
        false,
        fast_t24_delivery_config(),
        None,
        Some(&context),
        BusRecoveryTiming {
            commit: Duration::from_secs(2),
            delay: Duration::from_millis(125),
            verify: Duration::from_millis(40),
        },
    );
    let handoff = async {
        if starts_busy {
            tokio::time::sleep(Duration::from_millis(60)).await;
            assert_eq!(writer.enters.load(Ordering::SeqCst), 0);
            assert!(!terminal.contents().contains("owned handoff payload"));
            owner.idle.store(true, Ordering::SeqCst);
        }
    };
    let (result, ()) = tokio::join!(deliver, handoff);
    assert_eq!(writer.enters.load(Ordering::SeqCst), 1);
    if foreign_receipt {
        assert!(result.is_err(), "{result:?}");
        assert!(!writer.claimed.load(Ordering::SeqCst));
    } else {
        assert!(result.is_ok(), "{result:?}");
    }
}

include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/support/owned_paste_native.rs"
));

#[tokio::test]
async fn failed_notice_stays_owed_and_retry_deduplicates_without_terminal_input() {
    use crate::daemon::bus_paste_recovery::PasteRecoveryReporter;
    use nexus_store::repos::bus_paste_recovery::BusPasteRecoveries;
    let fixture =
        ShutdownModelFixture::new(Arc::new(crate::daemon::app::WsSink::new(16, None))).await;
    let store = fixture.state.store.clone();
    let reporter = PasteRecoveryReporter::new(
        store.clone(),
        fixture.state.bus.clone(),
        Some("triage".into()),
    );
    let attempt = BusPasteAttempt {
        recipient: SessionId("s_shutdown".into()),
        message_ids: vec![nexus_contracts::MessageId("m_notice_owned".into())],
        owner: "pty_notice_owner".into(),
        human_sequence: 4,
        cols: 120,
        rows: 38,
        at_ms: nexus_common::now(),
    };
    reporter.claim(&attempt).await.unwrap();
    reporter
        .outcome(&attempt, BusPasteOutcome::Uncertain)
        .await
        .unwrap();
    // No target exists yet: a canonical notification failure must remain owed.
    reporter.flush_notices().await;
    let repo = BusPasteRecoveries::new(&store);
    let pending = repo.notices(nexus_common::now()).await.unwrap();
    assert_eq!(pending.len(), 1);
    fixture
        .state
        .identity
        .register(
            serde_json::from_value(serde_json::json!({
                "name":"triage","harness":"other","harnessSessionId":"native_notice_target",
                "project":"default","clientKey":"fixture_only","tier":"agent","kind":"agent"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    reporter.flush_notices().await;
    assert!(repo.notices(nexus_common::now()).await.unwrap().is_empty());
    // Simulate notification accepted, checkpoint lost. Reconstructing reporter must replay
    // canonical idempotency rather than adding another message or touching any terminal.
    let claim = pending[0].claim.clone();
    let mut record = repo.get(&claim.id()).await.unwrap().unwrap();
    record.notice_accepted = false;
    store
        .identity_conn()
        .execute(
            "UPDATE daemon_state SET value=?1 WHERE key=?2",
            libsql::params![
                serde_json::to_string(&record).unwrap(),
                format!("bus_paste_claim:{}", claim.id())
            ],
        )
        .await
        .unwrap();
    let count = || async {
        store
            .conn
            .query(
                "SELECT count(*) FROM messages WHERE from_name='daemon-paste-recovery'",
                (),
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap()
    };
    let before = count().await;
    assert_eq!(before, 1);
    let resumed = PasteRecoveryReporter::new(
        store.clone(),
        fixture.state.bus.clone(),
        Some("triage".into()),
    );
    resumed.flush_notices().await;
    assert!(repo.notices(nexus_common::now()).await.unwrap().is_empty());
    assert_eq!(count().await, before);
    assert!(
        repo.claim(claim).await.is_err(),
        "notice retry never renews Enter authority"
    );
}

#[tokio::test]
async fn unset_notice_target_falls_back_to_agent_owner_or_local_operator() {
    use crate::daemon::bus_paste_recovery::PasteRecoveryReporter;
    use nexus_store::repos::bus_paste_recovery::BusPasteRecoveries;
    let fixture =
        ShutdownModelFixture::new(Arc::new(crate::daemon::app::WsSink::new(16, None))).await;
    let store = fixture.state.store.clone();
    // Register local operator session so default fallback (`None` target) delivers cleanly.
    fixture
        .state
        .identity
        .register(
            serde_json::from_value(serde_json::json!({
                "name":"operator","harness":"other","harnessSessionId":"native_fallback_operator",
                "project":"default","clientKey":"fixture_only_op","tier":"admin","kind":"human"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let reporter = PasteRecoveryReporter::new(store.clone(), fixture.state.bus.clone(), None);
    let attempt = BusPasteAttempt {
        recipient: SessionId("s_shutdown".into()),
        message_ids: vec![nexus_contracts::MessageId("m_notice_fallback".into())],
        owner: "pty_notice_fallback".into(),
        human_sequence: 7,
        cols: 120,
        rows: 38,
        at_ms: nexus_common::now(),
    };
    reporter.claim(&attempt).await.unwrap();
    reporter
        .outcome(&attempt, BusPasteOutcome::Uncertain)
        .await
        .unwrap();
    reporter.flush_notices().await;

    let repo = BusPasteRecoveries::new(&store);
    assert!(
        repo.notices(nexus_common::now()).await.unwrap().is_empty(),
        "unset paste_recovery_notice_target must fall back to agent owner / operator instead of silently dropping notices"
    );
    let mut rows = store
        .conn
        .query(
            "SELECT to_name FROM messages WHERE from_name='daemon-paste-recovery'",
            (),
        )
        .await
        .unwrap();
    let row = rows
        .next()
        .await
        .unwrap()
        .expect("fallback paste recovery notice must be persisted");
    assert_eq!(row.get::<String>(0).unwrap(), "operator");
}

pub(super) async fn no_early_enter(strategy: TuiSubmitStrategy) {
    use nexus_contracts::MessageId;
    use nexus_pty::bus_paste::BusTurnContext;

    let prefix = if strategy == TuiSubmitStrategy::Claude {
        "❯"
    } else {
        ">"
    };
    let (output, _keepalive) = tokio::sync::broadcast::channel(32);
    let writer = Arc::new(RecoveryWriter {
        output: output.clone(),
        prefix,
        enters: AtomicUsize::new(0),
        claimed: Arc::new(AtomicBool::new(false)),
        receipt: Arc::new(AtomicBool::new(false)),
        accept_recovery: false,
        background_paste: None,
        on_first_enter: None,
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(RecoveryTerminal {
        output,
        writer: writer.clone(),
    }));
    writer.paint("");
    while !terminal.contents().contains(prefix) {
        tokio::task::yield_now().await;
    }
    let owner = Arc::new(RecoveryOwner {
        lane: Mutex::new(()),
        current: AtomicBool::new(true),
        counter: Arc::new(AtomicU64::new(0)),
        idle: AtomicBool::new(true),
    });
    let context = BusTurnContext::new(
        SessionId("s_t464".into()),
        vec![MessageId("m_t464".into())],
        None,
    )
    .with_receipt("pty_fixture_owner".into(), Arc::new(|| false));
    let deliver = tokio::spawn(async move {
        let input = Arc::new(LivenessProbeInput { alive: true });
        let text = "<nexus-batch>fixture</nexus-batch>";
        write_headed_raw_prompt_with_recovery(
            input.as_ref(),
            &terminal,
            owner.as_ref(),
            HeadedComposerProfile {
                strategy,
                append_trailing_newline: false,
                paste_settle: Duration::from_millis(10),
                label: "fixture",
            },
            text,
            false,
            HeadedDeliveryConfig::default(),
            None,
            Some(&context),
            BusRecoveryTiming::default(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while writer.enters.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1250)).await;
    let enters = writer.enters.load(Ordering::SeqCst);
    deliver.abort();
    let _ = deliver.await;
    assert_eq!(
        enters, 1,
        "{strategy:?}: initial submit only; no automatic Enter may precede30s"
    );
}

#[derive(Default)]
struct ClosedScreenTerminal {
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
}

struct RecordingScreenWriter(Arc<Mutex<Vec<Vec<u8>>>>);

impl nexus_pty::TerminalWriter for RecordingScreenWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

impl TerminalBackend for ClosedScreenTerminal {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        let (sender, reader) = tokio::sync::broadcast::channel(8);
        drop(sender);
        nexus_pty::TerminalAttachment {
            reader,
            writer: Arc::new(RecordingScreenWriter(self.writes.clone())),
        }
    }

    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
}

async fn closed_screen_fixture() -> (Arc<ClosedScreenTerminal>, Arc<ScreenModelBackend>) {
    let backend = Arc::new(ClosedScreenTerminal::default());
    let model = ScreenModelBackend::wrap(backend.clone());
    tokio::time::timeout(Duration::from_secs(2), async {
        while model.input_screen_available() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("screen reader should retire its model when the source closes");
    (backend, model)
}

#[tokio::test]
async fn guarded_submit_defers_only_the_session_with_unavailable_screen() {
    let (backend, model) = closed_screen_fixture().await;
    let owner = RecoveryOwner {
        lane: Mutex::new(()),
        current: AtomicBool::new(true),
        counter: Arc::new(AtomicU64::new(0)),
        idle: AtomicBool::new(true),
    };
    let context = BusTurnContext::new(
        SessionId("s_t503_closed".into()),
        vec![nexus_contracts::MessageId("m_t503_closed".into())],
        None,
    )
    .with_receipt("pty_fixture_owner".into(), Arc::new(|| false));
    let submit = write_headed_raw_prompt_with_recovery(
        &LivenessProbeInput { alive: true },
        &model,
        &owner,
        HeadedComposerProfile {
            strategy: TuiSubmitStrategy::Claude,
            append_trailing_newline: false,
            paste_settle: Duration::from_millis(5),
            label: "fixture",
        },
        "owned payload for the unavailable terminal",
        false,
        fast_t24_delivery_config(),
        None,
        Some(&context),
        BusRecoveryTiming {
            commit: Duration::from_secs(2),
            delay: Duration::from_millis(125),
            verify: Duration::from_millis(40),
        },
    );
    let error = submit.await.unwrap_err();
    assert_eq!(
        nexus_pty::parse_headed_pre_entry_deferred(&error),
        Some("bus message waiting: terminal screen evidence is unavailable")
    );
    assert!(backend.writes.lock().unwrap().is_empty());
    handoff_control(false, false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn fresh_snapshot_client_gets_unavailable_without_writing() {
    use crate::daemon::terminal_socket::{
        read_terminal_frame, write_terminal_frame, TerminalFrame, TerminalSocketRegistry,
    };

    let (backend, model) = closed_screen_fixture().await;
    let session = SessionId(format!("s_t503_{}", uuid::Uuid::new_v4()));
    let registry = TerminalSocketRegistry::default();
    let endpoint = registry.bind(session.clone(), model).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut client = tokio::net::UnixStream::connect(&endpoint.path)
            .await
            .unwrap();
        write_terminal_frame(&mut client, TerminalFrame::Auth(endpoint.token))
            .await
            .unwrap();
        assert_eq!(
            read_terminal_frame(&mut client).await.unwrap(),
            TerminalFrame::Hello {
                session_id: session.0.clone()
            }
        );
        assert_eq!(
            read_terminal_frame(&mut client).await.unwrap(),
            TerminalFrame::Error("terminal screen unavailable".into())
        );
        assert!(read_terminal_frame(&mut client).await.is_err());
    })
    .await
    .expect("fresh attach should finish with an explicit screen error");
    registry.unbind(&session);
    assert!(backend.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pre_enter_modal_gap_cannot_rearm_the_identical_paste() {
    use std::future::Future;
    use std::task::Poll;

    let (output, _keepalive) = tokio::sync::broadcast::channel(16);
    let claimed = Arc::new(AtomicBool::new(false));
    let writer = Arc::new(RecoveryWriter {
        output: output.clone(),
        prefix: "❯",
        enters: AtomicUsize::new(0),
        claimed: claimed.clone(),
        receipt: Arc::new(AtomicBool::new(false)),
        accept_recovery: false,
        background_paste: None,
        on_first_enter: None,
    });
    let terminal = ScreenModelBackend::wrap(Arc::new(RecoveryTerminal {
        output,
        writer: writer.clone(),
    }));
    let owner = RecoveryOwner {
        lane: Mutex::new(()),
        current: AtomicBool::new(true),
        counter: Arc::new(AtomicU64::new(0)),
        idle: AtomicBool::new(true),
    };
    let audit = Arc::new(RecoveryAudit {
        claimed: claimed.clone(),
        outcomes: Mutex::new(Vec::new()),
        during_claim: None,
        refuse_claim: false,
    });
    let context = BusTurnContext::new(
        SessionId("s_owned".into()),
        vec![nexus_contracts::MessageId("m_owned".into())],
        Some(audit),
    )
    .with_receipt("pty_fixture_owner".into(), Arc::new(|| false));
    let body = "[Pasted text #11 +7 lines]";
    let banner = "* Waiting for 1 background agent to finish\r\n";
    writer.paint_with_banner(body, banner);
    let before = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let view = terminal.paste_view(TuiSubmitStrategy::Claude);
            if let Some(witness) = TuiSubmitStrategy::Claude
                .owned_bus_paste_for_recovery(&view, "known pasted payload")
            {
                break (view.cols, view.rows, witness);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let profile = HeadedComposerProfile {
        strategy: TuiSubmitStrategy::Claude,
        append_trailing_newline: false,
        paste_settle: Duration::from_millis(500),
        label: "fixture",
    };
    let snap = terminal.human_input_snapshot();
    let mut submit = Box::pin(submit_owned_bus_paste(
        &terminal,
        &owner,
        profile,
        &context,
        "pty_fixture_owner",
        "known pasted payload",
        snap.seq,
        snap.mux_viewer_seq,
        0,
        (before.0, before.1),
        HeadedDeliveryConfig {
            poll_interval: Duration::from_millis(1),
            ..fast_t24_delivery_config()
        },
        BusRecoveryTiming {
            commit: Duration::from_secs(1),
            delay: Duration::from_secs(2),
            verify: Duration::from_millis(20),
        },
    ));
    let first = std::future::poll_fn(|cx| Poll::Ready(submit.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "settle must begin before sending Enter");

    writer.paint_with_chrome(body, banner, "Do you want to make this edit?\r\n");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !terminal
            .contents()
            .contains("Do you want to make this edit?")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let interrupted = std::future::poll_fn(|cx| Poll::Ready(submit.as_mut().poll(cx))).await;

    writer.paint_with_banner(body, banner);
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let view = terminal.paste_view(TuiSubmitStrategy::Claude);
            if TuiSubmitStrategy::Claude
                .owned_bus_paste_for_recovery(&view, "known pasted payload")
                .as_ref()
                == Some(&before.2)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(interrupted, Poll::Ready(Err(ref error)) if
        error == "owned bus composer disappeared before initial submit"));
    assert_eq!(writer.enters.load(Ordering::SeqCst), 0);
    assert!(!claimed.load(Ordering::SeqCst));
}

mod question_hold {
    use super::*;
    use crate::daemon::hook_decisions::{
        DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker, OpenedHookWaiter,
    };
    use crate::daemon::routing_turn_exec::RoutingTurnExec;
    use nexus_contracts::{DispatchPort, Kind, Message, MessageId, ProjectId, Provenance, Scope};
    use nexus_dispatch::{AgentRegistry, DispatchService, EventLoop, LoopDeps, ServiceDeps};
    use nexus_harness_claude::native::hook_adapter::ClaudeSynchronousHookTranslator;
    use nexus_store::repos::Messages;
    use serde_json::json;

    struct HeadedInput {
        session: SessionId,
        broker: Arc<HookDecisionBroker>,
        native_queue: bool,
        attempts: AtomicUsize,
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        output: broadcast::Sender<Vec<u8>>,
        notices: Arc<nexus_pty::WaitingDeliveryNotice>,
    }

    #[async_trait]
    impl HarnessInput for HeadedInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.broker.has_pending_for_session(&self.session) {
                return Err(
                    "could not cleanly clear saved draft before bus delivery; aborting paste"
                        .into(),
                );
            }
            self.writes.lock().unwrap().push(bracketed_paste(text));
            Ok(())
        }

        fn is_alive(&self) -> bool {
            true
        }

        fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
            TurnCompletionEvidence::Terminal
        }

        fn has_observed_open_turn(&self) -> bool {
            self.native_queue
        }

        fn accepts_prompt_while_busy(&self) -> bool {
            self.native_queue
        }
    }

    impl TerminalBackend for HeadedInput {
        fn attach(&self) -> nexus_pty::TerminalAttachment {
            nexus_pty::TerminalAttachment {
                reader: self.output.subscribe(),
                writer: Arc::new(RecordingScreenWriter(self.writes.clone())),
            }
        }

        fn resize(&self, _: u16, _: u16) -> Result<(), String> {
            Ok(())
        }

        fn waiting_delivery_notices(&self) -> Option<&Arc<nexus_pty::WaitingDeliveryNotice>> {
            Some(&self.notices)
        }
    }

    struct NoopEvents;

    #[async_trait]
    impl EventSink for NoopEvents {
        async fn emit(&self, _: nexus_contracts::WsEvent) {}
    }

    #[derive(Clone, Copy, Debug)]
    enum Settlement {
        Answer,
        Decline,
        Cancel,
        Native,
    }

    async fn open_request(
        broker: &HookDecisionBroker,
        session: &SessionId,
        question: bool,
    ) -> OpenedHookWaiter {
        let payload = if question {
            json!({
                "session_id": "native",
                "tool_name": "AskUserQuestion",
                "tool_input": {"questions": [{
                    "header": "Region",
                    "question": "Which region?",
                    "multiSelect": false,
                    "options": [
                        {"label": "east", "description": "East"},
                        {"label": "west", "description": "West"}
                    ]
                }]}
            })
        } else {
            json!({
                "session_id": "native",
                "tool_name": "Bash",
                "tool_use_id": "tool_fixture",
                "tool_input": {"command": "echo fixture"}
            })
        };
        broker
            .open_synchronous_hook_request(
                &ClaudeSynchronousHookTranslator,
                "PermissionRequest",
                "agent",
                &session.0,
                &session.0,
                &payload,
                None,
            )
            .await
            .unwrap()
    }

    async fn assert_settlement_releases_delivery(settlement: Settlement, native_queue: bool) {
        let dir = tempfile::tempdir().unwrap();
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let session = SessionId("s_t515".into());
        let other_session = SessionId("s_t515_other".into());
        let _other_request = open_request(&broker, &other_session, false).await;
        let request = open_request(
            &broker,
            &session,
            matches!(settlement, Settlement::Answer | Settlement::Decline),
        )
        .await;
        let request_id = match &request {
            OpenedHookWaiter::Elicitation { item, .. }
            | OpenedHookWaiter::Permission { item, .. } => &item.request_id,
        };

        let input = Arc::new(HeadedInput {
            session: session.clone(),
            broker: broker.clone(),
            native_queue,
            attempts: AtomicUsize::new(0),
            writes: Arc::default(),
            output: broadcast::channel(8).0,
            notices: Arc::default(),
        });
        let supervisor = Arc::new(PtySupervisor::default());
        supervisor.attach_hook_decisions(broker.clone());
        let screen = ScreenModelBackend::wrap(input.clone());
        supervisor
            .terminal_screens
            .lock()
            .unwrap()
            .insert(session.clone(), screen.clone());
        supervisor.transport().bind(session.clone(), input.clone());
        let turn_exec = Arc::new(
            RoutingTurnExec::new(
                supervisor.codex_transport(),
                supervisor.transport(),
                Arc::new(PtyTransport::default()),
            )
            .with_supervisor(supervisor),
        );
        let mut notices = screen.subscribe_waiting_delivery_notice().unwrap();
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let bell = Bell::new();
        broker.attach_delivery_bell(bell.clone());
        let registry = AgentRegistry::new();
        let project = "t515".to_string();
        let service = DispatchService::new(ServiceDeps {
            store: store.clone(),
            bell: bell.clone(),
            registry: registry.clone(),
            project: project.clone(),
            drain_limit: 100,
            preview_chars: 100,
        });
        let completion_timeout = Duration::from_millis(200);
        let delivery_loop = EventLoop::spawn(
            session.clone(),
            LoopDeps {
                store: store.clone(),
                bell,
                registry,
                turn_exec,
                events: Arc::new(NoopEvents),
                project: project.clone(),
                drain_limit: 100,
                preview_chars: 100,
                completion_timeout,
                provider_limit_default_cooldown: Duration::from_secs(60),
            },
        );
        let message_id = MessageId("m_t515".into());
        Messages::new(&store)
            .insert(&Message {
                id: message_id.clone(),
                project: ProjectId(project),
                from: "sender".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "held delivery".into(),
                summary: None,
                provenance: Provenance {
                    from: "sender".into(),
                    kind: Kind::Agent,
                    locality: Default::default(),
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: 0,
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        service.enqueue(&session, &message_id).await.unwrap();

        let delivery_status = || async {
            let mut rows = store
                .conn
                .query(
                    "SELECT state, attempt_count, error_reason FROM in_flight WHERE message_id=?1",
                    [message_id.0.as_str()],
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().unwrap();
            (
                row.get::<String>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<Option<String>>(2).unwrap(),
            )
        };
        let notice = tokio::time::timeout(Duration::from_secs(2), notices.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            notice.as_deref(),
            Some("bus message waiting: waiting on a question")
        );
        assert_eq!(input.waiting_delivery_notice(), notice);
        if matches!(settlement, Settlement::Answer) {
            // The held message does not use the harness's completion budget.
            tokio::time::sleep(completion_timeout * 2).await;
        }
        assert_eq!(delivery_status().await, ("notified".into(), 0, None));
        assert_eq!(input.attempts.load(Ordering::SeqCst), 0);
        assert!(input.writes.lock().unwrap().is_empty());

        match settlement {
            Settlement::Answer | Settlement::Decline => {
                let answer = matches!(settlement, Settlement::Answer);
                let result = broker
                    .respond_from_lens(
                        &session.0,
                        request_id,
                        DecisionReplyPayload::Elicitation {
                            runtime_id: session.0.clone(),
                            action: if answer { "accept" } else { "decline" }.into(),
                            content: answer.then(|| json!({"question_0": "east"})),
                        },
                    )
                    .await;
                assert!(
                    matches!(result, DecisionReplyResult::Settled(_)),
                    "{result:?}"
                );
            }
            Settlement::Cancel => assert!(broker.dismiss_by_cancellation(request_id)),
            Settlement::Native => assert!(broker.dismiss_resolved_natively(request_id)),
        }

        // No manual bell or new message. Release must beat the normal one-second recheck.
        tokio::time::timeout(Duration::from_millis(500), async {
            assert_eq!(notices.recv().await.unwrap(), None);
            loop {
                let status = delivery_status().await;
                if status.0 != "notified" && status.0 != "injecting" {
                    assert_eq!(status, ("delivered".into(), 1, None), "{settlement:?}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("settlement must wake the held delivery");
        assert!(broker.has_pending_for_session(&other_session));
        assert_eq!(input.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(input.writes.lock().unwrap().len(), 1);
        delivery_loop.abort();
        let _ = delivery_loop.await;
    }

    #[tokio::test]
    async fn bus_resumes_once_after_answer_decline_cancellation_or_native_resolution() {
        for (settlement, native_queue) in [
            (Settlement::Answer, false),
            (Settlement::Decline, true),
            (Settlement::Cancel, false),
            (Settlement::Native, true),
        ] {
            assert_settlement_releases_delivery(settlement, native_queue).await;
        }
    }
}

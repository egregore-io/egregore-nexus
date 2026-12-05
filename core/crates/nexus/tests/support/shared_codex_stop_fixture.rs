//! One real shared Codex native server with two recording viewers and real terminal seats.
//! Included by integration targets; never creates another lifecycle or process supervisor.
use super::{PtyBackend, PtySupervisor};
use async_trait::async_trait;
use nexus_contracts::{EventSink, SessionId, WsEvent};
use nexus_harness_codex::{BridgeLaunchOptions, CodexAppServerClient, CodexBridge, SupervisorOpts};
use nexus_pty::{HarnessInput, TerminalAttachment, TerminalBackend, TerminalWriter};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::broadcast;

#[derive(Default)]
struct Sink;
#[async_trait]
impl EventSink for Sink {
    async fn emit(&self, _: WsEvent) {}
}

struct Writer;
impl TerminalWriter for Writer {
    fn write_bytes(&self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}
struct Terminal {
    output: broadcast::Sender<Vec<u8>>,
}
impl TerminalBackend for Terminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.output.subscribe(),
            writer: Arc::new(Writer),
        }
    }
    fn resize(&self, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn current_size(&self) -> Option<(u16, u16)> {
        Some((80, 24))
    }
}

pub struct RecordingViewer {
    pub kills: AtomicUsize,
    pub alive: AtomicBool,
    terminal: Arc<Terminal>,
}
impl RecordingViewer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            kills: AtomicUsize::new(0),
            alive: AtomicBool::new(true),
            terminal: Arc::new(Terminal {
                output: broadcast::channel(16).0,
            }),
        })
    }
}
#[async_trait]
impl HarnessInput for RecordingViewer {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        Err("Codex input must use the real native bridge, never the recording viewer".into())
    }
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
}
impl PtyBackend for RecordingViewer {
    fn kind(&self) -> &'static str {
        "recording-mux"
    }
    fn terminal_backend(&self) -> Arc<dyn TerminalBackend> {
        self.terminal.clone()
    }
    fn output(&self) -> broadcast::Receiver<Vec<u8>> {
        self.terminal.output.subscribe()
    }
    fn kill(&self) -> bool {
        self.kills.fetch_add(1, Ordering::SeqCst);
        // A live viewer still returns true (the R4 OR-masking control). A viewer that
        // already exited truthfully returns false without changing its physical state.
        self.alive.swap(false, Ordering::SeqCst)
    }
    fn is_alive(&self) -> Option<bool> {
        Some(self.alive.load(Ordering::SeqCst))
    }
    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        None
    }
}

pub struct SharedCodexStopFixture {
    pub root: tempfile::TempDir,
    pub supervisor: Arc<PtySupervisor>,
    pub bridge: CodexBridge,
    pub alpha: SessionId,
    pub beta: SessionId,
    pub alpha_thread: String,
    pub beta_thread: String,
    pub alpha_viewer: Arc<RecordingViewer>,
    pub beta_viewer: Arc<RecordingViewer>,
    pub shared_pid: u32,
    pub alpha_seat: PathBuf,
    pub beta_seat: PathBuf,
}
impl SharedCodexStopFixture {
    pub async fn new(supervisor: Arc<PtySupervisor>, fake_bin: &str, refused: bool) -> Self {
        let root = tempfile::Builder::new().prefix("nx-r4-").tempdir().unwrap();
        let shared = root.path().join("codex-app-server");
        let home = root.path().join("codex-home");
        std::fs::create_dir_all(&shared).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let script = serde_json::json!([
            {"method":"turn/started","params":{"threadId":"THREAD_ID","turn":{"id":"t1"}}},
            {"method":"item/agentMessage/delta","params":{"threadId":"THREAD_ID","turnId":"t1","itemId":"i1","delta":"working"}}
        ]).to_string();
        let mut env = vec![
            ("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into()),
            ("FAKE_CODEX_UNIQUE_THREADS".into(), "1".into()),
            ("FAKE_CODEX_SCRIPT".into(), script),
            ("FAKE_CODEX_REPLY_BEFORE_NOTIFICATIONS".into(), "1".into()),
            (
                "FAKE_CODEX_REQUEST_LOG".into(),
                root.path().join("requests.jsonl").display().to_string(),
            ),
        ];
        if refused {
            env.push(("FAKE_CODEX_INTERRUPT_ERROR".into(), "1".into()));
        } else {
            env.extend([
                (
                    "FAKE_CODEX_INTERRUPT_ENTERED".into(),
                    root.path().join("interrupt-entered").display().to_string(),
                ),
                (
                    "FAKE_CODEX_INTERRUPT_RELEASE".into(),
                    root.path().join("interrupt-release").display().to_string(),
                ),
            ]);
        }
        let bridge = supervisor.codex_bridge_for_test();
        let suffix = root.path().file_name().unwrap().to_string_lossy();
        let alpha = SessionId(format!("s_{suffix}_alpha"));
        let beta = SessionId(format!("s_{suffix}_beta"));
        for session in [&alpha, &beta] {
            let cwd = root.path().join(&session.0);
            std::fs::create_dir_all(&cwd).unwrap();
            bridge
                .launch_with_options(
                    session.clone(),
                    SupervisorOpts {
                        mcp_hub: None,
                        codex_exe: fake_bin.into(),
                        session_dir: shared.clone(),
                        codex_home: Some(home.clone()),
                        model: None,
                        bus_mcp: None,
                        cwd: Some(cwd),
                        env: env.clone(),
                        proxy_openai_base_url: None,
                    },
                    Arc::new(Sink),
                    BridgeLaunchOptions {
                        create_thread_if_missing: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let alpha_thread = supervisor
            .codex_transport()
            .bound_thread_id(&alpha)
            .unwrap();
        let beta_thread = supervisor.codex_transport().bound_thread_id(&beta).unwrap();
        assert_ne!(alpha_thread, beta_thread);
        let shared_pid = bridge.process_ledger(&alpha).unwrap().os_pid;
        assert_eq!(bridge.process_ledger(&beta).unwrap().os_pid, shared_pid);
        let alpha_viewer = RecordingViewer::new();
        let beta_viewer = RecordingViewer::new();
        for (sid, viewer) in [(&alpha, &alpha_viewer), (&beta, &beta_viewer)] {
            supervisor.bind_test_pty_backend(sid.clone(), viewer.clone(), viewer.clone());
            supervisor
                .bind_codex_test_terminal(sid, viewer.terminal.clone())
                .unwrap();
        }
        let alpha_seat = supervisor.terminal_endpoint(&alpha).unwrap().path;
        let beta_seat = supervisor.terminal_endpoint(&beta).unwrap().path;
        Self {
            root,
            supervisor,
            bridge,
            alpha,
            beta,
            alpha_thread,
            beta_thread,
            alpha_viewer,
            beta_viewer,
            shared_pid,
            alpha_seat,
            beta_seat,
        }
    }

    pub async fn start_alpha(&self) {
        let driver = CodexAppServerClient::connect(
            &self.root.path().join("codex-app-server/codex.sock"),
            "r4-driver",
        )
        .await
        .unwrap();
        driver
            .turn_start(&self.alpha_thread, "keep alpha active")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            while !self
                .supervisor
                .codex_transport()
                .active_turn_sessions()
                .contains(&self.alpha)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("alpha native turn did not become active");
    }

    pub async fn wait_interrupt(&self) {
        tokio::time::timeout(Duration::from_secs(4), async {
            while self.interrupts().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("native exact alpha interrupt was not requested");
    }
    pub async fn wait_interrupt_ack(&self) {
        tokio::time::timeout(Duration::from_secs(4), async {
            while !self.root.path().join("interrupt-entered").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("fake never queued interrupt ACK before its held native terminal");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    pub fn release_interrupt(&self) {
        std::fs::write(self.root.path().join("interrupt-release"), b"release").unwrap();
    }
    pub fn interrupts(&self) -> Vec<serde_json::Value> {
        std::fs::read_to_string(self.root.path().join("requests.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .filter(|row: &serde_json::Value| row["method"] == "turn/interrupt")
            .collect()
    }
    pub fn assert_exact_alpha_interrupt(&self) {
        let rows = self.interrupts();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["params"]["threadId"], self.alpha_thread);
        assert_eq!(rows[0]["params"]["turnId"], "t1");
        assert_ne!(rows[0]["params"]["threadId"], self.beta_thread);
    }
    pub fn assert_alpha_retained(&self) {
        assert!(self.alpha_viewer.alive.load(Ordering::SeqCst));
        self.assert_alpha_bindings_retained();
    }
    pub fn assert_alpha_bindings_retained(&self) {
        assert_eq!(self.alpha_viewer.kills.load(Ordering::SeqCst), 0);
        assert_eq!(
            self.supervisor.pty_backend_kind(&self.alpha),
            Some("recording-mux")
        );
        assert!(self.supervisor.transport().is_bound(&self.alpha));
        assert!(self.supervisor.codex_transport().is_bound(&self.alpha));
        assert!(self.bridge.has(&self.alpha));
        assert_eq!(
            self.supervisor.terminal_endpoint(&self.alpha).unwrap().path,
            self.alpha_seat
        );
        assert!(self.alpha_seat.exists());
        self.assert_peer_alive();
    }
    pub fn assert_peer_alive(&self) {
        assert!(self.beta_viewer.alive.load(Ordering::SeqCst));
        assert_eq!(self.beta_viewer.kills.load(Ordering::SeqCst), 0);
        assert!(self.supervisor.transport().is_bound(&self.beta));
        assert!(self.supervisor.codex_transport().is_bound(&self.beta));
        assert!(self.bridge.has(&self.beta));
        assert_eq!(
            self.supervisor
                .codex_transport()
                .owned_process_alive(&self.beta),
            Some(true)
        );
        assert!(nexus_common::process_ids::runtime_process_ids_for_pid(self.shared_pid).is_some());
        assert_eq!(
            self.supervisor.terminal_endpoint(&self.beta).unwrap().path,
            self.beta_seat
        );
        assert!(self.beta_seat.exists());
    }
    pub fn assert_alpha_removed(&self) {
        assert!(!self.alpha_viewer.alive.load(Ordering::SeqCst));
        assert_eq!(self.alpha_viewer.kills.load(Ordering::SeqCst), 1);
        self.assert_alpha_unbound();
    }
    pub fn assert_dead_alpha_removed(&self) {
        assert!(!self.alpha_viewer.alive.load(Ordering::SeqCst));
        assert!(self.alpha_viewer.kills.load(Ordering::SeqCst) <= 1);
        self.assert_alpha_unbound();
    }
    fn assert_alpha_unbound(&self) {
        assert_eq!(self.supervisor.pty_backend_kind(&self.alpha), None);
        assert!(!self.supervisor.transport().is_bound(&self.alpha));
        assert!(!self.supervisor.codex_transport().is_bound(&self.alpha));
        assert!(!self.bridge.has(&self.alpha));
        assert!(self.supervisor.terminal_endpoint(&self.alpha).is_none());
        assert!(!self.alpha_seat.exists());
        self.assert_peer_alive();
        self.assert_exact_alpha_interrupt();
    }
    pub async fn close(&self) {
        self.release_interrupt();
        self.bridge.finalize_for_shutdown().await;
        self.supervisor.kill(&self.alpha);
        self.supervisor.kill(&self.beta);
    }
}
impl Drop for SharedCodexStopFixture {
    fn drop(&mut self) {
        self.release_interrupt();
        self.bridge.kill_all();
    }
}

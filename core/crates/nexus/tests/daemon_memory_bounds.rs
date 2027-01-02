use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use nexus::daemon::gateway_projection_backlog::{AppendProjection, GatewayProjectionBacklog};
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::pty_supervisor::PtyBackend;
use nexus::daemon::memory::{
    collect_daemon_memory_report, format_memory_bytes, format_memory_report_lines,
    memory_trim_interval_ms_from_env, parse_proc_status_memory, read_process_memory,
    resolve_malloc_arena_max, resolve_runtime_sizing, run_memory_hygiene, DaemonBufferMemory,
    DaemonMemoryReport, DaemonProcessMemory, DaemonRuntimeMemory, DaemonStoreMemory,
    ProcessRuntimeMode, DEFAULT_AUX_MAX_BLOCKING_THREADS, DEFAULT_AUX_WORKERS,
    DEFAULT_DAEMON_MAX_BLOCKING_THREADS, DEFAULT_DAEMON_MAX_WORKERS, DEFAULT_DAEMON_MIN_WORKERS,
    DEFAULT_MALLOC_ARENA_MAX, DEFAULT_MEMORY_TRIM_INTERVAL_MS,
};
use nexus::daemon::services::tool_call_events::{
    ToolCallEventService, DEFAULT_MAX_TOOL_CALL_SESSIONS,
};
use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::{Config, GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode};
use nexus_contracts::{
    AgentUpdateKind, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, GatewayProjectionAck,
    GatewayProjectionKind, Kind, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::StreamEvents;
use nexus_store::Store;
use nexus_transcript::{ToolCallObservation, ToolCallPhase};
use serde_json::json;

#[test]
fn runtime_sizing_bounds_daemon_and_aux_thread_pools() {
    let high_core = resolve_runtime_sizing(ProcessRuntimeMode::Daemon, 24, None, None);
    assert_eq!(high_core.worker_threads, DEFAULT_DAEMON_MAX_WORKERS);
    assert_eq!(
        high_core.max_blocking_threads,
        DEFAULT_DAEMON_MAX_BLOCKING_THREADS
    );
    assert_eq!(
        high_core.max_blocking_threads,
        if cfg!(windows) { 128 } else { 16 }
    );

    let single_core = resolve_runtime_sizing(ProcessRuntimeMode::Daemon, 1, None, None);
    assert_eq!(single_core.worker_threads, DEFAULT_DAEMON_MIN_WORKERS);

    let overridden = resolve_runtime_sizing(ProcessRuntimeMode::Daemon, 24, Some("12"), Some("32"));
    assert_eq!(overridden.worker_threads, 12);
    assert_eq!(overridden.max_blocking_threads, 32);

    let clamped = resolve_runtime_sizing(ProcessRuntimeMode::Daemon, 24, Some("999"), Some("999"));
    assert_eq!(clamped.worker_threads, 64);
    assert_eq!(clamped.max_blocking_threads, 128);

    for mode in [ProcessRuntimeMode::MuxHost, ProcessRuntimeMode::Cli] {
        let aux = resolve_runtime_sizing(mode, 24, Some("16"), Some("64"));
        assert_eq!(aux.worker_threads, DEFAULT_AUX_WORKERS);
        assert_eq!(aux.max_blocking_threads, DEFAULT_AUX_MAX_BLOCKING_THREADS);
    }
}

#[test]
fn allocator_and_trim_env_parsers_bound_values() {
    assert_eq!(resolve_malloc_arena_max(None), DEFAULT_MALLOC_ARENA_MAX);
    assert_eq!(resolve_malloc_arena_max(Some("0")), DEFAULT_MALLOC_ARENA_MAX);
    assert_eq!(
        resolve_malloc_arena_max(Some("-2")),
        DEFAULT_MALLOC_ARENA_MAX
    );
    assert_eq!(resolve_malloc_arena_max(Some("8")), 8);
    assert_eq!(resolve_malloc_arena_max(Some("200")), 64);

    assert_eq!(
        memory_trim_interval_ms_from_env(None),
        DEFAULT_MEMORY_TRIM_INTERVAL_MS
    );
    assert_eq!(memory_trim_interval_ms_from_env(Some("0")), 0);
    assert_eq!(memory_trim_interval_ms_from_env(Some("-10")), 0);
    assert_eq!(memory_trim_interval_ms_from_env(Some("15000")), 15_000);
}

#[test]
fn proc_status_parser_converts_kib_fields_and_ignores_malformed_lines() {
    let raw = "\
Name:\tnexus
VmPeak:\t 9724024 kB
VmSize:\t 9723940 kB
VmHWM:\t  790728 kB
VmRSS:\t  643160 kB
RssAnon:\t  612000 kB
RssFile:\t   31160 kB
VmSwap:\t 1188388 kB
Threads:\t130
BrokenLineWithoutColon
";
    let mem = parse_proc_status_memory(raw);
    assert_eq!(mem.rss_bytes, Some(643_160 * 1024));
    assert_eq!(mem.rss_anon_bytes, Some(612_000 * 1024));
    assert_eq!(mem.rss_file_bytes, Some(31_160 * 1024));
    assert_eq!(mem.peak_rss_bytes, Some(790_728 * 1024));
    assert_eq!(mem.swap_bytes, Some(1_188_388 * 1024));
    assert_eq!(mem.virtual_bytes, Some(9_723_940 * 1024));
    assert_eq!(mem.threads, Some(130));
    assert_eq!(mem.open_fds, None);

    let live = read_process_memory();
    #[cfg(target_os = "linux")]
    {
        assert!(live.rss_bytes.is_some_and(|v| v > 0));
        assert!(live.threads.is_some_and(|v| v >= 1));
        assert!(live.open_fds.is_some_and(|v| v >= 1));
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert_eq!(live, DaemonProcessMemory::default());
    }
}

#[test]
fn memory_report_formatter_produces_scannable_status_lines() {
    assert_eq!(format_memory_bytes(512), "512 B");
    assert_eq!(format_memory_bytes(2048), "2.0 KiB");
    assert_eq!(format_memory_bytes(5 * 1024 * 1024), "5.0 MiB");
    assert_eq!(format_memory_bytes(2 * 1024 * 1024 * 1024), "2.00 GiB");

    let report = DaemonMemoryReport {
        process: DaemonProcessMemory {
            rss_bytes: Some(42 * 1024 * 1024),
            rss_anon_bytes: Some(36 * 1024 * 1024),
            rss_file_bytes: Some(6 * 1024 * 1024),
            peak_rss_bytes: Some(64 * 1024 * 1024),
            swap_bytes: Some(0),
            virtual_bytes: Some(256 * 1024 * 1024),
            threads: Some(18),
            open_fds: Some(42),
        },
        store: DaemonStoreMemory {
            transport_db_bytes: Some(4 * 1024 * 1024),
            identity_db_bytes: Some(12 * 1024 * 1024),
            stream_events_rows: 120,
            stream_events_bytes: 24 * 1024,
            stream_events_sessions: 4,
            child_stream_rows: 18,
            child_stream_bytes: 8 * 1024,
            child_stream_sessions: 2,
        },
        buffers: DaemonBufferMemory {
            projection_events: 3,
            projection_bytes: 1024,
            projection_seen: 128,
            projection_dropped: 1,
            tool_call_topics: 4,
            tool_call_events: 16,
            fleet_events: 9,
        },
        runtimes: DaemonRuntimeMemory {
            pty_backends: 5,
            terminal_screens: 5,
            acp_sessions: 2,
            delivery_loops: 7,
            native_forwarders: 5,
            subagent_buckets: 3,
        },
    };
    let lines = format_memory_report_lines(&report);
    assert_eq!(lines.len(), 4);
    assert!(lines[0].contains("memory: rss=42.0 MiB peak_rss=64.0 MiB swap=0 B threads=18 fds=42"));
    assert!(lines[0].contains("anon=36.0 MiB file=6.0 MiB"));
    assert!(lines[1].contains("transport=4.0 MiB identity=12.0 MiB stream_events=120 rows"));
    assert!(lines[1].contains("child_stream=18 rows (8.0 KiB, 2 sessions)"));
    assert!(lines[2].contains("projection=3 events (1.0 KiB, seen=128, dropped=1)"));
    assert!(lines[3].contains("pty=5 screens=5 acp=2 loops=7 forwarders=5 subagents=3"));
}

#[test]
fn gateway_projection_backlog_bounds_seen_dedupe_set_in_buffered_and_best_effort_modes() {
    let buffered = GatewayProjectionBacklog::with_epoch(
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 4,
            max_bytes: 1_000_000,
            batch_events: 4,
        },
        "boot-bounded",
    );

    // Append and ACK 20 events: `seen` must remain capped at `max_events` (4), never growing
    // monotonically to 20, while the latest 4 IDs remain deduplicated.
    for i in 1..=20 {
        let outcome = buffered.append(
            format!("evt:{i}"),
            GatewayProjectionKind::MessageAccepted,
            i,
            json!({ "id": i }),
        );
        assert!(matches!(outcome, AppendProjection::Buffered(_)));
        let replay = buffered.replay_batch();
        let seq = replay.events.last().unwrap().seq;
        buffered
            .ack(&GatewayProjectionAck {
                daemon_epoch: "boot-bounded".into(),
                through_seq: seq,
            })
            .unwrap();
    }
    let stats = buffered.stats();
    assert_eq!(stats.events, 0);
    assert_eq!(stats.seen, 4);
    assert!(matches!(
        buffered.append(
            "evt:20",
            GatewayProjectionKind::MessageAccepted,
            21,
            json!({ "id": 20 }),
        ),
        AppendProjection::Duplicate
    ));

    let best_effort = GatewayProjectionBacklog::with_epoch(
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::BestEffort,
            max_events: 5,
            max_bytes: 1_000_000,
            batch_events: 5,
        },
        "boot-best-effort",
    );
    for i in 1..=25 {
        let outcome = best_effort.append(
            format!("live:{i}"),
            GatewayProjectionKind::PresenceChanged,
            i,
            json!({ "seq": i }),
        );
        assert!(matches!(outcome, AppendProjection::LiveOnly(_)));
    }
    assert_eq!(best_effort.stats().events, 0);
    assert_eq!(best_effort.stats().seen, 5);
}

#[test]
fn tool_call_events_and_gateway_publisher_bound_retained_sessions() {
    let service = ToolCallEventService::new(4, 16);
    for i in 0..(DEFAULT_MAX_TOOL_CALL_SESSIONS + 32) {
        let session = SessionId(format!("s_tool_{i}"));
        let published = service.publish_tool_call(
            &session,
            "agent",
            ToolCallObservation {
                tool_call_id: Some(format!("call_{i}")),
                tool: "bash".into(),
                phase: ToolCallPhase::Pre,
                ok: true,
            },
        );
        assert!(published.is_some());
    }
    let stats = service.stats();
    assert_eq!(stats.topics, DEFAULT_MAX_TOOL_CALL_SESSIONS);
    assert_eq!(stats.events, DEFAULT_MAX_TOOL_CALL_SESSIONS);

    let last = SessionId(format!("s_tool_{}", DEFAULT_MAX_TOOL_CALL_SESSIONS + 31));
    assert!(service.remove_session(&last));
    assert_eq!(service.stats().topics, DEFAULT_MAX_TOOL_CALL_SESSIONS - 1);

    let publisher = GatewayStreamPublisher::new(64);
    let session = SessionId("s_pub_cleanup".into());
    publisher.publish_agent_update(&session, 42, AgentUpdateKind::Text, json!({"text": "hi"}));
    assert_eq!(publisher.latest_agent_update_id(&session.0), 42);
    publisher.remove_session(&session);
    assert_eq!(publisher.latest_agent_update_id(&session.0), 0);
}

#[tokio::test]
async fn daemon_store_status_ipc_includes_live_memory_self_report() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        64,
        config.gateway_projection,
        "epoch-mem-test",
    );
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &config, Some(publisher.clone()));
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let sid = SessionId("s_mem_report".into());
    StreamEvents::new(&store)
        .append(&sid, "text", r#"{"text":"hello memory report"}"#)
        .await
        .unwrap();
    publisher.publish_projection(
        "evt:mem-1",
        GatewayProjectionKind::MessageAccepted,
        1,
        json!({"messageId": "m_1"}),
    );

    let report = collect_daemon_memory_report(&state).await;
    assert_eq!(report.store.stream_events_rows, 1);
    assert_eq!(report.store.stream_events_sessions, 1);
    assert!(report.store.stream_events_bytes > 0);
    assert!(report.store.transport_db_bytes.is_some());
    assert_eq!(report.buffers.projection_events, 1);
    assert_eq!(report.buffers.projection_seen, 1);

    let _ = run_memory_hygiene(&store).await;

    let request = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot-token".into(),
        request_id: "rpc-daemon-status-memory".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "local.daemon.storeStatus".into(),
            params: serde_json::Value::Null,
        },
    };
    let response = daemon_ipc::handle_request(&state, "boot-token", request).await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let snapshot: daemon_ipc::DaemonStoreStatusSnapshot =
        serde_json::from_value(response.result.unwrap()).expect("decode status snapshot");
    let ipc_memory = snapshot.memory.expect("memory self-report included");
    assert_eq!(ipc_memory.store.stream_events_rows, 1);
    assert_eq!(ipc_memory.buffers.projection_events, 1);
    assert_eq!(ipc_memory.buffers.projection_seen, 1);
}

struct TestNoopTerminalWriter;

impl nexus_pty::TerminalWriter for TestNoopTerminalWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct TestControllableInput {
    alive: AtomicBool,
}

#[async_trait]
impl nexus_pty::HarnessInput for TestControllableInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
}

struct TestCountedPtyBackend {
    tx: tokio::sync::broadcast::Sender<Vec<u8>>,
    kill_count: Arc<AtomicUsize>,
}

impl TestCountedPtyBackend {
    fn new() -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(8);
        Self {
            tx,
            kill_count: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl nexus_pty::TerminalBackend for TestCountedPtyBackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(TestNoopTerminalWriter),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

impl PtyBackend for TestCountedPtyBackend {
    fn kind(&self) -> &'static str {
        "mux"
    }

    fn terminal_backend(&self) -> Arc<dyn nexus_pty::TerminalBackend> {
        Arc::new(Self {
            tx: self.tx.clone(),
            kill_count: self.kill_count.clone(),
        })
    }

    fn output(&self) -> tokio::sync::broadcast::Receiver<Vec<u8>> {
        self.tx.subscribe()
    }

    fn kill(&self) -> bool {
        self.kill_count.fetch_add(1, Ordering::SeqCst);
        true
    }

    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        None
    }
}

#[tokio::test]
async fn reap_dead_session_replacement_wins_and_kills_dead_backend_descendants() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let sup = state.pty_supervisor().expect("pty supervisor");

    // 1. Replacement-wins: capturing a dead snapshot for incarnation 1, then replacing the
    // session with live incarnation 2 must refuse to reap incarnation 2 or kill its backend.
    let sid_race = SessionId("s_reap_replacement_wins".into());
    let backend1 = Arc::new(TestCountedPtyBackend::new());
    let input1 = Arc::new(TestControllableInput {
        alive: AtomicBool::new(false),
    });
    sup.bind_test_pty_backend(sid_race.clone(), backend1.clone(), input1);

    let dead_snap = sup
        .capture_dead_binding_snapshot_for_test(&sid_race)
        .expect("dead incarnation 1 must produce a snapshot");

    let backend2 = Arc::new(TestCountedPtyBackend::new());
    let input2 = Arc::new(TestControllableInput {
        alive: AtomicBool::new(true),
    });
    sup.bind_test_pty_backend(sid_race.clone(), backend2.clone(), input2);

    assert!(
        !sup.reap_dead_snapshot_for_test(&sid_race, &dead_snap),
        "stale dead snapshot must not retire a freshly bound replacement incarnation"
    );
    assert!(
        sup.transport().is_bound(&sid_race),
        "replacement binding must remain bound"
    );
    assert_eq!(
        backend2.kill_count.load(Ordering::SeqCst),
        0,
        "replacement backend must not be killed by stale reap"
    );
    assert_eq!(sup.memory_stats().0, 1);

    // 2. Dead-wrapper / surviving-owned-descendant: reaping an unreplaced dead binding must
    // remove the binding/backend AND explicitly call `backend.kill()` so surviving owned
    // descendants/mux-hosts are reaped rather than silently dropped.
    let sid_dead = SessionId("s_reap_dead_kills_backend".into());
    let dead_backend = Arc::new(TestCountedPtyBackend::new());
    let dead_input = Arc::new(TestControllableInput {
        alive: AtomicBool::new(false),
    });
    sup.bind_test_pty_backend(sid_dead.clone(), dead_backend.clone(), dead_input);

    assert!(
        sup.reap_dead_session_for_test(&sid_dead),
        "unreplaced dead incarnation must be reaped"
    );
    assert!(!sup.transport().is_bound(&sid_dead));
    assert_eq!(
        dead_backend.kill_count.load(Ordering::SeqCst),
        1,
        "dead backend must have kill() invoked during reap to clean surviving owned descendants"
    );
    assert!(
        sup.transport().is_bound(&sid_race),
        "reaping another session must leave live replacement untouched"
    );
}

#[test]
fn gateway_publisher_preserves_pinned_watermark_across_cap_churn_and_unpins_on_drop() {
    let publisher = GatewayStreamPublisher::new(64);
    let quiet = SessionId("s_quiet_pinned".into());
    let pin = publisher.pin_agent_update_watermark(&quiet.0);
    publisher.publish_agent_update(&quiet, 1, AgentUpdateKind::TurnEnd, json!({}));
    assert_eq!(publisher.latest_agent_update_id(&quiet.0), 1);

    // Churn well past the 1,024-session cap with strictly higher stream_event_ids.
    for i in 0..1_100 {
        let churn = SessionId(format!("s_churn_{i}"));
        publisher.publish_agent_update(&churn, (i + 100) as i64, AgentUpdateKind::Text, json!({}));
    }

    assert_eq!(
        publisher.latest_agent_update_id(&quiet.0),
        1,
        "pinned quiet session must retain its watermark floor across publisher cap churn"
    );

    // Once the observer drops its pin, the unpinned quiet entry becomes eligible for eviction.
    drop(pin);
    let extra = SessionId("s_churn_after_unpin".into());
    publisher.publish_agent_update(&extra, 5_000, AgentUpdateKind::Text, json!({}));
    assert_eq!(
        publisher.latest_agent_update_id(&quiet.0),
        0,
        "after unpinning, lowest-watermark quiet session should be evicted normally"
    );
}

#[cfg(windows)]
#[test]
fn windows_daemon_blocking_pool_serves_readiness_with_over_sixteen_idle_pipe_reads() {
    use std::collections::{HashMap, HashSet};
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    use nexus_store::{PluginDbEngine, PluginDbError, PluginDbPolicy, PluginStorageTier, SqlStatement};
    use tokio::io::AsyncReadExt;
    use tokio::process::{Child, ChildStdin, Command};

    struct ChildGuard {
        stdins: Vec<ChildStdin>,
        children: Vec<Child>,
    }

    impl ChildGuard {
        async fn reap_all(&mut self) {
            self.stdins.clear();
            for child in &mut self.children {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
            self.children.clear();
        }
    }

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            self.stdins.clear();
            for child in &mut self.children {
                let _ = child.start_kill();
            }
        }
    }

    fn run_select_1_under_silent_pipes(
        max_blocking_threads: usize,
        child_count: usize,
    ) -> Result<serde_json::Value, PluginDbError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(max_blocking_threads)
            .thread_keep_alive(Duration::from_secs(5))
            .enable_all()
            .build()
            .expect("build runtime");

        rt.block_on(async {
            let dir = tempfile::tempdir().expect("tempdir");
            let db_path = dir.path().join("nexus.db");
            let _store = Store::open(db_path.to_str().unwrap())
                .await
                .expect("open store");
            let engine = PluginDbEngine::open(&db_path).expect("open plugin db");
            let tok = engine
                .issue_credential(PluginDbPolicy {
                    plugin_id: "gateway".into(),
                    prefix: "gateway_".into(),
                    tier: PluginStorageTier::Privileged,
                    derived_read_tables: HashSet::new(),
                    derived_read_view_prefixes: HashMap::new(),
                    in_migration_hook: false,
                    budget_override: None,
                    read_deadline_ms: Some(250),
                })
                .expect("issue token");

            // Directly owned `sort.exe` blocks indefinitely reading piped stdin while writing
            // nothing to either stdout or stderr (no cmd shell, no redirects, no grandchildren).
            let expected_readers = child_count * 2;
            let started = Arc::new(AtomicUsize::new(0));
            let ended = Arc::new(AtomicUsize::new(0));
            let mut guard = ChildGuard {
                stdins: Vec::with_capacity(child_count),
                children: Vec::with_capacity(child_count),
            };
            let mut readers = Vec::with_capacity(expected_readers);

            for _ in 0..child_count {
                let mut child = Command::new("sort.exe")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .expect("spawn sort.exe");
                let stdin = child.stdin.take().expect("stdin");
                let mut out = child.stdout.take().expect("stdout");
                let mut err = child.stderr.take().expect("stderr");

                let s1 = started.clone();
                let e1 = ended.clone();
                readers.push(tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    s1.fetch_add(1, Ordering::Release);
                    let res = out.read(&mut buf).await;
                    e1.fetch_add(1, Ordering::Release);
                    res
                }));

                let s2 = started.clone();
                let e2 = ended.clone();
                readers.push(tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    s2.fetch_add(1, Ordering::Release);
                    let res = err.read(&mut buf).await;
                    e2.fetch_add(1, Ordering::Release);
                    res
                }));

                guard.stdins.push(stdin);
                guard.children.push(child);
            }

            // Wait until every reader task has been polled into its blocking read.
            let wait_deadline = Instant::now() + Duration::from_secs(5);
            while started.load(Ordering::Acquire) < expected_readers {
                assert!(
                    Instant::now() < wait_deadline,
                    "timed out waiting for {expected_readers} pipe readers to start"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                ended.load(Ordering::Acquire),
                0,
                "all {expected_readers} pipe reads must remain pending before SELECT 1"
            );

            let query_result = engine
                .plugin_query(&tok, SqlStatement::new("SELECT 1", vec![]), None)
                .await
                .map(|r| r.rows[0][0].clone());

            assert_eq!(
                ended.load(Ordering::Acquire),
                0,
                "all {expected_readers} pipe reads must remain pending after SELECT 1"
            );

            guard.reap_all().await;
            for reader in readers {
                let read_res = reader.await.expect("reader task joined");
                assert!(
                    matches!(read_res, Ok(0) | Err(_)),
                    "reaped child pipe must close cleanly, got {read_res:?}"
                );
            }

            query_result
        })
    }

    // 1. Reproduce starvation under the old 16-thread cap with 10 silent children (20 pipes).
    let starved = run_select_1_under_silent_pipes(16, 10);
    assert!(
        matches!(starved, Err(PluginDbError::Timeout(_))),
        "expected SELECT 1 to time out under 16-thread cap with 20 pending pipe reads, got {starved:?}"
    );

    // 2. Verify the exact same workload succeeds under the raised 128-thread Windows cap.
    let recovered = run_select_1_under_silent_pipes(128, 10)
        .expect("SELECT 1 must succeed under 128-thread cap with 20 pending pipe reads");
    assert_eq!(recovered, json!(1));
}

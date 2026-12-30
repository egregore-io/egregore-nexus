//! Integration tests verifying that slow or dying MCP providers never stall `tools/list`
//! and that a provider that exits during startup fails fast, captures stderr, and backs off.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus_mcp_hub::broker::StubBrokerClient;
use nexus_mcp_hub::browser_pool::{PlaywrightPoolConfig, SharedPlaywrightProvider};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::types::{
    CallerOrigin, HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest,
    ToolEffect, ToolSpec, VerifiedCaller, DEFAULT_TOOL_TIMEOUT_MS,
};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

struct FastProvider;

#[async_trait]
impl McpProvider for FastProvider {
    fn id(&self) -> &str {
        "fast_provider"
    }
    fn display_name(&self) -> &str {
        "Fast Provider"
    }
    fn kind(&self) -> ProviderKind {
        ProviderKind::Builtin
    }
    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        Ok(vec![ToolSpec {
            id: "ping".into(),
            provider_id: "fast_provider".into(),
            wire_name: "fast_provider__ping".into(),
            title: None,
            description: "fast ping".into(),
            input_schema: serde_json::json!({"type": "object"}),
            output_schema: None,
            effect: ToolEffect::Read,
            annotations: None,
            resource_scope: None,
            timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
        }])
    }
    async fn call_tool(&self, _req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        Err(HubError::Internal("unused".into()))
    }
}

struct HangingProvider;

#[async_trait]
impl McpProvider for HangingProvider {
    fn id(&self) -> &str {
        "hanging_provider"
    }
    fn display_name(&self) -> &str {
        "Hanging Provider"
    }
    fn kind(&self) -> ProviderKind {
        ProviderKind::Builtin
    }
    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(Vec::new())
    }
    async fn call_tool(&self, _req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        Err(HubError::Internal("unused".into()))
    }
}

fn test_hub() -> Arc<McpHub> {
    McpHub::with_components(
        "fixture",
        "fixture-admin",
        Arc::new(StubBrokerClient::new()),
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .unwrap()
}

fn test_caller() -> VerifiedCaller {
    VerifiedCaller {
        agent_id: "a_test".into(),
        session_id: "s_test".into(),
        incarnation_id: "inc_1".into(),
        name: "worker".into(),
        project: "default".into(),
        role: "agent".into(),
        origin: CallerOrigin::Local,
        node: "local".into(),
        client_key: None,
        sender_kind: "agent".into(),
        tier: "agent".into(),
        tier_version: 0,
        key_id: None,
    }
}

#[tokio::test]
async fn slow_provider_does_not_block_list_tools_for_caller() {
    let hub = test_hub();
    hub.register_provider(Arc::new(FastProvider)).unwrap();
    hub.register_provider(Arc::new(HangingProvider)).unwrap();

    let started = std::time::Instant::now();
    let tools = hub.list_tools_for_caller(&test_caller()).await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "list_tools_for_caller must not wait 30s for a hanging provider; took {elapsed:?}"
    );
    assert!(
        tools.iter().any(|t| t.wire_name == "fast_provider__ping"),
        "fast provider tools must still be returned: {tools:?}"
    );
}

#[tokio::test]
async fn dying_browser_provider_fails_fast_with_backoff_and_does_not_delay_tools_list() {
    let hub = test_hub();
    hub.register_provider(Arc::new(FastProvider)).unwrap();

    let mut cfg = PlaywrightPoolConfig::default_npx();
    cfg.id = "dying_browser".into();
    cfg.command = "/bin/sh".into();
    cfg.args = vec![
        "-c".into(),
        "echo 'ENOTEMPTY simulated install failure' >&2; exit 1".into(),
    ];
    cfg.startup_timeout_ms = 15_000;
    let dying = Arc::new(SharedPlaywrightProvider::new(cfg).unwrap());
    hub.register_provider(dying.clone()).unwrap();

    let caller = test_caller();

    // First call: dying provider fails fast (< 2s, not 15s) and fast_provider tools return.
    let t1 = std::time::Instant::now();
    let tools1 = hub.list_tools_for_caller(&caller).await;
    assert!(
        t1.elapsed() < Duration::from_millis(500),
        "dying external provider must not delay tools/list; took {:?}",
        t1.elapsed()
    );
    assert!(tools1.iter().any(|t| t.wire_name == "fast_provider__ping"));
    // Wait briefly for the deduplicated background warm-up to run the failing command once.
    for _ in 0..20 {
        if dying.spawn_count() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(dying.spawn_count(), 1);

    // Second call immediately after: backoff prevents respawning on every tools/list.
    let t2 = std::time::Instant::now();
    let tools2 = hub.list_tools_for_caller(&caller).await;
    assert!(t2.elapsed() < Duration::from_millis(500));
    assert!(tools2.iter().any(|t| t.wire_name == "fast_provider__ping"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        dying.spawn_count(),
        1,
        "failed provider must stay in backoff and not respawn on every tools/list"
    );
}

#[tokio::test]
async fn dying_provider_warning_is_spooled_for_nexus_logs() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join("logs");
    nexus_mcp_hub::logging::set_logs_dir(logs_dir.clone());
    nexus_mcp_hub::logging::init_global_logging();

    let mut cfg = PlaywrightPoolConfig::default_npx();
    cfg.id = "dying_browser_log_test".into();
    cfg.command = "/bin/sh".into();
    cfg.args = vec![
        "-c".into(),
        "echo 'ENOTEMPTY simulated install failure' >&2; exit 1".into(),
    ];
    cfg.startup_timeout_ms = 5_000;
    let dying = SharedPlaywrightProvider::new(cfg).unwrap();
    let _ = dying.list_tools().await;

    let spool = logs_dir.join("spool-mcp-hub.jsonl");
    let raw = std::fs::read_to_string(&spool)
        .expect("mcp-hub subscriber must write structured warnings to spool-mcp-hub.jsonl");
    let records: Vec<serde_json::Value> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("each spool line must be valid JSON"))
        .collect();
    let start_failed = records
        .iter()
        .find(|r| r.get("event").and_then(|v| v.as_str()) == Some("mcp_hub.provider.start_failed"))
        .expect("expected mcp_hub.provider.start_failed record in spool-mcp-hub.jsonl");
    assert_eq!(start_failed["v"], 1);
    assert_eq!(start_failed["component"], "mcp-hub");
    assert_eq!(start_failed["level"], "warn");
    let stderr_text = start_failed["data"]["stderr"]
        .as_str()
        .unwrap_or_default();
    assert!(
        stderr_text.contains("ENOTEMPTY simulated install failure"),
        "spooled warning must preserve child stderr: {start_failed}"
    );
}

#[test]
fn spool_logger_rotates_past_max_bytes_and_suppresses_stderr_by_default() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&logs_dir).unwrap();
    let spool = logs_dir.join("spool-mcp-hub.jsonl");
    let rotated = logs_dir.join("spool-mcp-hub.jsonl.old");
    // Seed a file just over the MAX_SPOOL_BYTES rotation threshold.
    std::fs::write(
        &spool,
        vec![b'x'; nexus_mcp_hub::logging::MAX_SPOOL_BYTES as usize + 64],
    )
    .unwrap();

    let sub = nexus_mcp_hub::logging::HubLogSubscriber::new(logs_dir.clone(), false);
    tracing::subscriber::with_default(sub, || {
        tracing::warn!(event = "mcp_hub.rotation_probe", "trigger rotation");
    });

    assert!(
        rotated.exists(),
        "oversized spool-mcp-hub.jsonl must rotate to spool-mcp-hub.jsonl.old"
    );
    let fresh = std::fs::read_to_string(&spool).expect("fresh rotated spool must exist");
    assert!(
        fresh.contains("mcp_hub.rotation_probe"),
        "new record must be written to fresh spool after rotation: {fresh}"
    );
    assert!(
        fresh.len() < 4096,
        "fresh spool must stay small after rotation, got {} bytes",
        fresh.len()
    );
}

struct ColdExternalProvider {
    id: String,
    delay: Duration,
    cache: std::sync::RwLock<Option<Vec<ToolSpec>>>,
    list_calls: std::sync::atomic::AtomicUsize,
}

impl ColdExternalProvider {
    fn new(id: &str, delay: Duration) -> Self {
        Self {
            id: id.into(),
            delay,
            cache: std::sync::RwLock::new(None),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl McpProvider for ColdExternalProvider {
    fn id(&self) -> &str {
        &self.id
    }
    fn display_name(&self) -> &str {
        "Cold External Provider"
    }
    fn kind(&self) -> ProviderKind {
        ProviderKind::ManagedStdio
    }
    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        self.cache.read().unwrap().clone()
    }
    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        self.list_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        let tools = vec![ToolSpec {
            id: "snap".into(),
            provider_id: self.id.clone(),
            wire_name: format!("{}__snap", self.id),
            title: None,
            description: "external snap".into(),
            input_schema: serde_json::json!({"type": "object"}),
            output_schema: None,
            effect: ToolEffect::Read,
            annotations: None,
            resource_scope: None,
            timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
        }];
        *self.cache.write().unwrap() = Some(tools.clone());
        Ok(tools)
    }
    async fn call_tool(&self, _req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        Err(HubError::Internal("unused".into()))
    }
}

#[tokio::test]
async fn cold_external_provider_never_delays_builtin_tools_and_warms_in_background() {
    let hub = test_hub();
    hub.register_provider(Arc::new(FastProvider)).unwrap();
    let ext = Arc::new(ColdExternalProvider::new(
        "cold_ext",
        Duration::from_millis(400),
    ));
    hub.register_provider(ext.clone()).unwrap();

    let caller = test_caller();
    let mcp_session_id = hub.sessions().create(&caller);
    let mut rx = hub.sessions().subscribe(&mcp_session_id, &caller).unwrap();
    let t1 = std::time::Instant::now();
    let tools1 = hub.list_tools_for_caller(&caller).await;
    assert!(
        t1.elapsed() < Duration::from_millis(150),
        "cold external provider must never delay built-in tools/list; took {:?}",
        t1.elapsed()
    );
    assert!(tools1.iter().any(|t| t.wire_name == "fast_provider__ping"));
    assert!(!tools1.iter().any(|t| t.wire_name == "cold_ext__snap"));

    // Concurrent second call while still warming must not duplicate the warm-up.
    let _ = hub.list_tools_for_caller(&caller).await;
    let note = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("active MCP session must receive tools/list_changed when cold provider finishes warming")
        .expect("broadcast channel must remain open");
    assert_eq!(
        note.get("method").and_then(|v| v.as_str()),
        Some("notifications/tools/list_changed"),
        "expected notifications/tools/list_changed notification, got {note}"
    );
    assert_eq!(
        ext.list_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "background warm-up must be deduplicated across concurrent callers"
    );

    // Once warm, subsequent tools/list returns both built-in and cached external tools immediately.
    let t2 = std::time::Instant::now();
    let tools2 = hub.list_tools_for_caller(&caller).await;
    assert!(t2.elapsed() < Duration::from_millis(150));
    assert!(tools2.iter().any(|t| t.wire_name == "fast_provider__ping"));
    assert!(tools2.iter().any(|t| t.wire_name == "cold_ext__snap"));
}

#[tokio::test]
async fn prewarm_external_providers_caches_tools_before_first_caller() {
    let hub = test_hub();
    hub.register_provider(Arc::new(FastProvider)).unwrap();
    let ext = Arc::new(ColdExternalProvider::new(
        "prewarm_ext",
        Duration::from_millis(150),
    ));
    hub.register_provider(ext.clone()).unwrap();

    hub.prewarm_external_providers();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let caller = test_caller();
    let started = std::time::Instant::now();
    let tools = hub.list_tools_for_caller(&caller).await;
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(tools.iter().any(|t| t.wire_name == "fast_provider__ping"));
    assert!(tools.iter().any(|t| t.wire_name == "prewarm_ext__snap"));
}

#[test]
fn finds_playwright_binary_in_npx_cache_without_running_npx() {
    let tmp = tempfile::tempdir().unwrap();
    let bin_dir = tmp
        .path()
        .join("9833c18b2d85bc59")
        .join("node_modules")
        .join(".bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let bin_name = if cfg!(windows) {
        "mcp-server-playwright.cmd"
    } else {
        "mcp-server-playwright"
    };
    let expected = bin_dir.join(bin_name);
    std::fs::write(&expected, "#!/bin/sh\n").unwrap();

    let found = nexus_mcp_hub::browser_pool::find_playwright_binary_in_npx_root(tmp.path())
        .expect("must discover cached playwright binary inside _npx cache");
    assert_eq!(found, expected);
}

#[test]
fn hub_log_spool_rotates_and_stays_bounded() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join("logs");
    let line = r#"{"v":1,"component":"mcp-hub","event":"test","summary":"bounded check"}"#;
    for _ in 0..20 {
        nexus_mcp_hub::logging::append_spool_line_bounded(&logs_dir, line, 256);
    }
    let current_len = std::fs::metadata(logs_dir.join("spool-mcp-hub.jsonl"))
        .unwrap()
        .len();
    assert!(
        current_len <= 256,
        "spool-mcp-hub.jsonl exceeded 256-byte cap: {current_len}"
    );
    assert!(
        logs_dir.join("spool-mcp-hub.jsonl.old").is_file(),
        "expected rotated spool-mcp-hub.jsonl.old when cap was exceeded"
    );
}

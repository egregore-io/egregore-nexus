//! Integration tests for `nexus mcp-hub` CLI lifecycle invariants:
//! - Slice 2E default live-broker startup (`brokerMode: "live"`, no `--allow-stub-broker` needed)
//! - Explicit `--allow-stub-broker` opt-in (`brokerMode: "stub"`)
//! - R9 singleton state lock + bind-before-publish (duplicate start on same bind OR same state
//!   with different bind leaves the running hub's `admin.token` and `hub.json` byte-identical)
//! - R4 `SIGTERM` graceful shutdown removes `hub.json` cleanly.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use nexus::cli::commands::mcp_hub::{BoundHubServer, McpHubRunArgs};
use nexus_mcp_hub::broker::BrokerMode;

#[tokio::test]
async fn default_run_starts_in_live_broker_mode_without_stub_flag() {
    let home = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let args = McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("test-node".into()),
        nexus_home: Some(home.path().to_path_buf()),
        state_dir: Some(dir.path().to_path_buf()),
        allow_stub_broker: false,
        no_playwright: true,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    let bound = BoundHubServer::prepare(&args)
        .await
        .expect("default run must start in live broker mode without --allow-stub-broker");
    assert_eq!(bound.hub.broker_mode(), BrokerMode::Live);
    let suppressed = bound.hub.suppressed_servers();
    assert!(suppressed.iter().any(|s| s == "nexus-bus"));
    assert!(suppressed.iter().any(|s| s == "nexus_bus"));

    let discovery: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&bound.discovery_path).unwrap()).unwrap();
    assert_eq!(discovery["brokerMode"], "live");
    assert_eq!(discovery["ready"], true);
}

#[tokio::test]
async fn allow_stub_broker_flag_selects_stub_broker_mode() {
    let home = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let args = McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("stub-node".into()),
        nexus_home: Some(home.path().to_path_buf()),
        state_dir: Some(dir.path().to_path_buf()),
        allow_stub_broker: true,
        no_playwright: true,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    let bound = BoundHubServer::prepare(&args)
        .await
        .expect("--allow-stub-broker must start in stub mode");
    assert_eq!(bound.hub.broker_mode(), BrokerMode::Stub);
    let discovery: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&bound.discovery_path).unwrap()).unwrap();
    assert_eq!(discovery["brokerMode"], "stub");
    assert_eq!(discovery["ready"], true);
}

#[tokio::test]
async fn duplicate_start_same_bind_and_same_state_leave_live_credentials_byte_identical() {
    let dir_live = tempfile::tempdir().unwrap();
    let dir_other = tempfile::tempdir().unwrap();

    let live_args = McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("live-node".into()),
        nexus_home: None,
        state_dir: Some(dir_live.path().to_path_buf()),
        allow_stub_broker: true,
        no_playwright: false,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    let live = BoundHubServer::prepare(&live_args).await.unwrap();
    let live_bind = live.local_addr.to_string();

    // Production CLI bootstrap registers the lazy shared Playwright provider automatically
    // without spawning any browser process at startup.
    let summaries = live.hub.provider_summaries().await;
    assert!(
        summaries.iter().any(|s| s.id == "playwright"),
        "expected production hub bootstrap to register shared playwright provider"
    );
    assert!(
        live.hub.suppressed_servers().iter().any(|s| s == "playwright"),
        "expected suppressed_servers to advertise playwright"
    );

    let orig_token_bytes = std::fs::read(&live.token_path).unwrap();
    let orig_hub_bytes = std::fs::read(&live.discovery_path).unwrap();
    let discovery: serde_json::Value = serde_json::from_slice(&orig_hub_bytes).unwrap();
    assert_eq!(discovery["brokerMode"], "stub");
    assert_eq!(discovery["ready"], true);
    assert_eq!(discovery["bindAddr"], live_bind);

    // Control 1: Duplicate start with SAME state_dir + SAME bind -> fails, live files byte-identical.
    let dup_same_both = McpHubRunArgs {
        bind: live_bind.clone(),
        node: Some("dup-node".into()),
        nexus_home: None,
        state_dir: Some(dir_live.path().to_path_buf()),
        allow_stub_broker: true,
        no_playwright: false,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    assert!(BoundHubServer::prepare(&dup_same_both).await.is_err());
    assert_eq!(std::fs::read(&live.token_path).unwrap(), orig_token_bytes);
    assert_eq!(std::fs::read(&live.discovery_path).unwrap(), orig_hub_bytes);

    // Control 2: Duplicate start with SAME state_dir + DIFFERENT bind -> blocked by hub.lock,
    // live files remain byte-identical.
    let dup_same_state = McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("dup-node-2".into()),
        nexus_home: None,
        state_dir: Some(dir_live.path().to_path_buf()),
        allow_stub_broker: true,
        no_playwright: false,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    assert!(BoundHubServer::prepare(&dup_same_state).await.is_err());
    assert_eq!(std::fs::read(&live.token_path).unwrap(), orig_token_bytes);
    assert_eq!(std::fs::read(&live.discovery_path).unwrap(), orig_hub_bytes);

    // Control 3: Duplicate start with DIFFERENT state_dir + SAME bind -> fails EADDRINUSE before
    // publishing anything into dir_other.
    let dup_same_bind = McpHubRunArgs {
        bind: live_bind,
        node: Some("dup-node-3".into()),
        nexus_home: None,
        state_dir: Some(dir_other.path().to_path_buf()),
        allow_stub_broker: true,
        no_playwright: false,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    assert!(BoundHubServer::prepare(&dup_same_bind).await.is_err());
    assert!(!dir_other.path().join("admin.token").exists());
    assert!(!dir_other.path().join("hub.json").exists());
    assert_eq!(std::fs::read(&live.token_path).unwrap(), orig_token_bytes);
    assert_eq!(std::fs::read(&live.discovery_path).unwrap(), orig_hub_bytes);
}

#[cfg(unix)]
#[test]
fn sigterm_triggers_graceful_shutdown_and_removes_hub_json() {
    let dir = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_nexus");
    let mut child = Command::new(bin)
        .args([
            "mcp-hub",
            "run",
            "--bind",
            "127.0.0.1:0",
            "--nexus-home",
            dir.path().to_str().unwrap(),
            "--state-dir",
            dir.path().to_str().unwrap(),
            "--no-playwright",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn nexus mcp-hub");

    let hub_json = dir.path().join("hub.json");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !hub_json.exists() && Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            panic!("nexus mcp-hub exited early before publishing hub.json: {status}");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(hub_json.exists(), "hub.json must be published after bind");
    let discovery: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&hub_json).unwrap()).unwrap();
    assert_eq!(discovery["brokerMode"], "live");

    // Send SIGTERM to the running hub process.
    let pid = child.id() as libc::pid_t;
    // SAFETY: sending SIGTERM to our own child process.
    let rc = unsafe { libc::kill(pid, libc::SIGTERM) };
    assert_eq!(rc, 0, "SIGTERM delivery failed");

    let exit_deadline = Instant::now() + Duration::from_secs(5);
    let exit_status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= exit_deadline {
            let _ = child.kill();
            panic!("nexus mcp-hub did not exit cleanly after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    assert!(
        exit_status.success(),
        "nexus mcp-hub must exit 0 on SIGTERM, got {exit_status}"
    );
    assert!(
        !hub_json.exists(),
        "hub.json must be removed during SIGTERM graceful shutdown"
    );
}

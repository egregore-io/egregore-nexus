//! T-913 production registration stays lazy and uses the canonical grant store.

use nexus_mcp_hub::chrome_pool::ChromePoolConfig;
use nexus_mcp_hub::{HubConfig, McpHub};

#[tokio::test]
async fn chrome_bootstrap_is_opt_in_and_suppresses_only_registered_aliases() {
    let ordinary = McpHub::from_config(&HubConfig::default()).unwrap();
    assert!(!ordinary
        .suppressed_servers()
        .iter()
        .any(|name| name.contains("chrome")));

    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("unexpected-provider-start");
    let mut chrome = ChromePoolConfig::default_npx();
    chrome.upstream.command = "python3".into();
    chrome.upstream.args = vec![
        "-c".into(),
        "import pathlib,sys; pathlib.Path(sys.argv[1]).write_text('started')".into(),
        marker.display().to_string(),
    ];
    let hub = McpHub::from_config(&HubConfig {
        chrome_devtools: Some(chrome),
        ..HubConfig::default()
    })
    .unwrap();
    let summaries = hub.provider_summaries().await;
    let summary = summaries
        .iter()
        .find(|provider| provider.id == "chrome_devtools")
        .unwrap();
    assert_eq!(summary.tool_count, 0);
    assert!(
        !marker.exists(),
        "registration and summaries must not start a provider"
    );
    for alias in ["chrome_devtools", "chrome-devtools", "chrome-devtools-mcp"] {
        assert!(hub.suppressed_servers().iter().any(|name| name == alias));
    }
    let grants = hub.grants_arc();
    assert!(std::ptr::eq(hub.grants(), grants.as_ref()));
    let sessions = hub.sessions_arc();
    assert!(std::ptr::eq(hub.sessions(), sessions.as_ref()));
}

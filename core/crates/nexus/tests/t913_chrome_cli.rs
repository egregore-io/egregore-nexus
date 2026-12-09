//! T-913 registration regression through the shipped CLI, without starting a browser.

use std::process::Command;

#[test]
fn shared_chrome_is_available_through_the_real_hub_command() {
    let home = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["mcp-hub", "run", "--help"])
        .env("NEXUS_HOME", home.path())
        .output()
        .unwrap();
    assert!(result.status.success(), "hub help must be side-effect free");
    let help = String::from_utf8(result.stdout).unwrap();
    assert!(
        help.contains("--chrome-devtools"),
        "T-913: the real Hub CLI must expose the reviewed shared Chrome provider"
    );
    assert!(home.path().read_dir().unwrap().next().is_none());
}

#[cfg(unix)]
#[path = "support/t913_chrome_native.rs"]
mod native;

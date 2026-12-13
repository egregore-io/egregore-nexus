//! Real CLI discovery must distinguish an absent separately installed proxy.
//! Synthetic files are not registration authority; no daemon or provider is used.

use std::process::Command;

fn assert_absent(package_on_disk: bool) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let nexus_home = home.join(".nexus");
    std::fs::create_dir(&home).unwrap();
    let package = root.path().join("node_modules/@egregore/nexus-proxy");
    if package_on_disk {
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("package.json"),
            r#"{"name":"@egregore/nexus-proxy","version":"0.0.0-test"}"#,
        )
        .unwrap();
    }
    let output = Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["plugin", "status", "egregore.proxy", "--json"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", &home)
        .env("NEXUS_HOME", &nexus_home)
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(!output.status.success(), "absent proxy must refuse");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.contains("proxy_not_installed"),
        "expected typed missing-plugin refusal, stdout={stdout:?}, stderr={stderr:?}"
    );
    let value: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(value["schemaVersion"], 1);
    assert_eq!(value["state"], "absent");
    assert_eq!(value["pluginId"], "egregore.proxy");
    assert_eq!(value["error"]["code"], "proxy_not_installed");
    assert!(value["error"]["message"]
        .as_str()
        .unwrap()
        .contains("@egregore/nexus-proxy"));
    assert!(
        !nexus_home.exists(),
        "read-only absence check must not create a store, install, or grant"
    );
    assert_eq!(std::fs::read_dir(&home).unwrap().count(), 0);
}

#[test]
fn absent_proxy_has_a_typed_real_binary_error_without_side_effects() {
    assert_absent(false);
}

#[test]
fn package_files_alone_do_not_authorize_or_activate_the_proxy() {
    assert_absent(true);
}

#[test]
fn an_existing_home_without_an_authenticated_daemon_is_unavailable_not_absent() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("nexus");
    std::fs::create_dir(&home).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["plugin", "status", "egregore.proxy", "--json"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root.path())
        .env("NEXUS_HOME", &home)
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["state"], "unavailable");
    assert_eq!(value["error"]["code"], "proxy_unavailable");
    assert_eq!(
        std::fs::read_dir(&home).unwrap().count(),
        0,
        "status must not create state or start services"
    );
}

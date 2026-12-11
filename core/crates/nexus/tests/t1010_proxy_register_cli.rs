//! Registration entry-point RED only. These cases use the real CLI, preserve ambient identity,
//! and never start a daemon or authorize an operator. No registry/CAS/setup success is claimed.

use std::io::{ErrorKind, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};

const SENTINEL: &str = "DO_NOT_ECHO_REGISTRATION_SENTINEL";

fn binary(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nexus"));
    // Deliberately inherit identity, PATH and agent markers. Only disposable data roots change;
    // nothing here manufactures an env-less operator or talks to the live Nexus home.
    command
        .env("HOME", root.join("home"))
        .env("NEXUS_HOME", root.join("nexus"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .current_dir(root);
    command
}

fn request(root: &Path) -> serde_json::Value {
    // Exact proposed SDK RegisterPlugin fields; no absent production Rust DTO is imported.
    serde_json::json!({
        "schemaVersion": 1,
        "kind": "plugin.register",
        "manifestPath": root.join("never-created-manifest.json"),
        "packageRoot": root.join("never-created-package"),
        "manifestSha256": "a".repeat(64),
        "grant": ["health", "model.proxy"],
        "expectedRegistryRevision": 0
    })
}

fn assert_validation_refusal(root: &Path, output: Output) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(1),
        "expected the registration validator, not clap's missing-entry error: {stderr}"
    );
    assert_eq!(stderr.trim(), "error: invalid registration request");
    assert!(
        output.stdout.is_empty(),
        "existing render::finish emits no error JSON"
    );
    assert!(!stderr.contains(SENTINEL));
    for name in [
        "home",
        "nexus",
        "config",
        "data",
        "state",
        "cache",
        "never-created-package",
        "never-created-manifest.json",
    ] {
        assert!(
            !root.join(name).exists(),
            "validation must precede setup/config/store effects: {name}"
        );
    }
}

fn file_refusal(root: &Path, bytes: &[u8]) {
    let path = root.join("request.json");
    std::fs::write(&path, bytes).unwrap();
    let output = binary(root)
        .args(["plugin", "register", "--request-file"])
        .arg(&path)
        .args(["--idempotency-key", "registration-entry-red", "--json"])
        .output()
        .unwrap();
    assert_validation_refusal(root, output);
    assert_eq!(
        std::fs::read(path).unwrap(),
        bytes,
        "input is never rewritten"
    );
}

#[test]
fn register_help_exposes_the_typed_request_and_idempotency_adapter_without_effects() {
    let root = tempfile::tempdir().unwrap();
    let output = binary(root.path())
        .args(["plugin", "register", "--help"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "register entry is missing: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let help = String::from_utf8(output.stdout).unwrap();
    for flag in ["--request-file", "--idempotency-key", "--json"] {
        assert!(help.contains(flag), "{flag}: {help}");
    }
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn malformed_request_file_refuses_before_identity_transport_or_setup() {
    let root = tempfile::tempdir().unwrap();
    file_refusal(root.path(), format!("{{ invalid {SENTINEL}").as_bytes());
}

#[test]
fn unknown_register_field_is_not_silently_accepted_or_echoed() {
    let root = tempfile::tempdir().unwrap();
    let mut value = request(root.path());
    value["unexpectedField"] = SENTINEL.into();
    file_refusal(root.path(), &serde_json::to_vec(&value).unwrap());
}

#[test]
fn unsupported_registration_version_refuses_without_opening_any_state() {
    let root = tempfile::tempdir().unwrap();
    let mut value = request(root.path());
    value["schemaVersion"] = 2.into();
    file_refusal(root.path(), &serde_json::to_vec(&value).unwrap());
}

#[test]
fn request_stdin_uses_the_same_closed_validator_and_never_echoes_input() {
    let root = tempfile::tempdir().unwrap();
    let mut value = request(root.path());
    value["unexpectedField"] = SENTINEL.into();
    let bytes = serde_json::to_vec(&value).unwrap();
    let mut child = binary(root.path())
        .args(["plugin", "register", "--request-file", "-", "--json"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if let Err(error) = child.stdin.take().unwrap().write_all(&bytes) {
        // Missing-command clap may exit before reading; that is classified by its actual exit
        // below, rather than misreported as a test-fixture broken pipe.
        assert_eq!(error.kind(), ErrorKind::BrokenPipe);
    }
    assert_validation_refusal(root.path(), child.wait_with_output().unwrap());
}

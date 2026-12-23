use std::time::Duration;

use nexus_common::acp_bundle::{
    check_native_command_with_timeout, validate_version, MANIFEST, VERSION_CHECK_TIMEOUT,
};

#[test]
fn declared_ranges_are_closed_below_and_open_above() {
    for (name, actual, low, high) in [
        ("codex", "codex-cli 0.174.0", "0.143.99", "1.0.0"),
        ("claude", "2.1.334 (Claude Code)", "2.1.204", "3.0.0"),
        ("agy", "1.5.14", "1.5.13", "2.0.0"),
        ("hermes", "Hermes Agent v0.17.0", "0.16.99", "1.0.0"),
    ] {
        let rules: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
        validate_version(name, rules[name]["min"].as_str().unwrap()).unwrap();
        validate_version(name, actual).unwrap();
        for bad in [
            low,
            high,
            "",
            "unknown",
            "1.2",
            "failed: see Node 2.5.1",
            "1.5.14-rc.1",
        ] {
            let err = validate_version(name, bad).unwrap_err();
            assert!(err.contains(name) && err.contains(high), "{err}");
        }
    }
}

#[test]
fn opencode_accepts_any_reported_version_without_static_pin() {
    let rules: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
    assert!(rules["opencode"].get("min").is_none());
    assert!(rules["opencode"].get("before").is_none());
    for ok in ["1.19.6", "opencode v2.6.7", "v2.6.7", "opencode v3.5.0"] {
        validate_version("opencode", ok).unwrap();
    }
    for bad in ["", "unknown", "1.2", "failed: see Node 2.5.1"] {
        let err = validate_version("opencode", bad).unwrap_err();
        assert!(err.contains("opencode"), "{err}");
    }
}

#[test]
fn version_check_timeout_is_twenty_seconds_and_timeout_allows_launch() {
    assert_eq!(VERSION_CHECK_TIMEOUT, Duration::from_secs(20));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        // Missing executable still fails closed on spawn.
        let missing = tokio::process::Command::new("nexus-nonexistent-cli-probe-binary");
        let err = check_native_command_with_timeout("claude", missing, Duration::from_millis(100))
            .await
            .expect_err("missing binary must fail closed");
        assert!(err.contains("cannot check claude CLI version"), "{err}");

        #[cfg(unix)]
        {
            // Timed-out probe means the binary was found but slow (e.g. cold AV scan):
            // treat as unknown version and allow launch instead of reporting missing/failed.
            let mut slow = tokio::process::Command::new("/bin/sh");
            slow.args(["-c", "sleep 2"]);
            check_native_command_with_timeout("claude", slow, Duration::from_millis(50))
                .await
                .expect("slow --version probe should be treated as unknown version, not missing");

            // Out-of-range version reported in time still fails closed.
            let mut bad_ver = tokio::process::Command::new("/bin/sh");
            bad_ver.args(["-c", "echo 0.0.1"]);
            let err = check_native_command_with_timeout("claude", bad_ver, Duration::from_secs(2))
                .await
                .expect_err("incompatible version must still fail closed");
            assert!(err.contains("is not supported"), "{err}");
        }
    });
}

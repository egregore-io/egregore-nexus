use nexus_common::acp_bundle::{validate_version, MANIFEST};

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

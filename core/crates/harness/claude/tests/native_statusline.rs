use nexus_contracts::telemetry::{
    NativeTelemetryUpdate, NativeTelemetryValue, TelemetryProvenance,
};
use nexus_harness_claude::native::statusline::decode;
use serde_json::{json, Value};

fn sample() -> Value {
    json!({"session_id":"root-a","prompt_id":"prompt-a",
        "context_window":{"context_window_size":200000,
            "used_percentage":21.5,"remaining_percentage":78.5,
            "total_input_tokens":43000,"total_output_tokens":999,
            "current_usage":{"input_tokens":1000,"output_tokens":999,
                "cache_creation_input_tokens":2000,"cache_read_input_tokens":40000}},
        "rate_limits":{"five_hour":{"used_percentage":0,"resets_at":1800000000},
            "seven_day":{"used_percentage":42.5,"resets_at":1800600000}}})
}

#[test]
fn copies_native_percent_and_derives_input_only_occupancy_not_cumulative_usage() {
    let result = decode(&sample(), "root-a", 123).unwrap();
    assert_eq!(result.prompt_id.as_deref(), Some("prompt-a"));
    assert_eq!(result.updates.len(), 2);
    let NativeTelemetryUpdate::Context {
        value: NativeTelemetryValue::Observed(context),
        ..
    } = &result.updates[0]
    else {
        panic!("context absent")
    };
    assert_eq!(context.metadata.observed_at.get(), 123);
    assert_eq!(context.used_tokens.as_ref().unwrap().value.get(), 43000);
    assert_eq!(
        context.used_tokens.as_ref().unwrap().provenance,
        TelemetryProvenance::Derived
    );
    assert_eq!(
        context.remaining_tokens.as_ref().unwrap().value.get(),
        157000
    );
    assert_eq!(
        context.remaining_percent.as_ref().unwrap().value.get(),
        78.5
    );
    assert_eq!(
        context.remaining_percent.as_ref().unwrap().provenance,
        TelemetryProvenance::Native
    );
    assert!(context.model.is_none());
    assert!(result
        .updates
        .iter()
        .all(|u| !matches!(u, NativeTelemetryUpdate::Usage { .. })));
}

#[test]
fn null_usage_after_compaction_clears_occupancy_without_inventing_zero() {
    let mut raw = sample();
    raw["context_window"]["current_usage"] = Value::Null;
    raw["context_window"]["used_percentage"] = Value::Null;
    raw["context_window"]["remaining_percentage"] = Value::Null;
    let result = decode(&raw, "root-a", 123).unwrap();
    let NativeTelemetryUpdate::Context {
        value: NativeTelemetryValue::Observed(context),
        ..
    } = &result.updates[0]
    else {
        panic!("capacity absent")
    };
    assert_eq!(
        context
            .effective_capacity_tokens
            .as_ref()
            .unwrap()
            .value
            .get(),
        200000
    );
    assert!(context.used_tokens.is_none());
    assert!(context.remaining_tokens.is_none());
    assert!(context.remaining_percent.is_none());
}

#[test]
fn quota_keeps_native_zero_fraction_reset_units_and_unknown_account() {
    let result = decode(&sample(), "root-a", 123).unwrap();
    let NativeTelemetryUpdate::Quota {
        value: NativeTelemetryValue::Observed(quota),
        ..
    } = &result.updates[1]
    else {
        panic!("quota absent")
    };
    assert!(quota.account_id.is_none());
    assert_eq!(quota.provider_id.as_str(), "claude");
    assert_eq!(quota.windows[0].used_percent.unwrap().get(), 0.0);
    assert_eq!(quota.windows[0].resets_at.unwrap().get(), 1800000000000);
    assert_eq!(quota.windows[0].window_seconds.unwrap().get(), 18000);
    assert_eq!(quota.windows[1].used_percent.unwrap().get(), 42.5);
    assert!(quota.windows.iter().all(|w| w.remaining_percent.is_none()));
}

#[test]
fn missing_categories_are_explicit_unknown_and_foreign_identity_is_rejected() {
    let raw = json!({"session_id":"root-a"});
    let result = decode(&raw, "root-a", 0).unwrap();
    assert!(matches!(
        result.updates[0],
        NativeTelemetryUpdate::Context {
            value: NativeTelemetryValue::Unknown,
            ..
        }
    ));
    assert!(matches!(
        result.updates[1],
        NativeTelemetryUpdate::Quota {
            value: NativeTelemetryValue::Unknown,
            ..
        }
    ));
    assert!(decode(&sample(), "root-b", 123).is_none());
    assert!(decode(&json!({"session_id":""}), "", 123).is_none());
    assert!(decode(&sample(), "root-a", i64::MAX).is_none());
    let mut raw = sample();
    raw["prompt_id"] = json!(42);
    assert!(decode(&raw, "root-a", 123).is_none());
}

#[test]
fn overage_keeps_raw_occupancy_and_native_percent_without_negative_remaining() {
    let mut raw = sample();
    raw["context_window"]["current_usage"]["input_tokens"] = json!(210000);
    raw["context_window"]["used_percentage"] = json!(126);
    raw["context_window"]["remaining_percentage"] = json!(0);
    let result = decode(&raw, "root-a", 123).unwrap();
    let NativeTelemetryUpdate::Context {
        value: NativeTelemetryValue::Observed(context),
        ..
    } = &result.updates[0]
    else {
        panic!("overage absent")
    };
    assert_eq!(context.used_tokens.as_ref().unwrap().value.get(), 252000);
    assert_eq!(context.used_percent.as_ref().unwrap().value.get(), 126.0);
    assert!(context.remaining_tokens.is_none());
}

#[test]
fn invalid_numbers_invalidate_only_the_affected_category() {
    for bad in [json!(-1), json!("100"), json!(9007199254740992u64)] {
        let mut raw = sample();
        raw["context_window"]["current_usage"]["input_tokens"] = bad;
        let result = decode(&raw, "root-a", 123).unwrap();
        assert!(matches!(
            result.updates[0],
            NativeTelemetryUpdate::Context {
                value: NativeTelemetryValue::Invalid,
                ..
            }
        ));
        assert!(matches!(
            result.updates[1],
            NativeTelemetryUpdate::Quota {
                value: NativeTelemetryValue::Observed(_),
                ..
            }
        ));
    }
    let mut raw = sample();
    raw["rate_limits"]["five_hour"]["resets_at"] = json!(i64::MAX);
    let result = decode(&raw, "root-a", 123).unwrap();
    assert!(matches!(
        result.updates[0],
        NativeTelemetryUpdate::Context {
            value: NativeTelemetryValue::Observed(_),
            ..
        }
    ));
    assert!(matches!(
        result.updates[1],
        NativeTelemetryUpdate::Quota {
            value: NativeTelemetryValue::Invalid,
            ..
        }
    ));
}

#[test]
fn capture_is_bounded_allowlisted_and_preserves_native_capture_time() {
    use nexus_harness_claude::native::statusline_capture::{
        capture, read_snapshot, MAX_STATUSLINE_BYTES,
    };
    let dir = temp_dir("capture");
    let path = dir.join("snapshot.json");
    assert!(read_snapshot(&path).unwrap().is_none());
    let mut raw = sample();
    raw["conversation"] = json!("must not be persisted");
    raw["context_window"]["unexpected_secret"] = json!("must not be persisted either");
    raw["rate_limits"]["five_hour"]["extra"] = json!("private");
    capture(serde_json::to_vec(&raw).unwrap().as_slice(), &path, 123).unwrap();
    let snapshot = read_snapshot(&path).unwrap().unwrap();
    assert_eq!(snapshot.observed_at, 123);
    assert!(snapshot.payload.get("conversation").is_none());
    assert!(snapshot.payload["context_window"]
        .get("unexpected_secret")
        .is_none());
    assert!(snapshot.payload["rate_limits"]["five_hour"]
        .get("extra")
        .is_none());
    assert_eq!(
        decode(&snapshot.payload, "root-a", snapshot.observed_at),
        decode(&raw, "root-a", 123)
    );
    let prior = std::fs::read(&path).unwrap();
    assert!(capture(vec![b' '; MAX_STATUSLINE_BYTES + 1].as_slice(), &path, 124).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), prior);
    assert!(capture(b"{broken".as_slice(), &path, 124).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), prior);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn snapshot_reader_rejects_partial_or_oversized_data_without_freshening() {
    use nexus_harness_claude::native::statusline_capture::{read_snapshot, MAX_STATUSLINE_BYTES};
    let dir = temp_dir("read");
    let path = dir.join("snapshot.json");
    for raw in [
        b"{".to_vec(),
        vec![b' '; MAX_STATUSLINE_BYTES + 1],
        serde_json::to_vec(&json!({"observedAt":i64::MAX,"payload":sample()})).unwrap(),
    ] {
        std::fs::write(&path, raw).unwrap();
        assert!(read_snapshot(&path).is_err());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn temp_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-statusline-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn claude_profile_advertises_statusline_context_and_quota() {
    use nexus_contracts::ModelEvidenceCapability;
    use nexus_harness_claude::native::model_reporting::profile;
    use nexus_harness_claude::native::statusline::SOURCE;

    let prof = profile();
    let telemetry = prof.telemetry().expect("telemetry profile");
    assert_eq!(
        telemetry.context().capability(),
        ModelEvidenceCapability::Supported
    );
    assert_eq!(
        telemetry.context().source().map(|s| s.as_str()),
        Some(SOURCE)
    );
    assert_eq!(
        telemetry.quota().capability(),
        ModelEvidenceCapability::Supported
    );
    assert_eq!(telemetry.quota().source().map(|s| s.as_str()), Some(SOURCE));
}

#[cfg(unix)]
#[test]
fn statusline_hook_command_captures_allowlisted_snapshot_and_chains_user_footer() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    use nexus_contracts::SessionId;
    use nexus_harness_claude::native::bridge::{
        discover_user_statusline_command, launch_settings_with_identity_and_statusline,
        ClaudeNativeBridgePaths,
    };
    use nexus_harness_claude::native::statusline_capture::read_snapshot;

    let dir = temp_dir("hook-cmd");
    let cwd = dir.join("work");
    let home = dir.join("home");
    std::fs::create_dir_all(cwd.join(".claude")).unwrap();
    std::fs::create_dir_all(home.join(".claude")).unwrap();

    // Precedence: .claude/settings.local.json > .claude/settings.json > ~/.claude/settings.json.
    std::fs::write(
        home.join(".claude").join("settings.json"),
        serde_json::to_vec(&json!({
            "statusLine": {"type": "command", "command": "printf 'home-footer'"}
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        discover_user_statusline_command(Some(&cwd), None, Some(&home)).as_deref(),
        Some("printf 'home-footer'")
    );
    std::fs::write(
        cwd.join(".claude").join("settings.json"),
        serde_json::to_vec(&json!({
            "statusLine": {"type": "command", "command": "printf 'project-footer'"}
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        discover_user_statusline_command(Some(&cwd), None, Some(&home)).as_deref(),
        Some("printf 'project-footer'")
    );
    std::fs::write(
        cwd.join(".claude").join("settings.local.json"),
        serde_json::to_vec(&json!({
            "statusLine": {"type": "command", "command": "cat >/dev/null; printf 'local-footer'"}
        }))
        .unwrap(),
    )
    .unwrap();
    let chain = discover_user_statusline_command(Some(&cwd), None, Some(&home))
        .expect("local settings statusLine must take precedence");
    assert_eq!(chain, "cat >/dev/null; printf 'local-footer'");

    let paths = ClaudeNativeBridgePaths::new(&dir, &SessionId("s_sl".into()));
    let settings = launch_settings_with_identity_and_statusline(
        &paths,
        "agent-sl",
        "default",
        "/usr/local/bin/nexus",
        "ck_1",
        "claude",
        Some(&chain),
    );
    assert_eq!(settings["statusLine"]["type"], "command");
    let cmd = settings["statusLine"]["command"]
        .as_str()
        .expect("statusLine command");

    // Self-recursion guard: never chain a Nexus capture command back into itself.
    std::fs::write(
        cwd.join(".claude").join("settings.local.json"),
        serde_json::to_vec(&json!({
            "statusLine": {"type": "command", "command": cmd}
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        discover_user_statusline_command(Some(&cwd), None, Some(&home)).as_deref(),
        Some("printf 'project-footer'")
    );

    // Execute the generated command with a real payload + secret fields.
    let mut raw = sample();
    raw["secret"] = json!("must-drop");
    raw["context_window"]["private_note"] = json!("drop-too");
    let mut child = Command::new("/usr/bin/env")
        .args(["sh", "-lc", cmd])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&raw).unwrap())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "local-footer",
        "chained user statusLine stdout must be preserved verbatim"
    );

    let snapshot = read_snapshot(&paths.statusline_path)
        .unwrap()
        .expect("statusline.json must be captured");
    assert!(snapshot.payload.get("secret").is_none());
    assert!(snapshot.payload["context_window"]
        .get("private_note")
        .is_none());
    assert_eq!(
        decode(&snapshot.payload, "root-a", snapshot.observed_at),
        decode(&raw, "root-a", snapshot.observed_at)
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn statusline_hook_command_streams_oversized_input_boundedly_without_clobbering_snapshot() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    use nexus_contracts::SessionId;
    use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;
    use nexus_harness_claude::native::hooks::statusline_command;

    let dir = temp_dir("hook-cmd-oversized");
    let paths = ClaudeNativeBridgePaths::new(&dir, &SessionId("s-oversized".into()));
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();

    // Seed an existing valid snapshot; oversized input must leave it untouched.
    let prior = br#"{"observedAt":1700000000000,"payload":{"session_id":"prior-root"}}"#;
    std::fs::write(&paths.statusline_path, prior).unwrap();

    // Stream 128 KiB (> 64 KiB cap) in fixed 4 KiB chunks so neither the test nor the wrapper
    // materializes an unbounded buffer.
    let total_bytes: usize = 128 * 1024;
    let stream_oversized = move |mut stdin: std::process::ChildStdin| {
        let prefix = br#"{"session_id":"oversized-root","pad":""#;
        let suffix = br#""}"#;
        let _ = stdin.write_all(prefix);
        let mut remaining = total_bytes - prefix.len() - suffix.len();
        let chunk = [b'x'; 4096];
        while remaining > 0 {
            let n = remaining.min(chunk.len());
            if stdin.write_all(&chunk[..n]).is_err() {
                break;
            }
            remaining -= n;
        }
        let _ = stdin.write_all(suffix);
    };

    // Case 1: chained footer consumes the entire stream; full byte count must arrive.
    let cmd = statusline_command(&paths.bridge_dir, Some("wc -c"));
    let mut child = Command::new("/usr/bin/env")
        .args(["sh", "-lc", &cmd])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || stream_oversized(stdin));
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        total_bytes.to_string(),
        "chained footer must receive full streamed stdin without unbounded wrapper buffering"
    );
    assert_eq!(
        std::fs::read(&paths.statusline_path).unwrap(),
        prior,
        "oversized input must not overwrite existing statusline.json"
    );
    let leftovers: Vec<_> = std::fs::read_dir(&paths.bridge_dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with(".statusline-"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "oversized capture must leave no temp files: {leftovers:?}"
    );

    // Case 2: chained footer exits immediately without reading stdin (BrokenPipeError path).
    let early_cmd = statusline_command(&paths.bridge_dir, Some("printf 'early-footer'"));
    let mut child = Command::new("/usr/bin/env")
        .args(["sh", "-lc", &early_cmd])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || stream_oversized(stdin));
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stdout), "early-footer");
    assert_eq!(std::fs::read(&paths.statusline_path).unwrap(), prior);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn statusline_captures_and_decodes_model_id_and_effort_level_allowlisted() {
    use nexus_harness_claude::native::statusline_capture::{capture, read_snapshot};

    let dir = temp_dir("model-effort");
    let path = dir.join("snapshot.json");
    let mut raw = sample();
    raw["model"] = json!({
        "id": "claude-opus-4-6",
        "display_name": "Opus 4.6",
        "secret_internal": "must-drop"
    });
    raw["effort"] = json!({
        "level": "xhigh",
        "private_hint": "drop-too"
    });
    capture(serde_json::to_vec(&raw).unwrap().as_slice(), &path, 555).unwrap();
    let snapshot = read_snapshot(&path).unwrap().unwrap();
    assert_eq!(snapshot.payload["model"]["id"], "claude-opus-4-6");
    assert_eq!(snapshot.payload["model"]["display_name"], "Opus 4.6");
    assert!(snapshot.payload["model"].get("secret_internal").is_none());
    assert_eq!(snapshot.payload["effort"]["level"], "xhigh");
    assert!(snapshot.payload["effort"].get("private_hint").is_none());

    let decoded = decode(&snapshot.payload, "root-a", 555).unwrap();
    let model = decoded.model.expect("model must be decoded");
    assert_eq!(model.model_id, "claude-opus-4-6");
    assert_eq!(model.display_name.as_deref(), Some("Opus 4.6"));
    assert_eq!(model.effort.as_deref(), Some("xhigh"));
    assert_eq!(decoded.effort.as_deref(), Some("xhigh"));

    // Snapshot with model but no effort reports effort = None (no stale effort carried).
    let mut no_effort = sample();
    no_effort["model"] = json!({"id": "claude-haiku-4-5-20251001", "display_name": "Haiku 4.5"});
    capture(
        serde_json::to_vec(&no_effort).unwrap().as_slice(),
        &path,
        556,
    )
    .unwrap();
    let snapshot2 = read_snapshot(&path).unwrap().unwrap();
    let decoded2 = decode(&snapshot2.payload, "root-a", 556).unwrap();
    assert_eq!(
        decoded2.model.as_ref().unwrap().model_id,
        "claude-haiku-4-5-20251001"
    );
    assert!(decoded2.model.as_ref().unwrap().effort.is_none());
    assert!(decoded2.effort.is_none());

    std::fs::remove_dir_all(dir).unwrap();
}

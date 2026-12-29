use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_harness_claude::headed::{
    build_revive_tail, effort_flag_from_tail, model_flag_from_tail,
};
use nexus_harness_claude::native::model_catalog::{
    command_surface, discover_with_timeout, ClaudeProbeContext, CommandSurface, EffortAvailability,
    ModelCatalog, SlashCommandStep, SOURCE,
};
use nexus_harness_claude::native::model_switch::{SwitchControl, AWAITING_NATIVE, QUEUED};
use nexus_harness_claude::native::transcript::parse_hook_record;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn allow() -> Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync> {
    Arc::new(|| Ok(()))
}

fn switch_params(model_id: &str, effort: Option<&str>) -> QueuedModelSwitchParams {
    let mut v = json!({"sessionId": "s_test", "modelId": model_id});
    if let Some(effort) = effort {
        v["effort"] = json!(effort);
    }
    serde_json::from_value(v).unwrap()
}

fn sample_initialize_ndjson() -> String {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": "1",
            "response": {
                "models": [
                    {
                        "value": "default",
                        "displayName": "Default (recommended)",
                        "description": "Opus 4.6 · Most capable for complex work",
                        "resolvedModel": "claude-opus-4-6",
                        "supportsEffort": true,
                        "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]
                    },
                    {
                        "value": "opus",
                        "displayName": "Opus 4.6",
                        "description": "Most capable model",
                        "resolvedModel": "claude-opus-4-6",
                        "supportsEffort": true,
                        "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]
                    },
                    {
                        "value": "sonnet",
                        "displayName": "Sonnet 4.6",
                        "resolvedModel": "claude-sonnet-4-6",
                        "supportsEffort": true,
                        "supportedEffortLevels": ["low", "medium", "high"]
                    },
                    {
                        "value": "haiku",
                        "displayName": "Haiku 4.5",
                        "resolvedModel": "claude-haiku-4-5-20251001",
                        "supportsEffort": false
                    },
                    {
                        "value": "claude-custom-v2",
                        "displayName": "Custom Model v2",
                        "supportsEffort": true,
                        "supportedEffortLevels": []
                    }
                ]
            }
        }
    })
    .to_string()
}

#[test]
fn parses_initialize_models_effort_availability_and_choice_id_tie_breaking() {
    let catalog = ModelCatalog::parse_initialize_stream(&sample_initialize_ndjson()).unwrap();
    assert_eq!(catalog.effort_availability, EffortAvailability::Available);
    assert!(catalog.effort_reason.is_none());

    let encoded = catalog.json();
    assert_eq!(encoded["source"], SOURCE);
    assert_eq!(encoded["effortAvailability"], "available");
    assert_eq!(encoded["globalDefaultRisk"], true);

    let default_opt = catalog.find("default").unwrap();
    assert!(default_opt.alias);
    assert_eq!(
        default_opt.resolved_model_id.as_deref(),
        Some("claude-opus-4-6")
    );
    assert_eq!(
        default_opt.efforts,
        vec!["low", "medium", "high", "xhigh", "max"]
    );
    assert_eq!(
        default_opt.effort_availability,
        EffortAvailability::Available
    );

    let haiku = catalog.find("haiku").unwrap();
    assert!(haiku.efforts.is_empty());
    assert_eq!(haiku.effort_availability, EffortAvailability::Unsupported);

    let custom = catalog.find("claude-custom-v2").unwrap();
    assert!(!custom.alias);
    assert!(custom.efforts.is_empty());
    assert_eq!(custom.effort_availability, EffortAvailability::Unavailable);

    // choiceId tie-breaking:
    // 1. Exact modelId match
    assert_eq!(
        catalog
            .resolve_choice_id("claude-custom-v2", None)
            .as_deref(),
        Some("claude-custom-v2")
    );
    // 2. Non-"default" resolvedModelId match preferred over "default"
    assert_eq!(
        catalog
            .resolve_choice_id("claude-opus-4-6", None)
            .as_deref(),
        Some("opus")
    );
    // 3. Explicit confirmed choice preserved when still matching
    assert_eq!(
        catalog
            .resolve_choice_id("claude-opus-4-6", Some("default"))
            .as_deref(),
        Some("default")
    );
    // 4. Stale explicit choice ignored when live model changed manually
    assert_eq!(
        catalog
            .resolve_choice_id("claude-haiku-4-5-20251001", Some("default"))
            .as_deref(),
        Some("haiku")
    );

    // 5. "default" fallback when only "default" resolves to the active model
    let default_only = ModelCatalog::parse_initialize_stream(
        &json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "1",
                "response": {
                    "models": [{
                        "value": "default",
                        "displayName": "Default",
                        "resolvedModel": "claude-only-default"
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        default_only.effort_availability,
        EffortAvailability::Unavailable
    );
    assert_eq!(
        default_only.effort_reason.as_deref(),
        Some("native_effort_metadata_unavailable")
    );
    assert_eq!(
        default_only
            .resolve_choice_id("claude-only-default", None)
            .as_deref(),
        Some("default")
    );
}

#[test]
fn parse_initialize_stream_ignores_verbose_lines_and_marks_unavailable_effort_levels_at_catalog_level(
) {
    // Leading/trailing verbose, system, non-JSON, and non-matching request_id lines must be ignored.
    let verbose_stream = format!(
        "verbose diagnostic preamble\n{}\n{}\n{}\n{}\n",
        json!({"type": "system", "subtype": "init", "session_id": "probe-init"}),
        json!({"type": "control_response", "response": {"subtype": "success", "request_id": "99", "response": {"models": []}}}),
        sample_initialize_ndjson(),
        json!({"type": "system", "subtype": "status", "message": "trailing verbose output"}),
    );
    let mixed = ModelCatalog::parse_initialize_stream(&verbose_stream).unwrap();
    assert_eq!(mixed.options.len(), 5);
    assert_eq!(mixed.effort_availability, EffortAvailability::Available);
    assert!(mixed.effort_reason.is_none());
    assert_eq!(
        mixed.find("haiku").unwrap().effort_availability,
        EffortAvailability::Unsupported
    );
    assert_eq!(
        mixed.find("claude-custom-v2").unwrap().effort_availability,
        EffortAvailability::Unavailable
    );

    // Zero concrete-effort options with at least one unavailable option -> catalog effortAvailability
    // must be unavailable with an explicit reason, while retaining per-option distinctions and no
    // invented effort levels.
    let unavailable_levels = ModelCatalog::parse_initialize_stream(
        &json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "1",
                "response": {
                    "models": [
                        {
                            "value": "claude-omitted",
                            "displayName": "Omitted Effort Levels",
                            "supportsEffort": true
                        },
                        {
                            "value": "claude-empty",
                            "displayName": "Empty Effort Levels",
                            "supportsEffort": true,
                            "supportedEffortLevels": []
                        },
                        {
                            "value": "haiku",
                            "displayName": "Haiku 4.5",
                            "supportsEffort": false
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        unavailable_levels.effort_availability,
        EffortAvailability::Unavailable
    );
    assert_eq!(
        unavailable_levels.effort_reason.as_deref(),
        Some("native_effort_levels_unavailable")
    );
    let omitted = unavailable_levels.find("claude-omitted").unwrap();
    assert!(omitted.efforts.is_empty());
    assert_eq!(omitted.effort_availability, EffortAvailability::Unavailable);
    let empty = unavailable_levels.find("claude-empty").unwrap();
    assert!(empty.efforts.is_empty());
    assert_eq!(empty.effort_availability, EffortAvailability::Unavailable);
    let haiku = unavailable_levels.find("haiku").unwrap();
    assert!(haiku.efforts.is_empty());
    assert_eq!(haiku.effort_availability, EffortAvailability::Unsupported);
    let encoded = unavailable_levels.json();
    assert_eq!(encoded["effortAvailability"], "unavailable");
    assert_eq!(encoded["effortReason"], "native_effort_levels_unavailable");

    // All options explicitly unsupported (none unavailable) -> catalog metadata is complete.
    let all_unsupported = ModelCatalog::parse_initialize_stream(
        &json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "1",
                "response": {
                    "models": [
                        {
                            "value": "haiku",
                            "displayName": "Haiku 4.5",
                            "supportsEffort": false
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        all_unsupported.effort_availability,
        EffortAvailability::Available
    );
    assert!(all_unsupported.effort_reason.is_none());
    let haiku_only = all_unsupported.find("haiku").unwrap();
    assert!(haiku_only.efforts.is_empty());
    assert_eq!(
        haiku_only.effort_availability,
        EffortAvailability::Unsupported
    );
}

#[test]
fn parse_initialize_stream_fails_closed_on_empty_error_or_malformed_payloads() {
    for bad in [
        String::new(),
        "not json".into(),
        json!({"type":"control_response","response":{"subtype":"error","request_id":"1","error":"denied"}}).to_string(),
        json!({"type":"control_response","response":{"subtype":"success","request_id":"1","response":{"models":[]}}}).to_string(),
        json!({"type":"control_response","response":{"subtype":"success","request_id":"2","response":{"models":[{"value":"opus","displayName":"Opus"}]}}}).to_string(),
        json!({"type":"control_response","response":{"subtype":"success","request_id":"1","response":{"models":[{"value":"opus","displayName":"Opus"},{"value":"opus","displayName":"Dup"}]}}}).to_string(),
        json!({"type":"control_response","response":{"subtype":"success","request_id":"1","response":{"models":[{"value":"opus\n/exit","displayName":"Bad"}]}}}).to_string(),
    ] {
        assert!(
            ModelCatalog::parse_initialize_stream(&bad).is_none(),
            "must fail closed for payload: {bad}"
        );
    }
}

#[test]
fn switch_control_supports_effort_only_combined_and_warm_cache_effort_dialog() {
    let catalog = ModelCatalog::parse_initialize_stream(&sample_initialize_ndjson()).unwrap();

    // 1. Validation against discovered catalog: rejects unoffered model and unoffered effort.
    let mut c = SwitchControl::default();
    let err = c
        .queue(
            "root".into(),
            switch_params("haiku", Some("high")),
            &catalog,
            None,
            None,
            1,
            None,
            allow(),
        )
        .unwrap_err();
    assert_eq!(err.message, "effort_not_offered");
    assert_eq!(c.json()["rejected"]["reason"], "effort_not_offered");
    assert_eq!(c.json()["rejected"]["effort"], "high");

    let err = c
        .queue(
            "root".into(),
            switch_params("not-in-catalog", None),
            &catalog,
            None,
            None,
            1,
            None,
            allow(),
        )
        .unwrap_err();
    assert_eq!(err.message, "model_not_offered");

    // 2. Effort-only optimization: active model already matches opus (via resolvedModelId) -> skips /model!
    assert!(c
        .queue(
            "root".into(),
            switch_params("opus", Some("xhigh")),
            &catalog,
            Some("claude-opus-4-6"),
            Some("opus"),
            2,
            None,
            allow(),
        )
        .unwrap());
    assert_eq!(c.queued_command().as_deref(), Some("/effort xhigh"));
    c.manual();
    c.staged();
    c.sent_once(3);
    c.record_submission_key_seq(Some(7));
    assert_eq!(
        c.confirmation_command("root"),
        Some(("/effort xhigh".into(), 7))
    );
    // Stale or mismatched statusline sample must not confirm.
    assert!(!c.observe_statusline("root", Some("claude-opus-4-6"), Some("low"), i64::MAX));
    assert!(!c.observe_statusline("root", Some("claude-opus-4-6"), Some("xhigh"), 1));
    assert!(c.observe_statusline("root", Some("claude-opus-4-6"), Some("xhigh"), i64::MAX));
    assert_eq!(c.json()["confirmed"]["modelId"], "claude-opus-4-6");
    assert_eq!(c.json()["confirmed"]["requestedModelId"], "opus");
    assert_eq!(c.json()["confirmed"]["effort"], "xhigh");
    assert_eq!(c.json()["confirmed"]["source"], "claude.statusline");
    assert!(!c.blocks_prompt());

    // 3. Combined model + effort switch: active model differs -> /model sonnet -> confirm -> /effort medium -> confirm.
    let mut combined = SwitchControl::default();
    assert!(combined
        .queue(
            "root".into(),
            switch_params("sonnet", Some("medium")),
            &catalog,
            Some("claude-opus-4-6"),
            Some("opus"),
            10,
            None,
            allow(),
        )
        .unwrap());
    assert_eq!(combined.queued_command().as_deref(), Some("/model sonnet"));
    combined.manual();
    combined.staged();
    combined.sent_once(11);
    assert_eq!(combined.reason(), Some(AWAITING_NATIVE));
    combined.observe_hook(&parse_hook_record(
        &json!({
            "event": "PostModelSwitch",
            "payload": {
                "hook_event_name": "PostModelSwitch",
                "session_id": "root",
                "source": "command",
                "requested_model": "sonnet",
                "to_model": "claude-sonnet-4-6"
            }
        }),
        12,
    ));
    // Step 1 confirmed -> must NOT be fully confirmed yet, must queue Step 2 (/effort medium).
    assert!(combined.json()["confirmed"].is_null());
    assert_eq!(combined.reason(), Some(QUEUED));
    assert_eq!(combined.queued_command().as_deref(), Some("/effort medium"));
    assert!(!combined.sent());
    combined.manual();
    combined.staged();
    combined.sent_once(13);
    assert!(combined.observe_effort_command_output(
        "root",
        "Set effort level to medium.",
        Some(i64::MAX),
        None,
    ));
    assert_eq!(combined.json()["confirmed"]["modelId"], "claude-sonnet-4-6");
    assert_eq!(combined.json()["confirmed"]["requestedModelId"], "sonnet");
    assert_eq!(combined.json()["confirmed"]["effort"], "medium");
    assert_eq!(
        combined.json()["confirmed"]["source"],
        "claude.transcript.local_command"
    );
    assert!(!combined.blocks_prompt());

    // 4. Warm-cache confirmation dialog matching for both model (with hints) and effort.
    let effort_dialog = concat!(
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Change effort level?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current effort level. Switching to xhigh\n",
        "  means the full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to xhigh\n",
        "    2. No, go back\n\n",
        "  Enter to confirm · Esc to cancel\n",
    );
    assert_eq!(command_surface(effort_dialog), CommandSurface::Confirmation);
    let mut written = Vec::new();
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching(effort_dialog, "/effort xhigh", |b| {
            written.extend_from_slice(b);
            Ok(())
        }),
        Ok(true)
    );
    assert_eq!(written, b"\r");
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching(effort_dialog, "/effort low", |_| {
            panic!("mismatched effort must not confirm")
        }),
        Ok(false)
    );
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching(effort_dialog, "/model opus", |_| {
            panic!("model command must not confirm effort dialog")
        }),
        Ok(false)
    );

    let default_model_dialog = concat!(
        "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n",
        "  Switch model?\n",
        "  Your next response will be slower and use more tokens\n\n",
        "  This conversation is cached for the current model. Switching to Opus 4.6\n",
        "  means the full history gets re-read.\n\n",
        "  ❯ 1. Yes, switch to Opus 4.6\n",
        "    2. No, go back\n\n",
        "  Enter to confirm · Esc to cancel\n",
    );
    let hints = catalog.find("default").unwrap().confirmation_hints();
    let mut model_written = Vec::new();
    assert_eq!(
        SlashCommandStep::Confirm.write_if_matching_with_hints(
            default_model_dialog,
            "/model default",
            &hints,
            |b| {
                model_written.extend_from_slice(b);
                Ok(())
            },
        ),
        Ok(true)
    );
    assert_eq!(model_written, b"\r");
}

#[test]
fn headed_claude_launch_and_revive_model_effort_flag_helpers() {
    let tail = vec![
        "--model".into(),
        "sonnet".into(),
        "--effort=medium".into(),
        "--model=claude-opus-4-6".into(),
        "--effort".into(),
        "xhigh".into(),
    ];
    assert_eq!(
        model_flag_from_tail(&tail).as_deref(),
        Some("claude-opus-4-6")
    );
    assert_eq!(effort_flag_from_tail(&tail).as_deref(), Some("xhigh"));
    assert_eq!(
        build_revive_tail("sid-123", Some("claude-opus-4-6"), Some("xhigh")),
        vec![
            "--resume",
            "sid-123",
            "--model",
            "claude-opus-4-6",
            "--effort",
            "xhigh"
        ]
    );
    assert_eq!(
        build_revive_tail("sid-123", None, None),
        vec!["--resume", "sid-123"]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn discovers_catalog_from_fake_claude_cli_and_reaps_process_group_on_timeout_and_abort() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "nexus-claude-catalog-probe-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    struct ScopedEnv(Vec<(String, Option<std::ffi::OsString>)>);
    impl ScopedEnv {
        fn set(pairs: &[(&str, &str)]) -> Self {
            let mut saved = Vec::with_capacity(pairs.len());
            for (k, v) in pairs {
                saved.push(((*k).to_owned(), std::env::var_os(k)));
                std::env::set_var(k, v);
            }
            Self(saved)
        }
    }
    impl Drop for ScopedEnv {
        fn drop(&mut self) {
            for (k, prev) in self.0.drain(..).rev() {
                match prev {
                    Some(v) => std::env::set_var(&k, v),
                    None => std::env::remove_var(&k),
                }
            }
        }
    }

    // 1. Happy path + R1/R2 isolation: strict fake claude enforces --verbose and hook-disable
    // --settings, emits a leading verbose system/init line before control_response, and dumps its
    // full child environment to prove ambient + ctx NEXUS_* identity vars are scrubbed while
    // account/config/PATH stay intact.
    let args_log = dir.join("args.txt");
    let stdin_log = dir.join("stdin.txt");
    let env_log = dir.join("env.txt");
    let fake_ok = dir.join("fake-claude-ok");
    let response_json = sample_initialize_ndjson();
    let script = r#"#!/usr/bin/env sh
printf '%s\n' "$@" > '__ARGS_LOG__'
env > '__ENV_LOG__'
has_print=0
has_verbose=0
has_no_persist=0
has_disable_slash=0
has_strict_mcp=0
has_bare=0
in_fmt=""
out_fmt=""
settings_val=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --print) has_print=1 ;;
    --verbose) has_verbose=1 ;;
    --input-format)
      if [ "$#" -gt 1 ]; then shift; in_fmt="$1"; fi
      ;;
    --output-format)
      if [ "$#" -gt 1 ]; then shift; out_fmt="$1"; fi
      ;;
    --no-session-persistence) has_no_persist=1 ;;
    --disable-slash-commands) has_disable_slash=1 ;;
    --strict-mcp-config) has_strict_mcp=1 ;;
    --settings)
      if [ "$#" -gt 1 ]; then shift; settings_val="$1"; fi
      ;;
    --bare) has_bare=1 ;;
  esac
  shift
done
if [ "$has_print" -eq 1 ] && [ "$out_fmt" = "stream-json" ] && [ "$has_verbose" -ne 1 ]; then
  echo 'Error: When using --print, --output-format=stream-json requires --verbose' >&2
  exit 1
fi
if [ "$has_bare" -eq 1 ]; then
  echo 'Error: --bare must not be passed for catalog discovery' >&2
  exit 1
fi
if [ "$in_fmt" != "stream-json" ] || [ "$out_fmt" != "stream-json" ] || [ "$has_no_persist" -ne 1 ] || [ "$has_disable_slash" -ne 1 ] || [ "$has_strict_mcp" -ne 1 ] || [ "$settings_val" != '{"disableAllHooks":true}' ]; then
  echo 'Error: missing required probe flags or hook-disable settings' >&2
  exit 1
fi
IFS= read -r line
printf '%s\n' "$line" > '__STDIN_LOG__'
printf '%s\n' '{"type":"system","subtype":"init","session_id":"probe-init"}'
printf '%s\n' '__RESP_JSON__'
sleep 30
"#
    .replace(
        "__ARGS_LOG__",
        &args_log.to_string_lossy().replace('\'', "'\"'\"'"),
    )
    .replace(
        "__ENV_LOG__",
        &env_log.to_string_lossy().replace('\'', "'\"'\"'"),
    )
    .replace(
        "__STDIN_LOG__",
        &stdin_log.to_string_lossy().replace('\'', "'\"'\"'"),
    )
    .replace("__RESP_JSON__", &response_json.replace('\'', "'\"'\"'"));
    std::fs::write(&fake_ok, script).unwrap();
    std::fs::set_permissions(&fake_ok, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ambient = ScopedEnv::set(&[
        ("NEXUS_AMBIENT_PROBE_SESSION_ID", "ambient-session-scrubbed"),
        ("NEXUS_AMBIENT_PROBE_TOKEN", "ambient-token-scrubbed"),
        ("CLAUDE_CODE_EFFORT_LEVEL", "ambient-effort-scrubbed"),
        ("CLAUDE_CODE_SESSION_ID", "ambient-claude-sid-scrubbed"),
        (
            "CLAUDE_PROBE_AMBIENT_ACCOUNT_ENV",
            "ambient-account-preserved",
        ),
    ]);
    let config_dir = dir.join("claude-config");
    let config_dir_str = config_dir.to_string_lossy().into_owned();
    let custom_path = format!(
        "{}:{}",
        dir.display(),
        std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into())
    );
    let ctx = ClaudeProbeContext {
        cwd: Some(dir.clone()),
        env: vec![
            (
                "NEXUS_CLAUDE_BIN".into(),
                fake_ok.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SESSION_ID".into(), "s_live_must_not_leak".into()),
            ("NEXUS_AGENT_ID".into(), "a_live_must_not_leak".into()),
            ("NEXUS_CLIENT_KEY".into(), "ck_live_must_not_leak".into()),
            ("NEXUS_TOKEN".into(), "tok_live_must_not_leak".into()),
            ("nexus_lower_identity".into(), "lower_must_not_leak".into()),
            (
                "CLAUDE_CODE_EFFORT_LEVEL".into(),
                "should_be_stripped".into(),
            ),
            ("CLAUDE_CODE_SESSION_ID".into(), "sid_must_not_leak".into()),
            ("CLAUDE_CONFIG_DIR".into(), config_dir_str.clone()),
            ("ANTHROPIC_API_KEY".into(), "sk-ant-probe-preserved".into()),
            ("PATH".into(), custom_path.clone()),
        ],
    };
    let catalog = discover_with_timeout(&ctx, Duration::from_secs(5))
        .await
        .expect("fake claude initialize probe must succeed");
    drop(ambient);

    assert_eq!(catalog.options.len(), 5);
    assert_eq!(catalog.effort_availability, EffortAvailability::Available);
    let recorded_args = std::fs::read_to_string(&args_log).unwrap();
    let args: Vec<&str> = recorded_args.lines().collect();
    for expected in [
        "--print",
        "--verbose",
        "--input-format",
        "--output-format",
        "stream-json",
        "--no-session-persistence",
        "--disable-slash-commands",
        "--strict-mcp-config",
        "--settings",
    ] {
        assert!(
            args.contains(&expected),
            "missing flag {expected} in {recorded_args}"
        );
    }
    assert!(
        args.windows(2)
            .any(|pair| pair == ["--settings", r#"{"disableAllHooks":true}"#]),
        "missing --settings hook-disable overlay in {recorded_args}"
    );
    assert!(
        !args.contains(&"--bare"),
        "must not pass --bare so user account/org entitlements apply"
    );

    let recorded_env = std::fs::read_to_string(&env_log).unwrap();
    let mut child_env = std::collections::HashMap::new();
    for line in recorded_env.lines() {
        if let Some((k, v)) = line.split_once('=') {
            assert!(
                !k.as_bytes()
                    .get(..6)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"NEXUS_")),
                "probe child must not inherit or receive NEXUS_* var {k}"
            );
            assert!(
                !k.eq_ignore_ascii_case("CLAUDE_CODE_EFFORT_LEVEL"),
                "probe child must not receive CLAUDE_CODE_EFFORT_LEVEL"
            );
            assert!(
                !k.eq_ignore_ascii_case("CLAUDE_CODE_SESSION_ID"),
                "probe child must not receive CLAUDE_CODE_SESSION_ID"
            );
            child_env.insert(k.to_owned(), v.to_owned());
        }
    }
    assert_eq!(
        child_env.get("CLAUDE_CONFIG_DIR").map(String::as_str),
        Some(config_dir_str.as_str())
    );
    assert_eq!(
        child_env.get("ANTHROPIC_API_KEY").map(String::as_str),
        Some("sk-ant-probe-preserved")
    );
    assert_eq!(
        child_env
            .get("CLAUDE_PROBE_AMBIENT_ACCOUNT_ENV")
            .map(String::as_str),
        Some("ambient-account-preserved")
    );
    assert_eq!(
        child_env.get("PATH").map(String::as_str),
        Some(custom_path.as_str())
    );

    let req: serde_json::Value =
        serde_json::from_str(std::fs::read_to_string(&stdin_log).unwrap().trim()).unwrap();
    assert_eq!(req["type"], "control_request");
    assert_eq!(req["request"]["subtype"], "initialize");

    // 1b. Missing-flag negatives against the SAME strict fake claude fixture: omitting --verbose
    // or hook-disable --settings must be rejected and yield no catalog.
    let missing_verbose = tokio::process::Command::new(&fake_ok)
        .args([
            "--print",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--strict-mcp-config",
            "--settings",
            r#"{"disableAllHooks":true}"#,
        ])
        .output()
        .await
        .unwrap();
    assert!(!missing_verbose.status.success());
    let missing_verbose_stderr = String::from_utf8_lossy(&missing_verbose.stderr);
    assert!(
        missing_verbose_stderr
            .contains("Error: When using --print, --output-format=stream-json requires --verbose"),
        "unexpected stderr: {missing_verbose_stderr}"
    );
    assert!(
        ModelCatalog::parse_initialize_stream(&String::from_utf8_lossy(&missing_verbose.stdout))
            .is_none()
    );

    let missing_settings = tokio::process::Command::new(&fake_ok)
        .args([
            "--print",
            "--verbose",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--strict-mcp-config",
        ])
        .output()
        .await
        .unwrap();
    assert!(!missing_settings.status.success());
    assert!(
        ModelCatalog::parse_initialize_stream(&String::from_utf8_lossy(&missing_settings.stdout))
            .is_none()
    );

    let fake_reject = dir.join("fake-claude-reject");
    std::fs::write(
        &fake_reject,
        "#!/usr/bin/env sh\necho 'Error: When using --print, --output-format=stream-json requires --verbose' >&2\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_reject, std::fs::Permissions::from_mode(0o755)).unwrap();
    let reject_ctx = ClaudeProbeContext {
        cwd: Some(dir.clone()),
        env: vec![(
            "NEXUS_CLAUDE_BIN".into(),
            fake_reject.to_string_lossy().into_owned(),
        )],
    };
    assert!(
        discover_with_timeout(&reject_ctx, Duration::from_secs(2))
            .await
            .is_none(),
        "rejected CLI invocation must fail closed with None"
    );

    // 2. Timeout path: spawns a grandchild in the same process group and hangs -> must fail closed & kill group.
    let grandchild_pid_file = dir.join("grandchild.pid");
    let fake_hang = dir.join("fake-claude-hang");
    std::fs::write(
        &fake_hang,
        format!(
            "#!/usr/bin/env sh\n\
             sleep 60 &\n\
             echo $! > '{}'\n\
             wait\n",
            grandchild_pid_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_hang, std::fs::Permissions::from_mode(0o755)).unwrap();
    let hang_ctx = ClaudeProbeContext {
        cwd: Some(dir.clone()),
        env: vec![(
            "NEXUS_CLAUDE_BIN".into(),
            fake_hang.to_string_lossy().into_owned(),
        )],
    };
    assert!(
        discover_with_timeout(&hang_ctx, Duration::from_millis(250))
            .await
            .is_none(),
        "hanging probe must fail closed with None"
    );
    if let Ok(raw_pid) = std::fs::read_to_string(&grandchild_pid_file) {
        if let Ok(pid) = raw_pid.trim().parse::<libc::pid_t>() {
            let mut dead = false;
            for _ in 0..40 {
                if unsafe { libc::kill(pid, 0) } != 0 {
                    dead = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                dead,
                "grandchild pid {pid} must be killed with the probe process group on timeout"
            );
        }
    }

    // 3. Future cancellation / abort path: aborting discover() must still kill the process group.
    let abort_pid_file = dir.join("abort-grandchild.pid");
    let fake_abort = dir.join("fake-claude-abort");
    std::fs::write(
        &fake_abort,
        format!(
            "#!/usr/bin/env sh\n\
             sleep 60 &\n\
             echo $! > '{}'\n\
             wait\n",
            abort_pid_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_abort, std::fs::Permissions::from_mode(0o755)).unwrap();
    let abort_ctx = ClaudeProbeContext {
        cwd: Some(dir.clone()),
        env: vec![(
            "NEXUS_CLAUDE_BIN".into(),
            fake_abort.to_string_lossy().into_owned(),
        )],
    };
    let handle =
        tokio::spawn(
            async move { discover_with_timeout(&abort_ctx, Duration::from_secs(10)).await },
        );
    for _ in 0..40 {
        if abort_pid_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    handle.abort();
    let _ = handle.await;
    if let Ok(raw_pid) = std::fs::read_to_string(&abort_pid_file) {
        if let Ok(pid) = raw_pid.trim().parse::<libc::pid_t>() {
            let mut dead = false;
            for _ in 0..40 {
                if unsafe { libc::kill(pid, 0) } != 0 {
                    dead = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                dead,
                "grandchild pid {pid} must be killed when discover() future is aborted"
            );
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
}

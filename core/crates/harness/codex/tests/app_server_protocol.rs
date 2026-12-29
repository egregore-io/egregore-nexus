use nexus_harness_codex::app_server::protocol::{
    initialize_params, method, thread_archive_params, thread_compact_params, thread_id_of,
    thread_launch_config_digest, thread_loaded_list_params, thread_read_saved_params,
    thread_resume_params, thread_resume_params_for, thread_start_params, thread_start_params_for,
    thread_unarchive_params, turn_interrupt_params, turn_start_params, turn_steer_params,
    ThreadLaunchConfig,
};
use nexus_harness_codex::CodexPolicy;

#[test]
fn saved_thread_read_requests_history_without_setup_or_permission_overrides() {
    assert_eq!(method::THREAD_READ, "thread/read");
    assert_eq!(
        thread_read_saved_params("saved-thread"),
        serde_json::json!({
            "threadId":"saved-thread", "includeTurns":true
        })
    );
}

#[test]
fn thread_resume_params_can_include_cwd_override() {
    let params = thread_resume_params("abc-123", Some("/repo"));

    assert_eq!(params["threadId"], "abc-123");
    assert_eq!(params["cwd"], "/repo");
    assert_autonomous(&params);
}

#[test]
fn turn_start_params_matches_schema_shape() {
    let params = turn_start_params("t1", "hello");

    assert_eq!(params["threadId"], "t1");
    assert_eq!(params["input"][0]["type"], "text");
    assert_eq!(params["input"][0]["text"], "hello");
}

#[test]
fn turn_steer_params_matches_schema_shape() {
    let params = turn_steer_params("t1", "focus tests", "turn-42");

    assert_eq!(params["threadId"], "t1");
    assert_eq!(params["input"][0]["type"], "text");
    assert_eq!(params["input"][0]["text"], "focus tests");
    assert_eq!(params["expectedTurnId"], "turn-42");
}

#[test]
fn thread_id_extracted_from_delta_notification() {
    let notification = serde_json::json!({"threadId":"t9","turnId":"u1","itemId":"i1","delta":"x"});

    assert_eq!(
        thread_id_of(method::AGENT_MESSAGE_DELTA, &notification).as_deref(),
        Some("t9")
    );
}

/// T-473: an autonomous launch (no explicit user policy) keeps today's never-ask overrides.
fn assert_autonomous(params: &serde_json::Value) {
    assert_eq!(params["approvalPolicy"], "never", "{params}");
    assert_eq!(params["sandbox"], "danger-full-access", "{params}");
}

#[test]
fn unconfigured_launch_keeps_todays_never_ask_policy() {
    let params = thread_start_params(None);

    assert!(params.is_object());
    assert_autonomous(&params);
    assert_eq!(
        thread_start_params_for(None, CodexPolicy::Autonomous),
        params
    );
    assert_autonomous(&thread_resume_params_for(
        "t",
        None,
        CodexPolicy::Autonomous,
    ));
}

#[test]
fn config_owned_policy_sends_no_override_on_start_or_resume() {
    let owned = CodexPolicy::UserOwned {
        approval: None,
        sandbox: None,
        granular: None,
    };
    for params in [
        thread_start_params_for(Some("/repo"), owned),
        thread_resume_params_for("abc-123", Some("/repo"), owned),
    ] {
        assert!(params.get("approvalPolicy").is_none(), "{params}");
        assert!(params.get("sandbox").is_none(), "{params}");
        assert_eq!(params["cwd"], "/repo");
    }
}

#[test]
fn launch_owned_policy_values_reach_the_bridge_thread_unchanged() {
    let owned = CodexPolicy::UserOwned {
        approval: Some("on-request"),
        sandbox: Some("read-only"),
        granular: None,
    };
    for params in [
        thread_start_params_for(None, owned),
        thread_resume_params_for("abc-123", None, owned),
    ] {
        assert_eq!(params["approvalPolicy"], "on-request", "{params}");
        assert_eq!(params["sandbox"], "read-only", "{params}");
    }
}

#[test]
fn thread_start_params_can_include_cwd() {
    let params = thread_start_params(Some("/repo"));

    assert_eq!(params["cwd"], "/repo");
    assert_autonomous(&params);
}

#[test]
fn thread_resume_params_has_thread_id() {
    let params = thread_resume_params("abc-123", None);

    assert_eq!(params["threadId"], "abc-123");
    assert_autonomous(&params);
}

#[test]
fn thread_compact_params_has_thread_id() {
    let params = thread_compact_params("abc-compact");

    assert_eq!(params["threadId"], "abc-compact");
}

#[test]
fn turn_interrupt_params_has_both_ids() {
    let params = turn_interrupt_params("t1", "turn-42");

    assert_eq!(params["threadId"], "t1");
    assert_eq!(params["turnId"], "turn-42");
}

#[test]
fn initialize_params_has_client_info() {
    let params = initialize_params("nexus-bridge");

    assert_eq!(params["clientInfo"]["name"], "nexus-bridge");
}

#[test]
fn thread_id_of_returns_none_for_missing_field() {
    let notification = serde_json::json!({"delta": "x"});

    assert_eq!(
        thread_id_of(method::AGENT_MESSAGE_DELTA, &notification),
        None
    );
}

#[test]
fn turn_failed_maps_to_error_notification() {
    assert_eq!(method::TURN_FAILED, "error");
}

#[test]
fn method_constants_match_schema() {
    assert_eq!(method::INITIALIZE, "initialize");
    assert_eq!(method::THREAD_START, "thread/start");
    assert_eq!(method::THREAD_RESUME, "thread/resume");
    assert_eq!(method::THREAD_LOADED_LIST, "thread/loaded/list");
    assert_eq!(method::THREAD_ARCHIVE, "thread/archive");
    assert_eq!(method::THREAD_UNARCHIVE, "thread/unarchive");
    assert_eq!(method::THREAD_COMPACT_START, "thread/compact/start");
    assert_eq!(method::TURN_START, "turn/start");
    assert_eq!(method::TURN_STEER, "turn/steer");
    assert_eq!(method::TURN_INTERRUPT, "turn/interrupt");
    assert_eq!(method::INITIALIZED, "initialized");
    assert_eq!(method::THREAD_STARTED, "thread/started");
    assert_eq!(method::TURN_STARTED, "turn/started");
    assert_eq!(method::TURN_COMPLETED, "turn/completed");
    assert_eq!(method::ITEM_STARTED, "item/started");
    assert_eq!(method::ITEM_COMPLETED, "item/completed");
    assert_eq!(method::AGENT_MESSAGE_DELTA, "item/agentMessage/delta");
    assert_eq!(method::REASONING_TEXT_DELTA, "item/reasoning/textDelta");
    assert_eq!(method::PLAN_DELTA, "item/plan/delta");
    assert_eq!(
        method::COMMAND_OUTPUT_DELTA,
        "item/commandExecution/outputDelta"
    );
    assert_eq!(method::TOKEN_USAGE_UPDATED, "thread/tokenUsage/updated");
    assert_eq!(
        method::CMD_REQUEST_APPROVAL,
        "item/commandExecution/requestApproval"
    );
    assert_eq!(
        method::FILE_REQUEST_APPROVAL,
        "item/fileChange/requestApproval"
    );
    assert_eq!(
        method::PERMISSIONS_REQUEST_APPROVAL,
        "item/permissions/requestApproval"
    );
    assert_eq!(
        method::TOOL_REQUEST_USER_INPUT,
        "item/tool/requestUserInput"
    );
}

#[test]
fn thread_start_and_resume_params_with_config_carry_per_thread_overrides() {
    let mut cfg = serde_json::Map::new();
    cfg.insert(
        "shell_environment_policy".into(),
        serde_json::json!({ "set": { "NEXUS_NAME": "alpha", "NEXUS_CLIENT_KEY": "ck_a" } }),
    );
    let launch = nexus_harness_codex::ThreadLaunchConfig {
        model: Some("gpt-5-codex".into()),
        developer_instructions: Some("Nexus identity: You are alpha (session s_a).".into()),
        config: Some(cfg),
    };

    let start = nexus_harness_codex::app_server::thread_start_params_with_config(
        Some("/tmp/ws-a"),
        nexus_harness_codex::CodexPolicy::Autonomous,
        &launch,
    );
    assert_eq!(start["cwd"], "/tmp/ws-a");
    assert_eq!(start["model"], "gpt-5-codex");
    assert_eq!(start["approvalPolicy"], "never");
    assert_eq!(start["sandbox"], "danger-full-access");
    assert_eq!(
        start["developerInstructions"],
        "Nexus identity: You are alpha (session s_a)."
    );
    assert_eq!(
        start["config"]["shell_environment_policy"]["set"]["NEXUS_CLIENT_KEY"],
        "ck_a"
    );

    let resume = nexus_harness_codex::app_server::thread_resume_params_with_config(
        "tid-123",
        Some("/tmp/ws-a"),
        nexus_harness_codex::CodexPolicy::UserOwned {
            approval: Some("on-request"),
            sandbox: Some("workspace-write"),
            granular: None,
        },
        &launch,
    );
    assert_eq!(resume["threadId"], "tid-123");
    assert_eq!(resume["cwd"], "/tmp/ws-a");
    assert_eq!(resume["model"], "gpt-5-codex");
    assert_eq!(resume["approvalPolicy"], "on-request");
    assert_eq!(resume["sandbox"], "workspace-write");
    assert_eq!(
        resume["developerInstructions"],
        "Nexus identity: You are alpha (session s_a)."
    );
    assert_eq!(
        resume["config"]["shell_environment_policy"]["set"]["NEXUS_NAME"],
        "alpha"
    );
}

#[test]
fn thread_loaded_list_archive_and_unarchive_params_match_schema() {
    assert_eq!(thread_loaded_list_params(None), serde_json::json!({}));
    assert_eq!(
        thread_loaded_list_params(Some("cur-1")),
        serde_json::json!({ "cursor": "cur-1" })
    );
    assert_eq!(
        thread_archive_params("tid-1"),
        serde_json::json!({ "threadId": "tid-1" })
    );
    assert_eq!(
        thread_unarchive_params("tid-1"),
        serde_json::json!({ "threadId": "tid-1" })
    );
}

#[test]
fn thread_launch_config_digest_is_deterministic_and_sensitive_to_pid_and_config() {
    let make_launch = |key: &str| {
        let mut cfg = serde_json::Map::new();
        cfg.insert(
            "shell_environment_policy".into(),
            serde_json::json!({
                "inherit": "all",
                "set": {
                    "NEXUS_NAME": "alpha",
                    "NEXUS_CLIENT_KEY": key,
                }
            }),
        );
        ThreadLaunchConfig {
            model: Some("gpt-5-codex".into()),
            developer_instructions: None,
            config: Some(cfg),
        }
    };

    let d1 =
        thread_launch_config_digest(1001, "tid-1", CodexPolicy::Autonomous, &make_launch("ck_a"));
    let d1_repeat =
        thread_launch_config_digest(1001, "tid-1", CodexPolicy::Autonomous, &make_launch("ck_a"));
    let d_other_pid =
        thread_launch_config_digest(1002, "tid-1", CodexPolicy::Autonomous, &make_launch("ck_a"));
    let d_other_key =
        thread_launch_config_digest(1001, "tid-1", CodexPolicy::Autonomous, &make_launch("ck_b"));

    assert_eq!(d1, d1_repeat);
    assert_eq!(d1.len(), 64, "expected sha256 hex digest");
    assert!(!d1.contains("ck_a"), "digest must never leak raw key");
    assert_ne!(d1, d_other_pid, "digest must bind to app-server pid");
    assert_ne!(
        d1, d_other_key,
        "digest must change when launch config rotates"
    );
}

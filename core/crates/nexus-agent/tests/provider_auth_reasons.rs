use agent_client_protocol::Error;
use nexus_agent::adapter::engine::{
    scrub_harness_stderr_line, AcpEngine, HarnessCommand, LaunchCtx,
};
use nexus_agent::adapter::provider_limit::{
    classify_acp_prompt_error_with_context, classify_clear_auth_reason, ClearAuthReason,
};
use nexus_agent::adapter::AdapterInjectError;
use nexus_contracts::HarnessId;
use serde_json::json;

#[test]
fn scrub_harness_stderr_line_redacts_keys_tokens_and_vendor_ids() {
    let raw = r#"timestamp=2026-12-23T13:48:53.362Z level=ERROR run=6394741c message="Failed to drain Session" key="opencode-console:[\"https://opencode.ai/console\",\"credential:cred_2a3247ac2001AwSTvNNC07lqB6\",null]" cause="AI.Error.Authentication: This API key has expired. Manage your API keys at https://opencode.ai/console/wrk_01K5ZY7FWM4TNTA3FQHV530025/keys." event.id=evt_2a3297422001GDVx2JDf4StsL4 sessionID=ses_d5cd68b8bffevfnezuf862S6Ky Authorization: Bearer raw_header_secret_98765 token=Bearer tok_secret_value_12345 api_key="sk-live1234567890abcdef""#;
    let scrubbed = scrub_harness_stderr_line(raw);

    assert!(
        scrubbed.contains("AI.Error.Authentication: This API key has expired."),
        "must preserve the diagnostic auth reason: {scrubbed}"
    );
    for forbidden in [
        "cred_2a3247ac2001AwSTvNNC07lqB6",
        "wrk_01K5ZY7FWM4TNTA3FQHV530025",
        "evt_2a3297422001GDVx2JDf4StsL4",
        "ses_d5cd68b8bffevfnezuf862S6Ky",
        "raw_header_secret_98765",
        "tok_secret_value_12345",
        "sk-live1234567890abcdef",
    ] {
        assert!(
            !scrubbed.contains(forbidden),
            "scrubbed stderr must not contain `{forbidden}`: {scrubbed}"
        );
    }
    assert!(scrubbed.contains("cred_<redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("wrk_<redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("evt_<redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("ses_<redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("Authorization: <redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("Bearer <redacted>"), "{scrubbed}");
    assert!(scrubbed.contains("api_key=\"<redacted>\""), "{scrubbed}");

    // JSON-quoted and escaped JSON-quoted opaque secret values must also be redacted.
    let json_raw = r#"{"api_key":"opaque123456","x-api-key": "opaque654321","api-key":"opaque777777","access_token":"opaque999999","nested":"{\"refresh_token\":\"rt_opaque_8888\"}"}"#;
    let json_scrubbed = scrub_harness_stderr_line(json_raw);
    for forbidden in [
        "opaque123456",
        "opaque654321",
        "opaque777777",
        "opaque999999",
        "rt_opaque_8888",
    ] {
        assert!(
            !json_scrubbed.contains(forbidden),
            "JSON-quoted secret `{forbidden}` leaked in scrubbed stderr: {json_scrubbed}"
        );
    }
}

#[test]
fn classify_acp_prompt_error_extracts_clear_auth_reasons_without_leaking_traces() {
    let opencode = HarnessId::new("opencode").unwrap();

    // 1. Generic OpenCode -32000 with empty data + scrubbed stderr explaining expired key.
    let err = Error::new(
        -32000,
        "Authentication required: provider authentication required",
    )
    .data(json!({}));
    let stderr = r#"level=ERROR message="Failed to drain Session" cause="AI.Error.Authentication: This API key has expired. Manage your API keys at https://opencode.ai/console/wrk_<redacted>/keys.""#;
    let classified = classify_acp_prompt_error_with_context(
        opencode.clone(),
        &err,
        "opencode.acp.prompt_error",
        Some(stderr),
    );
    match classified {
        Some(AdapterInjectError::OperatorAction(action)) => {
            assert_eq!(
                action.reason,
                "Your OpenCode key has expired; auth_reason=expired"
            );
            assert!(!action.reason.contains("opencode.ai/console"));
        }
        other => panic!("expected OperatorAction, got {other:?}"),
    }

    // 2. Payment required / no credit (HTTP 402 or clear credit phrase).
    let err_402 = Error::new(402, "Payment required").data(json!({ "status": 402 }));
    match classify_acp_prompt_error_with_context(
        opencode.clone(),
        &err_402,
        "opencode.acp.prompt_error",
        None,
    ) {
        Some(AdapterInjectError::OperatorAction(action)) => {
            assert_eq!(
                action.reason,
                "Your OpenCode account has no credit; auth_reason=no_credit"
            );
        }
        other => panic!("expected no_credit OperatorAction, got {other:?}"),
    }

    // 3. Invalid key via structured error.data.
    let err_invalid = Error::new(-32000, "Authentication failed")
        .data(json!({ "error": { "code": "invalid_api_key" } }));
    match classify_acp_prompt_error_with_context(
        opencode.clone(),
        &err_invalid,
        "opencode.acp.prompt_error",
        None,
    ) {
        Some(AdapterInjectError::OperatorAction(action)) => {
            assert_eq!(
                action.reason,
                "Your OpenCode key is invalid; auth_reason=invalid_key"
            );
        }
        other => panic!("expected invalid_key OperatorAction, got {other:?}"),
    }

    // 4. Ambiguous generic -32000 with no clear reason keeps legacy fallback.
    let err_generic = Error::new(
        -32000,
        "Authentication required: provider authentication required",
    )
    .data(json!({}));
    match classify_acp_prompt_error_with_context(
        opencode,
        &err_generic,
        "opencode.acp.prompt_error",
        None,
    ) {
        Some(AdapterInjectError::OperatorAction(action)) => {
            assert_eq!(
                action.reason,
                "acp error code -32000 requires operator action"
            );
        }
        other => panic!("expected generic OperatorAction, got {other:?}"),
    }

    assert_eq!(
        classify_clear_auth_reason("credit balance is too low to access the API"),
        Some(ClearAuthReason::NoCredit)
    );
    assert_eq!(
        classify_clear_auth_reason("something vague went wrong"),
        None
    );
}

#[cfg(unix)]
#[tokio::test]
async fn acp_engine_surfaces_clear_expired_key_reason_from_opencode_stderr() {
    use std::os::unix::fs::PermissionsExt;

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-acp-auth-reason-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let script_path = dir.join("fake-opencode-acp.py");
    let script = r#"#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": 1, "agentCapabilities": {}}}), flush=True)
    elif method == "session/new":
        print(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": "ses_test_1"}}), flush=True)
    elif method == "session/prompt":
        sys.stderr.write('timestamp=2026-12-23T13:48:53.362Z level=ERROR message="Failed to drain Session" cause="AI.Error.Authentication: This API key has expired. Manage your API keys at https://opencode.ai/console/wrk_01FAKEWORKSPACE123456/keys." sessionID=ses_test_1\n')
        sys.stderr.flush()
        print(json.dumps({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": "Authentication required: provider authentication required", "data": {}}}), flush=True)
"#;
    std::fs::write(&script_path, script).unwrap();
    let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms).unwrap();

    let engine = AcpEngine::for_harness(HarnessId::new("opencode").unwrap());
    let cmd = HarnessCommand {
        program: script_path.to_string_lossy().into_owned(),
        args: vec!["acp".into(), "--print-logs".into()],
        cwd: Some(dir.to_string_lossy().into_owned()),
        ..Default::default()
    };
    engine.spawn_and_initialize(&cmd).await.unwrap();
    engine
        .new_session(
            Some(dir.to_string_lossy().as_ref()),
            &LaunchCtx {
                cwd: Some(dir.to_string_lossy().into_owned()),
                suppress_acp_mcp: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let err = engine
        .inject("hello".into())
        .await
        .expect_err("expired key must return OperatorAction");
    match err {
        AdapterInjectError::OperatorAction(action) => {
            assert_eq!(
                action.reason,
                "Your OpenCode key has expired; auth_reason=expired"
            );
            assert!(!action.reason.contains("wrk_01FAKEWORKSPACE123456"));
        }
        other => panic!("expected OperatorAction, got {other:?}"),
    }

    engine.kill().await;
    let _ = std::fs::remove_dir_all(&dir);
}

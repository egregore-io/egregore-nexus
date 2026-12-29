use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::auth_sign_in::{
    build_attention_request_args, build_attention_resolve_args, default_sign_in_command,
    detect_sign_in_required, extract_device_code, extract_safe_sign_in_url, sign_in_dedupe_key,
};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, SessionId, Tier};
use nexus_store::repos::{NewSession, Sessions};
use nexus_store::Store;

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "nexus-proxy".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: None,
    }
}

#[test]
fn detects_sign_in_across_all_five_harnesses_and_extracts_safe_url_and_device_code() {
    let sid = SessionId("s_t1712_test".to_string());
    let cases = [
        (
            "claude",
            "Error: Please run /login to authenticate. Open https://claude.ai/oauth/authorize?client_id=123 and enter code ABCD-5678.",
            Some("https://claude.ai/oauth/authorize?client_id=123"),
            Some("ABCD-5678"),
            "claude login",
        ),
        (
            "codex",
            "authentication_required: visit https://auth.openai.com/activate and enter device code WXYZ-9012",
            Some("https://auth.openai.com/activate"),
            Some("WXYZ-9012"),
            "codex login",
        ),
        (
            "agy",
            "UNAUTHENTICATED: please sign in via https://accounts.google.com/o/oauth2/auth",
            Some("https://accounts.google.com/o/oauth2/auth"),
            None,
            "agy login",
        ),
        (
            "opencode",
            "Authentication required: run opencode auth to configure your provider.",
            None,
            None,
            "opencode auth login",
        ),
        (
            "hermes",
            "HTTP 401 Unauthorized: session expired, please run hermes login.",
            None,
            None,
            "hermes login",
        ),
    ];

    const SAMPLE_ACCOUNT_ID: &str = "acc_01MA4YHMDMG13N000000000000";
    for (harness, text, expected_url, expected_code, _legacy_cmd) in cases {
        let req = detect_sign_in_required(
            harness,
            &sid,
            Some("a_test"),
            Some(SAMPLE_ACCOUNT_ID),
            Some(text),
            None,
            None,
        )
        .unwrap_or_else(|| panic!("expected sign-in detection for {harness}"));
        assert_eq!(req.harness, harness);
        let fallback_url =
            nexus::daemon::auth_sign_in::lens_account_sign_in_url(harness, Some(SAMPLE_ACCOUNT_ID));
        let expected_effective_url = expected_url.unwrap_or(fallback_url.as_str());
        assert_eq!(req.sign_in_url.as_deref(), Some(expected_effective_url));
        assert_eq!(req.device_code.as_deref(), expected_code);
        assert!(
            req.command.is_empty(),
            "sign-in card must never ask operator to run a CLI command, got {:?}",
            req.command
        );
        assert_eq!(
            req.dedupe_key,
            sign_in_dedupe_key(harness, Some(SAMPLE_ACCOUNT_ID), &sid)
        );

        let req_args = build_attention_request_args(&req);
        assert!(req_args.contains(&"sign_in".to_string()));
        assert!(req_args.contains(&req.dedupe_key));
        assert!(!req_args.contains(&"--command".to_string()));
        assert!(req_args.contains(&"--sign-in-url".to_string()));
        assert!(req_args.contains(&expected_effective_url.to_string()));
        assert!(req_args
            .windows(2)
            .any(|w| w[0] == "--who" && w[1] == "nexus"));
        let meta_raw = req_args
            .windows(2)
            .find(|w| w[0] == "--metadata")
            .map(|w| w[1].as_str())
            .expect("--metadata flag present");
        let meta: serde_json::Value = serde_json::from_str(meta_raw).unwrap();
        assert_eq!(meta["requesterKind"], "system");
        assert_eq!(meta["source"], "nexus");
        assert_eq!(meta["harness"], harness);
        assert_eq!(meta["accountId"], SAMPLE_ACCOUNT_ID);
        assert_eq!(meta["accountRef"], SAMPLE_ACCOUNT_ID);

        let res_args = build_attention_resolve_args(&req.dedupe_key, "Account verified");
        assert!(res_args.contains(&"resolve".to_string()));
        assert!(res_args.contains(&req.dedupe_key));
        assert!(res_args.contains(&"--reason".to_string()));
        assert!(!res_args.contains(&"--resolution".to_string()));
    }
}

#[test]
fn rejects_non_https_and_credential_bearing_urls_and_ignores_unrelated_errors() {
    let sid = SessionId("s_t1712_sec".to_string());
    assert_eq!(
        extract_safe_sign_in_url("http://insecure.example/login"),
        None
    );
    assert_eq!(
        extract_safe_sign_in_url("https://auth.example/cb?access_token=secret123"),
        None
    );
    assert_eq!(
        extract_safe_sign_in_url("https://auth.example/cb?api_key=sk-12345"),
        None
    );
    assert_eq!(
        extract_safe_sign_in_url("https://auth.example/cb?client_secret=shh"),
        None
    );
    assert_eq!(
        extract_safe_sign_in_url("Visit https://auth.example/device."),
        Some("https://auth.example/device".to_string())
    );
    assert_eq!(
        extract_device_code("normal text 2026-12-17 without code context"),
        None
    );
    assert_eq!(
        detect_sign_in_required(
            "claude",
            &sid,
            None,
            None,
            Some("500 internal server error"),
            Some(500),
            Some("server_error")
        ),
        None
    );
    assert_eq!(default_sign_in_command("claude"), "claude login");
    assert_eq!(default_sign_in_command("codex"), "codex login");
    assert_eq!(default_sign_in_command("agy"), "agy login");
    assert_eq!(default_sign_in_command("opencode"), "opencode auth login");
    assert_eq!(default_sign_in_command("hermes"), "hermes login");
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_401_marks_needs_setup_forwards_needs_you_and_input_seen_auto_clears() {
    let dir = tempfile::tempdir().unwrap();
    let fake_cli = dir.path().join("fake-lens-cli");
    let log_file = dir.path().join("lens-cli.log");
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\n",
            log_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

    let prev_cli = std::env::var_os("NEXUS_LENS_CLI_BIN");
    unsafe {
        std::env::set_var("NEXUS_LENS_CLI_BIN", &fake_cli);
    }

    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let state = AppState::wire(Arc::new(store), &Config::default());

    let sid = SessionId("s_t1712_live".to_string());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("t1712-agent".to_string()),
            agent: Some("agy".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".to_string()),
            project: "default".to_string(),
            transport: Some("acp".to_string()),
        })
        .await
        .unwrap();

    let op = operator_caller();

    // 1. Proxy reports 401 auth error -> marks needs_setup + forwards Needs-you request.
    let err_event = ProxyDeliveryEvent {
        kind: "proxy_error".to_string(),
        session_id: Some(sid.0.clone()),
        agent_id: Some("a_t1712_live".to_string()),
        harness: Some("agy".to_string()),
        provider: Some("google".to_string()),
        account_ref: Some("acc_01AGY".to_string()),
        status: Some(401),
        error_kind: Some("auth".to_string()),
        reason: Some(
            "401 Unauthorized: visit https://accounts.google.com/device and enter code QWER-1234"
                .to_string(),
        ),
        ..Default::default()
    };
    ingest_proxy_event(&state, &op, err_event).await.unwrap();

    let row = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("needs_setup"));

    // 2. Proxy reports subsequent input_seen -> auto-clears needs_setup -> online + resolves Needs-you.
    let ok_event = ProxyDeliveryEvent {
        kind: "input_seen".to_string(),
        session_id: Some(sid.0.clone()),
        agent_id: Some("a_t1712_live".to_string()),
        harness: Some("agy".to_string()),
        provider: Some("google".to_string()),
        account_ref: Some("acc_01AGY".to_string()),
        ..Default::default()
    };
    ingest_proxy_event(&state, &op, ok_event).await.unwrap();

    let row_after = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_after.presence.as_deref(), Some("online"));

    let mut logged = String::new();
    for _ in 0..30 {
        logged = fs::read_to_string(&log_file).unwrap_or_default();
        if logged.contains("attention request") && logged.contains("attention resolve") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    match prev_cli {
        Some(v) => unsafe { std::env::set_var("NEXUS_LENS_CLI_BIN", v) },
        None => unsafe { std::env::remove_var("NEXUS_LENS_CLI_BIN") },
    }

    assert!(
        logged.contains("attention request"),
        "missing request call: {logged}"
    );
    assert!(
        logged.contains("--action-kind sign_in"),
        "missing sign_in kind: {logged}"
    );
    assert!(
        logged.contains("--sign-in-url https://accounts.google.com/device"),
        "missing sign-in url: {logged}"
    );
    assert!(
        logged.contains("QWER-1234"),
        "missing device code: {logged}"
    );
    assert!(
        logged.contains("attention resolve"),
        "missing resolve call: {logged}"
    );
    assert!(
        logged.contains("--reason Authenticated upstream request succeeded"),
        "missing --reason flag on resolve call: {logged}"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:agy:acc_01AGY"),
        "missing dedupe key: {logged}"
    );
}

#[tokio::test]
async fn ingest_proxy_event_accepts_credential_retry_after_401_without_blocking() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .expect("open store");
    store.migrate().await.expect("migrate");
    let state = AppState::wire(Arc::new(store), &Config::default());
    let sid = SessionId("s_t1915_retry_401".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("triage".to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".to_string()),
            project: "default".to_string(),
            transport: Some("pty".to_string()),
        })
        .await
        .expect("create session");

    let ack = ingest_proxy_event(
        &state,
        &operator_caller(),
        ProxyDeliveryEvent {
            kind: "credential_retry_after_401".into(),
            agent_id: Some("a_t1915_retry_401".into()),
            session_id: Some(sid.0.clone()),
            harness: Some("claude".into()),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_01CLAUDE".into()),
            revision: Some(2),
            refresh_failure_kind: None,
            ..Default::default()
        },
    )
    .await
    .expect("credential_retry_after_401 must be accepted without INVALID_PARAMS");
    assert!(ack.accepted);
    assert_eq!(ack.state, "credential_retry_after_401");
}

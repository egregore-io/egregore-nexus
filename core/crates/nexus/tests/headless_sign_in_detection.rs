#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::auth_sign_in::{
    handle_harness_stderr_line, observe_prompt_result, observe_turn_result,
};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ports::{ContractError, InjectError, OperatorAction, ProviderError};
use nexus_contracts::{AgentUpdateKind, EventSink, HarnessId, SessionId, WsEvent};
use nexus_store::repos::{NewSession, Sessions};
use nexus_store::Store;

async fn create_headless_session(state: &AppState, sid: &SessionId, harness: &str) {
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(format!("t1738-{harness}")),
            agent: Some(harness.to_string()),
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
}

#[tokio::test]
async fn acp_auth_errors_and_stderr_raise_and_clear_needs_you() {
    let dir = tempfile::tempdir().unwrap();
    let log_file = dir.path().join("lens-cli.log");
    let fake_cli = dir.path().join("lens-cli");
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

    // 1. Headless codex OperatorAction auth error -> marks needs_setup + forwards Needs-you.
    let sid_codex = SessionId("s_t1738_codex".to_string());
    create_headless_session(&state, &sid_codex, "codex").await;

    let op_err = InjectError::OperatorAction(OperatorAction {
        harness: HarnessId::new("codex").unwrap(),
        session: sid_codex.clone(),
        reason: "authentication_required: visit https://auth.openai.com/activate and enter code ABCD-1234".to_string(),
        provider: Some("openai".to_string()),
        model: None,
        source: "acp".to_string(),
    });
    assert!(observe_turn_result(&state, &sid_codex, &Err(op_err)).await);

    let row = Sessions::new(&state.store)
        .find_by_session_id(&sid_codex)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("needs_setup"));

    // Subsequent accepted turn auto-clears needs_setup -> online + resolves Needs-you.
    assert!(observe_turn_result(&state, &sid_codex, &Ok(())).await);
    let row_after = Sessions::new(&state.store)
        .find_by_session_id(&sid_codex)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_after.presence.as_deref(), Some("online"));

    // 2. Headless claude ProviderError 401 -> raises; non-auth ProviderError -> ignored.
    let sid_claude = SessionId("s_t1738_claude".to_string());
    create_headless_session(&state, &sid_claude, "claude").await;

    let non_auth = InjectError::ProviderError(ProviderError {
        harness: HarnessId::new("claude").unwrap(),
        session: sid_claude.clone(),
        reason: "upstream 502 bad gateway".to_string(),
        provider: Some("anthropic".to_string()),
        model: None,
        retryable: true,
        source: "acp".to_string(),
    });
    assert!(!observe_turn_result(&state, &sid_claude, &Err(non_auth)).await);

    let auth_pe = InjectError::ProviderError(ProviderError {
        harness: HarnessId::new("claude").unwrap(),
        session: sid_claude.clone(),
        reason: "HTTP 401 Unauthorized: oauth token expired".to_string(),
        provider: Some("anthropic".to_string()),
        model: None,
        retryable: false,
        source: "acp".to_string(),
    });
    assert!(observe_turn_result(&state, &sid_claude, &Err(auth_pe)).await);
    assert!(observe_prompt_result(&state, &sid_claude, &Ok(())).await);

    // 3. Headless hermes stderr auth notice -> raises; ordinary stderr -> ignored.
    let sid_hermes = SessionId("s_t1738_hermes".to_string());
    create_headless_session(&state, &sid_hermes, "hermes").await;

    assert!(
        !handle_harness_stderr_line(
            &state,
            "hermes",
            Some("a_hermes"),
            &sid_hermes,
            "info: workspace initialized cleanly"
        )
        .await
    );
    assert!(
        handle_harness_stderr_line(
            &state,
            "hermes",
            Some("a_hermes"),
            &sid_hermes,
            "Not logged in. Please run hermes login or visit https://hermes.example.com/device"
        )
        .await
    );
    let hermes_row = Sessions::new(&state.store)
        .find_by_session_id(&sid_hermes)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hermes_row.presence.as_deref(), Some("needs_setup"));

    // 4. Direct prompt ContractError with auth message -> raises.
    let sid_oc = SessionId("s_t1738_oc".to_string());
    create_headless_session(&state, &sid_oc, "opencode").await;
    let ce = ContractError {
        code: -32001,
        message: "Authentication required: run opencode auth".to_string(),
    };
    assert!(observe_prompt_result(&state, &sid_oc, &Err(ce)).await);

    // Wait briefly for spawned fake lens-cli calls to flush.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let logged = fs::read_to_string(&log_file).unwrap_or_default();
    assert!(
        logged.contains("--dedupe-key sign-in:codex:s_t1738_codex"),
        "{logged}"
    );
    assert!(
        logged.contains("--sign-in-url https://auth.openai.com/activate"),
        "{logged}"
    );
    assert!(logged.contains("Device code: ABCD-1234"), "{logged}");
    assert!(
        logged.contains("attention resolve --dedupe-key sign-in:codex:s_t1738_codex --reason"),
        "{logged}"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:claude:s_t1738_claude"),
        "{logged}"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:hermes:s_t1738_hermes"),
        "{logged}"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:opencode:s_t1738_oc"),
        "{logged}"
    );

    unsafe {
        if let Some(prev) = prev_cli {
            std::env::set_var("NEXUS_LENS_CLI_BIN", prev);
        } else {
            std::env::remove_var("NEXUS_LENS_CLI_BIN");
        }
    }
}

#[tokio::test]
async fn post_acceptance_claude_turn_end_not_logged_in_raises_needs_you() {
    let dir = tempfile::tempdir().unwrap();
    let log_file = dir.path().join("lens-cli.log");
    let fake_cli = dir.path().join("lens-cli");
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

    let sid = SessionId("s_claude_signed_out_turn_end".to_string());
    create_headless_session(&state, &sid, "claude").await;

    // Emit the exact post-acceptance shape produced by service.rs when a signed-out
    // Claude ACP session fails its turn with "Not logged in · Please run /login".
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({ "text": "hello" }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: serde_json::json!({
                "outcome": "error",
                "reason": "native_error",
                "code": -32000,
                "message": "Not logged in · Please run /login"
            }),
        })
        .await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    let row = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    let logged = fs::read_to_string(&log_file).unwrap_or_default();

    unsafe {
        if let Some(prev) = prev_cli {
            std::env::set_var("NEXUS_LENS_CLI_BIN", prev);
        } else {
            std::env::remove_var("NEXUS_LENS_CLI_BIN");
        }
    }

    assert_eq!(
        row.presence.as_deref(),
        Some("needs_setup"),
        "post-acceptance Claude TurnEnd auth error must transition session to needs_setup"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:claude:s_claude_signed_out_turn_end"),
        "expected sign-in attention for signed-out Claude TurnEnd error, got: {logged}"
    );
}

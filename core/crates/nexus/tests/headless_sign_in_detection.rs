use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use nexus::daemon::auth_sign_in::{
    handle_harness_stderr_line, handle_turn_end_event, observe_prompt_result, observe_turn_result,
};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ports::{ContractError, InjectError, OperatorAction, ProviderError};
use nexus_contracts::{HarnessId, SessionId};
use nexus_store::repos::{NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

static CLI_ENV_LOCK: Mutex<()> = Mutex::new(());

struct FakeLensCli {
    _guard: MutexGuard<'static, ()>,
    prev_cli: Option<std::ffi::OsString>,
    log_file: PathBuf,
}

impl FakeLensCli {
    fn install(dir: &Path) -> Self {
        let guard = CLI_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let log_file = dir.join("lens-cli.log");
        let fake_cli = if cfg!(windows) {
            let p = dir.join("lens-cli.cmd");
            fs::write(
                &p,
                format!("@echo off\r\necho %*>> \"{}\"\r\n", log_file.display()),
            )
            .unwrap();
            p
        } else {
            let p = dir.join("lens-cli");
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\n",
                    log_file.display()
                ),
            )
            .unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            }
            p
        };
        let prev_cli = std::env::var_os("NEXUS_LENS_CLI_BIN");
        unsafe {
            std::env::set_var("NEXUS_LENS_CLI_BIN", &fake_cli);
        }
        Self {
            _guard: guard,
            prev_cli,
            log_file,
        }
    }

    async fn wait_for_contains(&self, needle: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let logged = fs::read_to_string(&self.log_file).unwrap_or_default();
            if logged.contains(needle) {
                return logged;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for '{needle}' in fake lens-cli log:\n{logged}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    fn read_log(&self) -> String {
        fs::read_to_string(&self.log_file).unwrap_or_default()
    }
}

impl Drop for FakeLensCli {
    fn drop(&mut self) {
        unsafe {
            if let Some(prev) = self.prev_cli.take() {
                std::env::set_var("NEXUS_LENS_CLI_BIN", prev);
            } else {
                std::env::remove_var("NEXUS_LENS_CLI_BIN");
            }
        }
    }
}

async fn create_headless_session(state: &AppState, sid: &SessionId, harness: &str) {
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(format!("headless-{harness}")),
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

async fn wire_settled_state(store: Arc<Store>) -> AppState {
    // Seed a sentinel agent row before AppState::wire so we can deterministically wait for
    // spawn_boot_respawn's async reconcile_boot_presume_dead pass to finish before creating
    // the test's non-transport-backed session rows.
    let sentinel = SessionId("s_boot_presume_dead_sentinel".to_string());
    Sessions::new(&store)
        .create(NewSession {
            session_id: sentinel.clone(),
            name: Some("boot-sentinel".to_string()),
            agent: Some("claude".to_string()),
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
    let state = AppState::wire(store, &Config::default());
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(row) = Sessions::new(&state.store)
            .find_by_session_id(&sentinel)
            .await
            .unwrap()
        {
            if row.presence.as_deref() == Some("offline") {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for initial boot presume-dead reconciliation"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    state
}

#[tokio::test]
async fn acp_auth_errors_and_stderr_raise_and_clear_needs_you() {
    let dir = tempfile::tempdir().unwrap();
    let cli = FakeLensCli::install(dir.path());

    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let state = wire_settled_state(Arc::new(store)).await;

    // 1. Headless codex OperatorAction auth error -> marks needs_setup + forwards Needs-you.
    let sid_codex = SessionId("s_codex_headless_auth".to_string());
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
    let sid_claude = SessionId("s_claude_headless_auth".to_string());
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
    let sid_hermes = SessionId("s_hermes_headless_auth".to_string());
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
    let sid_oc = SessionId("s_opencode_headless_auth".to_string());
    create_headless_session(&state, &sid_oc, "opencode").await;
    let ce = ContractError {
        code: -32001,
        message: "Authentication required: run opencode auth".to_string(),
    };
    assert!(observe_prompt_result(&state, &sid_oc, &Err(ce)).await);

    let logged = cli
        .wait_for_contains("--dedupe-key sign-in:opencode:s_opencode_headless_auth")
        .await;
    assert!(
        logged.contains("--dedupe-key sign-in:codex:s_codex_headless_auth"),
        "{logged}"
    );
    assert!(
        logged.contains("--sign-in-url https://auth.openai.com/activate"),
        "{logged}"
    );
    assert!(logged.contains("Device code: ABCD-1234"), "{logged}");
    let logged = cli
        .wait_for_contains("attention resolve --dedupe-key sign-in:codex:s_codex_headless_auth --reason")
        .await;
    assert!(
        logged.contains("--dedupe-key sign-in:claude:s_claude_headless_auth"),
        "{logged}"
    );
    assert!(
        logged.contains("--dedupe-key sign-in:hermes:s_hermes_headless_auth"),
        "{logged}"
    );
}

#[tokio::test]
async fn post_acceptance_turn_end_error_raises_deduplicates_ignores_generic_and_clears_on_success() {
    let dir = tempfile::tempdir().unwrap();
    let cli = FakeLensCli::install(dir.path());

    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let state = wire_settled_state(Arc::new(store)).await;

    let sid = SessionId("s_claude_turn_end_auth".to_string());
    create_headless_session(&state, &sid, "claude").await;

    // Generic native_error must never infer sign-in.
    let generic = json!({
        "outcome": "error",
        "reason": "native_error",
        "code": -32603,
        "message": "upstream 502 bad gateway"
    });
    assert!(!handle_turn_end_event(&state, &sid, Some("a_claude"), &generic).await);
    let row = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(cli.read_log().is_empty(), "generic error must not call lens-cli");

    // Recorded signed-out Claude turn/error payload raises needs_setup + one attention request.
    let signed_out = json!({
        "outcome": "error",
        "reason": "native_error",
        "code": -32603,
        "message": "Not logged in · Please run /login"
    });
    assert!(handle_turn_end_event(&state, &sid, Some("a_claude"), &signed_out).await);
    let row_signed_out = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_signed_out.presence.as_deref(), Some("needs_setup"));

    // Repeating the same signed-out signal stays deduplicated.
    assert!(!handle_turn_end_event(&state, &sid, Some("a_claude"), &signed_out).await);

    let logged = cli
        .wait_for_contains("--dedupe-key sign-in:claude:s_claude_turn_end_auth")
        .await;
    let request_count = logged
        .lines()
        .filter(|line| line.contains("--dedupe-key sign-in:claude:s_claude_turn_end_auth") && line.contains("attention request"))
        .count();
    assert_eq!(request_count, 1, "expected exactly 1 deduplicated request:\n{logged}");

    // Interrupted turn_end does not clear an active sign-in wait.
    let interrupted = json!({ "status": "interrupted", "reason": "interrupted" });
    assert!(!handle_turn_end_event(&state, &sid, Some("a_claude"), &interrupted).await);
    let still_waiting = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_waiting.presence.as_deref(), Some("needs_setup"));

    // Normal completion clears needs_setup and resolves attention.
    assert!(handle_turn_end_event(&state, &sid, Some("a_claude"), &json!({})).await);
    let row_cleared = Sessions::new(&state.store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_cleared.presence.as_deref(), Some("online"));
    let logged_after = cli
        .wait_for_contains("attention resolve --dedupe-key sign-in:claude:s_claude_turn_end_auth")
        .await;
    assert!(logged_after.contains("attention resolve"), "{logged_after}");
}

#[tokio::test]
async fn ws_sink_turn_end_isolates_helpers_and_orders_parent_success_after_error() {
    use nexus::daemon::auth_sign_in::install_headless_sign_in_observers;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::{AgentUpdateKind, WsEvent};

    let dir = tempfile::tempdir().unwrap();
    let cli = FakeLensCli::install(dir.path());

    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let state = wire_settled_state(Arc::new(store)).await;
    let hook_slot = Arc::new(std::sync::OnceLock::new());
    install_headless_sign_in_observers(&state, &hook_slot);

    let wait_for_presence = |sid: &SessionId, expected: &'static str| {
        let store = state.store.clone();
        let sid = sid.clone();
        async move {
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                let actual = Sessions::new(&store)
                    .find_by_session_id(&sid)
                    .await
                    .unwrap()
                    .and_then(|r| r.presence);
                if actual.as_deref() == Some(expected) {
                    return;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {sid} presence={expected}, last={actual:?}"
                );
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
    };

    // 1. Parent TurnEnd error raises needs_setup; helper success TurnEnd must NOT clear it.
    let sid_parent = SessionId("s_ws_parent_helper_clear".to_string());
    create_headless_session(&state, &sid_parent, "claude").await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_parent.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({
                "outcome": "error",
                "reason": "native_error",
                "code": -32603,
                "message": "Not logged in · Please run /login"
            }),
        })
        .await;
    wait_for_presence(&sid_parent, "needs_setup").await;

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_parent.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "helperId": "h_sub_1" }),
        })
        .await;
    let _ = cli
        .wait_for_contains("--dedupe-key sign-in:claude:s_ws_parent_helper_clear")
        .await;
    let still_needs_setup = Sessions::new(&state.store)
        .find_by_session_id(&sid_parent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        still_needs_setup.presence.as_deref(),
        Some("needs_setup"),
        "helper TurnEnd success must never clear parent sign-in wait"
    );

    // 2. Inverse: helper TurnEnd sign-in error must NOT mark an online parent needs_setup.
    let sid_isolated = SessionId("s_ws_helper_err_isolated".to_string());
    create_headless_session(&state, &sid_isolated, "claude").await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_isolated.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({
                "helperId": "h_sub_2",
                "outcome": "error",
                "reason": "native_error",
                "code": -32603,
                "message": "Not logged in · Please run /login"
            }),
        })
        .await;
    // Emit a real parent turn_end barrier so any mistakenly queued helper task would have settled.
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_isolated.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let parent_isolated = Sessions::new(&state.store)
        .find_by_session_id(&sid_isolated)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parent_isolated.presence.as_deref(),
        Some("online"),
        "helper TurnEnd error must never mark parent needs_setup"
    );
    assert!(
        !cli.read_log().contains("s_ws_helper_err_isolated"),
        "helper TurnEnd error must not emit lens-cli attention for parent"
    );

    // 3. Per-session FIFO ordering: parent error immediately followed by parent success settles online.
    let sid_order = SessionId("s_ws_parent_order".to_string());
    create_headless_session(&state, &sid_order, "claude").await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_order.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({
                "outcome": "error",
                "reason": "native_error",
                "code": -32603,
                "message": "Not logged in · Please run /login"
            }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid_order.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        })
        .await;
    let resolved = cli
        .wait_for_contains("attention resolve --dedupe-key sign-in:claude:s_ws_parent_order")
        .await;
    assert!(resolved.contains("attention resolve"), "{resolved}");
    wait_for_presence(&sid_order, "online").await;
}

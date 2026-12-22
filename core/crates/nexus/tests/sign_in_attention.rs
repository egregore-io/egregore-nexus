//! Event-driven sign-in attention for agy, Claude, and Codex (PTY output + proxy 401):
//! - Raises a deduped `lens-cli attention request` carrying `signInUrl` and the agent name
//!   (`--who <name>`, `--reason "<name> (<harness>...) needs sign-in"`, `--metadata.agentName`).
//! - Emits `WsEvent::AgentUpdate` (`sign_in_required` / `sign_in_cleared`) with `agentName`.
//! - Auto-resolves via `lens-cli attention resolve` when the prompt returns or authenticated
//!   usage arrives.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nexus::daemon::app::AppState;
use nexus::daemon::auth_sign_in::{
    build_attention_request_args, clear_sign_in_if_active, detect_blocking_pty_sign_in_screen,
    detect_sign_in_required, report_sign_in_required,
};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, SessionId, Tier};
use nexus_store::repos::{Agents, NewAgent, NewSession, Sessions};
use nexus_store::Store;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = PathBuf::from("/tmp").join(format!("{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
    }
}

async fn seed_agent_session(
    store: &Store,
    agent_id: &str,
    session_id: &str,
    name: &str,
    harness: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            name: Some(name.into()),
            project: "default".into(),
            default_harness: Some(harness.into()),
            tier: Some("agent".into()),
            role: None,
            owner: None,
        })
        .await
        .expect("create agent");
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .expect("create session");
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, session_id],
        )
        .await
        .expect("link session agent_id");
}

async fn wait_for_log_lines(path: &Path, expected: usize) -> Vec<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(raw) = fs::read_to_string(path) {
            let parsed: Vec<serde_json::Value> = raw
                .lines()
                .filter(|l| !l.trim().is_empty())
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect();
            if parsed.len() >= expected {
                return parsed;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} lens-cli attention calls in {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn sign_in_attention_covers_agy_claude_codex_and_proxy_401_with_agent_name_and_auto_resolve() {
    let tmp = TempDir::new("sign-in-attention");
    let log_file = tmp.path().join("lens-cli-calls.jsonl");
    let fake_lens_cli = tmp.path().join("fake-lens-cli.py");
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys
with open({log_path:?}, "a", encoding="utf-8") as f:
    f.write(json.dumps({{"who_env": os.environ.get("LENS_WHO"), "argv": sys.argv[1:]}}) + "\n")
"#,
        log_path = log_file.to_string_lossy()
    );
    fs::write(&fake_lens_cli, script).unwrap();
    fs::set_permissions(&fake_lens_cli, fs::Permissions::from_mode(0o755)).unwrap();

    // SAFETY: single-test process for this integration test binary.
    unsafe {
        std::env::set_var("NEXUS_LENS_CLI_BIN", &fake_lens_cli);
    }

    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let state = AppState::wire(store.clone(), &Config::default());
    let mut ws_rx = state.ws.subscribe();

    seed_agent_session(&store, "agt_rover", "s_rover_agy", "rover", "agy").await;
    seed_agent_session(&store, "agt_triage", "s_triage_claude", "triage", "claude").await;
    seed_agent_session(&store, "agt_kernel", "s_kernel_codex", "kernel", "codex").await;
    seed_agent_session(&store, "agt_vector", "s_vector_proxy", "vector", "agy").await;

    // 1. agy PTY OAuth screen -> raises attention with vendor Google OAuth signInUrl + agent name "rover".
    let agy_req = detect_sign_in_required(
        "agy",
        &SessionId("s_rover_agy".into()),
        None,
        None,
        Some("│ Open this URL in your browser to sign in: https://accounts.google.com/o/oauth2/v2/auth?client_id=agy123 │"),
        None,
        None,
    )
    .expect("agy OAuth screen must trigger sign-in detection");
    assert_eq!(
        agy_req.sign_in_url.as_deref(),
        Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=agy123")
    );
    assert!(report_sign_in_required(&state, agy_req).await);

    // 2. Claude PTY OAuth screen -> raises attention with claude.ai signInUrl + agent name "triage".
    let claude_req = detect_sign_in_required(
        "claude",
        &SessionId("s_triage_claude".into()),
        None,
        None,
        Some("Browser didn't open? Use the url below to sign in:\nhttps://claude.ai/oauth/authorize?client_id=cl456"),
        None,
        None,
    )
    .expect("Claude OAuth screen must trigger sign-in detection");
    assert_eq!(
        claude_req.sign_in_url.as_deref(),
        Some("https://claude.ai/oauth/authorize?client_id=cl456")
    );
    assert!(report_sign_in_required(&state, claude_req).await);

    // 3. Codex PTY device-auth screen -> raises attention with auth.openai.com signInUrl + device code + agent name "kernel".
    let codex_req = detect_sign_in_required(
        "codex",
        &SessionId("s_kernel_codex".into()),
        None,
        None,
        Some("Sign in with ChatGPT\nhttps://auth.openai.com/codex/device\nEnter this one-time code: ABCD-1234"),
        None,
        None,
    )
    .expect("Codex device-auth screen must trigger sign-in detection");
    assert_eq!(
        codex_req.sign_in_url.as_deref(),
        Some("https://auth.openai.com/codex/device")
    );
    assert_eq!(codex_req.device_code.as_deref(), Some("ABCD-1234"));
    assert!(report_sign_in_required(&state, codex_req).await);

    // 4. Proxy 401 auth error -> raises attention with Lens signInUrl + agent name "vector".
    ingest_proxy_event(
        &state,
        &local_operator(),
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_vector".into()),
            session_id: Some("s_vector_proxy".into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            account_ref: Some("acc_work".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("UNAUTHENTICATED".into()),
            ..Default::default()
        },
    )
    .await
    .expect("ingest proxy 401");

    let req_calls = wait_for_log_lines(&log_file, 4).await;
    let find_call = |who: &str| {
        req_calls
            .iter()
            .find(|c| c["who_env"].as_str() == Some(who))
            .unwrap_or_else(|| panic!("missing lens-cli call for {who}: {req_calls:?}"))
    };

    for (who, expected_url, expected_reason_sub) in [
        ("rover", Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=agy123"), "rover (agy) needs sign-in"),
        ("triage", Some("https://claude.ai/oauth/authorize?client_id=cl456"), "triage (claude) needs sign-in"),
        ("kernel", Some("https://auth.openai.com/codex/device"), "kernel (codex) needs sign-in"),
        ("vector", None, "vector (agy · acc_work) needs sign-in"),
    ] {
        let call = find_call(who);
        let argv: Vec<&str> = call["argv"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(argv.windows(2).any(|w| w == ["--who", who]), "missing --who {who}: {argv:?}");
        match expected_url {
            Some(url) => assert!(
                argv.windows(2).any(|w| w == ["--sign-in-url", url]),
                "missing --sign-in-url {url}: {argv:?}"
            ),
            None => assert!(
                !argv.contains(&"--sign-in-url"),
                "non-http(s) URL must be omitted from --sign-in-url: {argv:?}"
            ),
        }
        assert!(
            argv.windows(2).any(|w| w == ["--reason", expected_reason_sub]),
            "missing --reason {expected_reason_sub}: {argv:?}"
        );
    }

    // 5. Auto-resolve: prompt return clears agy/claude/codex; authenticated usage_observed clears proxy 401.
    assert!(clear_sign_in_if_active(&state, &SessionId("s_rover_agy".into()), "Harness prompt returned").await);
    assert!(clear_sign_in_if_active(&state, &SessionId("s_triage_claude".into()), "Harness prompt returned").await);
    assert!(clear_sign_in_if_active(&state, &SessionId("s_kernel_codex".into()), "Harness prompt returned").await);
    ingest_proxy_event(
        &state,
        &local_operator(),
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_vector".into()),
            session_id: Some("s_vector_proxy".into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            status: Some(200),
            input_tokens: Some(10),
            output_tokens: Some(5),
            ..Default::default()
        },
    )
    .await
    .expect("ingest usage_observed");

    let all_calls = wait_for_log_lines(&log_file, 8).await;
    let resolve_count = all_calls
        .iter()
        .filter(|c| {
            let argv = c["argv"].as_array().unwrap();
            argv.first().and_then(|v| v.as_str()) == Some("attention")
                && argv.get(1).and_then(|v| v.as_str()) == Some("resolve")
        })
        .count();
    assert_eq!(resolve_count, 4, "all 4 sign-in attentions must auto-resolve");

    // Verify WsEvent::AgentUpdate frames carried agentName on both sign_in_required and sign_in_cleared.
    let mut required_names = Vec::new();
    let mut cleared_names = Vec::new();
    while let Ok(ev) = ws_rx.try_recv() {
        if let Some(params) = ev.params.as_ref() {
            let data = params.get("data").unwrap_or(params);
            match data.get("kind").and_then(|v| v.as_str()) {
                Some("sign_in_required") => {
                    if let Some(n) = data.get("agentName").and_then(|v| v.as_str()) {
                        required_names.push(n.to_string());
                    }
                }
                Some("sign_in_cleared") => {
                    if let Some(n) = data.get("agentName").and_then(|v| v.as_str()) {
                        cleared_names.push(n.to_string());
                    }
                }
                _ => {}
            }
        }
    }
    for name in ["rover", "triage", "kernel", "vector"] {
        assert!(required_names.iter().any(|n| n == name), "missing sign_in_required agentName={name}");
        assert!(cleared_names.iter().any(|n| n == name), "missing sign_in_cleared agentName={name}");
    }

    // Negative regression test: active streaming code/diff output mentioning OAuth URLs or auth
    // phrases must NEVER trigger mid-session PTY sign-in attention.
    let streaming_diff = "\
diff --git a/src/auth_sign_in.rs b/src/auth_sign_in.rs
@@ -198,6 +198,10 @@
     let text_matches = [
         \"login required\",
         \"authentication required\",
         \"enter api key\",
         \"sign in with google\",
         \"https://accounts.google.com/o/oauth2/v2/auth?client_id=test\",
     ];
";
    assert!(
        detect_blocking_pty_sign_in_screen(
            "agy",
            &SessionId("s_rover_agy".into()),
            None,
            None,
            streaming_diff,
        )
        .is_none(),
        "streaming code/diff output must never trigger mid-session sign-in attention"
    );
    let loose_log = "2026-12-21 INFO checking login required / authentication required / enter api key";
    assert!(
        detect_blocking_pty_sign_in_screen(
            "claude",
            &SessionId("s_triage_claude".into()),
            None,
            None,
            loose_log,
        )
        .is_none(),
        "loose log lines without blocking dialog cues must never trigger sign-in attention"
    );
    // Genuine blocking OAuth screens across agy, Claude, and Codex still trigger cleanly.
    assert!(detect_blocking_pty_sign_in_screen(
        "agy",
        &SessionId("s_rover_agy".into()),
        None,
        None,
        "Sign in with Google\nOpen this URL in your browser:\nhttps://accounts.google.com/o/oauth2/v2/auth?client_id=abc\nWaiting for authentication...",
    )
    .is_some());
    assert!(detect_blocking_pty_sign_in_screen(
        "claude",
        &SessionId("s_triage_claude".into()),
        None,
        None,
        "Select login method:\n> 1. Claude account with subscription\nBrowser didn't open? https://claude.ai/oauth/authorize?client_id=xyz",
    )
    .is_some());
    assert!(detect_blocking_pty_sign_in_screen(
        "codex",
        &SessionId("s_kernel_codex".into()),
        None,
        None,
        "Sign in with ChatGPT\nOpen this URL in your browser: https://auth.openai.com/codex/device\nEnter this one-time code: ABCD-1234",
    )
    .is_some());

    // Non-http(s) fallback URLs (e.g. `lens://settings/accounts?...`) must NOT be passed to
    // `--sign-in-url` (which `lens` rejects with "sign_in_url must be a valid http..."); omit
    // `--sign-in-url` so the action card still lands with the agent name and is never dropped.
    let mut no_http_req = detect_sign_in_required(
        "agy",
        &SessionId("s_rover_agy".into()),
        Some("a_rover"),
        Some("acc_work"),
        None,
        Some(401),
        Some("auth"),
    )
    .expect("401 auth must detect sign-in");
    no_http_req.agent_name = Some("rover".into());
    let no_http_args = build_attention_request_args(&no_http_req);
    assert!(
        !no_http_args.iter().any(|a| a == "--sign-in-url"),
        "lens:// URL must be omitted from --sign-in-url so lens never drops the card: {no_http_args:?}"
    );
    assert!(
        no_http_args.windows(2).any(|w| w[0] == "--who" && w[1] == "rover"),
        "action card without HTTP URL must still carry --who agent name: {no_http_args:?}"
    );

    // Sanity check build_attention_request_args rejects secret query params in URLs.
    let leaky = detect_sign_in_required(
        "agy",
        &SessionId("s_rover_agy".into()),
        None,
        None,
        Some("Please sign in: https://accounts.google.com/o/oauth2/v2/auth?access_token=SECRET123"),
        None,
        None,
    )
    .expect("still detects sign-in");
    let args = build_attention_request_args(&leaky);
    assert!(
        !args.iter().any(|a| a.contains("SECRET123")),
        "raw secret query param must never enter attention args"
    );
}

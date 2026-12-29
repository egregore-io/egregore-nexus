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
async fn sign_in_attention_covers_agy_claude_codex_and_proxy_401_with_agent_name_and_auto_resolve()
{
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
    let find_call = |agent_name: &str| {
        req_calls
            .iter()
            .find(|c| {
                let argv = c["argv"].as_array().unwrap();
                argv.windows(2)
                    .find(|w| w[0].as_str() == Some("--metadata"))
                    .and_then(|w| w[1].as_str())
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .and_then(|m| m["agentName"].as_str().map(str::to_string))
                    .as_deref()
                    == Some(agent_name)
            })
            .unwrap_or_else(|| panic!("missing lens-cli call for {agent_name}: {req_calls:?}"))
    };

    for (agent_name, expected_url, expected_reason_sub) in [
        (
            "rover",
            Some("https://accounts.google.com/o/oauth2/v2/auth?client_id=agy123"),
            "rover (agy) needs sign-in",
        ),
        (
            "triage",
            Some("https://claude.ai/oauth/authorize?client_id=cl456"),
            "triage (claude) needs sign-in",
        ),
        (
            "kernel",
            Some("https://auth.openai.com/codex/device"),
            "kernel (codex) needs sign-in",
        ),
        ("vector", None, "vector (agy) needs sign-in"),
    ] {
        let call = find_call(agent_name);
        assert_eq!(
            call["who_env"].as_str(),
            Some("nexus"),
            "daemon sign-in card must always set LENS_WHO=nexus, got: {call:?}"
        );
        let argv: Vec<&str> = call["argv"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(
            argv.windows(2).any(|w| w == ["--who", "nexus"]),
            "missing --who nexus: {argv:?}"
        );
        let meta_raw = argv
            .windows(2)
            .find(|w| w[0] == "--metadata")
            .map(|w| w[1])
            .expect("missing --metadata");
        let meta: serde_json::Value = serde_json::from_str(meta_raw).unwrap();
        assert_eq!(meta["requesterKind"], "system");
        assert_eq!(meta["source"], "nexus");
        match expected_url {
            Some(url) => assert!(
                argv.windows(2).any(|w| w == ["--sign-in-url", url]),
                "missing --sign-in-url {url}: {argv:?}"
            ),
            None => assert!(
                !argv.contains(&"--sign-in-url"),
                "non-allowlisted URL must be omitted from --sign-in-url: {argv:?}"
            ),
        }
        assert!(
            argv.windows(2)
                .any(|w| w == ["--reason", expected_reason_sub]),
            "missing --reason {expected_reason_sub}: {argv:?}"
        );
    }

    // 5. Auto-resolve: prompt return clears agy/claude/codex; authenticated usage_observed clears proxy 401.
    assert!(
        clear_sign_in_if_active(
            &state,
            &SessionId("s_rover_agy".into()),
            "Harness prompt returned"
        )
        .await
    );
    assert!(
        clear_sign_in_if_active(
            &state,
            &SessionId("s_triage_claude".into()),
            "Harness prompt returned"
        )
        .await
    );
    assert!(
        clear_sign_in_if_active(
            &state,
            &SessionId("s_kernel_codex".into()),
            "Harness prompt returned"
        )
        .await
    );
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
    assert_eq!(
        resolve_count, 4,
        "all 4 sign-in attentions must auto-resolve"
    );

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
        assert!(
            required_names.iter().any(|n| n == name),
            "missing sign_in_required agentName={name}"
        );
        assert!(
            cleared_names.iter().any(|n| n == name),
            "missing sign_in_cleared agentName={name}"
        );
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
    let loose_log =
        "2026-12-21 INFO checking login required / authentication required / enter api key";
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

    // Malformed / non-ULID lens:// fallback URLs must be omitted from `--sign-in-url`, while
    // valid ULID `lens://settings/accounts?action=sign_in&harness=<h>&accountId=acc_<ULID>` links
    // are passed verbatim with system attribution (`--who nexus`, `requesterKind: "system"`).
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
        "non-ULID lens:// URL must be omitted from --sign-in-url: {no_http_args:?}"
    );
    assert!(
        no_http_args.windows(2).any(|w| w[0] == "--who" && w[1] == "nexus"),
        "daemon sign-in card must be attributed to system ('nexus'), never an agent: {no_http_args:?}"
    );
    let ulid = "acc_01MA4YHMDMG13N000000000000";
    let ulid_req = detect_sign_in_required(
        "agy",
        &SessionId("s_rover_agy".into()),
        Some("a_rover"),
        Some(ulid),
        None,
        Some(401),
        Some("auth"),
    )
    .expect("401 auth must detect sign-in");
    let ulid_args = nexus::daemon::auth_sign_in::build_account_attention_request_args(
        &ulid_req,
        Some("Work Google"),
        &["rover".to_string()],
        &["s_rover_agy".to_string()],
    );
    let expected_deep_link =
        format!("lens://settings/accounts?action=sign_in&harness=agy&accountId={ulid}");
    assert!(
        ulid_args
            .windows(2)
            .any(|w| w[0] == "--sign-in-url" && w[1] == expected_deep_link),
        "valid ULID lens:// deep-link must be passed to --sign-in-url: {ulid_args:?}"
    );
    assert!(
        ulid_args
            .windows(2)
            .any(|w| w[0] == "--reason" && w[1] == "Work Google (agy) needs sign-in"),
        "reason must read '<Label> (<harness>) needs sign-in' without raw id: {ulid_args:?}"
    );
    assert!(
        !ulid_args
            .windows(2)
            .any(|w| w[0] == "--reason" && w[1].contains("acc_")),
        "reason must never expose a raw account id"
    );

    // Verify exact Lens allowlist validation helper directly.
    assert!(nexus::daemon::auth_sign_in::is_valid_lens_account_sign_in_url(&expected_deep_link));
    for bad in [
        format!("{expected_deep_link}&extra=1"),
        format!("{expected_deep_link}#frag"),
        "lens://settings/accounts?action=sign_in&harness=unknown&accountId=acc_01MA4YHMDMG13N000000000000".to_string(),
        "lens://settings/accounts?accountId=acc_01MA4YHMDMG13N000000000000&action=sign_in&harness=agy".to_string(),
        "lens://settings/accounts?action=sign_in&harness=agy&accountId=acc_short".to_string(),
    ] {
        assert!(
            !nexus::daemon::auth_sign_in::is_valid_lens_account_sign_in_url(&bad),
            "must reject non-allowlisted deep-link: {bad}"
        );
    }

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
    // 6. Account probe gating: unattached signed-out account MUST NOT emit a Needs-you card;
    //    attached account emits ONE system-attributed card with label + allowlisted lens:// URL.
    let probe_account_id = "acc_01MA4YHMDMG13N000000000000";
    let affected_unattached = nexus::daemon::auth_sign_in::report_sign_in_for_account(
        &state,
        "agy",
        probe_account_id,
        Some("Work Google"),
        Some("OAuth session expired"),
        None,
        None,
    )
    .await;
    assert!(affected_unattached.is_empty());
    tokio::time::sleep(Duration::from_millis(150)).await;
    let lines_after_unattached = fs::read_to_string(&log_file)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count();
    assert_eq!(
        lines_after_unattached, 8,
        "unattached signed-out account must never raise a Needs-you card"
    );

    // Attach one agent to the account via AccountBindings::sync -> emits one system card.
    {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine as _;
        use ed25519_dalek::{Signer, SigningKey};
        use nexus_store::repos::session_bindings::operator_key_fingerprint;
        use nexus_store::repos::{
            canonical_account_attachments_message, AccountBindingStatus, AccountBindings,
            AccountProfileMode, ResolvedHarnessAccountInput, SignedAccountAttachmentsPayload,
        };
        use std::collections::BTreeMap;

        let sk = SigningKey::from_bytes(&[7u8; 32]);
        let pk = sk.verifying_key().to_bytes();
        let mut by_h = BTreeMap::new();
        by_h.insert("antigravity".into(), probe_account_id.to_string());
        let mut signed = SignedAccountAttachmentsPayload {
            by_harness: by_h,
            version: 1,
            updated_at: "2026-12-22T00:00:00Z".into(),
            signed_by: operator_key_fingerprint(&pk),
            signature: String::new(),
        };
        let msg = canonical_account_attachments_message("agt_rover", &signed).unwrap();
        signed.signature = URL_SAFE_NO_PAD.encode(sk.sign(&msg).to_bytes());

        let mut resolved = BTreeMap::new();
        resolved.insert(
            "antigravity".into(),
            ResolvedHarnessAccountInput {
                profile_mode: AccountProfileMode::HostDefault,
                env_overrides: BTreeMap::new(),
                env_unset: Vec::new(),
                expected_handle: Some("work@example.com".into()),
                proxy_url: None,
                status: AccountBindingStatus::Active,
            },
        );
        AccountBindings::new(&store)
            .sync(
                "agt_rover",
                "accounts",
                &signed,
                &resolved,
                &pk,
                tmp.path(),
                nexus_common::now(),
            )
            .await
            .unwrap();
    }

    // Attached agent that is stopped and has NO waiting messages/commands MUST NOT raise a card.
    let affected_idle_attached = nexus::daemon::auth_sign_in::report_sign_in_for_account(
        &state,
        "agy",
        probe_account_id,
        Some("Work Google"),
        Some("OAuth session expired"),
        None,
        None,
    )
    .await;
    assert!(affected_idle_attached.is_empty());
    tokio::time::sleep(Duration::from_millis(150)).await;
    let lines_after_idle_attached = fs::read_to_string(&log_file)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count();
    assert_eq!(
        lines_after_idle_attached, 8,
        "stopped bound agent with no waiting work must not raise a Needs-you card"
    );

    // Enqueue a pending message for the stopped bound agent -> now a waiting message IS blocked
    // by this signed-out account, so ONE system-attributed card naming the account is raised.
    let waiting_msg_id = nexus_contracts::MessageId("m_waiting_sign_in_test".into());
    store
        .conn
        .execute(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, state, delivery_timing)
             VALUES ('if_waiting_1', ?1, NULL, 'agt_rover', 'pending', 'yield_turn')",
            libsql::params![waiting_msg_id.0.as_str()],
        )
        .await
        .unwrap();

    let affected_attached = nexus::daemon::auth_sign_in::report_sign_in_for_account(
        &state,
        "agy",
        probe_account_id,
        Some("Work Google"),
        Some("OAuth session expired"),
        None,
        None,
    )
    .await;
    assert!(affected_attached.is_empty());
    let all_with_probe = wait_for_log_lines(&log_file, 9).await;
    let probe_call = all_with_probe.last().unwrap();
    assert_eq!(probe_call["who_env"].as_str(), Some("nexus"));
    let probe_argv: Vec<&str> = probe_call["argv"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(probe_argv.windows(2).any(|w| w == ["--who", "nexus"]));
    assert!(probe_argv
        .windows(2)
        .any(|w| w == ["--reason", "Work Google (agy) needs sign-in"]));
    let expected_url =
        format!("lens://settings/accounts?action=sign_in&harness=agy&accountId={probe_account_id}");
    assert!(probe_argv
        .windows(2)
        .any(|w| w == ["--sign-in-url", expected_url.as_str()]));
    let probe_meta_raw = probe_argv
        .windows(2)
        .find(|w| w[0] == "--metadata")
        .map(|w| w[1])
        .unwrap();
    let probe_meta: serde_json::Value = serde_json::from_str(probe_meta_raw).unwrap();
    assert_eq!(probe_meta["requesterKind"], "system");
    assert_eq!(probe_meta["source"], "nexus");
    assert_eq!(probe_meta["accountLabel"], "Work Google");
    assert_eq!(probe_meta["accountId"], probe_account_id);
    assert_eq!(probe_meta["accountRef"], probe_account_id);
    assert_eq!(probe_meta["affectedAgents"], serde_json::json!(["rover"]));

    // Clear the in_flight row and verify session-targeted pending command_intents
    // (carrying $.expectedSessionId without $.agentId/$.name) ALSO trigger the card,
    // even when an unrelated malformed request_json row exists in command_intents.
    store
        .conn
        .execute(
            "DELETE FROM in_flight WHERE in_flight_id = 'if_waiting_1'",
            (),
        )
        .await
        .unwrap();
    let now_ms = nexus_common::now();
    store
        .identity_conn()
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at)
             VALUES ('s_rover_runtime_prev', 'agt_rover', 'agy', 0, ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at)
             VALUES ('cmd_malformed_1', 'harness.revive', 'pending', 'default', 'operator', '{not-json', ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at)
             VALUES ('cmd_session_prompt_1', 'harness.prompt', 'pending', 'default', 'operator', '{\"expectedSessionId\":\"s_rover_runtime_prev\",\"text\":\"hi\"}', ?1)",
            libsql::params![now_ms],
        )
        .await
        .unwrap();

    let affected_session_intent = nexus::daemon::auth_sign_in::report_sign_in_for_account(
        &state,
        "agy",
        probe_account_id,
        Some("Work Google"),
        Some("OAuth session expired"),
        None,
        None,
    )
    .await;
    assert!(affected_session_intent.is_empty());
    let all_with_session_intent = wait_for_log_lines(&log_file, 10).await;
    let session_call = all_with_session_intent.last().unwrap();
    let session_argv: Vec<&str> = session_call["argv"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(session_argv
        .windows(2)
        .any(|w| w == ["--reason", "Work Google (agy) needs sign-in"]));
    let session_meta_raw = session_argv
        .windows(2)
        .find(|w| w[0] == "--metadata")
        .map(|w| w[1])
        .unwrap();
    let session_meta: serde_json::Value = serde_json::from_str(session_meta_raw).unwrap();
    assert_eq!(session_meta["affectedAgents"], serde_json::json!(["rover"]));
}

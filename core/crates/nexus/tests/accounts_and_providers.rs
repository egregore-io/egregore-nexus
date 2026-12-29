//! T-1939 stability scenarios (Nexus Core & Daemon — Accounts & Providers):
//! - A1: Login expires mid-turn: reactive refresh succeeds, or unrefreshable 401 raises a
//!       Needs-you sign-in card and clears once re-authenticated.
//! - A2: Quota exhausted, provider 429, and outage (503/network): clear status, NEVER stuck busy.
//! - A3: Two accounts on one machine: strictly isolated credential homes & handles, zero bleed.
//! - A4: Usage attributed to the account actually used (including across mid-session live swap).
//!
//! All tests run strictly inside isolated in-memory stores / temp directories with zero access
//! to live `~/.nexus` or port 4100.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::plugin_registry::{add_plugin, ExtensionPointKind, PLUGIN_MANIFEST_FILENAME};
use nexus::daemon::account_launch::{
    resolve_launch_account_with_proxy_context, ProxyLaunchContext,
};
use nexus::daemon::auth_sign_in::{self, sign_in_dedupe_key};
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus::daemon::quota_exhausted;
use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, GatewayProjectionKind, Kind,
    Locality, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "nexus-proxy".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: Some("local:operator".into()),
    }
}

async fn seed_agent_session(
    store: &Store,
    agent_id: &str,
    session_id: &str,
    name: &str,
    harness: &str,
    transport: &str,
    presence: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some("/tmp".into()),
            transport: Some(transport.into()),
            presence: Some(presence.into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            kind: "agent".into(),
            name: Some(name.into()),
            project: "default".into(),
            client_key: None,
            agent: Some(harness.into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            cwd: Some("/tmp".into()),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET presence = ?1 WHERE session_id = ?2",
            (presence, session_id),
        )
        .await
        .unwrap();
}

async fn wait_until_file_contains(path: &Path, needle: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if fs::read_to_string(path)
            .unwrap_or_default()
            .contains(needle)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for {} to contain {:?}; contents:\n{}",
        path.display(),
        needle,
        fs::read_to_string(path).unwrap_or_default()
    );
}

/// T-1939 A1: Login expires mid-turn — reactive refresh keeps the turn running seamlessly,
/// while an unrefreshable 401 raises a real Needs-you sign-in card and clears once signed in.
#[tokio::test]
async fn a1_login_expires_mid_turn_refresh_or_needs_you_sign_in_card() {
    let dir = tempfile::tempdir().unwrap();
    let lens_cli_log = dir.path().join("lens-cli-a1.log");
    let fake_cli = dir.path().join("lens-cli");
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\n",
            lens_cli_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

    let prev_cli = std::env::var_os("NEXUS_LENS_CLI_BIN");
    unsafe {
        std::env::set_var("NEXUS_LENS_CLI_BIN", &fake_cli);
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    // Let boot's initial_presence pass finish on the empty DB before seeding live test sessions.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();

    // --- Branch 1: Reactive refresh succeeds mid-turn -> stays online, zero Needs-you card ---
    seed_agent_session(
        &store,
        "agt_a1_refresh",
        "s_a1_refresh",
        "a1-refresh",
        "agy",
        "acp",
        "busy",
    )
    .await;

    let retry_ack = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "credential_retry_after_401".into(),
            agent_id: Some("agt_a1_refresh".into()),
            session_id: Some("s_a1_refresh".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_work".into()),
            account_login_handle: Some("work@example.com".into()),
            revision: Some(4),
            ..Default::default()
        },
    )
    .await
    .expect("ingest credential_retry_after_401");
    assert!(retry_ack.accepted);

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a1_refresh".into()),
            session_id: Some("s_a1_refresh".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_work".into()),
            account_login_handle: Some("work@example.com".into()),
            model: Some("gemini-4-neon".into()),
            status: Some(200),
            input_tokens: Some(120),
            output_tokens: Some(30),
            ..Default::default()
        },
    )
    .await
    .expect("ingest post-refresh usage_observed");

    state.reconcile_activity_liveness_once().await;
    let refresh_row = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_a1_refresh".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        refresh_row.presence.as_deref(),
        Some("online"),
        "reactive 401 refresh + 200 usage must keep agent healthy and non-busy"
    );
    assert!(
        !fs::read_to_string(&lens_cli_log)
            .unwrap_or_default()
            .contains("s_a1_refresh"),
        "successful reactive refresh must NOT raise a Needs-you sign-in card"
    );

    // --- Branch 2: Unrefreshable 401 mid-turn -> raises Needs-you card + presence=needs_setup ---
    seed_agent_session(
        &store,
        "agt_a1_expired",
        "s_a1_expired",
        "a1-expired",
        "claude",
        "acp",
        "busy",
    )
    .await;

    let auth_ack = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a1_expired".into()),
            session_id: Some("s_a1_expired".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            account_ref: Some("acc_claude_exp".into()),
            account_login_handle: Some("expired@example.com".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some(
                "HTTP 401 Unauthorized: OAuth refresh token revoked (invalid_grant)".into(),
            ),
            ..Default::default()
        },
    )
    .await
    .expect("ingest proxy_error 401 auth");
    assert!(auth_ack.accepted);

    let expired_row = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_a1_expired".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        expired_row.presence.as_deref(),
        Some("needs_setup"),
        "unrefreshable 401 must flip presence to needs_setup (never stuck busy)"
    );

    let dedupe = sign_in_dedupe_key(
        "claude",
        Some("acc_claude_exp"),
        &SessionId("s_a1_expired".into()),
    );
    wait_until_file_contains(&lens_cli_log, &dedupe, Duration::from_secs(5)).await;

    // Subsequent authenticated request resolves the Needs-you card and returns online.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a1_expired".into()),
            session_id: Some("s_a1_expired".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            account_ref: Some("acc_claude_exp".into()),
            model: Some("claude-sonnet-4-6".into()),
            status: Some(200),
            input_tokens: Some(50),
            output_tokens: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let recovered_row = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_a1_expired".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered_row.presence.as_deref(), Some("online"));

    match prev_cli {
        Some(v) => unsafe { std::env::set_var("NEXUS_LENS_CLI_BIN", v) },
        None => unsafe { std::env::remove_var("NEXUS_LENS_CLI_BIN") },
    }
}

/// T-1939 A2: Quota exhausted, transient provider 429, and provider outage (503 / network)
/// all report clear status and NEVER leave the agent stuck in `busy`.
#[tokio::test]
async fn a2_quota_exhausted_provider_429_and_outage_clear_status_no_stuck_busy() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();
    let t0 = nexus_common::now();

    // 1. Quota exhausted (429 RESOURCE_EXHAUSTED) -> presence=quota_exhausted, NEVER busy.
    let sid_quota = SessionId("s_a2_quota".into());
    seed_agent_session(
        &store,
        "agt_a2_quota",
        &sid_quota.0,
        "a2-quota",
        "agy",
        "acp",
        "busy",
    )
    .await;
    // Mark an in-flight proxy request first (the exact state that could otherwise wedge busy).
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "input_seen".into(),
            agent_id: Some("agt_a2_quota".into()),
            session_id: Some(sid_quota.0.clone()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let q_ack = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a2_quota".into()),
            session_id: Some(sid_quota.0.clone()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            model: Some("gemini-4-neon".into()),
            status: Some(429),
            error_kind: Some("rate_limit".into()),
            retry_after_ms: Some(120_000),
            reason: Some("RESOURCE_EXHAUSTED: daily quota exhausted".into()),
            ts: Some(t0),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(q_ack.accepted);

    let tracked = quota_exhausted::active_for_session(&sid_quota)
        .expect("quota exhaustion must be tracked with attribution");
    assert_eq!(tracked.account_ref.as_deref(), Some("acc_personal"));
    assert_eq!(tracked.model.as_deref(), Some("gemini-4-neon"));
    assert!(tracked.reset_at.is_some());

    state.reconcile_activity_liveness_once().await;
    let q_row = Sessions::new(&store)
        .find_by_session_id(&sid_quota)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        q_row.presence.as_deref(),
        Some("quota_exhausted"),
        "quota-exhausted agent must report quota_exhausted, NEVER busy"
    );

    // Stale usage_observed at or before detected_at_ms must NOT prematurely clear quota exhaustion.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a2_quota".into()),
            session_id: Some(sid_quota.0.clone()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            model: Some("gemini-4-neon".into()),
            status: Some(200),
            input_tokens: Some(1),
            output_tokens: Some(1),
            ts: Some(t0),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        quota_exhausted::active_for_session(&sid_quota).is_some(),
        "stale usage_observed <= detected_at_ms must not clear active quota exhaustion"
    );

    // Clear once quota recovers and a strictly newer usage_observed arrives.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a2_quota".into()),
            session_id: Some(sid_quota.0.clone()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            model: Some("gemini-4-neon".into()),
            status: Some(200),
            input_tokens: Some(10),
            output_tokens: Some(5),
            ts: Some(t0 + 1_000),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(quota_exhausted::active_for_session(&sid_quota).is_none());
    quota_exhausted::clear_tracked_only(&sid_quota);

    // 2. Transient provider 429 (`rate_limit_wait`) followed by completion -> clear status, returns online.
    let sid_429 = SessionId("s_a2_429".into());
    seed_agent_session(
        &store,
        "agt_a2_429",
        &sid_429.0,
        "a2-429",
        "claude",
        "acp",
        "busy",
    )
    .await;
    let wait_ack = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "rate_limit_wait".into(),
            agent_id: Some("agt_a2_429".into()),
            session_id: Some(sid_429.0.clone()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            account_ref: Some("acc_work".into()),
            status: Some(429),
            retry_count: Some(1),
            wait_ms: Some(1_500),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(wait_ack.accepted);
    assert_eq!(wait_ack.state, "waiting");

    // Once retry succeeds, usage_observed clears the in-flight proxy latch -> reconcile flips to online.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a2_429".into()),
            session_id: Some(sid_429.0.clone()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            account_ref: Some("acc_work".into()),
            model: Some("claude-sonnet-4-6".into()),
            status: Some(200),
            input_tokens: Some(20),
            output_tokens: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    state.reconcile_activity_liveness_once().await;
    let row_429 = Sessions::new(&store)
        .find_by_session_id(&sid_429)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_429.presence.as_deref(), Some("online"));

    // 3. Provider outage (HTTP 503 overload AND network connection-refused) -> NEVER stuck busy.
    for (tag, status, err_kind, reason) in [
        (
            "503",
            Some(503),
            "overload",
            "upstream 503 Service Unavailable",
        ),
        ("net", None, "network", "ECONNREFUSED upstream unreachable"),
    ] {
        let sid = SessionId(format!("s_a2_outage_{tag}"));
        let aid = format!("agt_a2_outage_{tag}");
        seed_agent_session(
            &store,
            &aid,
            &sid.0,
            &format!("a2-{tag}"),
            "codex",
            "acp",
            "busy",
        )
        .await;
        // Start in-flight proxy request.
        state
            .activity_liveness
            .record_proxy_request_seen(&sid.0, nexus_common::now());

        let err_ack = ingest_proxy_event(
            &state,
            &caller,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some(aid),
                session_id: Some(sid.0.clone()),
                provider: Some("openai".into()),
                harness: Some("codex".into()),
                account_ref: Some("acc_work".into()),
                status,
                error_kind: Some(err_kind.into()),
                reason: Some(reason.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(err_ack.accepted);
        assert_eq!(err_ack.state, "failed");

        // Reconcile immediately: proxy_error cleared in-flight request, so presence MUST leave busy.
        state.reconcile_activity_liveness_once().await;
        let row = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.presence.as_deref(),
            Some("online"),
            "provider outage ({tag}) must never leave agent stuck in busy"
        );
    }
}

async fn wire_state_with_multi_account_plugin(
    tmp_root: &Path,
    nexus_home: &Path,
    store: Arc<Store>,
    home_a: &Path,
    home_b: &Path,
) -> AppState {
    let pkg_dir = tmp_root.join("pkg-multi-accounts");
    let bin_dir = pkg_dir.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let script = bin_dir.join("fake-accounts.py");
    let script_body = format!(
        r#"#!/usr/bin/env python3
import json, sys
MAP = {{
    "agt_acct_a": {{
        "credentialScopeId": "acc_personal_a",
        "profileMode": "isolated",
        "expectedHandle": "personal-a@example.com",
        "envSet": {{"HOME": "{home_a}", "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_ph_a"}},
        "envOverrides": {{"HOME": "{home_a}", "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_ph_a"}},
        "envUnset": []
    }},
    "agt_acct_b": {{
        "credentialScopeId": "acc_work_b",
        "profileMode": "isolated",
        "expectedHandle": "work-b@example.com",
        "envSet": {{"HOME": "{home_b}", "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_ph_b"}},
        "envOverrides": {{"HOME": "{home_b}", "NEXUS_PROXY_PLACEHOLDER_TOKEN": "nx_ph_b"}},
        "envUnset": []
    }}
}}
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    params = req.get("params") or {{}}
    agent_id = params.get("agentId") or params.get("agent_id") or ""
    result = MAP.get(agent_id, {{}})
    print(json.dumps({{"jsonrpc": "2.0", "id": req.get("id"), "result": result}}), flush=True)
"#,
        home_a = home_a.display(),
        home_b = home_b.display(),
    );
    fs::write(&script, &script_body).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    let sha = format!("{:x}", Sha256::digest(script_body.as_bytes()));

    let manifest = json!({
        "schemaVersion": 2,
        "id": "accounts",
        "package": "@egregore/nexus-accounts",
        "displayName": "Accounts",
        "version": "0.3.0",
        "tier": "standard",
        "binary": "bin/fake-accounts.py",
        "files": { "bin/fake-accounts.py": sha },
        "provides": [{
            "point": "session.credentials",
            "rpc": "accounts.session_credentials",
            "transport": "worker",
            "order": 100,
            "timeoutMs": 5000,
            "failMode": "closed"
        }]
    });
    fs::write(
        pkg_dir.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let nexus_bin = std::path::PathBuf::from("nexus");
    add_plugin(
        nexus_home,
        pkg_dir.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("add multi-account plugin");

    let mut cfg = Config::default();
    cfg.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg).with_nexus_home(nexus_home.to_string_lossy());
    let enable = daemon_ipc::handle_request(
        &state,
        "test-ipc-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: uuid::Uuid::new_v4().to_string(),
            token: "test-ipc-token".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("operator".into()),
                project: "default".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
                runtime_id: Some("local-operator".into()),
                client_key: None,
                kind: Kind::Human,
                locality: Locality::Local,
                access: Some("local".into()),
                principal_id: Some("local:operator".into()),
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "plugin.enable".into(),
                params: json!({ "pluginId": "accounts", "yes": true }),
            },
        },
    )
    .await;
    assert!(enable.error.is_none(), "enable plugin: {:?}", enable.error);
    state
}

/// T-1939 A3: Two accounts on one machine — strictly isolated credential homes, tokens,
/// and expected handles per agent with zero cross-account or host credential bleed.
#[tokio::test]
async fn a3_two_accounts_on_one_machine_isolated_credentials_zero_bleed() {
    let dir = tempfile::tempdir().unwrap();
    let nexus_home = dir.path().join("nexus-home");
    let home_a = nexus_home.join("accounts/homes/acc_personal_a");
    let home_b = nexus_home.join("accounts/homes/acc_work_b");
    fs::create_dir_all(&home_a).unwrap();
    fs::create_dir_all(&home_b).unwrap();
    // Place distinct secret marker files inside each isolated home to verify zero path overlap.
    fs::write(home_a.join("account-marker"), "ACCOUNT_A_ONLY").unwrap();
    fs::write(home_b.join("account-marker"), "ACCOUNT_B_ONLY").unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    for (agent_id, acc_id, home, handle) in [
        (
            "agt_acct_a",
            "acc_personal_a",
            &home_a,
            "personal-a@example.com",
        ),
        ("agt_acct_b", "acc_work_b", &home_b, "work-b@example.com"),
    ] {
        let env_json = json!({ "HOME": home.to_string_lossy() }).to_string();
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings
                 (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
                  env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
                  signed_by, signature, updated_at)
                 VALUES (?1, 'antigravity', ?2, 'accounts', 'isolated', ?3,
                         '[]', ?4, 'active', 1, '2026-12-21T00:00:00Z',
                         'test', 'sig', 1797790000000)",
                (agent_id, acc_id, env_json, handle),
            )
            .await
            .unwrap();
    }

    let state = wire_state_with_multi_account_plugin(
        dir.path(),
        &nexus_home,
        store.clone(),
        &home_a,
        &home_b,
    )
    .await;
    assert!(state
        .plugin_runtime
        .has_enabled_point(ExtensionPointKind::SessionCredentials));

    let res_a = resolve_launch_account_with_proxy_context(
        &store,
        &nexus_home,
        "agt_acct_a",
        Some("s_acct_a"),
        "agy",
        Some(&state.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect("resolve account A");
    let res_b = resolve_launch_account_with_proxy_context(
        &store,
        &nexus_home,
        "agt_acct_b",
        Some("s_acct_b"),
        "agy",
        Some(&state.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect("resolve account B");

    assert_eq!(res_a.account_ref.as_deref(), Some("acc_personal_a"));
    assert_eq!(
        res_a.expected_handle.as_deref(),
        Some("personal-a@example.com")
    );
    assert_eq!(res_b.account_ref.as_deref(), Some("acc_work_b"));
    assert_eq!(res_b.expected_handle.as_deref(), Some("work-b@example.com"));

    // Spawn real child shells with each resolved env and prove strictly disjoint credential reads.
    let read_marker = |overrides: &[(String, String)]| -> String {
        let mut cmd = Command::new("/bin/sh");
        cmd.env_clear().args(["-c", "cat \"$HOME/account-marker\""]);
        for (k, v) in overrides {
            cmd.env(k, v);
        }
        let out = cmd.output().expect("spawn isolated child");
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    assert_eq!(read_marker(&res_a.env_overrides), "ACCOUNT_A_ONLY");
    assert_eq!(read_marker(&res_b.env_overrides), "ACCOUNT_B_ONLY");
}

/// T-1939 A4: Usage and live runtime login handle are attributed strictly to the account
/// actually used on each request, including across a mid-session live swap (A -> B -> A).
#[tokio::test]
async fn a4_usage_attributed_to_account_actually_used_across_live_swap() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state =
        AppState::wire_pty_with_gateway_stream(store.clone(), &Config::default(), Some(publisher));

    seed_agent_session(
        &store,
        "agt_a4_swap",
        "s_a4_swap",
        "a4-swap",
        "agy",
        "pty",
        "online",
    )
    .await;
    AgentRuntimes::new(&store)
        .set_account_login_handle("s_a4_swap", Some("personal@example.com"))
        .await
        .unwrap();
    while rx.try_recv().is_ok() {}

    let caller = local_operator();

    // 1. Live swap to work account: proxy reports usage_observed with work handle.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a4_swap".into()),
            session_id: Some("s_a4_swap".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_work".into()),
            account_login_handle: Some("work@example.com".into()),
            model: Some("gemini-4-neon".into()),
            status: Some(200),
            input_tokens: Some(300),
            output_tokens: Some(80),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let rt_work = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_a4_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rt_work.account_login_handle.as_deref(),
        Some("work@example.com"),
        "runtime must reflect the work account actually used"
    );

    // 2. Swap back to personal account: quota_observed updates attribution back to personal.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "quota_observed".into(),
            agent_id: Some("agt_a4_swap".into()),
            session_id: Some("s_a4_swap".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_personal".into()),
            account_login_handle: Some("personal@example.com".into()),
            windows: Some(vec![json!({
                "windowId": "five-hour",
                "usedPercent": 15,
                "remainingPercent": 85,
                "windowSeconds": 18000
            })]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let rt_personal = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_a4_swap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rt_personal.account_login_handle.as_deref(),
        Some("personal@example.com"),
        "runtime must switch attribution back to personal account when swapped back"
    );

    let mut projected_handles = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event } = frame {
            if event.kind == GatewayProjectionKind::RuntimeUpserted {
                projected_handles.push(
                    event
                        .payload
                        .get("accountLoginHandle")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                );
            }
        }
    }
    assert!(
        projected_handles.contains(&Some("work@example.com".to_string()))
            && projected_handles.contains(&Some("personal@example.com".to_string())),
        "Gateway stream projections must emit both live account attributions: {projected_handles:?}"
    );
}

#[tokio::test]
async fn a5_exhausted_provider_error_requeues_prompt_and_redelivers_on_provider_recovery_event_zero_timer(
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();
    let mut ws_rx = state.ws.subscribe();

    let sid_codex_agent = SessionId("s_a5_timber".into());
    let sid_sibling = SessionId("s_a5_sibling".into());
    seed_agent_session(
        &store,
        "agt_a5_timber",
        &sid_codex_agent.0,
        "Timber",
        "codex",
        "acp",
        "busy",
    )
    .await;
    seed_agent_session(
        &store,
        "agt_a5_sibling",
        &sid_sibling.0,
        "SiblingCodex",
        "codex",
        "acp",
        "online",
    )
    .await;

    let original_created_at = nexus_common::now() - 12_000;
    let commands = nexus_store::repos::CommandIntents::new(&store);
    let cmd_id = "cmd_a5_timber_prompt";
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: cmd_id.into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator User".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_timber_conn_err_1".into()),
            request_json: json!({
                "name": "Timber",
                "agentId": "agt_a5_timber",
                "expectedSessionId": sid_codex_agent.0,
                "clientMessageId": "cmsg_timber_conn_err_1",
                "message": "ship the usage ring fix"
            })
            .to_string(),
            created_at: original_created_at,
        })
        .await
        .unwrap();
    // Simulate prompt already handed off to harness before OpenAI connection error occurred.
    let claimed = commands
        .claim_next(nexus_common::now(), 60_000)
        .await
        .unwrap()
        .expect("expected pending prompt claim");
    assert_eq!(claimed.command_id, cmd_id);
    commands
        .mark_done(
            cmd_id,
            &json!({"delivered": false, "accepted": true, "receipt": "transport_written", "sessionId": sid_codex_agent.0, "clientMessageId": "cmsg_timber_conn_err_1"}).to_string(),
            nexus_common::now(),
        )
        .await
        .unwrap();

    // 1. Exhausted pre-byte OpenAI connection error (Timber 20:41-20:46 case) -> requeues prompt to
    //    `pending` preserving original `created_at` (1h DLQ clock) and `clientMessageId` (0 dupes),
    //    holds session event-driven with ZERO timer!
    let ack = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a5_timber".into()),
            session_id: Some(sid_codex_agent.0.clone()),
            client_message_id: Some("cmsg_timber_conn_err_1".into()),
            provider: Some("openai".into()),
            harness: Some("codex".into()),
            account_ref: Some("acc_openai_a5".into()),
            error_kind: Some("network".into()),
            retry_count: Some(3),
            mid_stream: Some(false),
            retries_exhausted: Some(true),
            ts: Some(nexus_common::now()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(ack.accepted);

    let requeued_row = commands
        .get(cmd_id)
        .await
        .unwrap()
        .expect("prompt row must exist");
    assert_eq!(
        requeued_row.status, "pending",
        "exhausted provider error must return user prompt to pending"
    );
    assert_eq!(
        requeued_row.created_at, original_created_at,
        "original created_at must be preserved so the 1h DLQ TTL clock still governs"
    );
    assert_eq!(
        requeued_row.idempotency_key.as_deref(),
        Some("cmsg_timber_conn_err_1"),
        "same clientMessageId prevents duplicate deliveries"
    );
    assert!(
        state.is_prompt_retry_held(&sid_codex_agent),
        "session must be held pending provider recovery (not re-claimed in a hot loop)"
    );
    assert!(
        state.next_prompt_retry_hold_remaining().is_none(),
        "provider recovery hold must be strictly event-driven with ZERO timer"
    );

    // DeliveryStatus frame carries clear failure reason + requeued metadata for Lens.
    let mut saw_requeued_delivery_status = false;
    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method == "agent.update" {
            if let Some(params) = notif.params {
                if params["kind"] == "delivery_status"
                    && params["data"]["clientMessageId"] == "cmsg_timber_conn_err_1"
                {
                    assert_eq!(params["data"]["state"], "failed");
                    assert_eq!(params["data"]["requeued"], true);
                    assert_eq!(params["data"]["retriesExhausted"], true);
                    assert_eq!(params["data"]["requeuedCommandId"], cmd_id);
                    assert_eq!(params["data"]["reason"], "openai connection error");
                    saw_requeued_delivery_status = true;
                }
            }
        }
    }
    assert!(
        saw_requeued_delivery_status,
        "expected DeliveryStatus with requeued=true and reason"
    );

    // 2. Sibling session completes a 200 OpenAI call (`usage_observed`) -> immediately releases
    //    Timber's hold and advances `command_intents_epoch()` so the queued prompt re-delivers!
    let epoch_before_recovery = store.command_intents_epoch();
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            agent_id: Some("agt_a5_sibling".into()),
            session_id: Some(sid_sibling.0.clone()),
            provider: Some("openai".into()),
            harness: Some("codex".into()),
            account_ref: Some("acc_openai_a5".into()),
            status: Some(200),
            input_tokens: Some(40),
            output_tokens: Some(10),
            ts: Some(nexus_common::now()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        !state.is_prompt_retry_held(&sid_codex_agent),
        "successful OpenAI usage_observed must immediately release Timber's provider recovery hold"
    );
    assert!(
        store.command_intents_epoch() > epoch_before_recovery,
        "releasing provider recovery hold must ring command_intents wake signal immediately"
    );

    // 3. Mid-stream drop (bytes already reached harness): mark done again, emit midStream=true ->
    //    MUST NOT auto-requeue, and MUST emit clear "(mid-stream)" reason for Lens Retry UI!
    commands
        .mark_done(
            cmd_id,
            &json!({"delivered": false, "accepted": true, "receipt": "transport_written", "sessionId": sid_codex_agent.0, "clientMessageId": "cmsg_timber_conn_err_1"}).to_string(),
            nexus_common::now(),
        )
        .await
        .unwrap();
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a5_timber".into()),
            session_id: Some(sid_codex_agent.0.clone()),
            client_message_id: Some("cmsg_timber_conn_err_1".into()),
            provider: Some("openai".into()),
            harness: Some("codex".into()),
            error_kind: Some("network".into()),
            mid_stream: Some(true),
            ts: Some(nexus_common::now()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let midstream_row = commands.get(cmd_id).await.unwrap().unwrap();
    assert_eq!(
        midstream_row.status, "done",
        "mid-stream drop after partial bytes reached harness must NOT silently auto-requeue"
    );
    assert!(!state.is_prompt_retry_held(&sid_codex_agent));
    let mut saw_midstream_err = false;
    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method == "agent.update" {
            if let Some(params) = notif.params {
                if params["kind"] == "delivery_status" && params["data"]["midStream"] == true {
                    assert_eq!(
                        params["data"]["reason"],
                        "openai connection error (mid-stream)"
                    );
                    assert!(params["data"].get("requeued").is_none());
                    saw_midstream_err = true;
                }
            }
        }
    }
    assert!(
        saw_midstream_err,
        "mid-stream drop must emit DeliveryStatus with midStream=true"
    );
}

#[tokio::test]
async fn a6_oauth_token_revoked_raises_sign_in_card_requeues_prompt_and_auto_redelivers_on_sign_in()
{
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();

    // 1. Detection covers Claude, Codex, and agy for OAuth token revoked, invalid_grant, and 401.
    for (harness, sample) in [
        (
            "claude",
            "Error: OAuth token has been revoked. Please run /login",
        ),
        (
            "codex",
            "401 Unauthorized: invalid_grant (refresh token revoked)",
        ),
        ("agy", "authentication_error: oauth token revoked"),
    ] {
        let sid = SessionId(format!("s_detect_{harness}"));
        let req = auth_sign_in::detect_sign_in_required(
            harness,
            &sid,
            Some("agt_detect"),
            Some("acc_work"),
            Some(sample),
            None,
            None,
        )
        .unwrap_or_else(|| panic!("{harness} must detect OAuth revocation from: {sample}"));
        let args = auth_sign_in::build_attention_request_args(&req);
        assert!(args.contains(&"--action-kind".to_string()));
        assert!(args.contains(&"sign_in".to_string()));
        assert!(
            !args.contains(&"--sign-in-url".to_string()),
            "non-http lens:// fallback must never be passed to --sign-in-url"
        );
    }
    let pty_req = auth_sign_in::detect_blocking_pty_sign_in_screen(
        "claude",
        &SessionId("s_pty_revoked".into()),
        Some("agt_triage"),
        Some("acc_claude"),
        "OAuth token revoked. Run /login to re-authenticate.",
    );
    assert!(
        pty_req.is_some(),
        "headed Claude PTY showing OAuth token revoked must trigger sign-in card"
    );

    // 2. End-to-end: Claude session receives proxy 401 auth failure after user prompt ->
    //    raises sign-in card naming agent + account, returns prompt to `pending`, holds until
    //    Owner signs in, and auto-redelivers when `clear_sign_in_if_active` fires!
    let sid_coordinator = SessionId("s_a6_triage".into());
    seed_agent_session(
        &store,
        "agt_a6_triage",
        &sid_coordinator.0,
        "Triage",
        "claude",
        "pty",
        "busy",
    )
    .await;
    AgentRuntimes::new(&store)
        .set_account_login_handle(&sid_coordinator.0, Some("operator@example.com"))
        .await
        .unwrap();

    let created_at = nexus_common::now() - 8_000;
    let commands = nexus_store::repos::CommandIntents::new(&store);
    let cmd_id = "cmd_a6_triage_prompt";
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: cmd_id.into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator User".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_triage_oauth_1".into()),
            request_json: json!({
                "name": "Triage",
                "agentId": "agt_a6_triage",
                "expectedSessionId": sid_coordinator.0,
                "clientMessageId": "cmsg_triage_oauth_1",
                "message": "check the release queue"
            })
            .to_string(),
            created_at,
        })
        .await
        .unwrap();
    commands
        .mark_done(
            cmd_id,
            &json!({"delivered": false, "accepted": true, "receipt": "transport_written", "sessionId": sid_coordinator.0, "clientMessageId": "cmsg_triage_oauth_1"}).to_string(),
            nexus_common::now(),
        )
        .await
        .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a6_triage".into()),
            session_id: Some(sid_coordinator.0.clone()),
            client_message_id: Some("cmsg_triage_oauth_1".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("OAuth token has been revoked".into()),
            ts: Some(nexus_common::now()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let s_row = Sessions::new(&store)
        .find_by_session_id(&sid_coordinator)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s_row.presence.as_deref(), Some("needs_setup"));

    let hold = state
        .provider_recovery_hold_for_session(&sid_coordinator.0)
        .expect("auth failure must hold prompt until operator sign-in");
    assert_eq!(
        hold.reason, "operator@example.com (claude) needs sign-in",
        "sign-in reason must name account label and harness without raw id: {}",
        hold.reason
    );

    let pending = commands.get(cmd_id).await.unwrap().unwrap();
    assert_eq!(pending.status, "pending");
    assert_eq!(pending.created_at, created_at);
    assert_eq!(
        pending.idempotency_key.as_deref(),
        Some("cmsg_triage_oauth_1")
    );

    // Operator completes /login in Lens session terminal -> clear_sign_in_if_active clears
    // needs_setup, releases the hold, and rings command_intents for automatic re-delivery!
    let epoch_before = store.command_intents_epoch();
    let cleared =
        auth_sign_in::clear_sign_in_if_active(&state, &sid_coordinator, "Sign-in screen cleared")
            .await;
    assert!(cleared);
    assert!(!state.is_prompt_retry_held(&sid_coordinator));
    assert!(store.command_intents_epoch() > epoch_before);
}

#[tokio::test]
async fn a7_revoked_token_single_card_per_account_dedupes_multiple_agents_and_resumes_all() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();
    let mut ws_rx = state.ws.subscribe();

    let sid_coordinator = SessionId("s_a7_triage".into());
    let sid_peer_agent = SessionId("s_a7_bravo".into());
    seed_agent_session(
        &store,
        "agt_a7_triage",
        &sid_coordinator.0,
        "Triage",
        "claude",
        "pty",
        "busy",
    )
    .await;
    seed_agent_session(
        &store,
        "agt_a7_bravo",
        &sid_peer_agent.0,
        "Bravo",
        "claude",
        "pty",
        "busy",
    )
    .await;

    let ts = nexus_common::now();
    for aid in ["agt_a7_triage", "agt_a7_bravo"] {
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings
                 (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json,
                  env_unset_json, expected_handle, status, attachments_version, updated_at_iso,
                  signed_by, signature, updated_at)
                 VALUES (?1, 'claude', 'acc_claude_shared', 'accounts', 'isolated', '{}',
                         '[]', 'operator@example.com', 'active', 1, '2026-12-21T00:00:00Z',
                         'test', 'sig', ?2)",
                (aid, ts),
            )
            .await
            .unwrap();
    }

    let commands = nexus_store::repos::CommandIntents::new(&store);
    for (cmd_id, aid, sid, name, cid) in [
        (
            "cmd_a7_triage",
            "agt_a7_triage",
            &sid_coordinator.0,
            "Triage",
            "cmsg_a7_triage_1",
        ),
        (
            "cmd_a7_bravo",
            "agt_a7_bravo",
            &sid_peer_agent.0,
            "Bravo",
            "cmsg_a7_bravo_1",
        ),
    ] {
        commands
            .insert_pending(nexus_store::repos::NewCommandIntent {
                command_id: cmd_id.into(),
                kind: nexus_store::command_kinds::harness::PROMPT.into(),
                project: "default".into(),
                caller_name: "Operator User".into(),
                caller_session_id: None,
                caller_agent_id: None,
                caller_runtime_id: None,
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("human".into()),
                caller_tier: Some("admin".into()),
                idempotency_key: Some(cid.into()),
                request_json: json!({
                    "name": name,
                    "agentId": aid,
                    "expectedSessionId": sid,
                    "clientMessageId": cid,
                    "message": "resume work"
                })
                .to_string(),
                created_at: ts - 5_000,
            })
            .await
            .unwrap();
        commands
            .mark_done(
                cmd_id,
                &json!({"delivered": false, "accepted": true, "receipt": "transport_written", "sessionId": sid, "clientMessageId": cid}).to_string(),
                ts,
            )
            .await
            .unwrap();
    }

    // 1. Triage hits 401 with provider="anthropic", harness=None, account_ref=email handle ->
    //    must canonicalize to single-card key `sign-in:claude:acc_claude_shared` (T-1736 aligned).
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a7_triage".into()),
            session_id: Some(sid_coordinator.0.clone()),
            client_message_id: Some("cmsg_a7_triage_1".into()),
            provider: Some("anthropic".into()),
            harness: None,
            account_ref: Some("operator@example.com".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("OAuth token has been revoked".into()),
            ts: Some(ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // 2. Bravo (bound to the SAME account) hits 401 with harness="claude-code", account_ref=None ->
    //    must resolve to the EXACT SAME `sign-in:claude:acc_claude_shared` key.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_a7_bravo".into()),
            session_id: Some(sid_peer_agent.0.clone()),
            client_message_id: Some("cmsg_a7_bravo_1".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude-code".into()),
            account_ref: None,
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("OAuth token revoked".into()),
            ts: Some(ts + 100),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Both sessions marked needs_setup, both prompts requeued and held.
    for (sid, cmd_id) in [
        (&sid_coordinator, "cmd_a7_triage"),
        (&sid_peer_agent, "cmd_a7_bravo"),
    ] {
        let row = Sessions::new(&store)
            .find_by_session_id(sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.presence.as_deref(), Some("needs_setup"));
        assert!(state.is_prompt_retry_held(sid));
        let cmd = commands.get(cmd_id).await.unwrap().unwrap();
        assert_eq!(cmd.status, "pending");
    }

    // Both WS sign_in_required events share the exact canonical per-account dedupe key.
    let mut sign_in_keys = Vec::new();
    let mut saw_aggregated_agents = false;
    while let Ok(ev) = ws_rx.try_recv() {
        if let Some(params) = ev.params.as_ref() {
            let data = params.get("data").unwrap_or(params);
            if data.get("kind").and_then(|v| v.as_str()) == Some("sign_in_required") {
                if let Some(dk) = data.get("dedupeKey").and_then(|v| v.as_str()) {
                    sign_in_keys.push(dk.to_string());
                }
                if let Some(arr) = data.get("affectedAgents").and_then(|v| v.as_array()) {
                    let names: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
                    if names == vec!["Bravo", "Triage"] {
                        saw_aggregated_agents = true;
                    }
                }
            }
        }
    }
    assert_eq!(
        sign_in_keys,
        vec![
            "sign-in:claude:acc_claude_shared".to_string(),
            "sign-in:claude:acc_claude_shared".to_string()
        ],
        "all sessions bound to the same account must share single card key sign-in:<harness>:<account_id>"
    );
    assert!(
        saw_aggregated_agents,
        "second affected agent on same account must aggregate affectedAgents on the single card"
    );

    // Clearing sign-in on one session clears needs_setup + releases holds for BOTH sessions!
    let epoch_before = store.command_intents_epoch();
    assert!(
        auth_sign_in::clear_sign_in_if_active(
            &state,
            &sid_coordinator,
            "Account verified signed in"
        )
        .await
    );
    assert!(store.command_intents_epoch() > epoch_before);
    for sid in [&sid_coordinator, &sid_peer_agent] {
        let row = Sessions::new(&store)
            .find_by_session_id(sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.presence.as_deref(), Some("online"));
        assert!(!state.is_prompt_retry_held(sid));
    }
}

#[tokio::test]
async fn provider_error_with_empty_client_message_id_never_requeues_delivered_prompt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();
    let mut ws_rx = state.ws.subscribe();

    let sid = SessionId("s_uncorrelated_requeue_guard".into());
    seed_agent_session(
        &store,
        "agt_uncorrelated_guard",
        &sid.0,
        "Worker",
        "claude",
        "pty",
        "online",
    )
    .await;

    let ts = nexus_common::now();
    let commands = nexus_store::repos::CommandIntents::new(&store);
    let cmd_id = "cmd_already_delivered_prompt";
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: cmd_id.into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_delivered_prompt_1".into()),
            request_json: json!({
                "name": "Worker",
                "agentId": "agt_uncorrelated_guard",
                "expectedSessionId": sid.0,
                "clientMessageId": "cmsg_delivered_prompt_1",
                "message": "already delivered message"
            })
            .to_string(),
            created_at: ts - 15_000,
        })
        .await
        .unwrap();
    let claimed = commands
        .claim_next(ts - 14_000, 60_000)
        .await
        .unwrap()
        .expect("expected pending prompt claim");
    assert_eq!(claimed.command_id, cmd_id);
    commands
        .mark_done(
            cmd_id,
            &json!({
                "delivered": true,
                "sessionId": sid.0,
                "clientMessageId": "cmsg_delivered_prompt_1"
            })
            .to_string(),
            ts - 13_000,
        )
        .await
        .unwrap();

    // Reproduces live provider connection error whose proxy event has an empty client_message_id
    // (and also missing client_message_id) after an already-delivered prompt in the last hour.
    for empty_cid in [Some(String::new()), Some("   ".into()), None] {
        let ack = ingest_proxy_event(
            &state,
            &caller,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some("agt_uncorrelated_guard".into()),
                session_id: Some(sid.0.clone()),
                client_message_id: empty_cid,
                provider: Some("anthropic".into()),
                harness: Some("claude".into()),
                error_kind: Some("network".into()),
                retry_count: Some(3),
                mid_stream: Some(false),
                retries_exhausted: Some(true),
                ts: Some(ts),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(ack.accepted);

        let row = commands
            .get(cmd_id)
            .await
            .unwrap()
            .expect("delivered prompt row must exist");
        assert_eq!(
            row.status, "done",
            "uncorrelated provider error with empty/missing client_message_id must NEVER requeue a delivered prompt"
        );
        assert!(
            !state.is_prompt_retry_held(&sid),
            "uncorrelated provider error must NOT install a provider recovery hold"
        );
    }

    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method == "agent.update" {
            if let Some(params) = notif.params {
                if params["kind"] == "delivery_status" {
                    assert_ne!(
                        params["data"]["requeued"],
                        json!(true),
                        "uncorrelated provider error must never emit requeued=true"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn provider_error_never_requeues_prompt_already_confirmed_in_context_or_pact_recorded() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();

    let sid = SessionId("s_confirmed_delivery_guard".into());
    seed_agent_session(
        &store,
        "agt_confirmed_guard",
        &sid.0,
        "Worker",
        "claude",
        "pty",
        "busy",
    )
    .await;

    let ts = nexus_common::now();
    let commands = nexus_store::repos::CommandIntents::new(&store);

    // Case A: Prompt already confirmed delivered (`delivered: true`) in command_intents.
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_confirmed_durable".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_confirmed_durable".into()),
            request_json: json!({
                "name": "Worker",
                "agentId": "agt_confirmed_guard",
                "expectedSessionId": sid.0,
                "clientMessageId": "cmsg_confirmed_durable",
                "message": "durable confirmed prompt"
            })
            .to_string(),
            created_at: ts - 10_000,
        })
        .await
        .unwrap();
    commands
        .mark_done(
            "cmd_confirmed_durable",
            &json!({
                "delivered": true,
                "sessionId": sid.0,
                "clientMessageId": "cmsg_confirmed_durable"
            })
            .to_string(),
            ts - 9_000,
        )
        .await
        .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_confirmed_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_confirmed_durable".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            error_kind: Some("network".into()),
            mid_stream: Some(false),
            retries_exhausted: Some(true),
            ts: Some(ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        commands.get("cmd_confirmed_durable").await.unwrap().unwrap().status,
        "done",
        "prompt already marked delivered=true must NEVER be requeued even with matching client_message_id"
    );
    assert!(!state.is_prompt_retry_held(&sid));

    // Case B: Unconfirmed transport_written prompt receives `pact_recorded` (in_context) ->
    // subsequent correlated proxy_error must NOT requeue it.
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_pact_recorded".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_pact_recorded".into()),
            request_json: json!({
                "name": "Worker",
                "agentId": "agt_confirmed_guard",
                "expectedSessionId": sid.0,
                "clientMessageId": "cmsg_pact_recorded",
                "message": "recorded in pact"
            })
            .to_string(),
            created_at: ts - 5_000,
        })
        .await
        .unwrap();
    commands
        .mark_done(
            "cmd_pact_recorded",
            &json!({
                "delivered": false,
                "accepted": true,
                "receipt": "transport_written",
                "sessionId": sid.0,
                "clientMessageId": "cmsg_pact_recorded"
            })
            .to_string(),
            ts - 4_000,
        )
        .await
        .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "pact_recorded".into(),
            agent_id: Some("agt_confirmed_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_pact_recorded".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            ts: Some(ts - 3_000),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_confirmed_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_pact_recorded".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            error_kind: Some("network".into()),
            mid_stream: Some(false),
            retries_exhausted: Some(true),
            ts: Some(ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        commands
            .get("cmd_pact_recorded")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done",
        "prompt with pact_recorded (in_context) must NEVER be requeued"
    );
    assert!(!state.is_prompt_retry_held(&sid));

    // Case C: Unconfirmed transport_written prompt confirmed via proxy `input_seen` ->
    // subsequent correlated proxy_error must NOT requeue it.
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_input_seen_confirmed".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_input_seen_confirmed".into()),
            request_json: json!({
                "name": "Worker",
                "agentId": "agt_confirmed_guard",
                "expectedSessionId": sid.0,
                "clientMessageId": "cmsg_input_seen_confirmed",
                "message": "confirmed via proxy input_seen"
            })
            .to_string(),
            created_at: ts - 2_000,
        })
        .await
        .unwrap();
    commands
        .mark_done(
            "cmd_input_seen_confirmed",
            &json!({
                "delivered": false,
                "accepted": true,
                "receipt": "transport_written",
                "sessionId": sid.0,
                "clientMessageId": "cmsg_input_seen_confirmed"
            })
            .to_string(),
            ts - 1_500,
        )
        .await
        .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "input_seen".into(),
            agent_id: Some("agt_confirmed_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_input_seen_confirmed".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            ts: Some(ts - 1_000),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_confirmed_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_input_seen_confirmed".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            error_kind: Some("network".into()),
            mid_stream: Some(false),
            retries_exhausted: Some(true),
            ts: Some(ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        commands
            .get("cmd_input_seen_confirmed")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done",
        "prompt already confirmed via proxy input_seen must NEVER be requeued"
    );
    assert!(!state.is_prompt_retry_held(&sid));
}

#[tokio::test]
async fn auth_sign_in_requeue_requires_positive_correlation_and_unconfirmed_prompt() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = local_operator();

    let sid = SessionId("s_auth_requeue_guard".into());
    seed_agent_session(
        &store,
        "agt_auth_guard",
        &sid.0,
        "Worker",
        "claude",
        "pty",
        "busy",
    )
    .await;

    let ts = nexus_common::now();
    let commands = nexus_store::repos::CommandIntents::new(&store);
    commands
        .insert_pending(nexus_store::repos::NewCommandIntent {
            command_id: "cmd_auth_delivered".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Operator".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cmsg_auth_delivered".into()),
            request_json: json!({
                "name": "Worker",
                "agentId": "agt_auth_guard",
                "expectedSessionId": sid.0,
                "clientMessageId": "cmsg_auth_delivered",
                "message": "already delivered before auth error"
            })
            .to_string(),
            created_at: ts - 8_000,
        })
        .await
        .unwrap();
    commands
        .mark_done(
            "cmd_auth_delivered",
            &json!({
                "delivered": true,
                "sessionId": sid.0,
                "clientMessageId": "cmsg_auth_delivered"
            })
            .to_string(),
            ts - 7_000,
        )
        .await
        .unwrap();

    // 1. Auth 401 with empty client_message_id raises sign-in card but must NOT requeue delivered prompt.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_auth_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some(String::new()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("OAuth token has been revoked".into()),
            ts: Some(ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        commands
            .get("cmd_auth_delivered")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done",
        "auth sign-in with empty client_message_id must NOT requeue delivered prompt"
    );
    assert!(!state.is_prompt_retry_held(&sid));

    // 2. Auth 401 with matching client_message_id of already-delivered prompt must STILL not requeue.
    ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            agent_id: Some("agt_auth_guard".into()),
            session_id: Some(sid.0.clone()),
            client_message_id: Some("cmsg_auth_delivered".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            status: Some(401),
            error_kind: Some("auth".into()),
            reason: Some("OAuth token has been revoked".into()),
            ts: Some(ts + 100),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        commands
            .get("cmd_auth_delivered")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done",
        "auth sign-in must NOT requeue a prompt already marked delivered=true"
    );
    assert!(!state.is_prompt_retry_held(&sid));
}

#[tokio::test]
async fn quota_exhausted_persists_reset_across_restart_and_retries_unknown_on_next_message() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("quota_restart_recovery.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    cfg.revive_on_startup = false;
    let state_before = AppState::wire_pty(store.clone(), &cfg);
    state_before
        .wait_for_runtime_identity_ready()
        .await
        .unwrap();

    let now_ms = nexus_common::now();

    // 1. Session whose reset time passes while Nexus is down (250ms reset, 320ms downtime).
    let sid_passed = SessionId("s_quota_restart_passed".into());
    seed_agent_session(
        &store,
        "agt_quota_passed",
        &sid_passed.0,
        "quota-passed",
        "claude",
        "pty",
        "online",
    )
    .await;
    quota_exhausted::report_quota_exhausted(
        &state_before,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid_passed.clone(),
            agent_id: Some("agt_quota_passed".into()),
            agent_name: Some("quota-passed".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_a".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("5:09 AM".into()),
            retry_after_ms: Some(250),
            source: "tui_screen".into(),
            reason: "quota_exhausted".into(),
            detected_at_ms: now_ms,
        },
    )
    .await;

    // 2. Session whose reset time is still in the future (~1000ms from report, ~680ms after restart).
    let sid_future = SessionId("s_quota_restart_future".into());
    seed_agent_session(
        &store,
        "agt_quota_future",
        &sid_future.0,
        "quota-future",
        "claude",
        "pty",
        "online",
    )
    .await;
    quota_exhausted::report_quota_exhausted(
        &state_before,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid_future.clone(),
            agent_id: Some("agt_quota_future".into()),
            agent_name: Some("quota-future".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_b".into()),
            model: Some("claude-sonnet".into()),
            reset_at: Some("in 1s".into()),
            retry_after_ms: Some(1_200),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            detected_at_ms: now_ms,
        },
    )
    .await;

    // 3. Session with untimed quota exhaustion (no parseable reset time).
    let sid_untimed = SessionId("s_quota_restart_untimed".into());
    seed_agent_session(
        &store,
        "agt_quota_untimed",
        &sid_untimed.0,
        "quota-untimed",
        "claude",
        "acp",
        "online",
    )
    .await;
    quota_exhausted::report_quota_exhausted(
        &state_before,
        quota_exhausted::QuotaExhaustedInfo {
            session_id: sid_untimed.clone(),
            agent_id: Some("agt_quota_untimed".into()),
            agent_name: Some("quota-untimed".into()),
            harness: "claude".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_c".into()),
            model: Some("claude-sonnet".into()),
            reset_at: None,
            retry_after_ms: None,
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            detected_at_ms: now_ms - 30_000,
        },
    )
    .await;

    // 4. Legacy session written by an older version: durable presence = 'quota_exhausted'
    //    in SQLite with ZERO persisted quota record.
    let sid_legacy = SessionId("s_quota_restart_legacy".into());
    seed_agent_session(
        &store,
        "agt_quota_legacy",
        &sid_legacy.0,
        "quota-legacy",
        "claude",
        "acp",
        "quota_exhausted",
    )
    .await;

    // 5. Offline session that must stay offline (never flipped online on boot).
    let sid_offline = SessionId("s_quota_restart_offline".into());
    seed_agent_session(
        &store,
        "agt_quota_offline",
        &sid_offline.0,
        "quota-offline",
        "claude",
        "pty",
        "offline",
    )
    .await;

    // Simulate daemon shutdown + downtime during which sid_passed's reset time passes while
    // sid_future's reset time remains in the future.
    for sid in [
        &sid_passed,
        &sid_future,
        &sid_untimed,
        &sid_legacy,
        &sid_offline,
    ] {
        quota_exhausted::clear_tracked_only(sid);
    }
    drop(state_before);
    drop(store);
    tokio::time::sleep(Duration::from_millis(320)).await;

    let store_after = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store_after.migrate().await.unwrap();
    let state_after =
        AppState::wire_pty_for_daemon_boot(store_after.clone(), &cfg, None, None, true);
    state_after.wait_for_runtime_identity_ready().await.unwrap();
    for sid in [&sid_passed, &sid_future, &sid_untimed, &sid_legacy] {
        // Simulate surviving adopted runtimes registered before boot presume-dead runs.
        state_after.wake_session_loop_for_test(sid, "default").await;
        Sessions::new(&store_after)
            .touch_heartbeat(sid)
            .await
            .unwrap();
    }
    state_after.mark_proxy_boot_settled();

    // Boot/periodic presence reconciliation runs after restart.
    state_after.reconcile_stale_presence_once().await.unwrap();

    // (1) Passed reset time MUST be lifted to online on boot, and its stale TUI hint marked expired.
    let row_passed = Sessions::new(&store_after)
        .find_by_session_id(&sid_passed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_passed.presence.as_deref(),
        Some("online"),
        "quota_exhausted whose persisted reset time already passed during restart must lift on boot"
    );
    assert!(
        quota_exhausted::is_expired_reset_screen(&sid_passed, Some("5:09 AM")),
        "boot lift must mark the passed reset hint expired so a stale TUI banner cannot re-arm a 24h loop"
    );

    // (2) Future reset time MUST be restored and re-armed, stay held before reset,
    //     and lift automatically once elapsed.
    assert!(
        quota_exhausted::has_reset_timer(&sid_future),
        "future persisted reset time must re-arm its reset timer on boot"
    );
    assert!(
        !quota_exhausted::clear_for_next_message_retry(&state_after, &sid_future).await,
        "an armed future reset timer must NOT be bypassed by next-message retry"
    );
    for _ in 0..80 {
        let p = Sessions::new(&store_after)
            .find_by_session_id(&sid_future)
            .await
            .unwrap()
            .unwrap()
            .presence;
        if p.as_deref() == Some("online") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let row_future = Sessions::new(&store_after)
        .find_by_session_id(&sid_future)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_future.presence.as_deref(),
        Some("online"),
        "re-armed future reset timer must lift quota_exhausted automatically once reset time arrives"
    );

    // (3) Offline session MUST remain offline.
    let row_offline = Sessions::new(&store_after)
        .find_by_session_id(&sid_offline)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_offline.presence.as_deref(),
        Some("offline"),
        "offline session must never be flipped online by quota reconciliation"
    );

    // (4) Untimed and legacy older-version quota_exhausted sessions (no known reset time)
    //     MUST be tried again on the next message instead of staying stuck on quota_exhausted.
    let send_prompt = |agent_id: &str, sid: &SessionId, name: &str| {
        let req = nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: Some(nexus_contracts::rpc::RequestId::Num(1)),
            method: "prompt".into(),
            params: Some(json!({
                "agentId": agent_id,
                "name": name,
                "expectedSessionId": sid.0,
                "text": "retry after unknown quota reset",
            })),
        };
        nexus::daemon::routing::route_request(&state_after, Some(local_operator()), req)
    };
    let _ = send_prompt("agt_quota_untimed", &sid_untimed, "quota-untimed").await;
    let row_untimed = Sessions::new(&store_after)
        .find_by_session_id(&sid_untimed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_untimed.presence.as_deref(),
        Some("online"),
        "untimed quota_exhausted session must lift and try again on the next message"
    );

    let _ = send_prompt("agt_quota_legacy", &sid_legacy, "quota-legacy").await;
    let row_legacy = Sessions::new(&store_after)
        .find_by_session_id(&sid_legacy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_legacy.presence.as_deref(),
        Some("online"),
        "legacy older-version quota_exhausted session without persisted reset time must lift and try again on the next message"
    );

    for sid in [
        &sid_passed,
        &sid_future,
        &sid_untimed,
        &sid_legacy,
        &sid_offline,
    ] {
        quota_exhausted::clear_tracked_only(sid);
    }
}

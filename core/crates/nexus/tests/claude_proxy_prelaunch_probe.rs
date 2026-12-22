//! Regression tests verifying pre-launch account verification does not falsely reject
//! proxy-swapped Claude or Codex launches when placeholder tokens cause vendor status probes
//! (such as `claude auth status`) to omit the account email.

use nexus::daemon::account_launch::verify_harness_account_prelaunch;

#[cfg(unix)]
#[tokio::test]
async fn verify_prelaunch_skips_when_proxy_placeholder_token_is_set_and_enforces_direct() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = std::env::temp_dir().join(format!(
        "nexus-claude-proxy-probe-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    // Fake `claude` CLI reproducing real `claude auth status` behavior:
    // - when `CLAUDE_CODE_OAUTH_TOKEN` is set, emits `authMethod: "oauth_token"` with NO `email`
    // - when `FAKE_LOGGED_OUT=1`, emits `loggedIn: false`
    // - otherwise emits `loggedIn: true` with `email: "operator@example.com"`
    let fake_claude = dir.join("fake-claude");
    std::fs::write(
        &fake_claude,
        r#"#!/bin/sh
if [ -n "${CLAUDE_CODE_OAUTH_TOKEN:-}" ]; then
  printf '{"loggedIn":true,"authMethod":"oauth_token","apiProvider":"firstParty"}\n'
  exit 0
fi
if [ "${FAKE_LOGGED_OUT:-0}" = "1" ]; then
  printf '{"loggedIn":false}\n'
  exit 0
fi
printf '{"loggedIn":true,"authMethod":"claude.ai","email":"operator@example.com"}\n'
"#,
    )
    .unwrap();
    std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755)).unwrap();

    let prog = fake_claude.to_str().unwrap();

    // 1. Proxy-swapped Claude env with placeholder token: must succeed even though
    // `claude auth status` omits `email` when `CLAUDE_CODE_OAUTH_TOKEN` is set.
    let proxy_env = vec![
        (
            "CLAUDE_CODE_OAUTH_TOKEN".to_string(),
            "nx_proxy_placeholder_acct_claude_1".to_string(),
        ),
        (
            "ANTHROPIC_BASE_URL".to_string(),
            "http://127.0.0.1:41999/v1".to_string(),
        ),
    ];
    verify_harness_account_prelaunch(
        "claude",
        prog,
        Some(&dir),
        &proxy_env,
        &[],
        Some("operator@example.com"),
    )
    .await
    .expect("proxy-swapped Claude launch must not fail prelaunch expected_handle check");

    // 2. Direct non-proxied launch when signed in as the expected account: must succeed.
    verify_harness_account_prelaunch(
        "claude",
        prog,
        Some(&dir),
        &[],
        &[],
        Some("operator@example.com"),
    )
    .await
    .expect("direct signed-in Claude launch must succeed");

    // 3. Direct non-proxied launch when signed out: must still fail loudly.
    let err = verify_harness_account_prelaunch(
        "claude",
        prog,
        Some(&dir),
        &[("FAKE_LOGGED_OUT".to_string(), "1".to_string())],
        &[],
        Some("operator@example.com"),
    )
    .await
    .expect_err("direct signed-out Claude launch must still be rejected");
    assert!(
        err.contains("claude is not signed in as operator@example.com"),
        "unexpected error: {err}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

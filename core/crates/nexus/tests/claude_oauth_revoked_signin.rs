//! T-1915 v2 B3 regression test: Claude "OAuth token revoked" / "Please run /login" banners
//! trigger a deduped Needs-you sign-in requirement on both PTY screen detection and error text.

use nexus::daemon::auth_sign_in::{detect_blocking_pty_sign_in_screen, detect_sign_in_required};
use nexus_contracts::SessionId;

#[test]
fn claude_oauth_token_revoked_triggers_sign_in_card_on_screen_and_text() {
    let sid = SessionId("s_triage_test".into());
    let from_screen_full = detect_blocking_pty_sign_in_screen(
        "claude",
        &sid,
        Some("a_triage"),
        Some("acc_claude_main"),
        "OAuth token revoked · Please run /login",
    )
    .expect("screen banner must raise sign-in requirement");
    assert_eq!(
        from_screen_full.sign_in_url.as_deref(),
        Some("lens://settings/accounts?action=sign_in&harness=claude&accountId=acc_claude_main")
    );

    let from_screen_wrapped = detect_blocking_pty_sign_in_screen(
        "claude",
        &sid,
        Some("a_triage"),
        Some("acc_claude_main"),
        "OAuth token revoked",
    )
    .expect("wrapped OAuth token revoked line must raise sign-in requirement");
    assert_eq!(from_screen_wrapped.dedupe_key, from_screen_full.dedupe_key);

    let from_text = detect_sign_in_required(
        "claude",
        &sid,
        Some("a_triage"),
        Some("acc_claude_main"),
        Some("API error: OAuth token has been revoked"),
        None,
        None,
    )
    .expect("stderr/text revocation must raise sign-in requirement");
    assert_eq!(from_text.dedupe_key, "sign-in:claude:acc_claude_main");
}

//! T-1811: Optional per-account and per-agent CLI proxy pass-through tests.

use std::collections::BTreeMap;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::account_launch::resolve_launch_account_binding;
use nexus_store::repos::session_bindings::operator_key_fingerprint;
use nexus_store::repos::{
    canonical_account_attachments_message, validate_proxy_url, AccountBindingStatus,
    AccountBindings, AccountProfileMode, ResolvedHarnessAccountInput,
    SignedAccountAttachmentsPayload,
};
use nexus_store::Store;

fn make_signed(
    sk: &SigningKey,
    agent_id: &str,
    by_harness: BTreeMap<String, String>,
    version: u64,
) -> SignedAccountAttachmentsPayload {
    let pk = sk.verifying_key().to_bytes();
    let mut payload = SignedAccountAttachmentsPayload {
        by_harness,
        version,
        updated_at: "2026-12-18T00:00:00Z".into(),
        signed_by: operator_key_fingerprint(&pk),
        signature: String::new(),
    };
    let msg = canonical_account_attachments_message(agent_id, &payload).unwrap();
    payload.signature = URL_SAFE_NO_PAD.encode(sk.sign(&msg).to_bytes());
    payload
}

fn find_env<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
}

#[tokio::test]
async fn account_and_agent_proxy_override_precedence_and_loopback_no_proxy() {
    let tmp = tempfile::Builder::new()
        .prefix("t1811-core-proxy-")
        .tempdir()
        .unwrap();
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    let repo = AccountBindings::new(&store);

    let sk = SigningKey::from_bytes(&[9u8; 32]);
    let pk = sk.verifying_key().to_bytes();

    let mut by_h = BTreeMap::new();
    by_h.insert("claude".into(), "acc_PROXY01".into());
    let signed = make_signed(&sk, "agt_proxy", by_h, 1);

    let mut resolved = BTreeMap::new();
    resolved.insert(
        "claude".into(),
        ResolvedHarnessAccountInput {
            profile_mode: AccountProfileMode::HostDefault,
            env_overrides: BTreeMap::new(),
            env_unset: vec!["ANTHROPIC_API_KEY".into()],
            expected_handle: Some("owner@example.com".into()),
            proxy_url: Some("http://10.0.0.10:8080".into()),
            status: AccountBindingStatus::Active,
        },
    );
    repo.sync(
        "agt_proxy",
        "accounts",
        &signed,
        &resolved,
        &pk,
        tmp.path(),
        1000,
    )
    .await
    .unwrap();

    // 1. Account proxy applies by default and preserves loopback NO_PROXY.
    let r1 = resolve_launch_account_binding(&store, tmp.path(), "agt_proxy", "claude")
        .await
        .unwrap();
    assert_eq!(
        find_env(&r1.env_overrides, "HTTPS_PROXY"),
        Some("http://10.0.0.10:8080")
    );
    assert_eq!(
        find_env(&r1.env_overrides, "HTTP_PROXY"),
        Some("http://10.0.0.10:8080")
    );
    assert_eq!(
        find_env(&r1.env_overrides, "ALL_PROXY"),
        Some("http://10.0.0.10:8080")
    );
    let no_proxy = find_env(&r1.env_overrides, "NO_PROXY").unwrap();
    assert!(no_proxy.contains("127.0.0.1"));
    assert!(no_proxy.contains("localhost"));
    assert!(no_proxy.contains("::1"));

    // 2. Per-agent proxy override takes precedence over account proxy.
    repo.set_agent_proxy_override("agt_proxy", Some("socks5://127.0.0.1:1080"), 1001)
        .await
        .unwrap();
    let r2 = resolve_launch_account_binding(&store, tmp.path(), "agt_proxy", "claude")
        .await
        .unwrap();
    assert_eq!(
        find_env(&r2.env_overrides, "HTTPS_PROXY"),
        Some("socks5://127.0.0.1:1080")
    );

    // 3. Clearing agent override falls back to account proxy; updating account proxy updates launch.
    repo.set_agent_proxy_override("agt_proxy", None, 1002)
        .await
        .unwrap();
    repo.set_account_proxy("acc_PROXY01", Some("https://proxy.corp:8443"), 1003)
        .await
        .unwrap();
    let r3 = resolve_launch_account_binding(&store, tmp.path(), "agt_proxy", "claude")
        .await
        .unwrap();
    assert_eq!(
        find_env(&r3.env_overrides, "HTTPS_PROXY"),
        Some("https://proxy.corp:8443")
    );

    // 4. Clearing account proxy removes proxy env vars.
    repo.set_account_proxy("acc_PROXY01", None, 1004)
        .await
        .unwrap();
    let r4 = resolve_launch_account_binding(&store, tmp.path(), "agt_proxy", "claude")
        .await
        .unwrap();
    assert_eq!(find_env(&r4.env_overrides, "HTTPS_PROXY"), None);

    // 5. Embedded credentials in proxy URL are strictly rejected.
    assert!(validate_proxy_url("http://user:secret@10.0.0.10:8080").is_err());
    assert!(repo
        .set_agent_proxy_override("agt_proxy", Some("http://user:secret@10.0.0.10:8080"), 1005)
        .await
        .is_err());
}

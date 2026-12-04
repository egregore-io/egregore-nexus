use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::InjectError;
use nexus_contracts::{HarnessId, ProviderLimitReason};
use nexus_harness_opencode::plugin_bridge::{classify_provider_error, PROVIDER_ERROR_PREFIX};

#[test]
fn classify_provider_error_maps_prefixed_rate_limit_payload() {
    let session = SessionId("s_opencode_limit".into());
    let raw = format!(
        "{PROVIDER_ERROR_PREFIX}{}",
        r#"{"providerError":{"reason":"rate_limit","retryAfterMs":1200,"provider":"openrouter","model":"free-model"}}"#
    );

    let err = classify_provider_error(&session, &raw)
        .expect("prefixed structured rate-limit payload must classify to InjectError");
    let InjectError::ProviderLimit(limit) = err else {
        panic!("expected ProviderLimit, got {err:?}");
    };
    assert_eq!(limit.harness, HarnessId::new("opencode").unwrap());
    assert_eq!(limit.session, session);
    assert_eq!(limit.reason, ProviderLimitReason::RateLimit);
    assert_eq!(limit.provider.as_deref(), Some("openrouter"));
    assert_eq!(limit.model.as_deref(), Some("free-model"));
    assert_eq!(limit.source, "opencode_plugin_bridge");
    assert!(limit.reset_hint.is_some());
}

#[test]
fn classify_provider_error_returns_none_for_unprefixed_or_invalid_json() {
    let session = SessionId("s_opencode_none".into());
    assert!(classify_provider_error(
        &session,
        r#"{"providerError":{"reason":"rate_limit","retryAfterMs":1200}}"#,
    )
    .is_none());
    assert!(
        classify_provider_error(&session, &format!("{PROVIDER_ERROR_PREFIX}{{not-json")).is_none()
    );
}

use nexus_harness_core::{
    select_exact_native_resume_key, GenericHarness, Harness, HarnessError, NativeResumeEvidence,
};

#[test]
fn opaque_selector_preserves_non_uuid_identity_and_accepts_exact_byte_limit() {
    for key in ["native:opaque/key-雪".to_owned(), "x".repeat(1024)] {
        assert_eq!(
            select_exact_native_resume_key(NativeResumeEvidence {
                binding_key: Some(&key),
                requested_key: Some(&key),
                ..Default::default()
            })
            .unwrap(),
            key
        );
    }
}

#[test]
fn opaque_selector_errors_do_not_disclose_keys() {
    let secret = "SECRET-NATIVE-KEY invalid";
    assert_eq!(
        select_exact_native_resume_key(NativeResumeEvidence {
            capsule_key: Some(secret),
            ..Default::default()
        }),
        Err(HarnessError::InvalidResume(
            "invalid capsule native session id: contains whitespace".into()
        ))
    );
}

#[test]
fn shared_selector_does_not_opt_generic_harness_into_resume() {
    let evidence = NativeResumeEvidence {
        binding_key: Some("valid-opaque"),
        ..Default::default()
    };
    assert_eq!(select_exact_native_resume_key(evidence), Ok("valid-opaque"));
    assert_eq!(
        GenericHarness::new("future", "future-native").native_resume_plan(evidence),
        Err(HarnessError::UnsupportedResume {
            harness: "future".into()
        })
    );
}

//! Exact opaque resume-key planning remains a concrete harness decision.
use nexus_harness_core::{Harness, HarnessError, NativeResumeEvidence, NativeResumeStore};

const KEY: &str = "native:opaque/key-v1";

fn set<'a>(evidence: &mut NativeResumeEvidence<'a>, source: &str, key: &'a str) {
    match source {
        "binding" => evidence.binding_key = Some(key),
        "capsule" => evidence.capsule_key = Some(key),
        "observed" => evidence.observed_key = Some(key),
        "legacy" => evidence.legacy_key = Some(key),
        "requested" => evidence.requested_key = Some(key),
        _ => unreachable!(),
    }
}

#[test]
fn each_stored_source_and_matching_request_produce_exact_original_store_plan() {
    for source in ["binding", "capsule", "observed", "legacy"] {
        let mut evidence = NativeResumeEvidence::default();
        set(&mut evidence, source, KEY);
        let first = nexus_harness_antigravity::AntigravityHarness
            .native_resume_plan(evidence)
            .unwrap();
        assert_eq!(first.native_key, KEY, "{source}");
        assert_eq!(
            first.argv,
            vec!["--conversation".to_owned(), KEY.to_owned()],
            "{source}"
        );
        assert_eq!(first.store, NativeResumeStore::OriginalRuntime, "{source}");
        evidence.requested_key = Some(KEY);
        assert_eq!(
            nexus_harness_antigravity::AntigravityHarness
                .native_resume_plan(evidence)
                .unwrap(),
            first
        );
    }
    let all = NativeResumeEvidence {
        requested_key: Some(KEY),
        binding_key: Some(KEY),
        capsule_key: Some(KEY),
        observed_key: Some(KEY),
        legacy_key: Some(KEY),
    };
    assert_eq!(
        nexus_harness_antigravity::AntigravityHarness
            .native_resume_plan(all)
            .unwrap()
            .native_key,
        KEY
    );
}

#[test]
fn absence_and_requested_only_are_not_owned_conversation_evidence() {
    for evidence in [
        NativeResumeEvidence::default(),
        NativeResumeEvidence {
            requested_key: Some(KEY),
            ..Default::default()
        },
    ] {
        assert_eq!(
            nexus_harness_antigravity::AntigravityHarness.native_resume_plan(evidence),
            Err(HarnessError::InvalidResume(
                "missing stored native session id".into()
            ))
        );
    }
}

#[test]
fn all_pairs_of_conflicting_stored_evidence_are_rejected() {
    let sources = ["binding", "capsule", "observed", "legacy"];
    for left in 0..sources.len() {
        for right in left + 1..sources.len() {
            let mut evidence = NativeResumeEvidence::default();
            set(&mut evidence, sources[left], KEY);
            set(&mut evidence, sources[right], "other-native-root");
            assert_eq!(
                nexus_harness_antigravity::AntigravityHarness.native_resume_plan(evidence),
                Err(HarnessError::InvalidResume(
                    "conflicting stored native session ids".into()
                )),
                "{} versus {}",
                sources[left],
                sources[right]
            );
        }
    }
}

#[test]
fn every_present_invalid_source_fails_even_with_another_valid_key() {
    let oversized = "x".repeat(1025);
    for source in ["binding", "capsule", "observed", "legacy", "requested"] {
        for (key, reason) in [
            ("", "empty"),
            ("native root", "contains whitespace"),
            ("native\u{00a0}root", "contains whitespace"),
            ("native\nroot", "contains control characters"),
            ("native\u{0000}root", "contains control characters"),
            (oversized.as_str(), "exceeds 1024 bytes"),
        ] {
            let mut evidence = NativeResumeEvidence {
                binding_key: Some(KEY),
                capsule_key: Some(KEY),
                ..Default::default()
            };
            set(&mut evidence, source, key);
            assert_eq!(
                nexus_harness_antigravity::AntigravityHarness.native_resume_plan(evidence),
                Err(HarnessError::InvalidResume(format!(
                    "invalid {source} native session id: {reason}"
                ))),
                "{source}: {reason}"
            );
        }
    }
}

#[test]
fn requested_key_must_agree_with_independently_stored_conversation() {
    assert_eq!(
        nexus_harness_antigravity::AntigravityHarness.native_resume_plan(NativeResumeEvidence {
            binding_key: Some(KEY),
            requested_key: Some("different-requested-root"),
            ..Default::default()
        }),
        Err(HarnessError::InvalidResume(
            "requested native session differs from the runtime's stored session".into()
        ))
    );
}

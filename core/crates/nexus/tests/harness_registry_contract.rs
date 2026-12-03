use nexus::harness_registry::harness_registry_by_id;
use nexus_contracts::HarnessId;
use nexus_harness_core::{Harness, ResumeStyle};

#[test]
fn every_resumable_builtin_supports_exact_stored_native_keys() {
    use nexus_harness_core::{HarnessError, NativeResumeEvidence};
    for token in ["codex", "claude", "agy", "hermes", "opencode"] {
        let id = HarnessId::new(token).unwrap();
        let contract = harness_registry_by_id(&id);
        for evidence in [
            NativeResumeEvidence {
                legacy_key: Some("native-root"),
                ..Default::default()
            },
            NativeResumeEvidence {
                binding_key: Some("native-root"),
                ..Default::default()
            },
            NativeResumeEvidence {
                capsule_key: Some("native-root"),
                ..Default::default()
            },
            NativeResumeEvidence {
                observed_key: Some("native-root"),
                ..Default::default()
            },
        ] {
            assert_eq!(
                contract.native_resume_plan(evidence).unwrap().native_key,
                "native-root",
                "{token}"
            );
            let mismatch = contract.native_resume_plan(NativeResumeEvidence {
                requested_key: Some("another-root"),
                ..evidence
            });
            assert!(
                matches!(mismatch, Err(HarnessError::InvalidResume(_))),
                "{token}: {mismatch:?}"
            );
        }
        for evidence in [
            NativeResumeEvidence::default(),
            NativeResumeEvidence {
                requested_key: Some("requested-only"),
                ..Default::default()
            },
            NativeResumeEvidence {
                legacy_key: Some("one-root"),
                binding_key: Some("another-root"),
                ..Default::default()
            },
        ] {
            let error = contract.native_resume_plan(evidence).unwrap_err();
            assert!(
                matches!(error, HarnessError::InvalidResume(_)),
                "{token}: {error:?}"
            );
        }
    }
    for token in ["pi", "other", "future-harness"] {
        let id = HarnessId::new(token).unwrap();
        assert!(matches!(
            harness_registry_by_id(&id).native_resume_plan(NativeResumeEvidence {
                legacy_key: Some("native-root"),
                ..Default::default()
            }),
            Err(HarnessError::UnsupportedResume { .. })
        ));
    }
}

#[test]
fn every_builtin_token_resolves_through_the_id_map() {
    for token in [
        "agy", "claude", "codex", "opencode", "hermes", "pi", "other",
    ] {
        let id = HarnessId::new(token).expect("builtin token is a valid harness id");
        let resolved = harness_registry_by_id(&id);
        assert_eq!(
            resolved.agent_token(),
            token,
            "id-based lookup returns wrong contract"
        );
    }
}

#[test]
fn unknown_id_falls_back_to_generic_non_headed_contract() {
    let id = HarnessId::new("acme-agent").expect("valid token");
    let contract = harness_registry_by_id(&id);
    assert_eq!(contract.agent_token(), "other");
    assert!(
        contract.program().is_empty(),
        "fallback must stay non-headed"
    );
}

#[test]
fn old_gui_token_is_not_a_builtin_alias() {
    let id = HarnessId::new("antigravity").unwrap();
    assert_eq!(harness_registry_by_id(&id).agent_token(), "other");
}

/// Flag-style resume alone (OpenCode `-s`, Hermes `--session`) must never widen the daemon's
/// in-place revive of an operator resume launch: each harness opts in deliberately.
#[test]
fn only_claude_opts_into_in_place_resume_launch_revive() {
    for (token, opts_in) in [
        ("claude", true),
        ("codex", false),
        ("opencode", false),
        ("hermes", false),
        ("pi", false),
        ("other", false),
        ("acme-agent", false),
    ] {
        let id = HarnessId::new(token).expect("valid harness id");
        assert_eq!(
            harness_registry_by_id(&id).resume_launch_revives_in_place(),
            opts_in,
            "{token}: in-place resume launch revive opt-in changed"
        );
    }
    for token in ["opencode", "hermes"] {
        let id = HarnessId::new(token).expect("valid harness id");
        assert!(
            matches!(
                harness_registry_by_id(&id).resume_style(),
                ResumeStyle::Flag(_)
            ),
            "{token} is a flag-style resume harness that must still stay opted out"
        );
    }

    struct DefaultsOnly;
    impl Harness for DefaultsOnly {
        fn program(&self) -> &'static str {
            ""
        }
        fn agent_token(&self) -> &'static str {
            "defaults-only"
        }
    }
    assert!(
        !DefaultsOnly.resume_launch_revives_in_place(),
        "the trait default must stay opted out"
    );
}

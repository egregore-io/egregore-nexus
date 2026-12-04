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

#[test]
fn builtin_hook_capabilities_are_standard_acp_legacy_and_codex_declares_headed_and_acp_parity() {
    use nexus_harness_core::{
        AcpMapping, CapabilitySupport, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
    };

    for token in [
        "agy", "claude", "codex", "opencode", "hermes", "pi", "other",
    ] {
        let id = HarnessId::new(token).expect("builtin token is valid");
        let contract = harness_registry_by_id(&id);
        for mode in [
            HarnessMode::Headed,
            HarnessMode::HeadlessAcp,
            HarnessMode::AppServer,
        ] {
            let caps = contract.hook_capabilities(mode);
            assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
            assert_eq!(caps.harness, token);
            assert_eq!(caps.mode, mode);
            for entry in &caps.entries {
                if let Some(acp_method) = entry.acp_mapping.acp_method() {
                    assert!(
                        !acp_method.starts_with("_nexus/"),
                        "{token} ({mode:?}) declared forbidden custom ACP method: {acp_method}"
                    );
                }
            }
        }
    }

    let codex = harness_registry_by_id(&HarnessId::new("codex").unwrap());
    for mode in [HarnessMode::Headed, HarnessMode::AppServer] {
        let caps = codex.hook_capabilities(mode);
        assert_eq!(
            caps.support_for(HookKind::Request, "item/commandExecution/requestApproval"),
            CapabilitySupport::Native
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, "item/commandExecution/requestApproval"),
            AcpMapping::SessionRequestPermission
        );
        assert_eq!(
            caps.support_for(HookKind::Request, "item/tool/requestUserInput"),
            CapabilitySupport::Native
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, "item/tool/requestUserInput"),
            AcpMapping::ElicitationCreate
        );
        assert_eq!(
            caps.support_for(HookKind::Listener, "turn/completed"),
            CapabilitySupport::Native
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Listener, "turn/completed"),
            AcpMapping::SessionUpdate
        );
    }

    let codex_acp = codex.hook_capabilities(HarnessMode::HeadlessAcp);
    assert_eq!(
        codex_acp.support_for(HookKind::Request, "session/request_permission"),
        CapabilitySupport::Native
    );
    assert_eq!(
        codex_acp.support_for(HookKind::Listener, "session/update"),
        CapabilitySupport::Native
    );
}

#[test]
fn opencode_and_hermes_expose_honest_hook_capabilities_across_modes() {
    use nexus_harness_core::{
        AcpMapping, CapabilitySupport, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
    };

    for (token, expected_listener, expected_unavailable_req) in [
        ("opencode", "turn.completed", "permission.asked"),
        ("hermes", "agent:start", "approval.request"),
    ] {
        let id = HarnessId::new(token).expect("builtin token is valid");
        let contract = harness_registry_by_id(&id);

        let headed = contract.hook_capabilities(HarnessMode::Headed);
        assert_eq!(headed.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(headed.harness, token);
        assert_eq!(headed.mode, HarnessMode::Headed);
        assert!(
            headed.vendor_version.is_some(),
            "{token} headed capabilities should pin verified vendor version"
        );
        assert_eq!(
            headed.support_for(HookKind::Listener, expected_listener),
            CapabilitySupport::Native,
            "{token} headed listener `{expected_listener}` must be Native"
        );
        assert_eq!(
            headed.acp_mapping_for(HookKind::Listener, expected_listener),
            AcpMapping::SessionUpdate
        );
        assert!(
            matches!(
                headed.support_for(HookKind::Request, expected_unavailable_req),
                CapabilitySupport::Unavailable { .. }
            ),
            "{token} headed approval `{expected_unavailable_req}` must be honestly Unavailable"
        );
        for entry in &headed.entries {
            if let Some(method) = entry.acp_mapping.acp_method() {
                assert!(
                    !method.starts_with("_nexus/"),
                    "{token} headed capability exposed non-standard ACP method: {method}"
                );
            }
        }

        let acp = contract.hook_capabilities(HarnessMode::HeadlessAcp);
        assert_eq!(acp.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(acp.harness, token);
        assert_eq!(acp.mode, HarnessMode::HeadlessAcp);
        assert_eq!(
            acp.vendor_version, None,
            "{token} HeadlessAcp must not assert a static vendor_version"
        );
        assert_eq!(
            acp.support_for(HookKind::Request, "session/request_permission"),
            CapabilitySupport::Native
        );
        assert_eq!(
            acp.acp_mapping_for(HookKind::Request, "session/request_permission"),
            AcpMapping::SessionRequestPermission
        );
        assert_eq!(
            acp.support_for(HookKind::Listener, "session/update"),
            CapabilitySupport::Native
        );
        assert_eq!(
            acp.acp_mapping_for(HookKind::Listener, "session/update"),
            AcpMapping::SessionUpdate
        );

        let app_server = contract.hook_capabilities(HarnessMode::AppServer);
        assert_eq!(app_server.harness, token);
        assert_eq!(app_server.mode, HarnessMode::AppServer);
        assert!(
            app_server.entries.is_empty(),
            "{token} has no app-server mode and must report empty unavailable capabilities"
        );
    }

    // Existing headed capability declarations on claude and agy remain intact.
    for token in ["claude", "agy"] {
        let id = HarnessId::new(token).unwrap();
        let headed = harness_registry_by_id(&id).hook_capabilities(HarnessMode::Headed);
        assert!(
            !headed.entries.is_empty(),
            "{token} headed capabilities must remain populated"
        );
    }
}

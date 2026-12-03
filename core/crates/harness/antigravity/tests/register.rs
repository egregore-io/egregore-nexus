use nexus_agent::AdapterRegistry;
use nexus_contracts::HarnessId;
use nexus_harness_antigravity::{register, AntigravityHarness, HARNESS_ID};
use nexus_harness_core::{Harness, HeadedRuntimeKind, ResumeStyle};

#[test]
fn register_installs_antigravity_with_model_reporting_profile() {
    let mut registry = AdapterRegistry::new();
    register(&mut registry);

    let id = HarnessId::new(HARNESS_ID).expect("antigravity is a valid harness id");
    assert!(registry.has(&id));

    let prepared = registry
        .select(&id)
        .expect("registered antigravity adapter should be selectable");
    let profile = prepared
        .profile()
        .expect("antigravity adapter must expose a model reporting profile");
    assert_eq!(profile.backend().as_str(), "antigravity.acp");
}

#[test]
fn antigravity_harness_contract_supports_headed_and_acp_revival() {
    assert_eq!(AntigravityHarness.agent_token(), "agy");
    assert_eq!(AntigravityHarness.display_name(), "Antigravity");
    assert_eq!(
        AntigravityHarness.program(),
        if cfg!(windows) { "agy.exe" } else { "agy" }
    );
    assert_eq!(
        AntigravityHarness.headed_runtime_kind(),
        HeadedRuntimeKind::AntigravityNative
    );
    assert!(AntigravityHarness.uses_structured_output());
    assert!(AntigravityHarness.attach_revivable());
    assert!(AntigravityHarness.acp_attach_revivable());
    assert_eq!(AntigravityHarness.attach_backend(), Some("pty"));
    assert!(AntigravityHarness.has_native_thread_binding());
    assert_eq!(
        AntigravityHarness.resume_style(),
        ResumeStyle::Flag(&["--conversation"])
    );
    assert!(AntigravityHarness.resume_launch_revives_in_place());
}

#[test]
fn only_agy_is_registered_not_the_gui_name() {
    let mut registry = AdapterRegistry::new();
    register(&mut registry);
    assert!(registry.has(&HarnessId::new("agy").unwrap()));
    assert!(!registry.has(&HarnessId::new("antigravity").unwrap()));
}

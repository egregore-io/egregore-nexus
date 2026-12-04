use nexus_contracts::{AgentRuntimeSummary, RuntimeSupervisionReason, RuntimeSupervisionState};

#[test]
fn runtime_supervision_golden_is_optional_independent_health() {
    let wire: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/runtime.supervision.json")).unwrap();
    let row: AgentRuntimeSummary = serde_json::from_value(wire.clone()).unwrap();
    let report = row.supervision_report.as_ref().unwrap();
    assert_eq!(report.state, RuntimeSupervisionState::Backoff);
    assert_eq!(report.reason, Some(RuntimeSupervisionReason::ReviveFailed));
    assert_eq!(report.revision, 7);
    assert!(!row.active);
    assert!(row.model_report.is_none());
    assert_eq!(serde_json::to_value(&row).unwrap(), wire);
    let mut legacy = wire;
    legacy.as_object_mut().unwrap().remove("supervisionReport");
    assert!(serde_json::from_value::<AgentRuntimeSummary>(legacy)
        .unwrap()
        .supervision_report
        .is_none());
}

use nexus_contracts::{RecoverRequest, RecoveryDesired, RecoverySnapshot, RecoveryStatus};

#[test]
fn neutral_recovery_golden_keeps_exact_owner_and_closed_evidence() {
    let fixture = include_str!("../fixtures/runtime.recovery.json");
    let snapshot: RecoverySnapshot = serde_json::from_str(fixture).unwrap();
    assert_eq!(snapshot.agent_id.0, "a_recovery");
    assert_eq!(snapshot.session_id.0, "s_recovery");
    assert_eq!(snapshot.desired, RecoveryDesired::Running);
    assert_eq!(snapshot.status, RecoveryStatus::Exited);
    assert_eq!(
        serde_json::to_value(snapshot).unwrap(),
        serde_json::from_str::<serde_json::Value>(fixture).unwrap()
    );
    for payload in [
        r#"{"sessionId":"s","expectedRevision":1,"prompt":"restart"}"#,
        r#"{"sessionId":"s","expectedRevision":-1}"#,
        r#"{"sessionId":"s","expectedRevision":1.1}"#,
    ] {
        assert!(serde_json::from_str::<RecoverRequest>(payload).is_err());
    }
}

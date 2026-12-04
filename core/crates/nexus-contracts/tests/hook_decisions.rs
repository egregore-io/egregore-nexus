use nexus_contracts::hook_decisions::{AcpRequestSettledEvent, DecisionResolvedBy};
use serde_json::{json, Value};

#[test]
fn native_settlement_round_trips_and_keeps_older_records_compatible() {
    let mut wire: Value =
        serde_json::from_str(include_str!("../fixtures/acp.request.settled.native.json")).unwrap();
    let native: AcpRequestSettledEvent = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(native.resolved_by, DecisionResolvedBy::Native);
    assert_eq!(native.native_evidence.unwrap().key_input_after_ask, None);
    assert_eq!(serde_json::to_value(native).unwrap(), wire);

    wire.as_object_mut().unwrap().remove("nativeEvidence");
    wire["resolvedBy"] = json!("tui");
    let previous: AcpRequestSettledEvent = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(previous.resolved_by, DecisionResolvedBy::Tui);
    assert_eq!(previous.native_evidence, None);
    assert_eq!(serde_json::to_value(previous).unwrap(), wire);
}

use nexus_contracts::processing::{
    resolve_processing_result, ProcessingProgramResponse, ProcessingRequest,
};
use nexus_contracts::AgentUpdateKind;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const CONTRACT_JSON: &str = include_str!("../contracts/recording_event_kinds.v1.json");

fn wire_name(kind: AgentUpdateKind) -> &'static str {
    // Exhaustive match: adding any variant to AgentUpdateKind forces updating this test
    // and contracts/recording_event_kinds.v1.json together (T-1657).
    match kind {
        AgentUpdateKind::Text => "text",
        AgentUpdateKind::Thinking => "thinking",
        AgentUpdateKind::ToolCall => "tool_call",
        AgentUpdateKind::Plan => "plan",
        AgentUpdateKind::Commands => "commands",
        AgentUpdateKind::TurnEnd => "turn_end",
        AgentUpdateKind::UserInput => "user_input",
        AgentUpdateKind::Compaction => "compaction",
        AgentUpdateKind::DeliveryStatus => "delivery_status",
    }
}

const ALL_AGENT_UPDATE_KINDS: [AgentUpdateKind; 9] = [
    AgentUpdateKind::Text,
    AgentUpdateKind::Thinking,
    AgentUpdateKind::ToolCall,
    AgentUpdateKind::Plan,
    AgentUpdateKind::Commands,
    AgentUpdateKind::TurnEnd,
    AgentUpdateKind::UserInput,
    AgentUpdateKind::Compaction,
    AgentUpdateKind::DeliveryStatus,
];

fn make_request(document: Value) -> ProcessingRequest {
    serde_json::from_value(json!({
        "protocol": "nexus.processing/v1",
        "requestId": "req_contract_1",
        "invocationId": "inv_contract_1",
        "generation": "gen_contract_1",
        "event": "agent.output",
        "binding": {
            "agentId": "a_contract",
            "runtimeId": "r_contract",
            "sessionId": "s_contract"
        },
        "document": document
    }))
    .unwrap()
}

fn replace_response(document: Value) -> ProcessingProgramResponse {
    serde_json::from_value(json!({
        "protocol": "nexus.processing/v1",
        "requestId": "req_contract_1",
        "invocationId": "inv_contract_1",
        "generation": "gen_contract_1",
        "result": {
            "action": "replace",
            "document": document
        }
    }))
    .unwrap()
}

#[test]
fn t1657_recording_event_kinds_contract_matches_rust_enum_and_validation() {
    let contract: Value = serde_json::from_str(CONTRACT_JSON).expect("valid contract JSON");
    assert_eq!(contract["schema"], "nexus.recording.event-kinds/v1");
    assert_eq!(contract["version"], 1);

    let kinds_obj = contract["kinds"].as_object().expect("kinds object");
    let samples_obj = contract["samples"].as_object().expect("samples object");

    let contract_kinds: BTreeSet<String> = kinds_obj.keys().cloned().collect();
    let sample_kinds: BTreeSet<String> = samples_obj.keys().cloned().collect();
    assert_eq!(
        contract_kinds, sample_kinds,
        "every contract kind must have a canonical sample document"
    );

    let mut rust_kinds = BTreeSet::new();
    for kind in ALL_AGENT_UPDATE_KINDS {
        let serialized = serde_json::to_value(kind).unwrap();
        let name = serialized.as_str().expect("string wire name");
        assert_eq!(name, wire_name(kind));
        rust_kinds.insert(name.to_string());
    }
    assert_eq!(
        rust_kinds, contract_kinds,
        "AgentUpdateKind variants and recording_event_kinds.v1.json must match exactly"
    );

    let expected_editable: BTreeMap<&str, Vec<&str>> = BTreeMap::from([
        ("text", vec!["text"]),
        ("thinking", vec!["text"]),
        ("user_input", vec!["text"]),
        ("tool_call", vec!["title", "input", "output"]),
        ("plan", vec!["text", "entries"]),
        ("commands", vec![]),
        ("turn_end", vec![]),
        ("compaction", vec![]),
        ("delivery_status", vec![]),
    ]);

    for (kind_name, spec) in kinds_obj {
        let sample = &samples_obj[kind_name];
        assert_eq!(sample["kind"], kind_name.as_str());

        let req = make_request(sample.clone());
        req.validate()
            .unwrap_or_else(|err| panic!("sample for {kind_name} failed validate: {err:?}"));
        let passthrough = resolve_processing_result(&req, None)
            .unwrap_or_else(|err| panic!("sample for {kind_name} failed passthrough: {err:?}"));
        assert_eq!(passthrough.document, req.document);

        let editable: Vec<&str> = spec["editableFields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(
            editable,
            expected_editable[kind_name.as_str()],
            "editableFields mismatch for {kind_name}"
        );

        // Mutating an undeclared field must fail on every kind (including readonly kinds).
        let mut mutated = sample.clone();
        mutated["data"]
            .as_object_mut()
            .unwrap()
            .insert("undeclaredContractMutation".into(), json!("bad"));
        assert!(
            resolve_processing_result(&req, Some(&replace_response(mutated))).is_err(),
            "kind {kind_name} must reject undeclared field mutation"
        );
    }

    // Unknown event kind must be rejected at deserialization.
    let unknown = json!({
        "protocol": "nexus.processing/v1",
        "requestId": "req_1",
        "invocationId": "inv_1",
        "generation": "gen_1",
        "event": "agent.output",
        "binding": {"agentId": "a", "runtimeId": "r", "sessionId": "s"},
        "document": {"kind": "unregistered_future_kind", "data": {}}
    });
    assert!(serde_json::from_value::<ProcessingRequest>(unknown).is_err());
}

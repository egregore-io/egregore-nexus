use nexus_contracts::processing::{
    resolve_processing_result, ProcessingCapabilities, ProcessingFinishRequest,
    ProcessingProgramResponse, ProcessingRequest,
};
use serde_json::{json, Value};

fn fixture() -> Value {
    serde_json::from_str(include_str!("../fixtures/processing.v1.json")).unwrap()
}

fn request() -> ProcessingRequest {
    serde_json::from_value(fixture()).unwrap()
}

fn response(result: Value) -> ProcessingProgramResponse {
    serde_json::from_value(json!({
        "protocol": "nexus.processing/v1", "requestId": "attempt_1",
        "invocationId": "work_1", "generation": "program_sha256_fixture", "result": result
    }))
    .unwrap()
}

fn producers() -> Value {
    serde_json::from_str(include_str!("../fixtures/processing.producers.v1.json")).unwrap()
}

fn producer_request(document: Value) -> ProcessingRequest {
    let mut wire = fixture();
    wire["document"] = document;
    serde_json::from_value(wire).unwrap()
}

#[test]
fn supported_producer_shapes_preserve_source_and_allow_only_existing_content() {
    for case in producers()["valid"].as_array().unwrap() {
        let req = producer_request(case["document"].clone());
        req.validate()
            .unwrap_or_else(|err| panic!("{}: {err:?}", case["name"]));
        for res in [
            None,
            Some(response(json!({"action":"continue"}))),
            Some(response(
                json!({"action":"replace","document":case["document"]}),
            )),
        ] {
            assert_eq!(
                resolve_processing_result(&req, res.as_ref())
                    .unwrap()
                    .document,
                req.document
            );
        }
        if let Some(document) = case.get("replacement") {
            let resolved = resolve_processing_result(
                &req,
                Some(&response(json!({"action":"replace","document":document}))),
            )
            .unwrap();
            assert_eq!(serde_json::to_value(&resolved.document).unwrap(), *document);
            assert_eq!(
                serde_json::to_value(req.document).unwrap(),
                case["document"]
            );
        }
    }
}

#[test]
fn provider_strings_do_not_relax_nexus_binding_tokens_or_portable_metadata() {
    for bad in ["", " \n", "source\u{7f}"] {
        for key in ["agentId", "runtimeId", "sessionId"] {
            let mut wire = fixture();
            wire["document"] = json!({"kind":"tool_call","data":{"id":"","tool":""}});
            wire["binding"][key] = json!(bad);
            assert!(serde_json::from_value::<ProcessingRequest>(wire)
                .unwrap()
                .validate()
                .is_err());
        }
    }
    for case in producers()["valid"].as_array().unwrap() {
        let mut req = producer_request(case["document"].clone());
        req.document
            .data
            .insert("unsafe".into(), json!(9007199254740992_u64));
        assert!(req.validate().is_err());
    }
}

#[test]
fn producer_shapes_reject_wrong_present_types_and_presence_or_metadata_changes() {
    for document in producers()["invalidDocuments"].as_array().unwrap() {
        assert!(
            producer_request(document.clone()).validate().is_err(),
            "{document}"
        );
    }
    for case in producers()["invalidReplacements"].as_array().unwrap() {
        let req = producer_request(case["original"].clone());
        req.validate().unwrap();
        assert!(
            resolve_processing_result(
                &req,
                Some(&response(
                    json!({"action":"replace","document":case["replacement"]})
                ))
            )
            .is_err(),
            "{case}"
        );
    }
}

#[test]
fn exact_structured_source_roundtrips_and_validates() {
    let req = request();
    req.validate().unwrap();
    assert_eq!(serde_json::to_value(req).unwrap(), fixture());
}

#[test]
fn no_handler_and_continue_preserve_empty_null_and_absence() {
    let req = request();
    assert_eq!(
        resolve_processing_result(&req, None).unwrap().document,
        req.document
    );
    let res = response(json!({"action": "continue"}));
    assert_eq!(
        resolve_processing_result(&req, Some(&res))
            .unwrap()
            .document,
        req.document
    );
}

#[test]
fn replacement_changes_text_only_and_keeps_original_source_intact() {
    let req = request();
    let mut doc = fixture()["document"].clone();
    doc["data"]["text"] = json!("processed:🦀");
    let resolved = resolve_processing_result(
        &req,
        Some(&response(json!({"action": "replace", "document": doc}))),
    )
    .unwrap();
    assert_eq!(resolved.document.data["text"], "processed:🦀");
    assert_eq!(req.document.data["text"], "");
}

#[test]
fn wrong_attempt_work_and_generation_cannot_be_applied() {
    for field in ["requestId", "invocationId", "generation", "protocol"] {
        let mut wire = serde_json::to_value(response(json!({"action":"continue"}))).unwrap();
        wire[field] = json!("wrong");
        match serde_json::from_value::<ProcessingProgramResponse>(wire) {
            Ok(res) => assert!(
                resolve_processing_result(&request(), Some(&res)).is_err(),
                "{field}"
            ),
            Err(_) => assert_eq!(field, "protocol"),
        }
    }
}

#[test]
fn hook_cannot_rebind_change_kind_or_change_source_metadata() {
    for mutation in [
        json!({"kind":"thinking","data":{"text":"changed"}}),
        json!({"kind":"text","data":{"text":"changed","optional":null}}),
        json!({"kind":"text","data":{"text":"changed","image":{"data":"forged"},"optional":null}}),
    ] {
        let res = response(json!({"action":"replace","document":mutation}));
        assert!(resolve_processing_result(&request(), Some(&res)).is_err());
    }
}

#[test]
fn output_rejection_is_invalid_but_input_rejection_precedes_delivery() {
    let res = response(json!({"action":"reject_input","reason":"not permitted"}));
    assert!(resolve_processing_result(&request(), Some(&res)).is_err());
    let mut wire = fixture();
    wire["event"] = json!("agent.input");
    wire["document"]["purpose"] = json!("initial_prompt");
    let req: ProcessingRequest = serde_json::from_value(wire).unwrap();
    req.validate().unwrap();
    let resolved = resolve_processing_result(&req, Some(&res)).unwrap();
    assert_eq!(
        serde_json::to_value(resolved).unwrap()["action"],
        "reject_input"
    );
}

#[test]
fn plans_tools_commands_and_empty_native_results_are_not_preview_text() {
    for document in [
        json!({"kind":"plan","data":{"entries":[]}}),
        json!({"kind":"commands","data":{"commands":[]}}),
        json!({"kind":"tool_call","data":{"id":"t1","tool":"read","status":"completed","input":{},"output":"","locations":null}}),
        json!({"kind":"thinking","data":{"text":"","provenance":"source"}}),
        json!({"kind":"turn_end","data":{}}),
    ] {
        let mut wire = fixture();
        wire["document"] = document.clone();
        let req: ProcessingRequest = serde_json::from_value(wire).unwrap();
        req.validate().unwrap();
        assert_eq!(
            serde_json::to_value(resolve_processing_result(&req, None).unwrap().document).unwrap(),
            document
        );
    }
}

#[test]
fn tool_receipt_identity_and_lifecycle_are_read_only() {
    let mut wire = fixture();
    wire["document"] =
        json!({"kind":"tool_call","data":{"id":"t1","tool":"read","status":"failed","output":""}});
    let req: ProcessingRequest = serde_json::from_value(wire.clone()).unwrap();
    for field in ["id", "tool", "status"] {
        let mut doc = wire["document"].clone();
        doc["data"][field] = json!("forged");
        assert!(resolve_processing_result(
            &req,
            Some(&response(json!({"action":"replace","document":doc})))
        )
        .is_err());
    }
}

#[test]
fn requests_and_results_reject_unknown_fields_missing_data_and_null_purpose() {
    let mut wire = fixture();
    wire["binding"]["admin"] = json!(true);
    assert!(serde_json::from_value::<ProcessingRequest>(wire).is_err());
    let mut wire = fixture();
    wire["document"]["purpose"] = Value::Null;
    assert!(serde_json::from_value::<ProcessingRequest>(wire).is_err());
    let mut wire = fixture();
    wire["document"].as_object_mut().unwrap().remove("data");
    assert!(serde_json::from_value::<ProcessingRequest>(wire).is_err());
    assert!(serde_json::from_value::<ProcessingProgramResponse>(json!({
        "protocol":"nexus.processing/v1", "requestId":"attempt_1", "invocationId":"work_1",
        "generation":"program_sha256_fixture", "result":{"action":"continue","binding":{"agentId":"forged"}}
    })).is_err());
}

#[test]
fn invalid_identity_input_shape_and_unsafe_numeric_versions_fail_closed() {
    let mut req = request();
    req.binding.session_id.clear();
    assert!(req.validate().is_err());
    let mut wire = fixture();
    wire["event"] = json!("agent.input");
    let req: ProcessingRequest = serde_json::from_value(wire).unwrap();
    assert!(req.validate().is_err());
    assert!(serde_json::from_value::<ProcessingCapabilities>(json!({
        "version":true,"generation":"g1","input":"disabled","output":"required"
    }))
    .is_err());
    let caps: ProcessingCapabilities = serde_json::from_value(json!({
        "version":2,"generation":"g1","input":"disabled","output":"required"
    }))
    .unwrap();
    assert!(caps.validate().is_err());
}

#[test]
fn finish_is_separate_from_preparation_and_has_no_handler_mutation() {
    let wire = json!({
        "protocol":"nexus.processing/v1", "requestId":"finish_1", "invocationId":"work_1",
        "generation":"program_sha256_fixture", "preparedDigest":"a".repeat(64),
        "binding":{"agentId":"a_fixture","runtimeId":"r_fixture","sessionId":"s_fixture"},
        "core":{"kind":"stored","receipt":{"workId":"work_1"}}
    });
    let finish: ProcessingFinishRequest = serde_json::from_value(wire.clone()).unwrap();
    finish.validate().unwrap();
    assert_eq!(serde_json::to_value(finish).unwrap(), wire);
    let mut invalid = wire;
    invalid["result"] = json!({"action":"replace"});
    assert!(serde_json::from_value::<ProcessingFinishRequest>(invalid).is_err());
}

#[test]
fn portable_numbers_reject_rounding_and_negative_zero_before_identity_resolution() {
    for value in [
        json!(9007199254740993_u64),
        json!(-9007199254740992_i64),
        json!(-0.0),
    ] {
        let mut req = request();
        req.document.data.insert("number".into(), value);
        assert!(req.validate().is_err());
        assert!(resolve_processing_result(&req, None).is_err());
    }
    for value in [
        json!(9007199254740991_u64),
        json!(-9007199254740991_i64),
        json!(0),
        json!(0.125),
    ] {
        let mut req = request();
        req.document.data.insert("number".into(), value);
        req.validate().unwrap();
    }
}

#[test]
fn portable_depth_is_shared_with_gateway_and_oversized_events_fail_before_resolution() {
    let mut nested = Value::Null;
    for _ in 0..61 {
        nested = json!([nested]);
    }
    let mut req = request();
    req.document.data.insert("nested".into(), nested.clone());
    req.validate().unwrap();
    req.document.data.insert("nested".into(), json!([nested]));
    assert!(req.validate().is_err());
    req.document.data.remove("nested");
    req.document
        .data
        .insert("text".into(), json!("x".repeat(5 * 1024 * 1024)));
    req.validate().unwrap();
    assert_eq!(
        resolve_processing_result(&req, None).unwrap().document,
        req.document
    );
    req.document
        .data
        .insert("text".into(), json!("x".repeat(8 * 1024 * 1024)));
    assert!(req.validate().is_err());
}

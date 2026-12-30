use nexus_contracts::acp::{AcpMessage, AcpMessageKind, AcpValidationError};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../../sdk/fixtures/acp-session.json")).unwrap()
}

fn parse(value: &Value) -> AcpMessage {
    AcpMessage::parse(1, &serde_json::to_string(value).unwrap()).unwrap()
}

#[test]
fn method_specific_results_and_errors_correlate_with_the_original_request() {
    let fixture = fixture();
    let entries = fixture["valid"].as_array().unwrap();
    for entry in entries {
        let Some(request_name) = entry.get("responseFor") else {
            continue;
        };
        let request = entries
            .iter()
            .find(|entry| &entry["name"] == request_name)
            .unwrap();
        let request = parse(&request["message"]);
        let response = parse(&entry["message"]);
        response
            .validate_response_to(&request)
            .unwrap_or_else(|error| panic!("{}: {error}", entry["name"]));
        if entry["message"].get("result").is_some() && request.method() != Some("_nexus/example") {
            let mut bad = entry["message"].clone();
            bad["result"] = Value::Bool(false);
            assert!(
                parse(&bad).validate_response_to(&request).is_err(),
                "{}",
                entry["name"]
            );
        }
    }
}

#[test]
fn permission_selection_must_be_offered_by_the_original_request() {
    let request_wire = r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":"t"},"options":[{"optionId":"allow-once","name":"Allow once","kind":"allow_once"},{"optionId":"deny-once","name":"Deny once","kind":"reject_once"}]},"_meta":{"exact":18446744073709551616000001}}"#;
    let request = AcpMessage::parse(1, request_wire).unwrap();
    for (option, accepted) in [
        ("allow-once", true),
        ("deny-once", true),
        ("allow-always", false),
        ("ALLOW-ONCE", false),
        ("", false),
        ("許可", false),
    ] {
        let response_wire = format!(
            r#"{{"jsonrpc":"2.0","id":9007199254740993,"result":{{"outcome":{{"outcome":"selected","optionId":"{option}"}}}},"_meta":{{"exact":0.123456789012345678901234567890}}}}"#
        );
        let response = AcpMessage::parse(1, &response_wire).unwrap();
        assert_eq!(
            response.validate_response_to(&request),
            if accepted {
                Ok(())
            } else {
                Err(AcpValidationError::ResponseMismatch)
            },
            "option {option:?}"
        );
        assert_eq!(response.raw_json(), response_wire);
    }
    assert_eq!(request.raw_json(), request_wire);
}

#[test]
fn permission_selection_preserves_offered_empty_unicode_and_cancel_error_outcomes() {
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1e0,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":"t"},"options":[{"optionId":"","name":"Empty","kind":"allow_once"},{"optionId":"許可é","name":"Unicode","kind":"allow_once"}]}}"#).unwrap();
    for outcome in [
        r#"{"result":{"outcome":{"outcome":"selected","optionId":""}}}"#,
        r#"{"result":{"outcome":{"outcome":"selected","optionId":"\u8a31可\u00e9"}}}"#,
        r#"{"result":{"outcome":{"outcome":"cancelled"}}}"#,
        r#"{"error":{"code":-32000,"message":"unavailable","data":null}}"#,
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":1,{}}}"#,
            &outcome[1..outcome.len() - 1]
        );
        let response = AcpMessage::parse(1, &wire).unwrap();
        response.validate_response_to(&request).unwrap();
        assert_eq!(response.raw_json(), wire);
    }
    // Unicode is compared as a string, without normalization or a guessed default.
    let normalized = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1,"result":{"outcome":{"outcome":"selected","optionId":"許可e\u0301"}}}"#).unwrap();
    assert_eq!(
        normalized.validate_response_to(&request),
        Err(AcpValidationError::ResponseMismatch)
    );

    let empty = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":null,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":"t"},"options":[]}}"#).unwrap();
    let selected = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":null,"result":{"outcome":{"outcome":"selected","optionId":""}}}"#,
    )
    .unwrap();
    assert_eq!(
        selected.validate_response_to(&empty),
        Err(AcpValidationError::ResponseMismatch)
    );
    for wire in [
        r#"{"jsonrpc":"2.0","id":null,"result":{"outcome":{"outcome":"cancelled"}}}"#,
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"unavailable"}}"#,
    ] {
        AcpMessage::parse(1, wire)
            .unwrap()
            .validate_response_to(&empty)
            .unwrap();
    }
}

#[test]
fn exact_id_correlation_distinguishes_number_string_null_and_absent() {
    for (request_id, response_id, accepted) in [
        ("9007199254740993", "9007199254740993", true),
        ("9007199254740993", "9007199254740992", false),
        ("9007199254740993", "\"9007199254740993\"", false),
        ("\"p1\"", "\"p1\"", true),
        ("\"p1\"", "null", false),
        ("null", "null", true),
        ("-0", "0", true),
        ("0", "-0", true),
        ("0", "0.0", true),
        ("1", "1e0", true),
        ("9223372036854775807", "9223372036854775807", true),
        ("-9223372036854775808", "-9223372036854775808", true),
    ] {
        let request_wire =
            format!(r#"{{"jsonrpc":"2.0","id":{request_id},"method":"_extension"}}"#);
        let response_wire = format!(r#"{{"jsonrpc":"2.0","id":{response_id},"result":null}}"#);
        let request = AcpMessage::parse(1, &request_wire).unwrap();
        let response = AcpMessage::parse(1, &response_wire).unwrap();
        assert_eq!(
            response.validate_response_to(&request).is_ok(),
            accepted,
            "{request_id} / {response_id}"
        );
        assert_eq!(request.raw_json(), request_wire);
        assert_eq!(response.raw_json(), response_wire);
    }
    let notification = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"_extension"}"#).unwrap();
    assert_eq!(notification.id(), None);
    let null_request =
        AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":null,"method":"_extension"}"#).unwrap();
    assert_eq!(null_request.id(), Some(&Value::Null));
    assert_eq!(null_request.kind(), AcpMessageKind::Request);
    let null_response =
        AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":null,"result":null}"#).unwrap();
    assert!(null_response.validate_response_to(&notification).is_err());
    assert!(notification.validate_response_to(&null_request).is_err());
}

#[test]
fn one_method_cannot_smuggle_another_methods_result() {
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"same","method":"session/prompt","params":{"sessionId":"s","prompt":[]}}"#).unwrap();
    let response = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":"same","result":{"sessionId":"different"}}"#,
    )
    .unwrap();
    assert!(response.validate_response_to(&request).is_err());
    let bad_stop = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":"same","result":{"stopReason":"error"}}"#,
    )
    .unwrap();
    assert!(bad_stop.validate_response_to(&request).is_err());
}

#[test]
fn valid_stable_methods_and_updates_roundtrip_without_data_loss() {
    let fixture = fixture();
    for entry in fixture["valid"].as_array().unwrap() {
        let wire = serde_json::to_string(&entry["message"]).unwrap();
        let message = AcpMessage::parse(1, &wire)
            .unwrap_or_else(|error| panic!("{}: {error}", entry["name"]));
        assert_eq!(message.raw_json(), wire);
        assert_eq!(message.value(), &entry["message"]);
        let expected = match entry["kind"].as_str().unwrap() {
            "request" => AcpMessageKind::Request,
            "response" => AcpMessageKind::Response,
            "notification" => AcpMessageKind::Notification,
            other => panic!("unknown fixture kind {other}"),
        };
        assert_eq!(message.kind(), expected, "{}", entry["name"]);
    }
}

#[test]
fn rejects_negative_schema_shapes_and_malformed_envelopes() {
    let fixture = fixture();
    for entry in fixture["negative"].as_array().unwrap() {
        let wire = serde_json::to_string(&entry["message"]).unwrap();
        assert!(AcpMessage::parse(1, &wire).is_err(), "{}", entry["name"]);
    }
    for entry in fixture["rawNegative"].as_array().unwrap() {
        assert!(
            AcpMessage::parse(1, entry["wire"].as_str().unwrap()).is_err(),
            "{}",
            entry["name"]
        );
    }
}

#[test]
fn rejects_foreign_representation_version() {
    let wire = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#;
    assert!(AcpMessage::parse(2, wire).is_err());
    assert!(AcpMessage::parse(0, wire).is_err());
    assert!(AcpMessage::parse(1, wire).is_ok());
}

#[test]
fn numbers_beyond_js_safe_integer_and_exact_decimals_are_not_rounded() {
    let wire = r#" {"jsonrpc":"2.0","id":9007199254740993,"method":"_extension","params":{"big":18446744073709551616000001,"decimal":0.123456789012345678901234567890,"exp":1e400}} "#;
    let message = AcpMessage::parse(1, wire).unwrap();
    assert_eq!(message.raw_json(), wire.trim());
    assert_eq!(message.value()["id"].to_string(), "9007199254740993");
    assert_eq!(
        message.value()["params"]["big"].to_string(),
        "18446744073709551616000001"
    );
    assert_eq!(
        message.value()["params"]["decimal"].to_string(),
        "0.123456789012345678901234567890"
    );
    assert_eq!(message.value()["params"]["exp"].to_string(), "1e+400");
    assert_eq!(message.raw_json(), wire.trim());
    let second = AcpMessage::parse(1, message.raw_json()).unwrap();
    assert_eq!(second.value(), message.value());
    let usage = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"usage_update","used":9007199254740993,"size":18446744073709551615,"cost":{"amount":0.123456789012345678901234567890,"currency":"USD"}}}}"#;
    let message = AcpMessage::parse(1, usage).unwrap();
    assert_eq!(
        message.value()["params"]["update"]["used"].to_string(),
        "9007199254740993"
    );
    assert_eq!(
        message.value()["params"]["update"]["size"].to_string(),
        "18446744073709551615"
    );
    assert_eq!(message.raw_json(), usage);
}

#[test]
fn pinned_artifacts_match_upstream_hashes_and_are_local_only() {
    use nexus_contracts::acp::{ACP_SCHEMA, ACP_SCHEMA_SHA256};
    let provenance: Value = serde_json::from_str(include_str!(
        "../../../../sdk/fixtures/acp/provenance.json"
    ))
    .unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(ACP_SCHEMA.as_bytes())),
        ACP_SCHEMA_SHA256
    );
    assert_eq!(provenance["schemaSha256"], ACP_SCHEMA_SHA256);
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(include_bytes!("../schema/acp/LICENSE"))
        ),
        provenance["licenseSha256"].as_str().unwrap()
    );
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(include_bytes!("../../../../sdk/fixtures/acp/meta.json"))
        ),
        provenance["metaSha256"].as_str().unwrap()
    );
    let meta: Value =
        serde_json::from_str(include_str!("../../../../sdk/fixtures/acp/meta.json")).unwrap();
    assert_eq!(meta["version"], 1);
    assert_eq!(provenance["schemaModified"], false);
    fn local_refs(value: &Value) {
        match value {
            Value::Object(object) => {
                if let Some(reference) = object.get("$ref") {
                    assert!(reference.as_str().unwrap().starts_with("#/"));
                }
                for child in object.values() {
                    local_refs(child);
                }
            }
            Value::Array(array) => {
                for child in array {
                    local_refs(child);
                }
            }
            _ => {}
        }
    }
    local_refs(&serde_json::from_str(ACP_SCHEMA).unwrap());
}

#[test]
fn executable_fixtures_cover_every_stable_method_update_and_capability_definition() {
    use nexus_contracts::acp::ACP_SCHEMA;
    let schema: Value = serde_json::from_str(ACP_SCHEMA).unwrap();
    let inventory: Value = serde_json::from_str(include_str!(
        "../../../../sdk/fixtures/acp-capabilities.json"
    ))
    .unwrap();
    let fixtures = fixture();
    let valid = fixtures["valid"].as_array().unwrap();
    let mut methods = BTreeSet::new();
    let mut updates = BTreeSet::new();
    for entry in valid {
        let parsed = parse(&entry["message"]); // Inventory must be executable.
        if let Some(method) = parsed.method() {
            methods.insert(method.to_owned());
        }
        if let Some(update) = parsed.value()["params"]["update"]["sessionUpdate"].as_str() {
            updates.insert(update.to_owned());
        }
    }
    let definitions = schema["$defs"].as_object().unwrap();
    for (name, definition) in definitions {
        if let Some(method) = definition.get("x-method") {
            assert!(methods.contains(method.as_str().unwrap()), "{name}");
            assert_eq!(inventory["stable"]["methods"][name]["method"], *method);
            assert_eq!(
                inventory["stable"]["methods"][name]["side"],
                definition["x-side"]
            );
            if name.ends_with("Request") {
                assert!(
                    fixtures["negative"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|case| case["message"]["method"] == *method),
                    "{name} negative"
                );
            }
        }
        if name.ends_with("Capabilities") {
            let keys: BTreeSet<_> = definition
                .get("properties")
                .and_then(Value::as_object)
                .map(|object| object.keys().map(String::as_str).collect())
                .unwrap_or_default();
            let inventoried: BTreeSet<_> = inventory["stable"]["capabilityDefinitions"][name]
                .as_array()
                .unwrap()
                .iter()
                .map(|key| key.as_str().unwrap())
                .collect();
            assert_eq!(keys, inventoried, "{name}");
        }
    }
    let expected_updates: BTreeSet<_> = schema["$defs"]["SessionUpdate"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|variant| {
            variant["properties"]["sessionUpdate"]["const"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(updates, expected_updates);
    assert_eq!(inventory["native"]["sdk"]["version"], "0.15.0");
    assert_eq!(inventory["native"]["schema"]["version"], "0.14.0");
    assert_eq!(inventory["native"]["changedByThisSlice"], false);
    assert_eq!(inventory["excluded"]["providerCapabilityWitnesses"], false);
}

#[test]
fn null_and_absent_tool_compaction_and_error_fields_remain_distinct() {
    let absent = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"tool_call_update","toolCallId":"t"}}}"#).unwrap();
    let null = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"tool_call_update","toolCallId":"t","rawOutput":null}}}"#).unwrap();
    assert!(!absent.value()["params"]["update"]
        .as_object()
        .unwrap()
        .contains_key("rawOutput"));
    assert!(null.value()["params"]["update"]
        .as_object()
        .unwrap()
        .contains_key("rawOutput"));
    let fixture = fixture();
    let entries = fixture["valid"].as_array().unwrap();
    let absent = parse(
        &entries
            .iter()
            .find(|entry| entry["name"] == "compaction-absent")
            .unwrap()["message"],
    );
    let null = parse(
        &entries
            .iter()
            .find(|entry| entry["name"] == "compaction-null")
            .unwrap()["message"],
    );
    for field in ["summary", "error", "_meta"] {
        assert!(absent.value()["params"]["update"].get(field).is_none());
        assert_eq!(
            null.value()["params"]["update"].get(field),
            Some(&Value::Null)
        );
    }
    let absent = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32602,"message":"rejected"}}"#,
    )
    .unwrap();
    let null = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32602,"message":"rejected","data":null}}"#,
    )
    .unwrap();
    assert!(absent.value()["error"].get("data").is_none());
    assert_eq!(null.value()["error"].get("data"), Some(&Value::Null));
}

#[test]
fn diagnostics_never_echo_native_content_or_object_keys() {
    let secret = "native-content-secret-iVBORw0KGgo";
    let bad = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"s","prompt":[{{"type":"image","data":"{secret}"}}]}}}}"#
    );
    let error = AcpMessage::parse(1, &bad).unwrap_err();
    assert!(!error.to_string().contains(secret));
    assert!(!format!("{error:?}").contains(secret));
    let duplicate = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{{"{secret}":1,"{secret}":2}}}}"#
    );
    let error = AcpMessage::parse(1, &duplicate).unwrap_err();
    assert!(!error.to_string().contains(secret));
    let valid = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{{"opaque":"{secret}"}}}}"#
    );
    assert!(!format!("{:?}", AcpMessage::parse(1, &valid).unwrap()).contains(secret));
}

#[test]
fn opaque_objects_cannot_be_confused_with_serde_internal_number_or_raw_tokens() {
    let key = "$serde_json::private::Number";
    let payload = "12345678901234567890";
    let params = serde_json::json!({key: payload});
    let wire = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{params}}}"#);
    let message = AcpMessage::parse(1, &wire).expect("ordinary opaque object");
    assert_eq!(
        message.value()["params"].get(key),
        Some(&Value::String(payload.into()))
    );
    assert_eq!(message.raw_json(), wire);
    for params in [
        format!(r#"{{"{key}":"{payload}","sibling":{{"big":18446744073709551616000001}}}}"#),
        format!(r#"{{"sibling":false,"{key}":"{payload}"}}"#),
        format!(
            r#"[{{"nested":{{"{key}":"{payload}"}}}},{{"n":0.123456789012345678901234567890}}]"#
        ),
    ] {
        let wire = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{params}}}"#);
        let message = AcpMessage::parse(1, &wire).expect("opaque object with siblings");
        let object = if message.value()["params"].is_array() {
            &message.value()["params"][0]["nested"]
        } else {
            &message.value()["params"]
        };
        assert_eq!(object.get(key), Some(&Value::String(payload.into())));
        assert_eq!(message.raw_json(), wire);
    }
    let duplicate = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{{"{key}":"{payload}","{key}":"other"}}}}"#
    );
    assert!(AcpMessage::parse(1, &duplicate).is_err());

    // serde_json 1.0.157 rejects raw-value marker keys inside RawValue parsing.
    let raw_key = "$serde_json::private::RawValue";
    let raw_params = serde_json::json!({raw_key: "null"});
    let raw_wire =
        format!(r#"{{"jsonrpc":"2.0","id":1,"method":"_extension","params":{raw_params}}}"#);
    assert_eq!(
        AcpMessage::parse(1, &raw_wire).unwrap_err(),
        AcpValidationError::InvalidJson
    );
}

#[test]
fn structured_value_reads_are_lossless_without_generic_raw_serialization() {
    let wire = r#"{"jsonrpc":"2.0","id":1,"method":"_extension","params":{"$serde_json::private::Number":"12345678901234567890"}}"#;
    let message = AcpMessage::parse(1, wire).unwrap();
    assert_eq!(
        serde_json::to_value(message.value()).unwrap(),
        *message.value()
    );
}

#[test]
fn schema_integer_widths_apply_to_nested_request_and_notification_fields() {
    for (number, accepted) in [
        ("0", true),
        ("4294967295", true),
        ("null", true),
        ("-1", false),
        ("4294967296", false),
    ] {
        for field in ["line", "limit"] {
            let wire = format!(
                r#"{{"jsonrpc":"2.0","id":"read","method":"fs/read_text_file","params":{{"sessionId":"s","path":"/x","{field}":{number}}}}}"#
            );
            assert_eq!(
                AcpMessage::parse(1, &wire).is_ok(),
                accepted,
                "fs {field} {number}"
            );
        }
    }
    for (number, accepted) in [
        ("0", true),
        ("18446744073709551615", true),
        ("-1", false),
        ("18446744073709551616", false),
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"s","update":{{"sessionUpdate":"usage_update","used":{number},"size":{number}}}}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "usage {number}"
        );
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":"term","method":"terminal/create","params":{{"sessionId":"s","command":"pwd","outputByteLimit":{number}}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "outputByteLimit {number}"
        );
    }
    for (number, accepted) in [
        ("-9223372036854775808", true),
        ("9223372036854775807", true),
        ("-9223372036854775809", false),
        ("9223372036854775808", false),
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":"p","method":"session/prompt","params":{{"sessionId":"s","prompt":[{{"type":"resource_link","name":"x","uri":"file:///x","size":{number}}}]}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "resource size {number}"
        );
        let wire = format!(
            r#"{{"jsonrpc":"2.0","method":"$/cancel_request","params":{{"requestId":{number}}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "nested request ID {number}"
        );
    }
    for (number, accepted) in [
        ("0", true),
        ("65535", true),
        ("-1", false),
        ("65536", false),
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":"i","method":"initialize","params":{{"protocolVersion":{number}}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "uint16 {number}"
        );
    }
}

#[test]
fn schema_integer_widths_apply_to_correlated_results_and_error_codes() {
    let request = AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":"wait","method":"terminal/wait_for_exit","params":{"sessionId":"s","terminalId":"t"}}"#).unwrap();
    for (number, accepted) in [
        ("0", true),
        ("4294967295", true),
        ("null", true),
        ("-1", false),
        ("4294967296", false),
    ] {
        let wire = format!(r#"{{"jsonrpc":"2.0","id":"wait","result":{{"exitCode":{number}}}}}"#);
        let response = AcpMessage::parse(1, &wire).unwrap();
        assert_eq!(
            response.validate_response_to(&request).is_ok(),
            accepted,
            "exitCode {number}"
        );
    }
    for (number, accepted) in [
        ("-2147483648", true),
        ("2147483647", true),
        ("-2147483649", false),
        ("2147483648", false),
    ] {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","id":null,"error":{{"code":{number},"message":"rejected"}}}}"#
        );
        assert_eq!(
            AcpMessage::parse(1, &wire).is_ok(),
            accepted,
            "error code {number}"
        );
    }
}

#[test]
fn ordered_mixed_content_is_not_flattened() {
    let wire = r#"{"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"acp_public_1","prompt":[{"type":"text","text":"Inspect this"},{"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}],"_meta":{"fixture":"mixed-content"}}}"#;
    let message = AcpMessage::parse(1, wire).expect("stable-v1 mixed content representation");
    assert_eq!(message.kind(), AcpMessageKind::Request);
    assert_eq!(message.raw_json(), wire);
    assert_eq!(message.value()["params"]["prompt"][1]["type"], "image");
}

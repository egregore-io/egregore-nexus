//! Independent Rust verification of Control v1 HMAC-SHA256 wire codec and all
//! `nexus-proxy` commit `6df806ecea0741ab5912ce8865e687735fa36015` golden vectors
//! (2 positive + 19 negative raw-byte cases) plus replay capacity & duplicate-header checks.

use nexus::daemon::proxy_control::hmac_v1::{
    control_signing_bytes, encode_base64url_unpadded, extract_control_header_from_map,
    extract_single_control_header, sign_control, verify_control, ControlDirection, ControlKey,
    ControlProof, ControlReplayFence, ExpectedControlContext, UnsignedControlProof,
    CONTROL_PROOF_HEADER, CONTROL_PROTOCOL_SHA256,
};
use nexus_common::sha256_hex;
use nexus_contracts::{PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode};
use serde_json::Value;

const FIXTURE_BYTES: &[u8] = include_bytes!("fixtures/t1010_control_v1.json");
const EXPECTED_FIXTURE_SHA256: &str =
    "98fde18ae3afe234b572b861c5cd1a2736202472efde13b6f291298d5ecd1f5e";

fn decode_hex(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0, "odd hex length");
    let b = hex.as_bytes();
    let mut out = Vec::with_capacity(hex.len() / 2);
    for i in (0..b.len()).step_by(2) {
        let s = std::str::from_utf8(&b[i..i + 2]).unwrap();
        out.push(u8::from_str_radix(s, 16).unwrap());
    }
    out
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn expected_from_vector(source: &Value, request_digest: Option<&str>) -> ExpectedControlContext {
    let proof = &source["proof"];
    let direction = ControlDirection::parse(proof["direction"].as_str().unwrap()).unwrap();
    let mut expected = ExpectedControlContext {
        direction,
        grant_id: proof["grantId"].as_str().unwrap().to_string(),
        manifest_digest: proof["manifestDigest"].as_str().unwrap().to_string(),
        core_epoch: proof["coreEpoch"].as_u64().unwrap(),
        instance_id: proof["instanceId"].as_str().map(str::to_string),
        allow_health_discovery: false,
        request_id: None,
        request_digest: None,
    };
    if direction == ControlDirection::PluginToCore {
        expected.request_id = Some(proof["requestId"].as_str().unwrap().to_string());
        expected.request_digest = request_digest.map(str::to_string);
    }
    expected
}

fn check_positive_vector(
    key: &ControlKey,
    now_ms: u64,
    vec_val: &Value,
    request_digest_for_reply: Option<&str>,
) {
    let proof_val = &vec_val["proof"];
    let proof = ControlProof::from_json_value(proof_val).unwrap();
    let method = vec_val["method"].as_str().unwrap();
    let path = vec_val["path"].as_str().unwrap();
    let status = vec_val["status"].as_u64().map(|s| s as u16);
    let body = decode_hex(vec_val["bodyHex"].as_str().unwrap());

    // 1. Check individual LPu32BE fieldHex entries and exact concatenated signingBytesHex.
    let field_hexes = vec_val["fieldHex"].as_array().unwrap();
    assert_eq!(field_hexes.len(), 16);
    let mut rebuilt_signing = Vec::new();
    for f in field_hexes {
        let fb = decode_hex(f.as_str().unwrap());
        rebuilt_signing.extend_from_slice(&(fb.len() as u32).to_be_bytes());
        rebuilt_signing.extend_from_slice(&fb);
    }
    let expected_signing = decode_hex(vec_val["signingBytesHex"].as_str().unwrap());
    assert_eq!(rebuilt_signing, expected_signing);

    let computed_signing = control_signing_bytes(&proof, method, path, &body).unwrap();
    assert_eq!(computed_signing, expected_signing);
    assert_eq!(
        sha256_hex(&computed_signing),
        vec_val["messageDigest"].as_str().unwrap()
    );

    // 2. Check sign_control produces the exact MAC and messageDigest.
    let signed = sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: proof.direction,
            grant_id: proof.grant_id.clone(),
            manifest_digest: proof.manifest_digest.clone(),
            request_id: proof.request_id.clone(),
            issued_at_ms: proof.issued_at_ms,
            expires_at_ms: proof.expires_at_ms,
            nonce: proof.nonce.clone(),
            instance_id: proof.instance_id.clone(),
            core_epoch: proof.core_epoch,
            operation: proof.operation,
            status: proof.status,
            request_digest: proof.request_digest.clone(),
        },
        method,
        path,
        &body,
        key,
    )
    .unwrap();
    assert_eq!(signed.proof.mac, vec_val["macHex"].as_str().unwrap());
    assert_eq!(
        signed.message_digest,
        vec_val["messageDigest"].as_str().unwrap()
    );

    // 3. Check verify_control accepts the exact wire header & raw body.
    let raw_header = encode_base64url_unpadded(&serde_json::to_vec(proof_val).unwrap());
    let expected = expected_from_vector(vec_val, request_digest_for_reply);
    let mut fence = ControlReplayFence::default();
    let verified = verify_control(
        &raw_header,
        method,
        path,
        status,
        &body,
        key,
        &expected,
        now_ms,
        &mut fence,
    )
    .unwrap();
    assert_eq!(verified.proof, proof);
    assert_eq!(
        verified.message_digest,
        vec_val["messageDigest"].as_str().unwrap()
    );
}

#[test]
fn protocol_sha_and_fixture_sha_match_authoritative_pin() {
    assert_eq!(
        CONTROL_PROTOCOL_SHA256,
        "4fa53be896b3027452a905e94ccc32eba6c2cb0f19137bcca4d19aae83617b99"
    );
    assert_eq!(sha256_hex(FIXTURE_BYTES), EXPECTED_FIXTURE_SHA256);
}

#[test]
fn verifies_positive_request_and_reply_golden_vectors() {
    let fixture: Value = serde_json::from_slice(FIXTURE_BYTES).unwrap();
    let key = ControlKey::from_hex(fixture["publicTestKeyHex"].as_str().unwrap()).unwrap();
    let now_ms = fixture["nowMs"].as_u64().unwrap();

    check_positive_vector(&key, now_ms, &fixture["request"], None);
    let req_digest = fixture["request"]["messageDigest"].as_str().unwrap();
    check_positive_vector(&key, now_ms, &fixture["reply"], Some(req_digest));
}

#[test]
fn verifies_all_19_negative_golden_vectors_verbatim() {
    let fixture: Value = serde_json::from_slice(FIXTURE_BYTES).unwrap();
    let key = ControlKey::from_hex(fixture["publicTestKeyHex"].as_str().unwrap()).unwrap();
    let default_now_ms = fixture["nowMs"].as_u64().unwrap();
    let req_digest = fixture["request"]["messageDigest"].as_str().unwrap();

    let negatives = fixture["negativeCases"].as_array().unwrap();
    assert_eq!(negatives.len(), 19, "expected exact 19 negative vectors");

    for case in negatives {
        let name = case["name"].as_str().unwrap();
        let source_name = case["source"].as_str().unwrap();
        let source = &fixture[source_name];
        let method = source["method"].as_str().unwrap();
        let path = source["path"].as_str().unwrap();
        let status = source["status"].as_u64().map(|s| s as u16);
        let now_ms = case["nowMs"].as_u64().unwrap_or(default_now_ms);
        let expected_code: ProxyControlRefusalCode =
            case["expectedCode"].as_str().unwrap().parse().unwrap();

        let body = if let Some(hex) = case["bodyHex"].as_str() {
            decode_hex(hex)
        } else {
            decode_hex(source["bodyHex"].as_str().unwrap())
        };

        let header = if let Some(h) = case["header"].as_str() {
            h.to_string()
        } else {
            let mut proof_obj = source["proof"].as_object().unwrap().clone();
            if let Some(overrides) = case.get("overrideProof").and_then(Value::as_object) {
                for (k, v) in overrides {
                    proof_obj.insert(k.clone(), v.clone());
                }
            }
            encode_base64url_unpadded(&serde_json::to_vec(&Value::Object(proof_obj)).unwrap())
        };

        let mut expected = expected_from_vector(
            source,
            if source_name == "reply" {
                Some(req_digest)
            } else {
                None
            },
        );
        if let Some(overrides) = case.get("overrideExpected").and_then(Value::as_object) {
            if let Some(rd) = overrides.get("requestDigest").and_then(Value::as_str) {
                expected.request_digest = Some(rd.to_string());
            }
        }

        let mut fence = ControlReplayFence::default();
        if case["verifyTwice"].as_bool() == Some(true) {
            verify_control(
                &header, method, path, status, &body, &key, &expected, now_ms, &mut fence,
            )
            .unwrap_or_else(|e| panic!("case {name:?} first verification should pass: {e}"));
        }

        let err = verify_control(
            &header, method, path, status, &body, &key, &expected, now_ms, &mut fence,
        )
        .expect_err(&format!("negative vector {name:?} must fail"));
        assert_eq!(
            err.code, expected_code,
            "negative vector {name:?} returned {}, expected {}",
            err.code, expected_code
        );
    }
}

#[test]
fn replay_fence_refuses_saturation_without_evicting_live_nonces_and_blocks_clock_rollback() {
    let fixture: Value = serde_json::from_slice(FIXTURE_BYTES).unwrap();
    let key = ControlKey::from_hex(fixture["publicTestKeyHex"].as_str().unwrap()).unwrap();
    let now_ms = fixture["nowMs"].as_u64().unwrap();
    let body = decode_hex(fixture["request"]["bodyHex"].as_str().unwrap());
    let base_proof = ControlProof::from_json_value(&fixture["request"]["proof"]).unwrap();
    let expected = expected_from_vector(&fixture["request"], None);

    let mut fence = ControlReplayFence::new(2).unwrap();

    // Fill capacity (2 live nonces).
    for idx in 1..=2u8 {
        let nonce = encode_hex(&[idx; 16]);
        let signed = sign_control(
            UnsignedControlProof {
                plugin_interface: PluginInterfaceVersion::V1,
                direction: ControlDirection::CoreToPlugin,
                grant_id: base_proof.grant_id.clone(),
                manifest_digest: base_proof.manifest_digest.clone(),
                request_id: base_proof.request_id.clone(),
                issued_at_ms: now_ms,
                expires_at_ms: now_ms + 10_000,
                nonce,
                instance_id: base_proof.instance_id.clone(),
                core_epoch: base_proof.core_epoch,
                operation: ProxyControlOperation::Launch,
                status: None,
                request_digest: None,
            },
            "POST",
            "/nexus/v1/launch",
            &body,
            &key,
        )
        .unwrap();
        verify_control(
            &signed.header,
            "POST",
            "/nexus/v1/launch",
            None,
            &body,
            &key,
            &expected,
            now_ms,
            &mut fence,
        )
        .unwrap();
    }
    assert_eq!(fence.len(), 2);

    // 3rd live nonce at same timestamp -> refused with ProxyCapacity (never evicts live fence).
    let third = sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: ControlDirection::CoreToPlugin,
            grant_id: base_proof.grant_id.clone(),
            manifest_digest: base_proof.manifest_digest.clone(),
            request_id: base_proof.request_id.clone(),
            issued_at_ms: now_ms,
            expires_at_ms: now_ms + 10_000,
            nonce: encode_hex(&[3; 16]),
            instance_id: base_proof.instance_id.clone(),
            core_epoch: base_proof.core_epoch,
            operation: ProxyControlOperation::Launch,
            status: None,
            request_digest: None,
        },
        "POST",
        "/nexus/v1/launch",
        &body,
        &key,
    )
    .unwrap();
    let cap_err = verify_control(
        &third.header,
        "POST",
        "/nexus/v1/launch",
        None,
        &body,
        &key,
        &expected,
        now_ms,
        &mut fence,
    )
    .unwrap_err();
    assert_eq!(cap_err.code, ProxyControlRefusalCode::ProxyCapacity);
    assert_eq!(fence.len(), 2);

    // Clock rollback -> refused with ProxyControlExpired until watermark catches up.
    let rollback_err = verify_control(
        &third.header,
        "POST",
        "/nexus/v1/launch",
        None,
        &body,
        &key,
        &expected,
        now_ms - 1,
        &mut fence,
    )
    .unwrap_err();
    assert_eq!(
        rollback_err.code,
        ProxyControlRefusalCode::ProxyControlExpired
    );

    // Once original entries expire (now_ms + 10_000), expired entries are swept and a fresh
    // request succeeds.
    let later_ms = now_ms + 10_000;
    let fourth = sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: ControlDirection::CoreToPlugin,
            grant_id: base_proof.grant_id.clone(),
            manifest_digest: base_proof.manifest_digest.clone(),
            request_id: base_proof.request_id.clone(),
            issued_at_ms: later_ms,
            expires_at_ms: later_ms + 10_000,
            nonce: encode_hex(&[4; 16]),
            instance_id: base_proof.instance_id,
            core_epoch: base_proof.core_epoch,
            operation: ProxyControlOperation::Launch,
            status: None,
            request_digest: None,
        },
        "POST",
        "/nexus/v1/launch",
        &body,
        &key,
    )
    .unwrap();
    verify_control(
        &fourth.header,
        "POST",
        "/nexus/v1/launch",
        None,
        &body,
        &key,
        &expected,
        later_ms,
        &mut fence,
    )
    .unwrap();
    assert_eq!(fence.len(), 1);
}

#[test]
fn duplicate_and_missing_control_proof_headers_are_rejected() {
    let missing =
        extract_single_control_header([("content-type", Ok("application/json"))]).unwrap_err();
    assert_eq!(missing.code, ProxyControlRefusalCode::ProxyAuthFailed);

    let single = extract_single_control_header([
        ("Content-Type", Ok("application/json")),
        ("X-Nexus-Control-Proof", Ok("abc")),
    ])
    .unwrap();
    assert_eq!(single, "abc");

    let dup = extract_single_control_header([
        (CONTROL_PROOF_HEADER, Ok("first")),
        ("X-Nexus-Control-Proof", Ok("second")),
    ])
    .unwrap_err();
    assert_eq!(dup.code, ProxyControlRefusalCode::ProxyProtocolInvalid);

    let mut map = hyper::HeaderMap::new();
    map.append(CONTROL_PROOF_HEADER, "one".parse().unwrap());
    map.append(CONTROL_PROOF_HEADER, "two".parse().unwrap());
    let map_err = extract_control_header_from_map(&map).unwrap_err();
    assert_eq!(map_err.code, ProxyControlRefusalCode::ProxyProtocolInvalid);
}

#[test]
fn health_discovery_rules_and_http_status_refusal_consistency() {
    let fixture: Value = serde_json::from_slice(FIXTURE_BYTES).unwrap();
    let key = ControlKey::from_hex(fixture["publicTestKeyHex"].as_str().unwrap()).unwrap();
    let now_ms = fixture["nowMs"].as_u64().unwrap();
    let base_proof = ControlProof::from_json_value(&fixture["request"]["proof"]).unwrap();

    // Core -> Plugin health request with null instanceId allowed when plugin sets allowHealthDiscovery=true
    let health_req = sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: ControlDirection::CoreToPlugin,
            grant_id: base_proof.grant_id.clone(),
            manifest_digest: base_proof.manifest_digest.clone(),
            request_id: base_proof.request_id.clone(),
            issued_at_ms: now_ms,
            expires_at_ms: now_ms + 10_000,
            nonce: encode_hex(&[9; 16]),
            instance_id: None,
            core_epoch: base_proof.core_epoch,
            operation: ProxyControlOperation::Health,
            status: None,
            request_digest: None,
        },
        "POST",
        "/nexus/v1/health",
        b"{}",
        &key,
    )
    .unwrap();

    let mut fence = ControlReplayFence::default();
    let plugin_ctx = ExpectedControlContext {
        direction: ControlDirection::CoreToPlugin,
        grant_id: base_proof.grant_id.clone(),
        manifest_digest: base_proof.manifest_digest.clone(),
        core_epoch: base_proof.core_epoch,
        instance_id: Some(encode_hex(&[0x44; 16])),
        allow_health_discovery: true,
        request_id: None,
        request_digest: None,
    };
    verify_control(
        &health_req.header,
        "POST",
        "/nexus/v1/health",
        None,
        b"{}",
        &key,
        &plugin_ctx,
        now_ms,
        &mut fence,
    )
    .unwrap();

    // Foreign instanceId on health request MUST be refused even with allowHealthDiscovery=true.
    let foreign_health = sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: ControlDirection::CoreToPlugin,
            grant_id: base_proof.grant_id.clone(),
            manifest_digest: base_proof.manifest_digest.clone(),
            request_id: base_proof.request_id,
            issued_at_ms: now_ms,
            expires_at_ms: now_ms + 10_000,
            nonce: encode_hex(&[10; 16]),
            instance_id: Some(encode_hex(&[0xaa; 16])),
            core_epoch: base_proof.core_epoch,
            operation: ProxyControlOperation::Health,
            status: None,
            request_digest: None,
        },
        "POST",
        "/nexus/v1/health",
        b"{}",
        &key,
    )
    .unwrap();
    let err = verify_control(
        &foreign_health.header,
        "POST",
        "/nexus/v1/health",
        None,
        b"{}",
        &key,
        &plugin_ctx,
        now_ms,
        &mut fence,
    )
    .unwrap_err();
    assert_eq!(err.code, ProxyControlRefusalCode::ProxyAuthFailed);
}

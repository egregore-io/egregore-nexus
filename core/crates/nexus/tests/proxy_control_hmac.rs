//! Health-only golden qualification. Historical launch/lease fixtures stay frozen at78f1f6db.
//! This split intentionally does not restore their dormant write payloads to satisfy old tests.
use nexus::daemon::proxy_control::hmac_v1::*;
use nexus_common::sha256_hex;
use nexus_contracts::{PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode};
use serde_json::{json, Value};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/t1010_control_health_v1.json")).unwrap()
}
fn key() -> ControlKey {
    ControlKey::from_hex(&fixture()["key"].as_str().unwrap()).unwrap()
}
fn signed(which: &str) -> SignedControlMessage {
    let f = fixture();
    let v = &f["vectors"][which];
    let p = ControlProof::from_json_value(&v["proof"]).unwrap();
    sign_control(
        UnsignedControlProof {
            plugin_interface: PluginInterfaceVersion::V1,
            direction: p.direction,
            grant_id: p.grant_id,
            manifest_digest: p.manifest_digest,
            request_id: p.request_id,
            issued_at_ms: p.issued_at_ms,
            expires_at_ms: p.expires_at_ms,
            nonce: p.nonce,
            instance_id: p.instance_id,
            core_epoch: p.core_epoch,
            operation: ProxyControlOperation::Health,
            status: p.status,
            request_digest: p.request_digest,
        },
        "POST",
        "/nexus/v1/health",
        v["body"].as_str().unwrap().as_bytes(),
        &key(),
    )
    .unwrap()
}
fn expected() -> ExpectedControlContext {
    ExpectedControlContext {
        grant_id: "a".repeat(32),
        manifest_digest: "c".repeat(64),
        core_epoch: 1,
        request_id: "d".repeat(32),
        request_digest: fixture()["vectors"]["request"]["messageDigest"]
            .as_str()
            .unwrap()
            .into(),
    }
}

fn verify(
    s: &SignedControlMessage,
    e: &ExpectedControlContext,
    now: u64,
    fence: &mut ControlReplayFence,
) -> Result<VerifiedControlMessage, ProxyControlError> {
    verify_control(
        &s.header,
        "POST",
        "/nexus/v1/health",
        s.proof.status.unwrap_or(200),
        &s.body,
        &key(),
        e,
        now,
        fence,
    )
}
#[test]
fn health_request_and_reply_match_independent_lp_hmac_goldens() {
    for which in ["request", "reply"] {
        let f = fixture();
        let v = &f["vectors"][which];
        let s = signed(which);
        assert_eq!(serde_json::to_value(&s.proof).unwrap(), v["proof"]);
        assert_eq!(s.message_digest, v["messageDigest"]);
        let bytes = control_signing_bytes(&s.proof, "POST", "/nexus/v1/health", &s.body).unwrap();
        let hex = bytes.iter().map(|x| format!("{x:02x}")).collect::<String>();
        assert_eq!(hex, v["signingHex"]);
        assert_eq!(sha256_hex(&bytes), s.message_digest);
        // Request vectors still pin exact outgoing bytes/MAC. The reader intentionally
        // accepts only incoming replies; a valid signed request is not a reply capability.
        let verified = verify(&s, &expected(), 15000, &mut ControlReplayFence::default());
        if which == "reply" {
            verified.unwrap();
        } else {
            assert!(verified.is_err());
        }
    }
}
#[test]
fn signed_health_refuses_mutated_body_wrong_key_context_and_expiry() {
    let s = signed("reply");
    let e = expected();
    for index in 0..5 {
        let mut e = e.clone();
        match index {
            0 => e.grant_id = "0".repeat(32),
            1 => e.manifest_digest = "0".repeat(64),
            2 => e.core_epoch = 2,
            3 => e.request_id = "0".repeat(32),
            _ => e.request_digest = "0".repeat(64),
        }
        assert!(verify(&s, &e, 15000, &mut ControlReplayFence::default()).is_err());
    }
    assert!(verify(&s, &e, 20001, &mut ControlReplayFence::default()).is_err());
    assert!(verify_control(
        &s.header,
        "POST",
        "/nexus/v1/health",
        200,
        b"{}",
        &key(),
        &e,
        15000,
        &mut ControlReplayFence::default()
    )
    .is_err());
    assert!(verify_control(
        &s.header,
        "POST",
        "/nexus/v1/health",
        200,
        &s.body,
        &ControlKey::from_hex(&"00".repeat(32)).unwrap(),
        &e,
        15000,
        &mut ControlReplayFence::default()
    )
    .is_err());
    let mut fence = ControlReplayFence::default();
    verify(&s, &e, 15000, &mut fence).unwrap();
    assert_eq!(
        verify(&s, &e, 15000, &mut fence).unwrap_err().code,
        ProxyControlRefusalCode::ProxyReplay
    );
}
#[test]
fn health_codec_is_closed_and_rejects_duplicate_json_and_nonhealth_operations() {
    assert!(parse_control_json(br#"{"x":1,"x":2}"#, 65536).is_err());
    for bad in [br#"{"x":1.0}"# as &[u8], br#"{"x":-0}"#, br#"{"x":1e0}"#] {
        assert!(parse_control_json(bad, 65536).is_err());
    }
    let mut p = fixture()["vectors"]["request"]["proof"].clone();
    p["extra"] = true.into();
    assert!(ControlProof::from_json_value(&p).is_err());
    let mut tb = fixture()["vectors"]["request"]["proof"].clone();
    tb["operation"] = "turn.boundary".into();
    assert!(ControlProof::from_json_value(&tb).is_ok());
    for op in ["bogus.op", ""] {
        let mut p = fixture()["vectors"]["request"]["proof"].clone();
        p["operation"] = op.into();
        assert!(ControlProof::from_json_value(&p).is_err());
    }
    assert!(extract_single_control_header([
        (CONTROL_PROOF_HEADER, Ok("a")),
        (CONTROL_PROOF_HEADER, Ok("b"))
    ])
    .is_err());
    let mut p = fixture()["vectors"]["request"]["proof"].clone();
    p["body"] = json!({});
    assert!(ControlProof::from_json_value(&p).is_err());
}

// SPDX-License-Identifier: Apache-2.0
//! Immutable gap markers and gap-refill records matching `nexus_pact_recorder.gap_codec`.

use crate::codec::{
    MAX_EVENT_DEPTH, MAX_RECORD_BYTES, canonical_same, json_depth, sha256_hex, source_identity,
    strip_record_timestamp, validate_binding, validate_portable, validate_token_str,
};
use crate::protocol::{
    RecorderError, Result, decode_json, encode_canonical_json_bytes, encode_response, require,
    require_fields, validate_identifier, validate_identifier_str,
};
use serde_json::{Value, json};

pub const GAP_KIND: &str = "nexus.recording.gap.v1";

const MAX_SAFE_U64: u64 = (1u64 << 53) - 1;

fn nonneg_safe_int(value: &Value) -> Result<u64> {
    let n = value
        .as_u64()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require(n <= MAX_SAFE_U64, "invalid_request")?;
    Ok(n)
}

pub fn validate_gap(value: &Value) -> Result<Value> {
    require(value.is_object(), "invalid_request")?;
    validate_portable(value, 0)?;
    require(json_depth(value) <= MAX_EVENT_DEPTH, "invalid_request")?;
    let normalized = decode_json(&encode_response(value)?)?;
    let obj = normalized
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require_fields(
        obj,
        &[
            "gapId",
            "fromSeq",
            "toSeq",
            "missedCount",
            "fromMs",
            "toMs",
            "reason",
        ],
    )?;
    validate_identifier(&obj["gapId"], false)?;
    let from_seq = nonneg_safe_int(&obj["fromSeq"])?;
    let to_seq = nonneg_safe_int(&obj["toSeq"])?;
    let missed = nonneg_safe_int(&obj["missedCount"])?;
    let from_ms = nonneg_safe_int(&obj["fromMs"])?;
    let to_ms = nonneg_safe_int(&obj["toMs"])?;
    require(
        from_seq <= to_seq && missed >= 1 && from_ms <= to_ms,
        "invalid_request",
    )?;
    let reason = obj["reason"]
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require(
        matches!(
            reason,
            "rolled_off" | "partial_batch_rolled_off" | "window_rolled_off" | "source_gap"
        ),
        "invalid_request",
    )?;
    Ok(normalized)
}

pub fn gap_record_identity(binding: &Value, gap_id: &str) -> Result<String> {
    let src = source_identity(binding)?;
    validate_identifier_str(gap_id, false)?;
    let pair = json!([src, gap_id]);
    Ok(format!("gap_{}", sha256_hex(&encode_response(&pair)?)))
}

pub fn gap_batch_identity(binding: &Value, gap_id: &str) -> Result<String> {
    let src = source_identity(binding)?;
    validate_identifier_str(gap_id, false)?;
    let pair = json!([src, gap_id]);
    Ok(format!("gapb_{}", sha256_hex(&encode_response(&pair)?)))
}

pub fn encode_gap_record(binding: &Value, gap: &Value, generation: &str) -> Result<Value> {
    validate_binding(binding)?;
    validate_token_str(generation)?;
    let normalized = validate_gap(gap)?;
    let gap_id = normalized["gapId"]
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    let record = json!({
        "schema": GAP_KIND,
        "kind": GAP_KIND,
        "record_id": gap_record_identity(binding, gap_id)?,
        "payload": {
            "version": 1,
            "binding": binding,
            "generation": generation,
            "gap": normalized,
        },
        "content_refs": [],
        "external_refs": [],
        "index_keys": [source_identity(binding)?],
    });
    encode_canonical_json_bytes(&record, MAX_RECORD_BYTES)?;
    Ok(record)
}

pub fn decode_gap_record(record: &Value, binding: &Value) -> Result<Value> {
    validate_binding(binding)?;
    let obj = record
        .as_object()
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    require(
        obj.get("schema").and_then(Value::as_str) == Some(GAP_KIND)
            && obj.get("kind").and_then(Value::as_str) == Some(GAP_KIND),
        "corrupt_evidence",
    )?;
    let payload = obj
        .get("payload")
        .and_then(Value::as_object)
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    require_fields(payload, &["version", "binding", "generation", "gap"])
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    require(
        payload["version"].as_u64() == Some(1) && canonical_same(&payload["binding"], binding)?,
        "corrupt_evidence",
    )?;
    let generation = payload["generation"]
        .as_str()
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    validate_token_str(generation).map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let canonical = strip_record_timestamp(record)?;
    let gap = validate_gap(&payload["gap"]).map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let reencoded = encode_gap_record(binding, &gap, generation)?;
    require(canonical_same(&reencoded, &canonical)?, "corrupt_evidence")?;
    Ok(gap)
}

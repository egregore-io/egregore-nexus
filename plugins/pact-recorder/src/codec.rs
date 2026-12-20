// SPDX-License-Identifier: Apache-2.0
//! Canonical hook/pipeline codecs matching `nexus_pact_recorder.{hook_codec,pipeline_codec}` byte-for-byte.

use crate::protocol::{
    MAX_FRAME_BYTES, RecorderError, Result, decode_json, encode_canonical_json_bytes,
    encode_response, require, require_fields,
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

pub const HOOK_PROTOCOL: &str = "nexus.agent-hook/v1";
pub const HOOK_KIND: &str = "nexus.recording.hook.v1";
pub const HOOK_CHUNK_KIND: &str = "nexus.recording.hook.chunk.v1";

pub const CHUNK_BYTES: usize = 256 * 1024;
pub const SMALL_RECORD_BYTES: usize = 512 * 1024;
pub const MAX_RECORD_BYTES: usize = 1024 * 1024;
pub const MAX_JSON_DEPTH: usize = 66;
pub const MAX_EVENT_DEPTH: usize = 64;

const MAX_SAFE_INT: i64 = (1i64 << 53) - 1;

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub fn validate_token(value: &Value) -> Result<&str> {
    let s = value
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    validate_token_str(s)?;
    Ok(s)
}

pub fn validate_token_str(s: &str) -> Result<()> {
    require(!s.trim().is_empty(), "invalid_request")?;
    require(s.len() <= 4096, "invalid_request")?;
    for ch in s.chars() {
        let ord = ch as u32;
        require(ord >= 32 && !(127..=159).contains(&ord), "invalid_request")?;
    }
    Ok(())
}

pub fn validate_gateway_origin(gw: &str) -> Result<()> {
    validate_token_str(gw)?;
    for ch in gw.chars() {
        let ord = ch as u32;
        require(
            ord > 32 && ch != '\\' && ch != '?' && ch != '#',
            "invalid_request",
        )?;
    }
    require(!gw.ends_with('/'), "invalid_request")?;
    let rest = if let Some(r) = gw.strip_prefix("http://") {
        r
    } else if let Some(r) = gw.strip_prefix("https://") {
        r
    } else {
        return Err(RecorderError::new("invalid_request"));
    };
    let authority = rest.split('/').next().unwrap_or("");
    require(!authority.is_empty() && !authority.contains('@'), "invalid_request")?;
    // Handle IPv6 bracketed host or host[:port].
    if let Some(after_bracket) = authority.strip_prefix('[') {
        let close = after_bracket
            .find(']')
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        let host = &after_bracket[..close];
        require(!host.is_empty(), "invalid_request")?;
        let tail = &after_bracket[close + 1..];
        if !tail.is_empty() {
            let port_str = tail
                .strip_prefix(':')
                .ok_or_else(|| RecorderError::new("invalid_request"))?;
            let _port: u16 = port_str
                .parse()
                .map_err(|_| RecorderError::new("invalid_request"))?;
        }
    } else if let Some((host, port_str)) = authority.rsplit_once(':') {
        require(!host.is_empty(), "invalid_request")?;
        let _port: u16 = port_str
            .parse()
            .map_err(|_| RecorderError::new("invalid_request"))?;
    }
    Ok(())
}

pub fn validate_binding(binding: &Value) -> Result<(&str, &str, &str)> {
    let obj = binding
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require_fields(obj, &["gateway", "agentId", "sessionId"])?;
    let gw = validate_token(&obj["gateway"])?;
    let agent = validate_token(&obj["agentId"])?;
    let session = validate_token(&obj["sessionId"])?;
    validate_gateway_origin(gw)?;
    Ok((gw, agent, session))
}

pub fn validate_portable(value: &Value, depth: usize) -> Result<()> {
    require(depth <= MAX_JSON_DEPTH, "invalid_request")?;
    match value {
        Value::Null | Value::Bool(_) => Ok(()),
        Value::String(s) => {
            require(s.len() <= MAX_FRAME_BYTES, "frame_too_large")?;
            Ok(())
        }
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                require(i.abs() <= MAX_SAFE_INT, "invalid_request")?;
                Ok(())
            } else if let Some(u) = n.as_u64() {
                require(u <= MAX_SAFE_INT as u64, "invalid_request")?;
                Ok(())
            } else if let Some(f) = n.as_f64() {
                require(
                    f.is_finite()
                        && f.abs() <= MAX_SAFE_INT as f64
                        && !(f == 0.0 && f.is_sign_negative()),
                    "invalid_request",
                )?;
                Ok(())
            } else {
                Err(RecorderError::new("invalid_request"))
            }
        }
        Value::Array(arr) => {
            require(arr.len() <= MAX_FRAME_BYTES, "frame_too_large")?;
            for entry in arr {
                validate_portable(entry, depth + 1)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            require(map.len() <= MAX_FRAME_BYTES, "frame_too_large")?;
            for (k, v) in map {
                require(k.len() <= MAX_FRAME_BYTES, "frame_too_large")?;
                validate_portable(v, depth + 1)?;
            }
            Ok(())
        }
    }
}

pub fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(arr) => 1 + arr.iter().map(json_depth).max().unwrap_or(0),
        Value::Object(map) => 1 + map.values().map(json_depth).max().unwrap_or(0),
        _ => 0,
    }
}

pub fn canonical_same(left: &Value, right: &Value) -> Result<bool> {
    Ok(encode_response(left)? == encode_response(right)?)
}

pub fn validate_document(document: &Value, event: &str) -> Result<()> {
    let obj = document
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    if event == "agent.input" {
        require_fields(obj, &["kind", "data", "purpose"])?;
    } else {
        require_fields(obj, &["kind", "data"])?;
    }
    let kind = obj["kind"]
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    let data = obj["data"]
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;

    if event == "agent.input" {
        require(kind == "text", "invalid_request")?;
        let purpose = obj["purpose"]
            .as_str()
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        require(
            matches!(purpose, "prompt" | "bus_delivery" | "initial_prompt"),
            "invalid_request",
        )?;
    }

    match kind {
        "text" | "thinking" | "user_input" => {
            require(data.get("text").and_then(Value::as_str).is_some(), "invalid_request")?;
        }
        "tool_call" => {
            let id = data.get("id").and_then(Value::as_str);
            let tool = data.get("tool").and_then(Value::as_str);
            require(id.is_some() || tool.is_some(), "invalid_request")?;
            if let Some(s) = id {
                validate_token_str(s)?;
            }
            if let Some(s) = tool {
                validate_token_str(s)?;
            }
        }
        "plan" => {
            let has_text = data.get("text").and_then(Value::as_str).is_some();
            let has_entries = data.get("entries").and_then(Value::as_array).is_some();
            require(has_text || has_entries, "invalid_request")?;
        }
        "commands" => {
            require(
                data.get("commands").and_then(Value::as_array).is_some(),
                "invalid_request",
            )?;
        }
        "compaction" => {
            if let Some(op_id) = data.get("operationId") {
                validate_token(op_id)?;
            }
            if let Some(phase) = data.get("phase") {
                validate_token(phase)?;
            }
        }
        "turn_end" | "delivery_status" => {
            // readonly_freeform: any portable object
        }
        _ => return Err(RecorderError::new("invalid_request")),
    }
    Ok(())
}

pub fn validate_event(value: &Value, binding: &Value) -> Result<Value> {
    let (_, b_agent, b_session) = validate_binding(binding)?;
    validate_portable(value, 0)?;
    require(json_depth(value) <= MAX_EVENT_DEPTH, "invalid_request")?;
    let canonical = decode_json(&encode_response(value)?)?;
    let obj = canonical
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require_fields(obj, &["protocol", "invocationId", "binding", "document"])?;
    require(
        obj["protocol"].as_str() == Some(HOOK_PROTOCOL),
        "invalid_request",
    )?;
    validate_token(&obj["invocationId"])?;
    let ev_binding = obj["binding"]
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require_fields(ev_binding, &["agentId", "runtimeId", "sessionId"])?;
    for v in ev_binding.values() {
        validate_token(v)?;
    }
    require(
        ev_binding["agentId"].as_str() == Some(b_agent)
            && ev_binding["sessionId"].as_str() == Some(b_session),
        "binding_mismatch",
    )?;
    validate_document(&obj["document"], "agent.output")?;
    Ok(canonical)
}

pub fn source_identity(binding: &Value) -> Result<String> {
    validate_binding(binding)?;
    Ok(format!("nexus-hook:{}", sha256_hex(&encode_response(binding)?)))
}

pub fn recording_identity(binding: &Value) -> Result<String> {
    let src = source_identity(binding)?;
    let hex_part = src.split_once(':').map(|(_, h)| h).unwrap_or("");
    Ok(format!("nexus_hook_{hex_part}"))
}

pub fn agent_recording_identity(gateway: &str, agent_id: &str) -> Result<String> {
    let probe = json!({
        "gateway": gateway,
        "agentId": agent_id,
        "sessionId": "configuration",
    });
    validate_binding(&probe)?;
    let key = json!({ "gateway": gateway, "agentId": agent_id });
    Ok(format!("nexus_agent_{}", sha256_hex(&encode_response(&key)?)))
}

pub fn batch_identity(binding: &Value, event: &Value) -> Result<String> {
    let src = source_identity(binding)?;
    let inv_id = event
        .get("invocationId")
        .and_then(Value::as_str)
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    let pair = json!([src, inv_id]);
    Ok(format!("hook_{}", sha256_hex(&encode_response(&pair)?)))
}

pub fn multi_batch_identity(binding: &Value, events: &[Value]) -> Result<String> {
    require(!events.is_empty(), "invalid_request")?;
    if events.len() == 1 {
        return batch_identity(binding, &events[0]);
    }
    let src = source_identity(binding)?;
    let mut ids = Vec::with_capacity(events.len());
    for ev in events {
        let inv_id = ev
            .get("invocationId")
            .and_then(Value::as_str)
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        ids.push(Value::String(inv_id.to_string()));
    }
    let pair = json!([src, ids]);
    Ok(format!("hookb_{}", sha256_hex(&encode_response(&pair)?)))
}

pub fn encode_records(binding: &Value, event: &Value, generation: &str) -> Result<Vec<Value>> {
    let event = validate_event(event, binding)?;
    validate_token_str(generation)?;
    let source = source_identity(binding)?;
    let identity = batch_identity(binding, &event)?;

    let make_record = |kind: &str, record_id: String, payload: Value, indexes: Vec<String>| -> Value {
        json!({
            "schema": kind,
            "kind": kind,
            "record_id": record_id,
            "payload": payload,
            "content_refs": [],
            "external_refs": [],
            "index_keys": indexes,
        })
    };

    let small = make_record(
        HOOK_KIND,
        identity.clone(),
        json!({
            "version": 1,
            "binding": binding,
            "generation": generation,
            "event": event,
        }),
        vec![source.clone()],
    );
    if encode_response(&small)?.len() <= SMALL_RECORD_BYTES && json_depth(&small) <= MAX_EVENT_DEPTH
    {
        return Ok(vec![small]);
    }

    let raw = encode_response(&event)?;
    let mut chunks = Vec::new();
    let mut chunk_ids = Vec::new();
    for (index, chunk) in raw.chunks(CHUNK_BYTES).enumerate() {
        let data = std::str::from_utf8(chunk)
            .map_err(|_| RecorderError::new("invalid_request"))?
            .to_string();
        let rec_id = format!("{identity}_{index}");
        chunk_ids.push(Value::String(rec_id.clone()));
        let rec = make_record(
            HOOK_CHUNK_KIND,
            rec_id,
            json!({
                "version": 1,
                "encoding": "json-text",
                "index": index,
                "data": data,
            }),
            Vec::new(),
        );
        encode_canonical_json_bytes(&rec, MAX_RECORD_BYTES)?;
        chunks.push(rec);
    }

    let manifest = make_record(
        HOOK_KIND,
        identity,
        json!({
            "version": 1,
            "binding": binding,
            "generation": generation,
            "encoding": "json-text",
            "byteLength": raw.len(),
            "sha256": sha256_hex(&raw),
            "chunkIds": chunk_ids,
        }),
        vec![source],
    );
    encode_canonical_json_bytes(&manifest, MAX_RECORD_BYTES)?;
    chunks.push(manifest);
    encode_response(&Value::Array(chunks.clone()))?;
    Ok(chunks)
}

pub fn encode_batch_records(
    binding: &Value,
    events: &[Value],
    generation: &str,
) -> Result<(Vec<Value>, Vec<Value>)> {
    require(!events.is_empty(), "invalid_request")?;
    validate_token_str(generation)?;
    let mut normalized = Vec::new();
    let mut seen: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
    let mut records = Vec::new();
    for raw in events {
        let event = validate_event(raw, binding)?;
        let inv_id = event["invocationId"]
            .as_str()
            .ok_or_else(|| RecorderError::new("invalid_request"))?
            .to_string();
        if let Some(prior) = seen.get(&inv_id) {
            require(canonical_same(prior, &event)?, "idempotency_conflict")?;
            continue;
        }
        seen.insert(inv_id, event.clone());
        records.extend(encode_records(binding, &event, generation)?);
        normalized.push(event);
    }
    Ok((normalized, records))
}

pub fn strip_record_timestamp(record: &Value) -> Result<Value> {
    let obj = record
        .as_object()
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    if !obj.contains_key("created_at_ns") {
        return Ok(record.clone());
    }
    if let Some(ts) = obj.get("created_at_ns") {
        if !ts.is_null() {
            require(ts.as_u64().is_some(), "corrupt_evidence")?;
        }
    }
    let mut out = Map::new();
    for (k, v) in obj {
        if k != "created_at_ns" {
            out.insert(k.clone(), v.clone());
        }
    }
    Ok(Value::Object(out))
}

pub fn strip_record_timestamps(records: &[Value]) -> Result<Vec<Value>> {
    records.iter().map(strip_record_timestamp).collect()
}

pub fn decode_records(records: &[Value], binding: &Value) -> Result<Value> {
    require(
        !records.is_empty() && records.len() <= MAX_FRAME_BYTES / CHUNK_BYTES + 1,
        "corrupt_evidence",
    )?;
    let canonical = strip_record_timestamps(records)?;
    let canonical_val = Value::Array(canonical.clone());
    validate_portable(&canonical_val, 0).map_err(|_| RecorderError::new("corrupt_evidence"))?;
    encode_response(&canonical_val).map_err(|_| RecorderError::new("corrupt_evidence"))?;

    let last = canonical
        .last()
        .and_then(Value::as_object)
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    let payload = last
        .get("payload")
        .and_then(Value::as_object)
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    require(
        payload.get("version").and_then(Value::as_u64) == Some(1),
        "corrupt_evidence",
    )?;
    let p_binding = payload
        .get("binding")
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    require(canonical_same(p_binding, binding)?, "corrupt_evidence")?;
    let generation = payload
        .get("generation")
        .and_then(Value::as_str)
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    validate_token_str(generation).map_err(|_| RecorderError::new("corrupt_evidence"))?;

    let event = if payload.contains_key("event") {
        require_fields(payload, &["version", "binding", "generation", "event"])
            .map_err(|_| RecorderError::new("corrupt_evidence"))?;
        require(canonical.len() == 1, "corrupt_evidence")?;
        payload["event"].clone()
    } else {
        require_fields(
            payload,
            &[
                "version",
                "binding",
                "generation",
                "encoding",
                "byteLength",
                "sha256",
                "chunkIds",
            ],
        )
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
        require(
            payload["encoding"].as_str() == Some("json-text"),
            "corrupt_evidence",
        )?;
        let byte_len = payload["byteLength"]
            .as_u64()
            .ok_or_else(|| RecorderError::new("corrupt_evidence"))? as usize;
        require(
            byte_len > 0 && byte_len <= MAX_FRAME_BYTES,
            "corrupt_evidence",
        )?;
        let expected_sha = payload["sha256"]
            .as_str()
            .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
        let chunk_ids = payload["chunkIds"]
            .as_array()
            .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
        require(chunk_ids.len() == canonical.len() - 1, "corrupt_evidence")?;

        let mut raw = Vec::with_capacity(byte_len);
        for (idx, rec) in canonical[..canonical.len() - 1].iter().enumerate() {
            let rec_obj = rec
                .as_object()
                .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
            let chunk = rec_obj
                .get("payload")
                .and_then(Value::as_object)
                .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
            require_fields(chunk, &["version", "encoding", "index", "data"])
                .map_err(|_| RecorderError::new("corrupt_evidence"))?;
            require(
                chunk["version"].as_u64() == Some(1)
                    && chunk["encoding"].as_str() == Some("json-text")
                    && chunk["index"].as_u64() == Some(idx as u64),
                "corrupt_evidence",
            )?;
            let data = chunk["data"]
                .as_str()
                .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
            require(
                !data.is_empty() && data.len() <= CHUNK_BYTES && data.is_ascii(),
                "corrupt_evidence",
            )?;
            require(
                rec_obj.get("record_id") == Some(&chunk_ids[idx]),
                "corrupt_evidence",
            )?;
            raw.extend_from_slice(data.as_bytes());
        }
        require(
            raw.len() == byte_len && sha256_hex(&raw) == expected_sha,
            "corrupt_evidence",
        )?;
        decode_json(&raw).map_err(|_| RecorderError::new("corrupt_evidence"))?
    };

    let validated = validate_event(&event, binding)?;
    let reencoded = Value::Array(encode_records(binding, &validated, generation)?);
    require(
        canonical_same(&reencoded, &canonical_val)?,
        "corrupt_evidence",
    )?;
    Ok(validated)
}

pub fn normalize_wire_row(mut row: Value) -> Result<Value> {
    normalize_timestamp_fields(&mut row)?;
    if let Some(record) = row.get_mut("record") {
        if record.is_object() {
            normalize_timestamp_fields(record)?;
        }
    }
    Ok(row)
}

fn normalize_timestamp_fields(target: &mut Value) -> Result<()> {
    let Some(obj) = target.as_object_mut() else {
        return Ok(());
    };
    if !obj.contains_key("created_at_ns") {
        return Ok(());
    }
    match obj.get("created_at_ns") {
        Some(Value::Null) => {
            obj.insert("created_at_ns".to_string(), Value::Null);
            obj.remove("created_at_ms");
        }
        Some(v) => {
            let ts_ns = v
                .as_u64()
                .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
            obj.insert("created_at_ns".to_string(), Value::String(ts_ns.to_string()));
            obj.insert(
                "created_at_ms".to_string(),
                Value::Number((ts_ns / 1_000_000).into()),
            );
        }
        None => {}
    }
    Ok(())
}

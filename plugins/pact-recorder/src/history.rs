// SPDX-License-Identifier: Apache-2.0
//! Read-only history, status, and gaps queries backed directly by `pactree::PactFileReadHandle`.

use crate::codec::{
    HOOK_KIND, agent_recording_identity, decode_records, normalize_wire_row, recording_identity,
    source_identity, validate_binding,
};
use crate::gap::{GAP_KIND, decode_gap_record};
use crate::protocol::{
    RecorderError, Result, decode_json, encode_response, require, require_fields,
    validate_identifier,
};
use crate::storage::{
    AGENT_PACT_FILENAME, SESSION_PACT_FILENAME, check_private_path, read_json_file,
    validate_agent_manifest, validate_v4_manifest,
};
use pactree::{PactExtensionCursor, PactExtensionRow, PactFileReadHandle};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

const MAX_SAFE_U64: u64 = (1u64 << 53) - 1;

// Dependency-free URL-safe base64 (RFC 4648 §5, no padding).
const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

pub fn b64url_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let mut i = 0;
    while i < input.len() {
        let b0 = input[i] as u32;
        let b1 = if i + 1 < input.len() {
            input[i + 1] as u32
        } else {
            0
        };
        let b2 = if i + 2 < input.len() {
            input[i + 2] as u32
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(B64_TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if i + 1 < input.len() {
            out.push(B64_TABLE[((triple >> 6) & 0x3f) as usize] as char);
        }
        if i + 2 < input.len() {
            out.push(B64_TABLE[(triple & 0x3f) as usize] as char);
        }
        i += 3;
    }
    out
}

pub fn b64url_decode(input: &str) -> Result<Vec<u8>> {
    let mut vals = Vec::with_capacity(input.len());
    for b in input.bytes() {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            b'=' => continue,
            _ => return Err(RecorderError::new("invalid_cursor")),
        };
        vals.push(v);
    }
    if vals.len() % 4 == 1 {
        return Err(RecorderError::new("invalid_cursor"));
    }
    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    let mut i = 0;
    while i + 1 < vals.len() {
        let first_sextet = vals[i] as u32;
        let second_sextet = vals[i + 1] as u32;
        out.push(((first_sextet << 2) | (second_sextet >> 4)) as u8);
        if i + 2 < vals.len() {
            let third_sextet = vals[i + 2] as u32;
            out.push((((second_sextet & 0x0f) << 4) | (third_sextet >> 2)) as u8);
            if i + 3 < vals.len() {
                let fourth_sextet = vals[i + 3] as u32;
                out.push((((third_sextet & 0x03) << 6) | fourth_sextet) as u8);
            }
        }
        i += 4;
    }
    Ok(out)
}

pub fn cursor_encode(
    source: &str,
    identity: &str,
    cursor: Option<&PactExtensionCursor>,
    snapshot: u64,
) -> Result<Option<String>> {
    let Some(c) = cursor else {
        return Ok(None);
    };
    let payload = json!({
        "version": 1,
        "source": source,
        "identity": identity,
        "snapshot": snapshot,
        "cursor": {
            "revision": c.revision,
            "ordinal": c.ordinal,
            "record_id": c.record_id,
        }
    });
    Ok(Some(b64url_encode(&encode_response(&payload)?)))
}

pub fn cursor_decode(
    cursor: &str,
    source: &str,
    identity: &str,
) -> Result<(PactExtensionCursor, u64)> {
    require(!cursor.is_empty() && cursor.len() <= 4096, "invalid_cursor")?;
    let raw = b64url_decode(cursor)?;
    let value = decode_json(&raw).map_err(|_| RecorderError::new("invalid_cursor"))?;
    let obj = value
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_cursor"))?;
    require_fields(
        obj,
        &["version", "source", "identity", "snapshot", "cursor"],
    )
    .map_err(|_| RecorderError::new("invalid_cursor"))?;
    require(
        obj["version"].as_u64() == Some(1)
            && obj["source"].as_str() == Some(source)
            && obj["identity"].as_str() == Some(identity),
        "invalid_cursor",
    )?;
    let snapshot = obj["snapshot"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("invalid_cursor"))?;
    require(snapshot > 0 && snapshot <= MAX_SAFE_U64, "invalid_cursor")?;
    let native = obj["cursor"]
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_cursor"))?;
    require_fields(native, &["revision", "ordinal", "record_id"])
        .map_err(|_| RecorderError::new("invalid_cursor"))?;
    let revision = native["revision"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("invalid_cursor"))?;
    let ordinal = native["ordinal"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("invalid_cursor"))?;
    require(
        revision > 0 && revision <= snapshot && ordinal < 16_384,
        "invalid_cursor",
    )?;
    let record_id = validate_identifier(&native["record_id"], false)
        .map_err(|_| RecorderError::new("invalid_cursor"))?
        .to_string();
    Ok((
        PactExtensionCursor {
            revision,
            ordinal,
            record_id,
        },
        snapshot,
    ))
}

struct LayoutSpec {
    path: PathBuf,
    file_identity: String,
    branch_id: String,
}

fn load_agent_layout(root: &Path, binding: &Value) -> Result<Option<LayoutSpec>> {
    let (gw, agent_id, _) = validate_binding(binding)?;
    require(
        root.is_absolute()
            && !root
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir)),
        "unsafe_path",
    )?;
    let source = source_identity(binding)?;
    let agent_rec_id = agent_recording_identity(gw, agent_id)?;
    let directory = root.join(&agent_rec_id);
    if !directory.exists() && fs::symlink_metadata(&directory).is_err() {
        return Ok(None);
    }
    check_private_path(root, true)?;
    check_private_path(&directory, true)?;
    check_private_path(&directory.join("pact"), true)?;
    let agent_pact = directory.join("pact").join(AGENT_PACT_FILENAME);
    check_private_path(&agent_pact, false)?;
    let manifest = read_json_file(&directory.join("manifest.json"), 16_384)?;
    validate_agent_manifest(&manifest, &directory, &agent_rec_id, Some(gw), Some(agent_id))?;
    let branch_id = manifest
        .get("session_branches")
        .and_then(Value::as_object)
        .and_then(|m| m.get(&source))
        .and_then(Value::as_str)
        .unwrap_or("main")
        .to_string();
    let file_identity = manifest["file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?
        .to_string();
    Ok(Some(LayoutSpec {
        path: agent_pact,
        file_identity,
        branch_id,
    }))
}

fn load_layout(root: &Path, binding: &Value) -> Result<Option<LayoutSpec>> {
    validate_binding(binding)?;
    let source = source_identity(binding)?;
    let rec_id = recording_identity(binding)?;
    let directory = root.join(&rec_id);
    if !directory.exists() && fs::symlink_metadata(&directory).is_err() {
        return Ok(None);
    }
    check_private_path(root, true)?;
    check_private_path(&directory, true)?;
    check_private_path(&directory.join("pact"), true)?;
    let session_pact = directory.join("pact").join(SESSION_PACT_FILENAME);
    check_private_path(&session_pact, false)?;
    let manifest = read_json_file(&directory.join("manifest.json"), 16_384)?;
    validate_v4_manifest(&manifest, &directory, &rec_id, &source)?;
    let file_identity = manifest["file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?
        .to_string();
    Ok(Some(LayoutSpec {
        path: session_pact,
        file_identity,
        branch_id: "main".to_string(),
    }))
}

fn complete_entry(
    handle: &PactFileReadHandle,
    row: &PactExtensionRow,
    binding: &Value,
    source: &str,
    revision: u64,
    branch_id: &str,
) -> Result<Value> {
    require(
        row.branch_id == branch_id
            && row.revision > 0
            && row.revision <= revision
            && row.ordinal < 16_384,
        "corrupt_evidence",
    )?;
    require(
        row.record.kind == HOOK_KIND
            && row.record.schema == HOOK_KIND
            && row.record.index_keys.len() == 1
            && row.record.index_keys[0] == source,
        "corrupt_evidence",
    )?;

    let row_val =
        serde_json::to_value(row).map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let payload = row
        .record
        .payload
        .as_object()
        .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
    let mut records = Vec::new();
    let has_chunks = payload.get("chunkIds").is_some();
    if let Some(chunks_val) = payload.get("chunkIds") {
        let chunks = chunks_val
            .as_array()
            .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
        require(
            !chunks.is_empty() && chunks.len() <= 64 && row.ordinal >= chunks.len() as u64,
            "corrupt_evidence",
        )?;
        let start_ordinal = row.ordinal - chunks.len() as u64;
        for (offset, cid_val) in chunks.iter().enumerate() {
            let cid = cid_val
                .as_str()
                .ok_or_else(|| RecorderError::new("corrupt_evidence"))?;
            let part = handle
                .extension_at(cid, Some(row.revision))
                .map_err(|_| RecorderError::new("corrupt_evidence"))?;
            require(
                part.branch_id == branch_id
                    && part.revision == row.revision
                    && part.ordinal == start_ordinal + offset as u64
                    && part.transaction_id == row.transaction_id
                    && part.record.record_id == cid,
                "corrupt_evidence",
            )?;
            let part_rec = serde_json::to_value(&part.record)
                .map_err(|_| RecorderError::new("corrupt_evidence"))?;
            records.push(part_rec);
        }
    }
    let manifest_rec =
        serde_json::to_value(&row.record).map_err(|_| RecorderError::new("corrupt_evidence"))?;
    records.push(manifest_rec);
    let event = decode_records(&records, binding)?;
    let mut normalized = normalize_wire_row(row_val)?;
    if has_chunks {
        if let Some(obj) = normalized.as_object_mut() {
            obj.insert("hook".to_string(), event);
        }
    }
    if branch_id != "main" {
        if let Some(obj) = normalized.as_object_mut() {
            obj.insert("branch_id".to_string(), Value::String("main".to_string()));
        }
    }
    Ok(normalized)
}

pub fn read_history(root: &Path, binding: &Value, query: &Value) -> Result<Value> {
    validate_binding(binding)?;
    let q_obj = query
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require_fields(q_obj, &["cursor", "direction", "limit"])?;
    let direction = q_obj["direction"]
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require(matches!(direction, "before" | "after"), "invalid_request")?;
    let limit = q_obj["limit"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require((1..=200).contains(&limit), "invalid_request")?;
    let cursor_str = if q_obj["cursor"].is_null() {
        None
    } else {
        Some(
            q_obj["cursor"]
                .as_str()
                .ok_or_else(|| RecorderError::new("invalid_request"))?,
        )
    };

    let source = source_identity(binding)?;
    let rec_id = recording_identity(binding)?;
    let empty_page = json!({
        "version": 1,
        "binding": binding,
        "recordingId": rec_id,
        "nativeVersion": null,
        "records": [],
        "before": null,
        "after": null,
        "has_before": false,
        "has_after": false,
    });

    let layout = match load_agent_layout(root, binding)? {
        Some(l) => Some(l),
        None => load_layout(root, binding)?,
    };
    let Some(spec) = layout else {
        require(cursor_str.is_none(), "invalid_cursor")?;
        return Ok(empty_page);
    };

    let handle = PactFileReadHandle::open(&spec.path, Some(&spec.branch_id))
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let info = handle
        .info()
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let identity = info["source_file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    let head_rev = info["revision"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    require(
        identity == spec.file_identity
            && info["branch_id"].as_str() == Some(spec.branch_id.as_str())
            && head_rev <= MAX_SAFE_U64,
        "binding_mismatch",
    )?;

    let (anchor, snapshot_rev) = if let Some(cs) = cursor_str {
        let (c, snap) = cursor_decode(cs, &source, identity)?;
        require(snap <= head_rev, "invalid_cursor")?;
        let anchor_row = handle
            .extension_at(&c.record_id, Some(snap))
            .map_err(|_| RecorderError::new("invalid_cursor"))?;
        require(
            anchor_row.revision == c.revision && anchor_row.ordinal == c.ordinal,
            "invalid_cursor",
        )?;
        complete_entry(&handle, &anchor_row, binding, &source, snap, &spec.branch_id)?;
        (Some(c), snap)
    } else {
        (None, head_rev)
    };

    let page = handle
        .extensions_at(
            Some(HOOK_KIND),
            Some(&source),
            anchor.as_ref(),
            direction,
            limit as usize,
            Some(snapshot_rev),
        )
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;

    let mut wire_rows = Vec::with_capacity(page.rows.len());
    for row in &page.rows {
        let complete = complete_entry(&handle, row, binding, &source, snapshot_rev, &spec.branch_id)?;
        wire_rows.push(complete);
    }

    let first_cursor = page.rows.first().map(|r| PactExtensionCursor {
        revision: r.revision,
        ordinal: r.ordinal,
        record_id: r.record.record_id.clone(),
    });
    let last_cursor = page.rows.last().map(|r| PactExtensionCursor {
        revision: r.revision,
        ordinal: r.ordinal,
        record_id: r.record.record_id.clone(),
    });

    let result = json!({
        "version": 1,
        "binding": binding,
        "recordingId": rec_id,
        "nativeVersion": {
            "fileIdentity": identity,
            "branchId": "main",
            "revision": snapshot_rev,
        },
        "records": wire_rows,
        "before": cursor_encode(&source, identity, first_cursor.as_ref(), snapshot_rev)?,
        "after": cursor_encode(&source, identity, last_cursor.as_ref(), snapshot_rev)?,
        "has_before": page.has_before,
        "has_after": page.has_after,
    });
    encode_response(&result)?;
    Ok(result)
}

pub fn read_gaps(root: &Path, binding: &Value) -> Result<Value> {
    validate_binding(binding)?;
    let source = source_identity(binding)?;
    let rec_id = recording_identity(binding)?;

    let layout = match load_agent_layout(root, binding)? {
        Some(l) => Some(l),
        None => load_layout(root, binding)?,
    };
    let Some(spec) = layout else {
        return Ok(json!({
            "version": 1,
            "binding": binding,
            "recordingId": rec_id,
            "nativeVersion": null,
            "gaps": [],
            "totalMissed": 0,
            "unresolvedCount": 0,
        }));
    };

    let handle = PactFileReadHandle::open(&spec.path, Some(&spec.branch_id))
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let info = handle
        .info()
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let identity = info["source_file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    let revision = info["revision"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;

    let mut gaps = Vec::new();
    let mut total_missed: u64 = 0;
    let mut cursor: Option<PactExtensionCursor> = None;
    loop {
        let page = handle
            .extensions_at(
                Some(GAP_KIND),
                Some(&source),
                cursor.as_ref(),
                "after",
                200,
                Some(revision),
            )
            .map_err(|_| RecorderError::new("corrupt_evidence"))?;
        for row in &page.rows {
            let rec_val = serde_json::to_value(&row.record)
                .map_err(|_| RecorderError::new("corrupt_evidence"))?;
            let gap = decode_gap_record(&rec_val, binding)?;
            total_missed += gap["missedCount"].as_u64().unwrap_or(0);
            gaps.push(json!({
                "gap": gap,
                "revision": row.revision,
                "ordinal": row.ordinal,
                "recordId": row.record.record_id,
                "refilled": false,
            }));
        }
        if !page.has_after || page.rows.is_empty() {
            break;
        }
        let last = page.rows.last().unwrap();
        cursor = Some(PactExtensionCursor {
            revision: last.revision,
            ordinal: last.ordinal,
            record_id: last.record.record_id.clone(),
        });
    }
    let unresolved = gaps.len();
    Ok(json!({
        "version": 1,
        "binding": binding,
        "recordingId": rec_id,
        "nativeVersion": {
            "fileIdentity": identity,
            "branchId": "main",
            "revision": revision,
        },
        "gaps": gaps,
        "totalMissed": total_missed,
        "unresolvedCount": unresolved,
    }))
}

pub fn read_status(root: &Path, binding: &Value) -> Result<Value> {
    validate_binding(binding)?;
    let source = source_identity(binding)?;
    let rec_id = recording_identity(binding)?;
    let layout = match load_agent_layout(root, binding)? {
        Some(l) => Some(l),
        None => load_layout(root, binding)?,
    };
    let Some(spec) = layout else {
        return Ok(json!({
            "version": 1,
            "binding": binding,
            "recordingId": rec_id,
            "exists": false,
            "nativeVersion": null,
            "lastReceipt": null,
            "checkpoint": null,
        }));
    };

    let handle = PactFileReadHandle::open(&spec.path, Some(&spec.branch_id))
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let info = handle
        .info()
        .map_err(|_| RecorderError::new("corrupt_evidence"))?;
    let identity = info["source_file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    let revision = info["revision"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;

    let mut out = Map::new();
    out.insert("version".to_string(), json!(1));
    out.insert("binding".to_string(), binding.clone());
    out.insert("recordingId".to_string(), json!(rec_id));
    out.insert("exists".to_string(), json!(true));
    out.insert(
        "nativeVersion".to_string(),
        json!({
            "fileIdentity": identity,
            "branchId": "main",
            "revision": revision,
        }),
    );
    // Check if there is at least one hook record for this source.
    let latest = handle
        .extensions_at(
            Some(HOOK_KIND),
            Some(&source),
            None,
            "before",
            1,
            Some(revision),
        )
        .ok()
        .and_then(|p| p.rows.into_iter().next());
    out.insert("lastReceipt".to_string(), Value::Null);
    out.insert("checkpoint".to_string(), Value::Null);
    out.insert("hasRecords".to_string(), json!(latest.is_some()));
    Ok(Value::Object(out))
}

use std::fs;

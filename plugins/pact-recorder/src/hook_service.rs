// SPDX-License-Identifier: Apache-2.0
//! Bounded read-only `hook_service` worker (`history`, `status`, `gaps`).

use crate::history::{read_gaps, read_history, read_status};
use crate::protocol::{
    RecorderError, Result, decode_json, encode_response, err_response, ok_response, read_frame,
    require, require_fields, validate_identifier,
};
use serde_json::Value;
use std::io::{self, BufReader, Write};
use std::path::Path;

pub fn handle_hook_service_request(root: &Path, request: &Value) -> Result<Value> {
    let obj = request
        .as_object()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require(
        obj.get("version").and_then(Value::as_u64) == Some(1),
        "invalid_request",
    )?;
    validate_identifier(
        obj.get("request_id")
            .ok_or_else(|| RecorderError::new("invalid_request"))?,
        false,
    )?;
    let op = obj
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| RecorderError::new("read_only"))?;
    require(matches!(op, "history" | "status" | "gaps"), "read_only")?;
    if op == "history" {
        require_fields(obj, &["version", "request_id", "op", "binding", "query"])?;
        read_history(root, &obj["binding"], &obj["query"])
    } else {
        require_fields(obj, &["version", "request_id", "op", "binding"])?;
        if op == "gaps" {
            read_gaps(root, &obj["binding"])
        } else {
            read_status(root, &obj["binding"])
        }
    }
}

pub fn run_hook_service(root: &Path) -> i32 {
    if !root.is_absolute()
        || root
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        eprintln!("--root must be an absolute private directory");
        return 2;
    }
    let stdin = io::stdin();
    let mut reader = BufReader::new(stdin.lock());
    let raw = match read_frame(&mut reader) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return 0,
        Err(_) => return 2,
    };
    if !raw.ends_with(b"\n") {
        return 2;
    }

    let mut request_id: Option<String> = None;
    let resp_val = match decode_json(&raw) {
        Ok(req) => {
            if let Some(id) = req
                .get("request_id")
                .and_then(Value::as_str)
                .map(|s| s.to_string())
            {
                if validate_identifier(&Value::String(id.clone()), false).is_ok() {
                    request_id = Some(id);
                }
            }
            match handle_hook_service_request(root, &req) {
                Ok(res) => ok_response(request_id.as_deref(), res),
                Err(err) => err_response(request_id.as_deref(), &err),
            }
        }
        Err(err) => err_response(None, &err),
    };

    let wire = match encode_response(&resp_val) {
        Ok(b) => b,
        Err(err) => encode_response(&err_response(request_id.as_deref(), &err))
            .unwrap_or_else(|_| b"{\"ok\":false,\"version\":1}\n".to_vec()),
    };
    let stdout = io::stdout();
    let mut out = stdout.lock();
    if out.write_all(&wire).is_err() || out.flush().is_err() {
        return 1;
    }
    0
}

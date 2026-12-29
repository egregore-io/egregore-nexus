//! Observation-only Antigravity (`agy` 1.5.32+) `statusLine` capture and decoding (`T-1711`).
//!
//! `agy` emits the same `context_window` JSON payload to its configured `statusLine` command as
//! `/context` displays — including `context_window_size`, `used_percentage`,
//! `remaining_percentage` (aligned with the active auto-compaction ceiling before turn 1 and
//! across `/model` switches), and `current_usage`. Capturing this launch-local snapshot into
//! `<bridge_dir>/statusline.json` (with `stack_with_default: true` and chaining any user
//! `statusLine`) gives headed `agy` exact `/context` parity without fabricating window sizes.

use std::io::Read;
use std::path::Path;

use nexus_contracts::telemetry::{
    ContextObservation, ContextPercentageValue, ContextTokenValue, TelemetryCounter, TelemetryId,
    TelemetryMetadata, TelemetryProvenance, TelemetryQuantity, TelemetryTimestamp,
};
use nexus_contracts::ModelObservationSource;
use serde::Deserialize;
use serde_json::Value;

use super::bridge::AntigravityNativeBridgePaths;

/// Atomic launch-local snapshot for Antigravity `statusLine` context telemetry.
pub const STATUSLINE_FILE: &str = "statusline.json";
/// Executable wrapper script invoked by `agy`'s `statusLine` hook.
pub const STATUSLINE_SCRIPT_FILE: &str = "statusline.sh";
/// Telemetry observation source identifier (matches Antigravity's native context capability profile).
pub const SOURCE: &str = "antigravity.transcript.planner.context";
/// Selected-model observation source identifier from Antigravity `statusLine`.
pub const MODEL_SOURCE: &str = "antigravity.statusline";
/// Defensive upper bound on the launch-local statusline snapshot file (16 KiB).
pub const MAX_SNAPSHOT_BYTES: usize = 16 * 1024;

/// Selected model decoded from one Antigravity `statusLine` snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityStatuslineModel {
    pub model_id: String,
    pub display_name: Option<String>,
}

/// Parsed launch-local `statusline.json` snapshot written by [`render_statusline_script`].
#[derive(Debug, Clone, PartialEq)]
pub struct AntigravityStatuslineSnapshot {
    pub observed_at: i64,
    pub payload: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSnapshotFile {
    observed_at: i64,
    payload: Value,
}

/// Read `<bridge_dir>/statusline.json` fail-closed (regular file only, no symlinks, bounded size).
/// Returns `Ok(None)` when the file does not exist yet.
pub fn read_snapshot(path: &Path) -> Result<Option<AntigravityStatuslineSnapshot>, String> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("stat statusline snapshot failed: {err}")),
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err("statusline snapshot must be a regular non-symlink file".into());
    }
    if meta.len() as usize > MAX_SNAPSHOT_BYTES {
        return Err("statusline snapshot exceeds limit".into());
    }
    let file = std::fs::File::open(path)
        .map_err(|err| format!("open statusline snapshot failed: {err}"))?;
    let mut buf = Vec::with_capacity(meta.len().min(MAX_SNAPSHOT_BYTES as u64) as usize);
    file.take((MAX_SNAPSHOT_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|err| format!("read statusline snapshot failed: {err}"))?;
    if buf.len() > MAX_SNAPSHOT_BYTES {
        return Err("statusline snapshot exceeds limit".into());
    }
    let raw: RawSnapshotFile = serde_json::from_slice(&buf)
        .map_err(|err| format!("parse statusline snapshot failed: {err}"))?;
    if raw.observed_at <= 0 || !raw.payload.is_object() {
        return Err("malformed statusline snapshot payload".into());
    }
    Ok(Some(AntigravityStatuslineSnapshot {
        observed_at: raw.observed_at,
        payload: raw.payload,
    }))
}

fn non_null_field<'a>(obj: &'a Value, key: &str) -> Option<&'a Value> {
    obj.get(key).filter(|v| !v.is_null())
}

fn opt_u64(obj: &Value, key: &str) -> Result<Option<u64>, ()> {
    match non_null_field(obj, key) {
        None => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or(()),
    }
}

fn opt_f64(obj: &Value, key: &str) -> Result<Option<f64>, ()> {
    match non_null_field(obj, key) {
        None => Ok(None),
        Some(v) => {
            let n = v.as_f64().ok_or(())?;
            if !n.is_finite() || n < 0.0 {
                return Err(());
            }
            Ok(Some(n))
        }
    }
}

fn token_value(
    n: u64,
    provenance: TelemetryProvenance,
    basis: Option<&str>,
) -> Result<ContextTokenValue, ()> {
    Ok(ContextTokenValue {
        value: TelemetryCounter::new(n).map_err(|_| ())?,
        provenance,
        basis: basis
            .map(|b| TelemetryId::new(b).map_err(|_| ()))
            .transpose()?,
    })
}

fn pct_value(
    n: f64,
    provenance: TelemetryProvenance,
    basis: Option<&str>,
) -> Result<ContextPercentageValue, ()> {
    Ok(ContextPercentageValue {
        value: TelemetryQuantity::new(n).map_err(|_| ())?,
        provenance,
        basis: basis
            .map(|b| TelemetryId::new(b).map_err(|_| ()))
            .transpose()?,
    })
}

/// Decode an Antigravity `statusLine` snapshot into a `ContextObservation` bound to `expected_root`.
///
/// If the snapshot carries `session_id` or `conversation_id`, it must match `expected_root`
/// (returning `Ok(None)` for foreign sessions). Over-full occupancy clamps remaining tokens/percent
/// cleanly to `0` / `0.0` rather than blanking the context ring.
pub fn decode_context(
    snapshot: &AntigravityStatuslineSnapshot,
    expected_root: &str,
) -> Result<Option<ContextObservation>, ()> {
    let payload = &snapshot.payload;
    if !payload.is_object() {
        return Err(());
    }
    let reported_session = non_null_field(payload, "session_id")
        .or_else(|| non_null_field(payload, "conversation_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(sid) = reported_session {
        if sid != expected_root {
            return Ok(None);
        }
    }

    let Some(ctx) = non_null_field(payload, "context_window") else {
        return Ok(None);
    };
    if !ctx.is_object() {
        return Err(());
    }

    let capacity = opt_u64(ctx, "context_window_size")?.filter(|&v| v > 0);
    let used_tokens = if let Some(usage) = non_null_field(ctx, "current_usage") {
        if !usage.is_object() {
            return Err(());
        }
        let input = opt_u64(usage, "input_tokens")?;
        let cache_write = opt_u64(usage, "cache_creation_input_tokens")?;
        let cache_read = opt_u64(usage, "cache_read_input_tokens")?;
        if input.is_some() || cache_write.is_some() || cache_read.is_some() {
            Some(
                input
                    .unwrap_or(0)
                    .saturating_add(cache_write.unwrap_or(0))
                    .saturating_add(cache_read.unwrap_or(0)),
            )
        } else {
            None
        }
    } else {
        None
    };

    let native_used_pct = opt_f64(ctx, "used_percentage")?;
    let native_remaining_pct = opt_f64(ctx, "remaining_percentage")?;

    if capacity.is_none()
        && used_tokens.is_none()
        && native_used_pct.is_none()
        && native_remaining_pct.is_none()
    {
        return Ok(None);
    }

    let remaining_tokens = capacity.zip(used_tokens).map(|(c, u)| c.saturating_sub(u));

    let used_percent = match (native_used_pct, capacity, used_tokens) {
        (Some(p), _, _) => Some(pct_value(p, TelemetryProvenance::Native, None)?),
        (None, Some(cap), Some(used)) => Some(pct_value(
            (used as f64 / cap as f64 * 100.0).round(),
            TelemetryProvenance::Estimated,
            Some("antigravity.statusline.used-over-capacity"),
        )?),
        _ => None,
    };

    let remaining_percent = match (native_remaining_pct, native_used_pct, capacity, used_tokens) {
        (Some(p), _, _, _) => Some(pct_value(
            p.clamp(0.0, 100.0),
            TelemetryProvenance::Native,
            None,
        )?),
        (None, Some(u), _, _) => Some(pct_value(
            (100.0 - u).clamp(0.0, 100.0),
            TelemetryProvenance::Derived,
            Some("antigravity.statusline.100-minus-used-percent"),
        )?),
        (None, None, Some(cap), Some(used)) => Some(pct_value(
            (cap.saturating_sub(used) as f64 / cap as f64 * 100.0)
                .clamp(0.0, 100.0)
                .round(),
            TelemetryProvenance::Estimated,
            Some("antigravity.statusline.remaining-over-capacity"),
        )?),
        _ => None,
    };

    let obs = ContextObservation {
        metadata: TelemetryMetadata {
            native_session_id: TelemetryId::new(expected_root).map_err(|_| ())?,
            observed_at: TelemetryTimestamp::new(snapshot.observed_at).map_err(|_| ())?,
            native_reported_at: None,
            source: ModelObservationSource::new(SOURCE).map_err(|_| ())?,
        },
        model: None,
        effective_capacity_tokens: capacity
            .map(|c| token_value(c, TelemetryProvenance::Native, None))
            .transpose()?,
        used_tokens: used_tokens
            .map(|u| {
                token_value(
                    u,
                    TelemetryProvenance::Estimated,
                    Some("antigravity.statusline.input-plus-cache"),
                )
            })
            .transpose()?,
        remaining_tokens: remaining_tokens
            .map(|r| {
                token_value(
                    r,
                    TelemetryProvenance::Estimated,
                    Some("antigravity.statusline.capacity-minus-input-and-cache"),
                )
            })
            .transpose()?,
        used_percent,
        remaining_percent,
        output_reserve_tokens: None,
        compaction_count: None,
        reset_id: None,
    };
    obs.validate().map_err(|_| ())?;
    Ok(Some(obs))
}

/// Decode the harness's selected model from an Antigravity `statusLine` snapshot bound to
/// `expected_root` (`T-1763`). Returns `Ok(None)` when no model field is present or the snapshot
/// belongs to a foreign session.
pub fn decode_model(
    snapshot: &AntigravityStatuslineSnapshot,
    expected_root: &str,
) -> Result<Option<AntigravityStatuslineModel>, ()> {
    let payload = &snapshot.payload;
    if !payload.is_object() {
        return Err(());
    }
    let reported_session = non_null_field(payload, "session_id")
        .or_else(|| non_null_field(payload, "conversation_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(sid) = reported_session {
        if sid != expected_root {
            return Ok(None);
        }
    }
    let Some(raw_model) = non_null_field(payload, "model") else {
        return Ok(None);
    };
    let (model_id, display_name) = if let Some(obj) = raw_model.as_object() {
        let Some(id) = obj.get("id").and_then(Value::as_str) else {
            return Ok(None);
        };
        let display = obj
            .get("display_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
            .map(str::to_owned);
        (id, display)
    } else if let Some(id) = raw_model.as_str() {
        (id, None)
    } else {
        return Err(());
    };
    if model_id.is_empty()
        || model_id.len() > 256
        || model_id
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(());
    }
    Ok(Some(AntigravityStatuslineModel {
        model_id: model_id.to_owned(),
        display_name,
    }))
}

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// Render the executable `<bridge_dir>/statusline.sh` wrapper invoked by `agy`'s `statusLine`.
///
/// Atomically writes `0o600` `<bridge_dir>/statusline.json` using pure-stdlib `python3 -I`
/// (bounded to 16 KiB) and forwards stdin to `chain_command` when the operator already had a
/// custom `statusLine` configured.
pub fn render_statusline_script(
    paths: &AntigravityNativeBridgePaths,
    chain_command: Option<&str>,
) -> String {
    let target = shell_single_quote(&paths.statusline_path.to_string_lossy());
    let chain = shell_single_quote(chain_command.unwrap_or("").trim());
    format!(
        r#"#!/usr/bin/env sh
set -eu
export NEXUS_AGY_STATUSLINE_PATH={target}
export NEXUS_AGY_CHAIN_STATUSLINE={chain}
exec python3 -I - <<'PY'
import json, math, os, subprocess, sys, time

MAX_BYTES = 16384
CHUNK_BYTES = 8192

def _valid_id(v):
    return isinstance(v, str) and 0 < len(v) <= 256 and "\x00" not in v

def _select_numbers(obj, keys):
    if not isinstance(obj, dict):
        return None
    out = {{}}
    for k in keys:
        if k in obj:
            v = obj[k]
            if v is None:
                out[k] = None
            elif isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v >= 0:
                out[k] = v
    return out

def _capture(raw, target):
    if not target or not raw or len(raw) > MAX_BYTES:
        return
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        return
    payload = {{}}
    for key in ("session_id", "conversation_id"):
        if _valid_id(data.get(key)):
            payload[key] = data[key]
    if isinstance(data.get("model"), dict):
        m = {{}}
        for key in ("id", "display_name"):
            if _valid_id(data["model"].get(key)):
                m[key] = data["model"][key]
        if m:
            payload["model"] = m
    elif _valid_id(data.get("model")):
        payload["model"] = {{"id": data["model"]}}
    if isinstance(data.get("context_window"), dict):
        ctx = data["context_window"]
        selected = _select_numbers(
            ctx,
            ("context_window_size", "used_percentage", "remaining_percentage", "total_input_tokens"),
        )
        if selected is not None:
            if "current_usage" in ctx:
                selected["current_usage"] = _select_numbers(
                    ctx["current_usage"],
                    ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"),
                )
            payload["context_window"] = selected
    if "context_window" not in payload and "model" not in payload:
        return
    observed_at = int(time.time() * 1000)
    if observed_at <= 0:
        return
    encoded = json.dumps({{"observedAt": observed_at, "payload": payload}}, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_BYTES:
        return
    parent = os.path.dirname(target)
    if not parent:
        return
    os.makedirs(parent, exist_ok=True)
    tmp = os.path.join(parent, f".statusline-{{os.getpid()}}-{{time.time_ns()}}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        try:
            os.write(fd, encoded)
        finally:
            os.close(fd)
        os.replace(tmp, target)
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass

raw = sys.stdin.buffer.read(MAX_BYTES + 1)
try:
    _capture(raw, os.environ.get("NEXUS_AGY_STATUSLINE_PATH", ""))
except Exception:
    pass
chain = os.environ.get("NEXUS_AGY_CHAIN_STATUSLINE", "").strip()
if chain:
    proc = None
    try:
        proc = subprocess.Popen(["/usr/bin/env", "sh", "-lc", chain], stdin=subprocess.PIPE)
        if proc.stdin is not None:
            try:
                if raw:
                    proc.stdin.write(raw)
                if len(raw) > MAX_BYTES:
                    while True:
                        chunk = sys.stdin.buffer.read(CHUNK_BYTES)
                        if not chunk:
                            break
                        proc.stdin.write(chunk)
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                proc.stdin.close()
        proc.wait()
    except Exception:
        pass
PY
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn statusline_decodes_context_clamps_overfull_and_fences_foreign_session() {
        let snap = AntigravityStatuslineSnapshot {
            observed_at: 1_750_000_000_000,
            payload: json!({
                "conversation_id": "conv-root-1",
                "context_window": {
                    "context_window_size": 1_048_576,
                    "used_percentage": 25.0,
                    "remaining_percentage": 75.0,
                    "current_usage": {
                        "input_tokens": 200_000,
                        "cache_read_input_tokens": 62_144
                    }
                }
            }),
        };
        let obs = decode_context(&snap, "conv-root-1")
            .unwrap()
            .expect("matching root must decode");
        assert_eq!(
            obs.effective_capacity_tokens.unwrap().value.get(),
            1_048_576
        );
        assert_eq!(obs.used_tokens.unwrap().value.get(), 262_144);
        assert_eq!(obs.remaining_percent.unwrap().value.get(), 75.0);

        // Foreign session is ignored
        assert!(decode_context(&snap, "conv-other").unwrap().is_none());

        // Over-full clamps remaining tokens and percent to 0 rather than returning None
        let overfull = AntigravityStatuslineSnapshot {
            observed_at: 1_750_000_001_000,
            payload: json!({
                "conversation_id": "conv-root-1",
                "context_window": {
                    "context_window_size": 200_000,
                    "current_usage": { "input_tokens": 240_000 }
                }
            }),
        };
        let obs_over = decode_context(&overfull, "conv-root-1").unwrap().unwrap();
        assert_eq!(obs_over.remaining_tokens.unwrap().value.get(), 0);
        assert_eq!(obs_over.remaining_percent.unwrap().value.get(), 0.0);
    }

    #[test]
    fn statusline_decodes_selected_model_and_fences_foreign_session() {
        let snap = AntigravityStatuslineSnapshot {
            observed_at: 1_750_000_002_000,
            payload: json!({
                "conversation_id": "conv-root-1",
                "model": {
                    "id": "gemini-4-neon",
                    "display_name": "Gemini 4 Neon"
                }
            }),
        };
        let model = decode_model(&snap, "conv-root-1")
            .unwrap()
            .expect("matching root must decode selected model");
        assert_eq!(model.model_id, "gemini-4-neon");
        assert_eq!(model.display_name.as_deref(), Some("Gemini 4 Neon"));
        assert!(decode_model(&snap, "conv-foreign").unwrap().is_none());
    }
}

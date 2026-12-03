//! Shared C-TOOL v1 tool-payload sanitizer and portable-JSON normalizer.
//!
//! # Deliberately lossy semantics
//!
//! Tool-call inputs, outputs, and errors emitted to Nexus streams and downstream recording hooks
//! are **deliberately bounded and lossy**. This sanitizer NEVER promises faithful full-payload
//! retention:
//!
//! - Strings larger than [`MAX_TOOL_FIELD_BYTES`] (8 KiB UTF-8) or inline base64 data URIs
//!   (`data:<mime>;base64,…`) are replaced with [`TOOL_FIELD_OMITTED`] (`"[omitted]"`).
//! - Integers and floats outside the IEEE-754 portable-JSON safe range
//!   (`|n| > 9_007_199_254_740_991`, i.e. `2^53 - 1`) or non-finite floats are lossily converted
//!   to their decimal string representation so JS, Rust, and Python portable-JSON validators
//!   never reject them.
//! - Negative zero (`-0.0`) is normalized to integer `0`.
//! - Nested arrays/objects deeper than [`MAX_TOOL_VALUE_DEPTH`] are collapsed to an explicit
//!   truncation marker so wrapped hook/processing envelopes never breach the 64-level JSON depth
//!   limit.
//! - Wide arrays/objects exceeding [`MAX_TOOL_COLLECTION_ITEMS`], [`MAX_TOOL_NODES`], or the
//!   aggregate [`MAX_TOOL_AGGREGATE_ASCII_BYTES`] Python `ensure_ascii=True` JSON byte budget
//!   (accounting for up to 3× UTF-16 surrogate-pair expansion on astral Unicode and 6× `\u00xx`
//!   control-character escaping) are truncated with explicit markers so downstream double-escaped
//!   chunked batches stay orders of magnitude below the 8 MiB frame limit.

use serde_json::{Map, Number, Value};

/// Per-string UTF-8 byte ceiling above which a field is replaced with [`TOOL_FIELD_OMITTED`].
pub const MAX_TOOL_FIELD_BYTES: usize = 8 * 1024;

/// Placeholder substituted for an oversized or inline base64 data-URI string field.
pub const TOOL_FIELD_OMITTED: &str = "[omitted]";

/// Marker substituted when a nested container exceeds [`MAX_TOOL_VALUE_DEPTH`].
pub const TOOL_DEPTH_TRUNCATED: &str = "[truncated: max depth exceeded]";

/// Maximum container nesting depth permitted inside a sanitized tool value.
///
/// Kept well below the 64-level portable-JSON ceiling so enclosing request, handoff, and
/// recording envelopes always stay strictly within depth limits.
pub const MAX_TOOL_VALUE_DEPTH: usize = 24;

/// Maximum number of elements in a sanitized array or entries in a sanitized object.
pub const MAX_TOOL_COLLECTION_ITEMS: usize = 256;

/// Maximum aggregate Python `ensure_ascii=True` JSON bytes retained per sanitized tool value.
///
/// Even when a tool call carries both `input` and `output`/`content` (each up to 128 KiB ASCII),
/// the complete event remains under the 512 KiB inline record threshold and far below the 8 MiB
/// double-escaped chunk/batch ceiling.
pub const MAX_TOOL_AGGREGATE_ASCII_BYTES: usize = 128 * 1024;

/// Maximum aggregate Python `ensure_ascii=True` JSON bytes retained across a full tool-call
/// `data` object sanitized via [`sanitize_tool_call_object`].
pub const MAX_TOOL_OBJECT_AGGREGATE_ASCII_BYTES: usize = 256 * 1024;

/// Maximum total JSON nodes retained per sanitized tool value.
pub const MAX_TOOL_NODES: usize = 4_096;

/// IEEE-754 binary64 exact integer bound (`2^53 - 1`) required by portable JSON validators.
pub const MAX_PORTABLE_JSON_INTEGER: u64 = 9_007_199_254_740_991;

/// Returns `true` when `s` exceeds [`MAX_TOOL_FIELD_BYTES`] or is an inline base64 data URI.
pub fn is_oversized_or_base64(s: &str) -> bool {
    s.len() > MAX_TOOL_FIELD_BYTES || (s.starts_with("data:") && s.contains(";base64,"))
}

/// Sanitize a bare string field for C-TOOL v1 emission.
///
/// Deliberately omits strings exceeding [`MAX_TOOL_FIELD_BYTES`] or inline `data:…;base64,` URIs,
/// substituting [`TOOL_FIELD_OMITTED`].
pub fn sanitize_tool_str(s: &str) -> String {
    if is_oversized_or_base64(s) {
        TOOL_FIELD_OMITTED.to_string()
    } else {
        s.to_string()
    }
}

/// Apply the shared, deliberately lossy C-TOOL v1 sanitization and portable-JSON normalization
/// policy to a tool `input`, `output`, or `content` value.
pub fn sanitize_tool_value(value: Value) -> Value {
    let mut budget = SanitizeBudget::new(MAX_TOOL_AGGREGATE_ASCII_BYTES, MAX_TOOL_NODES);
    sanitize_value_inner(value, 0, &mut budget)
}

/// Sanitize a complete C-TOOL v1 `tool_call` `data` object (for ingress paths that receive a
/// pre-assembled `tool_call` payload object).
///
/// Priority scalar metadata fields (`id`, `tool`, `title`, `status`, `kind`) are preserved and
/// sanitized first so wide extra keys cannot evict required C-TOOL identity fields. Structured
/// payload fields (`input`, `output`, `content`, `locations`) and any remaining keys are then
/// sanitized under the bounded portable-JSON policy.
pub fn sanitize_tool_call_object(mut obj: Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    let mut total_ascii_remaining = MAX_TOOL_OBJECT_AGGREGATE_ASCII_BYTES;
    let mut total_nodes_remaining = MAX_TOOL_NODES * 2;

    // Preserve and sanitize C-TOOL v1 identity/header fields first so wide payloads can never
    // crowd out `id` or `tool`.
    for key in ["id", "tool", "title", "status", "kind"] {
        if let Some(value) = obj.remove(key) {
            let mut field_budget = SanitizeBudget::new(
                total_ascii_remaining.min(MAX_TOOL_AGGREGATE_ASCII_BYTES),
                total_nodes_remaining.min(MAX_TOOL_NODES),
            );
            let before_ascii = field_budget.ascii_bytes_remaining;
            let before_nodes = field_budget.nodes_remaining;
            let sanitized = sanitize_value_inner(value, 0, &mut field_budget);
            total_ascii_remaining = total_ascii_remaining
                .saturating_sub(before_ascii - field_budget.ascii_bytes_remaining);
            total_nodes_remaining =
                total_nodes_remaining.saturating_sub(before_nodes - field_budget.nodes_remaining);
            out.insert(key.to_string(), sanitized);
        }
    }

    // Sanitize primary structured C-TOOL v1 payload fields with fair per-field caps inside the
    // overall object budget.
    for key in ["input", "output", "content", "locations"] {
        if let Some(value) = obj.remove(key) {
            let cap = total_ascii_remaining.min(MAX_TOOL_AGGREGATE_ASCII_BYTES);
            let node_cap = total_nodes_remaining.min(MAX_TOOL_NODES);
            let mut field_budget = SanitizeBudget::new(cap, node_cap);
            let sanitized = sanitize_value_inner(value, 0, &mut field_budget);
            total_ascii_remaining =
                total_ascii_remaining.saturating_sub(cap - field_budget.ascii_bytes_remaining);
            total_nodes_remaining =
                total_nodes_remaining.saturating_sub(node_cap - field_budget.nodes_remaining);
            out.insert(key.to_string(), sanitized);
        }
    }

    // Sanitize any remaining custom keys under the leftover budget and collection cap.
    if !obj.is_empty() {
        let mut rest_budget = SanitizeBudget::new(total_ascii_remaining, total_nodes_remaining);
        let remaining_total = obj.len();
        let mut kept = 0usize;
        for (idx, (raw_key, value)) in obj.into_iter().enumerate() {
            if out.len() >= MAX_TOOL_COLLECTION_ITEMS || rest_budget.is_exhausted() {
                insert_truncated_keys_marker(&mut out, remaining_total - kept);
                break;
            }
            let key = sanitize_object_key(raw_key, idx);
            let key_cost = ascii_json_str_len(&key) + 2;
            if key_cost > rest_budget.ascii_bytes_remaining || rest_budget.nodes_remaining == 0 {
                rest_budget.exhaust();
                insert_truncated_keys_marker(&mut out, remaining_total - kept);
                break;
            }
            rest_budget.consume_bytes(key_cost);
            let sanitized = sanitize_value_inner(value, 1, &mut rest_budget);
            out.insert(key, sanitized);
            kept += 1;
        }
    }

    out
}

struct SanitizeBudget {
    ascii_bytes_remaining: usize,
    nodes_remaining: usize,
}

impl SanitizeBudget {
    fn new(ascii_bytes_remaining: usize, nodes_remaining: usize) -> Self {
        Self {
            ascii_bytes_remaining,
            nodes_remaining,
        }
    }

    fn is_exhausted(&self) -> bool {
        self.ascii_bytes_remaining == 0 || self.nodes_remaining == 0
    }

    fn exhaust(&mut self) {
        self.ascii_bytes_remaining = 0;
        self.nodes_remaining = 0;
    }

    fn consume_node(&mut self) -> bool {
        if self.nodes_remaining == 0 {
            self.ascii_bytes_remaining = 0;
            return false;
        }
        self.nodes_remaining -= 1;
        true
    }

    fn consume_bytes(&mut self, bytes: usize) {
        self.ascii_bytes_remaining = self.ascii_bytes_remaining.saturating_sub(bytes);
    }
}

fn sanitize_value_inner(value: Value, depth: usize, budget: &mut SanitizeBudget) -> Value {
    if !budget.consume_node() {
        return Value::String(TOOL_FIELD_OMITTED.to_string());
    }
    match value {
        Value::Null => {
            budget.consume_bytes(4);
            Value::Null
        }
        Value::Bool(b) => {
            budget.consume_bytes(if b { 4 } else { 5 });
            Value::Bool(b)
        }
        Value::Number(n) => sanitize_number(n, budget),
        Value::String(s) => sanitize_string_value(s, budget),
        Value::Array(items) => {
            if depth >= MAX_TOOL_VALUE_DEPTH {
                budget.consume_bytes(ascii_json_str_len(TOOL_DEPTH_TRUNCATED));
                return Value::String(TOOL_DEPTH_TRUNCATED.to_string());
            }
            budget.consume_bytes(2);
            let total = items.len();
            let mut out = Vec::with_capacity(total.min(MAX_TOOL_COLLECTION_ITEMS));
            for (idx, item) in items.into_iter().enumerate() {
                if out.len() >= MAX_TOOL_COLLECTION_ITEMS || budget.is_exhausted() {
                    let omitted = total - idx;
                    out.push(Value::String(format!(
                        "[truncated: {omitted} more items omitted]"
                    )));
                    break;
                }
                if idx > 0 {
                    budget.consume_bytes(1);
                }
                out.push(sanitize_value_inner(item, depth + 1, budget));
            }
            Value::Array(out)
        }
        Value::Object(map) => {
            if depth >= MAX_TOOL_VALUE_DEPTH {
                budget.consume_bytes(ascii_json_str_len(TOOL_DEPTH_TRUNCATED));
                return Value::String(TOOL_DEPTH_TRUNCATED.to_string());
            }
            budget.consume_bytes(2);
            let total = map.len();
            let mut out = Map::new();
            for (idx, (raw_key, entry)) in map.into_iter().enumerate() {
                if out.len() >= MAX_TOOL_COLLECTION_ITEMS || budget.is_exhausted() {
                    insert_truncated_keys_marker(&mut out, total - idx);
                    break;
                }
                let key = sanitize_object_key(raw_key, idx);
                let key_cost = ascii_json_str_len(&key) + if idx > 0 { 2 } else { 1 };
                if key_cost > budget.ascii_bytes_remaining {
                    budget.exhaust();
                    insert_truncated_keys_marker(&mut out, total - idx);
                    break;
                }
                budget.consume_bytes(key_cost);
                let sanitized = sanitize_value_inner(entry, depth + 1, budget);
                out.insert(key, sanitized);
            }
            Value::Object(out)
        }
    }
}

fn sanitize_string_value(s: String, budget: &mut SanitizeBudget) -> Value {
    if is_oversized_or_base64(&s) {
        budget.consume_bytes(ascii_json_str_len(TOOL_FIELD_OMITTED));
        return Value::String(TOOL_FIELD_OMITTED.to_string());
    }
    let cost = ascii_json_str_len(&s);
    if cost <= budget.ascii_bytes_remaining {
        budget.consume_bytes(cost);
        Value::String(s)
    } else {
        budget.exhaust();
        Value::String(TOOL_FIELD_OMITTED.to_string())
    }
}

fn sanitize_number(n: Number, budget: &mut SanitizeBudget) -> Value {
    if let Some(u) = n.as_u64() {
        if u > MAX_PORTABLE_JSON_INTEGER {
            let text = u.to_string();
            budget.consume_bytes(text.len() + 2);
            return Value::String(text);
        }
        budget.consume_bytes(n.to_string().len());
        return Value::Number(n);
    }
    if let Some(i) = n.as_i64() {
        if i.unsigned_abs() > MAX_PORTABLE_JSON_INTEGER {
            let text = i.to_string();
            budget.consume_bytes(text.len() + 2);
            return Value::String(text);
        }
        if i == 0 {
            budget.consume_bytes(1);
            return Value::Number(Number::from(0));
        }
        budget.consume_bytes(n.to_string().len());
        return Value::Number(n);
    }
    if let Some(f) = n.as_f64() {
        if !f.is_finite() || f.abs() > MAX_PORTABLE_JSON_INTEGER as f64 {
            let text = n.to_string();
            budget.consume_bytes(text.len() + 2);
            return Value::String(text);
        }
        if f == 0.0 && f.is_sign_negative() {
            budget.consume_bytes(1);
            return Value::Number(Number::from(0));
        }
        budget.consume_bytes(n.to_string().len());
        return Value::Number(n);
    }
    let text = n.to_string();
    budget.consume_bytes(text.len() + 2);
    Value::String(text)
}

fn sanitize_object_key(key: String, idx: usize) -> String {
    if is_oversized_or_base64(&key) {
        format!("[omitted-key-{idx}]")
    } else {
        key
    }
}

fn insert_truncated_keys_marker(out: &mut Map<String, Value>, omitted: usize) {
    let marker_key = if out.contains_key("__truncated__") {
        "__nexus_truncated__"
    } else {
        "__truncated__"
    };
    out.insert(
        marker_key.to_string(),
        Value::String(format!("[truncated: {omitted} more keys omitted]")),
    );
}

/// Exact encoded byte length of `s` under Python `json.dumps(..., ensure_ascii=True)`.
fn ascii_json_str_len(s: &str) -> usize {
    let mut len = 2; // opening + closing quotes
    for ch in s.chars() {
        let code = ch as u32;
        len += match ch {
            '"' | '\\' | '\u{0008}' | '\u{000C}' | '\n' | '\r' | '\t' => 2,
            _ if code < 0x20 => 6,    // \u00xx
            _ if code <= 0x7E => 1,   // printable ASCII
            _ if code <= 0xFFFF => 6, // \uxxxx
            _ => 12,                  // UTF-16 surrogate pair \ud8xx\udcxx
        };
    }
    len
}

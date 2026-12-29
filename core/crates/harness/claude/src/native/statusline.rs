//! Observation-only Claude statusline decoding; not input or completion authority.
use nexus_contracts::telemetry::*;
use nexus_contracts::ModelObservationSource;
use serde_json::Value;

pub const SOURCE: &str = "claude.statusline";

/// Active model + effort reported together in one exact Claude `statusLine` snapshot.
/// `effort` is always strictly correlated with this exact snapshot's `model_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeStatuslineModel {
    pub model_id: String,
    pub display_name: Option<String>,
    pub effort: Option<String>,
}

/// A complete native statusline sample. Prompt identity is an admission fence, not a turn receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeStatuslineTelemetry {
    pub prompt_id: Option<String>,
    pub model: Option<ClaudeStatuslineModel>,
    pub effort: Option<String>,
    pub updates: Vec<NativeTelemetryUpdate>,
}

/// Decode a captured snapshot for one exact native root. Each category replaces its old value;
/// omitted windows are not retained with a newer timestamp. No cumulative usage is inferred from
/// Claude's latest-response context counters, nor account identity from the runtime's identity.
pub fn decode(raw: &Value, root: &str, observed_at: i64) -> Option<ClaudeStatuslineTelemetry> {
    if raw.get("session_id").and_then(Value::as_str) != Some(root) {
        return None;
    }
    let metadata = TelemetryMetadata {
        native_session_id: TelemetryId::new(root).ok()?,
        source: ModelObservationSource::new(SOURCE).ok()?,
        observed_at: TelemetryTimestamp::new(observed_at).ok()?,
        native_reported_at: None,
    };
    let prompt_id = match raw.get("prompt_id") {
        None | Some(Value::Null) => None,
        Some(value) => Some(TelemetryId::new(value.as_str()?).ok()?.as_str().to_owned()),
    };
    let effort = decode_effort(raw);
    let model = decode_model(raw, effort.clone());
    Some(ClaudeStatuslineTelemetry {
        prompt_id,
        model,
        effort,
        updates: vec![
            NativeTelemetryUpdate::Context {
                native_session_id: root.into(),
                value: category(context(raw, metadata.clone())),
            },
            NativeTelemetryUpdate::Quota {
                native_session_id: root.into(),
                value: category(quota(raw, metadata)),
            },
        ],
    })
}

fn decode_effort(raw: &Value) -> Option<String> {
    let value = field(raw, "effort")?;
    let level = value
        .as_object()
        .and_then(|obj| obj.get("level"))
        .and_then(Value::as_str)
        .or_else(|| value.as_str())?;
    valid_token(level).then(|| level.to_owned())
}

fn decode_model(raw: &Value, effort: Option<String>) -> Option<ClaudeStatuslineModel> {
    let obj = field(raw, "model")?.as_object()?;
    let model_id = obj.get("id").and_then(Value::as_str)?;
    if !valid_token(model_id) {
        return None;
    }
    let display_name = obj
        .get("display_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
        .map(str::to_owned);
    Some(ClaudeStatuslineModel {
        model_id: model_id.to_owned(),
        display_name,
        effort,
    })
}

fn valid_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && !value
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
}

fn category<T>(value: Result<Option<T>, ()>) -> NativeTelemetryValue<T> {
    match value {
        Ok(Some(value)) => NativeTelemetryValue::Observed(value),
        Ok(None) => NativeTelemetryValue::Unknown,
        Err(()) => NativeTelemetryValue::Invalid,
    }
}

fn field<'a>(raw: &'a Value, key: &str) -> Option<&'a Value> {
    raw.get(key).filter(|value| !value.is_null())
}

fn count(raw: &Value, key: &str) -> Result<Option<u64>, ()> {
    field(raw, key)
        .map(|v| {
            TelemetryCounter::new(v.as_u64().ok_or(())?)
                .map(|v| v.get())
                .map_err(|_| ())
        })
        .transpose()
}

fn quantity(raw: &Value, key: &str) -> Result<Option<TelemetryQuantity>, ()> {
    field(raw, key)
        .map(|v| TelemetryQuantity::new(v.as_f64().ok_or(())?).map_err(|_| ()))
        .transpose()
}

fn tokens(value: u64, basis: Option<&str>) -> Result<ContextTokenValue, ()> {
    Ok(ContextTokenValue {
        value: TelemetryCounter::new(value).map_err(|_| ())?,
        provenance: if basis.is_some() {
            TelemetryProvenance::Derived
        } else {
            TelemetryProvenance::Native
        },
        basis: basis
            .map(|v| TelemetryId::new(v).map_err(|_| ()))
            .transpose()?,
    })
}

fn percentage(value: TelemetryQuantity) -> ContextPercentageValue {
    ContextPercentageValue {
        value,
        provenance: TelemetryProvenance::Native,
        basis: None,
    }
}

fn context(raw: &Value, metadata: TelemetryMetadata) -> Result<Option<ContextObservation>, ()> {
    let Some(raw) = field(raw, "context_window") else {
        return Ok(None);
    };
    if !raw.is_object() {
        return Err(());
    }
    let capacity = count(raw, "context_window_size")?;
    // current_usage null after compaction must not fall back to older total_* fields.
    let used = if let Some(usage) = field(raw, "current_usage") {
        if !usage.is_object() {
            return Err(());
        }
        match (
            count(usage, "input_tokens")?,
            count(usage, "cache_creation_input_tokens")?,
            count(usage, "cache_read_input_tokens")?,
        ) {
            (Some(input), Some(write), Some(read)) => Some(
                input
                    .checked_add(write)
                    .and_then(|v| v.checked_add(read))
                    .ok_or(())?,
            ),
            _ => None,
        }
    } else {
        None
    };
    let used_percent = quantity(raw, "used_percentage")?.map(percentage);
    let remaining_percent = quantity(raw, "remaining_percentage")?
        .map(percentage)
        .or_else(|| {
            capacity
                .zip(used)
                .filter(|(cap, _)| *cap > 0)
                .and_then(|(cap, used)| {
                    let rem = cap.saturating_sub(used);
                    let pct = ((rem as f64 / cap as f64) * 100.0)
                        .clamp(0.0, 100.0)
                        .round();
                    TelemetryQuantity::new(pct)
                        .ok()
                        .map(|value| ContextPercentageValue {
                            value,
                            provenance: TelemetryProvenance::Estimated,
                            basis: Some(
                                TelemetryId::new(
                                    "claude.statusline.capacity-minus-input-and-cache",
                                )
                                .expect("static telemetry id"),
                            ),
                        })
                })
        });
    if capacity.is_none() && used.is_none() && used_percent.is_none() && remaining_percent.is_none()
    {
        return Ok(None);
    }
    let value = ContextObservation {
        metadata,
        model: None,
        effective_capacity_tokens: capacity.map(|v| tokens(v, None)).transpose()?,
        used_tokens: used
            .map(|v| tokens(v, Some("claude.statusline.input-plus-cache")))
            .transpose()?,
        remaining_tokens: capacity
            .zip(used)
            .map(|(capacity, used)| capacity.saturating_sub(used))
            .map(|v| tokens(v, Some("claude.statusline.capacity-minus-input-and-cache")))
            .transpose()?,
        used_percent,
        remaining_percent,
        output_reserve_tokens: None,
        compaction_count: None,
        reset_id: None,
    };
    value.validate().map_err(|_| ())?;
    Ok(Some(value))
}

fn quota(raw: &Value, metadata: TelemetryMetadata) -> Result<Option<AccountQuotaObservation>, ()> {
    let Some(raw) = field(raw, "rate_limits") else {
        return Ok(None);
    };
    if !raw.is_object() {
        return Err(());
    }
    let mut windows = Vec::new();
    for (id, seconds) in [
        ("five_hour", Some(18000)),
        ("seven_day", Some(604800)),
        ("spend_limit", None),
    ] {
        let Some(window) = field(raw, id) else {
            continue;
        };
        if !window.is_object() {
            return Err(());
        }
        let used_percent = quantity(window, "used_percentage")?;
        let resets_at = field(window, "resets_at")
            .map(|v| {
                TelemetryTimestamp::new(v.as_i64().ok_or(())?.checked_mul(1000).ok_or(())?)
                    .map_err(|_| ())
            })
            .transpose()?;
        if used_percent.is_none() {
            continue;
        }
        windows.push(QuotaWindow {
            window_id: TelemetryId::new(id).map_err(|_| ())?,
            units: TelemetryId::new("percent").map_err(|_| ())?,
            used: None,
            remaining: None,
            limit: None,
            used_percent,
            remaining_percent: None,
            resets_at,
            window_seconds: seconds
                .map(TelemetryCounter::new)
                .transpose()
                .map_err(|_| ())?,
        });
    }
    if windows.is_empty() {
        return Ok(None);
    }
    let value = AccountQuotaObservation {
        // Identify the native reporting surface, not an inferred billing account/backend.
        metadata,
        provider_id: TelemetryId::new("claude").map_err(|_| ())?,
        account_id: None,
        windows,
    };
    value.validate().map_err(|_| ())?;
    Ok(Some(value))
}

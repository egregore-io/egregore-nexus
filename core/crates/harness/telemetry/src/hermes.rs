use serde_json::Value;

/// Persisted native session-row counters, sampled at the captured gateway hook. These differ
/// from the ACP resident-agent counters. Repeated/decreasing rows replace; no reset is inferred.
pub fn session_usage(
    row: &Value,
    root: &str,
    observed_at: i64,
) -> Option<nexus_contracts::telemetry::NativeTelemetryUpdate> {
    use nexus_contracts::telemetry::{
        NativeTelemetryUpdate, NativeTelemetryValue, TelemetryCounter, TelemetryId,
        TelemetryMetadata, TelemetryTimestamp, TokenUsageObservation, TokenUsageScope,
    };
    if row.get("ended_at").is_some_and(|value| !value.is_null()) {
        return None;
    }
    let value = match row.get("usage") {
        None | Some(Value::Null) => NativeTelemetryValue::Unknown,
        Some(raw) => {
            let decoded = (|| {
                let count = |key| {
                    raw.get(key)
                        .and_then(Value::as_u64)
                        .and_then(|value| TelemetryCounter::new(value).ok())
                };
                let calls = count("api_call_count")?;
                if calls.get() == 0 {
                    // Native fresh rows default to zeros, before any provider call.
                    return Some(NativeTelemetryValue::Unknown);
                }
                let usage = TokenUsageObservation {
                    metadata: TelemetryMetadata {
                        native_session_id: TelemetryId::new(root).ok()?,
                        source: nexus_contracts::ModelObservationSource::new(
                            crate::HERMES_SESSION_USAGE_SOURCE,
                        )
                        .ok()?,
                        observed_at: TelemetryTimestamp::new(observed_at).ok()?,
                        native_reported_at: None,
                    },
                    scope: TokenUsageScope::SessionCumulative,
                    counter_id: TelemetryId::new(crate::HERMES_SESSION_USAGE_SOURCE).ok()?,
                    reset_id: None,
                    native_turn_id: None,
                    model: None,
                    input_tokens: Some(count("input_tokens")?),
                    output_tokens: Some(count("output_tokens")?),
                    cache_read_tokens: Some(count("cache_read_tokens")?),
                    cache_write_tokens: Some(count("cache_write_tokens")?),
                    reasoning_tokens: Some(count("reasoning_tokens")?),
                    // No native total column: do not sum overlapping breakdowns or invent one.
                    total_tokens: None,
                };
                usage.validate().ok()?;
                Some(NativeTelemetryValue::Observed(usage))
            })();
            decoded.unwrap_or(NativeTelemetryValue::Invalid)
        }
    };
    Some(NativeTelemetryUpdate::Usage {
        native_session_id: root.into(),
        value,
    })
}

const HERMES_CONTEXT_DERIVED_BASIS: &str = "hermes.gateway:agent-context-compressor";

/// Live context window occupancy sampled from the headed Hermes gateway `AIAgent.context_compressor`
/// (with `session_store` `last_prompt_tokens` fallback). Returns `Unknown` before any positive
/// capacity or prompt-token reading is present, and `Invalid` on malformed payloads.
pub fn session_context(
    payload: &Value,
    root: &str,
    observed_at: i64,
) -> Option<nexus_contracts::telemetry::NativeTelemetryUpdate> {
    use nexus_contracts::telemetry::{
        ContextObservation, ContextPercentageValue, ContextTokenValue, NativeTelemetryUpdate,
        NativeTelemetryValue, TelemetryCounter, TelemetryId, TelemetryMetadata,
        TelemetryProvenance, TelemetryQuantity, TelemetryTimestamp,
    };
    if root.trim().is_empty() {
        return None;
    }
    let value = match payload {
        Value::Null => NativeTelemetryValue::Unknown,
        Value::Object(map) => {
            let parse_opt_counter = |key: &str| -> Result<Option<TelemetryCounter>, ()> {
                match map.get(key) {
                    None | Some(Value::Null) => Ok(None),
                    Some(v) => v
                        .as_u64()
                        .and_then(|n| TelemetryCounter::new(n).ok())
                        .map(Some)
                        .ok_or(()),
                }
            };
            let decoded = (|| -> Option<NativeTelemetryValue<ContextObservation>> {
                let raw_used = parse_opt_counter("used_tokens").ok()?;
                let raw_capacity = parse_opt_counter("effective_capacity_tokens").ok()?;
                let raw_reserve = parse_opt_counter("output_reserve_tokens").ok()?;
                // Hermes initializes `last_prompt_tokens` to 0 before the first provider call;
                // treat 0 as unobserved rather than a 0-token live prompt reading.
                let used = raw_used.filter(|c| c.get() > 0);
                if raw_capacity.is_some_and(|c| c.get() == 0) {
                    return None;
                }
                let reserve = raw_reserve.filter(|c| c.get() > 0);
                if used.is_none() && raw_capacity.is_none() {
                    return Some(NativeTelemetryValue::Unknown);
                }
                let basis = TelemetryId::new(HERMES_CONTEXT_DERIVED_BASIS).ok()?;
                let derived_tokens = |n: u64| {
                    TelemetryCounter::new(n)
                        .ok()
                        .map(|value| ContextTokenValue {
                            value,
                            provenance: TelemetryProvenance::Derived,
                            basis: Some(basis.clone()),
                        })
                };
                let derived_pct = |n: f64| {
                    TelemetryQuantity::new(n)
                        .ok()
                        .map(|value| ContextPercentageValue {
                            value,
                            provenance: TelemetryProvenance::Derived,
                            basis: Some(basis.clone()),
                        })
                };
                let (remaining_tokens, used_percent, remaining_percent) = match (used, raw_capacity)
                {
                    (Some(u), Some(cap)) => {
                        let u_val = u.get();
                        let cap_val = cap.get();
                        let rem = cap_val.checked_sub(u_val);
                        let used_p = (u_val as f64 / cap_val as f64) * 100.0;
                        let rem_p = rem.map(|r| (r as f64 / cap_val as f64) * 100.0);
                        (
                            rem.and_then(derived_tokens),
                            derived_pct(used_p),
                            rem_p.and_then(derived_pct),
                        )
                    }
                    _ => (None, None, None),
                };
                let obs = ContextObservation {
                    metadata: TelemetryMetadata {
                        native_session_id: TelemetryId::new(root).ok()?,
                        source: nexus_contracts::ModelObservationSource::new(
                            crate::HERMES_SESSION_CONTEXT_SOURCE,
                        )
                        .ok()?,
                        observed_at: TelemetryTimestamp::new(observed_at).ok()?,
                        native_reported_at: None,
                    },
                    model: None,
                    effective_capacity_tokens: raw_capacity.map(|value| ContextTokenValue {
                        value,
                        provenance: TelemetryProvenance::Native,
                        basis: None,
                    }),
                    used_tokens: used.map(|value| ContextTokenValue {
                        value,
                        provenance: TelemetryProvenance::Native,
                        basis: None,
                    }),
                    remaining_tokens,
                    used_percent,
                    remaining_percent,
                    output_reserve_tokens: reserve.map(|value| ContextTokenValue {
                        value,
                        provenance: TelemetryProvenance::Native,
                        basis: None,
                    }),
                    compaction_count: None,
                    reset_id: None,
                };
                obs.validate().ok()?;
                Some(NativeTelemetryValue::Observed(obs))
            })();
            decoded.unwrap_or(NativeTelemetryValue::Invalid)
        }
        _ => NativeTelemetryValue::Invalid,
    };
    Some(NativeTelemetryUpdate::Context {
        native_session_id: root.into(),
        value,
    })
}

/// Provider rate-limit snapshot captured from `AIAgent.get_rate_limit_state()` (`x-ratelimit-*`
/// headers). Returns `Unknown` when the provider emits no rate-limit headers (`null` or empty
/// windows list), and `Invalid` on malformed payloads.
pub fn session_quota(
    payload: &Value,
    root: &str,
    observed_at: i64,
) -> Option<nexus_contracts::telemetry::NativeTelemetryUpdate> {
    use nexus_contracts::telemetry::{
        AccountQuotaObservation, NativeTelemetryUpdate, NativeTelemetryValue, QuotaWindow,
        TelemetryCounter, TelemetryId, TelemetryMetadata, TelemetryQuantity, TelemetryTimestamp,
    };
    if root.trim().is_empty() {
        return None;
    }
    let value = match payload {
        Value::Null => NativeTelemetryValue::Unknown,
        Value::Object(map) => {
            let decoded = (|| -> Option<NativeTelemetryValue<AccountQuotaObservation>> {
                let raw_windows = map.get("windows")?.as_array()?;
                if raw_windows.is_empty() {
                    return Some(NativeTelemetryValue::Unknown);
                }
                if raw_windows.len() > 16 {
                    return None;
                }
                let provider_id = TelemetryId::new(map.get("provider")?.as_str()?).ok()?;
                let native_reported_at = match map.get("captured_at_ms") {
                    None | Some(Value::Null) => None,
                    Some(v) => Some(TelemetryTimestamp::new(v.as_i64()?).ok()?),
                };
                let mut windows = Vec::with_capacity(raw_windows.len());
                for item in raw_windows {
                    let obj = item.as_object()?;
                    let window_id = TelemetryId::new(obj.get("window_id")?.as_str()?).ok()?;
                    let units = TelemetryId::new(obj.get("units")?.as_str()?).ok()?;
                    let limit_f = obj.get("limit")?.as_f64()?;
                    let remaining_f = obj.get("remaining")?.as_f64()?;
                    if !limit_f.is_finite()
                        || limit_f <= 0.0
                        || !remaining_f.is_finite()
                        || remaining_f < 0.0
                    {
                        return None;
                    }
                    let limit = TelemetryQuantity::new(limit_f).ok()?;
                    let remaining = TelemetryQuantity::new(remaining_f).ok()?;
                    let used_f = (limit_f - remaining_f).max(0.0);
                    let used = TelemetryQuantity::new(used_f).ok()?;
                    let used_percent = TelemetryQuantity::new((used_f / limit_f) * 100.0).ok()?;
                    let remaining_percent = if remaining_f <= limit_f {
                        Some(TelemetryQuantity::new((remaining_f / limit_f) * 100.0).ok()?)
                    } else {
                        None
                    };
                    let window_seconds = match obj.get("window_seconds") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(TelemetryCounter::new(v.as_u64()?).ok()?),
                    };
                    let resets_at = match obj.get("resets_at_ms") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(TelemetryTimestamp::new(v.as_i64()?).ok()?),
                    };
                    let window = QuotaWindow {
                        window_id,
                        units,
                        used: Some(used),
                        remaining: Some(remaining),
                        limit: Some(limit),
                        used_percent: Some(used_percent),
                        remaining_percent,
                        resets_at,
                        window_seconds,
                    };
                    window.validate().ok()?;
                    windows.push(window);
                }
                let obs = AccountQuotaObservation {
                    metadata: TelemetryMetadata {
                        native_session_id: TelemetryId::new(root).ok()?,
                        source: nexus_contracts::ModelObservationSource::new(
                            crate::HERMES_ACCOUNT_QUOTA_SOURCE,
                        )
                        .ok()?,
                        observed_at: TelemetryTimestamp::new(observed_at).ok()?,
                        native_reported_at,
                    },
                    provider_id,
                    account_id: None,
                    windows,
                };
                obs.validate().ok()?;
                Some(NativeTelemetryValue::Observed(obs))
            })();
            decoded.unwrap_or(NativeTelemetryValue::Invalid)
        }
        _ => NativeTelemetryValue::Invalid,
    };
    Some(NativeTelemetryUpdate::Quota {
        native_session_id: root.into(),
        value,
    })
}

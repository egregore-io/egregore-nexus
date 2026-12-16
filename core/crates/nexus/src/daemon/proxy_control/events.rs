//! Daemon-first ingestion of structured proxy delivery & upstream error events (T-1422 / D-86).
//!
//! `nexus-proxy` reports every `input_seen` sighting and upstream `proxy_error`
//! (`429`/`401`/`403`/`5xx`/`overload`/`timeout`/`network`) to the daemon over the local control
//! channel. The daemon correlates `agentId`, `sessionId`, and `clientMessageId`, logs the
//! structured event centrally for T-1414 diagnostics, and fans it out to Gateway/Lens on the
//! single authoritative `WsEvent::AgentUpdate` (`delivery_status`) stream.

use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, Caller, ContractError, SessionId, WsEvent};
use nexus_store::repos::Sessions;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::daemon::AppState;

/// Structured body-free event emitted by `nexus-proxy` for delivery confirmation, error
/// reporting, and passive usage/quota telemetry.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyDeliveryEvent {
    /// `"input_seen"`, `"proxy_error"`, `"pact_recorded"`, `"usage_observed"`, or `"quota_observed"`.
    pub kind: String,
    /// Optional priority lane tag (`"recording"`, `"delivery"`, `"analytics"`).
    #[serde(default)]
    pub lane: Option<String>,
    /// Optional tier override; defaults to `"pact"` for `"pact_recorded"`, otherwise `"proxy"`.
    #[serde(default)]
    pub tier: Option<String>,
    /// Durable agent ID if known by the proxy binding.
    #[serde(default)]
    pub agent_id: Option<String>,
    /// Target Nexus session ID.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Client message correlation ID from `x-nexus-client-message-id` when present.
    #[serde(default)]
    pub client_message_id: Option<String>,
    /// Model provider (`"anthropic"`, `"openai"`, `"google"`, etc.).
    #[serde(default)]
    pub provider: Option<String>,
    /// Harness identifier (`"claude"`, `"codex"`, `"agy"`, `"opencode"`, `"hermes"`, `"pi"`).
    #[serde(default)]
    pub harness: Option<String>,
    /// Bound immutable account reference (`acc_<ulid>`) when known at launch time.
    #[serde(default)]
    pub account_ref: Option<String>,
    /// Bounded model identifier (e.g. `"claude-opus-4-6"`, `"gpt-5.4"`) for `usage_observed`.
    #[serde(default)]
    pub model: Option<String>,
    /// Upstream HTTP status code when an HTTP response was received.
    #[serde(default)]
    pub status: Option<u16>,
    /// Structured error class: `rate_limit` | `auth` | `overload` | `server_error` | `timeout` | `network`.
    #[serde(default)]
    pub error_kind: Option<String>,
    /// Parsed `Retry-After` delay in milliseconds when provided by upstream.
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
    /// Parsed `Retry-After` delay in seconds for passive quota observations.
    #[serde(default)]
    pub retry_after_sec: Option<f64>,
    /// Request latency in milliseconds for passive usage observations.
    #[serde(default)]
    pub latency_ms: Option<u64>,
    /// Observed input tokens for `usage_observed`.
    #[serde(default)]
    pub input_tokens: Option<u64>,
    /// Observed output tokens for `usage_observed`.
    #[serde(default)]
    pub output_tokens: Option<u64>,
    /// Observed cache-read tokens for `usage_observed`.
    #[serde(default)]
    pub cache_read_tokens: Option<u64>,
    /// Observed cache-creation tokens for `usage_observed`.
    #[serde(default)]
    pub cache_creation_tokens: Option<u64>,
    /// Normalized passive rate-limit windows for `quota_observed`.
    #[serde(default)]
    pub windows: Option<Vec<serde_json::Value>>,
    /// Optional concise human-readable reason.
    #[serde(default)]
    pub reason: Option<String>,
    /// Optional end-to-end correlation ID propagated from Lens/Gateway (`x-nexus-trace-id`).
    #[serde(default)]
    pub trace_id: Option<String>,
    /// Event timestamp (epoch ms); defaults to daemon `now()`.
    #[serde(default)]
    pub ts: Option<i64>,
}

/// Result returned to the proxy event reporter.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyDeliveryEventAck {
    pub accepted: bool,
    pub session_id: String,
    pub state: String,
    pub confirmed_by: String,
}

const MAX_MODEL_ID_LEN: usize = 128;

/// Validate a bounded model identifier (`1..=128` ASCII chars, no whitespace or control bytes)
/// so prompt/body text can never enter structured usage analytics logs.
pub fn sanitize_model_id(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_MODEL_ID_LEN {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return None;
    }
    if bytes.iter().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'@' | b'/' | b'+' | b'-')
    }) {
        Some(trimmed)
    } else {
        None
    }
}

fn human_reason(event: &ProxyDeliveryEvent) -> Option<String> {
    if let Some(reason) = event.reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return Some(reason.to_string());
    }
    if event.kind != "proxy_error" {
        return None;
    }
    let provider = event.provider.as_deref().unwrap_or("provider");
    let base = match event.error_kind.as_deref() {
        Some("rate_limit") => format!("{provider} rate limited (429)"),
        Some("auth") => match event.status {
            Some(code) => format!("{provider} authentication failed ({code})"),
            None => format!("{provider} authentication failed"),
        },
        Some("overload") => match event.status {
            Some(code) => format!("{provider} overloaded ({code})"),
            None => format!("{provider} overloaded"),
        },
        Some("server_error") => match event.status {
            Some(code) => format!("{provider} server error ({code})"),
            None => format!("{provider} server error"),
        },
        Some("timeout") => format!("{provider} request timed out"),
        Some("network") => format!("{provider} connection error"),
        _ => match event.status {
            Some(code) => format!("{provider} upstream error ({code})"),
            None => format!("{provider} upstream error"),
        },
    };
    if let Some(ms) = event.retry_after_ms {
        let secs = ms.div_ceil(1000).max(1);
        return Some(format!("{base}; retry in {secs}s"));
    }
    Some(base)
}

/// Ingest a structured proxy delivery/error event in the daemon, correlate session/agent metadata,
/// log centrally for T-1414, and fan out `WsEvent::AgentUpdate { kind: DeliveryStatus }` to
/// Gateway and Lens.
///
/// Restricted to local human operator / trusted proxy-control callers (`FORBIDDEN` otherwise).
pub async fn ingest_proxy_event(
    state: &AppState,
    caller: &Caller,
    event: ProxyDeliveryEvent,
) -> Result<ProxyDeliveryEventAck, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    let kind = event.kind.trim();
    if kind != "input_seen"
        && kind != "proxy_error"
        && kind != "pact_recorded"
        && kind != "usage_observed"
        && kind != "quota_observed"
    {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "proxy.event kind must be 'input_seen', 'proxy_error', 'pact_recorded', 'usage_observed', or 'quota_observed'".into(),
        });
    }

    let mut session_id = event
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut agent_id = event
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if let Some(sid) = session_id.as_deref() {
        if agent_id.is_none() {
            if let Ok(Some(row)) = Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                agent_id = row.agent_id;
            }
        }
    } else if let Some(aid) = agent_id.as_deref() {
        if let Ok(Some(row)) = Sessions::new(&state.store).find_by_agent_id(aid).await {
            session_id = Some(row.session_id.0);
        }
    }

    let Some(resolved_session_id) = session_id else {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "proxy.event requires a resolvable sessionId or agentId".into(),
        });
    };

    let default_tier = if kind == "pact_recorded" { "pact" } else { "proxy" };
    let tier = event
        .tier
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default_tier)
        .to_string();

    if kind == "usage_observed" {
        let model = sanitize_model_id(event.model.as_deref());
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.usage.observed",
            outcome = "ok",
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            model = model,
            status = event.status,
            duration_ms = event.latency_ms,
            latency_ms = event.latency_ms,
            input_tokens = event.input_tokens,
            output_tokens = event.output_tokens,
            cache_read_tokens = event.cache_read_tokens,
            cache_creation_tokens = event.cache_creation_tokens,
            "proxy passive token usage observed"
        );
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "observed".to_string(),
            confirmed_by: tier,
        });
    }

    if kind == "quota_observed" {
        let window_count = event.windows.as_ref().map_or(0, Vec::len);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.quota.observed",
            outcome = "ok",
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            window_count,
            retry_after_sec = ?event.retry_after_sec,
            "proxy passive quota headers observed"
        );
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "observed".to_string(),
            confirmed_by: tier,
        });
    }

    let delivery_state = match kind {
        "input_seen" => "sent",
        "pact_recorded" => "in_context",
        _ => "failed",
    };
    let ts = event.ts.unwrap_or_else(nexus_common::now);
    let reason = human_reason(&event);

    if kind == "proxy_error" {
        tracing::warn!(
            target: "nexus::delivery",
            event = "delivery.proxy.error",
            outcome = "fail",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            status = ?event.status,
            error_kind = event.error_kind.as_deref().unwrap_or(""),
            error = reason.as_deref().unwrap_or("upstream proxy error"),
            retry_after_ms = ?event.retry_after_ms,
            "proxy upstream error reported to daemon"
        );
    } else if kind == "pact_recorded" {
        tracing::info!(
            target: "nexus::delivery",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            "pact_recorded reported to daemon"
        );
    } else {
        tracing::info!(
            target: "nexus::delivery",
            event = "delivery.proxy.input_seen",
            outcome = "ok",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            "proxy input_seen reported to daemon"
        );
    }

    let mut data = json!({
        "kind": kind,
        "tier": tier,
        "state": delivery_state,
        "sessionId": resolved_session_id,
        "ts": ts,
    });
    if let Some(map) = data.as_object_mut() {
        if let Some(aid) = agent_id.as_ref() {
            map.insert("agentId".into(), json!(aid));
        }
        if let Some(cid) = event.client_message_id.as_deref().filter(|s| !s.is_empty()) {
            map.insert("clientMessageId".into(), json!(cid));
        }
        if let Some(provider) = event.provider.as_deref().filter(|s| !s.is_empty()) {
            map.insert("provider".into(), json!(provider));
        }
        if let Some(status) = event.status {
            map.insert("status".into(), json!(status));
        }
        if let Some(error_kind) = event.error_kind.as_deref().filter(|s| !s.is_empty()) {
            map.insert("errorKind".into(), json!(error_kind));
        }
        if let Some(retry_after_ms) = event.retry_after_ms {
            map.insert("retryAfterMs".into(), json!(retry_after_ms));
        }
        if let Some(r) = reason.as_deref() {
            map.insert("reason".into(), json!(r));
        }
    }

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: SessionId(resolved_session_id.clone()),
            kind: AgentUpdateKind::DeliveryStatus,
            data,
        })
        .await;

    Ok(ProxyDeliveryEventAck {
        accepted: true,
        session_id: resolved_session_id,
        state: delivery_state.to_string(),
        confirmed_by: tier,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{AgentId, Locality, Tier};

    fn sample_event(kind: &str) -> ProxyDeliveryEvent {
        ProxyDeliveryEvent {
            kind: kind.into(),
            tier: Some("proxy".into()),
            agent_id: Some("a_1".into()),
            session_id: Some("s_1".into()),
            client_message_id: Some("cmsg_1".into()),
            provider: Some("anthropic".into()),
            status: if kind == "proxy_error" { Some(429) } else { None },
            error_kind: if kind == "proxy_error" {
                Some("rate_limit".into())
            } else {
                None
            },
            retry_after_ms: if kind == "proxy_error" {
                Some(15_000)
            } else {
                None
            },
            reason: None,
            ts: Some(1000),
            ..Default::default()
        }
    }

    #[test]
    fn human_reason_formats_rate_limit_with_retry_after() {
        let ev = sample_event("proxy_error");
        assert_eq!(
            human_reason(&ev).as_deref(),
            Some("anthropic rate limited (429); retry in 15s")
        );
    }

    #[test]
    fn human_reason_returns_none_for_input_seen() {
        let ev = sample_event("input_seen");
        assert_eq!(human_reason(&ev), None);
    }

    #[tokio::test]
    async fn ingest_proxy_event_rejects_non_operator_agent_caller() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(
            std::sync::Arc::new(store),
            &nexus_common::Config::default(),
        );
        let agent_caller = Caller {
            agent_id: Some(AgentId("a_rogue".into())),
            session: SessionId("s_agent".into()),
            name: "rogue-agent".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let err = ingest_proxy_event(&state, &agent_caller, sample_event("proxy_error"))
            .await
            .expect_err("agent caller must be rejected");
        assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN);
    }

    #[tokio::test]
    async fn ingest_proxy_event_emits_delivery_status_on_ws_bus_for_operator() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(
            std::sync::Arc::new(store),
            &nexus_common::Config::default(),
        );
        let mut rx = state.ws.subscribe();
        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let ack = ingest_proxy_event(&state, &operator_caller, sample_event("proxy_error"))
            .await
            .expect("local human operator should succeed");
        assert!(ack.accepted);
        assert_eq!(ack.session_id, "s_1");
        assert_eq!(ack.state, "failed");
        let emitted = rx.recv().await.expect("expected Notification on daemon bus");
        assert_eq!(emitted.method, "agent.update");
        let params = emitted.params.expect("notification params");
        assert_eq!(params["sessionId"], "s_1");
        assert_eq!(params["kind"], "delivery_status");
        assert_eq!(params["data"]["kind"], "proxy_error");
        assert_eq!(params["data"]["status"], 429);
        assert_eq!(params["data"]["retryAfterMs"], 15_000);
    }

    #[tokio::test]
    async fn ingest_proxy_event_emits_in_context_for_pact_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(
            std::sync::Arc::new(store),
            &nexus_common::Config::default(),
        );
        let mut rx = state.ws.subscribe();
        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "pact-recorder".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let ev = ProxyDeliveryEvent {
            kind: "pact_recorded".into(),
            tier: None,
            agent_id: Some("a_1".into()),
            session_id: Some("s_1".into()),
            client_message_id: Some("cmsg_pact_1".into()),
            provider: None,
            status: None,
            error_kind: None,
            retry_after_ms: None,
            reason: None,
            ts: Some(2000),
            ..Default::default()
        };
        let ack = ingest_proxy_event(&state, &operator_caller, ev)
            .await
            .expect("pact_recorded should succeed for local operator");
        assert!(ack.accepted);
        assert_eq!(ack.session_id, "s_1");
        assert_eq!(ack.state, "in_context");
        assert_eq!(ack.confirmed_by, "pact");
        let emitted = rx.recv().await.expect("expected Notification on daemon bus");
        assert_eq!(emitted.method, "agent.update");
        let params = emitted.params.expect("notification params");
        assert_eq!(params["sessionId"], "s_1");
        assert_eq!(params["kind"], "delivery_status");
        assert_eq!(params["data"]["kind"], "pact_recorded");
        assert_eq!(params["data"]["tier"], "pact");
        assert_eq!(params["data"]["state"], "in_context");
        assert_eq!(params["data"]["clientMessageId"], "cmsg_pact_1");
        assert_eq!(params["data"]["ts"], 2000);
    }
}

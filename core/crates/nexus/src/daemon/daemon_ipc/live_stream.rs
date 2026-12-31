//! Dedicated live-stream subscription (`live.subscribe`) on the daemon socket (Unix) / named pipe
//! (Windows), without requiring the Gateway.
//!
//! Carries live chat pieces (`live.piece`), agent state (`live.agent_status`), prompt queue updates
//! (`live.queue`), program questions (`live.question`), and question settlements (`live.settled`).
//! Durable messages (`message.accepted`) and saved data (`data.saved`) remain separate.

use std::collections::HashSet;
use std::time::Duration;

use nexus_contracts::{codes, DaemonIpcCaller, DaemonIpcResponse, Locality};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

use super::{
    failure, is_delegated_system_ipc_caller, is_local_operator,
    is_verified_tray_service_ipc_caller, write_json_frame, TRAY_SERVICE_LIVE_EVENTS,
};
use crate::cli::plugin_registry::ExtensionPointKind;
use crate::daemon::core_events::{
    CoreEventFilter, SubscriberDelivery, EVENT_LIVE_ACCOUNTS, EVENT_LIVE_AGENT_HEALTH,
    EVENT_LIVE_AGENT_STATUS, EVENT_LIVE_JOBS, EVENT_LIVE_LOG_SETTINGS, EVENT_LIVE_MESSAGE,
    EVENT_LIVE_PIECE, EVENT_LIVE_QUESTION, EVENT_LIVE_QUEUE, EVENT_LIVE_SETTLED,
    EVENT_LIVE_THREAD, EVENT_LIVE_UNREAD, MAX_LIVE_SNAPSHOT_WIRE_BYTES,
};
use crate::daemon::AppState;

pub(super) const SUBSCRIBE: &str = "live.subscribe";
const FILTER_METHOD: &str = "live.filter";

/// A stalled subscriber write is dropped promptly so it never holds up daemon resources.
const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_CONTROL_LINE_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LiveSubscription {
    #[serde(default)]
    events: Option<Vec<String>>,
    #[serde(default)]
    sessions: Option<Vec<String>>,
    #[serde(default)]
    agents: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilterUpdateRequest {
    method: String,
    #[serde(default)]
    params: FilterUpdateParams,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilterUpdateParams {
    #[serde(default)]
    sessions: Option<Vec<String>>,
    #[serde(default)]
    agents: Option<Vec<String>>,
}

fn default_live_events(include_accounts: bool) -> Vec<String> {
    let mut events = vec![
        EVENT_LIVE_PIECE.to_string(),
        EVENT_LIVE_AGENT_STATUS.to_string(),
        EVENT_LIVE_AGENT_HEALTH.to_string(),
        EVENT_LIVE_QUEUE.to_string(),
        EVENT_LIVE_QUESTION.to_string(),
        EVENT_LIVE_SETTLED.to_string(),
        EVENT_LIVE_JOBS.to_string(),
        EVENT_LIVE_LOG_SETTINGS.to_string(),
    ];
    if include_accounts {
        events.push(EVENT_LIVE_ACCOUNTS.to_string());
    }
    events
}

fn is_accounts_event_allowed_subscriber(
    state: &AppState,
    caller: Option<&DaemonIpcCaller>,
    plugin: Option<&str>,
) -> bool {
    if let Some(plugin_id) = plugin {
        return state
            .plugin_manager
            .bindings_for(ExtensionPointKind::LiveStream)
            .iter()
            .any(|b| b.plugin_id == plugin_id);
    }
    caller.is_some_and(|c| {
        is_local_operator(c)
            && c.locality == Locality::Local
            && c.agent_id.is_none()
            && c.access.is_none()
            && c.principal_id.is_none()
    })
}

fn is_supported_live_event(event: &str) -> bool {
    matches!(
        event,
        EVENT_LIVE_PIECE
            | EVENT_LIVE_AGENT_STATUS
            | EVENT_LIVE_AGENT_HEALTH
            | EVENT_LIVE_QUEUE
            | EVENT_LIVE_QUESTION
            | EVENT_LIVE_SETTLED
            | EVENT_LIVE_MESSAGE
            | EVENT_LIVE_THREAD
            | "command.done" | "command.refused"
            | EVENT_LIVE_UNREAD
            | EVENT_LIVE_ACCOUNTS
            | EVENT_LIVE_LOG_SETTINGS
            | EVENT_LIVE_JOBS
    )
}

/// Serves a `live.subscribe` stream until the client disconnects, stalls, or the daemon shuts down.
pub(super) async fn serve<S>(
    mut stream: S,
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    plugin: Option<String>,
    params: Value,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let subscriber = plugin.as_deref().unwrap_or("person").to_string();
    let (requested_events, filter) = match allowed(state, caller.as_ref(), plugin.as_deref(), params)
    {
        Ok(ok) => ok,
        Err((code, reason)) => {
            log(&subscriber, "refused", "");
            return write_json_frame(&mut stream, &failure(request_id, code, reason)).await;
        }
    };

    // Register before scanning so changes during the first scan wake the
    // watcher too. Advance the snapshot floor past the initial health frames.
    let (live_sub, mut initial_snapshot) = state.core_events.subscribe(filter);
    if requested_events.iter().any(|event| event == EVENT_LIVE_AGENT_HEALTH) {
        state.ensure_agent_health_watcher();
        state.publish_agent_health_snapshot(None).await;
        initial_snapshot = live_sub.snapshot_after_gap();
    }
    log(&subscriber, "subscribed", &requested_events.join(","));

    let (reader, mut writer) = tokio::io::split(stream);

    // Dedicated reader task reading bounded 4-byte length-prefixed JSON control frames (matching
    // `daemon_ipc::write_json_frame` / `read_json_frame`) so partial `live.filter` frames arriving
    // across multiple socket writes while live chunks stream are never truncated by `select!`.
    let (filter_tx, mut filter_rx) = tokio::sync::mpsc::channel::<FilterUpdateParams>(8);
    let reader_task = tokio::spawn(async move {
        let mut reader = reader;
        loop {
            let Ok(len) = reader.read_u32().await else {
                break;
            };
            let len = len as usize;
            if len == 0 || len > MAX_CONTROL_LINE_BYTES {
                break;
            }
            let mut raw = vec![0_u8; len];
            if reader.read_exact(&mut raw).await.is_err() {
                break;
            }
            let Ok(req) = serde_json::from_slice::<FilterUpdateRequest>(&raw) else {
                break;
            };
            if req.method != FILTER_METHOD {
                break;
            }
            if filter_tx.send(req.params).await.is_err() {
                break;
            }
        }
    });

    let answer = json!({
        "events": requested_events,
        "bootId": state.core_events.boot_id(),
        "filterEpoch": initial_snapshot.filter_epoch,
    });

    let result = async {
        write_with_timeout(&mut writer, &DaemonIpcResponse::success(request_id, answer)).await?;
        write_with_timeout(
            &mut writer,
            &initial_snapshot.to_bounded_wire_json(MAX_LIVE_SNAPSHOT_WIRE_BYTES),
        )
        .await?;

        loop {
            tokio::select! {
                delivery = live_sub.next() => {
                    let is_gap = matches!(delivery, SubscriberDelivery::Gap { .. });
                    write_with_timeout(&mut writer, &delivery.to_wire_json()).await?;
                    if is_gap {
                        let snap = live_sub.snapshot_after_gap();
                        write_with_timeout(
                            &mut writer,
                            &snap.to_bounded_wire_json(MAX_LIVE_SNAPSHOT_WIRE_BYTES),
                        )
                        .await?;
                    }
                }
                maybe_filter = filter_rx.recv() => {
                    let Some(params) = maybe_filter else {
                        break;
                    };
                    let sessions = params.sessions.map(|v| v.into_iter().collect::<HashSet<_>>());
                    let agents = params.agents.map(|v| v.into_iter().collect::<HashSet<_>>());
                    let snap = live_sub.update_filter(sessions, agents);
                    write_with_timeout(
                        &mut writer,
                        &snap.to_bounded_wire_json(MAX_LIVE_SNAPSHOT_WIRE_BYTES),
                    )
                    .await?;
                }
                () = state.acp_channel_shutdown.cancelled() => {
                    break;
                }
            }
        }
        Ok(())
    }
    .await;

    reader_task.abort();
    log(&subscriber, "ended", "");
    result
}

async fn write_with_timeout<W, T>(writer: &mut W, payload: &T) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: serde::Serialize,
{
    match tokio::time::timeout(WRITE_STALL_TIMEOUT, write_json_frame(writer, payload)).await {
        Ok(res) => res,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "live.subscribe write stalled",
        )),
    }
}

pub(super) fn allowed(
    state: &AppState,
    caller: Option<&DaemonIpcCaller>,
    plugin: Option<&str>,
    params: Value,
) -> Result<(Vec<String>, CoreEventFilter), (i32, String)> {
    let LiveSubscription {
        events,
        sessions,
        agents,
    } = serde_json::from_value(params).map_err(|error| {
        let reason = format!("invalid {SUBSCRIBE} params: {error}");
        (codes::INVALID_PARAMS, reason)
    })?;
    let is_tray = caller.is_some_and(is_verified_tray_service_ipc_caller);
    if is_tray {
        let Some(explicit_events) = events else {
            return Err((
                codes::FORBIDDEN,
                "tray service must explicitly request allowed live events".into(),
            ));
        };
        if explicit_events.is_empty() {
            return Err((
                codes::INVALID_PARAMS,
                format!("{SUBSCRIBE} requires at least one live event kind"),
            ));
        }
        for event in &explicit_events {
            if !TRAY_SERVICE_LIVE_EVENTS.contains(&event.as_str()) {
                return Err((
                    codes::FORBIDDEN,
                    format!("tray service may not subscribe to {event}"),
                ));
            }
        }
        let filter = CoreEventFilter {
            events: explicit_events.iter().cloned().collect(),
            sessions: sessions.map(|v| v.into_iter().collect()),
            agents: agents.map(|v| v.into_iter().collect()),
        };
        return Ok((explicit_events, filter));
    }

    let accounts_allowed = is_accounts_event_allowed_subscriber(state, caller, plugin);
    let events = events.unwrap_or_else(|| default_live_events(accounts_allowed));
    if events.is_empty() {
        return Err((
            codes::INVALID_PARAMS,
            format!("{SUBSCRIBE} requires at least one live event kind"),
        ));
    }
    for event in &events {
        if !is_supported_live_event(event) {
            return Err((
                codes::INVALID_PARAMS,
                format!("unsupported event kind for {SUBSCRIBE}: {event}"),
            ));
        }
        if matches!(event.as_str(), EVENT_LIVE_ACCOUNTS | "command.done" | "command.refused") && !accounts_allowed {
            return Err((
                codes::FORBIDDEN,
                format!("{event} requires local human operator authority"),
            ));
        }
    }

    let filter = CoreEventFilter {
        events: events.iter().cloned().collect(),
        sessions: sessions.map(|v| v.into_iter().collect()),
        agents: agents.map(|v| v.into_iter().collect()),
    };

    if let Some(plugin) = plugin {
        let has_live_hook = state
            .plugin_manager
            .bindings_for(ExtensionPointKind::LiveStream)
            .iter()
            .any(|b| b.plugin_id == plugin);
        if !has_live_hook {
            return Err((
                codes::FORBIDDEN,
                format!(
                    "plugin {plugin} must declare the live.stream hook to subscribe to live events"
                ),
            ));
        }
        return Ok((events, filter));
    }

    let person = caller.is_some_and(|caller| {
        (is_local_operator(caller) && caller.locality == Locality::Local)
            || is_delegated_system_ipc_caller(caller)
    });
    if person {
        Ok((events, filter))
    } else {
        let reason = "live stream is for the person at this computer and for plugins";
        Err((codes::FORBIDDEN, reason.into()))
    }
}

fn log(subscriber: &str, ended: &'static str, about: &str) {
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "daemon.live.subscriber",
        subscriber,
        hook = "live.stream",
        ended,
        about,
        "a program listens to the live stream"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::core_events::CoreEventHub;

    #[tokio::test]
    async fn logs_settings_changed_is_supported_default_and_delivered_to_subscriber() {
        assert!(is_supported_live_event(EVENT_LIVE_LOG_SETTINGS));
        assert!(default_live_events(false).contains(&EVENT_LIVE_LOG_SETTINGS.to_string()));
        assert!(default_live_events(true).contains(&EVENT_LIVE_LOG_SETTINGS.to_string()));

        let hub = std::sync::Arc::new(CoreEventHub::new());
        let filter = CoreEventFilter {
            events: [EVENT_LIVE_LOG_SETTINGS.to_string()].into_iter().collect(),
            sessions: None,
            agents: None,
        };
        let (sub, _snapshot) = hub.subscribe(filter);
        hub.publish_log_settings_changed("errors", "saved", "nightly", 12345);
        match sub.next().await {
            SubscriberDelivery::Frame { frame, .. } => {
                assert_eq!(frame.event, EVENT_LIVE_LOG_SETTINGS);
                assert_eq!(frame.data["mode"], "errors");
                assert_eq!(frame.data["source"], "saved");
                assert_eq!(frame.data["channel"], "nightly");
            }
            other => panic!("expected logs.settings.changed frame, got {other:?}"),
        }
    }
}

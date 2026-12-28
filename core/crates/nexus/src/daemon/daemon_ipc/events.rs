//! A program on this computer subscribes to events of Nexus on the socket (on Windows the pipe) of the
//! daemon, without the Gateway. After the answer to the request, every event is one more frame of the
//! same form, until one side closes the connection.
//!
//! An event only says that there is something new. The program subscribes first, then reads, and after
//! a lost connection does both again, so it misses nothing that was saved meanwhile.

use std::time::Duration;

use nexus_contracts::{codes, DaemonIpcCaller, DaemonIpcResponse, Locality};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

use super::{failure, is_delegated_system_ipc_caller, is_local_operator, write_json_frame};
use crate::daemon::saved_data::{MayHear, DATA_SAVED};
use crate::daemon::AppState;

pub(super) const SUBSCRIBE: &str = "events.subscribe";

/// After a notice the next one waits this long, so that a burst comes together in a few. A program
/// that reads at once would otherwise be told of every single commit.
const GATHERS_FOR: Duration = Duration::from_millis(50);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Subscription {
    events: Vec<String>,
}

/// Serves the connection to its end. `plugin` is the plugin whose program asks, as Nexus has found
/// out itself.
pub(super) async fn serve<S>(
    mut stream: S,
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    plugin: Option<String>,
    params: Value,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let subscriber = plugin.as_deref().unwrap_or("person").to_string();
    let may_hear = match allowed(state, caller.as_ref(), plugin.as_deref(), params) {
        Ok(may_hear) => may_hear,
        Err((code, reason)) => {
            log(&subscriber, "refused", "");
            return write_json_frame(&mut stream, &failure(request_id, code, reason)).await;
        }
    };
    let runtime = &state.plugin_runtime;
    let listener = runtime.saved().listen(runtime.manager(), may_hear);
    log(&subscriber, "subscribed", "");
    let (mut reader, mut writer) = tokio::io::split(stream);
    let answer = json!({ "events": [DATA_SAVED] });
    let ended = async {
        write_json_frame(&mut writer, &DaemonIpcResponse::success(request_id, answer)).await?;
        loop {
            let data = listener.next_notice().await;
            write_json_frame(&mut writer, &json!({ "event": DATA_SAVED, "data": data })).await?;
            log(&subscriber, "told", &plugins_in(&data));
            tokio::time::sleep(GATHERS_FOR).await;
        }
    };
    let mut nothing = [0_u8; 1];
    let result = tokio::select! {
        result = ended => result,
        // Nothing more is expected from the other side, so whatever comes is its end.
        _ = reader.read(&mut nothing) => Ok(()),
        () = state.acp_channel_shutdown.cancelled() => Ok(()),
    };
    log(&subscriber, "ended", "");
    result
}

fn allowed(
    state: &AppState,
    caller: Option<&DaemonIpcCaller>,
    plugin: Option<&str>,
    params: Value,
) -> Result<MayHear, (i32, String)> {
    let Subscription { events } = serde_json::from_value(params).map_err(|error| {
        let reason = format!("invalid {SUBSCRIBE} params: {error}");
        (codes::INVALID_PARAMS, reason)
    })?;
    if events != [DATA_SAVED] {
        let reason = format!("the only event to subscribe to is {DATA_SAVED}");
        return Err((codes::INVALID_PARAMS, reason));
    }
    if let Some(plugin) = plugin {
        return Ok(MayHear::of_plugin(&state.plugin_manager, plugin));
    }
    let person = caller.is_some_and(|caller| {
        (is_local_operator(caller) && caller.locality == Locality::Local)
            || is_delegated_system_ipc_caller(caller)
    });
    if person {
        Ok(MayHear::Everything)
    } else {
        let reason = "events are for the person at this computer and for plugins";
        Err((codes::FORBIDDEN, reason.into()))
    }
}

fn plugins_in(notice: &Value) -> String {
    let changed = notice["changed"].as_array().into_iter().flatten();
    let plugins: Vec<&str> = changed.filter_map(|part| part["plugin"].as_str()).collect();
    plugins.join(",")
}

fn log(subscriber: &str, ended: &'static str, about: &str) {
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "daemon.events.subscriber",
        subscriber,
        hook = DATA_SAVED,
        ended,
        about,
        "a program listens to events"
    );
}

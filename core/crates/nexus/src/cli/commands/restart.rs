//! `nexus restart <name|agent-id|session-id> [--now] [--attach]` — restart one agent runtime in
//! place over the daemon's own socket (without the Gateway), preserving its identity,
//! conversation, access grants, and waiting messages.

use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Args;
use nexus_contracts::{codes, ContractError, RestartRequest, SessionId, SwitchModeResponse};
use nexus_store::command_kinds;
use serde::Serialize;

use crate::cli::commands::attach::AttachArgs;
use crate::cli::read_client::ReadClient;
use crate::cli::render;
use crate::cli::store_client::StoreClient;

const IDLE_WAIT_POLL: Duration = Duration::from_millis(250);
const IDLE_WAIT_MAX: Duration = Duration::from_secs(600);

/// `nexus restart <name|agent-id|session-id> [--now] [--attach]` — restart an agent in place
/// while keeping its identity, conversation, access grants, and waiting messages.
#[derive(Args, Debug)]
pub struct RestartArgs {
    /// Agent name, stable agent id (`a_*`), or canonical Nexus session id (`s_*`).
    pub target: String,
    /// Restart immediately without waiting for active turns, background work, or drafts.
    #[arg(long)]
    pub now: bool,
    /// Attach the terminal to the restarted headed runtime afterwards.
    #[arg(long)]
    pub attach: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartCommandResponse {
    pub name: String,
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scheduled: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub now: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub headless: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attach_command: Option<String>,
}

/// Restart the target runtime in place over the daemon's own socket.
pub async fn restart(
    store: &StoreClient,
    read: &ReadClient,
    a: RestartArgs,
    json: bool,
) -> ExitCode {
    let result = restart_target(store, read, &a, json).await;
    match result {
        Ok(resp) => {
            if a.attach && !resp.scheduled && !resp.headless {
                if !json {
                    println!("{}", render_restart(&resp));
                }
                return super::attach::attach(
                    store,
                    read,
                    AttachArgs {
                        name: resp.session_id.0.clone(),
                        saved_drafts: false,
                    },
                    json,
                )
                .await;
            }
            render::finish_with(Ok(resp), json, render_restart)
        }
        Err(err) => render::finish_with(Err(err), json, render_restart),
    }
}

fn format_wait_reasons(status: &serde_json::Value) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(reasons) = status.get("reasons").and_then(|v| v.as_array()) {
        for raw in reasons.iter().filter_map(|v| v.as_str()) {
            let lower = raw.to_ascii_lowercase();
            let label = if lower.contains("draft") || lower.contains("composer") {
                "draft"
            } else if lower.contains("subagent") || lower.contains("background") {
                "background work"
            } else if lower.contains("turn") || lower.contains("busy") || lower.contains("active") {
                "turn"
            } else {
                raw
            };
            if !parts.iter().any(|p| p == label) {
                parts.push(label.to_string());
            }
        }
    }
    if parts.is_empty() {
        if let Some(unknowns) = status.get("unknownInputs").and_then(|v| v.as_array()) {
            for raw in unknowns.iter().filter_map(|v| v.as_str()) {
                if !parts.iter().any(|p| p == raw) {
                    parts.push(raw.to_string());
                }
            }
        }
    }
    if parts.is_empty() {
        "idle".to_string()
    } else {
        parts.join(", ")
    }
}

async fn wait_until_idle(
    read: &ReadClient,
    session_id: &SessionId,
    target: &str,
    json: bool,
) -> Result<(), ContractError> {
    let deadline = Instant::now() + IDLE_WAIT_MAX;
    let mut last_reason = String::new();
    loop {
        let status = match read.session_idle_status(session_id).await {
            Ok(v) => v,
            Err(_) => return Ok(()),
        };
        if status.get("trulyIdle").and_then(|v| v.as_bool()) == Some(true) {
            return Ok(());
        }
        // If the target session is already stopped/offline, restart revives it without waiting.
        if let Some(presence) = status.pointer("/inputs/presence").and_then(|v| v.as_str()) {
            if presence == "offline" {
                return Ok(());
            }
        }
        let reason = format_wait_reasons(&status);
        if reason != last_reason {
            if !json {
                eprintln!("waiting for {target} ({}) to become idle: {reason}", session_id.0);
            }
            last_reason = reason;
        }
        if Instant::now() >= deadline {
            return Err(ContractError {
                code: codes::CONFLICT,
                message: format!(
                    "timed out waiting for {target} ({}) to become idle ({last_reason}); rerun with --now to restart immediately",
                    session_id.0
                ),
            });
        }
        tokio::time::sleep(IDLE_WAIT_POLL).await;
    }
}

async fn restart_target(
    store: &StoreClient,
    read: &ReadClient,
    a: &RestartArgs,
    json: bool,
) -> Result<RestartCommandResponse, ContractError> {
    let session_id = read.resolve_switch_session(&a.target).await?;
    let self_restart = read
        .whoami()
        .await
        .ok()
        .is_some_and(|who| who.session_id == session_id);
    if self_restart && a.attach {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "cannot use --attach when an agent restarts itself".into(),
        });
    }
    if self_restart {
        let _: serde_json::Value = store
            .command(
                command_kinds::harness::RESTART,
                &RestartRequest {
                    session_id: session_id.clone(),
                    launch_config: None,
                    now: a.now,
                    detached: true,
                    caller_pid: Some(std::process::id()),
                },
            )
            .await?;
        return Ok(RestartCommandResponse {
            name: a.target.clone(),
            session_id,
            scheduled: true,
            now: a.now,
            headless: false,
            transport: None,
            attach_command: None,
        });
    }

    if !a.now {
        wait_until_idle(read, &session_id, &a.target, json).await?;
    }
    let resp: SwitchModeResponse = store
        .command(
            command_kinds::harness::RESTART,
            &RestartRequest {
                session_id: session_id.clone(),
                launch_config: None,
                now: a.now,
                detached: false,
                caller_pid: None,
            },
        )
        .await?;
    if resp.session_id != session_id {
        return Err(ContractError {
            code: codes::CONFLICT,
            message: format!(
                "restart of {} returned a different Nexus session {}; identity move was not authorized",
                session_id, resp.session_id
            ),
        });
    }
    Ok(RestartCommandResponse {
        name: resp.name,
        session_id: resp.session_id,
        scheduled: false,
        now: a.now,
        headless: resp.headless,
        transport: Some(resp.transport),
        attach_command: (!resp.attach_command.is_empty()).then_some(resp.attach_command),
    })
}

pub fn render_restart(resp: &RestartCommandResponse) -> String {
    if resp.scheduled {
        let mode = if resp.now { " immediately" } else { " once idle" };
        return format!(
            "restart scheduled for {} ({}){mode}; returning before this process stops",
            resp.name, resp.session_id.0
        );
    }
    let mode = if resp.headless { "headless" } else { "headed" };
    let transport = resp.transport.as_deref().unwrap_or("unknown");
    let mut line = format!(
        "restarted {} ({}) in {mode} ({transport}); identity, conversation, grants, and waiting messages kept",
        resp.name, resp.session_id.0
    );
    if let Some(cmd) = &resp.attach_command {
        line.push_str(&format!("\nattach with: {cmd}"));
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn format_wait_reasons_labels_turn_background_and_draft() {
        let status = json!({
            "reasons": ["active_turn", "live_subagent", "composer_draft_present"]
        });
        assert_eq!(
            format_wait_reasons(&status),
            "turn, background work, draft"
        );
        let dedup = json!({ "reasons": ["active_turn", "turn_busy"] });
        assert_eq!(format_wait_reasons(&dedup), "turn");
    }

    #[test]
    fn render_restart_formats_scheduled_and_completed() {
        let scheduled = RestartCommandResponse {
            name: "alice".into(),
            session_id: SessionId("s_alice".into()),
            scheduled: true,
            now: false,
            headless: false,
            transport: None,
            attach_command: None,
        };
        assert_eq!(
            render_restart(&scheduled),
            "restart scheduled for alice (s_alice) once idle; returning before this process stops"
        );

        let completed = RestartCommandResponse {
            name: "alice".into(),
            session_id: SessionId("s_alice".into()),
            scheduled: false,
            now: false,
            headless: false,
            transport: Some("pty".into()),
            attach_command: Some("nexus attach s_alice".into()),
        };
        let rendered = render_restart(&completed);
        assert!(rendered.contains("restarted alice (s_alice) in headed (pty)"));
        assert!(rendered.contains("grants, and waiting messages kept"));
        assert!(rendered.contains("attach with: nexus attach s_alice"));
    }
}

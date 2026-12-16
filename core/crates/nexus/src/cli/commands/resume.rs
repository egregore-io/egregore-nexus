//! `nexus resume <name|session-id>` — revive a stopped runtime (headed or headless ACP) while
//! preserving its stored transport, mode, and native resume id.

use std::process::ExitCode;

use clap::Args;
use nexus_contracts::{codes, ContractError, ReviveRequest, SessionId, SpawnResponse};
use nexus_store::command_kinds;
use serde::Serialize;

use crate::cli::read_client::ReadClient;
use crate::cli::render;
use crate::cli::store_client::StoreClient;

/// `nexus resume <name|session-id> [--headless | --headed]` — bring a stopped runtime back
/// (headed or headless ACP) while preserving its stored transport, mode, and native resume id,
/// without attaching; pass `--headless` or `--headed` to switch modes in place on the same
/// conversation.
#[derive(Args, Debug)]
pub struct ResumeArgs {
    /// Agent name or Nexus session id for the runtime to revive or switch.
    pub target: String,
    /// Switch to and resume in headless ACP mode on the same native conversation.
    #[arg(long, conflicts_with = "headed")]
    pub headless: bool,
    /// Switch to and resume in headed interactive PTY mode on the same native conversation.
    #[arg(long, conflicts_with = "headless")]
    pub headed: bool,
    /// Optional path to a JSON file containing a freshly resolved LaunchConfig v1 payload.
    #[arg(long = "launch-config-file", value_name = "path")]
    pub launch_config_file: Option<std::path::PathBuf>,
}

/// Result printed after a successful detached revive.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumeResponse {
    pub name: String,
    pub session_id: SessionId,
    pub attach_command: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub headless: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

/// Revive the target runtime through its stored native resume key while preserving its stored
/// transport and mode (leaving headed runtimes detached), or switch modes in place when
/// `--headless` or `--headed` is passed.
pub async fn resume(store: &StoreClient, read: &ReadClient, a: ResumeArgs, json: bool) -> ExitCode {
    if a.headless || a.headed {
        return render::finish_with(
            super::switch::switch_target(store, read, &a.target, a.headless).await,
            json,
            super::switch::render_switch,
        );
    }
    let launch_config = match a.launch_config_file.as_ref() {
        Some(path) => match super::lifecycle::read_launch_config_file(path) {
            Ok(cfg) => Some(cfg),
            Err(message) => {
                eprintln!("error: {message}");
                return ExitCode::from(2);
            }
        },
        None => None,
    };
    render::finish_with(
        resume_target(store, read, &a.target, launch_config).await,
        json,
        render_resume,
    )
}

async fn resume_target(
    store: &StoreClient,
    read: &ReadClient,
    target: &str,
    launch_config: Option<nexus_contracts::LaunchConfig>,
) -> Result<ResumeResponse, ContractError> {
    let plan = read.resume_revive_plan(target).await?;
    let headless = plan.spawn.headless;
    let backend = plan.spawn.backend.clone();
    let resp: SpawnResponse = store
        .command(
            command_kinds::harness::REVIVE,
            &ReviveRequest {
                session_id: plan.session_id.clone(),
                launch_config,
            },
        )
        .await?;
    if resp.session_id != plan.session_id {
        return Err(ContractError {
            code: codes::CONFLICT,
            message: format!("resume of {} returned a different Nexus session {}; identity move was not authorized", plan.session_id, resp.session_id),
        });
    }
    Ok(ResumeResponse {
        name: plan.name,
        attach_command: if headless {
            String::new()
        } else {
            format!("nexus attach {}", resp.session_id.0)
        },
        session_id: resp.session_id,
        headless,
        backend,
    })
}

pub fn render_resume(resp: &ResumeResponse) -> String {
    if resp.headless {
        let backend = resp.backend.as_deref().unwrap_or("acp");
        format!(
            "resumed {} as {} (headless {backend})",
            resp.name, resp.session_id.0
        )
    } else {
        format!(
            "resumed {} as {}; attach with: {}",
            resp.name, resp.session_id.0, resp.attach_command
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_response_prints_session_and_attach_command() {
        let resp = ResumeResponse {
            name: "hugo".to_string(),
            session_id: SessionId("s_resumed_hugo".to_string()),
            attach_command: "nexus attach s_resumed_hugo".to_string(),
            headless: false,
            backend: None,
        };

        assert_eq!(
            render_resume(&resp),
            "resumed hugo as s_resumed_hugo; attach with: nexus attach s_resumed_hugo"
        );
    }
}

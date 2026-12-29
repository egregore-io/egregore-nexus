//! `nexus resume <name|session-id>` — revive a stopped runtime (headed or headless ACP) while
//! preserving its stored transport, mode, and native resume id.

use std::io::{self, IsTerminal, Write};
use std::process::{ExitCode, Stdio};
use std::time::Duration;

use clap::Args;
use nexus_contracts::{codes, ContractError, ReviveRequest, SessionId, SpawnResponse};
use nexus_harness_core::HeldConversationConflict;
use nexus_store::command_kinds;
use serde::Serialize;
use tokio::io::AsyncReadExt;

use crate::cli::plugin_registry::has_enabled_accounts_provider;
use crate::cli::read_client::ReadClient;
use crate::cli::render;
use crate::cli::store_client::StoreClient;
use crate::daemon::account_launch::try_autolink_single_account;
use crate::harness_registry::{detect_held_conversation_in_output, harness_registry_by_id};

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
    /// Automatically stop another program holding the same conversation open, then retry resume.
    #[arg(long = "stop-conflicting")]
    pub stop_conflicting: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_linked_account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_conflicting_session: Option<String>,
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
        resume_target(
            store,
            read,
            &a.target,
            launch_config,
            a.stop_conflicting,
            json,
        )
        .await,
        json,
        render_resume,
    )
}

async fn stop_held_conversation(conflict: &HeldConversationConflict) -> Result<(), ContractError> {
    let mut cmd = tokio::process::Command::new(&conflict.stop_program);
    cmd.args(&conflict.stop_args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().map_err(|err| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!(
            "could not run `{}` to stop the other copy: {err}",
            conflict.stop_command_display()
        ),
    })?;
    let mut stderr = child.stderr.take();
    let mut err_buf = Vec::new();
    let wait_fut = async {
        if let Some(mut pipe) = stderr.take() {
            let mut limited = (&mut pipe).take(16 * 1024);
            if let Err(err) = limited.read_to_end(&mut err_buf).await {
                tracing::debug!(error = %err, "failed reading conflicting-copy stop stderr");
            }
        }
        child.wait().await
    };
    let status = match tokio::time::timeout(Duration::from_secs(15), wait_fut).await {
        Ok(Ok(status)) => status,
        Ok(Err(err)) => {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!(
                    "failed while running `{}`: {err}",
                    conflict.stop_command_display()
                ),
            });
        }
        Err(_) => {
            if let Err(kill_err) = child.kill().await {
                tracing::warn!(error = %kill_err, "failed to terminate timed-out stop command");
            }
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!(
                    "`{}` timed out after 15s while stopping the other copy",
                    conflict.stop_command_display()
                ),
            });
        }
    };
    if !status.success() {
        let detail = String::from_utf8_lossy(&err_buf).trim().to_string();
        return Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!(
                "`{}` failed ({status}){}",
                conflict.stop_command_display(),
                if detail.is_empty() {
                    String::new()
                } else {
                    format!(": {detail}")
                }
            ),
        });
    }
    Ok(())
}

fn confirm_stop_held_conversation(conflict: &HeldConversationConflict) -> bool {
    let cmd = conflict.stop_command_display();
    eprintln!("{}", conflict.summary);
    eprint!("Stop the other copy (`{cmd}`) and retry resume? [y/N]: ");
    if let Err(err) = io::stderr().flush() {
        tracing::debug!(error = %err, "failed to flush stderr prompt");
    }
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
        return false;
    }
    matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

async fn resume_target(
    store: &StoreClient,
    read: &ReadClient,
    target: &str,
    launch_config: Option<nexus_contracts::LaunchConfig>,
    stop_conflicting: bool,
    json: bool,
) -> Result<ResumeResponse, ContractError> {
    let plan = read.resume_revive_plan(target).await?;
    let headless = plan.spawn.headless;
    let backend = plan.spawn.backend.clone();
    let harness_str = plan.spawn.kind.as_str().to_string();

    // T-1520: when an accounts provider is enabled and the agent is unlinked, auto-link it
    // before reviving if there is exactly one active account for this harness, and tell the
    // operator clearly.
    let mut auto_linked_account: Option<String> = None;
    let nexus_home = read.nexus_home_path();
    if let Some(agent_id) = plan.agent_id.as_deref() {
        if has_enabled_accounts_provider(&nexus_home) {
            if matches!(
                read.has_account_binding(agent_id, &harness_str).await,
                Ok(false)
            ) {
                match try_autolink_single_account(None, &nexus_home, agent_id, &harness_str).await {
                    Ok(Some((acct, _))) => {
                        let label = format!("{} ({})", acct.label, acct.id);
                        if !json {
                            eprintln!(
                                "note: linked {} to {} account '{}' ({}) automatically",
                                plan.name, acct.harness, acct.label, acct.id
                            );
                        }
                        auto_linked_account = Some(label);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::warn!(
                            agent_id = agent_id,
                            harness = %harness_str,
                            error = %err,
                            "pre-resume single-account auto-link failed"
                        );
                    }
                }
            }
        }
    }

    let req = ReviveRequest {
        session_id: plan.session_id.clone(),
        launch_config,
    };
    let mut stopped_conflicting_session: Option<String> = None;
    let resp: SpawnResponse = match store.command(command_kinds::harness::REVIVE, &req).await {
        Ok(resp) => resp,
        Err(err) => {
            let conflict = harness_registry_by_id(&plan.spawn.kind)
                .detect_held_conversation(&err.message)
                .or_else(|| detect_held_conversation_in_output(&err.message));
            let Some(conflict) = conflict else {
                return Err(err);
            };
            let should_stop = stop_conflicting
                || (!json
                    && io::stdin().is_terminal()
                    && confirm_stop_held_conversation(&conflict));
            if !should_stop {
                return Err(ContractError {
                    code: codes::CONFLICT,
                    message: format!(
                        "{} Run `{}` to stop it and retry, or run `nexus resume {} --stop-conflicting`.",
                        conflict.summary,
                        conflict.stop_command_display(),
                        target
                    ),
                });
            }
            stop_held_conversation(&conflict).await?;
            if !json {
                eprintln!(
                    "stopped conflicting background copy ({}); retrying resume of {}...",
                    conflict.external_session_id, plan.name
                );
            }
            stopped_conflicting_session = Some(conflict.external_session_id);
            store.command(command_kinds::harness::REVIVE, &req).await?
        }
    };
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
        auto_linked_account,
        stopped_conflicting_session,
    })
}

pub fn render_resume(resp: &ResumeResponse) -> String {
    let mut lines = Vec::new();
    if let Some(acct) = &resp.auto_linked_account {
        lines.push(format!(
            "linked {} to account {} automatically",
            resp.name, acct
        ));
    }
    if let Some(ext_id) = &resp.stopped_conflicting_session {
        lines.push(format!("stopped conflicting background copy ({ext_id})"));
    }
    if resp.headless {
        let backend = resp.backend.as_deref().unwrap_or("acp");
        lines.push(format!(
            "resumed {} as {} (headless {backend})",
            resp.name, resp.session_id.0
        ));
    } else {
        lines.push(format!(
            "resumed {} as {}; attach with: {}",
            resp.name, resp.session_id.0, resp.attach_command
        ));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_response_prints_session_and_attach_command() {
        let resp = ResumeResponse {
            name: "harbor".to_string(),
            session_id: SessionId("s_resumed_harbor".to_string()),
            attach_command: "nexus attach s_resumed_harbor".to_string(),
            headless: false,
            backend: None,
            auto_linked_account: None,
            stopped_conflicting_session: None,
        };

        assert_eq!(
            render_resume(&resp),
            "resumed harbor as s_resumed_harbor; attach with: nexus attach s_resumed_harbor"
        );
    }

    #[test]
    fn resume_response_includes_autolink_and_conflict_notes() {
        let resp = ResumeResponse {
            name: "triage".to_string(),
            session_id: SessionId("s_resumed_triage".to_string()),
            attach_command: String::new(),
            headless: true,
            backend: Some("acp".to_string()),
            auto_linked_account: Some("work (acc_01)".to_string()),
            stopped_conflicting_session: Some("a7656123".to_string()),
        };

        let rendered = render_resume(&resp);
        assert!(rendered.contains("linked triage to account work (acc_01) automatically"));
        assert!(rendered.contains("stopped conflicting background copy (a7656123)"));
        assert!(rendered.contains("resumed triage as s_resumed_triage (headless acp)"));
    }
}

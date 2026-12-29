//! `nexus switch <name|agent-id|session-id> --headless|--headed` — switch a registered runtime
//! between headed (PTY) and headless (ACP) modes in place while preserving its exact agent
//! identity, canonical Nexus session id, and native conversation.

use std::process::ExitCode;

use clap::Args;
use nexus_contracts::{codes, ContractError, SwitchModeRequest, SwitchModeResponse};
use nexus_store::command_kinds;

use crate::cli::read_client::ReadClient;
use crate::cli::render;
use crate::cli::store_client::StoreClient;

/// `nexus switch <name|agent-id|session-id> (--headless | --headed)` — switch a runtime between
/// headed and headless modes while preserving its canonical identity and native conversation.
#[derive(Args, Debug)]
pub struct SwitchArgs {
    /// Agent name, stable agent id (`a_*`), or canonical Nexus session id (`s_*`).
    pub target: String,
    /// Switch the runtime to headless ACP mode.
    #[arg(long, conflicts_with = "headed", required_unless_present = "headed")]
    pub headless: bool,
    /// Switch the runtime to headed interactive PTY mode.
    #[arg(
        long,
        conflicts_with = "headless",
        required_unless_present = "headless"
    )]
    pub headed: bool,
}

/// Switch the target runtime between headed and headless modes in place.
pub async fn switch(store: &StoreClient, read: &ReadClient, a: SwitchArgs, json: bool) -> ExitCode {
    render::finish_with(
        switch_target(store, read, &a.target, a.headless).await,
        json,
        render_switch,
    )
}

pub async fn switch_target(
    store: &StoreClient,
    read: &ReadClient,
    target: &str,
    headless: bool,
) -> Result<SwitchModeResponse, ContractError> {
    let session_id = read.resolve_switch_session(target).await?;
    let resp: SwitchModeResponse = store
        .command(
            command_kinds::harness::SWITCH_MODE,
            &SwitchModeRequest {
                session_id: session_id.clone(),
                headless,
            },
        )
        .await?;
    if resp.session_id != session_id {
        return Err(ContractError {
            code: codes::CONFLICT,
            message: format!(
                "mode switch of {} returned a different Nexus session {}; identity move was not authorized",
                session_id, resp.session_id
            ),
        });
    }
    Ok(resp)
}

pub fn render_switch(resp: &SwitchModeResponse) -> String {
    let mode = if resp.headless { "headless" } else { "headed" };
    if !resp.switched {
        return format!(
            "{} ({}) is already live in {mode} ({}) mode",
            resp.name, resp.session_id.0, resp.transport
        );
    }
    if resp.headless {
        format!(
            "switched {} ({}) to headless ({}); conversation: {}",
            resp.name, resp.session_id.0, resp.transport, resp.native_session_id
        )
    } else {
        format!(
            "switched {} ({}) to headed ({}); attach with: {}",
            resp.name, resp.session_id.0, resp.transport, resp.attach_command
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{AgentId, SessionId};

    #[test]
    fn render_switch_formats_headed_headless_and_noop() {
        let to_headless = SwitchModeResponse {
            session_id: SessionId("s_alice".into()),
            agent_id: AgentId("a_alice".into()),
            name: "alice".into(),
            headless: true,
            transport: "acp".into(),
            native_session_id: "conv-123".into(),
            attach_command: String::new(),
            switched: true,
        };
        assert_eq!(
            render_switch(&to_headless),
            "switched alice (s_alice) to headless (acp); conversation: conv-123"
        );

        let to_headed = SwitchModeResponse {
            headless: false,
            transport: "pty".into(),
            attach_command: "nexus attach s_alice".into(),
            ..to_headless.clone()
        };
        assert_eq!(
            render_switch(&to_headed),
            "switched alice (s_alice) to headed (pty); attach with: nexus attach s_alice"
        );

        let noop = SwitchModeResponse {
            switched: false,
            ..to_headless
        };
        assert_eq!(
            render_switch(&noop),
            "alice (s_alice) is already live in headless (acp) mode"
        );
    }
}

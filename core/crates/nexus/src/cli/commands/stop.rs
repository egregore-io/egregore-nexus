//! `nexus stop <name|agent-id|session-id>` — operator-only counterpart to `nexus resume`.
//! Routes through the exact same `harness.stop` path as Lens/Gateway Stop and refuses agent
//! callers.

use std::process::ExitCode;

use clap::Args;
use nexus_contracts::{codes, ContractError, RemoveResponse, SessionId, StopRequest, Tier, Whoami};
use nexus_store::command_kinds;
use serde::Serialize;

use crate::cli::read_client::ReadClient;
use crate::cli::render;
use crate::cli::store_client::StoreClient;

const STOPPED_HISTORY_NOTE: &str =
    "Messages sent while stopped stay in the history and are not delivered on resume.";

/// `nexus stop <name|agent-id|session-id>` — stop an agent runtime through the same path as
/// `harness.stop` (operator only; agents are refused).
#[derive(Args, Debug)]
pub struct StopArgs {
    /// Agent name, stable agent id (`a_*`), or canonical Nexus session id (`s_*`).
    pub target: String,
}

/// Result printed after `nexus stop` finishes.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StopCommandResponse {
    pub name: String,
    pub session_id: SessionId,
    pub status: String,
    pub note: String,
}

/// Stop the target agent runtime (operator only).
pub async fn stop(store: &StoreClient, read: &ReadClient, a: StopArgs, json: bool) -> ExitCode {
    render::finish_with(stop_target(store, read, &a.target).await, json, render_stop)
}

fn ensure_operator_caller(who: &Whoami) -> Result<(), ContractError> {
    if who.agent_id.is_some()
        || who.session_id.0 != crate::local_operator::LOCAL_OPERATOR_SESSION_ID
        || who.tier != Tier::Admin
    {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "nexus stop is for the operator only; agents cannot stop agents".into(),
        });
    }
    Ok(())
}

pub async fn stop_target(
    store: &StoreClient,
    read: &ReadClient,
    target: &str,
) -> Result<StopCommandResponse, ContractError> {
    let who = read.whoami().await?;
    ensure_operator_caller(&who)?;
    let session_id = read.resolve_switch_session(target).await?;
    let resp: RemoveResponse = store
        .command(
            command_kinds::harness::STOP,
            &StopRequest {
                session_id: session_id.clone(),
            },
        )
        .await?;
    let name = resp
        .name
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| target.to_string());
    Ok(StopCommandResponse {
        name,
        session_id,
        status: resp.status,
        note: STOPPED_HISTORY_NOTE.to_string(),
    })
}

pub fn render_stop(resp: &StopCommandResponse) -> String {
    let headline = if resp.status == "stopped" {
        format!("stopped {} ({})", resp.name, resp.session_id.0)
    } else {
        format!("{} ({}): {}", resp.name, resp.session_id.0, resp.status)
    };
    format!(
        "{headline}\n{}\nResume with: nexus resume {}",
        resp.note, resp.name
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{AgentId, Presence};

    fn whoami(agent_id: Option<&str>, session_id: &str, tier: Tier) -> Whoami {
        Whoami {
            agent_id: agent_id.map(|id| AgentId(id.into())),
            name: Some("caller".into()),
            session_id: SessionId(session_id.into()),
            role: None,
            tier,
            project: "default".into(),
            presence: Presence::Online,
        }
    }

    #[test]
    fn ensure_operator_caller_admits_local_operator_and_refuses_agents() {
        let op = whoami(None, crate::local_operator::LOCAL_OPERATOR_SESSION_ID, Tier::Admin);
        assert!(ensure_operator_caller(&op).is_ok());

        let agent = whoami(Some("a_worker"), "s_worker", Tier::Agent);
        let err = ensure_operator_caller(&agent).unwrap_err();
        assert_eq!(err.code, codes::UNAUTHORIZED);
        assert!(err.message.contains("operator only"));

        let admin_agent = whoami(Some("a_admin"), "s_admin", Tier::Admin);
        let err = ensure_operator_caller(&admin_agent).unwrap_err();
        assert_eq!(err.code, codes::UNAUTHORIZED);

        let non_operator_tier = whoami(
            None,
            crate::local_operator::LOCAL_OPERATOR_SESSION_ID,
            Tier::Agent,
        );
        assert_eq!(
            ensure_operator_caller(&non_operator_tier).unwrap_err().code,
            codes::UNAUTHORIZED
        );

        let non_operator_session = whoami(None, "s_other", Tier::Admin);
        assert_eq!(
            ensure_operator_caller(&non_operator_session)
                .unwrap_err()
                .code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn render_stop_reports_action_history_note_and_resume_hint() {
        let resp = StopCommandResponse {
            name: "alice".into(),
            session_id: SessionId("s_alice".into()),
            status: "stopped".into(),
            note: STOPPED_HISTORY_NOTE.into(),
        };
        let rendered = render_stop(&resp);
        assert!(rendered.contains("stopped alice (s_alice)"));
        assert!(rendered.contains("stay in the history"));
        assert!(rendered.contains("not delivered on resume"));
        assert!(rendered.contains("nexus resume alice"));
    }
}

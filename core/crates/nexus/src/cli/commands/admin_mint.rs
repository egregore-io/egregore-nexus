//! `nexus admin mint status|show|chain|verify|lineage`: strictly read-only operator inspection
//! surface for the T-1917 session mint ledger.
//!
//! Security boundary:
//! - Every command here is strictly read-only and requires a local operator terminal (never an
//!   agent shell).
//! - Mutating overrides (`local.mint.force_head`) are **deliberately excluded** from the CLI:
//!   approvals and operator force-head overrides are Lens-click only.

use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Subcommand};
use nexus_contracts::{
    codes, ContractError, DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION,
};
use serde_json::{json, Value};

use crate::cli::render;

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct AdminMintArgs {
    #[command(subcommand)]
    pub cmd: MintCmd,
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum MintCmd {
    /// Show T-1917 enforce-switch state, operator session pubkey, and ledger counts.
    Status,
    /// Show and cryptographically verify a single session mint record.
    Show {
        /// Session ID (`s_*`) by default, or mint ID (`mint_*`) when `--mint-id` is set.
        id: String,
        /// Treat `id` as a `mintId` instead of a `sessionId`.
        #[arg(long = "mint-id")]
        by_mint_id: bool,
    },
    /// Show an identity's attested mint key, current head, and ordered mint chain.
    Chain {
        /// Durable agent ID (`a_*`).
        agent_id: String,
        /// Maximum number of mint records to return.
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },
    /// Cryptographically verify an identity's mint chain, attestation, and head pointer.
    Verify {
        /// Durable agent ID (`a_*`).
        agent_id: String,
    },
    /// Walk and verify an identity's fork-provenance lineage back to its root ancestor.
    Lineage {
        /// Durable agent ID (`a_*`).
        agent_id: String,
    },
}

/// Map a read-only CLI command to its `(method, params)` pair on local daemon IPC.
pub fn method_and_params(cmd: &MintCmd) -> (&'static str, Value) {
    match cmd {
        MintCmd::Status => ("local.mint.status", Value::Null),
        MintCmd::Show { id, by_mint_id } => {
            if *by_mint_id {
                ("local.mint.show", json!({ "mintId": id }))
            } else {
                ("local.mint.show", json!({ "sessionId": id }))
            }
        }
        MintCmd::Chain { agent_id, limit } => (
            "local.mint.chain",
            json!({ "agentId": agent_id, "limit": limit }),
        ),
        MintCmd::Verify { agent_id } => ("local.mint.verify", json!({ "agentId": agent_id })),
        MintCmd::Lineage { agent_id } => ("local.mint.lineage", json!({ "agentId": agent_id })),
    }
}

fn refuse(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::UNAUTHORIZED,
        message: message.into(),
    }
}

/// Operator-only guard matching `nexus admin scripts`.
pub fn require_operator_shell() -> Result<(), ContractError> {
    match crate::cli::ambient::identity_from_env_result() {
        Ok(None) => {}
        Ok(Some(_)) => {
            return Err(refuse(
                "nexus admin mint is operator-only; run it from your own terminal, not an agent session",
            ))
        }
        Err(error) => return Err(error),
    }
    crate::operator_provenance::check_current_process_operator_eligibility()
        .map_err(|denial| refuse(denial.message()))
}

async fn call_mint_method(
    home: &Path,
    method: &str,
    params: Value,
) -> Result<Value, ContractError> {
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("mint-{}", uuid::Uuid::new_v4()),
            caller: Some(crate::local_operator::local_operator_ipc_caller("default")),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
        Duration::from_secs(10),
    )
    .await
    .map_err(|error| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("daemon unavailable: {error}"),
    })?;
    if let Some(error) = response.error {
        return Err(ContractError {
            code: error.code,
            message: error.message,
        });
    }
    Ok(response.result.unwrap_or(Value::Null))
}

#[doc(hidden)]
pub async fn execute_as_operator(home: &Path, cmd: &MintCmd) -> Result<Value, ContractError> {
    let (method, params) = method_and_params(cmd);
    call_mint_method(home, method, params).await
}

pub async fn execute(home: &Path, cmd: &MintCmd) -> Result<Value, ContractError> {
    require_operator_shell()?;
    execute_as_operator(home, cmd).await
}

fn text(value: &Value, key: &str) -> String {
    match value.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => "-".into(),
        Some(other) => other.to_string(),
    }
}

pub fn render(cmd: &MintCmd, value: &Value) -> String {
    match cmd {
        MintCmd::Status => {
            let summary = value.get("summary").unwrap_or(&Value::Null);
            format!(
                "switches: mint={} succession={} fork_isolation={}\noperator_pubkey: {}\nkeys={} mints={} heads={} retired={} forks={} unminted_wraps={} operator_forces={}",
                text(value, "enforceSessionMint"),
                text(value, "enforceSessionSuccession"),
                text(value, "enforceForkIsolation"),
                text(value, "operatorSessionPubkey"),
                text(summary, "identityKeyCount"),
                text(summary, "sessionMintCount"),
                text(summary, "activeHeadCount"),
                text(summary, "retiredMintCount"),
                text(summary, "forkMintCount"),
                text(summary, "unmintedWrapCount"),
                text(summary, "operatorForceCount"),
            )
        }
        MintCmd::Show { .. } => {
            let mint = value.get("mint").unwrap_or(&Value::Null);
            let ver = value.get("verification").unwrap_or(&Value::Null);
            format!(
                "mint={} session={} agent={} harness={} reason={} valid={}",
                text(mint, "mintId"),
                text(mint, "sessionId"),
                text(mint, "agentId"),
                text(mint, "harness"),
                text(mint, "reason"),
                text(ver, "valid"),
            )
        }
        MintCmd::Chain { .. } => {
            let count = value
                .get("mints")
                .and_then(Value::as_array)
                .map(|a| a.len())
                .unwrap_or(0);
            let head_sid = value
                .get("head")
                .and_then(|h| h.get("headSessionId"))
                .and_then(Value::as_str)
                .unwrap_or("-");
            format!(
                "agent={} head_session={} mints={count}",
                text(value, "agentId"),
                head_sid,
            )
        }
        MintCmd::Verify { .. } => {
            let errors = value
                .get("errors")
                .and_then(Value::as_array)
                .map(|a| a.len())
                .unwrap_or(0);
            format!(
                "agent={} valid={} mints={} errors={errors}",
                text(value, "agentId"),
                text(value, "valid"),
                text(value, "mintCount"),
            )
        }
        MintCmd::Lineage { .. } => {
            let depth = value
                .get("nodes")
                .and_then(Value::as_array)
                .map(|a| a.len())
                .unwrap_or(0);
            format!(
                "agent={} all_chains_valid={} depth={} cycle={} truncated={}",
                text(value, "agentId"),
                text(value, "allChainsValid"),
                depth,
                text(value, "cycleDetected"),
                text(value, "truncated"),
            )
        }
    }
}

pub async fn run_args(args: AdminMintArgs, json: bool) -> ExitCode {
    let home = crate::daemon::lifecycle::nexus_home();
    let result = execute(&home, &args.cmd).await;
    render::finish_with(result, json, |value| render(&args.cmd, value))
}

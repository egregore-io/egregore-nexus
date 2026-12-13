//! `nexus admin scripts list|show|revoke|restore`: operator control over the SDK system
//! identities of your scripts (Owner 12-10: script management lives under `nexus admin scripts`).
//!
//! A thin expression of the slice-1 daemon IPC methods (`local.system.*`); the Gateway routes
//! under `/api/v1/system-identities` call the very same methods. `ensure` belongs to the SDK and
//! is deliberately not exposed here.

use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Subcommand};
use nexus_contracts::{
    codes, ContractError, DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION,
};
use serde_json::{json, Value};

use crate::cli::render;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ScriptsCmd {
    /// List the system identities you own.
    List,
    /// Show one system identity with its recent activity.
    Show(ScriptNameArgs),
    /// Revoke a system identity's credentials (its script stops being able to act).
    Revoke(ScriptNameArgs),
    /// Restore a revoked system identity (its script re-registers on next run).
    Restore(ScriptNameArgs),
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ScriptNameArgs {
    /// System identity name.
    pub name: String,
}

/// The daemon IPC method and params a command maps to.
pub fn method_and_params(cmd: &ScriptsCmd) -> (&'static str, Value) {
    match cmd {
        ScriptsCmd::List => ("local.system.list", Value::Null),
        ScriptsCmd::Show(a) => ("local.system.show", json!({"name": a.name})),
        ScriptsCmd::Revoke(a) => ("local.system.revoke", json!({"name": a.name})),
        ScriptsCmd::Restore(a) => ("local.system.restore", json!({"name": a.name})),
    }
}

fn refuse(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::UNAUTHORIZED,
        message: message.into(),
    }
}

/// System identities are controlled by the local operator only: an agent shell (full or partial
/// Nexus identity, or an agent-harness marker) and any process that is not an eligible operator
/// terminal are refused before any daemon call.
pub fn require_operator_shell() -> Result<(), ContractError> {
    match crate::cli::ambient::identity_from_env_result() {
        Ok(None) => {}
        Ok(Some(_)) => {
            return Err(refuse(
                "nexus admin scripts is operator-only; run it from your own terminal, not an agent session",
            ))
        }
        Err(error) => return Err(error),
    }
    crate::operator_provenance::check_current_process_operator_eligibility()
        .map_err(|denial| refuse(denial.message()))
}

/// Call the daemon as the local operator without re-checking the shell (the daemon still
/// verifies the caller). Public for tests; the CLI path is [`execute`].
#[doc(hidden)]
pub async fn execute_as_operator(home: &Path, cmd: &ScriptsCmd) -> Result<Value, ContractError> {
    let (method, params) = method_and_params(cmd);
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("system-{}", uuid::Uuid::new_v4()),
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

/// Operator-gated daemon call.
pub async fn execute(home: &Path, cmd: &ScriptsCmd) -> Result<Value, ContractError> {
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

/// Epoch milliseconds as `YYYY-MM-DD HH:MM:SS UTC` (civil-from-days, no calendar dependency).
fn format_utc(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

fn when(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_i64)
        .map(format_utc)
        .unwrap_or_else(|| "-".into())
}

/// Concise human rendering of a daemon result (`--json` prints the raw result instead).
pub fn render(cmd: &ScriptsCmd, value: &Value) -> String {
    match cmd {
        ScriptsCmd::List => {
            let rows = value.as_array().cloned().unwrap_or_default();
            if rows.is_empty() {
                return "no system identities".into();
            }
            let width = rows
                .iter()
                .map(|row| text(row, "name").chars().count())
                .max()
                .unwrap_or(4)
                .max(4);
            let mut out = format!("{:<width$}  {:<8}  {:<24}  SCRIPT", "NAME", "STATE", "LAST SEEN");
            for row in &rows {
                let script = row
                    .get("fingerprint")
                    .map(|f| text(f, "path"))
                    .unwrap_or_else(|| "-".into());
                out.push_str(&format!(
                    "\n{:<width$}  {:<8}  {:<24}  {}",
                    text(row, "name"),
                    text(row, "state"),
                    when(row, "lastSeenAt"),
                    script
                ));
            }
            out
        }
        ScriptsCmd::Show(_) => {
            let fingerprint = value.get("fingerprint").cloned().unwrap_or(Value::Null);
            let mut out = format!(
                "{}  [{}]\nowner:     {}\nscript:    {}\nsha256:    {}\ncreated:   {}\nlast seen: {}",
                text(value, "name"),
                text(value, "state"),
                text(value, "owner"),
                text(&fingerprint, "path"),
                text(&fingerprint, "sha256"),
                when(value, "createdAt"),
                when(value, "lastSeenAt"),
            );
            let activity = value
                .get("activity")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if !activity.is_empty() {
                out.push_str("\nactivity:");
                for entry in &activity {
                    out.push_str(&format!("\n  {}  {}", when(entry, "at"), text(entry, "event")));
                }
            }
            out
        }
        ScriptsCmd::Revoke(_) => {
            let count = value
                .get("revokedCredentials")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            format!(
                "{} is now {} ({} credential(s) revoked)",
                text(value, "name"),
                text(value, "state"),
                count
            )
        }
        ScriptsCmd::Restore(_) => format!(
            "{} is now {}",
            text(value, "name"),
            text(value, "state")
        ),
    }
}

pub async fn run(cmd: ScriptsCmd, json: bool) -> ExitCode {
    let home = crate::daemon::lifecycle::nexus_home();
    let result = execute(&home, &cmd).await;
    render::finish_with(result, json, |value| render(&cmd, value))
}

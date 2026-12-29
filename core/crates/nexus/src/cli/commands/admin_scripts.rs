//! `nexus admin scripts list|show|revoke|restore`: operator control over the SDK system
//! identities of your scripts (script management lives under `nexus admin scripts`).
//!
//! A thin expression of the slice-1 daemon IPC methods (`local.system.*`); the Gateway routes
//! under `/api/v1/system-identities` call the very same methods. `ensure` belongs to the SDK and
//! is deliberately not exposed here.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Subcommand};
use nexus_contracts::{
    codes, ContractError, DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION,
};
use serde_json::{json, Value};

use crate::cli::render;

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct AdminScriptsArgs {
    /// Register one or more existing scripts (path + content hash) as system identities (T-1225).
    /// Shorthand equivalent of `nexus admin scripts register <paths...>`.
    #[arg(long = "register", num_args = 1.., value_name = "PATH")]
    pub register: Vec<PathBuf>,
    /// Optional friendly system identity name when registering a single script with `--register`.
    #[arg(long = "name")]
    pub name: Option<String>,
    #[command(subcommand)]
    pub cmd: Option<ScriptsCmd>,
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ScriptsCmd {
    /// List the system identities you own.
    List,
    /// Show one system identity with its recent activity.
    Show(ScriptNameArgs),
    /// Register one or more existing scripts (path + content hash) as system identities.
    Register(ScriptRegisterArgs),
    /// Refresh an installed program's registered hash (or stage a pending next-release hash).
    Refresh(ScriptRefreshArgs),
    /// Revoke a system identity's credentials (its script stops being able to act).
    Revoke(ScriptNameArgs),
    /// Restore a revoked system identity (its script re-registers on next run).
    Restore(ScriptNameArgs),
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ScriptRegisterArgs {
    /// Optional friendly system identity name (valid when registering a single script).
    #[arg(long)]
    pub name: Option<String>,
    /// Optional systemd user unit name bound to this program.
    #[arg(long)]
    pub unit: Option<String>,
    /// Optional parent program name when registering a hosted child identity on the same unit.
    #[arg(long)]
    pub parent: Option<String>,
    /// One or more script paths to register.
    #[arg(required = true, num_args = 1..)]
    pub paths: Vec<PathBuf>,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ScriptRefreshArgs {
    /// Registered system identity name to refresh.
    pub name: String,
    /// Path to the active or next-release program entrypoint.
    #[arg(long)]
    pub path: PathBuf,
    /// Stage as a pending next-release hash instead of immediately replacing the active hash.
    #[arg(long = "pending-sha256")]
    pub pending_sha256: Option<String>,
    /// Optional switch-window TTL in milliseconds for `--pending-sha256` (default 300000).
    #[arg(long = "ttl-ms")]
    pub ttl_ms: Option<i64>,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ScriptNameArgs {
    /// System identity name.
    pub name: String,
}

/// The daemon IPC method and params a single-call command maps to.
pub fn method_and_params(cmd: &ScriptsCmd) -> (&'static str, Value) {
    match cmd {
        ScriptsCmd::List => ("local.system.list", Value::Null),
        ScriptsCmd::Show(a) => ("local.system.show", json!({"name": a.name})),
        ScriptsCmd::Register(_) => ("local.system.register", Value::Null),
        ScriptsCmd::Refresh(_) => ("local.system.refresh", Value::Null),
        ScriptsCmd::Revoke(a) => ("local.system.revoke", json!({"name": a.name})),
        ScriptsCmd::Restore(a) => ("local.system.restore", json!({"name": a.name})),
    }
}

fn build_register_params(
    path: &Path,
    name: Option<&str>,
    unit: Option<&str>,
    parent: Option<&str>,
) -> Result<Value, ContractError> {
    let canonical = std::fs::canonicalize(path).map_err(|error| ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("cannot resolve script path {}: {error}", path.display()),
    })?;
    let sha256 = crate::operator_provenance::compute_file_sha256(&canonical).ok_or_else(|| {
        ContractError {
            code: codes::INVALID_PARAMS,
            message: format!(
                "script path {} is not a readable regular file (max 16 MiB)",
                canonical.display()
            ),
        }
    })?;
    let mut params = json!({
        "fingerprint": {
            "path": canonical.to_string_lossy(),
            "sha256": sha256,
        }
    });
    if let Some(n) = name.map(str::trim).filter(|s| !s.is_empty()) {
        params["name"] = Value::String(n.to_string());
    }
    if let Some(u) = unit.map(str::trim).filter(|s| !s.is_empty()) {
        params["systemdUnit"] = Value::String(u.to_string());
    }
    if let Some(p) = parent.map(str::trim).filter(|s| !s.is_empty()) {
        params["parentName"] = Value::String(p.to_string());
    }
    Ok(params)
}

fn build_refresh_params(args: &ScriptRefreshArgs) -> Result<Value, ContractError> {
    let canonical = std::fs::canonicalize(&args.path).map_err(|error| ContractError {
        code: codes::INVALID_PARAMS,
        message: format!(
            "cannot resolve script path {}: {error}",
            args.path.display()
        ),
    })?;
    let mut params = json!({ "name": args.name });
    if let Some(pending_sha) = args
        .pending_sha256
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        params["pendingFingerprint"] = json!({
            "path": canonical.to_string_lossy(),
            "sha256": pending_sha.to_ascii_lowercase(),
        });
        if let Some(ttl_ms) = args.ttl_ms {
            params["ttlMs"] = json!(ttl_ms);
        }
    } else {
        let sha256 =
            crate::operator_provenance::compute_file_sha256(&canonical).ok_or_else(|| {
                ContractError {
                    code: codes::INVALID_PARAMS,
                    message: format!(
                        "script path {} is not a readable regular file (max 16 MiB)",
                        canonical.display()
                    ),
                }
            })?;
        params["fingerprint"] = json!({
            "path": canonical.to_string_lossy(),
            "sha256": sha256,
        });
    }
    Ok(params)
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

async fn call_system_method(
    home: &Path,
    method: &str,
    params: Value,
) -> Result<Value, ContractError> {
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

/// Call the daemon as the local operator without re-checking the shell (the daemon still
/// verifies the caller). Public for tests; the CLI path is [`execute`].
#[doc(hidden)]
pub async fn execute_as_operator(home: &Path, cmd: &ScriptsCmd) -> Result<Value, ContractError> {
    if let ScriptsCmd::Register(args) = cmd {
        if args.paths.is_empty() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "at least one script path is required".into(),
            });
        }
        if args.name.is_some() && args.paths.len() > 1 {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "--name can only be used when registering a single script".into(),
            });
        }
        let mut results = Vec::with_capacity(args.paths.len());
        for path in &args.paths {
            let params = build_register_params(
                path,
                args.name.as_deref(),
                args.unit.as_deref(),
                args.parent.as_deref(),
            )?;
            results.push(call_system_method(home, "local.system.register", params).await?);
        }
        return Ok(if results.len() == 1 {
            results.into_iter().next().unwrap_or(Value::Null)
        } else {
            Value::Array(results)
        });
    }
    if let ScriptsCmd::Refresh(args) = cmd {
        let params = build_refresh_params(args)?;
        return call_system_method(home, "local.system.refresh", params).await;
    }
    let (method, params) = method_and_params(cmd);
    call_system_method(home, method, params).await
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
            let mut out = format!(
                "{:<width$}  {:<8}  {:<24}  SCRIPT",
                "NAME", "STATE", "LAST SEEN"
            );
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
                "{}  [{}{}{}]\nowner:     {}\nscript:    {}\nsha256:    {}\ncreated:   {}\nlast seen: {}",
                text(value, "name"),
                text(value, "state"),
                if value.get("registrationMode").and_then(Value::as_str) == Some("auto") {
                    ", auto"
                } else {
                    ""
                },
                if value.get("contentChanged").and_then(Value::as_bool) == Some(true) {
                    ", content changed"
                } else {
                    ""
                },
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
                    out.push_str(&format!(
                        "\n  {}  {}",
                        when(entry, "at"),
                        text(entry, "event")
                    ));
                }
            }
            out
        }
        ScriptsCmd::Register(_) => {
            let items: Vec<&Value> = match value {
                Value::Array(arr) => arr.iter().collect(),
                single => vec![single],
            };
            items
                .into_iter()
                .map(|row| {
                    let fp = row.get("fingerprint").cloned().unwrap_or(Value::Null);
                    format!(
                        "registered {} ({} sha256={})",
                        text(row, "name"),
                        text(&fp, "path"),
                        text(&fp, "sha256"),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        ScriptsCmd::Refresh(_) => {
            let fp = value.get("fingerprint").cloned().unwrap_or(Value::Null);
            let pending = value
                .get("pendingFingerprint")
                .cloned()
                .unwrap_or(Value::Null);
            if pending.is_object() {
                format!(
                    "staged pending hash for {} ({} sha256={})",
                    text(value, "name"),
                    text(&pending, "path"),
                    text(&pending, "sha256"),
                )
            } else {
                format!(
                    "refreshed {} ({} sha256={})",
                    text(value, "name"),
                    text(&fp, "path"),
                    text(&fp, "sha256"),
                )
            }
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
        ScriptsCmd::Restore(_) => {
            format!("{} is now {}", text(value, "name"), text(value, "state"))
        }
    }
}

pub fn resolve_admin_scripts_cmd(args: AdminScriptsArgs) -> Result<ScriptsCmd, ContractError> {
    if !args.register.is_empty() {
        if args.cmd.is_some() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "cannot combine --register with a scripts subcommand".into(),
            });
        }
        return Ok(ScriptsCmd::Register(ScriptRegisterArgs {
            name: args.name,
            unit: None,
            parent: None,
            paths: args.register,
        }));
    }
    args.cmd.ok_or_else(|| ContractError {
        code: codes::INVALID_PARAMS,
        message: "specify a scripts subcommand (list|show|register|refresh|revoke|restore) or --register <path>...".into(),
    })
}

pub async fn run_args(args: AdminScriptsArgs, json: bool) -> ExitCode {
    match resolve_admin_scripts_cmd(args) {
        Ok(cmd) => run(cmd, json).await,
        Err(err) => render::finish_with::<Value>(Err(err), json, |_| String::new()),
    }
}

pub async fn run(cmd: ScriptsCmd, json: bool) -> ExitCode {
    let home = crate::daemon::lifecycle::nexus_home();
    let result = execute(&home, &cmd).await;
    render::finish_with(result, json, |value| render(&cmd, value))
}

/// Read-only `nexus admin identity-audit [--limit N]` (T-1241 Slice 3).
/// Operator-only: refuses agent shells before any daemon IPC call and never mutates policy.
pub async fn run_identity_audit(limit: usize, json: bool) -> ExitCode {
    let home = crate::daemon::lifecycle::nexus_home();
    let result = execute_identity_audit(&home, limit).await;
    render::finish_with(result, json, render_identity_audit)
}

pub async fn run_catalog_refresh(harness: String, account: Option<String>, json: bool) -> ExitCode {
    let home = crate::daemon::lifecycle::nexus_home();
    let result = execute_catalog_refresh(&home, &harness, account.as_deref()).await;
    render::finish_with(result, json, |value| {
        format!(
            "refreshed {} catalog (version={}, account={}, options={})",
            value["harness"].as_str().unwrap_or("claude"),
            value["claudeVersion"].as_str().unwrap_or("unknown"),
            value["accountKey"].as_str().unwrap_or("host"),
            value["optionCount"].as_u64().unwrap_or(0),
        )
    })
}

pub async fn execute_catalog_refresh(
    home: &Path,
    harness: &str,
    account: Option<&str>,
) -> Result<Value, ContractError> {
    require_operator_shell()?;
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("catalog-refresh-{}", uuid::Uuid::new_v4()),
            caller: Some(crate::local_operator::local_operator_ipc_caller("default")),
            call: DaemonIpcCall::Query {
                method: "admin.catalog.refresh".into(),
                params: json!({
                    "harness": harness,
                    "account": account,
                }),
            },
        },
        Duration::from_secs(20),
    )
    .await
    .map_err(|err| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("daemon IPC failed: {err}"),
    })?;
    if let Some(err) = response.error {
        return Err(ContractError {
            code: err.code,
            message: err.message,
        });
    }
    Ok(response.result.unwrap_or(Value::Null))
}

pub async fn execute_identity_audit(home: &Path, limit: usize) -> Result<Value, ContractError> {
    require_operator_shell()?;
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("identity-audit-{}", uuid::Uuid::new_v4()),
            caller: Some(crate::local_operator::local_operator_ipc_caller("default")),
            call: DaemonIpcCall::Query {
                method: "local.auth.identity_audit".into(),
                params: json!({ "limit": limit }),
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
    response.result.ok_or_else(|| ContractError {
        code: codes::INTERNAL_ERROR,
        message: "daemon returned empty local.auth.identity_audit payload".into(),
    })
}

fn render_identity_audit(value: &Value) -> String {
    let policy = value.get("policy").unwrap_or(&Value::Null);
    let counts = value.get("counts").unwrap_or(&Value::Null);
    let active_keys = value
        .get("activeSessionKeys")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let tracked_roots = value
        .get("trackedRootProcesses")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let flag = |key: &str| {
        if policy.get(key).and_then(Value::as_bool).unwrap_or(false) {
            "ON"
        } else {
            "off (log-only)"
        }
    };
    let count = |key: &str| counts.get(key).and_then(Value::as_u64).unwrap_or(0);
    let mut out = format!(
        "Process Identity Policy:\n  enforceProcessAncestry: {}\n  enforceSessionKeyProof: {}\n  enforceOperatorTty:     {}\n  enforceProvenanceKind:  {}\n  enforceSessionMint:     {}\n  enforceSessionSuccession: {}\nActive session keys: {}  Tracked root processes: {}\nAudit counts: would_deny={}  denied={}  mint_would_deny={}  mint_denied={}  mint_warnings={}  provenance_would_change={}  provenance_enforced={}",
        flag("enforceProcessAncestry"),
        flag("enforceSessionKeyProof"),
        flag("enforceOperatorTty"),
        flag("enforceProvenanceKind"),
        flag("enforceSessionMint"),
        flag("enforceSessionSuccession"),
        active_keys,
        tracked_roots,
        count("wouldDeny"),
        count("denied"),
        count("mintWouldDeny"),
        count("mintDenied"),
        count("mintWarnings"),
        count("provenanceWouldChange"),
        count("provenanceEnforced"),
    );
    if let Some(owner) = value.get("ownerKeyState") {
        let state = text(owner, "state");
        let extra = owner
            .get("reason")
            .or_else(|| owner.get("storage"))
            .and_then(Value::as_str);
        if let Some(x) = extra {
            out.push_str(&format!("\nOwner key: {state} ({x})"));
        } else {
            out.push_str(&format!("\nOwner key: {state}"));
        }
    }
    if let Some(pending) = value.get("pendingSignatures").and_then(Value::as_u64) {
        out.push_str(&format!("\nPending signatures: {pending}"));
    }
    if let Some(services) = value.get("registeredServices").and_then(Value::as_array) {
        if !services.is_empty() {
            out.push_str(&format!("\nRegistered services ({}):", services.len()));
            for svc in services {
                let name = text(svc, "name");
                let unit = svc
                    .get("systemdUnit")
                    .and_then(Value::as_str)
                    .unwrap_or("-");
                let mode = text(svc, "registrationMode");
                let changed = if svc
                    .get("contentChanged")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    " [CHANGED]"
                } else {
                    ""
                };
                let minted = if svc
                    .get("hasSignedMint")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    "minted"
                } else {
                    "unminted"
                };
                out.push_str(&format!("\n  - {name} ({unit}, {mode}, {minted}){changed}"));
            }
        }
    }
    if let Some(retained) = value.get("retainedSeedFiles").and_then(Value::as_u64) {
        if retained > 0 {
            out.push_str(&format!(
                "\nRetained seed files (for downgrade rollback until enforcement is on): {retained}"
            ));
        }
    }
    if let Some(storage) = value.get("signingKeyStorage") {
        let mode = text(storage, "mode");
        let reason = storage.get("reason").and_then(Value::as_str);
        if let Some(r) = reason {
            out.push_str(&format!("\nSigning key storage: {mode} ({r})"));
        } else {
            out.push_str(&format!("\nSigning key storage: {mode}"));
        }
    }
    for (label, field) in [
        ("Would deny by reason", "wouldDenyByReason"),
        ("Mint would deny by reason", "mintWouldDenyByReason"),
        ("Mint warnings by reason", "mintWarningReasons"),
    ] {
        if let Some(map) = counts.get(field).and_then(Value::as_object) {
            if !map.is_empty() {
                let mut pairs: Vec<String> = map
                    .iter()
                    .map(|(k, v)| format!("{k}={}", v.as_u64().unwrap_or(0)))
                    .collect();
                pairs.sort();
                out.push_str(&format!("\n{label}: {}", pairs.join(", ")));
            }
        }
    }
    let events = value
        .get("events")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if events.is_empty() {
        out.push_str("\nRecent events: none");
    } else {
        out.push_str(&format!("\nRecent events ({}):", events.len()));
        for ev in &events {
            let kind = text(ev, "eventKind");
            let gap = text(ev, "gap");
            let reason = text(ev, "reason");
            let method = text(ev, "method");
            let verified = text(ev, "verifiedKind");
            let unit = ev
                .get("peer")
                .and_then(|p| p.get("systemdUnit"))
                .and_then(Value::as_str)
                .unwrap_or("-");
            out.push_str(&format!(
                "\n  [{kind}] gap={gap} reason={reason} verified={verified} unit={unit} method={method}"
            ));
        }
    }
    out
}

//! Owner-device pairing and lifecycle commands (`nexus device ...`).
//!
//! Talks exclusively to the local loopback Gateway via [`GatewayReadClient`] as the local
//! operator (direct loopback without `x-nexus-local-ipc-token`, matching
//! `isLocalLinkAdminRequest` for `/api/v1/devices*`).

use std::collections::BTreeSet;
use std::path::Path;
use std::process::ExitCode;

use clap::{Args, Subcommand};
use hyper::StatusCode;
use nexus_common::resolve_nexus_home;
use serde_json::{json, Value};

use crate::cli::gateway_read_client::{encode_component, GatewayHttpError, GatewayReadClient};
use crate::cli::qr::QrCode;

const MIN_PAIR_TTL_SECS: u64 = 30;
const MAX_PAIR_TTL_SECS: u64 = 1_800;
const MIN_OPERATE_TTL_HOURS: u64 = 1;
const MAX_OPERATE_TTL_HOURS: u64 = 24;
const ALLOWED_DEVICE_SCOPES: [&str; 3] = ["read", "message", "operate"];
const ALLOWED_OPERATE_ACTIONS: [&str; 3] = ["stop", "resume", "launch"];

/// Manage paired owner devices for remote Nexus access.
#[derive(Subcommand, Debug)]
pub enum DeviceCmd {
    /// Issue a one-time pairing code and render a terminal QR code.
    Pair(DevicePairArgs),
    /// List paired owner devices and pending enrollments.
    List,
    /// Approve a claimed device enrollment (defaults strictly to `read` scope).
    Approve {
        enrollment_id: String,
        /// Confirmation code displayed by the device (e.g. `123-456`).
        #[arg(long)]
        code: String,
    },
    /// Refuse a pending device enrollment.
    Refuse {
        enrollment_id: String,
        /// Optional refusal reason recorded in the access audit log.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Update capability scopes and optional resource grants for an active paired device.
    Grants {
        device_id: String,
        /// Comma-separated scopes (allowed: read,message,operate).
        #[arg(long)]
        scopes: String,
        /// Comma-separated allowed agent IDs.
        #[arg(long)]
        agents: Option<String>,
        /// Comma-separated allowed thread IDs.
        #[arg(long)]
        threads: Option<String>,
        /// Comma-separated allowed operate actions (allowed: stop,resume,launch).
        #[arg(long = "operate-actions")]
        operate_actions: Option<String>,
        /// Comma-separated explicitly denied agent IDs (deny always wins over allow).
        #[arg(long = "deny-agents")]
        deny_agents: Option<String>,
        /// Comma-separated explicitly denied thread IDs (deny always wins over allow).
        #[arg(long = "deny-threads")]
        deny_threads: Option<String>,
        /// Bounded TTL in hours (1..24) when granting `operate` scope.
        #[arg(long = "operate-ttl-hours")]
        operate_ttl_hours: Option<u64>,
    },
    /// Immediately revoke a paired device and close its active sessions.
    Revoke {
        device_id: String,
        /// Optional revocation reason recorded in the access audit log.
        #[arg(long)]
        reason: Option<String>,
    },
}

#[derive(Args, Debug)]
pub struct DevicePairArgs {
    /// Optional local display label hint for this pairing session (1..80 chars).
    #[arg(long)]
    pub label: Option<String>,
    /// Pairing TTL in seconds (30..1800, default 600).
    #[arg(long = "ttl-seconds")]
    pub ttl_seconds: Option<u64>,
    /// Suppress terminal QR code output and print text details only.
    #[arg(long = "no-qr")]
    pub no_qr: bool,
}

#[derive(Debug, Clone)]
pub(crate) enum LocalAdminCliError {
    Usage(String),
    Http(GatewayHttpError),
    Render(String),
}

impl LocalAdminCliError {
    pub(crate) fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage(_) => ExitCode::from(1),
            Self::Http(_) | Self::Render(_) => ExitCode::from(2),
        }
    }

    pub(crate) fn format_message(&self) -> String {
        match self {
            Self::Usage(msg) | Self::Render(msg) => msg.clone(),
            Self::Http(err) => {
                let mut msg = match (err.status, err.code.as_deref()) {
                    (Some(status), Some(code)) => {
                        format!("HTTP {} ({code}): {}", status.as_u16(), err.message)
                    }
                    (Some(status), None) => format!("HTTP {}: {}", status.as_u16(), err.message),
                    (None, _) => err.message.clone(),
                };
                if matches!(
                    err.status,
                    Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                ) {
                    msg.push_str(
                        "\nHint: device and remote-access management requires a local human admin or local operator on loopback.",
                    );
                }
                msg
            }
        }
    }
}

pub async fn run(cmd: DeviceCmd, json: bool) -> ExitCode {
    let home = resolve_nexus_home();
    render_result(run_with(&home, cmd, json).await, json)
}

pub(crate) fn render_result(
    res: Result<(Value, String), LocalAdminCliError>,
    json: bool,
) -> ExitCode {
    match res {
        Ok((data, human)) => {
            if json {
                match serde_json::to_string_pretty(&data) {
                    Ok(text) => println!("{text}"),
                    Err(err) => {
                        eprintln!("error: failed to serialize JSON output: {err}");
                        return ExitCode::from(1);
                    }
                }
            } else {
                println!("{human}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{}", err.format_message());
            err.exit_code()
        }
    }
}

pub(crate) fn discover_local_admin_gateway(
    home: &Path,
) -> Result<GatewayReadClient, LocalAdminCliError> {
    GatewayReadClient::discover_loopback(home).map_err(|err| LocalAdminCliError::Usage(err.message))
}

pub(crate) async fn run_with(
    home: &Path,
    cmd: DeviceCmd,
    json_mode: bool,
) -> Result<(Value, String), LocalAdminCliError> {
    match cmd {
        DeviceCmd::Pair(args) => handle_pair(home, args, json_mode).await,
        DeviceCmd::List => {
            let client = discover_local_admin_gateway(home)?;
            let data = client
                .get_local_admin_json("/api/v1/devices")
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_devices_list(&data);
            Ok((data, human))
        }
        DeviceCmd::Approve {
            enrollment_id,
            code,
        } => {
            let enrollment_id =
                require_non_empty(&enrollment_id, "approve requires <ENROLLMENT_ID>")?;
            let code = require_non_empty(&code, "approve requires --code <CONFIRMATION_CODE>")?;
            let client = discover_local_admin_gateway(home)?;
            let path = format!(
                "/api/v1/devices/enrollments/{}/approve",
                encode_component(&enrollment_id)
            );
            let data = client
                .post_local_admin_json(&path, &json!({ "confirmationCode": code }))
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_approve_result(&data);
            Ok((data, human))
        }
        DeviceCmd::Refuse {
            enrollment_id,
            reason,
        } => {
            let enrollment_id =
                require_non_empty(&enrollment_id, "refuse requires <ENROLLMENT_ID>")?;
            let body = optional_reason_body(reason.as_deref())?;
            let client = discover_local_admin_gateway(home)?;
            let path = format!(
                "/api/v1/devices/enrollments/{}/refuse",
                encode_component(&enrollment_id)
            );
            let data = client
                .post_local_admin_json(&path, &body)
                .await
                .map_err(LocalAdminCliError::Http)?;
            let status = str_or(Some(&data), "status", "refused");
            let id = str_or(Some(&data), "enrollmentId", &enrollment_id);
            Ok((
                data,
                format!("Refused device enrollment {id} (status: {status})."),
            ))
        }
        DeviceCmd::Grants {
            device_id,
            scopes,
            agents,
            threads,
            operate_actions,
            deny_agents,
            deny_threads,
            operate_ttl_hours,
        } => {
            let device_id = require_non_empty(&device_id, "grants requires <DEVICE_ID>")?;
            let parsed_scopes = parse_device_scopes(&scopes)?;
            let mut body = serde_json::Map::new();
            body.insert("scopes".into(), json!(parsed_scopes));

            let mut resources = serde_json::Map::new();
            if let Some(raw) = agents.as_deref() {
                resources.insert("agentIds".into(), json!(parse_csv_ids(raw, "--agents")?));
            }
            if let Some(raw) = threads.as_deref() {
                resources.insert("threadIds".into(), json!(parse_csv_ids(raw, "--threads")?));
            }
            if let Some(raw) = operate_actions.as_deref() {
                resources.insert("operateActions".into(), json!(parse_operate_actions(raw)?));
            }
            if let Some(raw) = deny_agents.as_deref() {
                resources.insert(
                    "denyAgentIds".into(),
                    json!(parse_csv_ids(raw, "--deny-agents")?),
                );
            }
            if let Some(raw) = deny_threads.as_deref() {
                resources.insert(
                    "denyThreadIds".into(),
                    json!(parse_csv_ids(raw, "--deny-threads")?),
                );
            }
            if !resources.is_empty() {
                body.insert("resources".into(), Value::Object(resources));
            }
            if let Some(hours) = operate_ttl_hours {
                if !(MIN_OPERATE_TTL_HOURS..=MAX_OPERATE_TTL_HOURS).contains(&hours) {
                    return Err(LocalAdminCliError::Usage(format!(
                        "--operate-ttl-hours must be between {MIN_OPERATE_TTL_HOURS} and {MAX_OPERATE_TTL_HOURS}"
                    )));
                }
                body.insert("operateTtlHours".into(), json!(hours));
            }

            let client = discover_local_admin_gateway(home)?;
            let path = format!("/api/v1/devices/{}/grants", encode_component(&device_id));
            let data = client
                .put_local_admin_json(&path, &Value::Object(body))
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_grants_result(&device_id, &data);
            Ok((data, human))
        }
        DeviceCmd::Revoke { device_id, reason } => {
            let device_id = require_non_empty(&device_id, "revoke requires <DEVICE_ID>")?;
            let body = optional_reason_body(reason.as_deref())?;
            let client = discover_local_admin_gateway(home)?;
            let path = format!("/api/v1/devices/{}/revoke", encode_component(&device_id));
            let data = client
                .post_local_admin_json(&path, &body)
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_revoke_result(&device_id, &data);
            Ok((data, human))
        }
    }
}

async fn handle_pair(
    home: &Path,
    args: DevicePairArgs,
    json_mode: bool,
) -> Result<(Value, String), LocalAdminCliError> {
    let label_hint = match args.label.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.len() > 80 {
                return Err(LocalAdminCliError::Usage(
                    "--label must be 1..80 characters".into(),
                ));
            }
            Some(trimmed.to_string())
        }
        None => None,
    };

    let mut body = serde_json::Map::new();
    if let Some(secs) = args.ttl_seconds {
        if !(MIN_PAIR_TTL_SECS..=MAX_PAIR_TTL_SECS).contains(&secs) {
            return Err(LocalAdminCliError::Usage(format!(
                "--ttl-seconds must be between {MIN_PAIR_TTL_SECS} and {MAX_PAIR_TTL_SECS}"
            )));
        }
        body.insert("ttlMs".into(), json!(secs * 1_000));
    }

    let client = discover_local_admin_gateway(home)?;
    let data = client
        .post_local_admin_json("/api/v1/devices/enrollments", &Value::Object(body))
        .await
        .map_err(LocalAdminCliError::Http)?;

    let human = if json_mode {
        String::new()
    } else {
        format_pair_output(&data, label_hint.as_deref(), args.no_qr)?
    };
    Ok((data, human))
}

fn format_pair_output(
    res: &Value,
    label_hint: Option<&str>,
    no_qr: bool,
) -> Result<String, LocalAdminCliError> {
    let enrollment_id = str_or(Some(res), "enrollmentId", "-");
    let pairing_code = str_or(Some(res), "pairingCode", "-");
    let confirmation_code = str_or(Some(res), "confirmationCode", "-");
    let expires_at = res
        .get("expiresAt")
        .and_then(Value::as_i64)
        .map(|ts| ts.to_string())
        .unwrap_or_else(|| "unknown".into());

    let qr_payload = res.get("qrPayload");
    let node_id = str_or(
        qr_payload,
        "nodeId",
        str_or(Some(res), "nodeId", "-").as_str(),
    );
    let fingerprint = str_or(
        qr_payload,
        "signingFingerprint",
        str_or(Some(res), "signingFingerprint", "-").as_str(),
    );
    let public_url = qr_payload
        .and_then(|q| q.get("publicUrl"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let mut lines = Vec::new();
    if !no_qr {
        let qr_content = match qr_payload {
            Some(Value::String(s)) if !s.trim().is_empty() => s.clone(),
            Some(payload) if !payload.is_null() => {
                serde_json::to_string(payload).map_err(|err| {
                    LocalAdminCliError::Render(format!("cannot encode QR payload: {err}"))
                })?
            }
            _ => pairing_code.clone(),
        };
        let qr = QrCode::encode_bytes(qr_content.as_bytes())
            .map_err(|err| LocalAdminCliError::Render(format!("QR generation failed: {err}")))?;
        lines.push(qr.render_terminal_half_blocks());
        lines.push(String::new());
    }

    if let Some(label) = label_hint {
        lines.push(format!("Label hint:        {label}"));
    }
    lines.push(format!("Enrollment ID:     {enrollment_id}"));
    lines.push(format!("Pairing code:      {pairing_code}"));
    lines.push(format!("Confirm code:      {confirmation_code}"));
    lines.push(format!("Node ID:           {node_id}"));
    lines.push(format!("Signing key FP:    {fingerprint}"));
    lines.push(format!(
        "Public URL:        {}",
        public_url.unwrap_or("(not configured)")
    ));
    lines.push(format!("Expires at (ms):   {expires_at}"));
    lines.push(format!(
        "Next step:         nexus device approve {enrollment_id} --code {confirmation_code}"
    ));

    Ok(lines.join("\n"))
}

fn format_devices_list(res: &Value) -> String {
    let mut sections = Vec::new();
    let node_id = str_or(Some(res), "nodeId", "-");
    let fp = str_or(Some(res), "signingFingerprint", "-");
    let ra_enabled = res
        .get("remoteAccess")
        .and_then(|r| r.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let ra_carrier = str_or(res.get("remoteAccess"), "carrierMode", "none");
    sections.push(format!(
        "Node: {node_id}  FP: {fp}  Remote access: {} (carrier={ra_carrier})",
        if ra_enabled { "enabled" } else { "disabled" }
    ));

    let devices = res
        .get("devices")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if devices.is_empty() {
        sections.push("No paired owner devices.".into());
    } else {
        let rows: Vec<Vec<String>> = devices
            .iter()
            .map(|d| {
                let id = d
                    .get("deviceId")
                    .or_else(|| d.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("-")
                    .to_string();
                let kind = d
                    .get("deviceKind")
                    .or_else(|| d.get("kind"))
                    .and_then(Value::as_str)
                    .unwrap_or("-")
                    .to_string();
                let scopes = d
                    .get("scopes")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "-".into());
                let last_seen = d
                    .get("lastSeenAt")
                    .or_else(|| d.get("lastSeen"))
                    .and_then(Value::as_i64)
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into());
                vec![
                    id,
                    str_or(Some(d), "label", "-"),
                    kind,
                    str_or(Some(d), "authKind", "-"),
                    str_or(Some(d), "status", "-"),
                    scopes,
                    last_seen,
                ]
            })
            .collect();
        sections.push(format_table(
            &[
                "DEVICE ID",
                "LABEL",
                "KIND",
                "AUTH",
                "STATUS",
                "SCOPES",
                "LAST SEEN",
            ],
            &rows,
        ));
    }

    let enrollments = res
        .get("enrollments")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if enrollments.is_empty() {
        sections.push("No pending or recent enrollments.".into());
    } else {
        let rows: Vec<Vec<String>> = enrollments
            .iter()
            .map(|e| {
                let expires = e
                    .get("expiresAt")
                    .and_then(Value::as_i64)
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into());
                vec![
                    str_or(Some(e), "enrollmentId", "-"),
                    str_or(Some(e), "label", "-"),
                    str_or(Some(e), "confirmationCode", "-"),
                    str_or(Some(e), "status", "-"),
                    expires,
                ]
            })
            .collect();
        sections.push(format_table(
            &[
                "ENROLLMENT ID",
                "LABEL",
                "CONFIRM CODE",
                "STATUS",
                "EXPIRES AT",
            ],
            &rows,
        ));
    }

    sections.join("\n\n")
}

fn format_approve_result(res: &Value) -> String {
    let device = res.get("device");
    let device_id = str_or(device, "deviceId", "-");
    let label = str_or(device, "label", "-");
    let grants = res
        .get("grants")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "read".into());
    format!("Approved device {device_id} ({label}) with scopes: {grants}")
}

fn format_grants_result(fallback_device_id: &str, res: &Value) -> String {
    let device_id = str_or(Some(res), "deviceId", fallback_device_id);
    let scopes = res
        .get("scopes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "none".into());
    format!("Updated grants for device {device_id}: {scopes}")
}

fn format_revoke_result(fallback_device_id: &str, res: &Value) -> String {
    let device_id = str_or(Some(res), "deviceId", fallback_device_id);
    let status = str_or(Some(res), "status", "revoked");
    let revoked_sessions = res
        .get("revokedSessions")
        .and_then(Value::as_i64)
        .map(|n| n.to_string())
        .unwrap_or_else(|| "0".into());
    let policy_rev = res
        .get("policyRevision")
        .and_then(Value::as_i64)
        .map(|n| n.to_string())
        .unwrap_or_else(|| "-".into());
    format!(
        "Revoked device {device_id} (status: {status}, revokedSessions: {revoked_sessions}, policyRevision: {policy_rev})"
    )
}

pub(crate) fn parse_device_scopes(raw: &str) -> Result<Vec<String>, LocalAdminCliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocalAdminCliError::Usage(
            "--scopes requires at least one scope (allowed: read,message,operate)".into(),
        ));
    }
    let mut selected = BTreeSet::new();
    for part in trimmed.split(',') {
        let token = part.trim().to_ascii_lowercase();
        if token.is_empty() {
            return Err(LocalAdminCliError::Usage(
                "invalid empty entry in --scopes (allowed: read,message,operate)".into(),
            ));
        }
        if !ALLOWED_DEVICE_SCOPES.contains(&token.as_str()) {
            return Err(LocalAdminCliError::Usage(format!(
                "unsupported device scope '{token}'; allowed: read,message,operate (forbidden: approve, admin:*)"
            )));
        }
        selected.insert(token);
    }
    Ok(ALLOWED_DEVICE_SCOPES
        .iter()
        .filter(|scope| selected.contains(**scope))
        .map(|scope| (*scope).to_string())
        .collect())
}

pub(crate) fn parse_csv_ids(raw: &str, flag: &str) -> Result<Vec<String>, LocalAdminCliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocalAdminCliError::Usage(format!(
            "{flag} requires at least one non-empty identifier"
        )));
    }
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(LocalAdminCliError::Usage(format!(
                "invalid empty entry in {flag}"
            )));
        }
        if seen.insert(token.to_string()) {
            out.push(token.to_string());
        }
    }
    Ok(out)
}

pub(crate) fn parse_operate_actions(raw: &str) -> Result<Vec<String>, LocalAdminCliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocalAdminCliError::Usage(
            "--operate-actions requires at least one action (allowed: stop,resume,launch)".into(),
        ));
    }
    let mut selected = BTreeSet::new();
    for part in trimmed.split(',') {
        let token = part.trim().to_ascii_lowercase();
        if token.is_empty() {
            return Err(LocalAdminCliError::Usage(
                "invalid empty entry in --operate-actions (allowed: stop,resume,launch)".into(),
            ));
        }
        if !ALLOWED_OPERATE_ACTIONS.contains(&token.as_str()) {
            return Err(LocalAdminCliError::Usage(format!(
                "unsupported operate action '{token}'; allowed: stop,resume,launch"
            )));
        }
        selected.insert(token);
    }
    Ok(ALLOWED_OPERATE_ACTIONS
        .iter()
        .filter(|action| selected.contains(**action))
        .map(|action| (*action).to_string())
        .collect())
}

fn require_non_empty(raw: &str, err_msg: &str) -> Result<String, LocalAdminCliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocalAdminCliError::Usage(err_msg.into()));
    }
    Ok(trimmed.to_string())
}

fn optional_reason_body(reason: Option<&str>) -> Result<Value, LocalAdminCliError> {
    match reason.map(str::trim).filter(|s| !s.is_empty()) {
        Some(r) if r.len() > 240 => Err(LocalAdminCliError::Usage(
            "--reason must be at most 240 characters".into(),
        )),
        Some(r) => Ok(json!({ "reason": r })),
        None => Ok(json!({})),
    }
}

pub(crate) fn str_or(v: Option<&Value>, key: &str, fallback: &str) -> String {
    v.and_then(|obj| obj.get(key))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .to_string()
}

pub(crate) fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (i, col) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(col.len());
            }
        }
    }
    let render_row = |cols: &[String]| -> String {
        cols.iter()
            .enumerate()
            .map(|(i, col)| format!("{col:<width$}", width = widths[i]))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_string()
    };
    let header_cols: Vec<String> = headers.iter().map(|s| (*s).to_string()).collect();
    let sep_cols: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    let mut lines = vec![render_row(&header_cols), render_row(&sep_cols)];
    for row in rows {
        lines.push(render_row(row));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        extract::State,
        http::HeaderMap,
        routing::{get, post, put},
        Json, Router,
    };
    use clap::Parser;
    use tempfile::TempDir;

    use super::*;
    use crate::cli::{Cli, Command};

    #[derive(Default)]
    struct MockDeviceGatewayState {
        requests: Vec<(String, String, Option<Value>, bool)>,
        next_error: Option<(StatusCode, &'static str, &'static str)>,
    }

    async fn spawn_mock_device_gateway() -> (
        String,
        Arc<Mutex<MockDeviceGatewayState>>,
        tokio::task::JoinHandle<()>,
    ) {
        let state = Arc::new(Mutex::new(MockDeviceGatewayState::default()));
        let app = Router::new()
            .route(
                "/api/v1/devices/enrollments",
                post(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        let mut guard = st.lock().unwrap();
                        guard.requests.push((
                            "POST".into(),
                            "/api/v1/devices/enrollments".into(),
                            Some(body),
                            has_ipc,
                        ));
                        if let Some((status, code, msg)) = guard.next_error.take() {
                            return (
                                status,
                                Json(json!({ "error": { "code": code, "message": msg } })),
                            );
                        }
                        (
                            StatusCode::CREATED,
                            Json(json!({
                                "enrollmentId": "denr_11111111-1111-4111-8111-111111111111",
                                "pairingCode": "nx_pair_testtoken123456",
                                "confirmationCode": "482-915",
                                "expiresAt": 1765111111000i64,
                                "createdAt": 1765110511000i64,
                                "qrPayload": {
                                    "version": 1,
                                    "nodeId": "node_aaaaaaaa",
                                    "keyEpoch": 1,
                                    "signingFingerprint": "abcdef0123456789abcdef0123456789",
                                    "publicKeySpkiB64": "MCowBQYDK2VwAyEAtesttesttesttesttesttest12=",
                                    "enrollmentId": "denr_11111111-1111-4111-8111-111111111111",
                                    "pairingCode": "nx_pair_testtoken123456",
                                    "confirmationCode": "482-915",
                                    "expiresAt": 1765111111000i64,
                                    "publicUrl": "https://node.remote.egregorelabs.io",
                                    "nodeSignature": "sig_test_signature_payload"
                                }
                            })),
                        )
                    },
                ),
            )
            .route(
                "/api/v1/devices",
                get(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>, headers: HeaderMap| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        st.lock().unwrap().requests.push((
                            "GET".into(),
                            "/api/v1/devices".into(),
                            None,
                            has_ipc,
                        ));
                        Json(json!({
                            "nodeId": "node_aaaaaaaa",
                            "keyEpoch": 1,
                            "signingFingerprint": "abcdef01",
                            "publicKeySpkiB64": "MCow...",
                            "remoteAccess": {
                                "enabled": false,
                                "carrierMode": "none",
                                "publicUrl": null,
                                "relayUrl": null,
                                "policyRevision": 1,
                                "updatedAt": 0
                            },
                            "devices": [{
                                "deviceId": "dev_1",
                                "label": "Owner Phone",
                                "deviceKind": "phone",
                                "authKind": "ed25519",
                                "status": "active",
                                "scopes": ["read", "message"],
                                "lastSeenAt": 1765110999000i64
                            }],
                            "enrollments": [{
                                "enrollmentId": "denr_2",
                                "label": "iPad",
                                "confirmationCode": "123-456",
                                "status": "claimed",
                                "expiresAt": 1765111111000i64
                            }]
                        }))
                    },
                ),
            )
            .route(
                "/api/v1/devices/enrollments/denr_1/approve",
                post(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        let mut guard = st.lock().unwrap();
                        guard.requests.push((
                            "POST".into(),
                            "/api/v1/devices/enrollments/denr_1/approve".into(),
                            Some(body),
                            has_ipc,
                        ));
                        if let Some((status, code, msg)) = guard.next_error.take() {
                            return (
                                status,
                                Json(json!({ "error": { "code": code, "message": msg } })),
                            );
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "ok": true,
                                "device": { "deviceId": "dev_1", "label": "Owner Phone", "scopes": ["read"] },
                                "grants": ["read"]
                            })),
                        )
                    },
                ),
            )
            .route(
                "/api/v1/devices/enrollments/denr_1/refuse",
                post(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        st.lock().unwrap().requests.push((
                            "POST".into(),
                            "/api/v1/devices/enrollments/denr_1/refuse".into(),
                            Some(body),
                            has_ipc,
                        ));
                        Json(json!({ "ok": true, "enrollmentId": "denr_1", "status": "refused" }))
                    },
                ),
            )
            .route(
                "/api/v1/devices/dev_1/grants",
                put(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        let mut guard = st.lock().unwrap();
                        guard.requests.push((
                            "PUT".into(),
                            "/api/v1/devices/dev_1/grants".into(),
                            Some(body.clone()),
                            has_ipc,
                        ));
                        if let Some((status, code, msg)) = guard.next_error.take() {
                            return (
                                status,
                                Json(json!({ "error": { "code": code, "message": msg } })),
                            );
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "ok": true,
                                "deviceId": "dev_1",
                                "scopes": body["scopes"]
                            })),
                        )
                    },
                ),
            )
            .route(
                "/api/v1/devices/dev_1/revoke",
                post(
                    |State(st): State<Arc<Mutex<MockDeviceGatewayState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        st.lock().unwrap().requests.push((
                            "POST".into(),
                            "/api/v1/devices/dev_1/revoke".into(),
                            Some(body),
                            has_ipc,
                        ));
                        Json(json!({
                            "ok": true,
                            "deviceId": "dev_1",
                            "status": "revoked",
                            "revokedSessions": 2,
                            "policyRevision": 3
                        }))
                    },
                ),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), state, handle)
    }

    fn write_gateway_discovery(dir: &TempDir, url: &str) {
        std::fs::write(
            dir.path().join("gateway.json"),
            serde_json::to_string(&json!({ "url": url, "localBusToken": "secret_ipc_tok" }))
                .unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn clap_parses_all_device_subcommands() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).unwrap()
        };

        let pair = parse(&[
            "device",
            "pair",
            "--label",
            "Owner Phone",
            "--ttl-seconds",
            "300",
            "--no-qr",
            "--json",
        ]);
        assert!(pair.global.json);
        assert!(matches!(
            pair.command,
            Command::Device(DeviceCmd::Pair(DevicePairArgs {
                label: Some(_),
                ttl_seconds: Some(300),
                no_qr: true,
            }))
        ));

        assert!(matches!(
            parse(&["device", "list"]).command,
            Command::Device(DeviceCmd::List)
        ));
        assert!(matches!(
            parse(&["device", "approve", "denr_1", "--code", "123-456"]).command,
            Command::Device(DeviceCmd::Approve { .. })
        ));
        assert!(matches!(
            parse(&["device", "refuse", "denr_1", "--reason", "unknown"]).command,
            Command::Device(DeviceCmd::Refuse { .. })
        ));
        assert!(matches!(
            parse(&[
                "device",
                "grants",
                "dev_1",
                "--scopes",
                "read,message,operate",
                "--agents",
                "a1,a2",
                "--threads",
                "t1",
                "--operate-actions",
                "stop,resume",
                "--deny-agents",
                "a_bad",
                "--deny-threads",
                "t_bad",
                "--operate-ttl-hours",
                "4",
            ])
            .command,
            Command::Device(DeviceCmd::Grants {
                agents: Some(_),
                threads: Some(_),
                operate_actions: Some(_),
                deny_agents: Some(_),
                deny_threads: Some(_),
                operate_ttl_hours: Some(4),
                ..
            })
        ));
        assert!(matches!(
            parse(&["device", "revoke", "dev_1", "--reason", "lost"]).command,
            Command::Device(DeviceCmd::Revoke { .. })
        ));
    }

    #[test]
    fn client_side_scope_validation_rejects_forbidden_scopes() {
        assert_eq!(
            parse_device_scopes("operate, read").unwrap(),
            vec!["read", "operate"]
        );
        assert!(parse_device_scopes("").is_err());
        assert!(parse_device_scopes("read,approve").is_err());
        assert!(parse_device_scopes("admin:*").is_err());
        assert!(parse_device_scopes("admin:devices").is_err());
        assert!(parse_device_scopes("read,").is_err());

        assert_eq!(
            parse_operate_actions("resume, stop").unwrap(),
            vec!["stop", "resume"]
        );
        assert!(parse_operate_actions("").is_err());
        assert!(parse_operate_actions("shell").is_err());
        assert!(parse_operate_actions("stop,").is_err());

        assert_eq!(
            parse_csv_ids("a1, a2, a1", "--agents").unwrap(),
            vec!["a1", "a2"]
        );
        assert!(parse_csv_ids("", "--agents").is_err());
        assert!(parse_csv_ids("a1,", "--agents").is_err());
    }

    #[tokio::test]
    async fn device_pair_list_approve_refuse_grants_revoke_hit_exact_gateway_routes() {
        let dir = TempDir::new().unwrap();
        let (url, state, _server) = spawn_mock_device_gateway().await;
        write_gateway_discovery(&dir, &url);

        // 1. Pair with QR enabled (default)
        let (pair_json, pair_human) = run_with(
            dir.path(),
            DeviceCmd::Pair(DevicePairArgs {
                label: Some("Owner Phone".into()),
                ttl_seconds: Some(300),
                no_qr: false,
            }),
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            pair_json["enrollmentId"],
            "denr_11111111-1111-4111-8111-111111111111"
        );
        assert!(pair_human.contains('█') && pair_human.contains('▀') && pair_human.contains('▄'));
        assert!(pair_human.contains("nx_pair_testtoken123456"));
        assert!(pair_human.contains("482-915"));
        assert!(pair_human.contains(
            "nexus device approve denr_11111111-1111-4111-8111-111111111111 --code 482-915"
        ));
        assert!(!pair_human.contains("nx_dev_"));

        // 2. Pair with --no-qr and --json suppress terminal QR output
        let (_, pair_no_qr) = run_with(
            dir.path(),
            DeviceCmd::Pair(DevicePairArgs {
                label: None,
                ttl_seconds: None,
                no_qr: true,
            }),
            false,
        )
        .await
        .unwrap();
        assert!(!pair_no_qr.contains('█'));
        assert!(!pair_no_qr.contains('▀'));

        let (_, pair_json_human) = run_with(
            dir.path(),
            DeviceCmd::Pair(DevicePairArgs {
                label: None,
                ttl_seconds: None,
                no_qr: false,
            }),
            true,
        )
        .await
        .unwrap();
        assert!(pair_json_human.is_empty());

        // 3. List
        let (_, list_human) = run_with(dir.path(), DeviceCmd::List, false).await.unwrap();
        assert!(list_human.contains("Owner Phone"));
        assert!(list_human.contains("read,message"));
        assert!(list_human.contains("denr_2"));

        // 4. Approve
        let (_, approve_human) = run_with(
            dir.path(),
            DeviceCmd::Approve {
                enrollment_id: "denr_1".into(),
                code: "482-915".into(),
            },
            false,
        )
        .await
        .unwrap();
        assert!(approve_human.contains("Approved device dev_1"));
        assert!(approve_human.contains("scopes: read"));

        // 5. Refuse
        let (_, refuse_human) = run_with(
            dir.path(),
            DeviceCmd::Refuse {
                enrollment_id: "denr_1".into(),
                reason: Some("wrong device".into()),
            },
            false,
        )
        .await
        .unwrap();
        assert!(refuse_human.contains("Refused device enrollment denr_1"));

        // 6. Grants (valid) + forbidden scope/action/TTL rejected client-side without hitting server
        let req_count_before = state.lock().unwrap().requests.len();
        let forbidden_err = run_with(
            dir.path(),
            DeviceCmd::Grants {
                device_id: "dev_1".into(),
                scopes: "read,approve".into(),
                agents: None,
                threads: None,
                operate_actions: None,
                deny_agents: None,
                deny_threads: None,
                operate_ttl_hours: None,
            },
            false,
        )
        .await
        .unwrap_err();
        assert!(forbidden_err.format_message().contains("approve"));
        assert_eq!(state.lock().unwrap().requests.len(), req_count_before);

        let bad_ttl_err = run_with(
            dir.path(),
            DeviceCmd::Grants {
                device_id: "dev_1".into(),
                scopes: "operate".into(),
                agents: Some("a1".into()),
                threads: None,
                operate_actions: Some("stop".into()),
                deny_agents: None,
                deny_threads: None,
                operate_ttl_hours: Some(25),
            },
            false,
        )
        .await
        .unwrap_err();
        assert!(bad_ttl_err.format_message().contains("1 and 24"));
        assert_eq!(state.lock().unwrap().requests.len(), req_count_before);

        let (_, grants_human) = run_with(
            dir.path(),
            DeviceCmd::Grants {
                device_id: "dev_1".into(),
                scopes: "operate,read".into(),
                agents: None,
                threads: None,
                operate_actions: None,
                deny_agents: None,
                deny_threads: None,
                operate_ttl_hours: None,
            },
            false,
        )
        .await
        .unwrap();
        assert!(grants_human.contains("read,operate"));

        let (_, scoped_grants_human) = run_with(
            dir.path(),
            DeviceCmd::Grants {
                device_id: "dev_1".into(),
                scopes: "read,message,operate".into(),
                agents: Some("a1,a2".into()),
                threads: Some("t1".into()),
                operate_actions: Some("resume,stop".into()),
                deny_agents: Some("a_deny".into()),
                deny_threads: Some("t_deny".into()),
                operate_ttl_hours: Some(4),
            },
            false,
        )
        .await
        .unwrap();
        assert!(scoped_grants_human.contains("read,message,operate"));

        // 7. Revoke
        let (_, revoke_human) = run_with(
            dir.path(),
            DeviceCmd::Revoke {
                device_id: "dev_1".into(),
                reason: Some("replaced".into()),
            },
            false,
        )
        .await
        .unwrap();
        assert!(revoke_human.contains("Revoked device dev_1"));
        assert!(revoke_human.contains("revokedSessions: 2"));

        // Verify exact request paths, methods, payloads, and direct loopback auth (no x-nexus-local-ipc-token)
        let reqs = state.lock().unwrap().requests.clone();
        assert!(reqs.iter().all(|(_, _, _, ipc)| !ipc));
        assert_eq!(reqs[0].0, "POST");
        assert_eq!(reqs[0].1, "/api/v1/devices/enrollments");
        assert_eq!(reqs[0].2, Some(json!({ "ttlMs": 300_000 })));
        assert_eq!(reqs[1].2, Some(json!({})));
        assert_eq!(reqs[3].0, "GET");
        assert_eq!(reqs[3].1, "/api/v1/devices");
        assert_eq!(reqs[4].0, "POST");
        assert_eq!(reqs[4].1, "/api/v1/devices/enrollments/denr_1/approve");
        assert_eq!(reqs[4].2, Some(json!({ "confirmationCode": "482-915" })));
        assert_eq!(reqs[5].0, "POST");
        assert_eq!(reqs[5].1, "/api/v1/devices/enrollments/denr_1/refuse");
        assert_eq!(reqs[5].2, Some(json!({ "reason": "wrong device" })));
        assert_eq!(reqs[6].0, "PUT");
        assert_eq!(reqs[6].1, "/api/v1/devices/dev_1/grants");
        assert_eq!(reqs[6].2, Some(json!({ "scopes": ["read", "operate"] })));
        assert_eq!(reqs[7].0, "PUT");
        assert_eq!(reqs[7].1, "/api/v1/devices/dev_1/grants");
        assert_eq!(
            reqs[7].2,
            Some(json!({
                "scopes": ["read", "message", "operate"],
                "resources": {
                    "agentIds": ["a1", "a2"],
                    "threadIds": ["t1"],
                    "operateActions": ["stop", "resume"],
                    "denyAgentIds": ["a_deny"],
                    "denyThreadIds": ["t_deny"],
                },
                "operateTtlHours": 4,
            }))
        );
        assert_eq!(reqs[8].0, "POST");
        assert_eq!(reqs[8].1, "/api/v1/devices/dev_1/revoke");
        assert_eq!(reqs[8].2, Some(json!({ "reason": "replaced" })));
    }

    #[tokio::test]
    async fn gateway_403_404_409_errors_surface_cleanly() {
        let dir = TempDir::new().unwrap();
        let (url, state, _server) = spawn_mock_device_gateway().await;
        write_gateway_discovery(&dir, &url);

        for (status, code, msg) in [
            (
                StatusCode::FORBIDDEN,
                "confirmation_code_mismatch",
                "confirmation code does not match",
            ),
            (
                StatusCode::NOT_FOUND,
                "enrollment_not_found",
                "enrollment not found",
            ),
            (
                StatusCode::CONFLICT,
                "enrollment_not_claimed",
                "enrollment cannot be approved in status issued",
            ),
        ] {
            state.lock().unwrap().next_error = Some((status, code, msg));
            let err = run_with(
                dir.path(),
                DeviceCmd::Approve {
                    enrollment_id: "denr_1".into(),
                    code: "000-000".into(),
                },
                false,
            )
            .await
            .unwrap_err();
            let formatted = err.format_message();
            assert!(
                formatted.contains(&status.as_u16().to_string()),
                "{formatted}"
            );
            assert!(formatted.contains(code), "{formatted}");
            assert!(formatted.contains(msg), "{formatted}");
            assert_ne!(err.exit_code(), ExitCode::SUCCESS);
        }
    }
}

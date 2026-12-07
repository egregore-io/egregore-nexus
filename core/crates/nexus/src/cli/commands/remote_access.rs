//! Remote device access policy commands (`nexus remote-access ...`).
//!
//! Talks exclusively to the local loopback Gateway via [`GatewayReadClient`] as the local
//! operator (direct loopback without `x-nexus-local-ipc-token`, matching
//! `isLocalLinkAdminRequest` for `/api/v1/admin/settings/remote-access`).

use std::path::Path;
use std::process::ExitCode;

use clap::{Args, Subcommand};
use nexus_common::resolve_nexus_home;
use serde_json::{json, Value};

use crate::cli::commands::device::{
    discover_local_admin_gateway, render_result, str_or, LocalAdminCliError,
};

const REMOTE_ACCESS_SETTINGS_PATH: &str = "/api/v1/admin/settings/remote-access";

/// Manage remote device access policy on the local Gateway.
#[derive(Subcommand, Debug)]
pub enum RemoteAccessCmd {
    /// Show current remote device access policy on the local Gateway.
    Status,
    /// Enable remote device access on the local Gateway.
    Enable(RemoteAccessEnableArgs),
    /// Disable remote device access (node-to-node peer links stay up).
    Disable,
}

#[derive(Args, Debug)]
pub struct RemoteAccessEnableArgs {
    /// Carrier mode (`none`, `direct`, `proxy`, or `relay`).
    #[arg(long = "carrier-mode", value_parser = parse_carrier_mode)]
    pub carrier_mode: Option<String>,
    /// Public Gateway URL advertised to paired owner devices.
    #[arg(long = "public-url")]
    pub public_url: Option<String>,
    /// Relay URL when using relay carrier mode.
    #[arg(long = "relay-url")]
    pub relay_url: Option<String>,
}

fn parse_carrier_mode(raw: &str) -> Result<String, String> {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "none" | "direct" | "proxy" | "relay" => Ok(normalized),
        _ => Err(format!(
            "invalid carrier mode '{raw}' (expected one of: none, direct, proxy, relay)"
        )),
    }
}

pub async fn run(cmd: RemoteAccessCmd, json: bool) -> ExitCode {
    let home = resolve_nexus_home();
    render_result(run_with(&home, cmd).await, json)
}

pub(crate) async fn run_with(
    home: &Path,
    cmd: RemoteAccessCmd,
) -> Result<(Value, String), LocalAdminCliError> {
    let client = discover_local_admin_gateway(home)?;
    match cmd {
        RemoteAccessCmd::Status => {
            let data = client
                .get_local_admin_json(REMOTE_ACCESS_SETTINGS_PATH)
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_remote_access_state(&data, None);
            Ok((data, human))
        }
        RemoteAccessCmd::Enable(args) => {
            let mut body = serde_json::Map::new();
            body.insert("enabled".into(), Value::Bool(true));
            if let Some(mode) = args.carrier_mode {
                body.insert("carrierMode".into(), Value::String(mode));
            }
            if let Some(url) = args.public_url.as_deref().map(str::trim) {
                if url.is_empty() {
                    return Err(LocalAdminCliError::Usage(
                        "--public-url cannot be empty".into(),
                    ));
                }
                body.insert("publicUrl".into(), Value::String(url.to_string()));
            }
            if let Some(url) = args.relay_url.as_deref().map(str::trim) {
                if url.is_empty() {
                    return Err(LocalAdminCliError::Usage(
                        "--relay-url cannot be empty".into(),
                    ));
                }
                body.insert("relayUrl".into(), Value::String(url.to_string()));
            }
            let data = client
                .put_local_admin_json(REMOTE_ACCESS_SETTINGS_PATH, &Value::Object(body))
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_remote_access_state(&data, Some("Remote device access enabled."));
            Ok((data, human))
        }
        RemoteAccessCmd::Disable => {
            let data = client
                .put_local_admin_json(REMOTE_ACCESS_SETTINGS_PATH, &json!({ "enabled": false }))
                .await
                .map_err(LocalAdminCliError::Http)?;
            let human = format_remote_access_state(
                &data,
                Some("Remote device access disabled (node-to-node peer links stay up)."),
            );
            Ok((data, human))
        }
    }
}

fn format_remote_access_state(res: &Value, banner: Option<&str>) -> String {
    let enabled = res
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let carrier = str_or(Some(res), "carrierMode", "none");
    let public_url = res
        .get("publicUrl")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("(not set)");
    let relay_url = res
        .get("relayUrl")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("(not set)");
    let policy_rev = res
        .get("policyRevision")
        .and_then(Value::as_i64)
        .map(|n| n.to_string())
        .unwrap_or_else(|| "-".into());
    let node_id = str_or(Some(res), "nodeId", "-");
    let fp = str_or(Some(res), "signingFingerprint", "-");

    let mut lines = Vec::new();
    if let Some(msg) = banner {
        lines.push(msg.to_string());
    }
    lines.extend([
        format!("Remote access:     {}", if enabled { "enabled" } else { "disabled" }),
        format!("Carrier mode:      {carrier}"),
        format!("Public URL:        {public_url}"),
        format!("Relay URL:         {relay_url}"),
        format!("Policy revision:   {policy_rev}"),
        format!("Node ID:           {node_id}"),
        format!("Signing key FP:    {fp}"),
    ]);
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::get,
        Json, Router,
    };
    use clap::Parser;
    use tempfile::TempDir;

    use super::*;
    use crate::cli::{Cli, Command};

    #[derive(Default)]
    struct MockRemoteAccessState {
        enabled: bool,
        carrier_mode: String,
        public_url: Option<String>,
        relay_url: Option<String>,
        policy_revision: i64,
        requests: Vec<(String, String, Option<Value>, bool)>,
        next_error: Option<(StatusCode, &'static str, &'static str)>,
    }

    async fn spawn_mock_remote_access_gateway() -> (
        String,
        Arc<Mutex<MockRemoteAccessState>>,
        tokio::task::JoinHandle<()>,
    ) {
        let state = Arc::new(Mutex::new(MockRemoteAccessState {
            enabled: false,
            carrier_mode: "none".into(),
            policy_revision: 1,
            ..Default::default()
        }));

        let app = Router::new()
            .route(
                "/api/v1/admin/settings/remote-access",
                get(
                    |State(st): State<Arc<Mutex<MockRemoteAccessState>>>, headers: HeaderMap| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        let mut guard = st.lock().unwrap();
                        guard.requests.push((
                            "GET".into(),
                            "/api/v1/admin/settings/remote-access".into(),
                            None,
                            has_ipc,
                        ));
                        Json(json!({
                            "enabled": guard.enabled,
                            "carrierMode": guard.carrier_mode,
                            "publicUrl": guard.public_url,
                            "relayUrl": guard.relay_url,
                            "policyRevision": guard.policy_revision,
                            "updatedAt": 1765110511000i64,
                            "nodeId": "node_aaaaaaaa",
                            "keyEpoch": 1,
                            "signingFingerprint": "abcdef01"
                        }))
                    },
                )
                .put(
                    |State(st): State<Arc<Mutex<MockRemoteAccessState>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let has_ipc = headers.contains_key("x-nexus-local-ipc-token");
                        let mut guard = st.lock().unwrap();
                        guard.requests.push((
                            "PUT".into(),
                            "/api/v1/admin/settings/remote-access".into(),
                            Some(body.clone()),
                            has_ipc,
                        ));
                        if let Some((status, code, msg)) = guard.next_error.take() {
                            return (
                                status,
                                Json(json!({ "error": { "code": code, "message": msg } })),
                            );
                        }
                        let enabled = body.get("enabled").and_then(Value::as_bool).unwrap_or(false);
                        if !enabled {
                            guard.policy_revision += 1;
                        }
                        guard.enabled = enabled;
                        if let Some(m) = body.get("carrierMode").and_then(Value::as_str) {
                            guard.carrier_mode = m.to_string();
                        }
                        if let Some(u) = body.get("publicUrl").and_then(Value::as_str) {
                            guard.public_url = Some(u.to_string());
                        }
                        if let Some(u) = body.get("relayUrl").and_then(Value::as_str) {
                            guard.relay_url = Some(u.to_string());
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "enabled": guard.enabled,
                                "carrierMode": guard.carrier_mode,
                                "publicUrl": guard.public_url,
                                "relayUrl": guard.relay_url,
                                "policyRevision": guard.policy_revision,
                                "updatedAt": 1765110600000i64,
                                "nodeId": "node_aaaaaaaa",
                                "keyEpoch": 1,
                                "signingFingerprint": "abcdef01"
                            })),
                        )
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

    #[test]
    fn clap_parses_all_remote_access_subcommands() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).unwrap()
        };

        assert!(matches!(
            parse(&["remote-access", "status"]).command,
            Command::RemoteAccess(RemoteAccessCmd::Status)
        ));
        let enable = parse(&[
            "remote-access",
            "enable",
            "--carrier-mode",
            "relay",
            "--public-url",
            "https://node.example.com",
            "--relay-url",
            "wss://relay.example.com",
            "--json",
        ]);
        assert!(enable.global.json);
        assert!(matches!(
            enable.command,
            Command::RemoteAccess(RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: Some(_),
                public_url: Some(_),
                relay_url: Some(_),
            }))
        ));
        assert!(matches!(
            parse(&["remote-access", "disable"]).command,
            Command::RemoteAccess(RemoteAccessCmd::Disable)
        ));

        assert!(Cli::try_parse_from([
            "nexus",
            "remote-access",
            "enable",
            "--carrier-mode",
            "bogus"
        ])
        .is_err());
    }

    #[tokio::test]
    async fn remote_access_status_enable_disable_hit_gateway_and_surface_errors() {
        let dir = TempDir::new().unwrap();
        let (url, state, _server) = spawn_mock_remote_access_gateway().await;
        std::fs::write(
            dir.path().join("gateway.json"),
            serde_json::to_string(&json!({ "url": url, "localBusToken": "secret_ipc_tok" }))
                .unwrap(),
        )
        .unwrap();

        let (_, status_human) = run_with(dir.path(), RemoteAccessCmd::Status).await.unwrap();
        assert!(status_human.contains("disabled"));

        let (_, enable_human) = run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: Some("proxy".into()),
                public_url: Some("https://node.remote.egregorelabs.io".into()),
                relay_url: None,
            }),
        )
        .await
        .unwrap();
        assert!(enable_human.contains("enabled"));
        assert!(enable_human.contains("proxy"));

        let (_, disable_human) = run_with(dir.path(), RemoteAccessCmd::Disable).await.unwrap();
        assert!(disable_human.contains("node-to-node peer links stay up"));
        assert!(disable_human.contains("Policy revision:   2"));

        // Verify 403 error surfacing
        state.lock().unwrap().next_error = Some((
            StatusCode::FORBIDDEN,
            "forbidden",
            "remote access settings require a local human admin or local operator",
        ));
        let err = run_with(dir.path(), RemoteAccessCmd::Disable).await.unwrap_err();
        assert!(err.format_message().contains("403"));
        assert!(err.format_message().contains("local human admin"));

        let reqs = state.lock().unwrap().requests.clone();
        assert!(reqs.iter().all(|(_, _, _, ipc)| !ipc));
        assert_eq!(reqs[0].0, "GET");
        assert_eq!(reqs[0].1, "/api/v1/admin/settings/remote-access");
        assert_eq!(reqs[1].0, "PUT");
        assert_eq!(
            reqs[1].2,
            Some(json!({
                "enabled": true,
                "carrierMode": "proxy",
                "publicUrl": "https://node.remote.egregorelabs.io"
            }))
        );
        assert_eq!(reqs[2].0, "PUT");
        assert_eq!(reqs[2].2, Some(json!({ "enabled": false })));
    }
}

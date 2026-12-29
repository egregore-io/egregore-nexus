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
use url::Url;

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
            if let Some(url) = args.public_url.as_deref().map(str::trim) {
                if url.is_empty() {
                    return Err(LocalAdminCliError::Usage(
                        "--public-url cannot be empty".into(),
                    ));
                }
                body.insert("publicUrl".into(), Value::String(url.to_string()));
            }
            let explicit_relay_url = match args.relay_url.as_deref().map(str::trim) {
                Some("") => {
                    return Err(LocalAdminCliError::Usage(
                        "--relay-url cannot be empty".into(),
                    ));
                }
                Some(url) => Some(url.to_string()),
                None => None,
            };

            let current = if args.carrier_mode.is_none()
                || (args.carrier_mode.as_deref() == Some("relay") && explicit_relay_url.is_none())
            {
                Some(
                    client
                        .get_local_admin_json(REMOTE_ACCESS_SETTINGS_PATH)
                        .await
                        .map_err(LocalAdminCliError::Http)?,
                )
            } else {
                None
            };
            let effective_mode = args
                .carrier_mode
                .as_deref()
                .or_else(|| {
                    current
                        .as_ref()
                        .and_then(|v| v.get("carrierMode"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("none");
            let use_relay = effective_mode == "relay";
            if use_relay {
                let raw_relay_url = explicit_relay_url
                    .as_deref()
                    .or_else(|| {
                        current
                            .as_ref()
                            .and_then(|v| v.get("relayUrl"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    })
                    .or_else(|| {
                        current
                            .as_ref()
                            .and_then(|v| v.get("defaultRelayUrl"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    })
                    .ok_or_else(|| {
                        LocalAdminCliError::Usage(
                            "relayUrl is required when carrierMode is relay".into(),
                        )
                    })?;
                let (validated_url, display_host) = validate_relay_url(raw_relay_url)?;
                eprintln!("{}", relay_traffic_notice(&display_host));
                body.insert("carrierMode".into(), Value::String("relay".into()));
                body.insert("relayUrl".into(), Value::String(validated_url));
                body.insert("relayConsentAccepted".into(), Value::Bool(true));
            } else {
                if let Some(mode) = args.carrier_mode {
                    body.insert("carrierMode".into(), Value::String(mode));
                }
                if let Some(url) = explicit_relay_url {
                    let (validated_url, _) = validate_relay_url(&url)?;
                    body.insert("relayUrl".into(), Value::String(validated_url));
                }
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

fn validate_relay_url(raw: &str) -> Result<(String, String), LocalAdminCliError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocalAdminCliError::Usage(
            "relay URL cannot be empty".into(),
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(LocalAdminCliError::Usage(
            "relay URL must not contain whitespace or control characters".into(),
        ));
    }
    let parsed =
        Url::parse(trimmed).map_err(|_| LocalAdminCliError::Usage("invalid relay URL".into()))?;
    match parsed.scheme() {
        "http" | "https" | "ws" | "wss" => {}
        _ => {
            return Err(LocalAdminCliError::Usage(
                "relay URL scheme must be http, https, ws, or wss".into(),
            ));
        }
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(LocalAdminCliError::Usage(
            "relay URL must not include credentials".into(),
        ));
    }
    let Some(host) = parsed.host_str() else {
        return Err(LocalAdminCliError::Usage(
            "relay URL must include a host".into(),
        ));
    };
    let display_host = match parsed.port_or_known_default() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    Ok((trimmed.to_string(), display_host))
}

fn relay_traffic_notice(display_host: &str) -> String {
    format!(
        "Notice: remote device traffic passes through the relay ({display_host}). \
         In blind TLS mode the relay forwards encrypted TLS without decrypting content; \
         traffic totals are counted, not stored. \
         Switch it off anytime with `nexus remote-access disable`."
    )
}

fn format_remote_access_state(res: &Value, banner: Option<&str>) -> String {
    let enabled = res.get("enabled").and_then(Value::as_bool).unwrap_or(false);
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
        format!(
            "Remote access:     {}",
            if enabled { "enabled" } else { "disabled" }
        ),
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
        default_relay_url: Option<String>,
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

        let app =
            Router::new()
                .route(
                    "/api/v1/admin/settings/remote-access",
                    get(
                        |State(st): State<Arc<Mutex<MockRemoteAccessState>>>,
                         headers: HeaderMap| async move {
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
                                "defaultRelayUrl": guard.default_relay_url,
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
                            let enabled = body
                                .get("enabled")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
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

        let (_, disable_human) = run_with(dir.path(), RemoteAccessCmd::Disable)
            .await
            .unwrap();
        assert!(disable_human.contains("node-to-node peer links stay up"));
        assert!(disable_human.contains("Policy revision:   2"));

        // Verify 403 error surfacing
        state.lock().unwrap().next_error = Some((
            StatusCode::FORBIDDEN,
            "forbidden",
            "remote access settings require a local human admin or local operator",
        ));
        let err = run_with(dir.path(), RemoteAccessCmd::Disable)
            .await
            .unwrap_err();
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

    #[tokio::test]
    async fn remote_access_enable_in_relay_mode_resolves_binds_and_validates_target() {
        let (normalized, host) =
            validate_relay_url("https://relay.example.test:8443/path?x=1").unwrap();
        assert_eq!(normalized, "https://relay.example.test:8443/path?x=1");
        assert_eq!(host, "relay.example.test:8443");
        assert_eq!(
            validate_relay_url("https://relay.example.test").unwrap().1,
            "relay.example.test:443"
        );
        assert_eq!(
            validate_relay_url("https://relay.example.test:443")
                .unwrap()
                .1,
            "relay.example.test:443"
        );
        assert_eq!(
            validate_relay_url("http://relay.example.test").unwrap().1,
            "relay.example.test:80"
        );
        assert_eq!(
            validate_relay_url("wss://relay.example.test").unwrap().1,
            "relay.example.test:443"
        );
        assert_eq!(
            validate_relay_url("ws://relay.example.test").unwrap().1,
            "relay.example.test:80"
        );
        assert!(validate_relay_url("ftp://relay.example.test").is_err());
        assert!(validate_relay_url("https://user:pass@relay.example.test").is_err());
        assert!(validate_relay_url("https://relay.example.test/\nInjected").is_err());

        let notice = relay_traffic_notice(&host);
        assert!(notice.contains("relay.example.test:8443"));
        assert!(!notice.contains("/path"));
        assert!(!notice.contains("?x=1"));
        assert!(notice.contains("blind TLS"));
        assert!(notice.contains("nexus remote-access disable"));

        let dir = TempDir::new().unwrap();
        let (url, state, _server) = spawn_mock_remote_access_gateway().await;
        {
            let mut guard = state.lock().unwrap();
            guard.carrier_mode = "relay".into();
            guard.relay_url = None;
            guard.default_relay_url = Some("https://default-relay.example.test".into());
        }
        std::fs::write(
            dir.path().join("gateway.json"),
            serde_json::to_string(&json!({ "url": url })).unwrap(),
        )
        .unwrap();

        // Inherited enable with relayUrl=null resolves defaultRelayUrl and binds PUT explicitly.
        let (data, _) = run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: None,
                public_url: None,
                relay_url: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(data.get("enabled").and_then(Value::as_bool), Some(true));

        // Direct -> explicit relay resolves defaultRelayUrl when relayUrl is null and binds PUT.
        {
            let mut guard = state.lock().unwrap();
            guard.enabled = false;
            guard.carrier_mode = "direct".into();
            guard.relay_url = None;
            guard.default_relay_url = Some("https://default-relay.example.test".into());
        }
        let _ = run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: Some("relay".into()),
                public_url: None,
                relay_url: None,
            }),
        )
        .await
        .unwrap();

        // Explicit --relay-url overrides saved/default relay settings and binds PUT to that URL.
        let _ = run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: Some("relay".into()),
                public_url: None,
                relay_url: Some("https://other-relay.example.test".into()),
            }),
        )
        .await
        .unwrap();

        // Invalid explicit --relay-url fails closed without issuing a PUT.
        let before = state.lock().unwrap().requests.len();
        assert!(run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: Some("relay".into()),
                public_url: None,
                relay_url: Some("https://user:secret@bad.example.test".into()),
            }),
        )
        .await
        .is_err());
        assert_eq!(state.lock().unwrap().requests.len(), before);

        // Missing both relayUrl and defaultRelayUrl fails closed without issuing a PUT.
        {
            let mut guard = state.lock().unwrap();
            guard.carrier_mode = "relay".into();
            guard.relay_url = None;
            guard.default_relay_url = None;
        }
        let before_missing = state.lock().unwrap().requests.len();
        assert!(run_with(
            dir.path(),
            RemoteAccessCmd::Enable(RemoteAccessEnableArgs {
                carrier_mode: None,
                public_url: None,
                relay_url: None,
            }),
        )
        .await
        .is_err());
        assert_eq!(state.lock().unwrap().requests.len(), before_missing + 1); // GET only, no PUT

        let reqs = state.lock().unwrap().requests.clone();
        assert_eq!(reqs[0].0, "GET");
        assert_eq!(reqs[1].0, "PUT");
        assert_eq!(
            reqs[1].2,
            Some(json!({
                "enabled": true,
                "carrierMode": "relay",
                "relayUrl": "https://default-relay.example.test",
                "relayConsentAccepted": true
            }))
        );
        assert_eq!(reqs[2].0, "GET");
        assert_eq!(reqs[3].0, "PUT");
        assert_eq!(
            reqs[3].2,
            Some(json!({
                "enabled": true,
                "carrierMode": "relay",
                "relayUrl": "https://default-relay.example.test",
                "relayConsentAccepted": true
            }))
        );
        assert_eq!(reqs[4].0, "PUT");
        assert_eq!(
            reqs[4].2,
            Some(json!({
                "enabled": true,
                "carrierMode": "relay",
                "relayUrl": "https://other-relay.example.test",
                "relayConsentAccepted": true
            }))
        );
    }
}

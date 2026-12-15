//! Neutral `nexus plugins` (alias: `nexus plugin`) CLI surface (T-1310 §8 + T-976 proxy).
//!
//! Unifies local official/third-party plugin lifecycle (`add`, `enable`, `disable`, `remove`,
//! `list`, `status`) with backward-compatible T-976 proxy registration (`register`, `status`).

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use nexus_contracts::{
    codes, ContractError, PluginRegistration, ProxyPluginStatus, ProxyStatusRequest, RegisterPlugin,
};

use crate::cli::{
    plugin_registry::{self, PluginRecord},
    read_client::ReadClient,
    render,
};

#[derive(Subcommand, Debug)]
pub enum PluginCmd {
    /// Install a plugin from a local directory or local .tar.gz/.zip archive (verifying Gateway permissions gate and SHA-256).
    Add {
        /// Local package directory or local .tar.gz/.zip archive path (remote URLs refused in v1).
        source: String,
        /// Optional expected 64-hex SHA-256 digest of the local archive file.
        #[arg(long)]
        sha256: Option<String>,
        /// Stage the plugin as installed without enabling or running its onEnable hook.
        #[arg(long)]
        no_enable: bool,
        /// Forward non-interactive confirmation to lifecycle hooks (for isolated tests).
        #[arg(long)]
        yes: bool,
    },
    /// Enable an installed/disabled plugin and activate its CLI subcommand.
    Enable {
        plugin_id: String,
        /// Forward non-interactive confirmation to the onEnable hook.
        #[arg(long)]
        yes: bool,
    },
    /// Disable an enabled plugin without removing its state directory.
    Disable { plugin_id: String },
    /// Uninstall a plugin (disabling first if enabled). Never touches host-default vendor dirs.
    Remove {
        plugin_id: String,
        /// Also delete the plugin's state directory confined inside $NEXUS_HOME/.
        #[arg(long)]
        purge_data: bool,
        /// Confirm removal without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
    /// List installed, enabled, and disabled plugins.
    List,
    /// Inspect an installed plugin or operator-registered proxy plugin.
    Status { plugin_id: String },
    /// Register an explicitly selected package through the operator-authorized daemon (T-976).
    Register {
        #[arg(long)]
        request_file: String,
        #[arg(long)]
        idempotency_key: Option<String>,
    },
}

fn resolve_nexus_bin() -> PathBuf {
    std::env::current_exe().unwrap_or_else(|_| PathBuf::from("nexus"))
}

fn log_plugin_cli_event(
    nexus_home: &std::path::Path,
    event: &str,
    target: &str,
    started: std::time::Instant,
    result: &Result<PluginRecord, ContractError>,
) {
    let mut rec = match result {
        Ok(record) => {
            let mut r = nexus_common::StructuredLogRecord::new(
                nexus_common::LogLevel::Info,
                "cli",
                event,
                format!("plugin {} {} (v{})", record.id, record.state.as_str(), record.manifest.version),
                std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into()),
            );
            r.outcome = Some(nexus_common::LogOutcome::Ok);
            r.data = Some(serde_json::json!({
                "plugin_id": record.id,
                "state": record.state.as_str(),
                "version": record.manifest.version,
                "target": target,
            }));
            r
        }
        Err(err) => {
            let mut r = nexus_common::StructuredLogRecord::new(
                nexus_common::LogLevel::Error,
                "cli",
                event,
                format!("plugin action failed for {target}: {}", err.message),
                std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into()),
            );
            r.outcome = Some(nexus_common::LogOutcome::Fail);
            r.error = Some(nexus_common::LogErrorDetail {
                kind: "plugin_error".into(),
                code: Some(err.code.to_string()),
                message: err.message.clone(),
                exit_code: Some(1),
                signal: None,
                http_status: None,
                stderr_tail: None,
                cause: None,
            });
            r.data = Some(serde_json::json!({ "target": target }));
            r
        }
    };
    rec.duration_ms = Some(started.elapsed().as_millis() as i64);
    let _ = nexus_store::logs_db::append_emergency_spool(nexus_home, "cli", &[rec]);
}

pub async fn run(command: PluginCmd, json: bool) -> ExitCode {
    let nexus_home = nexus_common::resolve_nexus_home();
    let nexus_bin = resolve_nexus_bin();
    match command {
        PluginCmd::Add {
            source,
            sha256,
            no_enable,
            yes,
        } => {
            let started = std::time::Instant::now();
            let result = plugin_registry::add_plugin(
                &nexus_home,
                &source,
                sha256.as_deref(),
                no_enable,
                yes,
                &nexus_bin,
            )
            .await;
            log_plugin_cli_event(&nexus_home, "plugin.add", &source, started, &result);
            return finish_record(result, json);
        }
        PluginCmd::Enable { plugin_id, yes } => {
            let started = std::time::Instant::now();
            let result =
                plugin_registry::enable_plugin(&nexus_home, &plugin_id, yes, &nexus_bin).await;
            log_plugin_cli_event(&nexus_home, "plugin.enable", &plugin_id, started, &result);
            return finish_record(result, json);
        }
        PluginCmd::Disable { plugin_id } => {
            let started = std::time::Instant::now();
            let result =
                plugin_registry::disable_plugin(&nexus_home, &plugin_id, &nexus_bin).await;
            log_plugin_cli_event(&nexus_home, "plugin.disable", &plugin_id, started, &result);
            return finish_record(result, json);
        }
        PluginCmd::Remove {
            plugin_id,
            purge_data,
            yes: _,
        } => {
            let started = std::time::Instant::now();
            let result =
                plugin_registry::remove_plugin(&nexus_home, &plugin_id, purge_data, &nexus_bin)
                    .await;
            log_plugin_cli_event(&nexus_home, "plugin.remove", &plugin_id, started, &result);
            return finish_record(result, json);
        }
        PluginCmd::List => {
            let result = plugin_registry::list_plugins(&nexus_home);
            return match result {
                Ok(records) => {
                    if json {
                        render::print_json(&records);
                    } else if records.is_empty() {
                        render::print_human("No plugins installed.");
                    } else {
                        for rec in &records {
                            let sub = rec.manifest.cli_subcommand.as_deref().unwrap_or("-");
                            let caps = if rec.manifest.capabilities.is_empty() {
                                "-".to_string()
                            } else {
                                rec.manifest.capabilities.join(",")
                            };
                            render::print_human(&format!(
                                "{}  v{}  {}  cmd={}  caps=[{}]",
                                rec.id,
                                rec.manifest.version,
                                rec.state.as_str(),
                                sub,
                                caps
                            ));
                        }
                    }
                    ExitCode::SUCCESS
                }
                Err(err) => render::finish::<Vec<PluginRecord>>(Err(err), json),
            };
        }
        PluginCmd::Register {
            request_file,
            idempotency_key,
        } => {
            let result = register(request_file, idempotency_key).await;
            return render::finish(result, json);
        }
        PluginCmd::Status { plugin_id } => {
            if let Ok(Some(rec)) = plugin_registry::get_plugin(&nexus_home, &plugin_id) {
                if json {
                    render::print_json(&rec);
                } else {
                    render::print_human(&format!(
                        "{} {} (package {}, version {}, subcommand {})",
                        rec.id,
                        rec.state.as_str(),
                        rec.manifest.package,
                        rec.manifest.version,
                        rec.manifest.cli_subcommand.as_deref().unwrap_or("-"),
                    ));
                }
                return ExitCode::SUCCESS;
            }
            let client = match ReadClient::from_config().await {
                Ok(client) => client,
                Err(error) => return render::finish::<ProxyPluginStatus>(Err(error), json),
            };
            let status = match client.proxy_status(ProxyStatusRequest { plugin_id }).await {
                Ok(status) => status,
                Err(error) => return render::finish::<ProxyPluginStatus>(Err(error), json),
            };
            if json {
                render::print_json(&status);
            } else {
                match &status {
                    ProxyPluginStatus::Absent { error, .. }
                    | ProxyPluginStatus::Unavailable { error, .. } => {
                        render::print_human(&format!("{}: {}", error.code, error.message))
                    }
                    ProxyPluginStatus::Ready {
                        plugin_id,
                        registration,
                        health,
                        ..
                    } => render::print_human(&format!(
                        "{plugin_id} ready (package {}, interface {}, instance {})",
                        registration.package_version, health.interface_version, health.instance_id
                    )),
                }
            }
            if status.is_ready() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
    }
}

fn finish_record(result: Result<PluginRecord, ContractError>, json: bool) -> ExitCode {
    match result {
        Ok(rec) => {
            if json {
                render::print_json(&rec);
            } else {
                render::print_human(&format!(
                    "{} {} (v{})",
                    rec.id,
                    rec.state.as_str(),
                    rec.manifest.version
                ));
            }
            ExitCode::SUCCESS
        }
        Err(err) => render::finish::<PluginRecord>(Err(err), json),
    }
}

async fn register(
    request_file: String,
    idempotency_key: Option<String>,
) -> Result<PluginRegistration, ContractError> {
    use std::io::Read;
    let invalid = || ContractError {
        code: codes::INVALID_PARAMS,
        message: "invalid registration request".into(),
    };
    let mut bytes = Vec::new();
    if request_file == "-" {
        std::io::stdin()
            .take(65_537)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid())?;
    } else {
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(&request_file).map_err(|_| invalid())?;
        if !file.metadata().map_err(|_| invalid())?.is_file() {
            return Err(invalid());
        }
        file.take(65_537)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid())?;
    }
    if bytes.len() > 65_536 {
        return Err(invalid());
    }
    let request: RegisterPlugin = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    request.validate()?;
    let client = crate::cli::store_client::StoreClient::from_config().await?;
    client
        .command_with_idempotency(
            nexus_store::command_kinds::plugin::REGISTER,
            &request,
            idempotency_key,
        )
        .await
}

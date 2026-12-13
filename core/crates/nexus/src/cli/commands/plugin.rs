//! Read-only discovery of separately installed plugins. The CLI never opens the identity store.

use std::process::ExitCode;

use clap::Subcommand;
use nexus_contracts::{
    codes, ContractError, PluginRegistration, ProxyPluginStatus, ProxyStatusRequest, RegisterPlugin,
};

use crate::cli::{read_client::ReadClient, render};

#[derive(Subcommand, Debug)]
pub enum PluginCmd {
    /// Inspect operator registration and authenticated health without installing or starting it.
    Status { plugin_id: String },
    /// Register an explicitly selected package through the operator-authorized daemon.
    Register {
        #[arg(long)]
        request_file: String,
        #[arg(long)]
        idempotency_key: Option<String>,
    },
}

pub async fn run(command: PluginCmd, json: bool) -> ExitCode {
    let plugin_id = match command {
        PluginCmd::Status { plugin_id } => plugin_id,
        PluginCmd::Register {
            request_file,
            idempotency_key,
        } => {
            let result = register(request_file, idempotency_key).await;
            return render::finish(result, json);
        }
    };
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

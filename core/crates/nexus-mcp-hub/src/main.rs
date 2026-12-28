use std::process::ExitCode;

use clap::Parser;
use nexus_mcp_hub::cli::{run_cli, Cli};

#[tokio::main]
async fn main() -> ExitCode {
    nexus_mcp_hub::logging::init_global_logging();
    let cli = Cli::parse();
    run_cli(cli).await
}

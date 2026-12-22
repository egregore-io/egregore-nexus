use std::process::ExitCode;

use clap::Parser;
use nexus_mcp_hub::cli::{run_cli, Cli};

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    run_cli(cli).await
}

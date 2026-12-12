//! Shared Gateway bus entry point for the CLI and stdio MCP. No user-supplied URL or
//! caller identity: the operation is a closed set and the body is the Gateway wire object.

use std::io::Read;

use clap::{Args, ValueEnum};
use nexus_contracts::{codes, ContractError};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Operation {
    Register,
    Send,
    Receive,
    Ack,
    Nack,
    Create,
    Subscribe,
    Dlq,
}

impl Operation {
    pub(crate) fn token(&self) -> String {
        self.to_possible_value()
            .expect("public bus operation")
            .get_name()
            .to_string()
    }
}

#[derive(Debug, Args)]
pub struct BusArgs {
    /// Gateway operation. Use dlq with action list, peek, requeue, discard or expire.
    #[arg(value_enum)]
    operation: Operation,
    /// JSON object, or '-' to read it from stdin. Send takes a base64 payload and to
    /// (name or name@node) or channel. Example: nexus bus receive '{"name":"worker"}'
    request: String,
}

fn invalid(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: message.into(),
    }
}

impl BusArgs {
    pub(crate) async fn run(self) -> Result<Value, ContractError> {
        let mut input = self.request;
        if input == "-" {
            const MAX: u64 = 8 * 1024 * 1024;
            input.clear();
            std::io::stdin()
                .lock()
                .take(MAX + 1)
                .read_to_string(&mut input)
                .map_err(|err| invalid(format!("cannot read bus request: {err}")))?;
            if input.len() as u64 > MAX {
                return Err(invalid("bus request exceeds 8 MiB"));
            }
        }
        let body = serde_json::from_str(&input)
            .map_err(|err| invalid(format!("invalid bus request: {err}")))?;
        super::super::resolve_store_client()
            .await?
            .bus(self.operation, &body)
            .await
    }
}

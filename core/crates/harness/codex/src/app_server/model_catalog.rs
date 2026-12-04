//! The visible picker for the bound thread's provider on its initialized Codex connection.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{protocol::method, CodexAppServerClient, CodexRpcError};

pub(super) const SOURCE: &str = "codex.appserver.model/list";
const MAX_PAGES: usize = 64;
const MAX_OPTIONS: usize = 1024;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ModelOption {
    pub model_id: String,
    pub name: String,
    pub efforts: Vec<String>,
    pub effort_availability: &'static str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeOption {
    model: String,
    display_name: String,
    supported_reasoning_efforts: Vec<NativeEffort>,
    #[serde(default)]
    hidden: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeEffort {
    reasoning_effort: String,
}

pub(super) async fn list(
    client: &CodexAppServerClient,
    provider: Option<&str>,
) -> Result<Vec<ModelOption>, CodexRpcError> {
    let mut options = Vec::new();
    let mut ids = HashSet::new();
    let mut cursors = HashSet::new();
    let mut params = json!({"includeHidden": false, "limit":100});
    if let Some(provider) = provider {
        params["modelProvider"] = provider.into();
    }
    let invalid = || CodexRpcError::Decode("invalid or incomplete Codex model/list".into());
    for _ in 0..MAX_PAGES {
        let result = client.model_list_page(params.clone()).await?;
        let data = result["data"].as_array().ok_or_else(invalid)?;
        for entry in data {
            let option: NativeOption =
                serde_json::from_value(entry.clone()).map_err(|_| invalid())?;
            if option.hidden {
                continue;
            }
            if option.model.trim().is_empty()
                || !ids.insert(option.model.clone())
                || ids.len() > MAX_OPTIONS
            {
                return Err(invalid());
            }
            let efforts: Vec<String> = option
                .supported_reasoning_efforts
                .into_iter()
                .map(|item| item.reasoning_effort)
                .collect();
            let effort_availability = if !efforts.is_empty() {
                "available"
            } else {
                "unsupported"
            };
            options.push(ModelOption {
                model_id: option.model,
                name: option.display_name,
                efforts,
                effort_availability,
            });
        }
        match result.get("nextCursor") {
            Some(Value::Null) => return Ok(options),
            Some(Value::String(next)) if !next.is_empty() && cursors.insert(next.clone()) => {
                params["cursor"] = next.clone().into();
            }
            _ => return Err(invalid()),
        }
    }
    Err(CodexRpcError::Decode(format!(
        "{} exceeded page limit",
        method::MODEL_LIST
    )))
}

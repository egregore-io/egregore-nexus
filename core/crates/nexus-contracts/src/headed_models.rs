//! Model selection on an existing headed binding. A request carries no prompt.

use serde::{Deserialize, Deserializer, Serialize};
use typeshare::typeshare;

pub const QUEUE_MODEL_SWITCH: &str = "_nexus/session/queue_model_switch";

#[typeshare]
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueuedModelSwitchParams {
    pub session_id: String,
    #[serde(deserialize_with = "token")]
    pub model_id: String,
    #[serde(
        default,
        deserialize_with = "optional_token",
        skip_serializing_if = "Option::is_none"
    )]
    pub effort: Option<String>,
}

fn token<'de, D: Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    let value = String::deserialize(input)?;
    if value.is_empty()
        || value.len() > 1024
        || value.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(serde::de::Error::custom(
            "expected one nonempty model or effort identifier",
        ));
    }
    Ok(value)
}

fn optional_token<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    token(input).map(Some)
}

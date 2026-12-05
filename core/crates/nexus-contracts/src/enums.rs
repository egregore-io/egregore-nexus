//! Shared closed enums used across the contract surface. All serialize as their
//! lowercase token (matching the spec wire values) and map to TS string-literal unions.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

/// Sender/recipient kind. `app` = the human/web client session (backend §4 `sessions.kind`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Agent,
    Human,
    Notification,
    App,
}

/// Where an entity originates. This is deliberately parallel to [`Kind`]: the nature vocabulary
/// remains closed while locality can be carried independently across wire and storage seams.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum Locality {
    #[default]
    Local,
    External,
    Trusted,
}

/// Message scope (the one `to` contract resolves into one of these).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    Dm,
    Thread,
    Topic,
}

/// Privilege tier (overview §5). The human user sits above tiers and is not represented here.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Agent,
    Admin,
}

/// Agent-session access grant role. `viewer` may observe; `coOwner` may observe and delegate.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum AgentAccessRole {
    Viewer,
    CoOwner,
}

/// Presence state (backend §8).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Presence {
    Online,
    Busy,
    Offline,
    NeedsSetup,
    NotResponding,
}

/// Per-recipient delivery state machine (backend §2.1 / §4 `in_flight.state`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DeliveryState {
    Pending,
    Notified,
    Delivered,
    Acked,
}

/// Per-agent automatic reply policy applied on bus-triggered turn completion (`T-954`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AutoReplyMode {
    Off,
    Humans,
    All,
}

impl AutoReplyMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Humans => "humans",
            Self::All => "all",
        }
    }

    pub fn parse(token: &str) -> Option<Self> {
        match token.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "humans" => Some(Self::Humans),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    pub const fn default_for_headless(headless: bool) -> Self {
        if headless {
            Self::Humans
        } else {
            Self::Off
        }
    }
}

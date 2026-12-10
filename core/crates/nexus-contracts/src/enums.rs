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
///
/// `System` (T-898, Earl 12-10) is the tier of an SDK program's system identity. It is separate
/// from `Agent` and `Admin`: it has the message-path reach an admin has (any thread, DMs across
/// policy groups) but none of the admin commands. Only `local.system.ensure` creates it; an
/// ordinary registration or a tier grant can never claim it.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Agent,
    Admin,
    System,
}

impl Tier {
    /// The stored and wire token (`agent` | `admin` | `system`).
    pub const fn token(self) -> &'static str {
        match self {
            Tier::Agent => "agent",
            Tier::Admin => "admin",
            Tier::System => "system",
        }
    }

    /// Parse a stored token. Unknown values are `None`; callers that read storage fall back to
    /// `Agent` (least privilege) with [`Tier::from_stored`].
    pub fn from_token(token: &str) -> Option<Tier> {
        match token {
            "agent" => Some(Tier::Agent),
            "admin" => Some(Tier::Admin),
            "system" => Some(Tier::System),
            _ => None,
        }
    }

    /// Parse a stored token, falling back to `Agent` (least privilege) for anything unknown.
    pub fn from_stored(token: &str) -> Tier {
        Tier::from_token(token).unwrap_or(Tier::Agent)
    }

    /// The user's reach across agents without membership or an access grant: post to any thread,
    /// DM across policy groups, manage threads, read child streams and observe or control other
    /// agents' sessions. Admin has it; so does a system identity (Earl 12-10, list A). It is never
    /// an admin command: `System` still fails every admin gate. The one place this rule lives,
    /// so T-1234 step 2(b) moves it as a single change.
    pub const fn has_user_reach(self) -> bool {
        matches!(self, Tier::Admin | Tier::System)
    }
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

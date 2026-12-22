//! Shared closed enums used across the contract surface. All serialize as their
//! lowercase token (matching the spec wire values) and map to TS string-literal unions.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

/// Sender/recipient kind (T-940).
///
/// Canonical closed vocabulary: `agent | human | system`. Legacy `notification` (maps to `system`)
/// and `app` (maps to `human` with `via` naming the client) remain readable for one release.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Agent,
    Human,
    System,
    Notification,
    App,
}

impl Kind {
    /// Wire/storage lowercase token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Kind::Agent => "agent",
            Kind::Human => "human",
            Kind::System => "system",
            Kind::Notification => "notification",
            Kind::App => "app",
        }
    }

    /// Canonical T-940 kind (`agent | human | system`), mapping legacy `notification -> system`
    /// and `app -> human`.
    pub const fn canonical(self) -> Self {
        match self {
            Kind::Agent => Kind::Agent,
            Kind::Human | Kind::App => Kind::Human,
            Kind::System | Kind::Notification => Kind::System,
        }
    }

    /// True for canonical `system` and legacy `notification` senders.
    pub const fn is_system(self) -> bool {
        matches!(self, Kind::System | Kind::Notification)
    }

    /// True for canonical `human` and legacy `app` senders.
    pub const fn is_human(self) -> bool {
        matches!(self, Kind::Human | Kind::App)
    }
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
/// `System` (system tier invariant) is the tier of an SDK program's system identity. It is separate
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
    QuotaExhausted,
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

/// Per-agent default approval mode (`T-1234`), applied on every launch, resume and headed/headless
/// switch through the harness's own flag or ACP `session/set_mode`. Unset keeps each harness's
/// historical default.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalMode {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "accept-edits")]
    AcceptEdits,
    #[serde(rename = "ask")]
    Ask,
    #[serde(rename = "skip-all")]
    SkipAll,
}

impl ApprovalMode {
    pub const ALL: [Self; 4] = [Self::Auto, Self::AcceptEdits, Self::Ask, Self::SkipAll];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::AcceptEdits => "accept-edits",
            Self::Ask => "ask",
            Self::SkipAll => "skip-all",
        }
    }

    /// Case-insensitive; `_` and `-` are interchangeable (`Accept_Edits` == `accept-edits`).
    pub fn parse(token: &str) -> Option<Self> {
        match token.trim().to_ascii_lowercase().replace('_', "-").as_str() {
            "auto" => Some(Self::Auto),
            "accept-edits" => Some(Self::AcceptEdits),
            "ask" => Some(Self::Ask),
            "skip-all" => Some(Self::SkipAll),
            _ => None,
        }
    }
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

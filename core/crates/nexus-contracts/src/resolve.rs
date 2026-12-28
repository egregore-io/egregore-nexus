//! The identity directory: a name (or an exact ID) becomes one route, or the choices.
//!
//! The daemon answers `identities.resolve` and `identities.list` with what exists on this computer.
//! The Gateway routes `GET /api/v1/identities/resolve` and `GET /api/v1/identities` add what linked
//! computers already share and decide the answer. Group and topic names are their own IDs.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

/// What a name can stand for.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NameKind {
    Person,
    Agent,
    Thread,
    Group,
    Topic,
}

impl NameKind {
    pub fn token(self) -> &'static str {
        match self {
            NameKind::Person => "person",
            NameKind::Agent => "agent",
            NameKind::Thread => "thread",
            NameKind::Group => "group",
            NameKind::Topic => "topic",
        }
    }
}

/// The two identities that are asked for by role instead of by name.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResolveSubject {
    /// The authenticated caller itself.
    Caller,
    /// The owner of this computer.
    Operator,
}

/// `identities.resolve` parameters: exactly one of `name`, `id` and `subject`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResolveRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Looked up among IDs only, never among names. Groups and topics need `kind` as well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Narrow a name or an ID to one kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<NameKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<ResolveSubject>,
}

/// One identity on this computer.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocalNameMatch {
    pub id: String,
    pub kind: NameKind,
    pub name: String,
}

/// `identities.resolve` result: every match on this computer, never a chosen one.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocalNameMatches {
    pub matches: Vec<LocalNameMatch>,
    /// The input was the ID of the one match, not a name.
    pub exact_id: bool,
}

/// `identities.list` parameters.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LocalIdentityListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<NameKind>,
}

/// `identities.list` result: everything `identities.resolve` can find on this computer.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocalIdentityList {
    pub identities: Vec<LocalNameMatch>,
}

/// The computer an identity lives on. `id` is the node UUID; `name` is only its label here.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NameNode {
    /// Absent only when the computer's own node ID could not be determined.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub local: bool,
}

/// The way to one identity: `node.id`, `kind` and `id` identify it, `name` is for display. Callers
/// keep it whole and send to it without looking the name up again.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NameRoute {
    pub id: String,
    pub kind: NameKind,
    pub name: String,
    pub node: NameNode,
}

#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NameResolutionStatus {
    /// `route` leads to the one identity.
    Found,
    /// `choices` holds every known identity the name fits.
    Ambiguous,
    /// Nothing known fits. It is certain only when `notChecked` is empty.
    NotFound,
}

#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NameNotCheckedReason {
    /// The linked computer cannot be reached now; only what it last shared was searched.
    Unreachable,
    /// The name may be that computer's owner, whose ID the link does not share.
    PersonIdNotShared,
}

/// A linked computer that could not answer fully.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NameNotChecked {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub local: bool,
    pub reason: NameNotCheckedReason,
}

/// `GET /api/v1/identities/resolve` result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NameResolution {
    pub status: NameResolutionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<NameRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choices: Option<Vec<NameRoute>>,
    pub not_checked: Vec<NameNotChecked>,
}

/// `GET /api/v1/identities` result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IdentityList {
    pub identities: Vec<NameRoute>,
    /// Computers of which only the last shared identities are listed.
    pub not_checked: Vec<NameNotChecked>,
}

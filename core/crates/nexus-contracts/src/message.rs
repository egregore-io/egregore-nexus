//! The canonical message record + provenance (backend §4 `messages`, §6 provenance).
//!
//! Provenance is two things at once (backend §1 non-goals): the in-band `<nexus …>` tag
//! attributes the agent keys off (`from`/`kind`/`thread`/`topic`), AND a separately stored
//! cryptographic sender stamp recorded for audit (never injected in-band). Both live here so
//! the UI/audit can read the stamp while the daemon renders the tag.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::enums::{Kind, Locality, Scope};
use crate::ids::{MessageId, ProjectId, ThreadId, TopicId};

/// Cryptographic, verifiable sender stamp stored on every message (backend §1).
/// Not injected in-band; queryable for UI/audit/dispute.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProvenanceStamp {
    /// Signature algorithm, e.g. "ed25519".
    pub algo: String,
    /// Base64/hex signature over the canonical message bytes.
    pub signature: String,
    /// Unix epoch millis when the stamp was produced.
    #[typeshare(serialized_as = "number")]
    pub signed_at: i64,
}

/// Provenance: the in-band tag attributes + the optional stored crypto stamp.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Provenance {
    /// Sender name (the `from` attr of `<nexus …>`).
    pub from: String,
    /// `agent` | `human` | `system` (legacy: `notification` | `app`) — verified by daemon.
    pub kind: Kind,
    /// Entity origin, independent of its closed nature. Legacy messages default to local.
    #[serde(default)]
    pub locality: Locality,
    /// Provider or policy-defined access label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    /// Verified surface/transport the message arrived through (T-940: `cli`, `cli-script`,
    /// `systemd`, `mcp-hub`, `gateway`, `lens`, `webconsole`, `device`, `peer`, `notify`, …).
    /// Stamped by the daemon from verified caller proof; never client-supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// Originating node identifier (`local` or remote peer node id), parallel to `locality` (T-940).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Thread NAME (omitted for DMs) — the `thread` attr.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    /// Topic name for pub/sub — the `topic` attr.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// Stored crypto stamp (audit only; never in-band). `None` until stamped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stamp: Option<ProvenanceStamp>,
}

/// Relay provenance metadata carried on messages relayed by a first-party surface
/// (for example the Action Board relaying an operator's comment as a DM, `T-1734`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MessageRelay {
    /// Relay surface identifier (e.g. `"action-board"`).
    pub source: String,
    /// Discussion reference on the relaying surface (e.g. `"D-118/TH-617"`).
    pub thread: String,
    /// Display name of the author whose comment is being relayed.
    pub author: String,
}

/// The canonical, immutable message record (one per send, even on fan-out).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: MessageId,
    pub project: ProjectId,
    /// Sender name (`messages.from_name`).
    pub from: String,
    pub scope: Scope,
    /// Resolved internal thread id (hidden from agents; present for thread scope).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
    /// Resolved topic id (present for topic scope).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<TopicId>,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub provenance: Provenance,
    /// Unix epoch millis.
    #[typeshare(serialized_as = "number")]
    pub created_at: i64,
    /// True when emitted by the daemon auto-reply engine (`T-954`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_reply: bool,
    /// Present when this message was relayed by an upstream surface such as the Action Board (`T-1734`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<MessageRelay>,
}

/// Daemon-verified message provenance overrides threaded from verified IPC peer proof into the
/// bus commit seam (T-940 / T-1225). Never deserialized from untrusted caller params.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedMessageProvenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<Kind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// The plugin whose program sent the message, as the process that called shows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin: Option<String>,
}

/// `read` request — fetch a full message by id (used to pull a truncated batch body,
/// backend §2.3.1; returns the full `Message`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ReadRequest {
    pub id: MessageId,
}

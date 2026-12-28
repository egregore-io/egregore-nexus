//! Freeform metadata bags for core Nexus entities.
//!
//! Metadata is intentionally opaque to the bus. Authenticated callers may attach arbitrary JSON
//! to core entities for launch tooling, UI hints, and integration state without changing the
//! entity's routing or authorization semantics.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::ids::MessageId;

/// Core entity families that support an opaque metadata JSON bag.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum MetadataEntityKind {
    Message,
    Session,
    Thread,
    Agent,
}

/// Set, replace, or merge-patch the metadata bag for one globally stable entity.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MetadataSetRequest {
    pub entity: MetadataEntityKind,
    /// Entity id. For threads and agents this may be the public name; messages/sessions use ids.
    pub id: String,
    /// Optional explicit selector kind for threads (`"id"` or `"name"`). When omitted, untyped
    /// selectors refuse ambiguous id-vs-name collisions.
    #[serde(default, alias = "id_kind", skip_serializing_if = "Option::is_none")]
    pub id_kind: Option<String>,
    /// Opaque JSON payload. For agents this is an RFC 7396 JSON Merge Patch by default unless `replace` is `true`.
    pub metadata: serde_json::Value,
    /// Optional optimistic concurrency revision fence (`If-Match` / `expectedRevision`).
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(
        default,
        alias = "expected_revision",
        skip_serializing_if = "Option::is_none"
    )]
    pub expected_revision: Option<i64>,
    /// Optional full-replace opt-in; agent metadata writes default to RFC 7396 JSON Merge Patch when omitted or `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace: Option<bool>,
}

/// Read request for one entity metadata bag.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MetadataGetRequest {
    pub entity: MetadataEntityKind,
    pub id: String,
    /// Optional explicit selector kind for threads (`"id"` or `"name"`). When omitted, untyped
    /// selectors refuse ambiguous id-vs-name collisions.
    #[serde(default, alias = "id_kind", skip_serializing_if = "Option::is_none")]
    pub id_kind: Option<String>,
}

/// Metadata response for REST and command-intent callers.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MetadataResponse {
    pub entity: MetadataEntityKind,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub metadata: serde_json::Value,
    #[typeshare(serialized_as = "number")]
    #[serde(default)]
    pub revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
}

/// Idempotent recursive metadata merge produced by one completed hook invocation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MessageMetadataMergeRequest {
    pub message_id: MessageId,
    pub invocation_id: String,
    #[typeshare(serialized_as = "Record<string, unknown>")]
    pub metadata: serde_json::Map<String, serde_json::Value>,
}

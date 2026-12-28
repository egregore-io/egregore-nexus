//! Built-in `nexus_bus` MCP provider hosted in-process inside `nexus-mcp-hub`.
//!
//! Exposes the 11 Nexus bus tools under bare wire names (`dm`, `post`, `reply`, `publish`,
//! `members`, `rename`, `threads`, `history`, `read`, `search`, `inbox`) while also supporting
//! `nexus_bus__<tool>` alias routing via [`crate::types::parse_wire_tool_name`].
//!
//! Caller identity is derived strictly from `req.caller` (`VerifiedCaller`); any caller-supplied
//! `from` argument is ignored.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::broker::{
    BrokerClient, BusDmRequest, BusHistoryRequest, BusInboxRequest, BusPostRequest,
    BusPublishRequest, BusReplyRequest, BusSearchRequest,
};
use crate::types::{
    HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest, ToolEffect, ToolSpec,
    BUILTIN_BUS_PROVIDER_ID, DEFAULT_TOOL_TIMEOUT_MS,
};

/// In-process provider serving the Nexus message bus tools over a [`BrokerClient`].
pub struct NexusBusProvider {
    broker: Arc<dyn BrokerClient>,
}

impl NexusBusProvider {
    pub fn new(broker: Arc<dyn BrokerClient>) -> Self {
        Self { broker }
    }

    pub fn tool_specs() -> Vec<ToolSpec> {
        vec![
            bus_tool(
                "dm",
                "Send a private direct message to another agent or human by name.",
                ToolEffect::Write,
                "mcp:nexus_bus/dm",
                json!({
                    "type": "object",
                    "required": ["to", "message"],
                    "properties": {
                        "to": { "type": "string", "description": "The name of the recipient." },
                        "message": { "type": "string", "description": "The message body to send." },
                        "summary": { "type": "string", "description": "Optional short summary line for indexing." }
                    }
                }),
            ),
            bus_tool(
                "post",
                "Post a message to a named thread, fanning out to all thread members.",
                ToolEffect::Write,
                "mcp:nexus_bus/post",
                json!({
                    "type": "object",
                    "required": ["thread", "message"],
                    "properties": {
                        "thread": { "type": "string", "description": "The thread name to post to." },
                        "message": { "type": "string", "description": "The message body." },
                        "summary": { "type": "string", "description": "Optional short summary line for indexing." },
                        "mention": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Names to soft-highlight in the thread."
                        }
                    }
                }),
            ),
            bus_tool(
                "reply",
                "Reply into the current conversation context (context-aware; no target required).",
                ToolEffect::Write,
                "mcp:nexus_bus/reply",
                json!({
                    "type": "object",
                    "required": ["message"],
                    "properties": {
                        "message": { "type": "string", "description": "The reply body." },
                        "summary": { "type": "string", "description": "Optional short summary line for indexing." },
                        "mention": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Names to soft-highlight."
                        }
                    }
                }),
            ),
            bus_tool(
                "publish",
                "Publish a message to a topic (pub/sub fan-out to all subscribers).",
                ToolEffect::Write,
                "mcp:nexus_bus/publish",
                json!({
                    "type": "object",
                    "required": ["topic", "message"],
                    "properties": {
                        "topic": { "type": "string", "description": "The topic name to publish to." },
                        "message": { "type": "string", "description": "The message body." },
                        "summary": { "type": "string", "description": "Optional short summary line." }
                    }
                }),
            ),
            bus_tool(
                "members",
                "List the current members (agents and humans) on the bus.",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({ "type": "object", "properties": {} }),
            ),
            bus_tool(
                "rename",
                "Change your OWN name on the bus (rename yourself).",
                ToolEffect::Write,
                "mcp:nexus_bus/rename",
                json!({
                    "type": "object",
                    "required": ["name"],
                    "properties": {
                        "name": { "type": "string", "description": "Your new name." }
                    }
                }),
            ),
            bus_tool(
                "threads",
                "List all threads visible to the caller.",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({ "type": "object", "properties": {} }),
            ),
            bus_tool(
                "history",
                "Fetch chronological message history. Scope to a thread, DM partner, or topic.",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({
                    "type": "object",
                    "properties": {
                        "thread": { "type": "string", "description": "Restrict to a named thread." },
                        "with": { "type": "string", "description": "Restrict to a DM conversation with this name." },
                        "topic": { "type": "string", "description": "Restrict to a topic feed." },
                        "limit": { "type": "integer", "description": "Maximum number of entries to return." }
                    }
                }),
            ),
            bus_tool(
                "read",
                "Fetch one full committed message by id, including bodies truncated by the drain view.",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "The Nexus message id to read." }
                    }
                }),
            ),
            bus_tool(
                "search",
                "Search messages in the caller's scope (DMs, threads, subscriptions).",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({
                    "type": "object",
                    "required": ["query"],
                    "properties": {
                        "query": { "type": "string", "description": "The search query string." },
                        "mode": {
                            "type": "string",
                            "enum": ["fts", "semantic", "hybrid"],
                            "description": "Search engine: fts, semantic, or hybrid (default: hybrid)."
                        },
                        "limit": { "type": "integer", "description": "Maximum number of hits to return." },
                        "thread": { "type": "string", "description": "Restrict to a named thread." },
                        "with": { "type": "string", "description": "Restrict to a DM conversation with this name." }
                    }
                }),
            ),
            bus_tool(
                "inbox",
                "Drain queued bus messages (held-receive window) for standalone/external MCP clients only. Daemon-managed agents receive bus messages automatically inside <nexus ...> tags and must not call inbox.",
                ToolEffect::Read,
                "mcp:nexus_bus/read",
                json!({
                    "type": "object",
                    "properties": {
                        "timeout_ms": { "type": "integer", "description": "Held-receive window in milliseconds." },
                        "max": { "type": "integer", "description": "Maximum number of messages to drain in one call." }
                    }
                }),
            ),
        ]
    }
}

fn bus_tool(
    id: &str,
    description: &str,
    effect: ToolEffect,
    scope: &str,
    input_schema: Value,
) -> ToolSpec {
    ToolSpec {
        id: id.to_string(),
        wire_name: id.to_string(),
        provider_id: BUILTIN_BUS_PROVIDER_ID.to_string(),
        title: None,
        description: description.to_string(),
        input_schema,
        output_schema: None,
        effect,
        annotations: None,
        resource_scope: Some(scope.to_string()),
        timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
    }
}

fn arg_str(args: &Value, key: &str) -> Option<String> {
    args.as_object()
        .and_then(|o| o.get(key))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

fn arg_u32(args: &Value, key: &str) -> Option<u32> {
    args.as_object()
        .and_then(|o| o.get(key))
        .and_then(|v| v.as_u64())
        .map(|n| n as u32)
}

fn arg_u64(args: &Value, key: &str) -> Option<u64> {
    args.as_object()
        .and_then(|o| o.get(key))
        .and_then(|v| v.as_u64())
}

fn arg_str_vec(args: &Value, key: &str) -> Vec<String> {
    args.as_object()
        .and_then(|o| o.get(key))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|e| e.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn req_str(args: &Value, tool: &str, key: &str) -> Result<String, HubError> {
    arg_str(args, key).ok_or_else(|| {
        HubError::InvalidArguments(format!("{tool} requires string argument '{key}'"))
    })
}

#[async_trait]
impl McpProvider for NexusBusProvider {
    fn id(&self) -> &str {
        BUILTIN_BUS_PROVIDER_ID
    }

    fn display_name(&self) -> &str {
        "Nexus Bus"
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::Builtin
    }

    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        Some(Self::tool_specs())
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        Ok(Self::tool_specs())
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        let a = &req.arguments;
        let value = match req.tool_id.as_str() {
            "dm" => {
                self.broker
                    .dm(
                        &req.caller,
                        BusDmRequest {
                            to: req_str(a, "dm", "to")?,
                            message: req_str(a, "dm", "message")?,
                            summary: arg_str(a, "summary"),
                            idempotency_key: req.idempotency_key,
                        },
                    )
                    .await?
            }
            "post" => {
                self.broker
                    .post(
                        &req.caller,
                        BusPostRequest {
                            thread: req_str(a, "post", "thread")?,
                            message: req_str(a, "post", "message")?,
                            summary: arg_str(a, "summary"),
                            mention: arg_str_vec(a, "mention"),
                            idempotency_key: req.idempotency_key,
                        },
                    )
                    .await?
            }
            "reply" => {
                self.broker
                    .reply(
                        &req.caller,
                        BusReplyRequest {
                            message: req_str(a, "reply", "message")?,
                            summary: arg_str(a, "summary"),
                            mention: arg_str_vec(a, "mention"),
                            idempotency_key: req.idempotency_key,
                        },
                    )
                    .await?
            }
            "publish" => {
                self.broker
                    .publish(
                        &req.caller,
                        BusPublishRequest {
                            topic: req_str(a, "publish", "topic")?,
                            message: req_str(a, "publish", "message")?,
                            summary: arg_str(a, "summary"),
                            idempotency_key: req.idempotency_key,
                        },
                    )
                    .await?
            }
            "members" => self.broker.members(&req.caller).await?,
            "rename" => {
                let name = req_str(a, "rename", "name")?;
                self.broker.rename(&req.caller, &name).await?
            }
            "threads" => self.broker.threads(&req.caller).await?,
            "history" => {
                self.broker
                    .history(
                        &req.caller,
                        BusHistoryRequest {
                            thread: arg_str(a, "thread"),
                            with: arg_str(a, "with"),
                            topic: arg_str(a, "topic"),
                            limit: arg_u32(a, "limit"),
                        },
                    )
                    .await?
            }
            "read" => {
                let id = req_str(a, "read", "id")?;
                self.broker.read(&req.caller, &id).await?
            }
            "search" => {
                self.broker
                    .search(
                        &req.caller,
                        BusSearchRequest {
                            query: req_str(a, "search", "query")?,
                            mode: arg_str(a, "mode"),
                            limit: arg_u32(a, "limit"),
                            thread: arg_str(a, "thread"),
                            with: arg_str(a, "with"),
                        },
                    )
                    .await?
            }
            "inbox" => {
                self.broker
                    .inbox(
                        &req.caller,
                        BusInboxRequest {
                            timeout_ms: arg_u64(a, "timeout_ms"),
                            max: arg_u32(a, "max"),
                        },
                    )
                    .await?
            }
            other => return Err(HubError::UnknownTool(other.to_string())),
        };
        Ok(ToolCallOutcome::ok_json(value))
    }
}

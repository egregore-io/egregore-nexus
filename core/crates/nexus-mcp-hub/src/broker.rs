//! Broker client abstraction (`BrokerClient`) and pre-envelope-v2 in-memory stub (`StubBrokerClient`).
//!
//! Per the architecture decision, Slice 2A develops behind a clean `BrokerClient` seam so
//! built-in `nexus_bus` tools execute strictly under `VerifiedCaller` without coupling the hub
//! crate to daemon-internal store tables. Swapping to live envelope-v2 broker RPCs in Slice 2E
//! only requires a new `BrokerClient` implementation.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::tokens::ForwardProofStore;
use crate::types::{HubError, VerifiedCaller};

/// Request for `dm`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusDmRequest {
    pub to: String,
    pub message: String,
    pub summary: Option<String>,
    pub idempotency_key: Option<String>,
}

/// Request for `post`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusPostRequest {
    pub thread: String,
    pub message: String,
    pub summary: Option<String>,
    #[serde(default)]
    pub mention: Vec<String>,
    pub idempotency_key: Option<String>,
}

/// Request for `reply`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusReplyRequest {
    pub message: String,
    pub summary: Option<String>,
    #[serde(default)]
    pub mention: Vec<String>,
    pub idempotency_key: Option<String>,
}

/// Request for `publish`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusPublishRequest {
    pub topic: String,
    pub message: String,
    pub summary: Option<String>,
    pub idempotency_key: Option<String>,
}

/// Request for `history`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusHistoryRequest {
    pub thread: Option<String>,
    pub with: Option<String>,
    pub topic: Option<String>,
    pub limit: Option<u32>,
}

/// Request for `search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusSearchRequest {
    pub query: String,
    pub mode: Option<String>,
    pub limit: Option<u32>,
    pub thread: Option<String>,
    pub with: Option<String>,
}

/// Request for `inbox`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusInboxRequest {
    pub timeout_ms: Option<u64>,
    pub max: Option<u32>,
}

/// Operational backing mode of a [`BrokerClient`].
///
/// Consumers MUST check `brokerMode` before cutting over live bus traffic away from legacy
/// `nexus-bus` so an in-memory development stub can never silently swallow production messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerMode {
    Stub,
    Live,
}

impl BrokerMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            BrokerMode::Stub => "stub",
            BrokerMode::Live => "live",
        }
    }
}

/// Broker seam used by the built-in `nexus_bus` provider.
///
/// Every method receives the hub-verified `&VerifiedCaller`; implementations MUST attribute all
/// writes and scope all reads to `caller` and NEVER trust caller-supplied `from` fields.
#[async_trait]
pub trait BrokerClient: Send + Sync {
    fn broker_mode(&self) -> BrokerMode;
    /// Optional shared forwarding proof store used when forwarding Gateway-owned bus reads.
    fn forward_proofs(&self) -> Option<Arc<ForwardProofStore>> {
        None
    }
    async fn dm(&self, caller: &VerifiedCaller, req: BusDmRequest) -> Result<Value, HubError>;
    async fn post(&self, caller: &VerifiedCaller, req: BusPostRequest) -> Result<Value, HubError>;
    async fn reply(&self, caller: &VerifiedCaller, req: BusReplyRequest) -> Result<Value, HubError>;
    async fn publish(
        &self,
        caller: &VerifiedCaller,
        req: BusPublishRequest,
    ) -> Result<Value, HubError>;
    async fn members(&self, caller: &VerifiedCaller) -> Result<Value, HubError>;
    async fn rename(&self, caller: &VerifiedCaller, new_name: &str) -> Result<Value, HubError>;
    async fn threads(&self, caller: &VerifiedCaller) -> Result<Value, HubError>;
    async fn history(
        &self,
        caller: &VerifiedCaller,
        req: BusHistoryRequest,
    ) -> Result<Value, HubError>;
    async fn read(&self, caller: &VerifiedCaller, message_id: &str) -> Result<Value, HubError>;
    async fn search(
        &self,
        caller: &VerifiedCaller,
        req: BusSearchRequest,
    ) -> Result<Value, HubError>;
    async fn inbox(&self, caller: &VerifiedCaller, req: BusInboxRequest)
        -> Result<Value, HubError>;
}

/// Recorded message in [`StubBrokerClient`] for tests and pre-envelope-v2 local operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StubMessage {
    pub message_id: String,
    pub kind: String,
    pub from: String,
    pub from_agent_id: String,
    pub from_session_id: String,
    pub target: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mention: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Default)]
struct StubState {
    messages: Vec<StubMessage>,
    threads: BTreeSet<String>,
    /// `agent_id` -> display name
    members: HashMap<String, String>,
    /// `idempotency_key` -> committed `message_id`
    idempotency: HashMap<String, String>,
    /// `agent_name` -> queued inbox message indices
    inboxes: HashMap<String, Vec<StubMessage>>,
}

/// In-memory [`BrokerClient`] stub supporting idempotent sends, caller attribution, threads,
/// history, read, search, rename, and inbox drain.
pub struct StubBrokerClient {
    state: RwLock<StubState>,
}

impl Default for StubBrokerClient {
    fn default() -> Self {
        Self::new()
    }
}

impl StubBrokerClient {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(StubState::default()),
        }
    }

    /// Snapshot all recorded stub messages (for unit/integration test assertions).
    pub fn messages(&self) -> Vec<StubMessage> {
        self.state
            .read()
            .expect("stub broker lock poisoned")
            .messages
            .clone()
    }

    fn record_send(
        &self,
        caller: &VerifiedCaller,
        kind: &str,
        target: String,
        body: String,
        summary: Option<String>,
        mention: Vec<String>,
        idempotency_key: Option<String>,
    ) -> Value {
        let mut guard = self.state.write().expect("stub broker lock poisoned");
        let sender_name = guard
            .members
            .entry(caller.agent_id.clone())
            .or_insert_with(|| caller.name.clone())
            .clone();

        if let Some(ref key) = idempotency_key {
            if let Some(existing_id) = guard.idempotency.get(key) {
                return json!({
                    "messageId": existing_id,
                    "from": sender_name,
                    "deduplicated": true,
                });
            }
        }

        let message_id = format!("m_{}", Uuid::new_v4().simple());
        if kind == "post" {
            guard.threads.insert(target.clone());
        }
        let msg = StubMessage {
            message_id: message_id.clone(),
            kind: kind.to_string(),
            from: sender_name.clone(),
            from_agent_id: caller.agent_id.clone(),
            from_session_id: caller.session_id.clone(),
            target: target.clone(),
            body,
            summary,
            mention,
            idempotency_key: idempotency_key.clone(),
        };
        if let Some(key) = idempotency_key {
            guard.idempotency.insert(key, message_id.clone());
        }
        if kind == "dm" {
            guard.inboxes.entry(target).or_default().push(msg.clone());
        }
        guard.messages.push(msg);

        json!({
            "messageId": message_id,
            "from": sender_name,
        })
    }
}

#[async_trait]
impl BrokerClient for StubBrokerClient {
    fn broker_mode(&self) -> BrokerMode {
        BrokerMode::Stub
    }

    async fn dm(&self, caller: &VerifiedCaller, req: BusDmRequest) -> Result<Value, HubError> {
        if req.to.trim().is_empty() {
            return Err(HubError::InvalidArguments("dm requires non-empty 'to'".into()));
        }
        if req.message.is_empty() {
            return Err(HubError::InvalidArguments(
                "dm requires non-empty 'message'".into(),
            ));
        }
        Ok(self.record_send(
            caller,
            "dm",
            req.to,
            req.message,
            req.summary,
            Vec::new(),
            req.idempotency_key,
        ))
    }

    async fn post(&self, caller: &VerifiedCaller, req: BusPostRequest) -> Result<Value, HubError> {
        if req.thread.trim().is_empty() {
            return Err(HubError::InvalidArguments(
                "post requires non-empty 'thread'".into(),
            ));
        }
        if req.message.is_empty() {
            return Err(HubError::InvalidArguments(
                "post requires non-empty 'message'".into(),
            ));
        }
        Ok(self.record_send(
            caller,
            "post",
            req.thread,
            req.message,
            req.summary,
            req.mention,
            req.idempotency_key,
        ))
    }

    async fn reply(
        &self,
        caller: &VerifiedCaller,
        req: BusReplyRequest,
    ) -> Result<Value, HubError> {
        if req.message.is_empty() {
            return Err(HubError::InvalidArguments(
                "reply requires non-empty 'message'".into(),
            ));
        }
        Ok(self.record_send(
            caller,
            "reply",
            "context".to_string(),
            req.message,
            req.summary,
            req.mention,
            req.idempotency_key,
        ))
    }

    async fn publish(
        &self,
        caller: &VerifiedCaller,
        req: BusPublishRequest,
    ) -> Result<Value, HubError> {
        if req.topic.trim().is_empty() {
            return Err(HubError::InvalidArguments(
                "publish requires non-empty 'topic'".into(),
            ));
        }
        if req.message.is_empty() {
            return Err(HubError::InvalidArguments(
                "publish requires non-empty 'message'".into(),
            ));
        }
        Ok(self.record_send(
            caller,
            "publish",
            req.topic,
            req.message,
            req.summary,
            Vec::new(),
            req.idempotency_key,
        ))
    }

    async fn members(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        let mut guard = self.state.write().expect("stub broker lock poisoned");
        guard
            .members
            .entry(caller.agent_id.clone())
            .or_insert_with(|| caller.name.clone());
        let list: Vec<Value> = guard
            .members
            .iter()
            .map(|(id, name)| json!({ "agentId": id, "name": name, "online": true }))
            .collect();
        Ok(json!({ "members": list }))
    }

    async fn rename(&self, caller: &VerifiedCaller, new_name: &str) -> Result<Value, HubError> {
        let trimmed = new_name.trim();
        if trimmed.is_empty() {
            return Err(HubError::InvalidArguments(
                "rename requires non-empty 'name'".into(),
            ));
        }
        let mut guard = self.state.write().expect("stub broker lock poisoned");
        if guard
            .members
            .iter()
            .any(|(id, existing)| id != &caller.agent_id && existing == trimmed)
        {
            return Err(HubError::InvalidArguments(format!(
                "name '{trimmed}' is already taken"
            )));
        }
        let previous = guard
            .members
            .insert(caller.agent_id.clone(), trimmed.to_string())
            .unwrap_or_else(|| caller.name.clone());
        Ok(json!({
            "agentId": caller.agent_id,
            "previousName": previous,
            "name": trimmed,
        }))
    }

    async fn threads(&self, _caller: &VerifiedCaller) -> Result<Value, HubError> {
        let guard = self.state.read().expect("stub broker lock poisoned");
        let list: Vec<Value> = guard
            .threads
            .iter()
            .map(|name| json!({ "name": name }))
            .collect();
        Ok(json!({ "threads": list }))
    }

    async fn history(
        &self,
        caller: &VerifiedCaller,
        req: BusHistoryRequest,
    ) -> Result<Value, HubError> {
        let guard = self.state.read().expect("stub broker lock poisoned");
        let caller_name = guard
            .members
            .get(&caller.agent_id)
            .map(String::as_str)
            .unwrap_or(caller.name.as_str());
        let limit = req.limit.unwrap_or(50).min(500) as usize;
        let filtered: Vec<&StubMessage> = guard
            .messages
            .iter()
            .filter(|m| {
                if let Some(ref th) = req.thread {
                    return m.kind == "post" && &m.target == th;
                }
                if let Some(ref partner) = req.with {
                    return m.kind == "dm"
                        && ((m.from == caller_name && &m.target == partner)
                            || (&m.from == partner && m.target == caller_name));
                }
                if let Some(ref topic) = req.topic {
                    return m.kind == "publish" && &m.target == topic;
                }
                true
            })
            .collect();
        let start = filtered.len().saturating_sub(limit);
        Ok(json!({ "entries": filtered[start..] }))
    }

    async fn read(&self, _caller: &VerifiedCaller, message_id: &str) -> Result<Value, HubError> {
        let guard = self.state.read().expect("stub broker lock poisoned");
        let msg = guard
            .messages
            .iter()
            .find(|m| m.message_id == message_id)
            .ok_or_else(|| HubError::InvalidArguments(format!("message not found: {message_id}")))?;
        Ok(serde_json::to_value(msg).unwrap_or(Value::Null))
    }

    async fn search(
        &self,
        _caller: &VerifiedCaller,
        req: BusSearchRequest,
    ) -> Result<Value, HubError> {
        let needle = req.query.to_ascii_lowercase();
        let limit = req.limit.unwrap_or(20).min(200) as usize;
        let guard = self.state.read().expect("stub broker lock poisoned");
        let hits: Vec<&StubMessage> = guard
            .messages
            .iter()
            .filter(|m| {
                if let Some(ref th) = req.thread {
                    if m.kind != "post" || &m.target != th {
                        return false;
                    }
                }
                if let Some(ref partner) = req.with {
                    if m.kind != "dm" || (&m.from != partner && &m.target != partner) {
                        return false;
                    }
                }
                m.body.to_ascii_lowercase().contains(&needle)
                    || m.summary
                        .as_deref()
                        .is_some_and(|s| s.to_ascii_lowercase().contains(&needle))
            })
            .take(limit)
            .collect();
        Ok(json!({ "hits": hits }))
    }

    async fn inbox(
        &self,
        caller: &VerifiedCaller,
        req: BusInboxRequest,
    ) -> Result<Value, HubError> {
        let mut guard = self.state.write().expect("stub broker lock poisoned");
        let caller_name = guard
            .members
            .get(&caller.agent_id)
            .cloned()
            .unwrap_or_else(|| caller.name.clone());
        let max = req.max.unwrap_or(50).min(500) as usize;
        let drained: Vec<StubMessage> = if let Some(queue) = guard.inboxes.get_mut(&caller_name) {
            let take = queue.len().min(max);
            queue.drain(..take).collect()
        } else {
            Vec::new()
        };
        Ok(json!({ "messages": drained }))
    }
}

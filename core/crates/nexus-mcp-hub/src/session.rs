//! Strict caller-keyed MCP session registry (CVE-2026-79537 prevention).
//!
//! Every `Mcp-Session-Id` is permanently bound at `initialize` to the authenticated caller's
//! `(agent_id, session_id, incarnation_id)`. Presenting another agent's `Mcp-Session-Id` is
//! rejected with `HubError::SessionForbidden` (HTTP 403).

use std::collections::HashMap;
use std::sync::RwLock;

use serde_json::{json, Value};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::types::{HubError, VerifiedCaller};

/// Ownership key for an inbound MCP HTTP session.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallerKey {
    pub agent_id: String,
    pub session_id: String,
    pub incarnation_id: String,
}

impl From<&VerifiedCaller> for CallerKey {
    fn from(caller: &VerifiedCaller) -> Self {
        Self {
            agent_id: caller.agent_id.clone(),
            session_id: caller.session_id.clone(),
            incarnation_id: caller.incarnation_id.clone(),
        }
    }
}

/// Key for pinning an upstream provider session (e.g., per-agent browser context) to one caller.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UpstreamSessionKey {
    pub agent_id: String,
    pub session_id: String,
    pub provider_id: String,
}

struct SessionEntry {
    owner: CallerKey,
    agent_name: String,
    tx: broadcast::Sender<Value>,
    // A client can list tools before opening GET /mcp. Only the latest
    // invalidation matters because tools/list returns a complete catalog.
    pending_catalog_change: Option<Value>,
}

impl SessionEntry {
    fn notify_catalog_change(&mut self, note: Value) -> bool {
        match self.tx.send(note) {
            Ok(_) => true,
            Err(err) => {
                self.pending_catalog_change = Some(err.0);
                false
            }
        }
    }
}

/// Thread-safe table of active inbound MCP sessions and caller-keyed upstream session pins.
pub struct SessionTable {
    sessions: RwLock<HashMap<String, SessionEntry>>,
    upstream_pins: RwLock<HashMap<UpstreamSessionKey, String>>,
}

impl Default for SessionTable {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionTable {
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            upstream_pins: RwLock::new(HashMap::new()),
        }
    }

    /// Create a new MCP session bound strictly to `caller` and return its `Mcp-Session-Id`.
    pub fn create(&self, caller: &VerifiedCaller) -> String {
        let mcp_session_id = format!("mcps_{}", Uuid::new_v4().simple());
        let (tx, _) = broadcast::channel(64);
        let entry = SessionEntry {
            owner: CallerKey::from(caller),
            agent_name: caller.name.clone(),
            tx,
            pending_catalog_change: None,
        };
        self.sessions
            .write()
            .expect("session table lock poisoned")
            .insert(mcp_session_id.clone(), entry);
        mcp_session_id
    }

    /// Verify that `mcp_session_id` exists AND belongs to `caller`.
    ///
    /// Returns:
    /// - `HubError::SessionNotFound` (HTTP 404) when the session ID is unknown or expired, so
    ///   MCP 2025-03-26 clients (including `nexus mcp-proxy`) transparently replay `initialize`.
    /// - `HubError::SessionForbidden` (HTTP 403) when the session exists and belongs to a
    ///   different `(agent_id, session_id, incarnation_id)` (CVE-2026-79537).
    pub fn verify_owner(&self, mcp_session_id: &str, caller: &VerifiedCaller) -> Result<(), HubError> {
        let expected = CallerKey::from(caller);
        let guard = self.sessions.read().expect("session table lock poisoned");
        let entry = guard.get(mcp_session_id).ok_or_else(|| {
            HubError::SessionNotFound("unknown or expired Mcp-Session-Id".to_string())
        })?;
        if entry.owner != expected {
            return Err(HubError::SessionForbidden(
                "Mcp-Session-Id does not belong to the authenticated caller".to_string(),
            ));
        }
        Ok(())
    }

    /// Subscribe to server-initiated JSON-RPC notifications (e.g. `notifications/tools/list_changed`)
    /// for an owned MCP session.
    pub fn subscribe(
        &self,
        mcp_session_id: &str,
        caller: &VerifiedCaller,
    ) -> Result<broadcast::Receiver<Value>, HubError> {
        let expected = CallerKey::from(caller);
        let mut guard = self.sessions.write().expect("session table lock poisoned");
        let entry = guard.get_mut(mcp_session_id).ok_or_else(|| {
            HubError::SessionNotFound("unknown or expired Mcp-Session-Id".to_string())
        })?;
        if entry.owner != expected {
            return Err(HubError::SessionForbidden(
                "Mcp-Session-Id does not belong to the authenticated caller".to_string(),
            ));
        }
        let receiver = entry.tx.subscribe();
        if let Some(note) = entry.pending_catalog_change.take() {
            entry.notify_catalog_change(note);
        }
        Ok(receiver)
    }

    /// Close one session after verifying caller ownership.
    pub fn close_owned(
        &self,
        mcp_session_id: &str,
        caller: &VerifiedCaller,
    ) -> Result<(), HubError> {
        let expected = CallerKey::from(caller);
        let mut guard = self.sessions.write().expect("session table lock poisoned");
        let Some(entry) = guard.get(mcp_session_id) else {
            return Err(HubError::SessionNotFound(
                "unknown or expired Mcp-Session-Id".to_string(),
            ));
        };
        if entry.owner != expected {
            return Err(HubError::SessionForbidden(
                "Mcp-Session-Id does not belong to the authenticated caller".to_string(),
            ));
        }
        guard.remove(mcp_session_id);
        drop(guard);
        self.clear_upstream_pins_for(&caller.agent_id, &caller.session_id);
        Ok(())
    }

    /// Drop all MCP sessions and upstream pins for a revoked `(agent_id, session_id)`.
    pub fn revoke_caller_sessions(&self, agent_id: &str, session_id: &str) -> usize {
        let mut guard = self.sessions.write().expect("session table lock poisoned");
        let before = guard.len();
        guard.retain(|_, entry| {
            !(entry.owner.agent_id == agent_id && entry.owner.session_id == session_id)
        });
        let removed = before - guard.len();
        drop(guard);
        self.clear_upstream_pins_for(agent_id, session_id);
        removed
    }

    /// Broadcast `notifications/tools/list_changed` to every active MCP session for `agent_key`
    /// (matches either `agent_id` or `agent_name`).
    pub fn notify_tools_list_changed_for_agent(&self, agent_key: &str) -> usize {
        let note = json!({
            "jsonrpc": "2.0",
            "method": "notifications/tools/list_changed"
        });
        let mut guard = self.sessions.write().expect("session table lock poisoned");
        let mut sent = 0;
        for entry in guard.values_mut() {
            if entry.owner.agent_id == agent_key || entry.agent_name == agent_key {
                if entry.notify_catalog_change(note.clone()) {
                    sent += 1;
                }
            }
        }
        sent
    }

    /// Broadcast `notifications/tools/list_changed` to all active MCP sessions.
    pub fn notify_tools_list_changed_all(&self) -> usize {
        let note = json!({
            "jsonrpc": "2.0",
            "method": "notifications/tools/list_changed"
        });
        let mut guard = self.sessions.write().expect("session table lock poisoned");
        let mut sent = 0;
        for entry in guard.values_mut() {
            if entry.notify_catalog_change(note.clone()) {
                sent += 1;
            }
        }
        sent
    }

    pub fn active_count(&self) -> usize {
        self.sessions
            .read()
            .expect("session table lock poisoned")
            .len()
    }

    /// Close every active MCP session (dropping all broadcast senders so live `GET /mcp` SSE
    /// streams terminate immediately during graceful shutdown) and clear upstream pins.
    pub fn close_all(&self) {
        self.sessions
            .write()
            .expect("session table lock poisoned")
            .clear();
        self.upstream_pins
            .write()
            .expect("upstream pins lock poisoned")
            .clear();
    }

    /// Pin an upstream provider session ID to `(agent_id, session_id, provider_id)`.
    pub fn set_upstream_pin(
        &self,
        agent_id: &str,
        session_id: &str,
        provider_id: &str,
        upstream_session_id: String,
    ) {
        let key = UpstreamSessionKey {
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
            provider_id: provider_id.to_string(),
        };
        self.upstream_pins
            .write()
            .expect("upstream pins lock poisoned")
            .insert(key, upstream_session_id);
    }

    /// Retrieve the caller's pinned upstream session ID for `provider_id`.
    pub fn get_upstream_pin(
        &self,
        agent_id: &str,
        session_id: &str,
        provider_id: &str,
    ) -> Option<String> {
        let key = UpstreamSessionKey {
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
            provider_id: provider_id.to_string(),
        };
        self.upstream_pins
            .read()
            .expect("upstream pins lock poisoned")
            .get(&key)
            .cloned()
    }

    fn clear_upstream_pins_for(&self, agent_id: &str, session_id: &str) {
        self.upstream_pins
            .write()
            .expect("upstream pins lock poisoned")
            .retain(|k, _| !(k.agent_id == agent_id && k.session_id == session_id));
    }
}

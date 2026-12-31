//! Plugin IPC control plane for `nexus-mcp-hub` (T-1923 Slice 1).
//!
//! Per the architecture rule, `nexus-daemon` NEVER talks to the Hub over an HTTP control API:
//! all daemon <-> hub control operations (`grants.*`, `tokens.*`, `health`, `providers.list`) travel
//! strictly over local plugin IPC:
//! - While `nexus-mcp-hub run` is alive, it serves newline-delimited JSON-RPC over a mode-`0600`
//!   Unix domain socket (`<state_dir>/hub.sock`) with `SO_PEERCRED` same-UID verification.
//! - The standalone `nexus-mcp-hub` plugin binary exposes `--plugin-worker` (long-lived stdio
//!   JSON-RPC for `PluginWorkerPool`) and `--plugin-rpc <rpc>` (oneshot), transparently forwarding
//!   to `<state_dir>/hub.sock` when the Hub is running and falling back to locked offline
//!   `GrantStore` execution under `hub.lock` when the Hub is stopped.
//!
//! The Hub's loopback HTTP listener stays strictly for `/mcp` (harnesses speak MCP Streamable HTTP).

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use crate::focus::AgentFocusOverride;
use crate::grants::{
    ExternalAgentGrantImport, GrantStore, ResetGrantsRequest, SetGlobalGrantRequest,
    SetGrantRequest, MAX_GRANT_AUDIT_ENTRIES,
};
use crate::tokens::{IssueTokenRequest, RevokeTokenRequest};
use crate::types::{CallerOrigin, HubError, BUILTIN_BUS_PROVIDER_ID};
use crate::McpHub;

/// Maximum serialized IPC JSON line size (1 MiB).
pub const MAX_IPC_LINE_BYTES: usize = 1024 * 1024;

/// Filename of the mode-`0600` Unix domain control socket inside the Hub's `stateDir`.
pub const HUB_IPC_SOCKET_FILE: &str = "hub.sock";

/// Default IPC client timeout when relaying from a plugin worker to the running Hub process.
pub const DEFAULT_HUB_IPC_TIMEOUT: Duration = Duration::from_secs(5);

fn normalize_windows_state_dir(state_dir: &Path) -> String {
    let mut normalized = state_dir.to_string_lossy().replace('/', "\\");
    while normalized.len() > 1 && normalized.ends_with('\\') && !normalized.ends_with(":\\") {
        normalized.pop();
    }
    normalized.to_ascii_lowercase()
}

fn fnv_hash_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Pure platform contract kept executable on every CI host. Unix hosts use `<state_dir>/hub.sock`;
/// Windows uses a stable local named pipe derived from `state_dir`.
pub fn hub_ipc_socket_path_for_platform(state_dir: &Path, windows: bool) -> PathBuf {
    if windows {
        let normalized = normalize_windows_state_dir(state_dir);
        let key = fnv_hash_64(normalized.as_bytes());
        return PathBuf::from(format!(r"\\.\pipe\nexus-mcp-hub-ipc-{key:016x}"));
    }
    state_dir.join(HUB_IPC_SOCKET_FILE)
}

/// Canonical IPC endpoint path inside `state_dir` (`<state_dir>/hub.sock` on Unix,
/// `\\.\pipe\nexus-mcp-hub-ipc-<hash>` on Windows).
pub fn hub_ipc_socket_path(state_dir: &Path) -> PathBuf {
    hub_ipc_socket_path_for_platform(state_dir, cfg!(windows))
}

/// Exclusive non-blocking singleton lock guarding `state_dir` ownership (`state_dir/hub.lock`).
pub struct StateDirLock {
    _file: File,
}

impl StateDirLock {
    pub fn try_acquire(state_dir: &Path) -> Result<Self, std::io::Error> {
        std::fs::create_dir_all(state_dir)?;
        let lock_path = state_dir.join("hub.lock");
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&lock_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: non-blocking advisory exclusive lock on an open file descriptor we own.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        // File::try_lock uses exclusive, nonblocking LockFileEx on Windows.
        #[cfg(windows)]
        file.try_lock()?;
        Ok(Self { _file: file })
    }
}

#[cfg(all(test, windows))]
#[test]
fn hub_directory_has_only_one_live_owner() {
    let dir = tempfile::tempdir().unwrap();
    let owner = StateDirLock::try_acquire(dir.path()).unwrap();
    assert_eq!(
        StateDirLock::try_acquire(dir.path()).err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(owner);
    StateDirLock::try_acquire(dir.path()).unwrap();
}

/// Wire request frame over `<state_dir>/hub.sock` (newline-delimited JSON).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubIpcRequest {
    pub id: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

/// Structured error carried inside [`HubIpcResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubIpcError {
    pub code: String,
    pub message: String,
}

/// Wire response frame over `<state_dir>/hub.sock` (newline-delimited JSON).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubIpcResponse {
    pub id: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<HubIpcError>,
}

impl HubIpcResponse {
    pub fn ok(id: String, result: Value) -> Self {
        Self {
            id,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: String, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            id,
            ok: false,
            result: None,
            error: Some(HubIpcError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateTokenTierParams {
    agent_id: String,
    tier: String,
    tier_version: u64,
    #[serde(default)]
    revoke_excess_grants: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListGrantsParams {
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    provider: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EffectiveGrantsParams {
    agent_id: String,
    #[serde(default)]
    origin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuditGrantsParams {
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VerifyForwardGrantParams {
    proof: String,
    tool: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckGrantParams {
    agent_id: String,
    provider_id: String,
    tool_id: String,
    #[serde(default)]
    origin: Option<String>,
}

/// Execute one control RPC directly against a live in-memory [`McpHub`] instance.
pub async fn dispatch_live_hub_ipc(
    hub: &Arc<McpHub>,
    method: &str,
    params: Value,
) -> Result<Value, HubError> {
    let op = method.strip_prefix("mcp.hub.").unwrap_or(method);
    match op {
        "health" => {
            let providers = hub.provider_summaries().await;
            Ok(json!({
                "ready": true,
                "running": true,
                "pid": std::process::id(),
                "node": hub.node_name(),
                "mcpUrl": hub.mcp_url(),
                "brokerMode": hub.broker_mode().as_str(),
                "suppressedServers": hub.suppressed_servers(),
                "vaultReady": hub.vault().available(),
                "providerCount": providers.len(),
                "activeTokens": hub.tokens().active_count(),
                "activeSessions": hub.sessions().active_count(),
            }))
        }
        "providers.list" => {
            let providers = hub.provider_summaries().await;
            Ok(json!({ "providers": providers }))
        }
        "tokens.issue" => {
            let req: IssueTokenRequest = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid token issue params: {err}")))?;
            let issued = hub.tokens().issue(req)?;
            Ok(json!({
                "token": issued.token,
                "keyId": issued.caller.key_id,
                "mcpUrl": hub.mcp_url(),
                "hubUrl": hub.mcp_url(),
                "brokerMode": hub.broker_mode().as_str(),
                "ready": true,
                "suppressedServers": hub.suppressed_servers(),
                "caller": issued.caller.redacted(),
            }))
        }
        "tokens.revoke" => {
            let req: RevokeTokenRequest = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid token revoke params: {err}")))?;
            let _change = match req.agent_id.as_deref() {
                Some(id) => Some(hub.dispatch.gate(id).write_owned().await),
                None => None,
            };
            let mut revoked = Vec::new();
            if let Some(ref raw) = req.token {
                if let Some(caller) = hub.tokens().revoke_token(raw)? {
                    revoked.push(caller);
                }
            }
            if let Some(ref sid) = req.session_id {
                revoked.extend(hub.tokens().revoke_by_session(sid)?);
            }
            if let (Some(ref aid), Some(ref inc)) = (&req.agent_id, &req.incarnation_id) {
                revoked.extend(hub.tokens().revoke_by_incarnation(aid, inc)?);
            } else if let (Some(ref aid), Some(ref kid)) = (&req.agent_id, &req.key_id) {
                revoked.extend(hub.tokens().revoke_by_agent_key(aid, kid)?);
            } else if let Some(ref aid) = req.agent_id {
                revoked.extend(hub.tokens().revoke_by_agent(aid)?);
            }
            for caller in &revoked {
                hub.sessions()
                    .revoke_caller_sessions(&caller.agent_id, &caller.session_id);
                hub.notify_providers_session_closed(&caller.agent_id, &caller.session_id)
                    .await;
            }
            Ok(json!({ "revokedCount": revoked.len() }))
        }
        "tokens.update_tier" => {
            let req: UpdateTokenTierParams = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid tier update params: {err}")))?;
            let _change = hub.dispatch.gate(&req.agent_id).write_owned().await;
            let tier = req.tier.trim().to_ascii_lowercase();
            if !matches!(tier.as_str(), "privileged" | "agent" | "restricted" | "system") {
                return Err(HubError::InvalidArguments(format!(
                    "invalid tier '{}'",
                    req.tier
                )));
            }
            let updated = hub
                .tokens()
                .update_agent_tier(&req.agent_id, &tier, req.tier_version)?;
            let mut grants_reset = false;
            if req.revoke_excess_grants {
                hub.grants()
                    .reset_grants(ResetGrantsRequest {
                        agent_id: req.agent_id.clone(),
                        target: None,
                        actor: "daemon:tier-downgrade".to_string(),
                        expected_revision: None,
                    })?;
                grants_reset = true;
            }
            let notified = if updated > 0 || grants_reset {
                hub.sessions().notify_tools_list_changed_for_agent(&req.agent_id)
            } else {
                0
            };
            Ok(json!({
                "ok": true,
                "updatedTokens": updated,
                "grantsReset": grants_reset,
                "notifiedSessions": notified,
            }))
        }
        "grants.set" => {
            let req: SetGrantRequest = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid grant payload: {err}")))?;
            let res = hub.grants().set_grant(req)?;
            if res.changed {
                let _ = hub
                    .sessions()
                    .notify_tools_list_changed_for_agent(&res.entry.agent_id);
            }
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grant set response: {err}")))
        }
        "grants.reset" => {
            let req: ResetGrantsRequest = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid grant reset payload: {err}")))?;
            let agent_id = req.agent_id.clone();
            let res = hub.grants().reset_grants(req)?;
            if res.removed_count > 0 {
                let _ = hub.sessions().notify_tools_list_changed_for_agent(&agent_id);
            }
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grant reset response: {err}")))
        }
        "grants.list" => {
            let q: ListGrantsParams = serde_json::from_value(params).unwrap_or(ListGrantsParams {
                agent_id: None,
                provider: None,
            });
            let snapshot = hub.grants().list(q.agent_id.as_deref(), q.provider.as_deref());
            serde_json::to_value(snapshot)
                .map_err(|err| HubError::Internal(format!("serialize grants list: {err}")))
        }
        "grants.effective" => {
            let q: EffectiveGrantsParams = serde_json::from_value(params)
                .map_err(|err| HubError::InvalidArguments(format!("invalid effective grants params: {err}")))?;
            let origin = match q.origin.as_deref().map(str::trim) {
                Some("remote") => CallerOrigin::Remote,
                _ => CallerOrigin::Local,
            };
            let report = hub.effective_grants_for(&q.agent_id, origin).await?;
            serde_json::to_value(report)
                .map_err(|err| HubError::Internal(format!("serialize effective grants: {err}")))
        }
        "grants.audit" => {
            let q: AuditGrantsParams = serde_json::from_value(params).unwrap_or(AuditGrantsParams { limit: None });
            let limit = q.limit.unwrap_or(50).clamp(1, MAX_GRANT_AUDIT_ENTRIES);
            let (revision, entries) = hub.grants().audit(limit);
            Ok(json!({
                "revision": revision,
                "entries": entries,
            }))
        }
        "grants.global" => {
            let report = hub.global_grants_report().await;
            serde_json::to_value(report)
                .map_err(|err| HubError::Internal(format!("serialize global grants: {err}")))
        }
        "grants.set_global" => {
            let req: SetGlobalGrantRequest = serde_json::from_value(params).map_err(|err| {
                HubError::InvalidArguments(format!("invalid global grant payload: {err}"))
            })?;
            let mut res = hub.grants().set_global(req)?;
            if res.changed {
                res.notified_sessions = hub.sessions().notify_tools_list_changed_all();
            }
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize global grant set: {err}")))
        }
        "grants.migrate_authority" => {
            let imports: Vec<ExternalAgentGrantImport> = params
                .get("externalGrants")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|err| {
                    HubError::InvalidArguments(format!("invalid externalGrants payload: {err}"))
                })?
                .unwrap_or_default();
            let actor = params
                .get("actor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("daemon:authority-migration");
            let catalog = hub.catalog_provider_tools().await;
            let report = hub
                .grants()
                .migrate_role_and_launch_grants(&imports, &catalog, actor)?;
            if report.imported_count > 0 {
                let _ = hub.sessions().notify_tools_list_changed_all();
            }
            serde_json::to_value(report)
                .map_err(|err| HubError::Internal(format!("serialize authority migration: {err}")))
        }
        "grants.migrate_deny_all" => {
            let mut ids: Vec<String> = params
                .get("identityIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            ids.extend(hub.tokens().list_agent_ids());
            let actor = params
                .get("actor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("daemon:t1923-slice3-migration");
            let res = hub
                .grants()
                .migrate_allow_local_to_explicit_deny_all(&ids, actor)?;
            if res.migrated {
                let _ = hub.sessions().notify_tools_list_changed_all();
            }
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grants migrate: {err}")))
        }
        "grants.enforcement" => {
            if params.get("enforceDenyAll").is_some()
                || params.get("enforceDenyAllProviders").is_some()
            {
                let enforce_deny_all = params
                    .get("enforceDenyAll")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let providers: Vec<String> = params
                    .get("enforceDenyAllProviders")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                let actor = params
                    .get("actor")
                    .and_then(Value::as_str)
                    .unwrap_or("operator:cli");
                let expected_revision = params.get("expectedRevision").and_then(Value::as_u64);
                let res = hub.grants().set_enforcement(
                    enforce_deny_all,
                    providers,
                    actor,
                    expected_revision,
                )?;
                if res.changed {
                    let _ = hub.sessions().notify_tools_list_changed_all();
                }
                serde_json::to_value(res)
                    .map_err(|err| HubError::Internal(format!("serialize enforcement: {err}")))
            } else {
                let summary = hub.grants().would_deny_summary();
                Ok(json!({
                    "defaultPolicy": summary.default_policy,
                    "migrationVersion": summary.migration_version,
                    "enforceDenyAll": summary.enforce_deny_all,
                    "enforceDenyAllProviders": summary.enforce_deny_all_providers,
                }))
            }
        }
        "grants.would_deny_summary" => {
            let summary = hub.grants().would_deny_summary();
            serde_json::to_value(summary)
                .map_err(|err| HubError::Internal(format!("serialize would_deny summary: {err}")))
        }
        "grants.verify_forward" => {
            let req: VerifyForwardGrantParams = serde_json::from_value(params).map_err(|err| {
                HubError::InvalidArguments(format!("invalid grants.verify_forward params: {err}"))
            })?;
            let tool = req.tool.trim();
            if !matches!(
                tool,
                "history" | "read" | "search" | "dm" | "post" | "reply" | "publish"
            ) {
                return Err(HubError::InvalidArguments(format!(
                    "unsupported forwarded bus tool '{tool}'"
                )));
            }
            let Some((agent_id, session_id, incarnation_id)) =
                hub.forward_proofs().consume(req.proof.trim(), tool)
            else {
                return Ok(json!({
                    "valid": false,
                    "allowed": false,
                    "reason": "invalid_or_expired_proof",
                }));
            };
            let Some(live_caller) =
                hub.tokens()
                    .find_active_caller(&agent_id, &session_id, &incarnation_id)
            else {
                return Ok(json!({
                    "valid": false,
                    "allowed": false,
                    "reason": "token_revoked",
                }));
            };
            let client_key = live_caller
                .client_key
                .as_deref()
                .map(str::trim)
                .filter(|k| !k.is_empty());
            if live_caller.origin != CallerOrigin::Local || client_key.is_none() {
                return Ok(json!({
                    "valid": false,
                    "allowed": false,
                    "reason": "invalid_caller_origin_or_key",
                }));
            }
            let decision = hub
                .grants()
                .evaluate(&live_caller, BUILTIN_BUS_PROVIDER_ID, tool);
            Ok(json!({
                "valid": true,
                "allowed": decision.allowed,
                "wouldDeny": decision.would_deny,
                "reason": decision.reason,
                "providerId": BUILTIN_BUS_PROVIDER_ID,
                "toolId": tool,
                "caller": {
                    "agentId": live_caller.agent_id,
                    "sessionId": live_caller.session_id,
                    "name": live_caller.name,
                    "project": live_caller.project,
                    "role": live_caller.role,
                    "origin": live_caller.origin,
                    "senderKind": live_caller.sender_kind,
                    "tier": live_caller.tier,
                    "clientKey": client_key,
                },
            }))
        }
        "grants.check" => {
            let req: CheckGrantParams = serde_json::from_value(params).map_err(|err| {
                HubError::InvalidArguments(format!("invalid grants.check params: {err}"))
            })?;
            let agent_id = req.agent_id.trim();
            let provider_id = req.provider_id.trim();
            let tool_id = req.tool_id.trim();
            if agent_id.is_empty() || provider_id.is_empty() || tool_id.is_empty() {
                return Err(HubError::InvalidArguments(
                    "grants.check requires non-empty agentId, providerId, and toolId".into(),
                ));
            }
            let origin = match req.origin.as_deref().map(str::trim) {
                Some("remote") => CallerOrigin::Remote,
                _ => CallerOrigin::Local,
            };
            let tool_opt = if tool_id == "*" { None } else { Some(tool_id) };
            let decision =
                hub.evaluate_grant_with_adopted_scope(agent_id, origin, provider_id, tool_opt);
            let revision = hub.grants().list(Some(agent_id), None).revision;
            Ok(json!({
                "allowed": decision.allowed,
                "wouldDeny": decision.would_deny,
                "reason": decision.reason,
                "revision": revision,
            }))
        }
        "focus.get" => {
            let agent_key = params
                .get("agentKey")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| HubError::InvalidArguments("focus.get requires agentKey".into()))?;
            let ov = hub.focus().get_agent_override(agent_key);
            Ok(json!({
                "agentKey": agent_key,
                "strictFocus": hub.focus().strict_focus(),
                "override": ov,
            }))
        }
        "focus.set" => {
            let agent_key = params
                .get("agentKey")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| HubError::InvalidArguments("focus.set requires agentKey".into()))?
                .to_string();
            let override_cfg: AgentFocusOverride =
                serde_json::from_value(params.get("override").cloned().unwrap_or(Value::Null))
                    .map_err(|err| {
                        HubError::InvalidArguments(format!("invalid focus override: {err}"))
                    })?;
            hub.focus()
                .set_agent_override(agent_key.clone(), override_cfg)
                .map_err(|err| {
                    HubError::Internal(format!("failed to persist focus config: {err}"))
                })?;
            let notified = hub.sessions().notify_tools_list_changed_for_agent(&agent_key);
            Ok(json!({
                "ok": true,
                "agentKey": agent_key,
                "notifiedSessions": notified,
            }))
        }
        "providers.adopt" => {
            let req: crate::adopted::AdoptProviderRequest =
                serde_json::from_value(params).map_err(|err| {
                    HubError::InvalidArguments(format!("invalid providers.adopt params: {err}"))
                })?;
            let res = hub.adopt_provider(req).await?;
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize adopt result: {err}")))
        }
        "providers.list_adopted" => {
            let views: Vec<crate::adopted::AdoptedProviderView> = hub
                .adopted()
                .list()
                .iter()
                .map(crate::adopted::AdoptedProviderView::from)
                .collect();
            Ok(json!({ "providers": views }))
        }
        "providers.unadopt" => {
            let provider_id = params
                .get("providerId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    HubError::InvalidArguments("providers.unadopt requires providerId".into())
                })?;
            let removed = hub.unadopt_provider(provider_id).await?;
            Ok(json!({ "providerId": provider_id, "removed": removed }))
        }
        "tools.notify_changed" => {
            let mut to_retire: std::collections::BTreeSet<String> = params
                .get("supersededProviderIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            for pid in hub.enabled_plugin_provider_ids().await {
                to_retire.insert(pid);
            }
            let mut retired = Vec::new();
            for pid in to_retire {
                if hub.unregister_dynamic_provider_if_present(&pid) {
                    retired.push(pid);
                }
            }
            let notified = hub.sessions().notify_tools_list_changed_all();
            Ok(json!({
                "ok": true,
                "notifiedSessions": notified,
                "retiredDynamicProviders": retired,
            }))
        }
        other => Err(HubError::InvalidArguments(format!(
            "unknown MCP hub IPC method '{other}'"
        ))),
    }
}

/// Bound platform-native Hub IPC listener (`0600` Unix domain socket on Unix,
/// local-only named pipe server on Windows).
#[cfg(unix)]
pub struct HubIpcListener(tokio::net::UnixListener);

/// Bound platform-native Hub IPC listener (`0600` Unix domain socket on Unix,
/// local-only named pipe server on Windows).
#[cfg(windows)]
pub struct HubIpcListener {
    pipe_name: String,
    first_server: tokio::net::windows::named_pipe::NamedPipeServer,
}

/// Bound platform-native Hub IPC listener placeholder for unsupported platforms.
#[cfg(not(any(unix, windows)))]
pub struct HubIpcListener;

/// Synchronously bind the mode-`0600` Unix domain control socket (`<state_dir>/hub.sock`),
/// refusing symlinks on both `state_dir` and `socket_path` and enforcing `0700` on `state_dir`.
///
/// Called inside `BoundHubServer::prepare` BEFORE publishing `hub.json` (`ready: true`) so
/// daemon/operator callers never hit a startup/restart bind-after-ready race.
#[cfg(unix)]
pub fn bind_hub_ipc_socket(socket_path: &Path) -> std::io::Result<HubIpcListener> {
    use std::os::unix::fs::PermissionsExt;

    if let Some(parent) = socket_path.parent() {
        match std::fs::symlink_metadata(parent) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "hub state_dir '{}' must be a regular non-symlink directory",
                            parent.display()
                        ),
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(parent)?;
            }
            Err(err) => return Err(err),
        }
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
    }

    match std::fs::symlink_metadata(socket_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to bind hub IPC socket over symlink '{}'",
                        socket_path.display()
                    ),
                ));
            }
            std::fs::remove_file(socket_path)?;
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }

    let listener = tokio::net::UnixListener::bind(socket_path)?;
    std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))?;
    Ok(HubIpcListener(listener))
}

/// Validate that a Windows named-pipe path is strictly local (`\\.\pipe\<name>`),
/// rejecting remote host paths, UNC escapes, path separators, traversal, NUL bytes,
/// or empty suffixes.
pub fn validate_windows_pipe_path(pipe_path: &Path) -> std::io::Result<String> {
    let raw = pipe_path.to_string_lossy();
    let Some(suffix) = raw.strip_prefix(r"\\.\pipe\") else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Windows IPC pipe path must start with \\\\.\\pipe\\ (got '{raw}')"),
        ));
    };
    if suffix.is_empty()
        || suffix.contains('\\')
        || suffix.contains('/')
        || suffix.contains("..")
        || suffix.contains('\0')
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid Windows IPC pipe name '{raw}'"),
        ));
    }
    Ok(raw.into_owned())
}

#[cfg(windows)]
const WIN32_SECURITY_SQOS_IDENTIFICATION: u32 = 0x0010_0000 | 0x0001_0000;

/// Synchronously bind the first local-only Windows named pipe instance for the Hub control plane.
#[cfg(windows)]
pub fn bind_hub_ipc_socket(socket_path: &Path) -> std::io::Result<HubIpcListener> {
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};

    let pipe_name = validate_windows_pipe_path(socket_path)?;
    let first_server = ServerOptions::new()
        .pipe_mode(PipeMode::Byte)
        .first_pipe_instance(true)
        .reject_remote_clients(true)
        .create(&pipe_name)?;
    Ok(HubIpcListener {
        pipe_name,
        first_server,
    })
}

#[cfg(not(any(unix, windows)))]
pub fn bind_hub_ipc_socket(_socket_path: &Path) -> std::io::Result<HubIpcListener> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "hub IPC requires Unix sockets or Windows named pipes",
    ))
}

/// Serve an already-bound `hub.sock` listener with same-UID `SO_PEERCRED` verification until
/// `shutdown` transitions to `true`, removing `socket_path` on clean exit.
#[cfg(unix)]
pub async fn serve_hub_ipc_listener(
    hub: Arc<McpHub>,
    listener: HubIpcListener,
    socket_path: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let listener = listener.0;
    let expected_uid = unsafe { libc::geteuid() };

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::error!(error = %err, "hub IPC accept failed");
                        continue;
                    }
                };
                let peer_ok = stream
                    .peer_cred()
                    .map(|cred| cred.uid() == expected_uid)
                    .unwrap_or(false);
                if !peer_ok {
                    tracing::error!("rejected hub IPC connection from non-owner UID");
                    continue;
                }
                let hub_clone = Arc::clone(&hub);
                tokio::spawn(async move {
                    handle_ipc_connection(hub_clone, stream).await;
                });
            }
        }
    }
    let _ = std::fs::remove_file(&socket_path);
    Ok(())
}

/// Serve an already-bound local-only Windows named pipe listener until `shutdown` becomes `true`.
#[cfg(windows)]
pub async fn serve_hub_ipc_listener(
    hub: Arc<McpHub>,
    listener: HubIpcListener,
    _socket_path: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};

    let mut server = listener.first_server;
    let pipe_name = listener.pipe_name;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            connected = server.connect() => {
                if let Err(err) = connected {
                    tracing::error!(error = %err, "hub IPC named pipe accept failed");
                    continue;
                }
                let connected_pipe = server;
                server = match ServerOptions::new()
                    .pipe_mode(PipeMode::Byte)
                    .reject_remote_clients(true)
                    .create(&pipe_name)
                {
                    Ok(next) => next,
                    Err(err) => {
                        tracing::error!(error = %err, "failed creating next hub IPC named pipe instance");
                        break;
                    }
                };
                let hub_clone = Arc::clone(&hub);
                tokio::spawn(async move {
                    handle_ipc_connection(hub_clone, connected_pipe).await;
                });
            }
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub async fn serve_hub_ipc_listener(
    _hub: Arc<McpHub>,
    _listener: HubIpcListener,
    _socket_path: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let _ = shutdown.changed().await;
    Ok(())
}

/// Bind and serve the local Hub IPC control endpoint (`<state_dir>/hub.sock` on Unix,
/// local-only named pipe on Windows) until `shutdown` transitions to `true`.
pub async fn serve_hub_ipc_socket(
    hub: Arc<McpHub>,
    socket_path: PathBuf,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let listener = bind_hub_ipc_socket(&socket_path)?;
    serve_hub_ipc_listener(hub, listener, socket_path, shutdown).await
}

async fn handle_ipc_connection<S: AsyncRead + AsyncWrite + Unpin>(hub: Arc<McpHub>, stream: S) {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let read = match read_bounded_line(&mut lines, &mut buf, MAX_IPC_LINE_BYTES).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) => {
                let resp = HubIpcResponse::err(
                    String::new(),
                    "invalid_arguments",
                    format!("hub IPC read error: {err}"),
                );
                let _ = write_ipc_line(&mut writer, &resp).await;
                break;
            }
        };
        if read == 0 {
            break;
        }
        let line_str = String::from_utf8_lossy(&buf);
        let trimmed = line_str.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<HubIpcRequest>(trimmed) {
            Ok(req) => match dispatch_live_hub_ipc(&hub, &req.method, req.params).await {
                Ok(val) => HubIpcResponse::ok(req.id, val),
                Err(err) => HubIpcResponse::err(req.id, err.code(), err.to_string()),
            },
            Err(err) => HubIpcResponse::err(
                String::new(),
                "invalid_arguments",
                format!("malformed hub IPC JSON frame: {err}"),
            ),
        };
        if write_ipc_line(&mut writer, &resp).await.is_err() {
            break;
        }
    }
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<usize> {
    let mut total = 0usize;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if total + take > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("IPC line exceeds {max_bytes} bytes"),
                ));
            }
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(total + take);
        }
        let len = available.len();
        if total + len > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("IPC line exceeds {max_bytes} bytes"),
            ));
        }
        out.extend_from_slice(available);
        total += len;
        reader.consume(len);
    }
}

async fn write_ipc_line<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    resp: &HubIpcResponse,
) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(resp)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await
}

async fn exchange_hub_ipc_frame<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    payload: &[u8],
) -> std::io::Result<Vec<u8>> {
    let (reader, mut writer) = tokio::io::split(stream);
    writer.write_all(payload).await?;
    writer.flush().await?;
    let mut lines = BufReader::new(reader);
    let mut buf = Vec::new();
    let n = read_bounded_line(&mut lines, &mut buf, MAX_IPC_LINE_BYTES).await?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "hub IPC closed before response",
        ));
    }
    Ok(buf)
}

fn parse_hub_ipc_response(raw: &[u8]) -> Result<Option<Value>, HubError> {
    let resp: HubIpcResponse = serde_json::from_slice(raw)
        .map_err(|err| HubError::Internal(format!("malformed hub IPC response: {err}")))?;
    if resp.ok {
        Ok(Some(resp.result.unwrap_or(Value::Null)))
    } else if let Some(err) = resp.error {
        Err(map_ipc_error(&err.code, err.message))
    } else {
        Err(HubError::Internal("hub IPC returned error without detail".into()))
    }
}

/// Send one IPC request to a live `<state_dir>/hub.sock`.
/// Returns `Ok(None)` when the socket does not exist or refuses connections (Hub offline).
#[cfg(unix)]
pub async fn call_hub_ipc_socket(
    socket_path: &Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Option<Value>, HubError> {
    let stream = match tokio::time::timeout(timeout, tokio::net::UnixStream::connect(socket_path))
        .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Ok(None);
        }
        Ok(Err(err)) => {
            return Err(HubError::Upstream(format!(
                "failed connecting to hub IPC socket '{}': {err}",
                socket_path.display()
            )));
        }
        Err(_) => {
            return Err(HubError::Upstream(format!(
                "timed out connecting to hub IPC socket '{}'",
                socket_path.display()
            )));
        }
    };

    let req = HubIpcRequest {
        id: format!("ipc_{}", uuid::Uuid::new_v4().simple()),
        method: method.to_string(),
        params,
    };
    let mut payload = serde_json::to_vec(&req)
        .map_err(|err| HubError::Internal(format!("serialize hub IPC request: {err}")))?;
    payload.push(b'\n');

    let io_res = tokio::time::timeout(timeout, exchange_hub_ipc_frame(stream, &payload)).await;
    let raw = match io_res {
        Ok(Ok(b)) => b,
        Ok(Err(err)) => return Err(HubError::Upstream(format!("hub IPC I/O error: {err}"))),
        Err(_) => return Err(HubError::Upstream("hub IPC request timed out".into())),
    };
    parse_hub_ipc_response(&raw)
}

/// Send one IPC request to a live Windows named pipe (`\\.\pipe\nexus-mcp-hub-ipc-...`).
/// Returns `Ok(None)` when the named pipe does not exist (Hub offline).
#[cfg(windows)]
pub async fn call_hub_ipc_socket(
    socket_path: &Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Option<Value>, HubError> {
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_PIPE_BUSY: i32 = 231;
    let pipe_name = validate_windows_pipe_path(socket_path)
        .map_err(|err| HubError::InvalidArguments(err.to_string()))?;
    let deadline = tokio::time::Instant::now() + timeout;
    let pipe = loop {
        match ClientOptions::new()
            .security_qos_flags(WIN32_SECURITY_SQOS_IDENTIFICATION)
            .open(&pipe_name)
        {
            Ok(client) => break client,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(HubError::Upstream(format!(
                        "timed out waiting for busy hub IPC pipe '{pipe_name}'"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => {
                return Err(HubError::Upstream(format!(
                    "failed connecting to hub IPC pipe '{pipe_name}': {err}"
                )));
            }
        }
    };

    let req = HubIpcRequest {
        id: format!("ipc_{}", uuid::Uuid::new_v4().simple()),
        method: method.to_string(),
        params,
    };
    let mut payload = serde_json::to_vec(&req)
        .map_err(|err| HubError::Internal(format!("serialize hub IPC request: {err}")))?;
    payload.push(b'\n');

    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let io_res = tokio::time::timeout(remaining, exchange_hub_ipc_frame(pipe, &payload)).await;
    let raw = match io_res {
        Ok(Ok(b)) => b,
        Ok(Err(err)) => return Err(HubError::Upstream(format!("hub IPC I/O error: {err}"))),
        Err(_) => return Err(HubError::Upstream("hub IPC request timed out".into())),
    };
    parse_hub_ipc_response(&raw)
}

#[cfg(not(any(unix, windows)))]
pub async fn call_hub_ipc_socket(
    _socket_path: &Path,
    _method: &str,
    _params: Value,
    _timeout: Duration,
) -> Result<Option<Value>, HubError> {
    Ok(None)
}

fn map_ipc_error(code: &str, message: String) -> HubError {
    match code {
        "invalid_identifier" => HubError::InvalidIdentifier(message),
        "invalid_arguments" => HubError::InvalidArguments(message),
        "conflict" => HubError::Conflict(message),
        "permission_denied" => HubError::PermissionDenied(message),
        "provider_offline" => HubError::ProviderOffline(message),
        _ => HubError::Internal(message),
    }
}

/// Handle a plugin IPC call (`mcp.hub.control` or direct `mcp.hub.<op>`) either by relaying to the
/// live `<state_dir>/hub.sock` or, when offline, executing locked offline grant/health operations.
pub async fn handle_plugin_control_rpc(
    state_dir: &Path,
    rpc: &str,
    params: Value,
) -> Result<Value, HubError> {
    let (op, payload) = if rpc == "mcp.hub.control" {
        let op = params
            .get("op")
            .and_then(Value::as_str)
            .ok_or_else(|| HubError::InvalidArguments("missing 'op' in mcp.hub.control".into()))?
            .to_string();
        let payload = params.get("payload").cloned().unwrap_or(Value::Null);
        (op, payload)
    } else {
        (rpc.strip_prefix("mcp.hub.").unwrap_or(rpc).to_string(), params)
    };

    let sock = hub_ipc_socket_path(state_dir);
    if let Some(live_result) =
        call_hub_ipc_socket(&sock, &op, payload.clone(), DEFAULT_HUB_IPC_TIMEOUT).await?
    {
        return Ok(live_result);
    }

    // Hub process is not running: handle offline-safe ops under exclusive `hub.lock`.
    match op.as_str() {
        "health" => Ok(json!({
            "ready": false,
            "running": false,
        })),
        "tokens.revoke" => Ok(json!({ "revokedCount": 0 })),
        "tokens.update_tier" => Ok(json!({
            "ok": true,
            "updatedTokens": 0,
            "grantsReset": false,
            "notifiedSessions": 0,
        })),
        "tokens.issue" => Err(HubError::ProviderOffline(
            "MCP hub is not running".into(),
        )),
        "grants.set" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let req: SetGrantRequest = serde_json::from_value(payload)
                .map_err(|err| HubError::InvalidArguments(format!("invalid grant payload: {err}")))?;
            let res = store.set_grant(req)?;
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grant set: {err}")))
        }
        "grants.reset" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let req: ResetGrantsRequest = serde_json::from_value(payload)
                .map_err(|err| HubError::InvalidArguments(format!("invalid grant reset payload: {err}")))?;
            let res = store.reset_grants(req)?;
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grant reset: {err}")))
        }
        "grants.list" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let q: ListGrantsParams = serde_json::from_value(payload).unwrap_or(ListGrantsParams {
                agent_id: None,
                provider: None,
            });
            let snap = store.list(q.agent_id.as_deref(), q.provider.as_deref());
            serde_json::to_value(snap)
                .map_err(|err| HubError::Internal(format!("serialize grants list: {err}")))
        }
        "grants.effective" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let q: EffectiveGrantsParams = serde_json::from_value(payload)
                .map_err(|err| HubError::InvalidArguments(format!("invalid effective grants params: {err}")))?;
            let snap = store.list(Some(&q.agent_id), None);
            Ok(json!({
                "revision": snap.revision,
                "agentId": q.agent_id,
                "origin": q.origin.unwrap_or_else(|| "local".to_string()),
                "defaultPolicy": snap.default_policy,
                "migrationVersion": snap.migration_version,
                "enforceDenyAll": snap.enforce_deny_all,
                "enforceDenyAllProviders": snap.enforce_deny_all_providers,
                "overrides": snap.grants,
                "providers": [],
            }))
        }
        "grants.audit" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let q: AuditGrantsParams = serde_json::from_value(payload).unwrap_or(AuditGrantsParams { limit: None });
            let limit = q.limit.unwrap_or(50).clamp(1, MAX_GRANT_AUDIT_ENTRIES);
            let (revision, entries) = store.audit(limit);
            Ok(json!({
                "revision": revision,
                "entries": entries,
            }))
        }
        "grants.global" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let snap = store.list(None, None);
            Ok(json!({
                "revision": snap.revision,
                "defaultPolicy": snap.default_policy,
                "migrationVersion": snap.migration_version,
                "enforceDenyAll": snap.enforce_deny_all,
                "disabledProviders": snap.disabled_providers,
                "disabledTools": snap.disabled_tools,
                "providers": [],
            }))
        }
        "grants.set_global" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let req: SetGlobalGrantRequest = serde_json::from_value(payload).map_err(|err| {
                HubError::InvalidArguments(format!("invalid global grant payload: {err}"))
            })?;
            let res = store.set_global(req)?;
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize global grant set: {err}")))
        }
        "grants.migrate_authority" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let imports: Vec<ExternalAgentGrantImport> = payload
                .get("externalGrants")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|err| {
                    HubError::InvalidArguments(format!("invalid externalGrants payload: {err}"))
                })?
                .unwrap_or_default();
            let actor = payload
                .get("actor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("daemon:authority-migration");
            let report = store.migrate_role_and_launch_grants(&imports, &[], actor)?;
            serde_json::to_value(report)
                .map_err(|err| HubError::Internal(format!("serialize authority migration: {err}")))
        }
        "grants.migrate_deny_all" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let mut ids: Vec<String> = payload
                .get("identityIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            if let Ok(tokens) =
                crate::tokens::TokenRegistry::from_file("local", state_dir.join("tokens.json"))
            {
                ids.extend(tokens.list_agent_ids());
            }
            let actor = payload
                .get("actor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("daemon:t1923-slice3-migration");
            let res = store.migrate_allow_local_to_explicit_deny_all(&ids, actor)?;
            serde_json::to_value(res)
                .map_err(|err| HubError::Internal(format!("serialize grants migrate: {err}")))
        }
        "grants.enforcement" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            if payload.get("enforceDenyAll").is_some()
                || payload.get("enforceDenyAllProviders").is_some()
            {
                let enforce_deny_all = payload
                    .get("enforceDenyAll")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let providers: Vec<String> = payload
                    .get("enforceDenyAllProviders")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                let actor = payload
                    .get("actor")
                    .and_then(Value::as_str)
                    .unwrap_or("operator:cli");
                let expected_revision = payload.get("expectedRevision").and_then(Value::as_u64);
                let res = store.set_enforcement(
                    enforce_deny_all,
                    providers,
                    actor,
                    expected_revision,
                )?;
                serde_json::to_value(res)
                    .map_err(|err| HubError::Internal(format!("serialize enforcement: {err}")))
            } else {
                let summary = store.would_deny_summary();
                Ok(json!({
                    "defaultPolicy": summary.default_policy,
                    "migrationVersion": summary.migration_version,
                    "enforceDenyAll": summary.enforce_deny_all,
                    "enforceDenyAllProviders": summary.enforce_deny_all_providers,
                }))
            }
        }
        "grants.would_deny_summary" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let store = GrantStore::from_file(state_dir.join("grants.json"))?;
            let summary = store.would_deny_summary();
            serde_json::to_value(summary)
                .map_err(|err| HubError::Internal(format!("serialize would_deny summary: {err}")))
        }
        "providers.adopt" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let req: crate::adopted::AdoptProviderRequest =
                serde_json::from_value(payload).map_err(|err| {
                    HubError::InvalidArguments(format!("invalid providers.adopt payload: {err}"))
                })?;
            let original = req.original_name.trim().to_string();
            if crate::adopted::is_hub_reserved_server_name(&original) {
                return Ok(json!({
                    "providerId": BUILTIN_BUS_PROVIDER_ID,
                    "originalName": original,
                    "adopted": false,
                    "changed": false,
                    "skippedReason": "hub_reserved",
                }));
            }
            let vault = crate::vault::open_default_vault(Some(state_dir))?;
            let reg = crate::adopted::AdoptedProviderRegistry::from_file(
                state_dir.join("adopted_providers.json"),
            )?;
            let (rec, t_changed, m_changed) = reg.upsert(&req, &vault)?;
            Ok(json!({
                "providerId": rec.provider_id,
                "originalName": rec.original_name,
                "adopted": true,
                "changed": t_changed || m_changed,
            }))
        }
        "providers.list_adopted" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let reg = crate::adopted::AdoptedProviderRegistry::from_file(
                state_dir.join("adopted_providers.json"),
            )?;
            let views: Vec<crate::adopted::AdoptedProviderView> = reg
                .list()
                .iter()
                .map(crate::adopted::AdoptedProviderView::from)
                .collect();
            Ok(json!({ "providers": views }))
        }
        "providers.unadopt" => {
            let _lock = acquire_offline_lock(state_dir).await?;
            let provider_id = payload
                .get("providerId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    HubError::InvalidArguments("providers.unadopt requires providerId".into())
                })?;
            let vault = crate::vault::open_default_vault(Some(state_dir))?;
            let reg = crate::adopted::AdoptedProviderRegistry::from_file(
                state_dir.join("adopted_providers.json"),
            )?;
            let removed = reg.remove(provider_id, &vault)?.is_some();
            Ok(json!({ "providerId": provider_id, "removed": removed }))
        }
        other => Err(HubError::InvalidArguments(format!(
            "unsupported offline MCP hub IPC op '{other}'"
        ))),
    }
}

async fn acquire_offline_lock(state_dir: &Path) -> Result<StateDirLock, HubError> {
    let mut last_err = None;
    for attempt in 0..10 {
        match StateDirLock::try_acquire(state_dir) {
            Ok(lock) => return Ok(lock),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock && attempt < 9 => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => {
                last_err = Some(err);
                break;
            }
        }
    }
    let err = last_err.unwrap_or_else(|| std::io::Error::from(std::io::ErrorKind::WouldBlock));
    Err(HubError::Internal(format!(
        "MCP hub state directory '{}' is busy without hub.sock; refusing out-of-band access: {err}",
        state_dir.display()
    )))
}

/// Plugin worker JSON-RPC 2.0 wire envelope matching `core/crates/nexus/src/daemon/plugin_runtime.rs`.
#[derive(Debug, Deserialize)]
struct PluginWorkerEnvelope {
    id: String,
    #[serde(alias = "rpc")]
    method: String,
    #[serde(default)]
    params: Value,
}

fn jsonrpc_ok(id: &str, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn jsonrpc_err(id: &str, code: &str, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message,
        }
    })
}

/// Run the long-lived `--plugin-worker` newline-delimited JSON-RPC 2.0 loop over stdin/stdout.
pub async fn run_plugin_worker(state_dir: PathBuf) -> std::io::Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let n = read_bounded_line(&mut reader, &mut buf, MAX_IPC_LINE_BYTES).await?;
        if n == 0 {
            break;
        }
        let line = String::from_utf8_lossy(&buf);
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<PluginWorkerEnvelope>(trimmed) {
            Ok(env) => match handle_plugin_control_rpc(&state_dir, &env.method, env.params).await {
                Ok(val) => jsonrpc_ok(&env.id, val),
                Err(err) => jsonrpc_err(&env.id, err.code(), err.to_string()),
            },
            Err(err) => jsonrpc_err("", "invalid_arguments", format!("invalid worker request: {err}")),
        };
        let mut out = serde_json::to_vec(&resp)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        out.push(b'\n');
        stdout.write_all(&out).await?;
        stdout.flush().await?;
    }
    Ok(())
}

/// Run one oneshot `--plugin-rpc <rpc>` JSON-RPC 2.0 invocation over stdin/stdout.
pub async fn run_plugin_oneshot(state_dir: PathBuf, rpc: &str) -> std::io::Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut buf = Vec::new();
    let _ = read_bounded_line(&mut reader, &mut buf, MAX_IPC_LINE_BYTES).await?;
    let line = String::from_utf8_lossy(&buf);
    let trimmed = line.trim();
    let (id, method, params) = if trimmed.is_empty() {
        (String::new(), rpc.to_string(), Value::Null)
    } else if let Ok(env) = serde_json::from_str::<PluginWorkerEnvelope>(trimmed) {
        (env.id, env.method, env.params)
    } else if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
        (
            val.get("id").and_then(Value::as_str).unwrap_or("").to_string(),
            val.get("method")
                .and_then(Value::as_str)
                .unwrap_or(rpc)
                .to_string(),
            val.get("params").cloned().unwrap_or(val),
        )
    } else {
        (String::new(), rpc.to_string(), Value::Null)
    };
    let resp = match handle_plugin_control_rpc(&state_dir, &method, params).await {
        Ok(val) => jsonrpc_ok(&id, val),
        Err(err) => jsonrpc_err(&id, err.code(), err.to_string()),
    };
    let mut out = serde_json::to_vec(&resp)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    out.push(b'\n');
    stdout.write_all(&out).await?;
    stdout.flush().await
}

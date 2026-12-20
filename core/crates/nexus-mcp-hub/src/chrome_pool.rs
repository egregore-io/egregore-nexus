//! Shared Chrome DevTools MCP 1.2.0 with caller-owned contexts and generation-pinned pages.
//!
//! The native server has a shared selected page. Every call runs in one transaction covering
//! reconciliation, selection, action and response collection. Native page lists are never
//! forwarded as text; results are rebuilt from validated structured data. This is a closed
//! page-tool adapter, not a generic Chrome/extension/browser administration interface.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;

use crate::grants::GrantStore;
use crate::session::SessionTable;
use crate::types::{
    wire_tool_name, HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest,
    ToolEffect, ToolSpec, VerifiedCaller, CHROME_DEVTOOLS_PROVIDER_ID, DEFAULT_TOOL_TIMEOUT_MS,
};
use crate::upstream::{ManagedStdioConfig, ManagedStdioProvider, ManagedStdioTransaction};

const MAX_CALLERS: usize = 1024;
const MAX_PAGES: usize = 4096;
const TOOLS: &[&str] = &[
    "list_pages",
    "new_page",
    "select_page",
    "close_page",
    "navigate_page",
    "take_snapshot",
    "take_screenshot",
    "evaluate_script",
    "press_key",
    "wait_for",
    "handle_dialog",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChromePoolConfig {
    pub upstream: ManagedStdioConfig,
}

impl ChromePoolConfig {
    pub fn default_npx() -> Self {
        Self {
            upstream: ManagedStdioConfig {
                id: CHROME_DEVTOOLS_PROVIDER_ID.into(),
                display_name: "Chrome DevTools (shared)".into(),
                command: "npx".into(),
                args: vec![
                    "-y".into(),
                    "chrome-devtools-mcp@1.2.0".into(),
                    "--headless".into(),
                    "--isolated".into(),
                    "--experimentalStructuredContent".into(),
                    "--experimentalPageIdRouting".into(),
                    "--usageStatistics=false".into(),
                ],
                env: Default::default(),
                idle_ttl_sec: 600,
                default_timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CallerKey {
    agent: String,
    session: String,
    incarnation: String,
    close_epoch: u64,
}
impl CallerKey {
    fn from(caller: &VerifiedCaller, close_epoch: u64) -> Self {
        Self {
            agent: caller.agent_id.clone(),
            session: caller.session_id.clone(),
            incarnation: caller.incarnation_id.clone(),
            close_epoch,
        }
    }
    fn context(&self, generation: u64) -> String {
        let mut hash = Sha256::new();
        hash.update(b"nexus-shared-chrome-v1\0");
        for value in [&self.agent, &self.session, &self.incarnation] {
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
        hash.update(generation.to_be_bytes());
        hash.update(self.close_epoch.to_be_bytes());
        format!("nexus-{}", hex::encode(hash.finalize()))
    }
}

#[derive(Debug, Clone)]
struct NativePage {
    id: u64,
    url: String,
    context: Option<String>,
    selected: bool,
}
impl NativePage {
    fn public(&self, selected: Option<u64>) -> Value {
        json!({"id":self.id, "url":self.url, "selected":Some(self.id)==selected})
    }
}

#[derive(Default)]
struct CallerPages {
    selected: Option<u64>,
    pages: BTreeMap<u64, NativePage>,
}
#[derive(Default)]
struct PoolState {
    generation: u64,
    callers: BTreeMap<CallerKey, CallerPages>,
    catalog: Vec<ToolSpec>,
}

pub struct SharedChromeProvider {
    inner: ManagedStdioProvider,
    timeout_ms: u64,
    grants: Arc<GrantStore>,
    sessions: Arc<SessionTable>,
    state: AsyncMutex<PoolState>,
    cached_catalog: Mutex<Option<Vec<ToolSpec>>>,
    close_epochs: Mutex<BTreeMap<(String, String), u64>>,
    started: AtomicBool,
    fenced: AtomicBool,
}

fn public_error(error: HubError) -> HubError {
    // Native JSON-RPC diagnostics can contain page URLs/body text. Preserve only typed state,
    // never arbitrary upstream error payloads or caller/context identifiers.
    match error {
        HubError::Timeout(ms) => HubError::Timeout(ms),
        HubError::PermissionDenied(_) => HubError::PermissionDenied("Chrome call denied".into()),
        HubError::SessionNotFound(_) => {
            HubError::SessionNotFound("Chrome MCP session is no longer current".into())
        }
        HubError::SessionForbidden(_) => {
            HubError::SessionForbidden("Chrome session is closed".into())
        }
        HubError::InvalidArguments(_) => {
            HubError::InvalidArguments("unsupported Chrome arguments".into())
        }
        HubError::UnknownTool(_) => HubError::UnknownTool("unsupported Chrome tool".into()),
        HubError::ProviderOffline(_) => {
            HubError::ProviderOffline("Chrome generation is unavailable".into())
        }
        _ => {
            HubError::Upstream("Chrome operation failed or returned an unsupported response".into())
        }
    }
}

fn unsupported() -> HubError {
    HubError::Upstream("unsupported Chrome structured response".into())
}
fn invalid(message: &str) -> HubError {
    HubError::InvalidArguments(message.into())
}
fn owned_denial() -> HubError {
    HubError::PermissionDenied("Chrome page is not owned by this caller".into())
}

impl SharedChromeProvider {
    pub fn new(
        config: ChromePoolConfig,
        grants: Arc<GrantStore>,
        sessions: Arc<SessionTable>,
    ) -> Result<Self, HubError> {
        if config.upstream.id != CHROME_DEVTOOLS_PROVIDER_ID {
            return Err(invalid("shared Chrome provider id must be chrome_devtools"));
        }
        let timeout_ms = config
            .upstream
            .default_timeout_ms
            .clamp(100, crate::types::MAX_TOOL_TIMEOUT_MS);
        Ok(Self {
            inner: ManagedStdioProvider::new(config.upstream)?,
            timeout_ms,
            grants,
            sessions,
            state: AsyncMutex::new(PoolState::default()),
            cached_catalog: Mutex::new(None),
            close_epochs: Mutex::new(BTreeMap::new()),
            started: AtomicBool::new(false),
            fenced: AtomicBool::new(false),
        })
    }

    pub fn spawn_count(&self) -> u64 {
        self.inner.spawn_count()
    }
    pub async fn current_pid(&self) -> Option<u32> {
        self.inner.current_pid().await
    }

    fn capture_epoch(&self, caller: &VerifiedCaller) -> Result<u64, HubError> {
        let mut epochs = self
            .close_epochs
            .lock()
            .map_err(|_| HubError::Internal("Chrome close fence poisoned".into()))?;
        let key = (caller.agent_id.clone(), caller.session_id.clone());
        if !epochs.contains_key(&key) && epochs.len() >= MAX_CALLERS {
            return Err(HubError::ProviderOffline(
                "Chrome caller fence capacity exhausted".into(),
            ));
        }
        Ok(*epochs.entry(key).or_insert(0))
    }

    fn admit(
        &self,
        caller: &VerifiedCaller,
        tool: &str,
        epoch: u64,
        mcp_session_id: Option<&str>,
    ) -> Result<(), HubError> {
        if self.fenced.load(Ordering::Acquire) {
            return Err(HubError::ProviderOffline("Chrome provider retired".into()));
        }
        if !self
            .grants
            .evaluate(caller, CHROME_DEVTOOLS_PROVIDER_ID, tool)
            .allowed
        {
            return Err(HubError::PermissionDenied(
                "Chrome tool denied by MCP grants".into(),
            ));
        }
        // Canonical transport ownership may have been checked before a queued call or a
        // DELETE. Revalidate it at each final write instead of treating saved caller metadata
        // as proof that an old MCP session remains active.
        if let Some(sid) = mcp_session_id {
            self.sessions.verify_owner(sid, caller)?;
        }
        let epochs = self
            .close_epochs
            .lock()
            .map_err(|_| HubError::Internal("Chrome close fence poisoned".into()))?;
        if epochs
            .get(&(caller.agent_id.clone(), caller.session_id.clone()))
            .copied()
            != Some(epoch)
        {
            return Err(if mcp_session_id.is_some() {
                HubError::SessionNotFound("Chrome caller was closed while queued".into())
            } else {
                HubError::SessionForbidden("Chrome caller was closed while queued".into())
            });
        }
        drop(epochs);
        Ok(())
    }

    async fn native(
        tx: &mut ManagedStdioTransaction<'_>,
        tool: &str,
        arguments: Value,
        admit: &(dyn Fn() -> Result<(), HubError> + Send + Sync),
    ) -> Result<ToolCallOutcome, HubError> {
        let result = tx
            .rpc(
                "tools/call",
                json!({"name":tool,"arguments":arguments}),
                admit,
            )
            .await?;
        let object = result.as_object().ok_or_else(unsupported)?;
        let content = object
            .get("content")
            .and_then(Value::as_array)
            .ok_or_else(unsupported)?
            .clone();
        let is_error = match object.get("isError") {
            None => false,
            Some(Value::Bool(v)) => *v,
            _ => return Err(unsupported()),
        };
        Ok(ToolCallOutcome {
            content,
            is_error,
            structured_content: object.get("structuredContent").cloned(),
        })
    }

    fn pages(outcome: &ToolCallOutcome) -> Result<Vec<NativePage>, HubError> {
        if outcome.is_error {
            return Err(unsupported());
        }
        let object = outcome
            .structured_content
            .as_ref()
            .and_then(Value::as_object)
            .ok_or_else(unsupported)?;
        // Version 1.2 omits `pages` when there are no regular pages.
        let array = match object.get("pages") {
            None => return Ok(Vec::new()),
            Some(v) => v.as_array().ok_or_else(unsupported)?,
        };
        if array.len() > MAX_PAGES {
            return Err(unsupported());
        }
        let mut seen = BTreeSet::new();
        array
            .iter()
            .map(|page| {
                let object = page.as_object().ok_or_else(unsupported)?;
                let id = object
                    .get("id")
                    .and_then(Value::as_u64)
                    .filter(|id| *id <= 9_007_199_254_740_991)
                    .ok_or_else(unsupported)?;
                let url = object
                    .get("url")
                    .and_then(Value::as_str)
                    .filter(|s| s.len() <= 65536)
                    .ok_or_else(unsupported)?
                    .to_string();
                if !matches!(object.get("selected"), Some(Value::Bool(_))) || !seen.insert(id) {
                    return Err(unsupported());
                }
                let context = match object.get("isolatedContext") {
                    None => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    _ => return Err(unsupported()),
                };
                Ok(NativePage {
                    id,
                    url,
                    context,
                    selected: object["selected"].as_bool().expect("checked selected"),
                })
            })
            .collect()
    }

    fn reconcile(state: &mut PoolState, pages: &[NativePage]) {
        for (key, owned) in &mut state.callers {
            let context = key.context(state.generation);
            owned.pages = pages
                .iter()
                .filter(|p| p.context.as_deref() == Some(context.as_str()))
                .map(|p| (p.id, p.clone()))
                .collect();
            if !owned
                .selected
                .is_some_and(|id| owned.pages.contains_key(&id))
            {
                owned.selected = owned
                    .pages
                    .values()
                    .find(|p| p.selected)
                    .map(|p| p.id)
                    .or_else(|| owned.pages.keys().next().copied());
            }
        }
    }

    async fn catalog(
        state: &mut PoolState,
        tx: &mut ManagedStdioTransaction<'_>,
    ) -> Result<(), HubError> {
        if state.generation == tx.generation() && !state.catalog.is_empty() {
            return Ok(());
        }
        // Never carry ownership or selected-page state into an upstream replacement.
        state.generation = tx.generation();
        state.callers.clear();
        state.catalog.clear();
        let result = tx.rpc("tools/list", json!({}), &|| Ok(())).await?;
        let tools = result
            .get("tools")
            .and_then(Value::as_array)
            .ok_or_else(unsupported)?;
        for mandatory in ["list_pages", "new_page", "select_page", "close_page"] {
            let spec = tools
                .iter()
                .find(|v| v.get("name").and_then(Value::as_str) == Some(mandatory))
                .ok_or_else(unsupported)?;
            let prop = spec
                .pointer("/inputSchema/properties")
                .and_then(Value::as_object)
                .ok_or_else(unsupported)?;
            if mandatory == "new_page"
                && prop
                    .get("isolatedContext")
                    .and_then(|v| v.get("type"))
                    .and_then(Value::as_str)
                    != Some("string")
            {
                return Err(unsupported());
            }
            if matches!(mandatory, "select_page" | "close_page")
                && prop
                    .get("pageId")
                    .and_then(|v| v.get("type"))
                    .and_then(Value::as_str)
                    != Some("number")
            {
                return Err(unsupported());
            }
        }
        let mut catalog = Vec::new();
        for entry in tools {
            let Some(name) = entry.get("name").and_then(Value::as_str) else {
                return Err(unsupported());
            };
            if !TOOLS.contains(&name) {
                continue;
            }
            let mut schema = entry.get("inputSchema").cloned().ok_or_else(unsupported)?;
            let properties = schema
                .get_mut("properties")
                .and_then(Value::as_object_mut)
                .ok_or_else(unsupported)?;
            properties.remove("isolatedContext");
            if !matches!(name, "list_pages" | "new_page")
                && properties
                    .get("pageId")
                    .and_then(|p| p.get("type"))
                    .and_then(Value::as_str)
                    != Some("number")
            {
                // A wrapper selection mutex cannot stop autonomous page closure. Native1.2
                // refreshes pages before each RPC and may silently select another page. Only
                // an explicit numeric native route can make a missing target fail closed.
                continue;
            }
            // 1.2 UID lookup searches every page, not only selected-page context. Do not expose
            // a UID or script argument port until that independent resource fence is qualified.
            properties.remove("uid");
            properties.remove("serviceWorkerId");
            properties.remove("filePath");
            if name == "evaluate_script" {
                properties.remove("args");
            }
            if !matches!(name, "list_pages" | "new_page") {
                properties.insert("pageId".into(),json!({"type":"integer","minimum":0,"description":"Caller-owned page id; omitted uses this caller's selection."}));
            }
            if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
                required.retain(|field| {
                    !matches!(
                        field.as_str(),
                        Some("pageId" | "isolatedContext" | "uid" | "serviceWorkerId" | "filePath")
                    ) && !(name == "evaluate_script" && field.as_str() == Some("args"))
                });
            }
            catalog.push(ToolSpec {
                id: name.into(),
                wire_name: wire_tool_name(CHROME_DEVTOOLS_PROVIDER_ID, name)?,
                provider_id: CHROME_DEVTOOLS_PROVIDER_ID.into(),
                title: None,
                description: entry
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .into(),
                input_schema: schema,
                output_schema: None,
                effect: if matches!(name, "list_pages" | "take_snapshot" | "take_screenshot") {
                    ToolEffect::Read
                } else {
                    ToolEffect::Write
                },
                annotations: None,
                resource_scope: Some("mcp:chrome_devtools/caller-pages".into()),
                timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            });
        }
        state.catalog = catalog;
        Ok(())
    }

    fn pages_output(owned: &CallerPages) -> ToolCallOutcome {
        ToolCallOutcome::ok_json(
            json!({"pages":owned.pages.values().map(|p|p.public(owned.selected)).collect::<Vec<_>>()}),
        )
    }

    fn output(outcome: ToolCallOutcome, owned: &CallerPages) -> Result<ToolCallOutcome, HubError> {
        if outcome.is_error {
            return Ok(ToolCallOutcome::err_text(
                "Chrome operation failed; caller page ownership was reconciled",
            ));
        }
        let raw = outcome
            .structured_content
            .as_ref()
            .and_then(Value::as_object)
            .ok_or_else(unsupported)?;
        let known = [
            "message",
            "navigatedToUrl",
            "navigationTimeout",
            "viewport",
            "dialog",
            "snapshot",
            "snapshotFilePath",
            "pages",
            "networkConditions",
            "geolocation",
            "userAgent",
            "cpuThrottlingRate",
            "colorScheme",
            "extensionPages",
            "extensionServiceWorkers",
            "thirdPartyDeveloperTools",
            "webmcpTools",
            "errorMessage",
        ];
        if raw.keys().any(|key| !known.contains(&key.as_str())) {
            return Err(unsupported());
        }
        let mut output = serde_json::Map::new();
        // Closed, page-scoped 1.2 result fields; never forward raw `content[].text`, global
        // extension/service-worker lists, third-party tool declarations, or unknown structures.
        for key in [
            "message",
            "navigatedToUrl",
            "navigationTimeout",
            "viewport",
            "dialog",
            "snapshot",
            "snapshotFilePath",
        ] {
            if let Some(value) = raw.get(key) {
                output.insert(key.into(), value.clone());
            }
        }
        output.insert(
            "pages".into(),
            Value::Array(
                owned
                    .pages
                    .values()
                    .map(|p| p.public(owned.selected))
                    .collect(),
            ),
        );
        let mut result = ToolCallOutcome::ok_json(Value::Object(output));
        for block in outcome.content {
            if block.get("type").and_then(Value::as_str) == Some("image") {
                // Image bytes are produced only after selection of the positively owned page.
                result.content.push(block);
            }
        }
        Ok(result)
    }

    async fn execute(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        if !TOOLS.contains(&req.tool_id.as_str()) {
            return Err(HubError::UnknownTool(req.tool_id));
        }
        let close_epoch = self.capture_epoch(&req.caller)?;
        self.admit(
            &req.caller,
            &req.tool_id,
            close_epoch,
            req.mcp_session_id.as_deref(),
        )?;
        let mut arguments = req
            .arguments
            .as_object()
            .cloned()
            .ok_or_else(|| invalid("Chrome arguments must be an object"))?;
        if arguments.contains_key("isolatedContext")
            || arguments.contains_key("pageIdx")
            || arguments.contains_key("uid")
            || arguments.contains_key("serviceWorkerId")
            || arguments.contains_key("filePath")
            || (req.tool_id == "evaluate_script" && arguments.contains_key("args"))
        {
            return Err(invalid(
                "caller context, UID/script-argument, filePath and pageIdx inputs are not accepted",
            ));
        }
        let timeout = (if req.timeout_ms == 0 {
            self.timeout_ms
        } else {
            req.timeout_ms
        })
        .clamp(100, crate::types::MAX_TOOL_TIMEOUT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout);
        let mut state = tokio::time::timeout_at(deadline, self.state.lock())
            .await
            .map_err(|_| HubError::Timeout(timeout))?;
        self.admit(
            &req.caller,
            &req.tool_id,
            close_epoch,
            req.mcp_session_id.as_deref(),
        )?;
        let remaining = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_millis() as u64;
        if remaining < 100 {
            return Err(HubError::Timeout(timeout));
        }
        let mut tx = self.inner.transaction(remaining).await?;
        Self::catalog(&mut state, &mut tx).await?;
        if let Ok(mut cached) = self.cached_catalog.lock() {
            *cached = Some(state.catalog.clone());
        }
        self.started.store(true, Ordering::Release);
        if !state.catalog.iter().any(|tool| tool.id == req.tool_id) {
            return Err(HubError::UnknownTool(req.tool_id));
        }
        self.admit(
            &req.caller,
            &req.tool_id,
            close_epoch,
            req.mcp_session_id.as_deref(),
        )?;
        let key = CallerKey::from(&req.caller, close_epoch);
        if !state.callers.contains_key(&key) && state.callers.len() >= MAX_CALLERS {
            return Err(HubError::ProviderOffline(
                "Chrome caller capacity exhausted".into(),
            ));
        }
        state.callers.entry(key.clone()).or_default();
        let admit = || {
            self.admit(
                &req.caller,
                &req.tool_id,
                close_epoch,
                req.mcp_session_id.as_deref(),
            )
        };
        let before = Self::native(&mut tx, "list_pages", json!({}), &admit).await?;
        let pages = Self::pages(&before)?;
        Self::reconcile(&mut state, &pages);
        let requested = match arguments.remove("pageId") {
            None => None,
            Some(v) => Some(
                v.as_u64()
                    .ok_or_else(|| invalid("pageId must be a native numeric id"))?,
            ),
        };
        if matches!(req.tool_id.as_str(), "list_pages" | "new_page") && requested.is_some() {
            return Err(invalid("pageId is not valid for this operation"));
        }
        if req.tool_id == "list_pages" {
            // Native list_pages also describes the globally selected page's dialog/emulation.
            // Only the independently filtered pages collection belongs to this caller.
            return Ok(Self::pages_output(
                state.callers.get(&key).expect("caller exists"),
            ));
        }
        if req.tool_id == "new_page" {
            arguments.insert(
                "isolatedContext".into(),
                Value::String(key.context(state.generation)),
            );
        } else {
            let caller = state.callers.get_mut(&key).expect("caller exists");
            let page = requested.or(caller.selected).ok_or_else(owned_denial)?;
            if !caller.pages.contains_key(&page) {
                return Err(owned_denial());
            }
            // This RPC and the later page-less action share the process + provider locks.
            let selected =
                Self::native(&mut tx, "select_page", json!({"pageId":page}), &admit).await?;
            if selected.is_error {
                return Err(owned_denial());
            }
            let selected_pages = Self::pages(&selected)?;
            if !selected_pages.iter().any(|p| {
                p.id == page
                    && p.selected
                    && p.context.as_deref() == Some(key.context(tx.generation()).as_str())
            }) {
                tx.retire();
                return Err(owned_denial());
            }
            caller.selected = Some(page);
            // Forward the owned ID even when the caller omitted it. If the page disappears
            // after selection, native must reject this ID, never act on its global fallback.
            arguments.insert("pageId".into(), json!(page));
        }
        let outcome = Self::native(&mut tx, &req.tool_id, Value::Object(arguments), &admit).await?;
        // new_page navigation errors may still create a page. Reconcile success and errors
        // alike before releasing the transaction. If this cannot be proven, retire generation.
        let after = match Self::native(&mut tx, "list_pages", json!({}), &admit)
            .await
            .and_then(|o| Self::pages(&o))
        {
            Ok(pages) => pages,
            Err(error) => {
                tx.retire();
                return Err(error);
            }
        };
        Self::reconcile(&mut state, &after);
        if req.tool_id == "new_page" {
            let old: BTreeSet<_> = pages.iter().map(|p| p.id).collect();
            let caller = state.callers.get_mut(&key).expect("caller exists");
            let created: Vec<_> = caller
                .pages
                .keys()
                .copied()
                .filter(|id| !old.contains(id))
                .collect();
            if let [id] = created.as_slice() {
                caller.selected = Some(*id);
            } else if !outcome.is_error {
                tx.retire();
                return Err(unsupported());
            }
        }
        let owned = state.callers.get(&key).expect("caller exists");
        if req.tool_id == "close_page" {
            return if outcome.is_error {
                Ok(ToolCallOutcome::err_text(
                    "Chrome page could not be closed; ownership retained",
                ))
            } else {
                Ok(Self::pages_output(owned))
            };
        }
        if !outcome.is_error
            && !after
                .iter()
                .any(|p| p.selected && owned.pages.contains_key(&p.id))
        {
            // A page can close itself during script/navigation. Never return selected-page
            // metadata if native response construction moved to another caller's page.
            return Err(unsupported());
        }
        Self::output(outcome, owned)
    }
}

#[async_trait]
impl McpProvider for SharedChromeProvider {
    fn id(&self) -> &str {
        CHROME_DEVTOOLS_PROVIDER_ID
    }
    fn display_name(&self) -> &str {
        "Chrome DevTools (shared)"
    }
    fn kind(&self) -> ProviderKind {
        ProviderKind::ManagedStdio
    }
    fn is_lazy_unstarted(&self) -> bool {
        !self.started.load(Ordering::Acquire)
    }
    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        if self.fenced.load(Ordering::Acquire) {
            return None;
        }
        self.cached_catalog.lock().ok().and_then(|g| g.clone())
    }
    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        if self.fenced.load(Ordering::Acquire) {
            return Err(HubError::ProviderOffline("Chrome provider retired".into()));
        }
        let deadline = tokio::time::Instant::now() + Duration::from_millis(self.timeout_ms);
        let mut state = tokio::time::timeout_at(deadline, self.state.lock())
            .await
            .map_err(|_| HubError::Timeout(self.timeout_ms))?;
        let remaining = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_millis() as u64;
        if remaining < 100 {
            return Err(HubError::Timeout(self.timeout_ms));
        }
        let mut tx = self
            .inner
            .transaction(remaining)
            .await
            .map_err(public_error)?;
        Self::catalog(&mut state, &mut tx)
            .await
            .map_err(public_error)?;
        if let Ok(mut cached) = self.cached_catalog.lock() {
            *cached = Some(state.catalog.clone());
        }
        self.started.store(true, Ordering::Release);
        Ok(state.catalog.clone())
    }
    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        self.execute(req).await.map_err(public_error)
    }
    async fn close_caller_session(&self, agent_id: &str, session_id: &str) {
        // DELETE closes an MCP transport, not the Nexus session. Advance a fence before
        // waiting, so already-queued calls cannot reopen; later initialized/stateless calls
        // capture the new epoch and get a fresh context. Old cleanup ownership is retained.
        let cutoff = if let Ok(mut epochs) = self.close_epochs.lock() {
            let key = (agent_id.to_string(), session_id.to_string());
            if !epochs.contains_key(&key) && epochs.len() >= MAX_CALLERS {
                return;
            }
            let epoch = epochs.entry(key).or_insert(0);
            let Some(next) = epoch.checked_add(1) else {
                self.fenced.store(true, Ordering::Release);
                return;
            };
            *epoch = next;
            next
        } else {
            self.fenced.store(true, Ordering::Release);
            return;
        };
        let mut state = self.state.lock().await;
        let generation = state.generation;
        let keys: Vec<_> = state
            .callers
            .keys()
            .filter(|k| k.agent == agent_id && k.session == session_id && k.close_epoch < cutoff)
            .cloned()
            .collect();
        let Ok(Some(mut tx)) = self.inner.existing_transaction(generation, 3000).await else {
            return;
        };
        let Ok(native) = Self::native(&mut tx, "list_pages", json!({}), &|| Ok(())).await else {
            return;
        };
        let Ok(pages) = Self::pages(&native) else {
            tx.retire();
            return;
        };
        Self::reconcile(&mut state, &pages);
        for key in keys {
            let ids: Vec<_> = state
                .callers
                .get(&key)
                .map(|s| s.pages.keys().copied().collect())
                .unwrap_or_default();
            for id in ids {
                match Self::native(&mut tx, "close_page", json!({"pageId":id}), &|| Ok(())).await {
                    Ok(result) if !result.is_error => {
                        if let Some(caller) = state.callers.get_mut(&key) {
                            caller.pages.remove(&id);
                        }
                    }
                    _ => {} // Native last-page refusal retains ownership for later retirement.
                }
            }
            if state.callers.get(&key).is_some_and(|s| s.pages.is_empty()) {
                state.callers.remove(&key);
            }
        }
    }
    async fn reap_idle(&self) -> bool {
        let Ok(mut state) = self.state.try_lock() else {
            return false;
        };
        let reaped = self.inner.reap_if_idle().await;
        if reaped {
            state.callers.clear();
            state.catalog.clear();
            self.started.store(false, Ordering::Release);
        }
        reaped
    }
    async fn shutdown(&self) {
        self.fenced.store(true, Ordering::Release);
        let _state = self.state.lock().await;
        self.inner.shutdown().await;
    }
}

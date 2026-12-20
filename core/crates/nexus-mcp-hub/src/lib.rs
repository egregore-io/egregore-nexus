//! `nexus-mcp-hub` — Per-machine Nexus MCP Hub SDK service (Slice 2A).
//!
//! Runs as a separate process behind the Gateway (`nexus mcp-hub`), hosting:
//! - Streamable HTTP `/mcp` server (`initialize`, `tools/list`, `tools/call`, SSE notifications,
//!   `DELETE /mcp` teardown, strict MCP 2025-03-26 `Origin` validation, `404` expired vs `403`
//!   foreign `Mcp-Session-Id`)
//! - Agent-bound hub bearer tokens (`TokenRegistry`) with `0600` SHA-256 digest persistence across
//!   hub restarts (never storing raw tokens)
//! - Generic provider registry (`McpProvider`) with built-in `nexus_bus` provider (bare bus tool
//!   names behind a swappable `BrokerClient` seam and explicit `brokerMode` readiness indicator)
//! - Local per-agent soft focus toggles (`FocusStore`) with `playwright` default browser and
//!   `chrome_devtools` off by default
//! - Supervised single-instance `managed_stdio` upstream runner (`ManagedStdioProvider`) with
//!   private Unix process-group cleanup, whole-operation deadlines, and service-owned idle reaping
//! - Central credential vault (`SecretVault` trait + `OsKeyringVault` + honest `UnavailableVault`)

pub mod broker;
pub mod browser_pool;
pub mod builtin_bus;
pub mod chrome_pool;
pub mod dynamic;
pub mod focus;
pub mod grants;
pub mod http;
pub mod session;
pub mod tokens;
pub mod types;
pub mod upstream;
pub mod vault;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::Router;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::broker::{BrokerClient, BrokerMode, StubBrokerClient};
use crate::browser_pool::{PlaywrightPoolConfig, SharedPlaywrightProvider};
use crate::builtin_bus::NexusBusProvider;
use crate::dynamic::{
    DynamicProvider, DynamicToolDecl, HeartbeatResponse, RegisterDynamicProviderRequest,
    RegisterDynamicProviderResponse, RegistrationEnd,
};
use crate::focus::FocusStore;
use crate::grants::{
    EffectiveGrantsReport, EffectiveProviderGrant, EffectiveToolGrant, GrantStore,
};
use crate::session::SessionTable;
use crate::tokens::{generate_admin_token, TokenRegistry};
use crate::types::{
    validate_provider_id, CallerOrigin, HubError, McpProvider, ProviderKind, ProviderSummary,
    ToolSpec, VerifiedCaller, BUILTIN_BUS_PROVIDER_ID,
};
use crate::vault::{open_default_vault, InMemoryVault, SecretVault};

/// Default loopback bind address for `nexus mcp-hub`.
pub const DEFAULT_HUB_BIND: &str = "127.0.0.1:4102";

/// Default background idle-reaper sweep interval inside [`McpHub::serve`].
pub const DEFAULT_REAP_INTERVAL: Duration = Duration::from_secs(5);

/// Startup configuration for [`McpHub`].
#[derive(Debug, Clone)]
pub struct HubConfig {
    pub node_name: String,
    pub bind_addr: SocketAddr,
    pub state_dir: Option<PathBuf>,
    pub admin_token: Option<String>,
    /// Optional shared Playwright browser pool registered lazily on hub bootstrap.
    pub playwright: Option<PlaywrightPoolConfig>,
    /// Optional caller-fenced Chrome pool; opt-in until native qualification/cutover.
    pub chrome_devtools: Option<chrome_pool::ChromePoolConfig>,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            node_name: "local".to_string(),
            bind_addr: DEFAULT_HUB_BIND.parse().expect("valid default bind addr"),
            state_dir: None,
            admin_token: None,
            playwright: None,
            chrome_devtools: None,
        }
    }
}

/// Core per-machine MCP Hub instance.
pub struct McpHub {
    node_name: String,
    mcp_url: String,
    broker_mode: BrokerMode,
    admin_token: String,
    tokens: TokenRegistry,
    sessions: Arc<SessionTable>,
    focus: FocusStore,
    grants: Arc<GrantStore>,
    vault: Arc<dyn SecretVault>,
    providers: RwLock<BTreeMap<String, Arc<dyn McpProvider>>>,
    dynamic_providers: RwLock<BTreeMap<String, Arc<DynamicProvider>>>,
    /// Bounded, expiring record of dynamic provider ids removed by unregister (T-896): a fresh
    /// `tools/call` to one of their tools reports `ProviderOffline` (-32004, like an in-flight
    /// call interrupted by the removal) instead of `UnknownTool` (-32601).
    /// Order: acquire `providers` first, then `dynamic_providers` if needed, then this lock.
    /// Publishing or clearing a tombstone on a registry change shares the provider write guard.
    removed_dynamic: std::sync::Mutex<std::collections::VecDeque<(String, std::time::Instant)>>,
    /// Optional neutral tool-call admission seam (T-976). Default `None` (existing behavior).
    admission_hook: RwLock<Option<Arc<dyn types::ToolAdmissionHook>>>,
    /// Optional bridge to Nexus Core's `plugin.mcp.*` double-gating IPC (T-1866 Slice 8).
    plugin_tools: RwLock<Option<Arc<dyn types::PluginToolsBridge>>>,
}

/// How many removed dynamic provider ids are remembered, and for how long (T-896).
pub const REMOVED_DYNAMIC_TOMBSTONES: usize = 256;
pub const REMOVED_DYNAMIC_TOMBSTONE_TTL: std::time::Duration = std::time::Duration::from_secs(600);

impl McpHub {
    /// Construct a hub with the built-in `nexus_bus` provider wired to `broker` (in-memory tokens).
    pub fn with_components(
        node_name: impl Into<String>,
        admin_token: impl Into<String>,
        broker: Arc<dyn BrokerClient>,
        focus: FocusStore,
        vault: Arc<dyn SecretVault>,
    ) -> Result<Arc<Self>, HubError> {
        let node = node_name.into();
        let tokens = TokenRegistry::new(node.clone());
        Self::with_all_components(
            node,
            format!("http://{DEFAULT_HUB_BIND}/mcp"),
            admin_token,
            broker,
            tokens,
            focus,
            vault,
        )
    }

    /// Construct a hub with explicit advertised `/mcp` URL and `TokenRegistry`.
    pub fn with_all_components(
        node_name: impl Into<String>,
        mcp_url: impl Into<String>,
        admin_token: impl Into<String>,
        broker: Arc<dyn BrokerClient>,
        tokens: TokenRegistry,
        focus: FocusStore,
        vault: Arc<dyn SecretVault>,
    ) -> Result<Arc<Self>, HubError> {
        Self::with_all_components_and_grants(
            node_name,
            mcp_url,
            admin_token,
            broker,
            tokens,
            focus,
            GrantStore::in_memory(),
            vault,
        )
    }

    /// Construct a hub with explicit advertised `/mcp` URL, `TokenRegistry`, and `GrantStore`.
    #[allow(clippy::too_many_arguments)]
    pub fn with_all_components_and_grants(
        node_name: impl Into<String>,
        mcp_url: impl Into<String>,
        admin_token: impl Into<String>,
        broker: Arc<dyn BrokerClient>,
        tokens: TokenRegistry,
        focus: FocusStore,
        grants: GrantStore,
        vault: Arc<dyn SecretVault>,
    ) -> Result<Arc<Self>, HubError> {
        let broker_mode = broker.broker_mode();
        let hub = Arc::new(Self {
            node_name: node_name.into(),
            mcp_url: mcp_url.into(),
            broker_mode,
            admin_token: admin_token.into(),
            tokens,
            sessions: Arc::new(SessionTable::new()),
            focus,
            grants: Arc::new(grants),
            vault,
            providers: RwLock::new(BTreeMap::new()),
            dynamic_providers: RwLock::new(BTreeMap::new()),
            removed_dynamic: std::sync::Mutex::new(std::collections::VecDeque::new()),
            admission_hook: RwLock::new(None),
            plugin_tools: RwLock::new(None),
        });
        let bus_provider: Arc<dyn McpProvider> = Arc::new(NexusBusProvider::new(broker));
        hub.register_provider(bus_provider)?;
        Ok(hub)
    }

    /// Construct a hub from [`HubConfig`] using the pre-v2 [`StubBrokerClient`] seam.
    ///
    /// Note: callers starting a production service MUST enforce the stub readiness barrier before
    /// advertising discovery (see `nexus mcp-hub run --allow-stub-broker`).
    pub fn from_config(config: &HubConfig) -> Result<Arc<Self>, HubError> {
        Self::from_config_with_broker(config, Arc::new(StubBrokerClient::new()))
    }

    /// Construct a hub from [`HubConfig`] backed by an explicit [`BrokerClient`].
    pub fn from_config_with_broker(
        config: &HubConfig,
        broker: Arc<dyn BrokerClient>,
    ) -> Result<Arc<Self>, HubError> {
        let admin_token = config
            .admin_token
            .clone()
            .unwrap_or_else(generate_admin_token);
        let (tokens, focus, grants, vault): (
            TokenRegistry,
            FocusStore,
            GrantStore,
            Arc<dyn SecretVault>,
        ) = match &config.state_dir {
            Some(dir) => {
                std::fs::create_dir_all(dir).map_err(|err| {
                    HubError::Internal(format!(
                        "failed to create hub state dir '{}': {err}",
                        dir.display()
                    ))
                })?;
                let tokens =
                    TokenRegistry::from_file(config.node_name.clone(), dir.join("tokens.json"))?;
                let focus = FocusStore::from_file(dir.join("focus.json"));
                let grants = GrantStore::from_file(dir.join("grants.json"))?;
                let vault = open_default_vault(Some(dir))?;
                (tokens, focus, grants, vault)
            }
            None => (
                TokenRegistry::new(config.node_name.clone()),
                FocusStore::in_memory(),
                GrantStore::in_memory(),
                Arc::new(InMemoryVault::new()),
            ),
        };
        let hub = Self::with_all_components_and_grants(
            config.node_name.clone(),
            format!("http://{}/mcp", config.bind_addr),
            admin_token,
            broker,
            tokens,
            focus,
            grants,
            vault,
        )?;
        if let Some(ref pw_cfg) = config.playwright {
            let pw = SharedPlaywrightProvider::new(pw_cfg.clone())?;
            hub.register_provider(Arc::new(pw))?;
        }
        if let Some(ref chrome_cfg) = config.chrome_devtools {
            let chrome = chrome_pool::SharedChromeProvider::new(
                chrome_cfg.clone(),
                hub.grants_arc(),
                hub.sessions_arc(),
            )?;
            hub.register_provider(Arc::new(chrome))?;
        }
        Ok(hub)
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    pub fn mcp_url(&self) -> &str {
        &self.mcp_url
    }

    pub fn broker_mode(&self) -> BrokerMode {
        self.broker_mode
    }

    /// Server names hosted by this hub that launchers should suppress in per-agent harness config
    /// to avoid duplicate spawning alongside the single `nexus` hub entry.
    ///
    /// Only suppresses legacy `nexus-bus` / `nexus_bus` when `broker_mode == BrokerMode::Live`
    /// so a stub hub never advertises legacy bus suppression.
    pub fn suppressed_servers(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .keys()
            .filter(|id| {
                self.broker_mode == BrokerMode::Live || id.as_str() != BUILTIN_BUS_PROVIDER_ID
            })
            .cloned()
            .collect();
        if self.broker_mode == BrokerMode::Live {
            names.insert("nexus-bus".to_string());
        }
        if names.contains("chrome_devtools") {
            names.insert("chrome-devtools".to_string());
            names.insert("chrome-devtools-mcp".to_string());
        }
        names.into_iter().collect()
    }

    pub fn admin_token(&self) -> &str {
        &self.admin_token
    }

    pub fn tokens(&self) -> &TokenRegistry {
        &self.tokens
    }

    pub fn sessions(&self) -> &SessionTable {
        &self.sessions
    }

    /// Canonical transport-session ownership for providers that queue before effects.
    pub fn sessions_arc(&self) -> Arc<SessionTable> {
        Arc::clone(&self.sessions)
    }

    pub fn focus(&self) -> &FocusStore {
        &self.focus
    }

    pub fn grants(&self) -> &GrantStore {
        &self.grants
    }

    /// Same authoritative grant store for providers that queue work before dispatch.
    pub fn grants_arc(&self) -> Arc<GrantStore> {
        Arc::clone(&self.grants)
    }

    pub fn vault(&self) -> &Arc<dyn SecretVault> {
        &self.vault
    }

    /// Install an optional neutral tool-call admission hook (T-976).
    pub fn set_admission_hook(&self, hook: Option<Arc<dyn types::ToolAdmissionHook>>) {
        let mut guard = self.admission_hook.write().unwrap_or_else(|e| e.into_inner());
        *guard = hook;
    }

    /// Return the currently installed neutral tool-call admission hook, if any.
    pub fn admission_hook(&self) -> Option<Arc<dyn types::ToolAdmissionHook>> {
        self.admission_hook
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Register a provider into the hub, rejecting invalid IDs or duplicate provider IDs.
    pub fn register_provider(&self, provider: Arc<dyn McpProvider>) -> Result<(), HubError> {
        let id = provider.id().to_string();
        validate_provider_id(&id)?;
        let mut guard = self.providers.write().expect("providers lock poisoned");
        if guard.contains_key(&id) {
            return Err(HubError::DuplicateProvider(id));
        }
        self.forget_removed_dynamic(&id);
        guard.insert(id, provider);
        drop(guard);
        self.sessions.notify_tools_list_changed_all();
        Ok(())
    }

    /// Remove a provider by ID and broadcast `notifications/tools/list_changed`.
    pub fn unregister_provider(&self, provider_id: &str) -> Option<Arc<dyn McpProvider>> {
        let (removed, removed_dyn) = {
            let mut providers = self.providers.write().expect("providers lock poisoned");
            let mut dyn_map = self
                .dynamic_providers
                .write()
                .expect("dynamic_providers lock poisoned");
            let removed = providers.remove(provider_id);
            let removed_dyn = dyn_map.remove(provider_id);
            if removed_dyn.is_some() {
                self.remember_removed_dynamic(provider_id);
            }
            (removed, removed_dyn)
        };
        if let Some(d) = removed_dyn {
            d.mark_offline(RegistrationEnd::Unregistered);
        }
        if removed.is_some() {
            self.sessions.notify_tools_list_changed_all();
        }
        removed
    }

    pub fn get_provider(&self, provider_id: &str) -> Option<Arc<dyn McpProvider>> {
        self.providers
            .read()
            .expect("providers lock poisoned")
            .get(provider_id)
            .cloned()
    }

    /// Resolve a provider or its tombstone at the same registry snapshot. A concurrent
    /// re-registration must not clear the tombstone between the miss and its classification.
    pub(crate) fn provider_for_call(
        &self,
        provider_id: &str,
        wire_name: &str,
    ) -> Result<Arc<dyn McpProvider>, HubError> {
        let providers = self.providers.read().expect("providers lock poisoned");
        if let Some(provider) = providers.get(provider_id) {
            return Ok(Arc::clone(provider));
        }
        if self.was_recently_removed_dynamic(provider_id) {
            return Err(HubError::ProviderOffline(provider_id.to_string()));
        }
        Err(HubError::UnknownTool(wire_name.to_string()))
    }

    /// Look up a dynamically registered provider by ID.
    pub fn get_dynamic_provider(&self, provider_id: &str) -> Option<Arc<DynamicProvider>> {
        self.dynamic_providers
            .read()
            .expect("dynamic_providers lock poisoned")
            .get(provider_id)
            .cloned()
    }

    /// Register (or atomically re-register) a generic dynamic provider.
    ///
    /// Refuses to overwrite any non-dynamic provider (such as built-in `nexus_bus` or a managed
    /// upstream server). Re-registering an existing dynamic `provider_id` atomically swaps in a
    /// fresh `registration_id` + `provider_token`, marks the superseded registration offline, and
    /// broadcasts `notifications/tools/list_changed`.
    pub fn register_dynamic_provider(
        &self,
        req: RegisterDynamicProviderRequest,
    ) -> Result<RegisterDynamicProviderResponse, HubError> {
        let if_vacant = req.if_vacant;
        let (provider, resp) = DynamicProvider::from_registration(req)?;
        let id = provider.id().to_string();
        let old_dyn = {
            let mut providers = self.providers.write().expect("providers lock poisoned");
            let mut dyn_map = self
                .dynamic_providers
                .write()
                .expect("dynamic_providers lock poisoned");
            if let Some(existing) = providers.get(&id) {
                if existing.kind() != ProviderKind::Dynamic || !dyn_map.contains_key(&id) {
                    return Err(HubError::DuplicateProvider(id));
                }
            }
            if let Some(prev) = dyn_map.get(&id) {
                // Admission guard (T-885 no-takeover): an ifVacant registration never replaces a
                // live owner. retire_if_vacant decides and, for a lapsed lease, retires it under the
                // lease mutex, so a heartbeat racing this admission cannot renew it before the swap.
                if if_vacant && !prev.retire_if_vacant() {
                    return Err(HubError::ProviderOwned(id));
                }
                provider.inherit_superseded(prev);
            }
            self.forget_removed_dynamic(&id);
            let prev = dyn_map.insert(id.clone(), Arc::clone(&provider));
            providers.insert(id, provider as Arc<dyn McpProvider>);
            prev
        };
        if let Some(old) = old_dyn {
            old.mark_offline(RegistrationEnd::Replaced);
        }
        self.sessions.notify_tools_list_changed_all();
        Ok(resp)
    }

    /// Atomically replace a dynamic provider's tool catalog and broadcast
    /// `notifications/tools/list_changed`.
    pub fn update_dynamic_catalog(
        &self,
        provider_id: &str,
        registration_id: Option<&str>,
        tools: Vec<DynamicToolDecl>,
    ) -> Result<usize, HubError> {
        let provider = self
            .get_dynamic_provider(provider_id)
            .ok_or_else(|| HubError::ProviderNotFound(provider_id.to_string()))?;
        let count = provider.update_catalog(registration_id, tools)?;
        self.sessions.notify_tools_list_changed_all();
        Ok(count)
    }

    /// Extend an online dynamic provider's lease TTL.
    pub fn heartbeat_dynamic_provider(
        &self,
        provider_id: &str,
        registration_id: Option<&str>,
        lease_ttl_sec: Option<u64>,
    ) -> Result<HeartbeatResponse, HubError> {
        let provider = self
            .get_dynamic_provider(provider_id)
            .ok_or_else(|| HubError::ProviderNotFound(provider_id.to_string()))?;
        provider.heartbeat(registration_id, lease_ttl_sec)
    }

    /// Cleanly unregister a dynamic provider, draining in-flight calls with `ProviderOffline`
    /// and broadcasting `notifications/tools/list_changed`.
    pub fn unregister_dynamic_provider(
        &self,
        provider_id: &str,
        registration_id: Option<&str>,
    ) -> Result<(), HubError> {
        let removed = {
            let mut providers = self.providers.write().expect("providers lock poisoned");
            let mut dyn_map = self
                .dynamic_providers
                .write()
                .expect("dynamic_providers lock poisoned");
            let Some(existing) = dyn_map.get(provider_id) else {
                return Err(HubError::ProviderNotFound(provider_id.to_string()));
            };
            existing.check_registration_id(registration_id)?;
            providers.remove(provider_id);
            let removed = dyn_map.remove(provider_id);
            if removed.is_some() {
                self.remember_removed_dynamic(provider_id);
            }
            removed
        };
        if let Some(d) = removed {
            d.mark_offline(RegistrationEnd::Unregistered);
            self.sessions.notify_tools_list_changed_all();
        }
        Ok(())
    }

    fn remember_removed_dynamic(&self, provider_id: &str) {
        let Ok(mut tombstones) = self.removed_dynamic.lock() else {
            return;
        };
        tombstones.retain(|(id, _)| id != provider_id);
        tombstones.push_back((provider_id.to_string(), std::time::Instant::now()));
        while tombstones.len() > REMOVED_DYNAMIC_TOMBSTONES {
            tombstones.pop_front();
        }
    }

    fn forget_removed_dynamic(&self, provider_id: &str) {
        if let Ok(mut tombstones) = self.removed_dynamic.lock() {
            tombstones.retain(|(id, _)| id != provider_id);
        }
    }

    /// Whether `provider_id` names a dynamic provider unregistered within the tombstone window.
    pub fn was_recently_removed_dynamic(&self, provider_id: &str) -> bool {
        let Ok(mut tombstones) = self.removed_dynamic.lock() else {
            return false;
        };
        let now = std::time::Instant::now();
        tombstones.retain(|(_, at)| now.duration_since(*at) < REMOVED_DYNAMIC_TOMBSTONE_TTL);
        tombstones.iter().any(|(id, _)| id == provider_id)
    }

    /// Attach or replace the bridge to Nexus Core's `plugin.mcp.*` double-gating IPC (T-1866 Slice 8).
    pub fn set_plugin_tools_bridge(&self, bridge: Option<Arc<dyn types::PluginToolsBridge>>) {
        *self
            .plugin_tools
            .write()
            .expect("plugin_tools lock poisoned") = bridge;
    }

    pub fn plugin_tools_bridge(&self) -> Option<Arc<dyn types::PluginToolsBridge>> {
        self.plugin_tools
            .read()
            .expect("plugin_tools lock poisoned")
            .clone()
    }

    /// True when `provider_id` is registered as a built-in, static, or dynamic Hub provider.
    pub fn has_registered_provider(&self, provider_id: &str) -> bool {
        self.providers
            .read()
            .expect("providers lock poisoned")
            .contains_key(provider_id)
    }

    /// Execute one MCP `tools/call` for `caller` through the Hub's exact routing & double-gating path.
    pub async fn call_tool_for_caller(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: serde_json::Value,
    ) -> Result<types::ToolCallOutcome, HubError> {
        http::dispatch_tool_call(self, caller, wire_name, arguments, None, None).await
    }

    /// List all tools visible to `caller` after enforcing Nexus-owned access grants and then
    /// applying the caller's soft focus toggle.
    pub async fn list_tools_for_caller(&self, caller: &VerifiedCaller) -> Vec<ToolSpec> {
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        let mut out = Vec::new();
        let mut seen_wire_names = HashSet::new();
        for provider in providers {
            if !provider.online() {
                continue;
            }
            if !self.grants.is_provider_listable(caller, provider.id()) {
                continue;
            }
            let explicit_grant = self
                .grants
                .has_explicit_provider_allow(caller, provider.id());
            if !explicit_grant
                && !self
                    .focus
                    .is_provider_enabled_in_list(caller, provider.id())
            {
                continue;
            }
            let Ok(tools) = provider.list_tools().await else {
                continue;
            };
            for tool in tools {
                if caller.tier == "restricted" && tool.effect != crate::types::ToolEffect::Read {
                    continue;
                }
                let decision = self.grants.evaluate(caller, &tool.provider_id, &tool.id);
                if !decision.allowed {
                    continue;
                }
                let tool_explicit_allow = decision.is_override;
                if !tool_explicit_allow
                    && !self.focus.is_visible_in_list(
                        caller,
                        &tool.provider_id,
                        &tool.id,
                        &tool.wire_name,
                    )
                {
                    continue;
                }
                if seen_wire_names.insert(tool.wire_name.clone()) {
                    out.push(tool);
                }
            }
        }
        // T-1866 Slice 8: surface tools registered by enabled Nexus plugins via `mcp.tools`,
        // already double-gated by Nexus Core (`plugin enabled` AND `McpToolGrantEngine::is_granted`).
        if let Some(bridge) = self.plugin_tools_bridge() {
            if let Ok(plugin_tools) = bridge.list_granted_plugin_tools(caller).await {
                for tool in plugin_tools {
                    if seen_wire_names.insert(tool.wire_name.clone()) {
                        out.push(tool);
                    }
                }
            }
        }
        out
    }

    /// Non-blocking/bounded catalog snapshot across registered providers for control-plane
    /// endpoints (`/grants/effective`, `/health`, `/providers`):
    /// - Skips offline and `is_lazy_unstarted()` providers (zero unintended cold spawns).
    /// - Uses each provider's lock-free `cached_tools()` fast-path whenever available so active
    ///   upstream calls (e.g. Chrome DevTools transactions) NEVER block operator grant queries.
    /// - Queries any remaining uncached providers concurrently with a tight 500ms cap so one slow
    ///   upstream can never stall `/grants/effective` past the daemon's 4s control timeout.
    async fn control_plane_provider_catalog(
        providers: Vec<Arc<dyn McpProvider>>,
    ) -> Vec<(String, String, ProviderKind, bool, Vec<ToolSpec>)> {
        const CONTROL_PLANE_LIST_TOOLS_TIMEOUT: std::time::Duration =
            std::time::Duration::from_millis(500);

        let mut results: Vec<Option<(String, String, ProviderKind, bool, Vec<ToolSpec>)>> =
            vec![None; providers.len()];
        let mut pending = tokio::task::JoinSet::new();

        for (idx, provider) in providers.into_iter().enumerate() {
            let pid = provider.id().to_string();
            let display_name = provider.display_name().to_string();
            let kind = provider.kind();
            let online = provider.online();
            if !online || provider.is_lazy_unstarted() {
                results[idx] = Some((pid, display_name, kind, online, Vec::new()));
                continue;
            }
            if let Some(cached) = provider.cached_tools() {
                results[idx] = Some((pid, display_name, kind, online, cached));
                continue;
            }
            pending.spawn(async move {
                let started = std::time::Instant::now();
                let tools = match tokio::time::timeout(
                    CONTROL_PLANE_LIST_TOOLS_TIMEOUT,
                    provider.list_tools(),
                )
                .await
                {
                    Ok(Ok(list)) => list,
                    Ok(Err(_)) => Vec::new(),
                    Err(_) => {
                        let duration_ms = started.elapsed().as_millis() as u64;
                        tracing::warn!(
                            event = "mcp_hub.catalog.timeout",
                            provider = %pid,
                            provider_id = %pid,
                            duration_ms,
                            timeout_ms = CONTROL_PLANE_LIST_TOOLS_TIMEOUT.as_millis() as u64,
                            "MCP hub control-plane provider catalog timed out; returning empty tool list"
                        );
                        Vec::new()
                    }
                };
                (idx, pid, display_name, kind, online, tools)
            });
        }

        while let Some(joined) = pending.join_next().await {
            if let Ok((idx, pid, display_name, kind, online, tools)) = joined {
                results[idx] = Some((pid, display_name, kind, online, tools));
            }
        }

        results.into_iter().flatten().collect()
    }

    /// Explain effective MCP access for `agent_id` across every currently registered provider
    /// and its known tools (without triggering lazy provider startup), evaluated against one
    /// consistent immutable policy snapshot.
    pub async fn effective_grants_for(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
    ) -> Result<EffectiveGrantsReport, HubError> {
        let agent_id = crate::grants::validate_agent_id(agent_id)?;
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        let catalog = Self::control_plane_provider_catalog(providers).await;
        // Snapshot the policy ONCE after async catalog reads so revision, overrides, and every
        // provider/tool decision are guaranteed to come from the exact same policy revision.
        let policy = self.grants.snapshot();
        let mut out = Vec::with_capacity(catalog.len());
        for (pid, display_name, _kind, online, list) in catalog {
            let p_dec = policy.evaluate_provider(&agent_id, origin, &pid);
            let tools = list
                .into_iter()
                .map(|t| {
                    let t_dec = policy.evaluate_tool(&agent_id, origin, &t.provider_id, &t.id);
                    EffectiveToolGrant {
                        tool_id: t.id,
                        wire_name: t.wire_name,
                        allowed: t_dec.allowed,
                        effect: t_dec.effect,
                        reason: t_dec.reason,
                        matched_target: t_dec.matched_target,
                        is_override: t_dec.is_override,
                    }
                })
                .collect();
            out.push(EffectiveProviderGrant {
                provider_id: pid,
                display_name,
                online,
                allowed: p_dec.allowed,
                effect: p_dec.effect,
                reason: p_dec.reason,
                matched_target: p_dec.matched_target,
                is_override: p_dec.is_override,
                tools,
            });
        }
        Ok(EffectiveGrantsReport {
            revision: policy.revision(),
            agent_id: agent_id.clone(),
            origin,
            default_policy: policy.default_policy(),
            overrides: policy.overrides_for(&agent_id),
            providers: out,
        })
    }

    /// Return provider status summaries for `/health` and `/providers`.
    pub async fn provider_summaries(&self) -> Vec<ProviderSummary> {
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        Self::control_plane_provider_catalog(providers)
            .await
            .into_iter()
            .map(|(id, display_name, kind, online, tools)| ProviderSummary {
                id,
                display_name,
                kind,
                online,
                tool_count: tools.len(),
            })
            .collect()
    }

    /// Notify all registered providers that a caller's MCP session closed.
    pub async fn notify_providers_session_closed(&self, agent_id: &str, session_id: &str) {
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        for provider in providers {
            provider.close_caller_session(agent_id, session_id).await;
        }
    }

    /// Run one idle-reclamation / lease-expiry sweep across all registered providers.
    /// Broadcasts `notifications/tools/list_changed` if any dynamic provider transitioned offline.
    pub async fn reap_idle_providers(&self) -> usize {
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        let mut reaped = 0;
        let mut catalog_changed = false;
        for provider in providers {
            if provider.reap_idle().await {
                reaped += 1;
                if provider.kind() == ProviderKind::Dynamic {
                    catalog_changed = true;
                }
            }
        }
        if catalog_changed {
            self.sessions.notify_tools_list_changed_all();
        }
        reaped
    }

    /// Gracefully close all active SSE/MCP sessions and shut down every registered provider.
    pub async fn shutdown(&self) {
        self.sessions.close_all();
        let providers: Vec<Arc<dyn McpProvider>> = self
            .providers
            .read()
            .expect("providers lock poisoned")
            .values()
            .cloned()
            .collect();
        for provider in providers {
            provider.shutdown().await;
        }
    }

    /// Build the Axum HTTP router for this hub.
    pub fn router(self: &Arc<Self>) -> Router {
        http::build_router(Arc::clone(self))
    }

    /// Bind and serve until `shutdown_signal` resolves, driving the background idle reaper
    /// every [`DEFAULT_REAP_INTERVAL`].
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown_signal: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<(), std::io::Error> {
        self.serve_with_reap_interval(listener, shutdown_signal, DEFAULT_REAP_INTERVAL)
            .await
    }

    /// Serve with a configurable idle-reaper interval (used by service and tests).
    ///
    /// On shutdown:
    /// 1. Closes all active `GET /mcp` SSE streams immediately via `SessionTable::close_all()`.
    /// 2. Boundedly stops/aborts the background idle reaper (cancellation-safe `Drop` SIGKILL).
    /// 3. Shuts down every registered provider (waking any slow `initialize` immediately and
    ///    killing managed process groups) BEFORE starting the 3-second HTTP connection drain
    ///    bound, so an idle/stalled client can never block server exit or preempt provider cleanup.
    pub async fn serve_with_reap_interval(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown_signal: impl std::future::Future<Output = ()> + Send + 'static,
        reap_interval: Duration,
    ) -> Result<(), std::io::Error> {
        struct ReaperDropGuard(Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>);
        impl Drop for ReaperDropGuard {
            fn drop(&mut self) {
                if let Ok(mut slot) = self.0.lock() {
                    if let Some(handle) = slot.take() {
                        handle.abort();
                    }
                }
            }
        }

        async fn stop_reaper_bounded(
            stop_tx: &std::sync::Mutex<Option<oneshot::Sender<()>>>,
            handle_slot: &std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
        ) {
            let tx = stop_tx.lock().ok().and_then(|mut s| s.take());
            if let Some(tx) = tx {
                let _ = tx.send(());
            }
            let handle = handle_slot.lock().ok().and_then(|mut s| s.take());
            if let Some(mut handle) = handle {
                if tokio::time::timeout(Duration::from_millis(200), &mut handle)
                    .await
                    .is_err()
                {
                    handle.abort();
                    let _ = handle.await;
                }
            }
        }

        let router = self.router();
        let (reap_stop_tx_raw, mut reap_stop_rx) = oneshot::channel::<()>();
        let (drain_start_tx, drain_start_rx) = oneshot::channel::<()>();
        let hub_for_reaper = Arc::clone(&self);
        let reaper_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(reap_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate t=0 tick.
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut reap_stop_rx => break,
                    _ = ticker.tick() => {
                        let reaped = hub_for_reaper.reap_idle_providers().await;
                        if reaped > 0 {
                            tracing::debug!(reaped, "reaped idle MCP providers");
                        }
                    }
                }
            }
        });

        let reap_stop_slot = Arc::new(std::sync::Mutex::new(Some(reap_stop_tx_raw)));
        let reaper_slot = Arc::new(std::sync::Mutex::new(Some(reaper_handle)));
        let _reaper_drop_guard = ReaperDropGuard(Arc::clone(&reaper_slot));

        let hub_for_shutdown = Arc::clone(&self);
        let reap_stop_for_shutdown = Arc::clone(&reap_stop_slot);
        let reaper_slot_for_shutdown = Arc::clone(&reaper_slot);

        // Materialize Axum's `WithGracefulShutdown` (`IntoFuture`, not `Future` directly) inside
        // an async block so `tokio::pin!` yields a pollable `Future` for `select!`/`timeout`.
        let server_fut = async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    shutdown_signal.await;
                    // 1. Immediately close all SSE streams so open GET /mcp connections EOF.
                    hub_for_shutdown.sessions.close_all();
                    // 2. Boundedly stop/abort the background idle reaper.
                    stop_reaper_bounded(&reap_stop_for_shutdown, &reaper_slot_for_shutdown).await;
                    // 3. Shut down providers (aborts any slow initialize and kills process groups)
                    //    BEFORE starting the HTTP connection drain timer.
                    hub_for_shutdown.shutdown().await;
                    // 4. Start the bounded 3s HTTP connection drain window.
                    let _ = drain_start_tx.send(());
                })
                .await
        };
        tokio::pin!(server_fut);

        let serve_result = tokio::select! {
            res = &mut server_fut => res,
            _ = drain_start_rx => {
                // Bound graceful drain after sessions, reaper, and providers have shut down.
                match tokio::time::timeout(Duration::from_secs(3), &mut server_fut).await {
                    Ok(res) => res,
                    Err(_) => {
                        tracing::warn!("mcp-hub HTTP drain exceeded 3s bound; forcing exit");
                        Ok(())
                    }
                }
            }
        };

        // Guarantee reaper + session/provider cleanup even if `axum::serve` exited early with an
        // I/O error before `shutdown_signal` resolved (idempotent if already completed above).
        stop_reaper_bounded(&reap_stop_slot, &reaper_slot).await;
        self.shutdown().await;

        serve_result
    }
}

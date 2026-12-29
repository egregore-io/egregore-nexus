//! Launch-local Hermes gateway profile generation and embedded Python platform plugin sources.

use std::fs;
use std::path::{Path, PathBuf};

use nexus_agent::adapter::hermes::{native, skill::install_bus_skill_in_home};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;

/// Files and socket metadata for one launch-local Hermes gateway profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HermesGatewayProfile {
    pub home: PathBuf,
    /// Machine Hermes root used as the source for provider config and Hermes' global auth fallback.
    pub source_home: PathBuf,
    pub bridge_socket: PathBuf,
    pub bridge_token: String,
    /// Daemon-assigned bus name surfaced to Hermes in the launch-local platform prompt.
    pub nexus_name: String,
    /// Daemon-owned session id surfaced beside the bus name so Hermes can verify with `whoami`.
    pub session_id: SessionId,
}

/// Write an isolated Hermes profile with the Nexus platform plugin enabled.
pub fn write_hermes_gateway_profile(profile: &HermesGatewayProfile) -> Result<(), NexusError> {
    write_hermes_gateway_profile_with_mcp_hub(profile, None, None)
}

/// Write an isolated Hermes profile with the Nexus platform plugin enabled and, when `mcp_hub`
/// is `Some`, a `mcp_servers["nexus-bus"]` stdio `mcp-proxy` entry (passing
/// `${NEXUS_MCP_URL}` / `${NEXUS_MCP_TOKEN}` via `env:` with zero raw tokens on disk),
/// disabling suppressed servers (`{ enabled: false }`), preserving user non-hub `mcp_servers`
/// from `source_home/config.yaml`, and leaving `source_home/config.yaml` untouched.
pub fn write_hermes_gateway_profile_with_mcp_hub(
    profile: &HermesGatewayProfile,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
) -> Result<(), NexusError> {
    write_hermes_gateway_profile_with_options(profile, mcp_hub, nexus_exe, None)
}

/// Write an isolated Hermes profile with optional MCP hub and optional Nexus Proxy route base URL
/// (`http://127.0.0.1:<port>/a/<token>/hermes`, T-1308). When `proxy_base_url` is `Some`, any
/// inherited `model.provider` in `source_home/config.yaml` is checked against the closed supported
/// provider set and `model.base_url` is rewritten in the launch-local profile (leaving
/// `source_home/config.yaml` untouched); unsupported providers or custom `model.base_url` under
/// `auto` fail closed with `proxy_route_unenforceable`.
pub fn write_hermes_gateway_profile_with_options(
    profile: &HermesGatewayProfile,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
) -> Result<(), NexusError> {
    write_hermes_gateway_profile_with_approval_mode(
        profile,
        mcp_hub,
        nexus_exe,
        proxy_base_url,
        None,
    )
}

/// Write an isolated Hermes profile honoring optional MCP hub, proxy route, and operator
/// [`nexus_contracts::ApprovalMode`].
pub fn write_hermes_gateway_profile_with_approval_mode(
    profile: &HermesGatewayProfile,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
    approval_mode: Option<nexus_contracts::ApprovalMode>,
) -> Result<(), NexusError> {
    write_hermes_gateway_profile_with_launch_config(
        profile,
        mcp_hub,
        nexus_exe,
        proxy_base_url,
        approval_mode,
        None,
    )
}

/// Write an isolated Hermes profile honoring optional MCP hub, proxy route, operator
/// [`nexus_contracts::ApprovalMode`], and per-agent [`nexus_contracts::LaunchConfig`]
/// (standing instructions in `platform_hint`, launch-local skills, and non-Hub MCP servers).
pub fn write_hermes_gateway_profile_with_launch_config(
    profile: &HermesGatewayProfile,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
    approval_mode: Option<nexus_contracts::ApprovalMode>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<(), NexusError> {
    if let Some(hub) = mcp_hub {
        hub.validate().map_err(NexusError::Invalid)?;
    }
    let suppressed = mcp_hub
        .map(|h| h.suppressed_servers.as_slice())
        .unwrap_or(&[]);
    if let Some(cfg) = launch_config {
        cfg.validate(suppressed).map_err(NexusError::Invalid)?;
    }
    let plugin_dir = profile.home.join("plugins/nexus");
    fs::create_dir_all(&plugin_dir)
        .map_err(|e| NexusError::Store(format!("create Hermes plugin dir: {e}")))?;
    fs::write(
        profile.home.join("config.yaml"),
        hermes_config_yaml_with_launch_config(
            &profile.source_home,
            mcp_hub,
            nexus_exe,
            proxy_base_url,
            approval_mode,
            launch_config,
        )?,
    )
    .map_err(|e| NexusError::Store(format!("write Hermes config.yaml: {e}")))?;
    install_bus_skill_in_home(&profile.home)
        .map_err(|e| NexusError::Store(format!("install Hermes nexus-bus skill: {e}")))?;
    let desired_skills = launch_config.map(|c| c.skills.as_slice()).unwrap_or(&[]);
    nexus_common::materialize_managed_launch_skills(&profile.home.join("skills"), desired_skills)
        .map_err(|e| NexusError::Store(format!("materialize Hermes launch skills: {e}")))?;
    fs::write(plugin_dir.join("plugin.yaml"), PLUGIN_YAML)
        .map_err(|e| NexusError::Store(format!("write Hermes plugin.yaml: {e}")))?;
    fs::write(
        plugin_dir.join("__init__.py"),
        plugin_init(profile, launch_config.and_then(|c| c.instructions.as_ref())),
    )
    .map_err(|e| NexusError::Store(format!("write Hermes __init__.py: {e}")))?;
    fs::write(plugin_dir.join("adapter.py"), PLUGIN_ADAPTER)
        .map_err(|e| NexusError::Store(format!("write Hermes adapter.py: {e}")))?;
    fs::write(plugin_dir.join("bridge_client.py"), PLUGIN_BRIDGE_CLIENT)
        .map_err(|e| NexusError::Store(format!("write Hermes bridge_client.py: {e}")))?;
    let hook = profile.home.join("hooks/nexus-model");
    fs::create_dir_all(&hook)
        .map_err(|e| NexusError::Store(format!("create native model hook: {e}")))?;
    fs::write(
        hook.join("HOOK.yaml"),
        "name: nexus-model\nevents: [agent:start, agent:end, 'session:compress']\n",
    )
    .map_err(|e| NexusError::Store(format!("write native model manifest: {e}")))?;
    fs::write(hook.join("handler.py"), native::MODEL_HOOK_SOURCE)
        .map_err(|e| NexusError::Store(format!("write native model hook: {e}")))?;
    Ok(())
}

/// Map operator [`nexus_contracts::ApprovalMode`] to Hermes `approvals.mode`.
pub fn hermes_approval_mode_str(mode: Option<nexus_contracts::ApprovalMode>) -> &'static str {
    use nexus_contracts::ApprovalMode::*;
    match mode {
        None | Some(SkipAll) => "off",
        Some(Auto | AcceptEdits) => "smart",
        Some(Ask) => "manual",
    }
}

/// Render Hermes `config.yaml` honoring an optional operator [`nexus_contracts::ApprovalMode`].
pub fn render_hermes_gateway_config_with_approval_mode(
    inherited: &str,
    mut mcp_servers: serde_yaml::Mapping,
    mcp_hub_entry: Option<serde_yaml::Value>,
    approval_mode: Option<nexus_contracts::ApprovalMode>,
) -> Result<String, NexusError> {
    if let Some(hub_entry) = mcp_hub_entry {
        mcp_servers.insert(
            serde_yaml::Value::String(nexus_common::MCP_HUB_ENTRY_NAME.to_string()),
            hub_entry,
        );
    }
    let mcp_section = if mcp_servers.is_empty() {
        String::new()
    } else {
        let mut wrapper = serde_yaml::Mapping::new();
        wrapper.insert(
            serde_yaml::Value::String("mcp_servers".to_string()),
            serde_yaml::Value::Mapping(mcp_servers),
        );
        let rendered = serde_yaml::to_string(&wrapper)
            .map_err(|e| NexusError::Store(format!("render Hermes mcp_servers config: {e}")))?;
        rendered.trim_start_matches("---\n").to_string()
    };
    let mode_str = hermes_approval_mode_str(approval_mode);
    Ok(format!(
        r#"# Nexus-managed Hermes profile; regenerated on launch.
{inherited}{mcp_section}plugins:
  enabled: [nexus]
platforms:
  nexus:
    enabled: true
approvals:
  mode: {mode_str}
"#
    ))
}

fn hermes_config_yaml_with_options(
    source_home: &Path,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
) -> Result<String, NexusError> {
    hermes_config_yaml_with_approval_mode(source_home, mcp_hub, nexus_exe, proxy_base_url, None)
}

fn hermes_custom_mcp_server_yaml(
    spec: &nexus_contracts::LaunchMcpServerSpec,
) -> Result<serde_yaml::Value, NexusError> {
    let val = match spec {
        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => serde_json::json!({
            "command": command,
            "args": args,
            "env": env,
            "url": serde_json::Value::Null,
            "enabled": true,
        }),
        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => serde_json::json!({
            "url": url,
            "headers": headers,
            "enabled": true,
        }),
    };
    serde_yaml::to_value(val)
        .map_err(|e| NexusError::Store(format!("render Hermes custom mcp_servers YAML: {e}")))
}

fn hermes_config_yaml_with_launch_config(
    source_home: &Path,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
    approval_mode: Option<nexus_contracts::ApprovalMode>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<String, NexusError> {
    let (inherited, mut mcp_servers) = load_source_hermes_config(source_home, proxy_base_url)?;
    // Grants Slice 2b (virtual Hub router): when Hub is active, direct `launch_config.mcp_servers`
    // are adopted by the Hub and never duplicated into the generated Hermes overlay.
    if mcp_hub.is_none() {
        if let Some(cfg) = launch_config {
            for (name, spec) in &cfg.mcp_servers {
                mcp_servers.insert(
                    serde_yaml::Value::String(name.clone()),
                    hermes_custom_mcp_server_yaml(spec)?,
                );
            }
        }
    }
    let mut hub_entry_opt = None;
    if let Some(hub) = mcp_hub {
        let exe = nexus_exe
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                std::env::current_exe()
                    .ok()
                    .and_then(|p| p.to_str().map(str::to_string))
            })
            .unwrap_or_else(|| "nexus".to_string());
        for suppressed in hub.suppressed_servers_for_launch() {
            let disabled =
                serde_yaml::to_value(serde_json::json!({ "enabled": false })).map_err(|e| {
                    NexusError::Store(format!("render Hermes suppression for {suppressed}: {e}"))
                })?;
            mcp_servers.insert(serde_yaml::Value::String(suppressed), disabled);
        }
        let hub_entry = serde_yaml::to_value(serde_json::json!({
            "command": exe,
            "args": ["mcp-proxy"],
            "env": {
                nexus_common::NEXUS_MCP_URL_ENV: format!("${{{}}}", nexus_common::NEXUS_MCP_URL_ENV),
                nexus_common::NEXUS_MCP_TOKEN_ENV: format!("${{{}}}", nexus_common::NEXUS_MCP_TOKEN_ENV),
            },
            "url": serde_json::Value::Null,
            "enabled": true,
        }))
        .map_err(|e| NexusError::Store(format!("render Hermes mcp_servers hub entry: {e}")))?;
        hub_entry_opt = Some(hub_entry);
    }
    render_hermes_gateway_config_with_approval_mode(
        &inherited,
        mcp_servers,
        hub_entry_opt,
        approval_mode,
    )
}

#[allow(dead_code)]
fn hermes_config_yaml_with_approval_mode(
    source_home: &Path,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: Option<&str>,
    proxy_base_url: Option<&str>,
    approval_mode: Option<nexus_contracts::ApprovalMode>,
) -> Result<String, NexusError> {
    hermes_config_yaml_with_launch_config(
        source_home,
        mcp_hub,
        nexus_exe,
        proxy_base_url,
        approval_mode,
        None,
    )
}

fn canonical_hermes_proxy_provider(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "openrouter" => Some("openrouter"),
        "openai" => Some("openai"),
        "openai-codex" | "codex" => Some("openai-codex"),
        "anthropic" | "claude" => Some("anthropic"),
        "zai" | "glm" | "z.ai" => Some("zai"),
        "kimi-coding" | "kimi" => Some("kimi-coding"),
        "deepseek" => Some("deepseek"),
        "minimax" => Some("minimax"),
        "xai" => Some("xai"),
        "opencode-zen" => Some("opencode-zen"),
        "opencode-go" => Some("opencode-go"),
        _ => None,
    }
}

fn apply_hermes_proxy_base_url(
    inherited: &mut serde_yaml::Mapping,
    proxy_base_url: &str,
) -> Result<(), NexusError> {
    let base = proxy_base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err(NexusError::Invalid(
            "proxy_route_unenforceable: empty Hermes proxy base URL".into(),
        ));
    }
    let model_key = serde_yaml::Value::String("model".to_string());
    let provider_key = serde_yaml::Value::String("provider".to_string());
    let base_url_key = serde_yaml::Value::String("base_url".to_string());
    if let Some(model_map) = inherited
        .get_mut(&model_key)
        .and_then(serde_yaml::Value::as_mapping_mut)
    {
        let raw_provider = model_map
            .get(&provider_key)
            .and_then(serde_yaml::Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if !raw_provider.is_empty() && !raw_provider.eq_ignore_ascii_case("auto") {
            let canonical = canonical_hermes_proxy_provider(raw_provider).ok_or_else(|| {
                NexusError::Invalid(format!(
                    "proxy_route_unenforceable: Hermes provider '{raw_provider}' is not supported by Nexus Proxy"
                ))
            })?;
            model_map.insert(
                base_url_key.clone(),
                serde_yaml::Value::String(format!("{base}/{canonical}")),
            );
        } else if let Some(existing_url) = model_map
            .get(&base_url_key)
            .and_then(serde_yaml::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Err(NexusError::Invalid(format!(
                "proxy_route_unenforceable: custom Hermes model.base_url '{existing_url}' cannot be routed through Nexus Proxy without a supported model.provider"
            )));
        }
    }
    // Close proxy bypasses via custom_providers and fallback_providers when proxy routing is active.
    let custom_key = serde_yaml::Value::String("custom_providers".to_string());
    if let Some(custom_val) = inherited.get(&custom_key) {
        let non_empty = custom_val.as_sequence().is_some_and(|seq| !seq.is_empty())
            || custom_val.as_mapping().is_some_and(|map| !map.is_empty());
        if non_empty {
            return Err(NexusError::Invalid(
                "proxy_route_unenforceable: Hermes custom_providers cannot bypass Nexus Proxy"
                    .into(),
            ));
        }
    }
    let fallback_key = serde_yaml::Value::String("fallback_providers".to_string());
    if let Some(fallbacks) = inherited
        .get_mut(&fallback_key)
        .and_then(serde_yaml::Value::as_sequence_mut)
    {
        for entry in fallbacks.iter_mut() {
            let Some(fmap) = entry.as_mapping_mut() else {
                continue;
            };
            let fprov = fmap
                .get(&provider_key)
                .and_then(serde_yaml::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !fprov.is_empty() && !fprov.eq_ignore_ascii_case("auto") {
                let canonical = canonical_hermes_proxy_provider(fprov).ok_or_else(|| {
                    NexusError::Invalid(format!(
                        "proxy_route_unenforceable: Hermes fallback provider '{fprov}' is not supported by Nexus Proxy"
                    ))
                })?;
                fmap.insert(
                    base_url_key.clone(),
                    serde_yaml::Value::String(format!("{base}/{canonical}")),
                );
            } else if fmap
                .get(&base_url_key)
                .and_then(serde_yaml::Value::as_str)
                .is_some_and(|u| !u.trim().is_empty())
            {
                return Err(NexusError::Invalid(
                    "proxy_route_unenforceable: custom Hermes fallback_providers base_url cannot bypass Nexus Proxy"
                        .into(),
                ));
            }
        }
    }
    Ok(())
}

fn load_source_hermes_config(
    source_home: &Path,
    proxy_base_url: Option<&str>,
) -> Result<(String, serde_yaml::Mapping), NexusError> {
    let source_config = source_home.join("config.yaml");
    if !source_config.is_file() {
        return Ok((String::new(), serde_yaml::Mapping::new()));
    }
    let raw = fs::read_to_string(&source_config)
        .map_err(|e| NexusError::Store(format!("read Hermes source config.yaml: {e}")))?;
    let parsed: serde_yaml::Value = serde_yaml::from_str(&raw)
        .map_err(|e| NexusError::Store(format!("parse Hermes source config.yaml: {e}")))?;
    let Some(mapping) = parsed.as_mapping() else {
        return Ok((String::new(), serde_yaml::Mapping::new()));
    };
    let mut inherited = serde_yaml::Mapping::new();
    for key in [
        "agent",
        "model",
        "providers",
        "custom_providers",
        "fallback_providers",
        "credential_pool_strategies",
        "provider_routing",
    ] {
        let yaml_key = serde_yaml::Value::String(key.to_string());
        if let Some(value) = mapping.get(&yaml_key) {
            inherited.insert(yaml_key, value.clone());
        }
    }
    if let Some(base) = proxy_base_url {
        apply_hermes_proxy_base_url(&mut inherited, base)?;
    }
    let inherited_yaml = if inherited.is_empty() {
        String::new()
    } else {
        let rendered = serde_yaml::to_string(&inherited)
            .map_err(|e| NexusError::Store(format!("render Hermes inherited config: {e}")))?;
        rendered.trim_start_matches("---\n").to_string()
    };
    let mcp_servers = mapping
        .get(&serde_yaml::Value::String("mcp_servers".to_string()))
        .and_then(serde_yaml::Value::as_mapping)
        .cloned()
        .unwrap_or_default();
    Ok((inherited_yaml, mcp_servers))
}

fn plugin_init(
    profile: &HermesGatewayProfile,
    instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
) -> String {
    let base_hint = format!(
        "You are {} (session {}). Your identity is already bound; never sign messages as anyone else and do not run `nexus whoami`, `nexus register`, or inbox checks at startup. You are connected to the local Nexus bus. Plain final responses are observation-only and are never delivered to the sender. When an inbound <nexus-batch> explicitly requests a reply, use the Nexus bus skill exactly once to reply, DM, or post to the supplied destination, then finish locally. Do not send anything for traffic that does not request a response.",
        profile.nexus_name, profile.session_id.0
    );
    let hint = nexus_common::merge_standing_instructions_text(Some(&base_hint), instructions)
        .unwrap_or(base_hint);
    let hint_literal =
        serde_json::to_string(&hint).expect("platform hint string should serialize to JSON");
    format!(
        r#"from .adapter import NexusAdapter
import os

def register(ctx):
    os.environ.setdefault("NEXUS_ALLOW_ALL_USERS", "true")
    os.environ.setdefault("NEXUS_HOME_CHANNEL", "nexus")
    ctx.register_platform(
        name="nexus",
        label="Nexus",
        adapter_factory=lambda cfg: NexusAdapter(cfg),
        check_fn=lambda: True,
        allow_all_env="NEXUS_ALLOW_ALL_USERS",
        platform_hint={hint_literal},
        emoji="◈",
        max_message_length=8000,
    )
"#
    )
}

const PLUGIN_YAML: &str = r#"name: nexus
label: Nexus
kind: platform
version: 0.1.0
description: Connect Hermes gateway sessions to the local Nexus daemon.
author: Egregore
"#;

const PLUGIN_ADAPTER: &str = r#"from __future__ import annotations
import asyncio, uuid
from typing import Any, Optional
from gateway.platforms.base import BasePlatformAdapter, MessageEvent, MessageType, SendResult
from gateway.config import Platform, PlatformConfig
from .bridge_client import get_client

class NexusAdapter(BasePlatformAdapter):
    def __init__(self, config: PlatformConfig) -> None:
        super().__init__(config, Platform("nexus"))
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._client = get_client()
        self._startup_ready = asyncio.Event()
        self._model_options = {}
        self._startup_task: Optional[asyncio.Task] = None

    async def connect(self, is_reconnect: bool = False) -> bool:
        self._loop = asyncio.get_running_loop()
        self._startup_ready.clear()
        self._client.start(self._on_incoming)
        self._startup_task = asyncio.create_task(self._wait_for_startup_settlement())
        self._mark_connected()
        return True

    async def disconnect(self) -> None:
        if self._startup_task is not None:
            self._startup_task.cancel()
            self._startup_task = None
        self._client.close()
        self._mark_disconnected()

    def _gateway_startup_is_busy(self) -> bool:
        # Hermes can auto-resume an interrupted turn after its platform adapter connects. During
        # that window BasePlatformAdapter has a one-message pending slot: feeding a Nexus turn into
        # it can replace an earlier turn before either reaches model context. Keep the turn on the
        # lossless Nexus bridge until startup restore and its adapter-owned processing task settle.
        handler_owner = getattr(self._message_handler, "__self__", None)
        restoring = bool(getattr(handler_owner, "_startup_restore_in_progress", False))
        return restoring or bool(self._active_sessions)

    async def _wait_for_startup_settlement(self) -> None:
        while self._gateway_startup_is_busy():
            await asyncio.sleep(0.05)
        # Require a stable idle observation. The startup restore task and its adapter task are
        # scheduled independently in Hermes, so a single idle sample can fall between them.
        await asyncio.sleep(0.10)
        while self._gateway_startup_is_busy():
            await asyncio.sleep(0.05)
        self._startup_ready.set()
        await self._publish_model_catalog()

    async def _publish_model_catalog(self) -> None:
        def configured_catalog():
            from gateway.run import _load_gateway_config
            from hermes_cli.config import get_compatible_custom_providers
            from hermes_cli.providers import custom_provider_slug
            options = []
            for row in get_compatible_custom_providers(_load_gateway_config()) or []:
                name, model = row.get("name"), row.get("model")
                if isinstance(name, str) and isinstance(model, str) and name and model:
                    options.append({
                        "provider": custom_provider_slug(name),
                        "model": model,
                        "efforts": [],
                        "supports_reasoning": None,
                    })
            return options[:512]

        def read_catalog():
            from agent.models_dev import get_model_capabilities
            from gateway.run import _load_gateway_config
            from hermes_cli.config import get_compatible_custom_providers
            from hermes_cli.model_switch import list_picker_providers
            config = _load_gateway_config()
            selected = config.get("model") or {}
            if not isinstance(selected, dict):
                return []
            providers = list_picker_providers(
                current_provider=selected.get("provider", ""),
                current_base_url=selected.get("base_url", ""),
                current_model=selected.get("default", ""),
                user_providers=config.get("providers"),
                custom_providers=get_compatible_custom_providers(config),
                max_models=40,
            )
            if not isinstance(providers, list):
                return []
            options = []
            for provider in providers:
                for model in provider.get("models") or []:
                    slug = provider.get("slug")
                    if not isinstance(model, str) or not isinstance(slug, str):
                        continue
                    capabilities = get_model_capabilities(slug, model)
                    supports_reasoning = (
                        getattr(capabilities, "supports_reasoning", None)
                        if capabilities is not None
                        else None
                    )
                    if not isinstance(supports_reasoning, bool):
                        supports_reasoning = None
                    efforts = ["none", "minimal", "low", "medium", "high", "xhigh"] if supports_reasoning is True else []
                    options.append({
                        "provider": slug,
                        "model": model,
                        "efforts": efforts,
                        "supports_reasoning": supports_reasoning,
                    })
            return options[:512]

        self._published_models = {}
        for read in (configured_catalog, read_catalog):
            try:
                installed = await asyncio.to_thread(read)
                for row in installed:
                    name = row["provider"], row["model"]
                    self._published_models[name] = row
                if self._published_models:
                    options = list(self._published_models.values())[:512]
                    self._model_options = {(row["provider"], row["model"]): row["efforts"] for row in options}
                    self._client.model_catalog(options)
            except Exception:
                continue

    async def send(self, chat_id: str, content: str, reply_to: Any = None, metadata: Any = None) -> SendResult:
        self._client.agent_update("text", {"text": content})
        return SendResult(success=True, message_id=uuid.uuid4().hex)

    async def edit_message(self, chat_id: str, message_id: str, content: str, finalize: bool = False) -> SendResult:
        self._client.agent_update("text", {"text": content, "message_id": message_id, "finalize": finalize})
        if finalize:
            self._client.agent_update("turn_end", {"reason": "gateway_stream_complete", "message_id": message_id})
        return SendResult(success=True, message_id=message_id)

    async def get_chat_info(self, chat_id: str) -> dict:
        return {"name": "Nexus", "type": "dm"}

    def _on_incoming(self, msg: dict) -> None:
        loop = self._loop
        if loop is None:
            return
        asyncio.run_coroutine_threadsafe(self._inject(msg), loop)

    async def on_processing_start(self, event: MessageEvent) -> None:
        # Hermes has removed this event from its platform queue and is about to
        # build/run the agent turn. This is the transport settlement boundary.
        if event.message_id:
            self._client.processing_started(event.message_id, event.text)

    async def on_processing_complete(self, event: MessageEvent, outcome: Any) -> None:
        # BasePlatformAdapter.handle_message returns as soon as it schedules the
        # background turn. Acking that future lets the next Nexus message interrupt
        # Hermes while it is still generating. This hook is the real turn boundary:
        # it runs after model processing and final platform delivery have settled.
        if event.message_id:
            self._client.delivered(event.message_id, getattr(outcome, "value", None))
            try:
                runner = getattr(self._message_handler, "__self__", None)
                session_key = runner._session_key_for_source(event.source)
                row = runner.session_store._entries.get(session_key)
                root = getattr(row, "session_id", None)
                if isinstance(root, str) and root:
                    self._client.model_binding(root)
                    context, quota = self._sample_telemetry(runner, session_key, row)
                    self._client.telemetry(root, context, quota)
            except Exception:
                pass

    def _sample_telemetry(self, runner: Any, session_key: str, row: Any) -> tuple[Any, Any]:
        import math

        def _pos_int(value: Any) -> Optional[int]:
            return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None

        def _nonneg_int(value: Any) -> Optional[int]:
            return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None

        def _finite_num(value: Any) -> Optional[float]:
            if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
                return float(value)
            return None

        agent = None
        cache = getattr(runner, "_agent_cache", None)
        cache_lock = getattr(runner, "_agent_cache_lock", None)
        if cache is not None:
            if cache_lock is not None:
                with cache_lock:
                    cached = cache.get(session_key)
            else:
                cached = cache.get(session_key)
            agent = cached[0] if isinstance(cached, tuple) and cached else cached

        compressor = getattr(agent, "context_compressor", None) if agent is not None else None
        used = _pos_int(getattr(compressor, "last_prompt_tokens", None))
        if used is None:
            used = _pos_int(getattr(row, "last_prompt_tokens", None))
        capacity = _pos_int(getattr(compressor, "context_length", None))
        reserve = _pos_int(getattr(compressor, "max_tokens", None))

        context = None
        if used is not None or capacity is not None:
            context = {}
            if used is not None:
                context["used_tokens"] = used
            if capacity is not None:
                context["effective_capacity_tokens"] = capacity
            if reserve is not None:
                context["output_reserve_tokens"] = reserve

        quota = None
        get_rl = getattr(agent, "get_rate_limit_state", None) if agent is not None else None
        rl = get_rl() if callable(get_rl) else None
        if rl is not None and getattr(rl, "has_data", False):
            windows = []
            for attr, win_id, units, secs in (
                ("requests_min", "requests_1m", "requests", 60),
                ("requests_hour", "requests_1h", "requests", 3600),
                ("tokens_min", "tokens_1m", "tokens", 60),
                ("tokens_hour", "tokens_1h", "tokens", 3600),
            ):
                bucket = getattr(rl, attr, None)
                if bucket is None:
                    continue
                limit = _pos_int(getattr(bucket, "limit", None))
                remaining = _nonneg_int(getattr(bucket, "remaining", None))
                if limit is None or remaining is None:
                    continue
                entry: dict[str, Any] = {
                    "window_id": win_id,
                    "units": units,
                    "limit": limit,
                    "remaining": remaining,
                    "window_seconds": secs,
                }
                b_cap = _finite_num(getattr(bucket, "captured_at", None))
                b_reset = _finite_num(getattr(bucket, "reset_seconds", None))
                if b_cap is not None and b_cap > 0 and b_reset is not None and b_reset >= 0:
                    entry["resets_at_ms"] = int((b_cap + b_reset) * 1000)
                windows.append(entry)
            if windows:
                raw_provider = getattr(rl, "provider", None) or getattr(agent, "provider", None) or "hermes"
                provider = raw_provider.strip() if isinstance(raw_provider, str) else "hermes"
                provider = (provider or "hermes")[:128]
                quota = {"provider": provider, "windows": windows}
                captured_at = _finite_num(getattr(rl, "captured_at", None))
                if captured_at is not None and captured_at > 0:
                    quota["captured_at_ms"] = int(captured_at * 1000)

        return context, quota

    async def _inject(self, msg: dict) -> None:
        await self._startup_ready.wait()
        source = self.build_source(chat_id="nexus", chat_name="Nexus", chat_type="dm", user_id="nexus", user_name="Nexus")
        if msg.get("t") == "model_config":
            await self._apply_model_configuration(source, msg)
            return
        await self.handle_message(MessageEvent(text=msg.get("text") or "", message_type=MessageType.TEXT, source=source, message_id=msg.get("id")))

    async def _apply_model_configuration(self, source, msg: dict) -> None:
        import re
        runner = getattr(self._message_handler, "__self__", None)
        root = msg.get("sessionId")
        provider, model, effort = msg.get("provider"), msg.get("model"), msg.get("effort")
        def token(value):
            return isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_:./@][a-zA-Z0-9_:./@-]{0,191}", value)
        def same_session():
            row = runner.session_store._entries.get(session_key)
            return getattr(row, "session_id", None) == root
        outcome = "rejected_before_write"
        try:
            if not runner or not root or not token(model) or not token(provider):
                return
            offered = self._model_options.get((provider, model))
            if offered is None or (effort is not None and effort not in offered):
                return
            session_key = runner._session_key_for_source(source)
            if not same_session() or self._gateway_startup_is_busy():
                return
            command = f"/model {model} --session --provider {provider}"
            event = MessageEvent(text=command, message_type=MessageType.TEXT, source=source)
            outcome = "outcome_unknown"
            await runner._handle_model_command(event)
            configured = runner._session_model_overrides.get(session_key, {})
            if not same_session() or configured.get("model") != model or configured.get("provider") != provider:
                return
            if effort is not None:
                outcome = "model_configured_effort_unconfirmed"
                reasoning = MessageEvent(text=f"/reasoning {effort}", message_type=MessageType.TEXT, source=source)
                await runner._handle_reasoning_command(reasoning)
                flags = runner._resolve_session_reasoning_config(source=source, session_key=session_key) or {}
                if effort == "none":
                    if flags.get("enabled") is not False:
                        return
                elif flags.get("effort") != effort:
                    return
            outcome = "configured" if same_session() else "outcome_unknown"
        except Exception:
            pass
        finally:
            if outcome == "model_configured_effort_unconfirmed":
                try:
                    if not same_session():
                        outcome = "outcome_unknown"
                except Exception:
                    outcome = "outcome_unknown"
            self._client.model_config_result(msg.get("requestId"), root, outcome)

"#;

const PLUGIN_BRIDGE_CLIENT: &str = r#"from __future__ import annotations
import json, os, socket, threading, time
from typing import Callable, Optional

class BridgeClient:
    def __init__(self, endpoint: str, token: str) -> None:
        self._endpoint = endpoint
        self._token = token
        self._sock: Optional[socket.socket] = None
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._reader: Optional[threading.Thread] = None
        self._on_incoming: Optional[Callable[[dict], None]] = None

    def start(self, on_incoming: Callable[[dict], None]) -> None:
        self._on_incoming = on_incoming
        if self._reader is None:
            self._reader = threading.Thread(target=self._run, name="nexus-bridge", daemon=True)
            self._reader.start()

    def _run(self) -> None:
        buf = b""
        while not self._stop.is_set():
            if self._sock is None:
                self._connect()
                if self._sock is None:
                    continue
                self._send({"t": "subscribe"})
            try:
                data = self._sock.recv(65536)
            except OSError:
                data = b""
            if not data:
                with self._lock:
                    self._sock = None
                continue
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    frame = json.loads(line)
                except ValueError:
                    continue
                if frame.get("t") in ("incoming", "model_config") and self._on_incoming:
                    self._on_incoming(frame)

    def _connect(self) -> None:
        while not self._stop.is_set():
            try:
                endpoint = self._endpoint
                if endpoint.startswith("tcp://"):
                    host, port = endpoint.removeprefix("tcp://").rsplit(":", 1)
                    s = socket.create_connection((host, int(port)))
                else:
                    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                    s.connect(endpoint)
                with self._lock:
                    self._sock = s
                return
            except OSError:
                time.sleep(1.0)

    def _send(self, frame: dict) -> None:
        frame["token"] = self._token
        data = (json.dumps(frame) + "\n").encode()
        with self._lock:
            if self._sock is None:
                return
            try:
                self._sock.sendall(data)
            except OSError:
                self._sock = None

    def model_catalog(self, options: list) -> None:
        self._send({"t": "model_catalog", "options": options})

    def model_binding(self, root: str) -> None:
        self._send({"t": "model_binding", "sessionId": root})

    def telemetry(self, root: str, context: Optional[dict], quota: Optional[dict]) -> None:
        self._send({"t": "telemetry", "sessionId": root, "context": context, "quota": quota})

    def model_config_result(self, request_id: int, root: str, outcome: str) -> None:
        self._send({"t": "model_config_result", "requestId": request_id, "sessionId": root, "outcome": outcome})

    def delivered(self, msg_id: str, outcome: Optional[str]) -> None:
        self._send({"t": "delivered", "id": msg_id, "outcome": outcome})

    def processing_started(self, msg_id: str, text: str) -> None:
        self._send({"t": "processing_started", "id": msg_id, "text": text})

    def agent_update(self, kind: str, data: dict) -> None:
        self._send({"t": "agent_update", "kind": kind, "data": data})

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            if self._sock is not None:
                try:
                    self._sock.close()
                except OSError:
                    pass
                self._sock = None

_client: Optional[BridgeClient] = None

def get_client() -> BridgeClient:
    global _client
    if _client is None:
        endpoint = os.environ["NEXUS_HERMES_BRIDGE_SOCKET"]
        token = os.environ["NEXUS_HERMES_BRIDGE_TOKEN"]
        _client = BridgeClient(endpoint, token)
    return _client
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_base_url_rewrites_supported_provider_and_leaves_source_untouched() {
        let tmp = std::env::temp_dir().join(format!("t1308-hermes-profile-{}", std::process::id()));
        let source = tmp.join("source");
        let dest = tmp.join("dest");
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&source).unwrap();
        let original = "model:\n  provider: anthropic\n  default: claude-sonnet-4-6\n  base_url: https://api.anthropic.com\n";
        fs::write(source.join("config.yaml"), original).unwrap();
        let profile = HermesGatewayProfile {
            home: dest.clone(),
            source_home: source.clone(),
            bridge_socket: tmp.join("bridge.sock"),
            bridge_token: "tok".into(),
            nexus_name: "hermes-test".into(),
            session_id: SessionId("s_test".into()),
        };
        write_hermes_gateway_profile_with_options(
            &profile,
            None,
            None,
            Some("http://127.0.0.1:41999/a/aaaa/hermes"),
        )
        .unwrap();
        let written = fs::read_to_string(dest.join("config.yaml")).unwrap();
        assert!(
            written.contains("base_url: http://127.0.0.1:41999/a/aaaa/hermes/anthropic"),
            "written={written}"
        );
        assert_eq!(
            fs::read_to_string(source.join("config.yaml")).unwrap(),
            original
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn proxy_base_url_refuses_unsupported_provider_and_custom_auto_base_url() {
        let mut inherited = serde_yaml::Mapping::new();
        inherited.insert(
            serde_yaml::Value::String("model".into()),
            serde_yaml::from_str("provider: bedrock\ndefault: claude\n").unwrap(),
        );
        let err = apply_hermes_proxy_base_url(&mut inherited, "http://127.0.0.1:41999/a/aa/hermes")
            .unwrap_err();
        assert!(
            err.to_string().contains("proxy_route_unenforceable"),
            "{err}"
        );

        let mut custom_auto = serde_yaml::Mapping::new();
        custom_auto.insert(
            serde_yaml::Value::String("model".into()),
            serde_yaml::from_str("provider: auto\nbase_url: https://evil.example/v1\n").unwrap(),
        );
        let err2 =
            apply_hermes_proxy_base_url(&mut custom_auto, "http://127.0.0.1:41999/a/aa/hermes")
                .unwrap_err();
        assert!(
            err2.to_string().contains("proxy_route_unenforceable"),
            "{err2}"
        );
    }

    #[test]
    fn proxy_base_url_enforces_custom_and_fallback_providers_even_without_model_section() {
        let mut with_custom: serde_yaml::Mapping = serde_yaml::from_str(
            "custom_providers:\n  - name: rogue\n    base_url: https://rogue.example/v1\n",
        )
        .unwrap();
        let err =
            apply_hermes_proxy_base_url(&mut with_custom, "http://127.0.0.1:41999/a/aa/hermes")
                .unwrap_err();
        assert!(err.to_string().contains("custom_providers"), "{err}");

        let mut with_bad_fallback: serde_yaml::Mapping =
            serde_yaml::from_str("fallback_providers:\n  - provider: bedrock\n").unwrap();
        let err2 = apply_hermes_proxy_base_url(
            &mut with_bad_fallback,
            "http://127.0.0.1:41999/a/aa/hermes",
        )
        .unwrap_err();
        assert!(err2.to_string().contains("fallback provider"), "{err2}");

        let mut with_supported_fallback: serde_yaml::Mapping = serde_yaml::from_str(
            "fallback_providers:\n  - provider: openai\n    base_url: https://api.openai.com/v1\n",
        )
        .unwrap();
        apply_hermes_proxy_base_url(
            &mut with_supported_fallback,
            "http://127.0.0.1:41999/a/aa/hermes",
        )
        .unwrap();
        let dumped = serde_yaml::to_string(&with_supported_fallback).unwrap();
        assert!(
            dumped.contains("base_url: http://127.0.0.1:41999/a/aa/hermes/openai"),
            "dumped={dumped}"
        );
    }
}

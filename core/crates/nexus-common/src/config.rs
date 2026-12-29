//! Daemon configuration (figment: defaults < file < env).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

const GATEWAY_DELIVERY_MODE_FILE: &str = "gateway-delivery-mode";

/// Daemon-to-Gateway delivery policy. Absence of Gateway never changes this setting implicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum GatewayProjectionDeliveryMode {
    /// Retain a bounded RAM-only boot-epoch backlog until Gateway acknowledges projection.
    #[default]
    Buffered,
    /// Attempt the connected Gateway once and retain no replay or ACK state.
    BestEffort,
}

/// Which runtime owns user-defined message hook execution (`$NEXUS_HOME/hooks/*.toml`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum HooksOwner {
    /// Gateway executes user hooks; Core owns the pre-send choke point and delegates to Gateway.
    #[default]
    Gateway,
    /// Core executes user hooks directly; Gateway acts only as a listener.
    Core,
}

impl std::str::FromStr for HooksOwner {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "gateway" => Ok(Self::Gateway),
            "core" => Ok(Self::Core),
            other => Err(format!(
                "invalid hooks_owner {other:?}; expected gateway or core"
            )),
        }
    }
}

/// Default whole-chain timeout budget for pre-send message hook evaluation (milliseconds).
pub const DEFAULT_HOOK_CHAIN_TIMEOUT_MS: u64 = 8_000;

/// Whether canonical sends may bypass Gateway-owned message hooks when no provider is available.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum HookGatewayMode {
    /// Preserve the local-first transport path when Gateway is absent or reconnecting.
    #[default]
    Optional,
    /// Fail sends before acceptance unless a hook-capable Gateway evaluates them.
    Required,
}

impl std::str::FromStr for HookGatewayMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "optional" => Ok(Self::Optional),
            "required" => Ok(Self::Required),
            other => Err(format!(
                "invalid hook Gateway mode {other:?}; expected optional or required"
            )),
        }
    }
}

impl std::str::FromStr for GatewayProjectionDeliveryMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "buffered" => Ok(Self::Buffered),
            "best_effort" => Ok(Self::BestEffort),
            other => Err(format!(
                "invalid Gateway projection delivery mode {other:?}; expected buffered or best_effort"
            )),
        }
    }
}

/// Peer-link configuration (`[peer]` in `~/.nexus/nexus.toml`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PeerConfig {
    /// Allow Talk-only peer links (`NEXUS_ALLOW_TALK_LINKS=1` when starting Gateway).
    #[serde(default)]
    pub allow_talk_links: bool,
}

/// Opt-in node relay role (`[roles.relay]` in `~/.nexus/nexus.toml`).
/// Any Nexus node can turn this role on to forward opaque tunnel/bus traffic without
/// running a separate standalone relay service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RelayRoleConfig {
    /// Enable the relay role on this Nexus node (default `false`).
    #[serde(default)]
    pub enabled: bool,
    /// Public apex URL advertised to registered nodes (e.g. `https://node.egregorelabs.io`).
    #[serde(default)]
    pub public_url: Option<String>,
    /// Optional TCP SNI passthrough port for relay-blind TLS tunneling (e.g. `4443`).
    #[serde(default)]
    pub sni_port: Option<u16>,
    /// Require `nxrelay_` member bearer tokens on tunnel/bus registrations.
    #[serde(default)]
    pub require_token: bool,
}

/// Optional node roles (`[roles]` in `~/.nexus/nexus.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RolesConfig {
    #[serde(default)]
    pub relay: RelayRoleConfig,
}

/// Capacity controls for the daemon's volatile Gateway projection backlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayProjectionBacklogConfig {
    pub delivery_mode: GatewayProjectionDeliveryMode,
    pub max_events: usize,
    pub max_bytes: usize,
    pub batch_events: usize,
}

impl Default for GatewayProjectionBacklogConfig {
    fn default() -> Self {
        Self {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 50_000,
            max_bytes: 67_108_864,
            batch_events: 1_000,
        }
    }
}

/// Daemon configuration (figment: defaults < file < env). All paths default under `~/.nexus`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Embedded libSQL file owned exclusively by the daemon.
    pub db_path: String,
    /// Legacy pre-v0.1 shared-server URL. Retained only so existing config files still parse;
    /// daemon-owned IPC means production runtime code must not open it.
    pub db_url: Option<String>,
    /// Legacy pre-v0.1 shared-server token. Retained for config compatibility and ignored by the
    /// daemon-owned embedded-store runtime.
    pub db_auth_token: String,
    pub drain_limit: u32,
    pub msg_preview_chars: u32,
    pub heartbeat_ttl_ms: i64,
    pub command_intent_retention_ms: i64,
    /// Size threshold for immediate operational-table reaping. Set <= 0 to disable.
    pub reap_size_threshold_mb: i64,
    /// Minimum interval between scheduled operational-table reap passes (`daily`, `weekly`, or a
    /// duration such as `12h`, `30m`, `60000ms`). Size threshold crossings can run earlier.
    pub reap_interval: String,
    /// Shared public-notification secret used independently by gateway edge verification and the
    /// daemon command worker's durable-envelope re-verification. Empty disables public `/notify`.
    pub hmac_secret: String,
    /// Default terminal backend for headed launches when the caller passes no `--backend`:
    /// `"pty"` (raw daemon-owned PTY, the built-in default) or `"tmux"` (multiplexer-owned;
    /// survives daemon restarts). Opt-in only — unset keeps `"pty"`. An explicit `--backend`
    /// always wins, and hermes stays tmux regardless. Settable in `nexus.toml`
    /// (`launch_backend = "tmux"`) or via `NEXUS_LAUNCH_BACKEND`.
    pub launch_backend: Option<String>,
    /// Volatile daemon-to-Gateway projection delivery and capacity policy.
    pub gateway_projection: GatewayProjectionBacklogConfig,
    /// Availability policy for the blocking Gateway-owned `before_send` hook boundary.
    pub hook_gateway_mode: HookGatewayMode,
    /// Optional recipient name notified when automatic bus-paste recovery fails or is uncertain.
    /// When unset, notifies the affected agent's owner or the local operator.
    #[serde(default)]
    pub paste_recovery_notice_target: Option<String>,
    /// Which runtime owns user-defined message hook execution (`gateway` or `core`).
    #[serde(default)]
    pub hooks_owner: HooksOwner,
    /// Whole-chain timeout budget for pre-send message hook evaluation in milliseconds.
    #[serde(default = "default_hook_chain_timeout_ms")]
    pub hook_chain_timeout_ms: u64,
    /// Bounded volatile child lane (native subagent streams): rows retained per owner session.
    pub child_stream_max_rows_per_session: u32,
    /// Bytes retained per owner session, counting data plus child identity, source reference
    /// and key.
    pub child_stream_max_bytes_per_session: u64,
    /// Lane records (verified or not, across root replacements) kept per owner session before
    /// tombstones compact into the session loss summary.
    pub child_stream_max_lanes_per_session: u32,
    /// Distinct unresolved lanes per owner session before new unresolved observations are refused.
    pub child_stream_max_unresolved_lanes_per_session: u32,
    /// Automatically revive previously active daemon-owned sessions after daemon restart.
    pub revive_on_startup: bool,
    /// Maximum concurrent startup-revive and pending-mail respawn attempts (`1..=16`).
    pub revive_max_concurrency: usize,
    /// Hard maximum revive attempts per runtime across crashes (`1..=3`).
    pub revive_max_attempts: u32,
    /// Base exponential backoff delay in milliseconds between revive retries (`100..=30_000`).
    pub revive_base_backoff_ms: u64,
    /// Maximum backoff delay in milliseconds between revive retries (`base..=30_000`).
    pub revive_max_backoff_ms: u64,
    /// Base per-attempt spawn/connect timeout in milliseconds (`1_000..=120_000`). Harnesses
    /// resuming large persisted rollouts may scale above this base up to a bounded cap.
    pub revive_attempt_timeout_ms: u64,
    /// Stability observation window in milliseconds before restart notice (`1_000..=60_000`).
    pub revive_crash_loop_window_ms: u64,
    /// Per-agent / per-harness systemd memory limits (`MemoryHigh`/`MemoryMax`) and launch env.
    #[serde(default, skip_serializing)]
    pub agent_memory: crate::agent_memory::AgentMemorySettings,
    /// Peer-link node settings (`[peer]` in `~/.nexus/nexus.toml`).
    #[serde(default)]
    pub peer: PeerConfig,
    /// Opt-in node roles (`[roles]` in `~/.nexus/nexus.toml`, e.g. `[roles.relay]`).
    #[serde(default)]
    pub roles: RolesConfig,
}

/// Resolve the Nexus home directory from `NEXUS_HOME` (when set and non-empty, tilde-expanded),
/// falling back to `~/.nexus` (or `/tmp/.nexus` when no user home is available).
///
/// Every Nexus config and daemon path helper delegates here so a temporary `NEXUS_HOME` never
/// leaks into the operator's real `~/.nexus`, while leaving behavior identical when unset.
pub fn resolve_nexus_home() -> PathBuf {
    if let Some(raw) = std::env::var_os("NEXUS_HOME") {
        let text = raw.to_string_lossy();
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(expand_tilde(trimmed));
        }
    }
    let expanded = expand_tilde("~/.nexus");
    if expanded == "~/.nexus" {
        PathBuf::from("/tmp/.nexus")
    } else {
        PathBuf::from(expanded)
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            db_path: resolve_nexus_home()
                .join("nexus.db")
                .to_string_lossy()
                .into_owned(),
            db_url: None,
            db_auth_token: String::new(),
            drain_limit: 50,
            msg_preview_chars: 800,
            heartbeat_ttl_ms: 30_000,
            command_intent_retention_ms: 24 * 60 * 60 * 1_000,
            reap_size_threshold_mb: 1_024,
            reap_interval: "daily".into(),
            hmac_secret: String::new(),
            launch_backend: None,
            gateway_projection: GatewayProjectionBacklogConfig::default(),
            hook_gateway_mode: HookGatewayMode::Optional,
            paste_recovery_notice_target: None,
            hooks_owner: HooksOwner::Gateway,
            hook_chain_timeout_ms: DEFAULT_HOOK_CHAIN_TIMEOUT_MS,
            child_stream_max_rows_per_session: 2048,
            child_stream_max_bytes_per_session: 4 * 1024 * 1024,
            child_stream_max_lanes_per_session: 256,
            child_stream_max_unresolved_lanes_per_session: 64,
            revive_on_startup: true,
            revive_max_concurrency: 4,
            revive_max_attempts: 3,
            revive_base_backoff_ms: 2_000,
            revive_max_backoff_ms: 30_000,
            revive_attempt_timeout_ms: 30_000,
            revive_crash_loop_window_ms: 15_000,
            agent_memory: crate::agent_memory::AgentMemorySettings::default(),
            peer: PeerConfig::default(),
            roles: RolesConfig::default(),
        }
    }
}

/// Resolve the current user's home directory from `HOME` (Unix/POSIX) with `USERPROFILE`
/// fallback (Windows). Returns `None` when neither variable is set and non-empty.
pub fn user_home_dir() -> Option<PathBuf> {
    resolve_user_home_from_values(
        std::env::var_os("HOME").as_deref(),
        std::env::var_os("USERPROFILE").as_deref(),
    )
}

fn resolve_user_home_from_values(
    home: Option<&std::ffi::OsStr>,
    userprofile: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    home.filter(|value| !value.is_empty())
        .or_else(|| userprofile.filter(|value| !value.is_empty()))
        .map(PathBuf::from)
}

/// Expand a leading `~` using explicit HOME or the OS user home (USERPROFILE on Windows).
pub fn expand_tilde(path: &str) -> String {
    if path == "~" || path.starts_with("~/") {
        let home = user_home_dir().or_else(std::env::home_dir);
        if let Some(home) = home {
            return if path == "~" {
                home.to_string_lossy().into_owned()
            } else {
                home.join(&path[2..]).to_string_lossy().into_owned()
            };
        }
    }
    path.to_string()
}

impl Config {
    /// Load defaults, overlaid by the host-global `$NEXUS_HOME/nexus.toml` (default
    /// `~/.nexus/nexus.toml`), then a cwd-local `nexus.toml`, then `NEXUS_*` env vars.
    /// Paths (`db_path`) have any leading `~` expanded.
    ///
    /// The host-global layer keeps daemon-owned paths and lifecycle settings independent of the
    /// caller's working directory. Legacy `db_url` fields remain parseable for config-file
    /// compatibility but do not select the daemon's embedded store.
    pub fn load() -> Self {
        Self::try_load()
            .unwrap_or_else(|err| panic!("failed to load Nexus config; refusing defaults: {err}"))
    }

    /// Fallible form of [`Config::load`]. Malformed config is fatal to callers that use the host
    /// store: defaulting after a parse/type error can point writes at a new local DB.
    pub fn try_load() -> Result<Self, figment::Error> {
        use figment::{
            providers::{Env, Format, Serialized, Toml},
            Figment,
        };
        let nexus_home = resolve_nexus_home();
        let global_toml = nexus_home.join("nexus.toml");
        let mut cfg: Config = Figment::from(Serialized::defaults(Config::default()))
            .merge(Toml::file(global_toml))
            .merge(Toml::file("nexus.toml"))
            .merge(Env::prefixed("NEXUS_"))
            .extract()?;
        cfg.db_path = expand_tilde(&cfg.db_path);
        cfg.db_url = cfg
            .db_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(expand_file_url_tilde);
        if let Ok(mode) = std::env::var("NEXUS_GATEWAY_DELIVERY_MODE") {
            cfg.gateway_projection.delivery_mode = mode.parse().map_err(figment::Error::from)?;
        }
        if let Some(mode) =
            read_gateway_projection_delivery_mode(&nexus_home).map_err(figment::Error::from)?
        {
            cfg.gateway_projection.delivery_mode = mode;
        }
        if let Some(settings) = crate::agent_memory::read_agent_memory_settings(&nexus_home)
            .map_err(figment::Error::from)?
        {
            cfg.agent_memory = settings;
        }
        if let Ok(val) = std::env::var("NEXUS_ALLOW_TALK_LINKS") {
            let trimmed = val.trim();
            if trimmed == "1" || trimmed.eq_ignore_ascii_case("true") {
                cfg.peer.allow_talk_links = true;
            } else if trimmed == "0" || trimmed.eq_ignore_ascii_case("false") {
                cfg.peer.allow_talk_links = false;
            }
        }
        cfg.validate().map_err(figment::Error::from)?;
        Ok(cfg)
    }

    /// Enforce hard safety limits on startup-revive bounds. Invalid values fail closed at load.
    pub fn validate(&self) -> Result<(), String> {
        let checks = [
            (
                "revive_max_concurrency",
                self.revive_max_concurrency as u64,
                1,
                16,
            ),
            ("revive_max_attempts", self.revive_max_attempts as u64, 1, 3),
            (
                "revive_base_backoff_ms",
                self.revive_base_backoff_ms,
                100,
                30_000,
            ),
            (
                "revive_max_backoff_ms",
                self.revive_max_backoff_ms,
                self.revive_base_backoff_ms,
                30_000,
            ),
            (
                "revive_attempt_timeout_ms",
                self.revive_attempt_timeout_ms,
                1_000,
                120_000,
            ),
            (
                "revive_crash_loop_window_ms",
                self.revive_crash_loop_window_ms,
                1_000,
                60_000,
            ),
        ];
        for (name, val, min, max) in checks {
            if !(min..=max).contains(&val) {
                return Err(format!(
                    "{name} {val} out of bounds (expected {min}..={max})"
                ));
            }
        }
        self.agent_memory.validate()?;
        Ok(())
    }

    /// Legacy pre-v0.1 location projection retained for callers that deserialize old config.
    /// The daemon does not use this method; it opens [`Self::daemon_store_path`].
    pub fn db_location(&self) -> String {
        self.db_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(expand_file_url_tilde)
            .unwrap_or_else(|| expand_tilde(&self.db_path))
    }

    /// Embedded durable-store path opened by the daemon.
    ///
    /// `db_url` intentionally does not participate: after the daemon-IPC cutover no producer needs
    /// a shared database endpoint, so selecting a remote/server URL here would reintroduce sqld and
    /// Hrana as a correctness dependency.
    pub fn daemon_store_path(&self) -> String {
        expand_tilde(&self.db_path)
    }

    /// Legacy pre-v0.1 auth-token projection. Blank means "no token".
    pub fn db_auth_token(&self) -> Option<&str> {
        let token = self.db_auth_token.trim();
        if token.is_empty() {
            None
        } else {
            Some(token)
        }
    }

    /// Legacy pre-v0.1 client URL projection retained for API compatibility. Production clients
    /// discover daemon IPC instead of opening this location.
    pub fn db_client_url(&self) -> String {
        let location = self.db_location();
        if is_client_url(&location) || location == ":memory:" {
            location
        } else {
            format!("file:{location}")
        }
    }
}

/// Path of the explicit operator delivery-mode choice. This separate atomic scalar means an
/// environment value may seed the first boot without overriding a later CLI decision.
pub fn gateway_projection_delivery_mode_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(GATEWAY_DELIVERY_MODE_FILE)
}

/// Persist an explicit operator delivery-mode choice atomically.
pub fn persist_gateway_projection_delivery_mode(
    nexus_home: &Path,
    mode: GatewayProjectionDeliveryMode,
) -> std::io::Result<()> {
    std::fs::create_dir_all(nexus_home)?;
    let path = gateway_projection_delivery_mode_path(nexus_home);
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    let value = match mode {
        GatewayProjectionDeliveryMode::Buffered => "buffered\n",
        GatewayProjectionDeliveryMode::BestEffort => "best_effort\n",
    };
    std::fs::write(&temporary, value)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
    }
    let _ = std::fs::remove_file(&path);
    std::fs::rename(temporary, path)
}

/// Load the explicit operator choice when one exists.
pub fn read_gateway_projection_delivery_mode(
    nexus_home: &Path,
) -> Result<Option<GatewayProjectionDeliveryMode>, String> {
    let path = gateway_projection_delivery_mode_path(nexus_home);
    let value = match std::fs::read_to_string(&path) {
        Ok(value) => value,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    value
        .parse()
        .map(Some)
        .map_err(|error| format!("read {}: {error}", path.display()))
}

fn default_hook_chain_timeout_ms() -> u64 {
    DEFAULT_HOOK_CHAIN_TIMEOUT_MS
}

fn is_client_url(s: &str) -> bool {
    s.starts_with("file:")
        || s.starts_with("libsql://")
        || s.starts_with("http://")
        || s.starts_with("https://")
}

fn expand_file_url_tilde(s: &str) -> String {
    if let Some(rest) = s.strip_prefix("file:") {
        return format!("file:{}", expand_tilde(rest));
    }
    s.to_string()
}

#[cfg(test)]
mod user_home_tests {
    use super::*;
    use std::ffi::OsStr;

    #[test]
    fn resolves_home_first_then_userprofile_and_skips_empty() {
        assert_eq!(
            resolve_user_home_from_values(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::new(r"C:\Users\alice"))
            ),
            Some(PathBuf::from("/home/alice"))
        );
        assert_eq!(
            resolve_user_home_from_values(None, Some(OsStr::new(r"C:\Users\alice"))),
            Some(PathBuf::from(r"C:\Users\alice"))
        );
        assert_eq!(
            resolve_user_home_from_values(
                Some(OsStr::new("")),
                Some(OsStr::new(r"C:\Users\alice"))
            ),
            Some(PathBuf::from(r"C:\Users\alice"))
        );
        assert_eq!(resolve_user_home_from_values(None, None), None);
        assert_eq!(
            resolve_user_home_from_values(Some(OsStr::new("")), Some(OsStr::new(""))),
            None
        );
    }
}

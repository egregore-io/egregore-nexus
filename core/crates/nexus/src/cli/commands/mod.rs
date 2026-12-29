//! One module per CLI command group. Each exposes its clap `Args`/`Cmd` types and async
//! handlers `(client, args, json) -> ExitCode`.
//!
//! The contract enums (`StatusState`, `ChannelOp`, …) are serde enums in `nexus-contracts`
//! and deliberately do **not** derive clap's `ValueEnum` (the contracts crate has no clap
//! dependency). The small [`parse`] helpers here bridge a CLI token to the contract type, matching
//! each type's serde lowercase wire token so the CLI and wire never drift. Harness tokens are the
//! open-set [`nexus_contracts::HarnessId`] — any lowercase identifier a registered harness answers
//! to, not a closed list.

pub mod admin;
pub mod admin_mint;
pub mod admin_scripts;
pub mod agents;
pub mod attach;
pub mod bus;
pub mod desktop;
pub mod device;
pub mod discover;
pub mod gateway;
pub mod lifecycle;
pub mod link;
pub mod listen;
pub mod logs;
pub mod mcp;
pub mod mcp_proxy;
pub mod memory;
pub mod notify;
pub mod plugin;
pub mod presence;
pub mod pty_attach;
pub mod remote_access;
pub mod resolve;
pub mod restart;
pub mod resume;
pub mod send;
pub mod source;
pub mod switch;
pub mod terminal_client;
pub(crate) mod terminal_viewport;
pub mod threads;
pub mod update;
pub mod webconsole;

/// clap value-parsers for the contract enums (kept out of `nexus-contracts`, which has no clap dep).
pub mod parse {
    use nexus_contracts::{
        AgentAccessRole, AutoReplyMode, ChannelOp, HarnessId, Kind, StatusState, Tier,
    };

    /// Parse a harness/runtime token (open set — e.g. `claude`, `codex`, `opencode`, `hermes`).
    pub fn harness(s: &str) -> Result<HarnessId, String> {
        HarnessId::new(s.to_ascii_lowercase()).map_err(|e| e.to_string())
    }

    /// Parse a session kind token (`agent`|`human`|`system`|`app`).
    pub fn kind(s: &str) -> Result<Kind, String> {
        match s.to_ascii_lowercase().as_str() {
            "agent" => Ok(Kind::Agent),
            "app" => Ok(Kind::App),
            "human" => Ok(Kind::Human),
            "system" => Ok(Kind::System),
            "notification" => Ok(Kind::Notification),
            other => Err(format!("unknown kind '{other}' (agent|human|system|app)")),
        }
    }

    /// Parse a self-status token (`active`|`busy`|`paused`).
    pub fn status_state(s: &str) -> Result<StatusState, String> {
        match s.to_ascii_lowercase().as_str() {
            "active" => Ok(StatusState::Active),
            "busy" => Ok(StatusState::Busy),
            "paused" => Ok(StatusState::Paused),
            other => Err(format!("unknown status '{other}' (active|busy|paused)")),
        }
    }

    /// Parse a privilege tier token (`agent`|`admin`).
    pub fn tier(s: &str) -> Result<Tier, String> {
        match s.to_ascii_lowercase().as_str() {
            "agent" => Ok(Tier::Agent),
            "admin" => Ok(Tier::Admin),
            other => Err(format!("unknown tier '{other}' (agent|admin)")),
        }
    }

    /// Parse an agent access role token (`viewer`|`co_owner`).
    pub fn agent_access_role(s: &str) -> Result<AgentAccessRole, String> {
        match s.to_ascii_lowercase().replace('-', "_").as_str() {
            "viewer" => Ok(AgentAccessRole::Viewer),
            "co_owner" | "coowner" => Ok(AgentAccessRole::CoOwner),
            other => Err(format!("unknown access role '{other}' (viewer|co_owner)")),
        }
    }

    /// Parse a default approval mode (`auto`|`accept-edits`|`ask`|`skip-all`).
    pub fn approval_mode(s: &str) -> Result<nexus_contracts::ApprovalMode, String> {
        nexus_contracts::ApprovalMode::parse(s).ok_or_else(|| {
            format!("unknown approval mode '{s}' (auto|accept-edits|ask|skip-all)")
        })
    }

    /// Parse an auto-reply policy token (`off`|`humans`|`all`).
    pub fn auto_reply(s: &str) -> Result<AutoReplyMode, String> {
        AutoReplyMode::parse(s)
            .ok_or_else(|| format!("unknown auto-reply mode '{s}' (off|humans|all)"))
    }

    /// Parse a boolean toggle token (`on`|`off`|`true`|`false`).
    pub fn on_off_bool(s: &str) -> Result<bool, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "on" | "true" | "1" => Ok(true),
            "off" | "false" | "0" => Ok(false),
            other => Err(format!("unknown toggle value '{other}' (on|off)")),
        }
    }

    /// Parse a channel op token (`create`|`delete`|`set-route`/`setRoute`).
    pub fn channel_op(s: &str) -> Result<ChannelOp, String> {
        match s.to_ascii_lowercase().as_str() {
            "create" => Ok(ChannelOp::Create),
            "delete" => Ok(ChannelOp::Delete),
            "set-route" | "setroute" => Ok(ChannelOp::SetRoute),
            other => Err(format!(
                "unknown channel op '{other}' (create|delete|set-route)"
            )),
        }
    }
}

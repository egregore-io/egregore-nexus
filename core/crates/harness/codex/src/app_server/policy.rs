//! Who owns a headed Codex session's approval and sandbox policy (T-473).
//!
//! Headed Codex agents are autonomous by default: Nexus launches them with Codex's never-ask
//! policy (`approvalPolicy: "never"`, `sandbox: "danger-full-access"`, and the matching TUI
//! bypass flag), the same way Claude agents launch with `bypassPermissions`. When the user has
//! explicitly chosen a policy (in their Codex configuration or on the launch), Nexus sends no
//! override and never widens it. Whatever approvals that policy raises are put to the operator
//! through the decision port and fail closed; they are never auto-accepted.

use std::path::{Path, PathBuf};

/// Policy ownership for one headed Codex launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodexPolicy {
    /// No explicit user policy (or an explicit never-ask bypass): Nexus applies the never-ask
    /// overrides.
    #[default]
    Autonomous,
    /// The user explicitly chose a policy. Values given on the launch are carried to the bridge's
    /// own thread requests; `None` leaves that field to the user's Codex configuration. Nexus
    /// never sends a wider override.
    UserOwned {
        approval: Option<&'static str>,
        sandbox: Option<&'static str>,
        /// A structured (granular) approval policy, carried verbatim instead of `approval`.
        granular: Option<GranularApproval>,
    },
    /// The user selected an approval or sandbox policy Nexus cannot carry faithfully to the
    /// app-server thread. The launch is refused before any thread is created or resumed; nothing
    /// is translated into a different regime.
    Unsupported { reason: &'static str },
}

/// Codex's structured approval policy (`AskForApproval::Granular`), as `thread/start` accepts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GranularApproval {
    pub mcp_elicitations: bool,
    pub rules: bool,
    pub sandbox_approval: bool,
    pub request_permissions: bool,
    pub skill_approval: bool,
}

impl GranularApproval {
    /// Parse `{ granular = { ... } }`; the three schema-required flags must be booleans.
    fn from_toml(value: &toml::Value) -> Option<Self> {
        let g = value.as_table()?.get("granular")?.as_table()?;
        let flag = |k: &str| g.get(k).and_then(toml::Value::as_bool);
        Some(GranularApproval {
            mcp_elicitations: flag("mcp_elicitations")?,
            rules: flag("rules")?,
            sandbox_approval: flag("sandbox_approval")?,
            request_permissions: flag("request_permissions").unwrap_or(false),
            skill_approval: flag("skill_approval").unwrap_or(false),
        })
    }

    /// The `approvalPolicy` JSON value for `thread/start` / `thread/resume`.
    pub fn to_json(self) -> serde_json::Value {
        serde_json::json!({ "granular": {
            "mcp_elicitations": self.mcp_elicitations,
            "rules": self.rules,
            "sandbox_approval": self.sandbox_approval,
            "request_permissions": self.request_permissions,
            "skill_approval": self.skill_approval,
        }})
    }
}

impl CodexPolicy {
    /// Decide ownership from the user's Codex config text (`config.toml`, if any) and the
    /// Codex-native launch arguments.
    pub fn resolve(config_toml: Option<&str>, harness_args: &[String]) -> Self {
        let from_args = parse_args(harness_args);
        if from_args.bypass {
            return CodexPolicy::Autonomous;
        }
        if let Some(reason) = from_args.unsupported {
            return CodexPolicy::Unsupported { reason };
        }
        let from_config = config_toml
            .map(|text| config_policy(text, args_profile(harness_args)))
            .unwrap_or_default();
        if from_args.approval.is_none() {
            if let Some(reason) = from_config.unsupported_approval {
                return CodexPolicy::Unsupported { reason };
            }
        }
        if from_args.sandbox.is_none() {
            if let Some(reason) = from_config.unsupported_sandbox {
                return CodexPolicy::Unsupported { reason };
            }
        }
        if from_args.explicit || from_config.owned {
            // Codex precedence: launch flags, then the active profile, then top-level config.
            // Every value is carried explicitly to the bridge thread, because the app-server is
            // not started with the user's profile.
            let approval = from_args.approval.or(from_config.approval);
            CodexPolicy::UserOwned {
                approval,
                sandbox: from_args.sandbox.or(from_config.sandbox),
                granular: if from_args.approval.is_some() {
                    None
                } else {
                    from_config.granular
                },
            }
        } else {
            CodexPolicy::Autonomous
        }
    }

    /// Decide ownership from the user's machine Codex home (`$CODEX_HOME`, else `~/.codex`) and
    /// the launch arguments. An unreadable or missing config counts as not set.
    pub fn from_machine_env(harness_args: &[String]) -> Self {
        let config = machine_codex_home()
            .and_then(|home| std::fs::read_to_string(home.join("config.toml")).ok());
        Self::resolve(config.as_deref(), harness_args)
    }

    /// `true` when Nexus must not send its never-ask override.
    pub fn is_user_owned(self) -> bool {
        !matches!(self, CodexPolicy::Autonomous)
    }
}

fn machine_codex_home() -> Option<PathBuf> {
    std::env::var_os("CODEX_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| Path::new(&home).join(".codex")))
}

const POLICY_KEYS: [&str; 2] = ["approval_policy", "sandbox_mode"];

/// Named approval policies `thread/start` accepts (`AskForApproval`); `on-failure` is not one.
const APPROVALS: [&str; 3] = ["untrusted", "on-request", "never"];
const SANDBOXES: [&str; 3] = ["read-only", "workspace-write", "danger-full-access"];

fn known(value: &str, set: &[&'static str]) -> Option<&'static str> {
    let value = value.trim().trim_matches(|c| c == '"' || c == '\'');
    set.iter().copied().find(|v| *v == value)
}

#[derive(Default)]
struct ArgPolicy {
    explicit: bool,
    bypass: bool,
    approval: Option<&'static str>,
    sandbox: Option<&'static str>,
    unsupported: Option<&'static str>,
}

const UNSUPPORTED_APPROVAL_ARG: &str =
    "the launch selects an approval policy the Codex app-server does not accept";
const UNSUPPORTED_SANDBOX_ARG: &str =
    "the launch selects a sandbox mode the Codex app-server does not accept";

impl ArgPolicy {
    fn set_approval(&mut self, value: &str) {
        match known(value, &APPROVALS) {
            Some(v) => self.approval = Some(v),
            None => self.unsupported = Some(UNSUPPORTED_APPROVAL_ARG),
        }
    }

    fn set_sandbox(&mut self, value: &str) {
        match known(value, &SANDBOXES) {
            Some(v) => self.sandbox = Some(v),
            None => self.unsupported = Some(UNSUPPORTED_SANDBOX_ARG),
        }
    }

    fn config_override(&mut self, assignment: &str) {
        let (key, value) = assignment.split_once('=').unwrap_or((assignment, ""));
        match key.trim() {
            "approval_policy" => {
                self.explicit = true;
                self.set_approval(value);
            }
            "sandbox_mode" => {
                self.explicit = true;
                self.set_sandbox(value);
            }
            _ => {}
        }
    }
}

fn parse_args(args: &[String]) -> ArgPolicy {
    let mut out = ArgPolicy::default();
    let mut iter = args.iter().map(String::as_str);
    while let Some(arg) = iter.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => (arg, None),
        };
        match flag {
            "--dangerously-bypass-approvals-and-sandbox" | "--yolo" => out.bypass = true,
            "--full-auto" => {
                out.explicit = true;
                out.approval = Some("on-request");
                out.sandbox = Some("workspace-write");
            }
            "-a" | "--ask-for-approval" => {
                out.explicit = true;
                match inline.or_else(|| iter.next()) {
                    Some(value) => out.set_approval(value),
                    None => out.unsupported = Some(UNSUPPORTED_APPROVAL_ARG),
                }
            }
            "-s" | "--sandbox" => {
                out.explicit = true;
                match inline.or_else(|| iter.next()) {
                    Some(value) => out.set_sandbox(value),
                    None => out.unsupported = Some(UNSUPPORTED_SANDBOX_ARG),
                }
            }
            "-c" | "--config" => {
                if let Some(value) = inline.or_else(|| iter.next()) {
                    out.config_override(value);
                }
            }
            _ => {}
        }
    }
    out
}

/// Launch arguments with every approval/sandbox policy flag removed (`-a`/`--ask-for-approval`,
/// `-s`/`--sandbox` with their values, `--full-auto`, the never-ask bypass flags, and
/// `-c`/`--config` policy overrides). Everything else keeps its order.
pub fn strip_policy_args(args: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => (arg, None),
        };
        match flag {
            "--dangerously-bypass-approvals-and-sandbox" | "--yolo" | "--full-auto" => i += 1,
            "-a" | "--ask-for-approval" | "-s" | "--sandbox" => {
                i += if inline.is_some() { 1 } else { 2 };
            }
            "-c" | "--config" => {
                let value = inline.or_else(|| args.get(i + 1).map(String::as_str));
                let width = if inline.is_some() { 1 } else { 2 };
                if value.is_some_and(is_policy_assignment) {
                    i += width;
                } else {
                    out.extend(args[i..(i + width).min(args.len())].iter().cloned());
                    i += width;
                }
            }
            _ => {
                out.push(args[i].clone());
                i += 1;
            }
        }
    }
    out
}

fn is_policy_assignment(assignment: &str) -> bool {
    let key = assignment.split('=').next().unwrap_or("").trim();
    POLICY_KEYS.contains(&key)
}

/// Do the Codex-native launch arguments choose an approval or sandbox policy (including an
/// explicit never-ask bypass)?
pub fn args_set_policy(args: &[String]) -> bool {
    let parsed = parse_args(args);
    parsed.explicit || parsed.bypass
}

fn args_profile(args: &[String]) -> Option<&str> {
    let mut iter = args.iter().map(String::as_str);
    while let Some(arg) = iter.next() {
        if arg == "-p" || arg == "--profile" {
            return iter.next();
        }
        if let Some(name) = arg.strip_prefix("--profile=") {
            return Some(name);
        }
    }
    None
}

/// Approval/sandbox policy found in `config.toml`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ConfigPolicy {
    /// The config (top level or the active profile) sets a policy key.
    pub owned: bool,
    pub approval: Option<&'static str>,
    pub sandbox: Option<&'static str>,
    pub granular: Option<GranularApproval>,
    /// The effective approval policy in the config cannot be carried to the app-server.
    pub unsupported_approval: Option<&'static str>,
    /// The effective sandbox mode in the config cannot be carried to the app-server.
    pub unsupported_sandbox: Option<&'static str>,
}

const UNSUPPORTED_APPROVAL_CONFIG: &str =
    "the Codex config selects an approval policy Nexus cannot carry to the app-server";
const UNSUPPORTED_SANDBOX_CONFIG: &str =
    "the Codex config selects a sandbox mode Nexus cannot carry to the app-server";

/// Read the approval/sandbox policy from `config.toml`: the active profile (`profile_override`,
/// else the config's own top-level `profile`) wins over top-level keys. A valid granular approval
/// policy is carried verbatim. An effective value Nexus cannot carry is reported as unsupported,
/// so the launch is refused rather than translated into a different regime. Unparseable text
/// counts as not set.
pub fn config_policy(text: &str, profile_override: Option<&str>) -> ConfigPolicy {
    let Ok(config) = text.parse::<toml::Table>() else {
        return ConfigPolicy::default();
    };
    let mut out = ConfigPolicy::default();
    let mut apply = |table: &toml::Table| {
        if let Some(value) = table.get("approval_policy") {
            out.owned = true;
            out.approval = None;
            out.granular = None;
            out.unsupported_approval = None;
            if let Some(named) = value.as_str().and_then(|v| known(v, &APPROVALS)) {
                out.approval = Some(named);
            } else if let Some(granular) = GranularApproval::from_toml(value) {
                out.granular = Some(granular);
            } else {
                out.unsupported_approval = Some(UNSUPPORTED_APPROVAL_CONFIG);
            }
        }
        if let Some(value) = table.get("sandbox_mode") {
            out.owned = true;
            out.sandbox = None;
            out.unsupported_sandbox = None;
            match value.as_str().and_then(|v| known(v, &SANDBOXES)) {
                Some(mode) => out.sandbox = Some(mode),
                None => out.unsupported_sandbox = Some(UNSUPPORTED_SANDBOX_CONFIG),
            }
        }
    };
    apply(&config);
    let profile = profile_override.map(str::to_string).or_else(|| {
        config
            .get("profile")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    });
    if let Some(table) = profile.and_then(|name| {
        config
            .get("profiles")
            .and_then(|p| p.get(&name))
            .and_then(|p| p.as_table())
    }) {
        apply(table);
    }
    out
}

/// Does `config.toml` set an approval or sandbox policy at top level or in the active profile?
pub fn config_sets_policy(text: &str, profile_override: Option<&str>) -> bool {
    config_policy(text, profile_override).owned
}

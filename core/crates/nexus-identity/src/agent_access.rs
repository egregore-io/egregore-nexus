//! T-1234 2(b): the one agent-access rule, shared with the Gateway
//! (`gateway/src/server/permissions/agentAccess.ts`). Both evaluators run every case in
//! `gateway/src/server/permissions/agentAccessCases.json`, so they cannot drift.
//!
//! Order: self, reach, owner, grant, unowned. Self needs the target's identity: a site that must
//! not let the target act on itself (an ACP permission respond) withholds it. Observation treats
//! project as metadata; ACP read/control needs the same project. Call sites only gather the facts and act on the
//! decision. Device evidence is verified by the caller of this function: a device never has
//! reach here.

use nexus_contracts::enums::Tier;

/// `Observe`: legacy session observation (an unowned agent is open). `Read`/`Control`: ACP,
/// never open by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentAccessMode {
    Observe,
    Read,
    Control,
}

#[derive(Debug, Clone, Default)]
pub struct AgentAccessCaller<'a> {
    pub human: bool,
    pub device: bool,
    pub tier: Option<Tier>,
    pub agent_id: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub project: &'a str,
    pub name: &'a str,
}

#[derive(Debug, Clone, Default)]
pub struct AgentAccessTarget<'a> {
    pub agent_id: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub owner_agent_id: Option<&'a str>,
    pub owner_session_id: Option<&'a str>,
    pub owner_name: Option<&'a str>,
    pub owner_project: Option<&'a str>,
    pub agent_tier: Option<&'a str>,
    pub session_kind: Option<&'a str>,
    pub session_tier: Option<&'a str>,
    pub role: Option<&'a str>,
}

#[derive(Debug, Clone, Default)]
pub struct AgentAccessGrant<'a> {
    pub role: &'a str,
    pub principal_project: &'a str,
    pub principal_name: &'a str,
    pub principal_agent_id: Option<&'a str>,
    pub principal_session_id: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentAccessDecision {
    SelfTarget,
    Reach,
    Owner,
    /// The index of the first matching grant.
    Grant(usize),
    Unowned,
    Deny,
}

impl AgentAccessDecision {
    pub fn allowed(self) -> bool {
        self != AgentAccessDecision::Deny
    }
}

fn present(value: Option<&str>) -> Option<&str> {
    value.filter(|v| !v.is_empty())
}

/// Admin-tier agents, admin or human sessions and leads are protected: only operator authority (a
/// human admin, or since T-1296 a privileged admin-tier agent) reaches them unasked. A system
/// identity's reach stops at them.
pub fn is_protected_target(target: &AgentAccessTarget<'_>) -> bool {
    target.agent_tier == Some("admin")
        || target.session_kind == Some("human")
        || target.session_tier == Some("admin")
        || present(target.role).is_some_and(|role| role.eq_ignore_ascii_case("lead"))
}

fn has_reach(caller: &AgentAccessCaller<'_>, target: &AgentAccessTarget<'_>) -> bool {
    if caller.device {
        return false;
    }
    // T-1296: operator authority (a human admin or a privileged admin-tier agent) reaches every
    // target. Peer-delegated and device callers never carry the admin tier here.
    if caller.tier == Some(Tier::Admin) {
        return true;
    }
    caller.tier == Some(Tier::System) && !is_protected_target(target)
}

/// Observation treats project as metadata; ACP read/control needs the same project.
fn same_project(mode: AgentAccessMode, a: Option<&str>, b: &str) -> bool {
    mode == AgentAccessMode::Observe || a.unwrap_or("default") == b
}

fn is_owner(
    caller: &AgentAccessCaller<'_>,
    target: &AgentAccessTarget<'_>,
    mode: AgentAccessMode,
) -> bool {
    if let Some(owner) = present(target.owner_agent_id) {
        return Some(owner) == present(caller.agent_id);
    }
    if let Some(owner) = present(target.owner_session_id) {
        return Some(owner) == present(caller.session_id);
    }
    present(target.owner_name).is_some_and(|name| name == caller.name)
        && same_project(mode, target.owner_project, caller.project)
}

fn grant_matches(
    grant: &AgentAccessGrant<'_>,
    caller: &AgentAccessCaller<'_>,
    mode: AgentAccessMode,
) -> bool {
    let role =
        grant.role == "co_owner" || (mode != AgentAccessMode::Control && grant.role == "viewer");
    if !role || !same_project(mode, Some(grant.principal_project), caller.project) {
        return false;
    }
    if let Some(pinned) = present(grant.principal_agent_id) {
        if Some(pinned) != present(caller.agent_id) {
            return false;
        }
    }
    if let Some(pinned) = present(grant.principal_session_id) {
        if Some(pinned) != present(caller.session_id) {
            return false;
        }
    }
    // A grant pinned to a stable agent or session id survives a rename; otherwise the name is the
    // principal.
    present(grant.principal_agent_id).is_some()
        || present(grant.principal_session_id).is_some()
        || grant.principal_name == caller.name
}

pub fn decide_agent_access(
    caller: &AgentAccessCaller<'_>,
    target: &AgentAccessTarget<'_>,
    grants: &[AgentAccessGrant<'_>],
    mode: AgentAccessMode,
) -> AgentAccessDecision {
    let same_agent =
        present(caller.agent_id).is_some() && present(caller.agent_id) == present(target.agent_id);
    let same_session = present(caller.session_id).is_some()
        && present(caller.session_id) == present(target.session_id);
    if same_agent || same_session {
        return AgentAccessDecision::SelfTarget;
    }
    if has_reach(caller, target) {
        return AgentAccessDecision::Reach;
    }
    if is_owner(caller, target, mode) {
        return AgentAccessDecision::Owner;
    }
    if let Some(index) = grants
        .iter()
        .position(|grant| grant_matches(grant, caller, mode))
    {
        return AgentAccessDecision::Grant(index);
    }
    let owned = present(target.owner_agent_id).is_some()
        || present(target.owner_session_id).is_some()
        || present(target.owner_name).is_some();
    if !owned && mode == AgentAccessMode::Observe {
        return AgentAccessDecision::Unowned;
    }
    AgentAccessDecision::Deny
}

//! T-1234: the daemon's side of the one permission module. The rules live in one table,
//! `gateway/src/server/permissions/actions.json`, which the Gateway's `authorize.ts` reads too;
//! this file only applies the tier half of each rule (scopes and request locality are Gateway
//! credential facts the daemon never sees).
//!
//! Tiers: `admin` passes every action; `agent` passes agent-tier actions; `system` (an SDK
//! script's own tier) passes agent-tier actions and `userReach` actions, never an admin action.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use nexus_common::NexusError;
use nexus_contracts::enums::{Kind, Tier};
use nexus_contracts::ports::Caller;

const TABLE: &str = include_str!("../../../../gateway/src/server/permissions/actions.json");

/// The tier half of one action rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    /// The lowest tier that passes.
    pub tier: Tier,
    /// A system identity (the user's reach) also passes this admin-tier action.
    pub user_reach: bool,
}

fn table() -> &'static BTreeMap<String, Rule> {
    static TABLE_CELL: OnceLock<BTreeMap<String, Rule>> = OnceLock::new();
    TABLE_CELL.get_or_init(|| {
        let parsed: serde_json::Value =
            serde_json::from_str(TABLE).expect("permission table is valid JSON");
        let object = parsed.as_object().expect("permission table is an object");
        object
            .iter()
            .filter(|(name, _)| !name.starts_with('$'))
            .map(|(name, rule)| {
                let tier = rule["tier"]
                    .as_str()
                    .and_then(Tier::from_token)
                    .unwrap_or_else(|| panic!("permission {name}: unknown tier"));
                let user_reach = rule["userReach"].as_bool().unwrap_or(false);
                (name.clone(), Rule { tier, user_reach })
            })
            .collect()
    })
}

/// Every action in the table.
pub fn actions() -> impl Iterator<Item = (&'static str, Rule)> {
    table().iter().map(|(name, rule)| (name.as_str(), *rule))
}

const DELEGATED_FULL_OPERATOR_ACCESS: &str = "system:full_operator";

fn has_full_operator_delegation(caller: &Caller) -> bool {
    caller.tier == Tier::System
        && caller.locality == nexus_contracts::enums::Locality::Local
        && caller.agent_id.is_some()
        && caller.access.as_deref() == Some(DELEGATED_FULL_OPERATOR_ACCESS)
}

/// Decide one action for `caller`. Unknown actions fail closed.
pub fn authorize(caller: &Caller, action: &str) -> Result<(), NexusError> {
    let Some(rule) = table().get(action) else {
        return Err(NexusError::Unauthorized);
    };
    let allowed = match caller.tier {
        Tier::Admin => true,
        Tier::Agent => rule.tier == Tier::Agent,
        Tier::System => {
            rule.tier == Tier::Agent || rule.user_reach || has_full_operator_delegation(caller)
        }
    };
    if allowed {
        Ok(())
    } else {
        Err(NexusError::Unauthorized)
    }
}

/// Decide one action for `caller` with its daemon-verified [`Kind`].
///
/// A canonical `system` sender (`Kind::System` or legacy `Kind::Notification`) is capped at
/// system reach (`Tier::Agent` and `userReach` actions) unless the daemon explicitly stamped
/// `system:full_operator` delegation on a verified `Tier::System` caller. A misconfigured or
/// spoofed `Tier::Admin` caller with `Kind::System` is never treated as delegated.
pub fn authorize_with_kind(caller: &Caller, kind: Kind, action: &str) -> Result<(), NexusError> {
    let Some(rule) = table().get(action) else {
        return Err(NexusError::Unauthorized);
    };
    if kind.canonical() == Kind::System {
        let allowed =
            rule.tier == Tier::Agent || rule.user_reach || has_full_operator_delegation(caller);
        return if allowed {
            Ok(())
        } else {
            Err(NexusError::Unauthorized)
        };
    }
    authorize(caller, action)
}

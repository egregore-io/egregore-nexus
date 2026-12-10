//! Privilege-tier gating (backend spec §8), now a thin wrapper over the one permission table
//! (T-1234, `crate::permissions`). A system identity passes agent-tier gates and never `admin`.
//! The human user sits *above* both tiers and is not represented here (the daemon authenticates
//! the human out of band).

use nexus_common::NexusError;
use nexus_contracts::enums::Tier;
use nexus_contracts::ports::Caller;

/// Gate a call on the caller's tier, through the one permission table (T-1234): `Admin` is the
/// `admin` action, `Agent` the agent-tier floor every tier passes. Prefer
/// [`crate::permissions::authorize`] with a named action at new call sites.
pub fn tier_guard(caller: &Caller, required: Tier) -> Result<(), NexusError> {
    match required {
        Tier::Admin => crate::permissions::authorize(caller, "admin"),
        Tier::Agent | Tier::System => crate::permissions::authorize(caller, "message.send"),
    }
}

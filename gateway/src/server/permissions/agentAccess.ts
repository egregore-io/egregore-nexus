/**
 * T-1234 2(b): the one agent-access rule, shared with the daemon
 * (core/crates/nexus-identity/src/agent_access.rs). Both evaluators run every case in
 * agentAccessCases.json, so they cannot drift.
 *
 * Order: self, reach, owner, grant, unowned. Self needs the target's identity: a site that must not
 * let the target act on itself (an ACP permission respond: an agent never approves its own prompt)
 * withholds it. Observation treats project as metadata; ACP read/control needs the same project.
 * Call sites only gather the facts (the caller, the
 * target's owner and protection facts, its grants) and act on the decision; they never re-derive
 * any of these rules. Device evidence (scopes, per-resource grants) is verified by the caller of
 * this function: a device principal never has reach here.
 */
import { Kind, Tier } from "@shared/types";
import type { GatewayCallerIdentity } from "../api/http";
import type { AgentAccessGrantRow, AgentOwnerRow } from "../read/queries";

/** observe: legacy session observation (an unowned agent is open). read/control: ACP, never open by default. */
export type AgentAccessMode = "observe" | "read" | "control";

export interface AgentAccessCaller {
  human: boolean;
  device: boolean;
  tier?: string;
  agentId?: string | null;
  sessionId?: string | null;
  project?: string;
  name?: string;
}

export interface AgentAccessTarget {
  agentId?: string | null;
  sessionId?: string | null;
  ownerAgentId?: string | null;
  ownerSessionId?: string | null;
  ownerName?: string | null;
  ownerProject?: string | null;
  agentTier?: string | null;
  sessionKind?: string | null;
  sessionTier?: string | null;
  role?: string | null;
}

export interface AgentAccessGrant {
  role: string;
  principalProject: string;
  principalName: string;
  principalAgentId?: string | null;
  principalSessionId?: string | null;
}

export type AgentAccessDecision =
  | { allow: true; via: "self" | "reach" | "owner" | "unowned" }
  | { allow: true; via: "grant"; grantIndex: number }
  | { allow: false; via: "deny" };

const present = (value: string | null | undefined): value is string => typeof value === "string" && value !== "";

/** Admin-tier agents, admin or human sessions and leads are protected: only operator authority (a human admin or, T-1296, a privileged admin-tier agent) reaches them unasked; a system identity's reach stops at them. */
export function isProtectedTarget(target: AgentAccessTarget): boolean {
  return target.agentTier === Tier.Admin
    || target.sessionKind === Kind.Human
    || target.sessionTier === Tier.Admin
    || (present(target.role) && target.role.toLowerCase() === "lead");
}

function hasReach(caller: AgentAccessCaller, target: AgentAccessTarget): boolean {
  if (caller.device) return false;
  // T-1296: operator authority (a human admin or a privileged admin-tier agent) reaches every target.
  // Peer-delegated and device callers never carry the admin tier here.
  if (caller.tier === Tier.Admin) return true;
  // The agent.reach rule for a system identity (the user's reach): unprotected targets only.
  return caller.tier === Tier.System && !isProtectedTarget(target);
}

/** Observation treats project as metadata; ACP read/control needs the same project. */
const sameProject = (mode: AgentAccessMode, a: string | null | undefined, b: string | null | undefined) =>
  mode === "observe" || (a ?? "default") === (b ?? "default");

function isOwner(caller: AgentAccessCaller, target: AgentAccessTarget, mode: AgentAccessMode): boolean {
  if (present(target.ownerAgentId)) return target.ownerAgentId === caller.agentId;
  if (present(target.ownerSessionId)) return target.ownerSessionId === caller.sessionId;
  return present(target.ownerName)
    && target.ownerName === caller.name
    && sameProject(mode, target.ownerProject, caller.project);
}

function grantMatches(grant: AgentAccessGrant, caller: AgentAccessCaller, mode: AgentAccessMode): boolean {
  const role = grant.role === "co_owner" || (mode !== "control" && grant.role === "viewer");
  if (!role || !sameProject(mode, grant.principalProject, caller.project)) return false;
  if (present(grant.principalAgentId) && grant.principalAgentId !== caller.agentId) return false;
  if (present(grant.principalSessionId) && grant.principalSessionId !== caller.sessionId) return false;
  // A grant pinned to a stable agent or session id survives a rename; otherwise the name is the principal.
  return present(grant.principalAgentId) || present(grant.principalSessionId) || grant.principalName === caller.name;
}

export function decideAgentAccess(
  caller: AgentAccessCaller,
  target: AgentAccessTarget,
  grants: readonly AgentAccessGrant[],
  mode: AgentAccessMode,
): AgentAccessDecision {
  if ((present(caller.agentId) && caller.agentId === target.agentId)
    || (present(caller.sessionId) && caller.sessionId === target.sessionId)) {
    return { allow: true, via: "self" };
  }
  if (hasReach(caller, target)) return { allow: true, via: "reach" };
  if (isOwner(caller, target, mode)) return { allow: true, via: "owner" };
  const grantIndex = grants.findIndex(grant => grantMatches(grant, caller, mode));
  if (grantIndex >= 0) return { allow: true, via: "grant", grantIndex };
  const owned = present(target.ownerAgentId) || present(target.ownerSessionId) || present(target.ownerName);
  if (!owned && mode === "observe") return { allow: true, via: "unowned" };
  return { allow: false, via: "deny" };
}

/** The grants that bind this caller for `mode` (the grant half of the rule, for sites that pre-filter). */
export function matchingGrants<G extends AgentAccessGrant>(grants: readonly G[], caller: AgentAccessCaller, mode: AgentAccessMode): G[] {
  return grants.filter(grant => grantMatches(grant, caller, mode));
}

/** The decision facts of a Gateway principal. */
export function agentAccessCaller(principal: GatewayCallerIdentity): AgentAccessCaller {
  return {
    human: principal.kind === Kind.Human,
    device: Boolean(principal.devicePrincipal),
    tier: principal.tier,
    agentId: principal.agentId ?? null,
    sessionId: principal.sessionId ?? null,
    project: principal.project,
    name: principal.name,
  };
}

/** The decision facts of a Gateway owner row (plus the bound runtime session, when known). */
export function agentAccessTarget(owner: AgentOwnerRow, sessionId?: string | null): AgentAccessTarget {
  return {
    agentId: owner.agentId,
    sessionId: sessionId ?? null,
    ownerAgentId: owner.ownerAgentId ?? null,
    ownerSessionId: owner.ownerSessionId ?? null,
    ownerName: owner.ownerName ?? null,
    ownerProject: owner.ownerProject ?? null,
    agentTier: owner.tier ?? null,
    sessionKind: owner.sessionKind ?? null,
    sessionTier: owner.sessionTier ?? null,
  };
}

/** Convenience: decide for a Gateway principal over an owner row and its grant rows. */
export function canAccessAgent(
  principal: GatewayCallerIdentity | undefined,
  owner: AgentOwnerRow | undefined,
  grants: readonly AgentAccessGrantRow[],
  mode: AgentAccessMode,
  sessionId?: string | null,
): boolean {
  if (!principal) return false;
  const target: AgentAccessTarget = owner ? agentAccessTarget(owner, sessionId) : { sessionId: sessionId ?? null };
  return decideAgentAccess(agentAccessCaller(principal), target, grants, mode).allow;
}

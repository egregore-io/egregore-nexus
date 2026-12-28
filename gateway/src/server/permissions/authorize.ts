/**
 * T-1234: the one permission module (bundled with the Gateway; the daemon stays a
 * broker). Every permission decision is `authorize(principal, action, context)`; callers name an
 * action and never re-derive tier, scope or locality rules themselves.
 *
 * Tiers: `admin` passes every tier gate; `system` (an SDK script's own tier) has the user's reach
 * (`userReach` actions, list A) and never an admin action; `agent` passes agent-tier gates only.
 */
import { Kind, Locality, Tier } from "@shared/types";
import type { GatewayCallerIdentity, PrincipalScope } from "../api/http";
import {
  principalHasScope,
  principalMeetsTier,
  tierHasUserReach,
} from "../auth/principal";
import { isOwnerPasskeyCaller } from "../devices/auth";
import actionTable from "./actions.json";

export interface ActionRule {
  scope: PrincipalScope;
  tier: Tier;
  /** Also open to the user's reach (a system identity) on an admin-tier action. Never an admin command. */
  userReach?: boolean;
  /** Only a local principal (or the owner's passkey session) may act. */
  localOnly?: boolean;
  /** Needs the request-level local human admin / local operator check. */
  localLinkAdmin?: boolean;
}

const { $comment: _comment, ...actionRules } = actionTable;

/** The one permission table (actions.json, shared with the daemon). */
export const ACTIONS = actionRules as unknown as { [K in keyof typeof actionRules]: ActionRule };

export type Action = keyof typeof ACTIONS;

export interface AuthorizeContext {
  /** Request-level check for `localLinkAdmin` actions (socket provenance, web auth mode). */
  localLinkAdmin?: () => boolean;
}

export type Decision =
  | { allow: true }
  | { allow: false; status: 403; reason: "tier" | "locality" | "scope" | "link-admin"; message: string };

/** True when `principal` is a verified local registered system program holding active `full_operator` delegation. */
export function hasFullOperatorDelegation(principal: GatewayCallerIdentity | undefined): boolean {
  return (
    !principal?.pendingOperatorProof &&
    principal?.kind === Kind.System &&
    principal?.tier === Tier.System &&
    (principal?.locality ?? Locality.Local) === Locality.Local &&
    Boolean(principal?.agentId) &&
    principal?.delegationScope === "full_operator" &&
    principal?.contentChanged !== true
  );
}

/** The tier half of a rule; the daemon applies exactly this half (nexus-identity permissions.rs).
 *  A canonical `system` sender (`Kind.System` or legacy `Kind.Notification`) is capped at
 *  system reach unless it holds verified `full_operator` delegation on a `Tier.System` principal. */
function passesTier(principal: GatewayCallerIdentity | undefined, rule: ActionRule): boolean {
  if (principal?.kind === Kind.System || principal?.kind === Kind.Notification) {
    return rule.tier === Tier.Agent || rule.userReach === true || hasFullOperatorDelegation(principal);
  }
  return principalMeetsTier(principal, rule.tier)
    || (rule.userReach === true && tierHasUserReach(principal?.tier));
}

export function authorize(
  principal: GatewayCallerIdentity | undefined,
  action: Action,
  context: AuthorizeContext = {},
): Decision {
  // An absent principal fails closed the same way routes did before this module: it ranks as
  // agent for tier gates and holds no scope.
  const rule: ActionRule = ACTIONS[action];
  if (!passesTier(principal, rule)) {
    return { allow: false, status: 403, reason: "tier", message: `requires ${rule.tier} tier` };
  }
  if (
    rule.localOnly &&
    !isOwnerPasskeyCaller(principal) &&
    (principal?.locality ?? Locality.Local) !== Locality.Local
  ) {
    return { allow: false, status: 403, reason: "locality", message: "requires a local operator" };
  }
  if (!principalHasScope(principal, rule.scope)) {
    return { allow: false, status: 403, reason: "scope", message: `missing required scope: ${rule.scope}` };
  }
  if (rule.localLinkAdmin && !(context.localLinkAdmin?.() ?? false)) {
    return {
      allow: false, status: 403, reason: "link-admin",
      message: "peer link administration requires a local human admin or local operator",
    };
  }
  return { allow: true };
}

/** The owner and session facts an agent-targeted decision needs. */
export interface AgentTarget {
  tier?: string;
  sessionKind?: string;
  sessionTier?: string;
}

/** Admin-tier agents and human sessions are protected: only a human admin reaches them unasked. */
export function isProtectedAgentTarget(target: AgentTarget): boolean {
  return target.tier === Tier.Admin || target.sessionKind === Kind.Human || target.sessionTier === Tier.Admin;
}

/**
 * Reach over another agent without ownership or a grant (observe or control). A human admin
 * reaches every agent; an admin agent or a system identity (the user's reach, list A) reaches
 * unprotected agents; a device principal never does.
 */
export function hasReachOverAgent(principal: GatewayCallerIdentity | undefined, target: AgentTarget): boolean {
  if (!principal || principal.devicePrincipal) return false;
  if (principal.tier === Tier.Admin && principal.kind === Kind.Human) return true;
  return passesTier(principal, ACTIONS["agent.reach"]) && !isProtectedAgentTarget(target);
}

/** T-1234: an operator control (send-now presses a harness key in someone's terminal) is operator
 *  authority: a human (T-1296: or a privileged agent), never another agent, a script or system
 *  identity, or a device. One predicate for every path: REST send_now, the Gateway ACP channel and
 *  the AG-UI bridge. */
export function isOperatorControlCaller(principal: GatewayCallerIdentity | undefined): boolean {
  if (isPrivilegedAgent(principal)) return true;
  return Boolean(principal && principal.kind === Kind.Human && !principal.devicePrincipal);
}

/** T-1296: a privileged agent. A local agent authenticated with its OWN credential (a bearer token
 *  or its registered client key) whose verified tier is admin, granted through the keyring. Never a
 *  device, an owner passkey, a peer-delegated or guest caller, a script/system identity, or a
 *  remote caller. Kind and locality are never defaulted: an absent value is not authority. */
export function isPrivilegedAgent(principal: GatewayCallerIdentity | undefined): boolean {
  return Boolean(
    principal &&
      principal.kind === Kind.Agent &&
      principal.tier === Tier.Admin &&
      principal.locality === Locality.Local &&
      principal.agentId &&
      (principal.tokenId || principal.clientKey) &&
      !principal.devicePrincipal &&
      !principal.ownerSession &&
      principal.access !== "peer" &&
      principal.access !== "guest",
  );
}

/** T-1296: operator authority. The human operator, or a privileged agent. The exclusions (daemon
 *  stop/shutdown/restart, agent delete/remove) and acts AS the human keep `isHumanOperator`. */
export function hasOperatorAuthority(principal: GatewayCallerIdentity | undefined): boolean {
  return isHumanOperator(principal) || isPrivilegedAgent(principal);
}

/** Operator lifecycle (restart, stop, resume, delete) needs an explicit human admin: never an
 *  agent, a system identity or a device, and an absent kind is never human authority. */
export function isHumanOperator(principal: GatewayCallerIdentity | undefined): boolean {
  return Boolean(
    principal &&
      principal.kind === Kind.Human &&
      principal.tier === Tier.Admin &&
      principal.agentId === undefined &&
      !principal.devicePrincipal,
  );
}

/**
 * T-1234: the one permission module (Earl 12-10: bundled with the Gateway; the daemon stays a
 * broker). Every permission decision is `authorize(principal, action, context)`; callers name an
 * action and never re-derive tier, scope or locality rules themselves.
 *
 * Tiers: `admin` passes every tier gate; `system` (an SDK script's own tier) has the user's reach
 * (`userReach` actions, list A) and never an admin action; `agent` passes agent-tier gates only.
 */
import { Kind, Locality, Tier } from "@shared/types";
import type { GatewayCallerIdentity, PrincipalScope } from "../api/http";
import {
  AGENT_ATTACH_SCOPE,
  AGENT_LAUNCH_SCOPE,
  AGENT_LIFECYCLE_SCOPE,
  MCP_PROVIDE_SCOPE,
  principalHasScope,
  principalMeetsTier,
  tierHasUserReach,
} from "../auth/principal";
import { isOwnerPasskeyCaller } from "../devices/auth";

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

export const ACTIONS = {
  "agent.read": { scope: "agent:read", tier: Tier.Agent },
  "agent.configure": { scope: "agent:configure", tier: Tier.Agent },
  "agent.attach": { scope: AGENT_ATTACH_SCOPE, tier: Tier.Agent },
  "agent.admin": { scope: "agent:admin", tier: Tier.Admin },
  "agent.lifecycle": { scope: AGENT_LIFECYCLE_SCOPE, tier: Tier.Admin },
  "agent.launch": { scope: AGENT_LAUNCH_SCOPE, tier: Tier.Admin },
  "runtime.register": { scope: "runtime:register", tier: Tier.Agent },
  "message.send": { scope: "message:send", tier: Tier.Agent },
  "message.read": { scope: "message:read", tier: Tier.Agent },
  "thread.write": { scope: "thread:write", tier: Tier.Admin, userReach: true },
  "search.read": { scope: "search:read", tier: Tier.Agent },
  "mcp.provide": { scope: MCP_PROVIDE_SCOPE, tier: Tier.Agent },
  "mcp.policy": { scope: "admin:*", tier: Tier.Admin, localOnly: true },
  "peer.link": { scope: "admin:*", tier: Tier.Admin, localLinkAdmin: true },
  "source.manage": { scope: "source:manage", tier: Tier.Admin },
  admin: { scope: "admin:*", tier: Tier.Admin },
} as const satisfies Record<string, ActionRule>;

export type Action = keyof typeof ACTIONS;

export interface AuthorizeContext {
  /** Request-level check for `localLinkAdmin` actions (socket provenance, web auth mode). */
  localLinkAdmin?: () => boolean;
}

export type Decision =
  | { allow: true }
  | { allow: false; status: 403; reason: "tier" | "locality" | "scope" | "link-admin"; message: string };

export function authorize(
  principal: GatewayCallerIdentity | undefined,
  action: Action,
  context: AuthorizeContext = {},
): Decision {
  // An absent principal fails closed the same way routes did before this module: it ranks as
  // agent for tier gates and holds no scope.
  const rule: ActionRule = ACTIONS[action];
  const tierOk = principalMeetsTier(principal, rule.tier)
    || (rule.userReach === true && tierHasUserReach(principal?.tier));
  if (!tierOk) {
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
  return tierHasUserReach(principal.tier) && !isProtectedAgentTarget(target);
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

import { Kind, Locality, Tier } from "@shared/types";
import type {
  CredentialFacet,
  GatewayCallerIdentity,
  PrincipalScope,
} from "@server/api/http";

/** Launch an agent (POST /api/v1/agents). */
export const AGENT_LAUNCH_SCOPE: PrincipalScope = "agent:launch";
export const AGENT_ATTACH_SCOPE: PrincipalScope = "agent:attach";
/** Kill, evict or delete one agent (DELETE /api/v1/agents/:id). */
export const AGENT_LIFECYCLE_SCOPE: PrincipalScope = "agent:lifecycle";
/** Register and serve MCP hub tool providers through the Gateway (`/api/v1/mcp/providers`). */
export const MCP_PROVIDE_SCOPE: PrincipalScope = "mcp:provide";
/** List and call MCP hub tools through the Gateway's `/api/mcp`. */
export const MCP_CALL_SCOPE: PrincipalScope = "mcp:call";

export const HUMAN_ADMIN_SCOPES: PrincipalScope[] = [
  "message:read",
  "message:send",
  "thread:read",
  "thread:write",
  "agent:read",
  "agent:configure",
  AGENT_ATTACH_SCOPE,
  AGENT_LAUNCH_SCOPE,
  "agent:admin",
  AGENT_LIFECYCLE_SCOPE,
  "runtime:register",
  "source:manage",
  "source:push",
  "search:read",
  "inbox:consume",
  MCP_PROVIDE_SCOPE,
  MCP_CALL_SCOPE,
  "admin:*",
];

export interface PrincipalAttributes {
  kind: Kind;
  locality: Locality;
  tier: Tier;
  credentialFacet: CredentialFacet;
  scopes: PrincipalScope[];
}

export function humanPrincipalAttributes(): PrincipalAttributes {
  return {
    kind: Kind.Human,
    locality: Locality.Local,
    tier: Tier.Admin,
    credentialFacet: "human",
    scopes: [...HUMAN_ADMIN_SCOPES],
  };
}

export function localPrincipalAttributes(): PrincipalAttributes {
  return {
    kind: Kind.Human,
    locality: Locality.Local,
    tier: Tier.Admin,
    credentialFacet: "local",
    scopes: [...HUMAN_ADMIN_SCOPES],
  };
}

export interface PrincipalAuthorizationContext {
  /** Future owner/grant predicates can layer on top of scope+tier without rewriting route policy. */
  ownsResource?: boolean;
}

/**
 * Credential cap for MCP hub access through the Gateway: Agent tier or above holding the
 * `mcp:*` scope. This is necessary, not sufficient: the MCP ACL (server/mcp/acl.ts) decides
 * which tools and providers the Principal may use, and its built-in groups cover local
 * Principals only, so a remote peer gets access only through an entry that names it.
 */
export function principalHasMcpScope(
  principal: GatewayCallerIdentity | undefined,
  required: PrincipalScope,
): boolean {
  if (!principal) return false;
  return principalMeetsTier(principal, Tier.Agent) && principalHasScope(principal, required);
}

export function principalHasScope(
  principal: GatewayCallerIdentity | undefined,
  required: PrincipalScope,
  _ctx: PrincipalAuthorizationContext = {},
): boolean {
  const scopes = principal?.scopes ?? [];
  if (scopes.includes("admin:*")) return true;
  if (scopes.includes(required)) return true;

  const colon = required.indexOf(":");
  if (colon > 0 && scopes.includes(`${required.slice(0, colon)}:*`)) {
    return true;
  }

  return false;
}

/**
 * Parse a stored or wire tier token. `system` is a system identity's own tier (Earl 12-10): it
 * ranks with `agent` for admin gates but is carried through unchanged, because the daemon checks
 * the forwarded tier against the registered session. Unknown values fall back to `agent`.
 */
export function tierFromToken(value: unknown): Tier {
  switch (value) {
    case Tier.Admin:
      return Tier.Admin;
    case Tier.System:
      return Tier.System;
    default:
      return Tier.Agent;
  }
}

/**
 * The user's reach across agents without any admin command (mirrors the daemon's
 * `Tier::has_user_reach`): admin, or a system identity (Earl 12-10, list A).
 */
export function tierHasUserReach(tier: Tier | string | undefined): boolean {
  return tier === Tier.Admin || tier === Tier.System;
}

/** A route's tier gate; `userReach` routes also admit a system identity (never an admin command). */
export function principalMeetsRouteTier(
  principal: GatewayCallerIdentity | undefined,
  required: Tier,
  userReach: boolean,
): boolean {
  return principalMeetsTier(principal, required) || (userReach && tierHasUserReach(principal?.tier));
}

export function principalMeetsTier(
  principal: GatewayCallerIdentity | undefined,
  required: Tier = Tier.Agent,
): boolean {
  return tierRank(principal?.tier ?? Tier.Agent) >= tierRank(required);
}

function tierRank(tier: Tier): number {
  return tier === Tier.Admin ? 2 : 1;
}

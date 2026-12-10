import type { Client } from "@libsql/client";
import type { GatewayCallerIdentity } from "../api/http";
import { resolveGatewayCaller, type GatewayIdentityDeps } from "../auth/requestIdentity";
import { principalHasScope, tierHasUserReach } from "../auth/principal";
import { browserMutationCsrfFailure, bindWebSocketCsrf } from "../auth/browserMutationAuth.mjs";
import { isLocalOperatorWebAuthMode, webAuthModeFromEnv } from "../auth/webAuthMode";
import { canonicalAgentAccessGrantsByAgentId, canonicalAgentSessionTarget } from "../read/canonical";
import type { AgentOwnerRow, AgentAccessGrantRow } from "../read/queries";
import { Kind, Tier } from "@shared/types";

export interface AcpChannelBinding { agentId: string; runtimeId: string; sessionId: string }
export type AcpAuthorityOperation = "connect" | "read" | "prompt" | "configure" | "create" | "respond" | "resources" | "admin" | "bootstrap" | "bootstrap-create";
export interface AcpAuthorityDeps extends GatewayIdentityDeps { canonicalDb?(): Promise<Client> | Client }
export interface AcpChannelAuthority { caller: GatewayCallerIdentity; binding: AcpChannelBinding }

export class AcpAuthorityError extends Error {
  constructor(readonly status: 400 | 401 | 403 | 404 | 409 | 503) {
    super("ACP channel authorization unavailable or denied"); this.name = "AcpAuthorityError";
  }
}

const scopes: Record<AcpAuthorityOperation, readonly string[]> = {
  // Initial native attachment is controller-only and can receive callbacks.
  connect: ["agent:read", "message:send", "agent:configure"],
  read: ["agent:read"],
  prompt: ["agent:read", "message:send"],
  configure: ["agent:read", "agent:configure"],
  // Even same-process creation may execute existing workspace bootstrap/hooks.
  // This surface scope does not grant Core's independent captured workspace policy.
  create: ["agent:read", "message:send", "agent:configure", "agent:attach"],
  respond: ["agent:read", "message:send", "agent:configure"],
  resources: ["agent:read", "agent:attach"],
  admin: ["agent:read", "agent:admin"],
  bootstrap: ["agent:read", "message:send", "agent:configure", "agent:admin"],
  "bootstrap-create": ["agent:read", "message:send", "agent:configure", "agent:admin", "agent:attach"],
};

export function boundAcpGrants(grants: AgentAccessGrantRow[], caller: GatewayCallerIdentity, control: boolean) {
  return grants.filter(grant =>
    grant.principalProject === caller.project && (grant.role === "co_owner" || (!control && grant.role === "viewer")) &&
    (!grant.principalAgentId || grant.principalAgentId === caller.agentId) &&
    (!grant.principalSessionId || grant.principalSessionId === caller.sessionId));
}

/** Private in-process authorization. Never serialize the returned caller to a client. */
export function makeAcpAuthorizer(deps: AcpAuthorityDeps) {
  const authorize = async (incoming: Request, selector: { agentId: string; sessionId: string; runtimeId?: string }, operation: AcpAuthorityOperation, signal?: AbortSignal): Promise<AcpChannelAuthority> => {
    signal?.throwIfAborted();
    if (!selector.agentId.trim() || !selector.sessionId.trim()) throw new AcpAuthorityError(400);
    const request = bindWebSocketCsrf(incoming);
    const origin = request.headers.get("origin");
    if (origin !== null && origin !== new URL(request.url).origin) throw new AcpAuthorityError(403);
    const mode = deps.authMode ?? webAuthModeFromEnv(process.env);
    const identity = await resolveGatewayCaller(request, { ...deps, authMode: mode }, { rejectInvalidExplicit: true, requireIdentity: true });
    signal?.throwIfAborted();
    if ("rejection" in identity || !identity.caller) throw new AcpAuthorityError(401);
    const caller = identity.caller;
    if (caller.credentialFacet === "human" && origin === null) throw new AcpAuthorityError(403);
    if (operation !== "read") {
      const post = new Request(request.url, { method: "POST", headers: request.headers });
      if (browserMutationCsrfFailure(post, { enforce: !isLocalOperatorWebAuthMode(mode) })) throw new AcpAuthorityError(403);
    }
    if (caller.devicePrincipal && operation === "respond") throw new AcpAuthorityError(403);
    if (!scopes[operation].every(scope => principalHasScope(caller, scope))) throw new AcpAuthorityError(403);
    if ((operation === "bootstrap" || operation === "bootstrap-create") && caller.tier !== Tier.Admin) throw new AcpAuthorityError(403);
    if (!deps.canonicalDb) throw new AcpAuthorityError(503);
    const db = await deps.canonicalDb();
    signal?.throwIfAborted();
    const target = await canonicalAgentSessionTarget(db, { ...selector, exact: true });
    signal?.throwIfAborted();
    if (!target?.sessionId) throw new AcpAuthorityError(404);
    const rows = await db.execute({
      sql: `SELECT r.runtime_id, json_extract(i.metadata_json,'$.ownerProject') AS owner_project
            FROM runtime_descriptors r JOIN identities i ON i.agent_id=r.agent_id
            WHERE r.agent_id=? AND r.session_id=?
            ORDER BY CASE WHEN lower(COALESCE(r.status,'')) IN ('stopped','offline') THEN 1 ELSE 0 END,
              r.updated_at DESC LIMIT 1`,
      args: [selector.agentId, selector.sessionId],
    });
    signal?.throwIfAborted();
    const runtimeId = rows.rows[0]?.runtime_id;
    if (typeof runtimeId !== "string" || !runtimeId.trim()) throw new AcpAuthorityError(503);
    if (selector.runtimeId !== undefined && selector.runtimeId !== runtimeId) throw new AcpAuthorityError(409);
    const control = operation !== "read";
    const grants = boundAcpGrants(await canonicalAgentAccessGrantsByAgentId(db, selector.agentId), caller, control);
    const ownerProject = rows.rows[0]?.owner_project;
    signal?.throwIfAborted();
    const self = caller.agentId === selector.agentId || caller.sessionId === selector.sessionId;
    if (!self && !canAccessAcpTarget(target.owner, caller, grants, ownerProject)) throw new AcpAuthorityError(403);
    // Core independently certifies this projected selector and actual current ACL
    // before attachment, every operation, callback answer and disclosure.
    return { caller, binding: { agentId: selector.agentId, sessionId: selector.sessionId, runtimeId } };
  };
  return async (...args: Parameters<typeof authorize>): Promise<AcpChannelAuthority> => {
    try { return await authorize(...args); }
    catch (error) {
      args[3]?.throwIfAborted();
      if (error instanceof AcpAuthorityError) throw error;
      throw new AcpAuthorityError(503);
    }
  };
}

/** Unlike legacy observation, absent ownership never means open ACP control. */
export function canAccessAcpTarget(owner: AgentOwnerRow, caller: GatewayCallerIdentity, grants: AgentAccessGrantRow[], ownerProject: unknown): boolean {
  const protectedTarget = owner.tier === Tier.Admin || owner.sessionKind === Kind.Human || owner.sessionTier === Tier.Admin;
  if (caller.tier === Tier.Admin && caller.kind === Kind.Human) return true;
  // Admin agents and system identities (Earl 12-10, list A) control unprotected agents.
  if (tierHasUserReach(caller.tier) && !protectedTarget) return true;
  if (owner.ownerAgentId ? owner.ownerAgentId === caller.agentId
    : owner.ownerSessionId ? owner.ownerSessionId === caller.sessionId
      : owner.ownerName !== undefined && owner.ownerName === caller.name && ownerProject === caller.project) return true;
  return grants.some(grant => grant.principalAgentId ? grant.principalAgentId === caller.agentId
    : grant.principalSessionId ? grant.principalSessionId === caller.sessionId
      : grant.principalName === caller.name);
}

/** A long-lived connection must not change identity when credential precedence changes. */
export function sameAcpPrincipal(before: GatewayCallerIdentity, after: GatewayCallerIdentity): boolean {
  return (["credentialFacet", "principalId", "tokenId", "clientKey", "agentId", "sessionId", "runtimeId", "kind", "locality", "access", "tier", "project"] as const)
    .every(key => before[key] === after[key]);
}

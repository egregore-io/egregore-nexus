import type { Client } from "@libsql/client";

import type { GatewayCallerIdentity } from "@server/api/http";
import { AGENT_ATTACH_SCOPE, principalHasScope } from "@server/auth/principal";
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import type { HookDecisionsClient } from "@server/hookDecisionsClient.mjs";
import { sanitizeHookRequestItem } from "@server/hookDecisionsClient.mjs";
import { gatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "@server/devices/sessionHub";
import {
  clearConfirmedRevocationsForPeer,
  exportOwnerDevicesSnapshot,
  listPendingRevocations,
  mergeReplicatedOwnerDevices,
} from "@server/devices/replication";
import {
  connectLocalTerminalSocket,
  decodeStrictBase64,
  validateTerminalDimensions,
} from "@server/terminal/bridge";
import {
  canonicalAgentSessionTarget,
  canonicalSessionRuntimeId,
} from "@server/read/canonical";
import { Kind, Locality, Tier } from "@shared/types";
import { PeerLinkError, type PeerLinkManager, type PeerLinkRequestContext } from "./manager";
import {
  formatQualifiedRemoteName,
  isValidNodeName,
  parseQualifiedRemoteAddress,
  peerCallerContextSchema,
  type PeerAgentCapability,
  type PeerCallerContext,
  type PeerHitlStatusSummary,
  type PeerLastPrompter,
  type PeerLinkMode,
} from "./protocol";
import {
  findProjectedRemoteAgent,
  findProjectedRemoteAgentBySession,
  getPeerLink,
  isPeerAuthorizedForAgent,
  type ProjectedRemoteAgentRow,
} from "./store";

export const PEER_SESSION_RPC_METHODS = {
  history: "session.history",
  recording: "session.recording",
  facts: "session.facts",
  prompt: "session.prompt",
  interrupt: "session.interrupt",
  queueSnapshot: "session.queue.snapshot",
  switchMode: "session.switchMode",
  steer: "session.steer",
  compact: "session.compact",
  acpRequestsList: "session.acpRequests.list",
  acpRequestsRespond: "session.acpRequests.respond",
  hitlStatus: "session.hitlStatus",
  agentLifecycleSubmit: "agent.lifecycle.submit",
  agentLifecycleStatus: "agent.lifecycle.status",
  agentSpawn: "agent.spawn",
  agentDelete: "agent.delete",
  ownerCredentialsSync: "owner.credentials.sync",
} as const;

export const PEER_SESSION_STREAM_KINDS = {
  events: "session.events",
  acpRequests: "session.acpRequests",
  terminal: "session.terminal",
  push: "session.push",
  queue: "session.queue",
} as const;

const TALK_ALLOWED_EVENT_VIEWS = new Set(["agui", "nexus"]);

export interface RemoteSessionTarget {
  node: string;
  agentId: string;
  sessionId: string;
  runtimeId: string;
  remoteName: string;
  qualifiedName: string;
}

export interface RemoteSessionLookup {
  node?: string;
  agentId?: string;
  sessionId?: string;
  runtimeId?: string;
  name?: string;
}

/**
 * Verified home-side authorization context for one border-checked remote session call.
 * `caller` is ALWAYS a non-admin delegated peer identity (`isLocalOperatorCaller === false`),
 * NEVER the home machine's `local-operator`.
 */
export interface PeerHomeAuthorizedContext {
  peerNode: string;
  linkGeneration: number;
  linkMode: PeerLinkMode;
  operation: PeerAgentCapability;
  caller: GatewayCallerIdentity;
  target: {
    agentId: string;
    sessionId: string;
    runtimeId: string;
  };
}

export interface PeerSessionHomeDeps {
  db: () => Promise<Client> | Client;
  apiV1: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  prompt: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  interrupt: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  steer?: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  compact?: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  queue?: (request: Request, peerAuth: PeerHomeAuthorizedContext) => Promise<Response>;
  commandQueueHub?:
    | {
        subscribe: (
          request: Request,
          target: Record<string, unknown>,
          callbacks: {
            onSnapshot?: (snapshot: Record<string, unknown>) => void;
            onNativeQueueState?: (nativeQueue: Record<string, unknown>) => void;
            onSendNow?: (payload: Record<string, unknown>) => void;
            onTransition?: (transition: Record<string, unknown>) => void;
            onError?: (error: unknown, details?: Record<string, unknown>) => void;
            onRestored?: (seq: unknown) => void;
          },
          options?: {
            peerAuth?: PeerHomeAuthorizedContext;
            queueFetch?: (request: Request) => Promise<Response>;
          },
        ) => (() => void) | undefined;
      }
    | (() =>
        | {
            subscribe: (
              request: Request,
              target: Record<string, unknown>,
              callbacks: {
                onSnapshot?: (snapshot: Record<string, unknown>) => void;
                onNativeQueueState?: (nativeQueue: Record<string, unknown>) => void;
                onSendNow?: (payload: Record<string, unknown>) => void;
                onTransition?: (transition: Record<string, unknown>) => void;
                onError?: (error: unknown, details?: Record<string, unknown>) => void;
                onRestored?: (seq: unknown) => void;
              },
              options?: {
                peerAuth?: PeerHomeAuthorizedContext;
                queueFetch?: (request: Request) => Promise<Response>;
              },
            ) => (() => void) | undefined;
          }
        | undefined);
  hookDecisions?: () => HookDecisionsClient | undefined;
  pushEvents?: typeof gatewayPushEvents;
  deviceSessionHub?: DeviceSessionHub;
  nexusHome?: string;
  localOrigin?: string;
}

interface ProxiedHttpPayload {
  status: number;
  body: unknown;
  headers?: Record<string, string>;
}

const FORWARDED_BINDING_HEADERS = [
  "x-nexus-agent-id",
  "x-nexus-session-id",
  "x-nexus-runtime-id",
  "x-nexus-agent-name",
] as const;

// ── Origin-side caller authorization & delegated identity builders ────────────

/**
 * Verify that an origin caller is authorized to invoke a remote session operation before
 * forwarding over the peer link. In this owner-only release, remote peer sessions are strictly
 * restricted to the origin owner/operator (local-operator or admin human with matching scopes);
 * non-owner local callers and external/guest callers are denied fail-closed (`403`).
 */
export function authorizeOriginRemoteSessionCaller(
  caller: GatewayCallerIdentity | undefined,
  localNodeName: string,
  operation: PeerAgentCapability,
): { ok: true; peerCaller: PeerCallerContext } | { ok: false; status: number; code: string; message: string } {
  if (!caller || !caller.name?.trim()) {
    return { ok: false, status: 401, code: "unauthorized", message: "not logged in" };
  }
  // Never allow external/guest or remote-device callers to pivot across a peer link,
  // unless they present a verified owner passkey session (role='owner').
  const isOwnerPasskey = Boolean(
    caller.ownerSession &&
      caller.access === "owner" &&
      !caller.devicePrincipal &&
      caller.tier === Tier.Admin &&
      caller.kind === Kind.Human,
  );
  if (
    caller.devicePrincipal ||
    caller.access === "guest" ||
    (caller.locality === Locality.External && !isOwnerPasskey)
  ) {
    return {
      ok: false,
      status: 403,
      code: "forbidden",
      message: "external guest callers cannot access remote peer sessions",
    };
  }
  // Non-local-operator callers carrying explicit token scopes must possess the matching session scope.
  if (!isLocalOperatorCaller(caller) && Array.isArray(caller.scopes)) {
    const requiredScope =
      operation === "session.read"
        ? "agent:read"
        : operation === "session.hitl"
          ? "agent:configure"
          : AGENT_ATTACH_SCOPE;
    if (
      !principalHasScope(caller, requiredScope) &&
      !principalHasScope(caller, AGENT_ATTACH_SCOPE)
    ) {
      return {
        ok: false,
        status: 403,
        code: "forbidden",
        message: `${requiredScope} scope required for remote session access`,
      };
    }
  }
  // Owner-only link MVP: strictly restrict origin remote session access to the origin operator.
  const isOriginOwner =
    isLocalOperatorCaller(caller) ||
    (caller.tier === Tier.Admin && caller.kind === Kind.Human);
  if (!isOriginOwner) {
    return {
      ok: false,
      status: 403,
      code: "forbidden",
      message: "origin operator authority required to access remote peer sessions",
    };
  }

  const baseName = stripNodeSuffix(caller.name);
  const peerCaller: PeerCallerContext = {
    name: baseName,
    node: localNodeName,
    kind: caller.kind === Kind.Agent ? "agent" : "human",
    tier: caller.tier === Tier.Admin ? "admin" : "agent",
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    ...(caller.sessionId ? { originSessionId: caller.sessionId } : {}),
  };
  return { ok: true, peerCaller };
}

/**
 * Materialize the non-admin, strictly peer-bound delegated caller identity on the home node.
 * Guaranteed properties:
 * - `isLocalOperatorCaller(identity) === false`
 * - `tier === Tier.Agent` (NEVER upgraded to `Tier.Admin`)
 * - `locality === Locality.Trusted`, `access === "peer"`
 * - `name === "<caller>@<authenticatedPeerNode>"` (bound to the authenticated WS peer)
 */
export function buildDelegatedPeerCaller(
  peerNode: string,
  caller: PeerCallerContext,
  linkNamespace?: string,
  linkMode?: PeerLinkMode,
): GatewayCallerIdentity {
  const baseName = stripNodeSuffix(caller.name);
  const qualifiedName = formatQualifiedRemoteName(baseName, peerNode);
  const namespace = linkNamespace?.trim() || peerNode;
  const safeBase = baseName.replace(/[^A-Za-z0-9._-]/g, "_").slice(0, 64) || "caller";
  const safeSession = (caller.originSessionId?.trim() || safeBase)
    .replace(/[^A-Za-z0-9._:-]/g, "_")
    .slice(0, 96);
  const principalId = `peer:${namespace}:${safeBase}`;
  const sessionId = `peer:${namespace}:${safeSession}`;
  return {
    id: principalId,
    name: qualifiedName,
    project: "default",
    kind: caller.kind === "agent" ? Kind.Agent : Kind.Human,
    locality: Locality.Trusted,
    access: "peer",
    ...(linkMode ? { peerLinkMode: linkMode } : {}),
    principalId,
    tier: Tier.Agent,
    credentialFacet: "remote-mcp",
    sessionId,
    runtimeId: sessionId,
    scopes: [],
  };
}

/**
 * Resolve whether a session lookup targets a remote agent projected from a linked peer.
 * Returns:
 * - `{ target }` when matched cleanly to a remote agent,
 * - `{ notFound }` when an explicit foreign `node` or `name@node` was requested but no matching
 *   remote agent exists (caller MUST NOT fall through to local dispatch!),
 * - `null` when no explicit remote address was given and the target is not a projected remote agent.
 */
export async function resolveRemoteSessionTarget(
  db: Client,
  lookup: RemoteSessionLookup,
): Promise<{ target: RemoteSessionTarget } | { notFound: string } | null> {
  let explicitNode: string | undefined;
  if (lookup.node !== undefined) {
    if (typeof lookup.node !== "string") {
      return { notFound: `invalid remote node: ${String(lookup.node)}` };
    }
    const raw = lookup.node.trim().toLowerCase();
    if (!raw || !isValidNodeName(raw)) {
      return { notFound: `invalid remote node: ${lookup.node}` };
    }
    explicitNode = raw;
  }

  const qualifiedFromName = lookup.name ? parseQualifiedRemoteAddress(lookup.name) : null;
  if (qualifiedFromName && explicitNode && explicitNode !== qualifiedFromName.node) {
    return { notFound: "remote node mismatch" };
  }
  const targetNode = explicitNode ?? qualifiedFromName?.node;
  // Require explicit peer node: node-less lookups NEVER query peer_remote_agents.
  if (!targetNode) {
    return null;
  }

  let remote: ProjectedRemoteAgentRow | undefined;

  if (qualifiedFromName) {
    remote = await findProjectedRemoteAgent(db, lookup.name!, targetNode);
    if (!remote) return { notFound: `remote agent not found: ${lookup.name}` };
  }

  if (!remote && lookup.agentId) {
    const byAgent = await findProjectedRemoteAgent(db, lookup.agentId, targetNode);
    if (byAgent && byAgent.node === targetNode) {
      remote = byAgent;
    }
  }

  if (!remote && lookup.sessionId) {
    const bySession = await findProjectedRemoteAgentBySession(db, lookup.sessionId, targetNode);
    if (bySession) {
      remote = bySession;
    }
  }

  if (!remote && explicitNode && lookup.name) {
    const qualified = `${lookup.name}@${explicitNode}`;
    remote = await findProjectedRemoteAgent(db, qualified, targetNode);
  }

  if (!remote) {
    return { notFound: `remote agent not found on node ${targetNode}` };
  }

  if (remote.node !== targetNode) {
    return { notFound: `agent is not hosted on node ${targetNode}` };
  }
  if (lookup.agentId && remote.agentId !== lookup.agentId) {
    return { notFound: "remote agentId mismatch" };
  }
  const boundSessionId = lookup.sessionId?.trim() || remote.sessionId || remote.runtimeId;
  if (!boundSessionId) {
    return { notFound: `remote agent ${remote.qualifiedName} has no active session` };
  }
  if (
    lookup.sessionId &&
    (remote.sessionId || remote.runtimeId) &&
    lookup.sessionId !== remote.sessionId &&
    lookup.sessionId !== remote.runtimeId
  ) {
    return { notFound: "remote sessionId mismatch" };
  }
  const boundRuntimeId = remote.runtimeId ?? boundSessionId;
  if (lookup.runtimeId && lookup.runtimeId !== boundRuntimeId) {
    return { notFound: "remote runtimeId mismatch" };
  }

  return {
    target: {
      node: remote.node,
      agentId: remote.agentId,
      sessionId: boundSessionId,
      runtimeId: boundRuntimeId,
      remoteName: remote.remoteName,
      qualifiedName: remote.qualifiedName,
    },
  };
}

/**
 * Register the allowlisted home-node session proxy RPC and stream handlers on a `PeerLinkManager`.
 * Every call MUST:
 * 1. Carry a valid `caller` whose `node` matches the authenticated `peerNode` (never upgraded to `local-operator`),
 * 2. Pass authoritative home-side grant verification for `(peerNode, agentId, operation, linkGeneration)`,
 * 3. Pin and verify exact `(agentId, sessionId, runtimeId)` against home canonical runtime state.
 * Permission prompts (`session.hitl`) are owner-only (denied `403` on `"talk"` links) and never pre-approved.
 */
export function registerPeerSessionHandlers(
  manager: PeerLinkManager,
  home: PeerSessionHomeDeps,
): void {
  const origin = home.localOrigin ?? "http://127.0.0.1";
  const activeStreams = new Set<{
    peerNode: string;
    linkGeneration: number;
    agentId: string;
    operation: PeerAgentCapability;
    close: (reason: string) => void;
  }>();

  manager.onLinkRenamed(({ fromLabel, toLabel }) => {
    for (const entry of activeStreams) {
      if (entry.peerNode === fromLabel) {
        entry.peerNode = toLabel;
      }
    }
  });

  manager.onLinkModeChanged(async ({ node, mode }) => {
    if (mode !== "talk") return;
    const db = await Promise.resolve(home.db());
    for (const entry of [...activeStreams]) {
      if (entry.peerNode !== node) continue;
      const stillAllowed = await isPeerAuthorizedForAgent(db, {
        peerNode: entry.peerNode,
        agentId: entry.agentId,
        capability: entry.operation,
        expectedGeneration: entry.linkGeneration,
      }).catch(() => false);
      if (!stillAllowed) {
        activeStreams.delete(entry);
        entry.close("link_mode_downgraded");
      }
    }
  });

  manager.onGrantChanged(async ({ node, subjectKind, subjectId }) => {
    if (subjectKind !== "agent") return;
    const db = await Promise.resolve(home.db());
    for (const entry of [...activeStreams]) {
      if (entry.peerNode !== node || entry.agentId !== subjectId) continue;
      const stillAllowed = await isPeerAuthorizedForAgent(db, {
        peerNode: entry.peerNode,
        agentId: entry.agentId,
        capability: entry.operation,
        expectedGeneration: entry.linkGeneration,
      }).catch(() => false);
      if (!stillAllowed) {
        activeStreams.delete(entry);
        entry.close("grant_revoked");
      }
    }
  });

  const authorizeHomeCall = async (
    rawParams: unknown,
    label: string,
    operation: PeerAgentCapability,
    ctx: PeerLinkRequestContext,
  ): Promise<{ p: Record<string, unknown>; auth: PeerHomeAuthorizedContext }> => {
    const p = asRecord(rawParams, label);
    const parsedCaller = peerCallerContextSchema.safeParse(p.caller);
    if (!parsedCaller.success) {
      throw new PeerLinkError(
        "unauthorized",
        `${label} requires a verified delegated caller context`,
        401,
      );
    }
    const expectedWireNode = ctx.wireNodeName ?? ctx.peerNode;
    if (parsedCaller.data.node !== expectedWireNode) {
      throw new PeerLinkError(
        "forbidden_caller",
        `caller node ${parsedCaller.data.node} does not match authenticated peer ${expectedWireNode}`,
        403,
      );
    }

    const agentId = requireString(p.agentId, "agentId");
    const sessionId =
      typeof p.sessionId === "string" && p.sessionId.trim()
        ? p.sessionId.trim()
        : requireString(p.expectedSessionId, "sessionId");
    if (
      typeof p.expectedSessionId === "string" &&
      p.expectedSessionId.trim() &&
      p.expectedSessionId.trim() !== sessionId
    ) {
      throw new PeerLinkError("binding_mismatch", "expectedSessionId does not match sessionId", 400);
    }
    const requestedRuntimeId =
      typeof p.runtimeId === "string" && p.runtimeId.trim() ? p.runtimeId.trim() : undefined;

    const db = await Promise.resolve(home.db());
    const allowed = await isPeerAuthorizedForAgent(db, {
      peerNode: ctx.peerNode,
      agentId,
      capability: operation,
      expectedGeneration: ctx.linkGeneration,
    });
    if (!allowed) {
      const message =
        operation === "session.hitl"
          ? `permission prompts for ${agentId} are restricted to its owner`
          : operation === "session.read"
            ? `opening chat history and state for ${agentId} is restricted to owner links`
            : operation === "session.prompt"
              ? `sending prompts directly to ${agentId}'s session is restricted to owner links; send a message instead`
              : operation === "session.interrupt"
                ? `stopping a turn for ${agentId} is restricted to owner links`
                : operation === "session.switchMode"
                  ? `changing the mode or model for ${agentId} is restricted to owner links`
                  : operation === "session.control"
                    ? `controlling ${agentId}'s session is restricted to owner links`
                    : operation === "session.terminal"
                      ? `opening a terminal for ${agentId} is restricted to owner links`
                      : operation === "agent.lifecycle"
                        ? "managing agents on this computer is restricted to owner links"
                        : `access to ${agentId} is restricted to owner links`;
      throw new PeerLinkError("forbidden", message, 403);
    }

    const homeTarget = await canonicalAgentSessionTarget(db, {
      agentId,
      sessionId,
      exact: true,
    });
    if (!homeTarget?.sessionId || homeTarget.owner.agentId !== agentId || homeTarget.sessionId !== sessionId) {
      throw new PeerLinkError(
        "not_found",
        `exact home agent session not found: ${agentId}/${sessionId}`,
        404,
      );
    }
    // Require observed runtime witness from runtime_descriptors; NEVER synthesize from sessionId!
    const authoritativeRuntimeId = await canonicalSessionRuntimeId(db, agentId, sessionId).catch(
      () => undefined,
    );
    if (!authoritativeRuntimeId) {
      throw new PeerLinkError(
        "runtime_unavailable",
        `observed home runtime evidence unavailable for ${agentId}/${sessionId}`,
        409,
      );
    }
    if (requestedRuntimeId && requestedRuntimeId !== authoritativeRuntimeId) {
      throw new PeerLinkError(
        "runtime_mismatch",
        `requested runtimeId ${requestedRuntimeId} does not match active home runtime ${authoritativeRuntimeId}`,
        409,
      );
    }

    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved" || !link.linkId) {
      throw new PeerLinkError("forbidden", "peer link is not approved or no longer active", 403);
    }
    const delegated = buildDelegatedPeerCaller(ctx.peerNode, parsedCaller.data, link.linkId, ctx.linkMode);
    return {
      p,
      auth: {
        peerNode: ctx.peerNode,
        linkGeneration: ctx.linkGeneration,
        linkMode: ctx.linkMode,
        operation,
        caller: delegated,
        target: {
          agentId,
          sessionId,
          runtimeId: authoritativeRuntimeId,
        },
      },
    };
  };

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.history, async (rawParams, ctx) => {
    const { p, auth } = await authorizeHomeCall(rawParams, "session.history", "session.read", ctx);
    const url = new URL(`/api/v1/agent-sessions/${encodeURIComponent(auth.target.sessionId)}/history`, origin);
    url.searchParams.set("agentId", auth.target.agentId);
    url.searchParams.set("expectedSessionId", auth.target.sessionId);
    if (typeof p.cursor === "string" && p.cursor) url.searchParams.set("cursor", p.cursor);
    if (typeof p.direction === "string" && p.direction) url.searchParams.set("direction", p.direction);
    if (typeof p.limit === "string" && p.limit) url.searchParams.set("limit", p.limit);
    const res = await home.apiV1(new Request(url, { method: "GET" }), auth);
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.recording, async (rawParams, ctx) => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError(
        "forbidden",
        "raw terminal recordings are restricted to owner links",
        403,
      );
    }
    const { auth } = await authorizeHomeCall(rawParams, "session.recording", "session.read", ctx);
    const url = new URL(`/api/v1/agent-sessions/${encodeURIComponent(auth.target.sessionId)}/recording`, origin);
    url.searchParams.set("agentId", auth.target.agentId);
    url.searchParams.set("expectedSessionId", auth.target.sessionId);
    const res = await home.apiV1(new Request(url, { method: "GET" }), auth);
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.facts, async (rawParams, ctx) => {
    const raw = asRecord(rawParams, "session.facts");
    const action = requireString(raw.action, "action");
    if (action !== "config" && action !== "models" && action !== "acp") {
      throw new PeerLinkError("invalid_action", `unsupported session facts action: ${action}`, 400);
    }
    // Mutating ACP calls require prompt-level authority; config/models/read-only ACP need session.read.
    const operation: PeerAgentCapability =
      action === "acp" ? "session.prompt" : "session.read";
    const { p, auth } = await authorizeHomeCall(rawParams, "session.facts", operation, ctx);
    const url = new URL(`/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/${action}`, origin);
    url.searchParams.set("agentId", auth.target.agentId);
    url.searchParams.set("expectedSessionId", auth.target.sessionId);
    const req = action === "acp"
      ? new Request(url, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(p.body ?? {}),
        })
      : new Request(url, { method: "GET" });
    const res = await home.apiV1(req, auth);
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.prompt, async (rawParams, ctx) => {
    const { p, auth } = await authorizeHomeCall(rawParams, "session.prompt", "session.prompt", ctx);
    const text = requireString(p.text, "text");
    const senderName = stripNodeSuffix(auth.caller.name);
    manager.recordLastPrompter(auth.target.agentId, auth.target.sessionId, {
      peerNode: auth.peerNode,
      callerName: senderName,
      callerQualified: auth.caller.name,
      at: Date.now(),
    });
    const payload = {
      ...(typeof p.name === "string" && p.name ? { name: p.name } : {}),
      agentId: auth.target.agentId,
      expectedSessionId: auth.target.sessionId,
      expectedRuntimeId: auth.target.runtimeId,
      sender: {
        name: senderName,
        node: auth.peerNode,
        qualifiedName: auth.caller.name,
      },
      ...(typeof p.clientMessageId === "string" && p.clientMessageId
        ? { clientMessageId: p.clientMessageId }
        : {}),
      text,
    };
    const res = await home.prompt(
      new Request(new URL("/api/conversation/prompt", origin), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-sender": auth.caller.name,
        },
        body: JSON.stringify(payload),
      }),
      auth,
    );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.interrupt, async (rawParams, ctx) => {
    const { p, auth } = await authorizeHomeCall(rawParams, "session.interrupt", "session.interrupt", ctx);
    const payload = {
      ...(typeof p.name === "string" && p.name ? { name: p.name } : {}),
      agentId: auth.target.agentId,
      expectedSessionId: auth.target.sessionId,
      expectedRuntimeId: auth.target.runtimeId,
      ...(typeof p.clientMessageId === "string" && p.clientMessageId
        ? { clientMessageId: p.clientMessageId }
        : {}),
    };
    const res = await home.interrupt(
      new Request(new URL("/api/conversation/interrupt", origin), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(payload),
      }),
      auth,
    );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.acpRequestsList, async (rawParams, ctx) => {
    const { auth } = await authorizeHomeCall(
      rawParams,
      "session.acpRequests.list",
      "session.hitl",
      ctx,
    );
    const url = new URL(`/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/acp-requests`, origin);
    url.searchParams.set("agentId", auth.target.agentId);
    const res = await home.apiV1(new Request(url, { method: "GET" }), auth);
    const serialized = await serializeJsonResponse(res);
    const promptedBy = manager.getLastPrompter(auth.target.agentId, auth.target.sessionId);
    if (promptedBy && serialized.status >= 200 && serialized.status < 300) {
      serialized.body = annotateAcpRequestsWithPrompter(serialized.body, promptedBy);
    }
    return serialized;
  });

  // Strictly read-only sanitized HITL status ("waiting_on_owner" / "idle") for Talk peers.
  // Uses a dedicated bound home reader over `hookDecisions.list()` so raw `/acp-requests` stays
  // Owner-only (`session.hitl`) and failures report 503 unavailable instead of false idle.
  // Exposes NO tool arguments, NO request IDs, and NO approve/deny capability.
  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.hitlStatus, async (rawParams, ctx) => {
    const { auth } = await authorizeHomeCall(
      rawParams,
      "session.hitlStatus",
      "session.read",
      ctx,
    );
    const client = home.hookDecisions?.();
    if (!client) {
      throw new PeerLinkError(
        "hitl_status_unavailable",
        "hook decisions service is unavailable on home node",
        503,
      );
    }
    let listed: Array<Record<string, unknown>>;
    try {
      const raw = await client.list(auth.target.sessionId);
      if (!Array.isArray(raw)) {
        throw new Error("hook decisions returned non-array list");
      }
      listed = raw as Array<Record<string, unknown>>;
    } catch (error) {
      throw new PeerLinkError(
        "hitl_status_unavailable",
        error instanceof Error ? error.message : "failed to query home hook decisions",
        503,
      );
    }
    const pendingCount = listed.filter((item) => {
      if (!item || typeof item !== "object") return false;
      const rec = item as Record<string, unknown>;
      if (rec.sessionId !== auth.target.sessionId) return false;
      if (rec.runtimeId !== auth.target.runtimeId) return false;
      if (rec.agentId !== undefined && rec.agentId !== auth.target.agentId) return false;
      return true;
    }).length;
    const summary: PeerHitlStatusSummary = {
      state: pendingCount > 0 ? "waiting_on_owner" : "idle",
      ownerName: manager.localOwnerName,
      pendingCount,
      updatedAt: Date.now(),
    };
    return {
      status: 200,
      body: summary,
      headers: {
        "x-nexus-agent-id": auth.target.agentId,
        "x-nexus-session-id": auth.target.sessionId,
        "x-nexus-runtime-id": auth.target.runtimeId,
      },
    };
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.acpRequestsRespond, async (rawParams, ctx) => {
    const { p, auth } = await authorizeHomeCall(
      rawParams,
      "session.acpRequests.respond",
      "session.hitl",
      ctx,
    );
    const requestId = requireString(p.requestId, "requestId");
    const bodyRecord = asRecord(p.body, "session.acpRequests.respond.body");
    if (
      typeof bodyRecord.runtimeId === "string" &&
      bodyRecord.runtimeId !== auth.target.runtimeId
    ) {
      throw new PeerLinkError(
        "runtime_mismatch",
        "permission response runtimeId does not match bound home runtime",
        409,
      );
    }
    const url = new URL(
      `/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/acp-requests/${encodeURIComponent(requestId)}/respond`,
      origin,
    );
    url.searchParams.set("agentId", auth.target.agentId);
    const res = await home.apiV1(
      new Request(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ...bodyRecord, runtimeId: auth.target.runtimeId }),
      }),
      auth,
    );
    return serializeJsonResponse(res);
  });

  manager.registerStreamHandler(
    PEER_SESSION_STREAM_KINDS.events,
    async (rawParams, { streamId, emitter, signal, peerNode, wireNodeName, linkGeneration, linkMode }) => {
      let authorized: { p: Record<string, unknown>; auth: PeerHomeAuthorizedContext };
      try {
        authorized = await authorizeHomeCall(rawParams, "session.events", "session.read", {
          peerNode,
          wireNodeName,
          linkGeneration,
          linkMode,
        });
      } catch (error) {
        const peerErr = error instanceof PeerLinkError ? error : undefined;
        emitter.send({
          kind: "error",
          status: peerErr?.status ?? 500,
          body: { error: { code: peerErr?.code ?? "peer_error", message: peerErr?.message ?? "unauthorized" } },
        });
        emitter.close("unauthorized");
        return;
      }
      const { p, auth } = authorized;
      const requestedView =
        typeof p.view === "string" && p.view.trim() ? p.view.trim() : "agui";
      if (linkMode === "talk" && !TALK_ALLOWED_EVENT_VIEWS.has(requestedView)) {
        emitter.send({
          kind: "error",
          status: 403,
          body: {
            error: {
              code: "forbidden",
              message: "raw terminal stream is restricted to owner links",
            },
          },
          headers: {},
        });
        emitter.close("forbidden");
        return;
      }
      const streamAbort = new AbortController();
      const onParentAbort = () => streamAbort.abort();
      if (signal.aborted) {
        streamAbort.abort();
      } else {
        signal.addEventListener("abort", onParentAbort, { once: true });
      }
      let activeReader: ReadableStreamDefaultReader<Uint8Array> | undefined;
      const presenceKey = `${peerNode}:${auth.target.agentId}:${auth.target.sessionId}:${streamId}`;
      manager.registerActiveSessionPresence(presenceKey, {
        peerNode,
        callerName: stripNodeSuffix(auth.caller.name),
        callerQualified: auth.caller.name,
        agentId: auth.target.agentId,
        sessionId: auth.target.sessionId,
        since: Date.now(),
      });
      const lease = {
        peerNode,
        linkGeneration,
        agentId: auth.target.agentId,
        operation: "session.read" as const,
        close: (reason: string) => {
          manager.unregisterActiveSessionPresence(presenceKey);
          streamAbort.abort();
          void activeReader?.cancel().catch(() => undefined);
          emitter.close(reason);
        },
      };
      activeStreams.add(lease);

      const url = new URL(
        `/api/v1/agent-sessions/${encodeURIComponent(auth.target.sessionId)}/events`,
        origin,
      );
      url.searchParams.set("agentId", auth.target.agentId);
      url.searchParams.set("expectedSessionId", auth.target.sessionId);
      if (typeof p.after === "string" && p.after) url.searchParams.set("after", p.after);
      if (typeof p.replay === "string" && p.replay) url.searchParams.set("replay", p.replay);
      if (typeof p.view === "string" && p.view) url.searchParams.set("view", p.view);

      try {
        const res = await home.apiV1(new Request(url, { method: "GET", signal: streamAbort.signal }), auth);
        if (streamAbort.signal.aborted) {
          await res.body?.cancel().catch(() => undefined);
          return;
        }
        // Report strictly observed home binding headers; never synthesize unverified target claims.
        const headers = extractBindingHeaders(res.headers);
        if (!res.ok || !res.body) {
          const body = await readBodySafe(res);
          emitter.send({ kind: "error", status: res.status, body, headers });
          emitter.close("remote_session_error");
          return;
        }
        emitter.send({ kind: "headers", status: res.status, headers });

        const reader = res.body.getReader();
        activeReader = reader;
        const decoder = new TextDecoder();
        const onAbort = () => {
          void reader.cancel().catch(() => undefined);
        };
        streamAbort.signal.addEventListener("abort", onAbort, { once: true });
        try {
          while (!streamAbort.signal.aborted) {
            const { done, value } = await reader.read();
            if (done || streamAbort.signal.aborted) break;
            if (!value || value.byteLength === 0) continue;
            const text = decoder.decode(value, { stream: true });
            if (text) emitter.send({ kind: "chunk", text });
          }
          const tail = decoder.decode();
          if (tail && !streamAbort.signal.aborted) emitter.send({ kind: "chunk", text: tail });
        } finally {
          streamAbort.signal.removeEventListener("abort", onAbort);
          await reader.cancel().catch(() => undefined);
        }
      } finally {
        activeStreams.delete(lease);
        manager.unregisterActiveSessionPresence(presenceKey);
        signal.removeEventListener("abort", onParentAbort);
        emitter.close(streamAbort.signal.aborted ? "grant_revoked" : "stream_end");
      }
    },
  );

  manager.registerStreamHandler(
    PEER_SESSION_STREAM_KINDS.acpRequests,
    async (rawParams, { emitter, signal, peerNode, wireNodeName, linkGeneration, linkMode }) => {
      let authorized: { p: Record<string, unknown>; auth: PeerHomeAuthorizedContext };
      try {
        authorized = await authorizeHomeCall(rawParams, "session.acpRequests", "session.hitl", {
          peerNode,
          wireNodeName,
          linkGeneration,
          linkMode,
        });
      } catch (error) {
        const peerErr = error instanceof PeerLinkError ? error : undefined;
        emitter.close(peerErr?.code ?? "forbidden");
        return;
      }
      const { auth } = authorized;
      const client = home.hookDecisions?.();
      if (!client) {
        emitter.close("hook_decisions_unavailable");
        return;
      }
      const matchesBoundRuntime = (item: unknown): boolean => {
        if (!item || typeof item !== "object") return false;
        const rec = item as Record<string, unknown>;
        if (rec.sessionId !== undefined && rec.sessionId !== auth.target.sessionId) return false;
        if (rec.runtimeId !== undefined && rec.runtimeId !== auth.target.runtimeId) return false;
        if (rec.agentId !== undefined && rec.agentId !== auth.target.agentId) return false;
        return true;
      };
      const unsubscribe = client.subscribe(
        auth.target.sessionId,
        {
          onSnapshot: (frame) => {
            if (!frame || typeof frame !== "object") return;
            const rec = frame as Record<string, unknown>;
            const rawItems = Array.isArray(rec.items) ? rec.items : [];
            const promptedBy = manager.getLastPrompter(auth.target.agentId, auth.target.sessionId);
            const filtered = rawItems
              .filter(matchesBoundRuntime)
              .map((item) => {
                const sanitized = sanitizeHookRequestItem(item as Record<string, unknown>);
                return promptedBy ? { ...sanitized, promptedBy } : sanitized;
              });
            emitter.send({
              kind: "frame",
              frame: {
                ...rec,
                sessionId: auth.target.sessionId,
                runtimeId: auth.target.runtimeId,
                agentId: auth.target.agentId,
                items: filtered,
              },
            });
          },
          onOpen: (frame) => {
            if (!frame || typeof frame !== "object") return;
            const rec = frame as Record<string, unknown>;
            const candidate = rec.item ?? rec;
            if (!matchesBoundRuntime(candidate)) return;
            const promptedBy = manager.getLastPrompter(auth.target.agentId, auth.target.sessionId);
            emitter.send({
              kind: "frame",
              frame: promptedBy ? { ...rec, promptedBy } : frame,
            });
          },
          onSettled: (frame) => {
            if (!frame || typeof frame !== "object") return;
            const rec = frame as Record<string, unknown>;
            if (rec.sessionId !== undefined && rec.sessionId !== auth.target.sessionId) return;
            if (rec.runtimeId !== undefined && rec.runtimeId !== auth.target.runtimeId) return;
            emitter.send({ kind: "frame", frame });
          },
          onUnavailable: (frame) => emitter.send({ kind: "frame", frame }),
        },
        { agentId: auth.target.agentId, runtimeId: auth.target.runtimeId },
      );
      const lease = {
        peerNode,
        linkGeneration,
        agentId: auth.target.agentId,
        operation: "session.hitl" as const,
        close: (reason: string) => {
          unsubscribe();
          emitter.close(reason);
        },
      };
      activeStreams.add(lease);
      signal.addEventListener(
        "abort",
        () => {
          activeStreams.delete(lease);
          unsubscribe();
        },
        { once: true },
      );
    },
  );

  // ── T-1084 Owner-only peer RPCs (switchMode, steer, compact, lifecycle, spawn/delete, cred sync) ──

  const authorizeOwnerNodeCall = async (
    rawParams: unknown,
    label: string,
    operation: PeerAgentCapability,
    ctx: PeerLinkRequestContext,
  ): Promise<{ p: Record<string, unknown>; db: Client; auth: PeerHomeAuthorizedContext }> => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError(
        "forbidden",
        `${label} is restricted to owner links`,
        403,
      );
    }
    const p = asRecord(rawParams, label);
    const parsedCaller = peerCallerContextSchema.safeParse(p.caller);
    if (!parsedCaller.success) {
      throw new PeerLinkError(
        "unauthorized",
        `${label} requires a verified delegated caller context`,
        401,
      );
    }
    const expectedWireNode = ctx.wireNodeName ?? ctx.peerNode;
    if (parsedCaller.data.node !== expectedWireNode) {
      throw new PeerLinkError(
        "forbidden_caller",
        `caller node ${parsedCaller.data.node} does not match authenticated peer ${expectedWireNode}`,
        403,
      );
    }
    const db = await Promise.resolve(home.db());
    const link = await getPeerLink(db, ctx.peerNode);
    if (!link || link.generation !== ctx.linkGeneration || link.approvalState !== "approved" || !link.linkId || link.mode !== "owner") {
      throw new PeerLinkError("forbidden", "owner peer link is not approved or no longer active", 403);
    }
    const delegated = buildDelegatedPeerCaller(ctx.peerNode, parsedCaller.data, link.linkId, "owner");
    const agentId = typeof p.agentId === "string" ? p.agentId.trim() : "";
    const sessionId = typeof p.sessionId === "string" ? p.sessionId.trim() : "";
    const runtimeId = typeof p.runtimeId === "string" ? p.runtimeId.trim() : sessionId;
    return {
      p,
      db,
      auth: {
        peerNode: ctx.peerNode,
        linkGeneration: ctx.linkGeneration,
        linkMode: "owner",
        operation,
        caller: delegated,
        target: { agentId, sessionId, runtimeId },
      },
    };
  };

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.switchMode, async (rawParams, ctx) => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError("forbidden", "mode switch is restricted to owner links", 403);
    }
    const { p, auth } = await authorizeHomeCall(rawParams, "session.switchMode", "session.switchMode", ctx);
    const mode = requireString(p.mode, "mode");
    const url = new URL(`/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/switch-mode`, origin);
    const res = await home.apiV1(
      new Request(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ mode, agentId: auth.target.agentId }),
      }),
      auth,
    );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.steer, async (rawParams, ctx) => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError("forbidden", "steer is restricted to owner links", 403);
    }
    const { p, auth } = await authorizeHomeCall(rawParams, "session.steer", "session.control", ctx);
    const text = requireString(p.text, "text");
    const payload = {
      ...(typeof p.name === "string" && p.name ? { name: p.name } : {}),
      agentId: auth.target.agentId,
      expectedSessionId: auth.target.sessionId,
      ...(typeof p.clientMessageId === "string" && p.clientMessageId
        ? { clientMessageId: p.clientMessageId }
        : {}),
      text,
    };
    const req = new Request(new URL("/api/conversation/steer", origin), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-sender": auth.caller.name,
      },
      body: JSON.stringify(payload),
    });
    const res = home.steer
      ? await home.steer(req, auth)
      : await home.apiV1(
          new Request(new URL(`/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/steer`, origin), {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(payload),
          }),
          auth,
        );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.compact, async (rawParams, ctx) => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError("forbidden", "compact is restricted to owner links", 403);
    }
    const { p, auth } = await authorizeHomeCall(rawParams, "session.compact", "session.control", ctx);
    const payload = {
      ...(typeof p.name === "string" && p.name ? { name: p.name } : {}),
      agentId: auth.target.agentId,
      expectedSessionId: auth.target.sessionId,
      ...(typeof p.clientMessageId === "string" && p.clientMessageId
        ? { clientMessageId: p.clientMessageId }
        : {}),
    };
    const req = new Request(new URL("/api/conversation/compact", origin), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
    });
    const res = home.compact
      ? await home.compact(req, auth)
      : await home.apiV1(
          new Request(new URL(`/api/v1/sessions/${encodeURIComponent(auth.target.sessionId)}/compact`, origin), {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(payload),
          }),
          auth,
        );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.agentLifecycleSubmit, async (rawParams, ctx) => {
    const { p, auth } = await authorizeOwnerNodeCall(rawParams, "agent.lifecycle.submit", "agent.lifecycle", ctx);
    const agentId = requireString(p.agentId, "agentId");
    const sessionId = requireString(p.sessionId, "sessionId");
    const action = requireString(p.action, "action");
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (typeof p.idempotencyKey === "string" && p.idempotencyKey.trim()) {
      headers["idempotency-key"] = p.idempotencyKey.trim();
    }
    const url = new URL(`/api/v1/agents/${encodeURIComponent(agentId)}/lifecycle`, origin);
    const res = await home.apiV1(
      new Request(url, {
        method: "POST",
        headers,
        body: JSON.stringify({ sessionId, action }),
      }),
      { ...auth, target: { agentId, sessionId, runtimeId: sessionId } },
    );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.agentLifecycleStatus, async (rawParams, ctx) => {
    const { p, auth } = await authorizeOwnerNodeCall(rawParams, "agent.lifecycle.status", "agent.lifecycle", ctx);
    const agentId = requireString(p.agentId, "agentId");
    const commandId = requireString(p.commandId, "commandId");
    const sessionId = requireString(p.sessionId, "sessionId");
    const url = new URL(
      `/api/v1/agents/${encodeURIComponent(agentId)}/lifecycle/${encodeURIComponent(commandId)}`,
      origin,
    );
    url.searchParams.set("sessionId", sessionId);
    const res = await home.apiV1(new Request(url, { method: "GET" }), {
      ...auth,
      target: { agentId, sessionId, runtimeId: sessionId },
    });
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.agentSpawn, async (rawParams, ctx) => {
    const { p, auth } = await authorizeOwnerNodeCall(rawParams, "agent.spawn", "agent.lifecycle", ctx);
    const body = p.body && typeof p.body === "object" ? { ...(p.body as Record<string, unknown>) } : {};
    delete body.node;
    const res = await home.apiV1(
      new Request(new URL("/api/v1/agents", origin), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      }),
      auth,
    );
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.agentDelete, async (rawParams, ctx) => {
    const { p, auth } = await authorizeOwnerNodeCall(rawParams, "agent.delete", "agent.lifecycle", ctx);
    const agentId = requireString(p.agentId, "agentId");
    const url = new URL(`/api/v1/agents/${encodeURIComponent(agentId)}`, origin);
    if (p.kill === true) url.searchParams.set("kill", "1");
    if (p.evict === true) url.searchParams.set("evict", "1");
    if (p.delete === true) url.searchParams.set("delete", "1");
    const res = await home.apiV1(new Request(url, { method: "DELETE" }), {
      ...auth,
      target: { agentId, sessionId: "", runtimeId: "" },
    });
    return serializeJsonResponse(res);
  });

  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.ownerCredentialsSync, async (rawParams, ctx) => {
    const { p, db } = await authorizeOwnerNodeCall(rawParams, "owner.credentials.sync", "agent.lifecycle", ctx);
    const incoming = Array.isArray(p.records) ? p.records : [];
    const merged = await mergeReplicatedOwnerDevices(db, incoming, {
      deviceSessionHub: home.deviceSessionHub ?? sharedDeviceSessionHub,
    });
    const records = await exportOwnerDevicesSnapshot(db);
    return {
      status: 200,
      body: {
        ok: true,
        applied: merged.applied,
        revokedSessions: merged.revokedSessions,
        records,
      },
    };
  });

  // Auto-sync Owner passkey credentials & revocations whenever an Owner Peer Link becomes ready/reconnects.
  manager.onPeerConnected((connectedNode) => {
    if (manager.currentLinkMode(connectedNode) !== "owner") return;
    void Promise.resolve()
      .then(() => home.db())
      .then(async (db) => {
        const deviceSessionHub = home.deviceSessionHub ?? sharedDeviceSessionHub;
        try {
          await syncOwnerCredentialsWithPeer(
            manager,
            connectedNode,
            localOwnerReplicationCaller(manager.localNodeName),
            db,
            { deviceSessionHub },
          );
        } finally {
          await schedulePendingRevocationRetry(manager, db, { deviceSessionHub });
        }
      })
      .catch(() => undefined);
  });

  // ── T-1084 Owner-only interactive remote headed terminal stream ──
  manager.registerStreamHandler(
    PEER_SESSION_STREAM_KINDS.terminal,
    async (rawParams, { emitter, signal, onInput, peerNode, wireNodeName, linkGeneration, linkMode }) => {
      if (linkMode !== "owner") {
        emitter.send({
          t: "error",
          code: "forbidden",
          message: "interactive remote terminal attach is restricted to owner links",
        });
        emitter.close("forbidden");
        return;
      }
      let authorized: { p: Record<string, unknown>; auth: PeerHomeAuthorizedContext };
      try {
        authorized = await authorizeHomeCall(rawParams, "session.terminal", "session.terminal", {
          peerNode,
          wireNodeName,
          linkGeneration,
          linkMode,
        });
      } catch (error) {
        const peerErr = error instanceof PeerLinkError ? error : undefined;
        emitter.send({
          t: "error",
          code: peerErr?.code ?? "forbidden",
          message: peerErr?.message ?? "forbidden",
        });
        emitter.close(peerErr?.code ?? "forbidden");
        return;
      }
      const { auth } = authorized;
      try {
        const termHandle = await connectLocalTerminalSocket(
          auth.target.sessionId,
          {
            onHello: (sid) => {
              emitter.send({ t: "hello", sessionId: sid });
            },
            onOutput: (chunk) => {
              emitter.send({ t: "output", chunk: chunk.toString("base64") });
            },
            onResize: (cols, rows) => {
              emitter.send({ t: "resize", cols, rows });
            },
            onExit: (message) => {
              emitter.send({ t: "exit", ...(message ? { message } : {}) });
              emitter.close(message ?? "terminal_exit");
            },
            onError: (message, code) => {
              emitter.send({ t: "error", code: code ?? "terminal_error", message });
              emitter.close(code ?? "terminal_error");
            },
          },
          { nexusHome: home.nexusHome ?? manager.nexusHome, signal },
        );

        onInput((raw) => {
          if (!raw || typeof raw !== "object") return;
          const msg = raw as Record<string, unknown>;
          if (msg.t === "input") {
            const decoded = decodeStrictBase64(msg.chunk);
            if (!decoded) {
              emitter.send({ t: "error", code: "bad_request", message: "invalid or oversized base64 input chunk" });
              return;
            }
            termHandle.sendInput(decoded);
          } else if (msg.t === "resize") {
            const dims = validateTerminalDimensions(msg.cols, msg.rows);
            if (!dims) {
              emitter.send({ t: "error", code: "bad_request", message: "invalid resize dimensions" });
              return;
            }
            termHandle.sendResize(dims.cols, dims.rows);
          } else if (msg.t === "detach") {
            termHandle.close();
            emitter.close("detached");
          }
        });

        signal.addEventListener(
          "abort",
          () => {
            termHandle.close();
          },
          { once: true },
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        const code = (error as { code?: string })?.code ?? "terminal_unavailable";
        emitter.send({ t: "error", code, message });
        emitter.close(code);
      }
    },
  );

  // ── T-1084 Owner-only remote session push stream (agent.lifecycle, transcript.updated, session.model) ──
  manager.registerStreamHandler(
    PEER_SESSION_STREAM_KINDS.push,
    async (rawParams, { emitter, signal, peerNode, wireNodeName, linkGeneration, linkMode }) => {
      if (linkMode !== "owner") {
        emitter.close("forbidden");
        return;
      }
      let authorized: { p: Record<string, unknown>; auth: PeerHomeAuthorizedContext };
      try {
        authorized = await authorizeHomeCall(rawParams, "session.push", "session.read", {
          peerNode,
          wireNodeName,
          linkGeneration,
          linkMode,
        });
      } catch (error) {
        const peerErr = error instanceof PeerLinkError ? error : undefined;
        emitter.close(peerErr?.code ?? "forbidden");
        return;
      }
      const { auth } = authorized;
      if (signal.aborted) return;
      const bus = home.pushEvents ?? gatewayPushEvents;
      const unsubs = [
        bus.subscribeAgentLifecycle((frame) => {
          if (frame.agentId === auth.target.agentId) {
            emitter.send({ kind: "frame", frame });
          }
        }),
        bus.subscribeTranscriptUpdated((frame) => {
          if (frame.sessionId === auth.target.sessionId) {
            emitter.send({ kind: "frame", frame });
          }
        }),
        bus.subscribeSessionModel((frame) => {
          if (frame.agentId === auth.target.agentId && frame.sessionId === auth.target.sessionId) {
            emitter.send({ kind: "frame", frame });
          }
        }),
      ];
      signal.addEventListener(
        "abort",
        () => {
          for (const unsub of unsubs) unsub();
        },
        { once: true },
      );
    },
  );

  // ── T-1084 Owner-only remote session queue snapshot RPC & live queue stream ──
  manager.registerRpcHandler(PEER_SESSION_RPC_METHODS.queueSnapshot, async (rawParams, ctx) => {
    if (ctx.linkMode !== "owner") {
      throw new PeerLinkError(
        "forbidden",
        "queue operations are restricted to owner links",
        403,
      );
    }
    const { p, auth } = await authorizeHomeCall(rawParams, "session.queue.snapshot", "session.read", ctx);
    if (!home.queue) {
      throw new PeerLinkError("unavailable", "home queue snapshot handler is unavailable", 503);
    }
    const url = new URL("/api/conversation/prompt", origin);
    if (typeof p.name === "string" && p.name.trim()) url.searchParams.set("name", p.name.trim());
    url.searchParams.set("agentId", auth.target.agentId);
    url.searchParams.set("expectedSessionId", auth.target.sessionId);
    if (typeof p.clientMessageId === "string" && p.clientMessageId.trim()) {
      url.searchParams.set("clientMessageId", p.clientMessageId.trim());
    }
    const res = await home.queue(new Request(url, { method: "GET" }), auth);
    return serializeJsonResponse(res);
  });

  manager.registerStreamHandler(
    PEER_SESSION_STREAM_KINDS.queue,
    async (rawParams, { emitter, signal, peerNode, wireNodeName, linkGeneration, linkMode }) => {
      if (linkMode !== "owner") {
        emitter.close("forbidden");
        return;
      }
      let authorized: { p: Record<string, unknown>; auth: PeerHomeAuthorizedContext };
      try {
        authorized = await authorizeHomeCall(rawParams, "session.queue", "session.read", {
          peerNode,
          wireNodeName,
          linkGeneration,
          linkMode,
        });
      } catch (error) {
        const peerErr = error instanceof PeerLinkError ? error : undefined;
        emitter.close(peerErr?.code ?? "forbidden");
        return;
      }
      const { p, auth } = authorized;
      if (signal.aborted) return;
      const hub =
        typeof home.commandQueueHub === "function"
          ? home.commandQueueHub()
          : home.commandQueueHub;
      if (!hub || !home.queue) {
        emitter.close("queue_hub_unavailable");
        return;
      }
      const homeQueue = home.queue;
      const localName =
        typeof p.name === "string" && p.name.trim() ? stripNodeSuffix(p.name.trim()) : undefined;
      const url = new URL("/api/agui/ws", origin);
      url.searchParams.set("agentId", auth.target.agentId);
      url.searchParams.set("expectedSessionId", auth.target.sessionId);
      if (localName) {
        url.searchParams.set("session", localName);
      }
      const unsub = hub.subscribe(
        new Request(url, { method: "GET" }),
        {
          ...(localName ? { name: localName } : {}),
          agentId: auth.target.agentId,
          expectedSessionId: auth.target.sessionId,
        },
        {
          onSnapshot: (snapshot) => emitter.send({ kind: "frame", frame: { t: "queue.snapshot", ...snapshot } }),
          onNativeQueueState: (nativeQueue) => emitter.send({ kind: "frame", frame: { t: "queue.state", ...nativeQueue } }),
          onSendNow: (payload) => emitter.send({ kind: "frame", frame: { t: "queue.send_now", ...payload } }),
          onTransition: (transition) => emitter.send({ kind: "frame", frame: { t: "command.transition", ...transition } }),
          onError: (error, details = {}) =>
            emitter.send({
              kind: "frame",
              frame: {
                t: "queue.err",
                error,
                phase: details.phase ?? "events",
                fatal: details.fatal === true,
              },
            }),
          onRestored: (seq) => emitter.send({ kind: "frame", frame: { t: "queue.restored", seq } }),
        },
        {
          peerAuth: auth,
          queueFetch: (req) => homeQueue(req, auth),
        },
      );
      const lease = {
        peerNode,
        linkGeneration,
        agentId: auth.target.agentId,
        operation: "session.read" as const,
        close: (reason: string) => {
          try { unsub?.(); } catch { /* ignore */ }
          emitter.close(reason);
        },
      };
      activeStreams.add(lease);
      signal.addEventListener(
        "abort",
        () => {
          activeStreams.delete(lease);
          try { unsub?.(); } catch { /* ignore */ }
        },
        { once: true },
      );
    },
  );
}

// ── Client-side Gateway proxy helpers ────────────────────────────────────────

async function rewriteProxiedRecordingBinding(
  res: Response,
  localGatewayUrl?: string,
): Promise<Response> {
  const normalized = localGatewayUrl?.trim().replace(/\/+$/, "");
  if (res.status !== 200 || !normalized) return res;
  const raw = await res.text();
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    if (
      parsed &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      parsed.binding &&
      typeof parsed.binding === "object" &&
      !Array.isArray(parsed.binding)
    ) {
      const binding = parsed.binding as Record<string, unknown>;
      // Preserve the exact 3-key wire binding schema ({gateway, agentId, sessionId})
      // required by egregore_nexus SDK and Lens gateway_recording strict validation.
      parsed.binding = {
        ...binding,
        gateway: normalized,
      };
      const headers = new Headers(res.headers);
      headers.delete("content-length");
      return new Response(JSON.stringify(parsed), { status: res.status, headers });
    }
  } catch {
    // Non-JSON body: pass through untouched.
  }
  return new Response(raw, { status: res.status, headers: new Headers(res.headers) });
}

export async function proxyRemoteSessionHistory(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  query: { cursor?: string | null; direction?: string | null; limit?: string | null },
  localGatewayUrl?: string,
): Promise<Response> {
  const res = await callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.history, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    ...(query.cursor ? { cursor: query.cursor } : {}),
    ...(query.direction ? { direction: query.direction } : {}),
    ...(query.limit ? { limit: query.limit } : {}),
  });
  return rewriteProxiedRecordingBinding(res, localGatewayUrl);
}

export async function proxyRemoteSessionRecording(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  localGatewayUrl?: string,
): Promise<Response> {
  if (manager.currentLinkMode(target.node) === "talk") {
    return jsonResponse(
      { error: { code: "forbidden", message: "raw terminal recordings are restricted to owner links" } },
      403,
    );
  }
  const res = await callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.recording, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
  });
  return rewriteProxiedRecordingBinding(res, localGatewayUrl);
}

export async function proxyRemoteSessionFacts(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  action: "config" | "models" | "acp",
  body?: unknown,
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.facts, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    action,
    ...(action === "acp" ? { body } : {}),
  });
}

export async function proxyRemoteSessionAcpRequestsList(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.acpRequestsList, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
  });
}

export async function proxyRemoteSessionHitlStatus(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.hitlStatus, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
  });
}

export async function proxyRemoteSessionAcpRequestRespond(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  requestId: string,
  cleanBody: Record<string, unknown>,
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.acpRequestsRespond, {
    caller,
    sessionId: target.sessionId,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    requestId,
    body: cleanBody,
  });
}

export async function proxyRemoteSessionPrompt(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  input: { text: string; clientMessageId?: string },
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.prompt, {
    caller,
    name: target.remoteName,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    text: input.text,
    ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
  });
}

export async function proxyRemoteSessionInterrupt(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  input: { clientMessageId?: string },
): Promise<Response> {
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.interrupt, {
    caller,
    name: target.remoteName,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
  });
}

export async function proxyRemoteSessionSwitchMode(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  mode: "headed" | "headless",
): Promise<Response> {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "mode switch is restricted to owner links" } },
      403,
    );
  }
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.switchMode, {
    caller,
    agentId: target.agentId,
    sessionId: target.sessionId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    mode,
  });
}

export async function proxyRemoteSessionSteer(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  input: { text: string; clientMessageId?: string },
): Promise<Response> {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "steer is restricted to owner links" } },
      403,
    );
  }
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.steer, {
    caller,
    name: target.remoteName,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    text: input.text,
    ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
  });
}

export async function proxyRemoteSessionCompact(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  input: { clientMessageId?: string },
): Promise<Response> {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "compact is restricted to owner links" } },
      403,
    );
  }
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.compact, {
    caller,
    name: target.remoteName,
    agentId: target.agentId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
  });
}

export async function proxyRemoteAgentLifecycleSubmit(
  manager: PeerLinkManager,
  node: string,
  caller: PeerCallerContext,
  input: { agentId: string; sessionId: string; action: string; idempotencyKey?: string },
): Promise<Response> {
  if (manager.currentLinkMode(node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "agent lifecycle is restricted to owner links" } },
      403,
    );
  }
  return callProxiedNodeRpc(manager, node, PEER_SESSION_RPC_METHODS.agentLifecycleSubmit, {
    caller,
    ...input,
  });
}

export async function proxyRemoteAgentLifecycleStatus(
  manager: PeerLinkManager,
  node: string,
  caller: PeerCallerContext,
  input: { agentId: string; commandId: string; sessionId: string },
): Promise<Response> {
  if (manager.currentLinkMode(node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "agent lifecycle is restricted to owner links" } },
      403,
    );
  }
  return callProxiedNodeRpc(manager, node, PEER_SESSION_RPC_METHODS.agentLifecycleStatus, {
    caller,
    ...input,
  });
}

export async function proxyRemoteAgentSpawn(
  manager: PeerLinkManager,
  node: string,
  caller: PeerCallerContext,
  body: Record<string, unknown>,
): Promise<Response> {
  if (manager.currentLinkMode(node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "agent spawn is restricted to owner links" } },
      403,
    );
  }
  return callProxiedNodeRpc(manager, node, PEER_SESSION_RPC_METHODS.agentSpawn, {
    caller,
    body,
  });
}

export async function proxyRemoteAgentDelete(
  manager: PeerLinkManager,
  node: string,
  caller: PeerCallerContext,
  input: { agentId: string; kill?: boolean; evict?: boolean; delete?: boolean },
): Promise<Response> {
  if (manager.currentLinkMode(node) !== "owner") {
    return jsonResponse(
      { error: { code: "forbidden", message: "agent delete/kill/evict is restricted to owner links" } },
      403,
    );
  }
  return callProxiedNodeRpc(manager, node, PEER_SESSION_RPC_METHODS.agentDelete, {
    caller,
    ...input,
  });
}

export function localOwnerReplicationCaller(localNodeName: string): PeerCallerContext {
  return {
    name: "local-operator",
    node: localNodeName,
    kind: "human",
    tier: "admin",
    principalId: "local-operator",
  };
}

const REVOCATION_RETRY_DELAY_MS = 30_000;
const pendingRevocationRetryTimers = new WeakMap<
  PeerLinkManager,
  ReturnType<typeof setTimeout>
>();

/**
 * Push Owner passkey credential & revocation state to all currently connected Owner peers.
 * Non-blocking best-effort helper invoked after local enrollment, grant update, or revocation.
 * Schedules an automatic retry when any connected owner peer still has unconfirmed revocations.
 */
async function schedulePendingRevocationRetry(
  manager: PeerLinkManager,
  db: Client,
  options: { deviceSessionHub?: DeviceSessionHub; retryDelayMs?: number } = {},
): Promise<void> {
  const connectedSet = new Set(
    manager
      .connectedPeers()
      .filter((node) => manager.currentLinkMode(node) === "owner"),
  );
  const remaining = await listPendingRevocations(db).catch(() => []);
  const needsRetry = remaining.some((entry) => connectedSet.has(entry.node));
  const existing = pendingRevocationRetryTimers.get(manager);
  if (existing) {
    clearTimeout(existing);
    pendingRevocationRetryTimers.delete(manager);
  }
  if (needsRetry) {
    const timer = setTimeout(() => {
      pendingRevocationRetryTimers.delete(manager);
      void broadcastOwnerCredentialsToOwnerPeers(manager, db, options).catch(() => undefined);
    }, options.retryDelayMs ?? REVOCATION_RETRY_DELAY_MS);
    timer.unref?.();
    pendingRevocationRetryTimers.set(manager, timer);
  }
}

export async function broadcastOwnerCredentialsToOwnerPeers(
  manager: PeerLinkManager,
  db: Client,
  options: { deviceSessionHub?: DeviceSessionHub; retryDelayMs?: number } = {},
): Promise<void> {
  const caller = localOwnerReplicationCaller(manager.localNodeName);
  const ownerPeers = manager
    .connectedPeers()
    .filter((node) => manager.currentLinkMode(node) === "owner");
  await Promise.allSettled(
    ownerPeers.map((node) =>
      syncOwnerCredentialsWithPeer(manager, node, caller, db, {
        deviceSessionHub: options.deviceSessionHub ?? sharedDeviceSessionHub,
      }),
    ),
  );
  await schedulePendingRevocationRetry(manager, db, options);
}

/**
 * Bidirectional peer-to-peer Owner passkey credential & revocation sync over an Owner Peer Link.
 * Decentralized by default (each Gateway stores & verifies locally); strictly refused on Talk links.
 */
export async function syncOwnerCredentialsWithPeer(
  manager: PeerLinkManager,
  node: string,
  caller: PeerCallerContext,
  db: Client,
  options: { deviceSessionHub?: DeviceSessionHub } = {},
): Promise<{ appliedLocal: number; appliedRemote: number; revokedLocalSessions: number }> {
  if (manager.currentLinkMode(node) !== "owner") {
    throw new PeerLinkError("forbidden", "owner credential sync is restricted to owner links", 403);
  }
  const localRecords = await exportOwnerDevicesSnapshot(db);
  const revokedIds = localRecords
    .filter((record) => record.status === "revoked")
    .map((record) => record.deviceId);
  const result = await manager.callRpc<ProxiedHttpPayload>(
    node,
    PEER_SESSION_RPC_METHODS.ownerCredentialsSync,
    { caller, records: localRecords },
  );
  const link = await getPeerLink(db, node);
  if (link?.mode === "owner" && link.linkId && revokedIds.length > 0) {
    await clearConfirmedRevocationsForPeer(db, link.linkId, revokedIds);
  }
  const body = (result?.body ?? {}) as {
    applied?: number;
    records?: unknown[];
  };
  const remoteRecords = Array.isArray(body.records) ? body.records : [];
  const localMerge = await mergeReplicatedOwnerDevices(db, remoteRecords, {
    deviceSessionHub: options.deviceSessionHub,
  });
  return {
    appliedLocal: localMerge.applied,
    appliedRemote: typeof body.applied === "number" ? body.applied : 0,
    revokedLocalSessions: localMerge.revokedSessions,
  };
}

export async function proxyRemoteSessionQueueSnapshot(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  query: { clientMessageId?: string | null } = {},
): Promise<Response> {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return jsonResponse(
      { error: "queue operations are not supported on remote peer sessions" },
      501,
    );
  }
  return callProxiedRpc(manager, target, PEER_SESSION_RPC_METHODS.queueSnapshot, {
    caller,
    name: target.remoteName,
    agentId: target.agentId,
    sessionId: target.sessionId,
    runtimeId: target.runtimeId,
    expectedSessionId: target.sessionId,
    ...(query.clientMessageId ? { clientMessageId: query.clientMessageId } : {}),
  });
}

export function subscribeRemoteSessionQueue(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  onFrame: (frame: unknown) => void,
): () => void {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return () => {};
  }
  try {
    const handle = manager.openStream(
      target.node,
      PEER_SESSION_STREAM_KINDS.queue,
      {
        caller,
        name: target.remoteName,
        sessionId: target.sessionId,
        agentId: target.agentId,
        runtimeId: target.runtimeId,
      },
      {
        onEvent: (raw) => {
          if (raw && typeof raw === "object" && (raw as { kind?: unknown }).kind === "frame") {
            onFrame((raw as { frame: unknown }).frame);
          }
        },
      },
    );
    return () => handle.close("ws_unsubscribed");
  } catch {
    return () => {};
  }
}

export function subscribeRemoteSessionPush(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  onFrame: (frame: unknown) => void,
): () => void {
  if (manager.currentLinkMode(target.node) !== "owner") {
    return () => {};
  }
  try {
    const handle = manager.openStream(
      target.node,
      PEER_SESSION_STREAM_KINDS.push,
      {
        caller,
        sessionId: target.sessionId,
        agentId: target.agentId,
        runtimeId: target.runtimeId,
      },
      {
        onEvent: (raw) => {
          if (raw && typeof raw === "object" && (raw as { kind?: unknown }).kind === "frame") {
            onFrame((raw as { frame: unknown }).frame);
          }
        },
      },
    );
    return () => handle.close("ws_unsubscribed");
  } catch {
    return () => {};
  }
}

async function callProxiedNodeRpc(
  manager: PeerLinkManager,
  node: string,
  method: string,
  params: Record<string, unknown>,
): Promise<Response> {
  try {
    const result = await manager.callRpc<ProxiedHttpPayload>(node, method, params);
    const status = typeof result?.status === "number" ? result.status : 200;
    const headers: Record<string, string> = { "x-nexus-remote-node": node };
    if (status === 204) {
      return new Response(null, { status: 204, headers });
    }
    return jsonResponse(result?.body ?? null, status, headers);
  } catch (error) {
    return peerErrorResponse(error);
  }
}

/**
 * Proxy a remote agent's live SSE event stream (`GET /api/v1/agent-sessions/:id/events`)
 * over the authenticated peer WebSocket link. Verifies authoritative home binding headers
 * match the pinned `(agentId, sessionId, runtimeId)` before streaming any chunks.
 */
export async function proxyRemoteSessionEvents(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  caller: PeerCallerContext,
  query: { after?: string | null; replay?: string | null; view?: string | null },
  signal?: AbortSignal,
): Promise<Response> {
  if (manager.currentLinkMode(target.node) === "talk") {
    const requestedView = query.view?.trim() || "agui";
    if (!TALK_ALLOWED_EVENT_VIEWS.has(requestedView)) {
      return jsonResponse(
        { error: { code: "forbidden", message: "raw terminal stream is restricted to owner links" } },
        403,
      );
    }
  }
  const encoder = new TextEncoder();
  let streamHandle: { close: (reason?: string) => void } | undefined;
  let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
  let closed = false;

  const closeReadable = () => {
    if (closed) return;
    closed = true;
    try {
      controller?.close();
    } catch {
      // Stream already closed or cancelled.
    }
  };

  return new Promise<Response>((resolve) => {
    let settled = false;
    const pendingChunks: string[] = [];
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      streamHandle?.close("handshake_timeout");
      resolve(
        jsonResponse(
          { error: { code: "peer_timeout", message: `remote session stream timed out on ${target.node}` } },
          504,
        ),
      );
    }, 10_000);

    const onAbort = () => {
      streamHandle?.close("client_aborted");
      closeReadable();
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        resolve(jsonResponse({ error: { code: "aborted", message: "request aborted" } }, 499));
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    try {
      streamHandle = manager.openStream(
        target.node,
        PEER_SESSION_STREAM_KINDS.events,
        {
          caller,
          sessionId: target.sessionId,
          agentId: target.agentId,
          runtimeId: target.runtimeId,
          expectedSessionId: target.sessionId,
          ...(query.after ? { after: query.after } : {}),
          ...(query.replay ? { replay: query.replay } : {}),
          ...(query.view ? { view: query.view } : {}),
        },
        {
          onEvent: (raw) => {
            if (!raw || typeof raw !== "object") return;
            const ev = raw as Record<string, unknown>;
            if (ev.kind === "error" && !settled) {
              settled = true;
              clearTimeout(timer);
              signal?.removeEventListener("abort", onAbort);
              const status = typeof ev.status === "number" ? ev.status : 502;
              resolve(jsonResponse(ev.body ?? { error: { code: "remote_error", message: "remote session error" } }, status));
              return;
            }
            if (ev.kind === "headers" && !settled) {
              settled = true;
              clearTimeout(timer);
              const remoteHeaders = ev.headers && typeof ev.headers === "object"
                ? (ev.headers as Record<string, unknown>)
                : undefined;
              const mismatch = verifyAuthoritativeBindingHeaders(target, remoteHeaders);
              if (mismatch) {
                signal?.removeEventListener("abort", onAbort);
                streamHandle?.close("binding_mismatch");
                resolve(
                  jsonResponse(
                    { error: { code: "binding_mismatch", message: mismatch } },
                    409,
                  ),
                );
                return;
              }
              const headers = new Headers({
                "content-type": "text/event-stream",
                "cache-control": "no-cache, no-transform",
                connection: "keep-alive",
                "x-accel-buffering": "no",
                ...bindingHeadersForTarget(target),
              });
              const readable = new ReadableStream<Uint8Array>({
                start(ctrl) {
                  controller = ctrl;
                  for (const chunk of pendingChunks.splice(0)) {
                    ctrl.enqueue(encoder.encode(chunk));
                  }
                  if (closed) {
                    try { ctrl.close(); } catch { /* ignore */ }
                  }
                },
                cancel() {
                  signal?.removeEventListener("abort", onAbort);
                  streamHandle?.close("client_cancelled");
                  closed = true;
                },
              });
              resolve(new Response(readable, { status: 200, headers }));
              return;
            }
            if (ev.kind === "chunk" && typeof ev.text === "string") {
              if (controller && !closed) {
                try {
                  controller.enqueue(encoder.encode(ev.text));
                } catch {
                  closed = true;
                  streamHandle?.close("enqueue_failed");
                }
              } else if (!closed) {
                pendingChunks.push(ev.text);
              }
            }
          },
          onClose: (reason) => {
            clearTimeout(timer);
            signal?.removeEventListener("abort", onAbort);
            if (!settled) {
              settled = true;
              const isAuthError = reason === "forbidden" || reason === "unauthorized";
              resolve(
                jsonResponse(
                  {
                    error: {
                      code: isAuthError ? reason : "peer_unreachable",
                      message: reason || `peer node ${target.node} disconnected`,
                    },
                  },
                  isAuthError ? 403 : 503,
                ),
              );
              return;
            }
            closeReadable();
          },
        },
      );
    } catch (error) {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      settled = true;
      resolve(peerErrorResponse(error));
    }
  });
}

/**
 * Subscribe to live remote permission-prompt / elicitation frames (`acp.requests.*`)
 * for a remote session over the authenticated peer link (owner-only on home node).
 */
export function subscribeRemoteAcpRequests(
  manager: PeerLinkManager,
  target: { node: string; sessionId: string; agentId?: string; runtimeId?: string },
  caller: PeerCallerContext,
  onFrame: (frame: unknown) => void,
): () => void {
  try {
    const handle = manager.openStream(
      target.node,
      PEER_SESSION_STREAM_KINDS.acpRequests,
      {
        caller,
        sessionId: target.sessionId,
        ...(target.agentId ? { agentId: target.agentId } : {}),
        ...(target.runtimeId ? { runtimeId: target.runtimeId } : {}),
      },
      {
        onEvent: (raw) => {
          if (raw && typeof raw === "object" && (raw as { kind?: unknown }).kind === "frame") {
            onFrame((raw as { frame: unknown }).frame);
          }
        },
      },
    );
    return () => handle.close("ws_unsubscribed");
  } catch {
    return () => {};
  }
}

async function callProxiedRpc(
  manager: PeerLinkManager,
  target: RemoteSessionTarget,
  method: string,
  params: Record<string, unknown>,
): Promise<Response> {
  try {
    const result = await manager.callRpc<ProxiedHttpPayload>(target.node, method, params);
    const status = typeof result?.status === "number" ? result.status : 200;
    if (status >= 200 && status < 300) {
      const mismatch = verifyAuthoritativeBindingHeaders(target, result?.headers);
      if (mismatch) {
        return jsonResponse(
          { error: { code: "binding_mismatch", message: mismatch } },
          409,
        );
      }
    }
    // Only attach proved binding headers on 2xx success; never synthesize them on refusals.
    const headers: Record<string, string> =
      status >= 200 && status < 300
        ? { ...bindingHeadersForTarget(target) }
        : { "x-nexus-remote-node": target.node };
    if (status === 204) {
      return new Response(null, { status: 204, headers });
    }
    return jsonResponse(result?.body ?? null, status, headers);
  } catch (error) {
    return peerErrorResponse(error);
  }
}

/**
 * Verify that authoritative home binding headers match the pinned remote target.
 * Rejects any home response that disagrees with `agentId`, `sessionId`, or `runtimeId`.
 */
function verifyAuthoritativeBindingHeaders(
  target: RemoteSessionTarget,
  remoteHeaders: Record<string, unknown> | undefined,
): string | null {
  if (!remoteHeaders) {
    return "remote home response is missing authoritative binding headers";
  }
  const homeAgentId = typeof remoteHeaders["x-nexus-agent-id"] === "string"
    ? remoteHeaders["x-nexus-agent-id"]
    : undefined;
  const homeSessionId = typeof remoteHeaders["x-nexus-session-id"] === "string"
    ? remoteHeaders["x-nexus-session-id"]
    : undefined;
  const homeRuntimeId = typeof remoteHeaders["x-nexus-runtime-id"] === "string"
    ? remoteHeaders["x-nexus-runtime-id"]
    : undefined;
  if (!homeAgentId || !homeSessionId || !homeRuntimeId) {
    return "remote home response is missing observed canonical agentId/sessionId/runtimeId binding";
  }
  if (homeAgentId !== target.agentId) {
    return `remote agentId mismatch: expected ${target.agentId}, got ${homeAgentId}`;
  }
  if (homeSessionId !== target.sessionId) {
    return `remote sessionId mismatch: expected ${target.sessionId}, got ${homeSessionId}`;
  }
  if (homeRuntimeId !== target.runtimeId) {
    return `remote runtimeId mismatch: expected ${target.runtimeId}, got ${homeRuntimeId}`;
  }
  return null;
}

function bindingHeadersForTarget(target: RemoteSessionTarget): Record<string, string> {
  return {
    "x-nexus-agent-id": target.agentId,
    "x-nexus-session-id": target.sessionId,
    "x-nexus-runtime-id": target.runtimeId,
    "x-nexus-agent-name": target.qualifiedName,
    "x-nexus-remote-node": target.node,
  };
}

function extractBindingHeaders(headers: Headers): Record<string, string> {
  const out: Record<string, string> = {};
  for (const key of FORWARDED_BINDING_HEADERS) {
    const val = headers.get(key);
    if (val) out[key] = val;
  }
  return out;
}

async function serializeJsonResponse(res: Response): Promise<ProxiedHttpPayload> {
  // Forward strictly observed binding headers emitted by the home handler (never synthesized).
  const headers = extractBindingHeaders(res.headers);
  if (res.status === 204) {
    return { status: 204, body: null, headers };
  }
  const body = await readBodySafe(res);
  return { status: res.status, body, headers };
}

async function readBodySafe(res: Response): Promise<unknown> {
  const text = await res.text().catch(() => "");
  if (!text) return null;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return { message: text };
  }
}

function peerErrorResponse(error: unknown): Response {
  if (error instanceof PeerLinkError) {
    return jsonResponse({ error: { code: error.code, message: error.message } }, error.status);
  }
  const message = error instanceof Error ? error.message : "remote session proxy failed";
  return jsonResponse({ error: { code: "peer_error", message } }, 502);
}

function jsonResponse(
  body: unknown,
  status = 200,
  extraHeaders: Record<string, string> = {},
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...extraHeaders },
  });
}

function stripNodeSuffix(name: string): string {
  const parsed = parseQualifiedRemoteAddress(name);
  return parsed ? parsed.name : name.trim() || "unknown";
}

function asRecord(value: unknown, label: string): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new PeerLinkError("bad_request", `${label} requires an object payload`, 400);
  }
  return value as Record<string, unknown>;
}

function requireString(value: unknown, field: string): string {
  if (typeof value !== "string" || !value.trim()) {
    throw new PeerLinkError("bad_request", `${field} is required`, 400);
  }
  return value.trim();
}

function annotateAcpRequestsWithPrompter(body: unknown, promptedBy: PeerLastPrompter): unknown {
  const enrich = (item: unknown) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? { ...(item as Record<string, unknown>), promptedBy }
      : item;
  if (Array.isArray(body)) return body.map(enrich);
  if (body && typeof body === "object") {
    const rec = body as Record<string, unknown>;
    if (Array.isArray(rec.items)) return { ...rec, items: rec.items.map(enrich) };
    if (Array.isArray(rec.requests)) return { ...rec, requests: rec.requests.map(enrich) };
  }
  return body;
}

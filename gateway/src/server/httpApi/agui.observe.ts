// Shared server HTTP handler: `GET /api/agui/observe?thread=…` — the AG-UI
// WATCH endpoint. Streams a thread's runs as AG-UI SSE WITHOUT initiating one
// (read-only observe), for UIs that render runs others started (egregore-lens
// observing the bus, our own web console). The translation lives in
// `@server/agui/http` (`handleObserve` → `observe()`); this file is the thin
// handler; the UI route adapter lives separately under src/routes/api.
//
// Scoping:
//   ?session=<name>&agentId=<id> — Lane B (agent.update), dedicated to /agent route (T8/T10).
//                      Hydrates materialized history, then tails raw stream rows.
//   ?dm=<name>       — Lane A (message.created), used by /dm route (T9b).
//                      Falls through to handleObserve like ?thread= and ?topic=.
//   ?thread=<name>   — Lane A (message.created), used by /c (channel) route.
//   ?topic=<name>    — Lane A (message.created), used by publish targets.
import type { Client } from "@libsql/client";

import { handleObserve, handleAgentSession } from "@server/agui/http";
import { getReadDb } from "@drizzle/client";
import { tierHasUserReach } from "@server/auth/principal";
import {
  agentAccessGrantsByAgentId,
  agentOwnerByName,
  whoamiRow,
  type AgentAccessGrantRow,
  type AgentOwnerRow,
} from "@server/read/queries";
import {
  createMaterializedTurnRelay,
  loadAgentSessionSnapshot,
  materializedCursorForStreamAfter,
} from "@server/agui/agentSessionProjection";
import {
  createStoreBackedAgentSessionRelay,
  observeRawStream,
  streamStoreFileExists,
} from "@server/agui/streamStoreRelay";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import {
  abortableSseResponse,
  bindDeviceSseStream,
  deviceScopeFailureResponse,
  extractDeviceTokenFromRequest,
  isDeviceResourceAllowed,
  isOwnerPasskeyCaller,
} from "@server/devices/auth";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "@server/devices/sessionHub";
import type { GatewayCallerIdentity } from "@server/api/http";
import { getConversationStore } from "@server/conversation/store";
import { COMMAND_KINDS, submitCommandIntent } from "@server/command/ingress";
import { Kind, Locality, Tier } from "@shared/types";
import {
  canonicalAgentAccessGrantsByAgentId,
  canonicalAgentSessionTarget,
  canonicalOwnerIdentity,
  canonicalSessionRuntimeId,
  type CanonicalAgentSessionTarget,
} from "@server/read/canonical";
import { getGatewayStore } from "@server/store/client";
import { handleSessionEvents } from "@server/stream/sessionEvents";
import {
  webAuthModeFromEnv,
} from "@server/auth/webAuthMode";
import type { PeerLinkManager } from "@server/peer/manager";
import { isValidNodeName, parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionEvents,
  resolveRemoteSessionTarget,
} from "@server/peer/sessionProxy";

type WarmCommand = (
  kind: string,
  request: unknown,
  caller?: GatewayCallerIdentity,
) => Promise<unknown>;

export interface AguiObserveDeps {
  /** Explicit unit-test seam; production submits warm commands over daemon IPC. */
  submitCommand?: WarmCommand;
  /** Gateway-owned canonical identity/runtime projection used in split-authority mode. */
  canonicalDb?: () => Promise<Client> | Client;
  /** Optional write DB getter for tests. */
  getWriteDb?: () => Promise<Client>;
  /** Process-local peer link manager for proxying remote agent sessions. */
  peerLinks?: () => PeerLinkManager | undefined;
  /** Optional device teardown hub for remote-device SSE streams. */
  deviceSessionHub?: DeviceSessionHub;
  /** Optional env override for auth mode resolution. */
  env?: NodeJS.ProcessEnv;
  /** Optional clock override for deterministic tests. */
  now?: () => number;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens (as prompt/steer/interrupt). */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
}

function getWriteDbLazy(): Promise<Client> {
  return getConversationStore();
}

const SSE_HEADERS: Record<string, string> = {
  "content-type": "text/event-stream",
  "cache-control": "no-cache, no-transform",
  connection: "keep-alive",
  "x-accel-buffering": "no",
};

function sseResponse(stream: ReadableStream<Uint8Array>): Response {
  return new Response(stream, { status: 200, headers: SSE_HEADERS });
}

function agentDirectoryErrorResponse(error: unknown): Response {
  const message = error instanceof Error ? error.message : String(error);
  const ambiguous = ["ambiguous agent name", "ambiguous session name"]
    .some((marker) => message.includes(marker));
  return new Response(JSON.stringify({
    error: {
      code: ambiguous ? "ambiguous_agent" : "agent_directory_unavailable",
      message,
    },
  }), {
    status: ambiguous ? 409 : 503,
    headers: { "content-type": "application/json" },
  });
}

async function identityFromRequest(
  request: Request,
  deps: AguiObserveDeps,
): Promise<{ caller: GatewayCallerIdentity | null } | { rejection: Response }> {
  const mode = webAuthModeFromEnv(deps.env ?? process.env);
  const deviceCred = extractDeviceTokenFromRequest(request);
  const resolved = await resolveGatewayCaller(
    request,
    {
      authMode: mode,
      now: deps.now,
      db: deps.getWriteDb ?? getWriteDbLazy,
      canonicalDb: deps.canonicalDb,
      verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
    },
    {
      rejectInvalidExplicit: deviceCred.hasExplicitDeviceCredential,
      requireIdentity: false,
    },
  );
  if ("rejection" in resolved) return { rejection: resolved.rejection };
  return { caller: resolved.caller ?? null };
}

function agentCommandTarget(name: string, agentId?: string): { name: string; agentId?: string } {
  return { name, ...(agentId ? { agentId } : {}) };
}

/**
 * Pre-warm the agent's ACP/headed session the moment its pane opens (this `observe`
 * subscribe IS the "conversation opened" signal). Fire-and-forget: we DON'T await it,
 * so the SSE stream starts immediately while the harness spawns + opens/resumes its
 * session in the background. By the operator's first send the session is live,
 * so the send no longer pays the cold-start (`npx` + ACP initialize +
 * `session/new`) — this is how AionUi has "no send latency" (it spawns the
 * harness at conversation-open, not on first message). Errors are swallowed:
 * warming is best-effort, while prompts still go through the command worker.
 */
function warmSession(
  name: string,
  agentId: string | undefined,
  identity: GatewayCallerIdentity | null,
  submitCommand: WarmCommand = submitCommandIntent,
): void {
  void submitCommand(
    COMMAND_KINDS.harnessWarm,
    agentCommandTarget(name, agentId),
    identity ?? undefined,
  ).catch(() => {});
}

function isProtectedAgentObserveTarget(agent: AgentOwnerRow): boolean {
  return (
    agent.tier === Tier.Admin ||
    agent.sessionKind === Kind.Human ||
    agent.sessionTier === Tier.Admin
  );
}

function hasObserveAdminOverride(
  agent: AgentOwnerRow,
  identity: GatewayCallerIdentity,
): boolean {
  if (identity.tier === Tier.Admin && identity.kind === Kind.Human) return true;
  // Admin agents and system identities (Earl 12-10, list A) observe unprotected agents.
  return tierHasUserReach(identity.tier) && !isProtectedAgentObserveTarget(agent);
}

/** Managed `/agent` panes allow the owner, explicit delegates, or #48-gated admin override. */
export function canObserveAgentSession(
  agent: AgentOwnerRow | undefined,
  identity: GatewayCallerIdentity,
  grants: AgentAccessGrantRow[] = [],
): boolean {
  if (identity.devicePrincipal) {
    if (!identity.devicePrincipal.scopes.has("read")) return false;
    if (!agent || (!agent.ownerAgentId && !agent.ownerName)) return true;
    if (
      agent.ownerName === identity.name ||
      agent.ownerSessionId === "local-operator" ||
      agent.ownerAgentId === "local:default:local-operator"
    ) {
      return true;
    }
  }
  if (!agent || (!agent.ownerAgentId && !agent.ownerName)) return true;
  if (agent.ownerAgentId) {
    if (agent.ownerAgentId === identity.agentId) return true;
  } else if (agent.ownerSessionId) {
    if (agent.ownerSessionId === identity.sessionId) return true;
  } else if (agent.ownerName === identity.name) {
    return true;
  }
  if (hasObserveAdminOverride(agent, identity)) return true;
  return grants.some((grant) => {
      const principalMatches = grant.principalAgentId
        ? grant.principalAgentId === identity.agentId
        : grant.principalSessionId
          ? grant.principalSessionId === identity.sessionId
          : grant.principalName === identity.name;
    return ( principalMatches && (grant.role === "viewer" || grant.role === "co_owner")
    );
  });
}

/** Attach the immutable lane identity that WebSocket mutation handling binds once per socket. */
export function withAgentSessionBinding(
  response: Response,
  target: CanonicalAgentSessionTarget,
  runtimeId?: string,
): Response {
  const headers = new Headers(response.headers);
  if (target.sessionId) headers.set("x-nexus-session-id", target.sessionId);
  headers.set("x-nexus-agent-id", target.owner.agentId);
  headers.set("x-nexus-agent-name", target.owner.name);
  const resolvedRuntimeId = runtimeId ?? target.runtimeId;
  if (resolvedRuntimeId) headers.set("x-nexus-runtime-id", resolvedRuntimeId);
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

export async function observeScoped(
  request: Request,
  deps: AguiObserveDeps = {},
): Promise<Response> {
  const url = new URL(request.url);
  const identityResult = await identityFromRequest(request, deps);
  if ("rejection" in identityResult) return identityResult.rejection;
  const identity = identityResult.caller;
  if (!identity) {
    return new Response(JSON.stringify({ error: "not logged in" }), {
      status: 401,
      headers: { "content-type": "application/json" },
    });
  }
  const readDenied = deviceScopeFailureResponse(identity, "read");
  if (readDenied) return readDenied;
  if (identity.devicePrincipal && url.searchParams.get("lane") === "raw") {
    return new Response(
      JSON.stringify({ error: { code: "forbidden", message: "raw terminal stream is not permitted for owner devices" } }),
      { status: 403, headers: { "content-type": "application/json" } },
    );
  }
  const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;

  // --- ?session=<name>: dedicated agent-session endpoint (Lane B only, added T8). ---
  // Read BEFORE ?dm= so the new dedicated path takes priority over the shared one.
  const session = url.searchParams.get("session");
  const requestedAgentId = url.searchParams.get("agentId") ?? undefined;
  const expectedSessionId = url.searchParams.has("expectedSessionId")
    ? url.searchParams.get("expectedSessionId")!
    : undefined;
  if (
    expectedSessionId !== undefined &&
    (!expectedSessionId.trim() ||
      !requestedAgentId?.trim() ||
      url.searchParams.getAll("agentId").length !== 1 ||
      url.searchParams.getAll("expectedSessionId").length !== 1)
  ) {
    return Response.json(
      { error: "expectedSessionId requires a complete stable pair" },
      { status: 400 },
    );
  }
  if (
    url.searchParams.getAll("node").length > 1 ||
    (url.searchParams.has("node") &&
      !isValidNodeName((url.searchParams.get("node") ?? "").trim().toLowerCase()))
  ) {
    return Response.json(
      { error: "invalid node parameter" },
      { status: 400 },
    );
  }
  const hasRemoteHint =
    url.searchParams.has("node") ||
    Boolean(session && parseQualifiedRemoteAddress(session));
  if (hasRemoteHint && !deps.canonicalDb) {
    return Response.json(
      { error: "remote session directory is unavailable" },
      { status: 503 },
    );
  }
  if (expectedSessionId !== undefined && !deps.canonicalDb) {
    return Response.json(
      { error: "exact session authority is unavailable" },
      { status: 503 },
    );
  }
  if (session || requestedAgentId) {
    let owner: AgentOwnerRow | undefined;
    let sessionId: string | undefined;
    let canonicalTarget: CanonicalAgentSessionTarget | undefined;
    let canonicalName = session ?? requestedAgentId!;
    let canonicalAgentId = requestedAgentId;
    let canonicalReadDb: Client | undefined;
    let legacyReadDb: ReturnType<typeof getReadDb> | undefined;
    if (deps.canonicalDb) {
      let target: CanonicalAgentSessionTarget | undefined;
      try {
        canonicalReadDb = await deps.canonicalDb();
        const remoteNode = url.searchParams.has("node")
          ? (url.searchParams.get("node") ?? "")
          : undefined;
        const remoteLookup = await resolveRemoteSessionTarget(canonicalReadDb, {
          node: remoteNode,
          agentId: requestedAgentId,
          sessionId: expectedSessionId,
          name: session ?? undefined,
        });
        if (remoteLookup) {
          if ("notFound" in remoteLookup) {
            return new Response(JSON.stringify({ error: remoteLookup.notFound }), {
              status: 404,
              headers: { "content-type": "application/json" },
            });
          }
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return new Response(JSON.stringify({ error: "peer link manager is unavailable" }), {
              status: 503,
              headers: { "content-type": "application/json" },
            });
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            identity,
            peerManager.localNodeName,
            "session.read",
          );
          if (!originAuth.ok) {
            return new Response(JSON.stringify({ error: originAuth.message }), {
              status: originAuth.status,
              headers: { "content-type": "application/json" },
            });
          }
          return proxyRemoteSessionEvents(
            peerManager,
            remoteLookup.target,
            originAuth.peerCaller,
            {
              after: url.searchParams.get("after"),
              replay: url.searchParams.get("replay"),
              view: url.searchParams.get("view"),
            },
            request.signal,
          );
        }
        target = await canonicalAgentSessionTarget(canonicalReadDb, {
          ...(requestedAgentId ? { agentId: requestedAgentId } : {}),
          ...(session ? { name: session } : {}),
          ...(expectedSessionId !== undefined
            ? { sessionId: expectedSessionId, exact: true }
            : {}),
        });
      } catch (error) {
        return agentDirectoryErrorResponse(error);
      }
      owner = target?.owner;
      sessionId = target?.sessionId;
      canonicalTarget = target;
      canonicalName = target?.owner.name ?? canonicalName;
      canonicalAgentId = target?.owner.agentId ?? canonicalAgentId;
      if (!target) {
        return new Response(JSON.stringify({ error: "agent session stream is not materialized" }), {
          status: 404,
          headers: { "content-type": "application/json" },
        });
      }
    } else {
      if (!session) {
        return new Response(JSON.stringify({ error: "agent session stream is not materialized" }), {
          status: 404,
          headers: { "content-type": "application/json" },
        });
      }
      legacyReadDb = getReadDb();
      try {
        const [legacyOwner, sessionRow] = await Promise.all([
          agentOwnerByName(legacyReadDb, session),
          whoamiRow(legacyReadDb, session),
        ]);
        owner = legacyOwner;
        sessionId = sessionRow?.sessionId;
      } catch (error) {
        return agentDirectoryErrorResponse(error);
      }
      if (!sessionId) {
        return new Response(JSON.stringify({ error: "agent session stream is not materialized" }), {
          status: 404,
          headers: { "content-type": "application/json" },
        });
      }
    }
    let grants: AgentAccessGrantRow[] = [];
    if (canonicalReadDb && owner && !canObserveAgentSession(owner, identity)) {
      try {
        grants = await canonicalAgentAccessGrantsByAgentId(canonicalReadDb, owner.agentId);
      } catch {
        // Missing or malformed canonical ACL state fails closed to owner-only access.
        grants = [];
      }
    } else if (legacyReadDb && owner && !canObserveAgentSession(owner, identity)) {
      try {
        grants = await agentAccessGrantsByAgentId(legacyReadDb, owner.agentId);
      } catch {
        // A stale read projection should degrade to owner-only access, not legacy-open access.
        grants = [];
      }
    }
    if (!canObserveAgentSession(owner, identity, grants)) {
      return new Response(JSON.stringify({ error: "agent session owner required" }), {
        status: 403,
        headers: { "content-type": "application/json" },
      });
    }
    const resolvedAgentId = owner?.agentId ?? canonicalAgentId;
    if (identity.devicePrincipal) {
      if (!resolvedAgentId || !isDeviceResourceAllowed(identity.devicePrincipal, "agent", resolvedAgentId)) {
        return new Response(
          JSON.stringify({ error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } }),
          { status: 403, headers: { "content-type": "application/json" } },
        );
      }
    }
    const streamDb = canonicalReadDb ?? (await (deps.getWriteDb ?? getWriteDbLazy)().catch(() => undefined));
    const boundRequest = await bindDeviceSseStream(
      request,
      identity,
      hub,
      {
        ...(streamDb ? { db: streamDb } : {}),
        ...(resolvedAgentId ? { resourceKind: "agent" as const, resourceId: resolvedAgentId } : {}),
        now: deps.now,
      },
    );
    if (boundRequest.signal.aborted && !request.signal.aborted) {
      return new Response(
        JSON.stringify({ error: { code: "device_revoked", message: "device session is no longer active" } }),
        { status: 403, headers: { "content-type": "application/json" } },
      );
    }

    // Eager spawn: bring the agent's ACP session live as the pane opens. Fire-and-forget.
    if (expectedSessionId === undefined && !identity.devicePrincipal)
      warmSession(
        canonicalName,
        canonicalAgentId,
        identity,
        deps.submitCommand,
      );

    // Resolve the agent's session id so we can project its durable Turso stream.
    if (!sessionId) {
      return new Response(
        JSON.stringify({ error: "agent session stream is not materialized" }),
        {
          status: 404,
          headers: { "content-type": "application/json" },
        },
      );
    }
    if (deps.canonicalDb) {
      const eventsUrl = new URL(request.url);
      eventsUrl.pathname = `/api/v1/agent-sessions/${encodeURIComponent(sessionId)}/events`;
      eventsUrl.searchParams.set(
        "view",
        url.searchParams.get("lane") === "raw" ? "terminal" : "agui",
      );
      eventsUrl.searchParams.delete("session");
      eventsUrl.searchParams.delete("lane");
      eventsUrl.searchParams.delete("historyTurns");
      const response = handleSessionEvents(new Request(eventsUrl, {
        method: boundRequest.method,
        headers: boundRequest.headers,
        signal: boundRequest.signal,
      }), sessionId);
      const resolvedRuntimeId =
        canonicalReadDb && canonicalTarget
          ? await canonicalSessionRuntimeId(
              canonicalReadDb,
              canonicalTarget.owner.agentId,
              sessionId,
            ).catch(() => canonicalTarget?.runtimeId)
          : canonicalTarget?.runtimeId;
      const boundResponse = canonicalTarget
        ? withAgentSessionBinding(response, canonicalTarget, resolvedRuntimeId)
        : response;
      return identity.devicePrincipal
        ? abortableSseResponse(boundResponse, boundRequest.signal)
        : boundResponse;
    }
    if (url.searchParams.get("lane") === "raw") {
      const rawAfterId = Number(url.searchParams.get("afterId") ?? "");
      const afterId = Number.isFinite(rawAfterId) && rawAfterId > 0 ? Math.floor(rawAfterId) : 0;
      const rawRes = sseResponse(observeRawStream(sessionId, { afterId }));
      return identity.devicePrincipal
        ? abortableSseResponse(rawRes, boundRequest.signal)
        : rawRes;
    }

    // `afterId` is a reconnect hint: any positive value means the client already
    // rendered history, so skip snapshot replay and resume the live stream after
    // that row. Without this, a plain SSE drop on the same stream-store file can
    // replay the current turn from the last finalized snapshot cursor.
    const afterId = Number(url.searchParams.get("afterId") ?? "");
    const requestedAfterId = Number.isFinite(afterId) && afterId > 0 ? Math.floor(afterId) : 0;
    // `historyTurns` lets a cursor-less client bound (or skip, with 0) the
    // snapshot replay. Tail-only consumers can avoid recommitting historical rows.
    // Ignored when afterId is set — a reconnect already skips the snapshot.
    const historyTurnsParam = url.searchParams.get("historyTurns");
    const historyTurnsRaw = historyTurnsParam === null ? Number.NaN : Number(historyTurnsParam);
    const requestedHistoryTurns =
      Number.isFinite(historyTurnsRaw) && historyTurnsRaw >= 0
        ? Math.floor(historyTurnsRaw)
        : undefined;
    const streamStoreReadyPromise = streamStoreFileExists();
    const snapshot = await loadAgentSessionSnapshot(sessionId, canonicalName, {
      historyTurns: requestedAfterId > 0 ? 0 : requestedHistoryTurns,
    });
    const fallbackAfterCursor = requestedAfterId > 0
      ? await materializedCursorForStreamAfter(sessionId, requestedAfterId)
      : snapshot.tailCursor;
    const streamStoreReady = await streamStoreReadyPromise;
    const createRelay = streamStoreReady
      ? createStoreBackedAgentSessionRelay(sessionId, {
          streamAfterId: requestedAfterId || snapshot.tailAfterId,
          fallbackAfterCursor,
        })
      : createMaterializedTurnRelay(sessionId, {
          afterCursor: fallbackAfterCursor,
        });

    const sessionRes = handleAgentSession(boundRequest, {
      sessionName: canonicalName,
      initialEvents: snapshot.events,
      createRelay,
    });
    return identity.devicePrincipal
      ? abortableSseResponse(sessionRes, boundRequest.signal)
      : sessionRes;
  }

  // ?dm=<name>: Message Post observe — rendered as committed message.created events
  // (Lane A), same as ?thread= and ?topic=. Falls through to handleObserve so
  // run.ts observe() routes it through observeMessagePost. No Turso-projection
  // special-case: the DM pane now subscribes to the bus, not a direct ACP session.
  // Pass the watcher's own name so their committed posts render as `role:"user"`
  // (reconciled with the optimistic echo) rather than a duplicate "agent" bubble.
  let busResourceKind: "agent" | "thread" | undefined;
  let busResourceId: string | undefined;
  const streamDb = deps.canonicalDb
    ? await Promise.resolve().then(() => deps.canonicalDb!()).catch(() => undefined)
    : await (deps.getWriteDb ?? getWriteDbLazy)().catch(() => undefined);
  if (identity.devicePrincipal) {
    const dmTarget = url.searchParams.get("dm")?.trim();
    const threadTarget = url.searchParams.get("thread")?.trim();
    if (dmTarget) {
      let agentId: string | undefined;
      if (streamDb) {
        const res = await streamDb.execute({
          sql: "SELECT agent_id FROM identities WHERE agent_id = ? OR name = ? LIMIT 1",
          args: [dmTarget, dmTarget],
        }).catch(() => null);
        const found = res?.rows[0]?.agent_id;
        if (typeof found === "string" && found.trim()) agentId = found.trim();
      }
      if (!agentId || !isDeviceResourceAllowed(identity.devicePrincipal, "agent", agentId)) {
        return new Response(
          JSON.stringify({ error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } }),
          { status: 403, headers: { "content-type": "application/json" } },
        );
      }
      busResourceKind = "agent";
      busResourceId = agentId;
    } else if (threadTarget) {
      let threadId: string | undefined;
      if (streamDb) {
        const res = await streamDb.execute({
          sql: "SELECT thread_id FROM threads WHERE (thread_id = ? OR name = ?) AND archived_at IS NULL LIMIT 1",
          args: [threadTarget, threadTarget],
        }).catch(() => null);
        const found = res?.rows[0]?.thread_id;
        if (typeof found === "string" && found.trim()) threadId = found.trim();
      }
      if (!threadId || !isDeviceResourceAllowed(identity.devicePrincipal, "thread", threadId)) {
        return new Response(
          JSON.stringify({ error: { code: "resource_not_granted", message: "thread resource is not granted to owner device" } }),
          { status: 403, headers: { "content-type": "application/json" } },
        );
      }
      busResourceKind = "thread";
      busResourceId = threadId;
    } else {
      return new Response(
        JSON.stringify({ error: { code: "resource_not_granted", message: "unscoped topic observe is forbidden for owner devices" } }),
        { status: 403, headers: { "content-type": "application/json" } },
      );
    }
  }
  const boundRequest = await bindDeviceSseStream(
    request,
    identity,
    hub,
    {
      ...(streamDb ? { db: streamDb } : {}),
      ...(busResourceKind && busResourceId ? { resourceKind: busResourceKind, resourceId: busResourceId } : {}),
      now: deps.now,
    },
  );
  if (boundRequest.signal.aborted && !request.signal.aborted) {
    return new Response(
      JSON.stringify({ error: { code: "device_revoked", message: "device session is no longer active" } }),
      { status: 403, headers: { "content-type": "application/json" } },
    );
  }
  let selfAgentId: string | undefined = identity.agentId;
  if (
    !selfAgentId
    && identity.kind === Kind.Human
    && !identity.devicePrincipal
    && !identity.clientKey
    && (identity.locality === Locality.Local || isOwnerPasskeyCaller(identity))
  ) {
    try {
      const ownerDb = streamDb ?? (await (deps.canonicalDb ?? getGatewayStore)());
      selfAgentId = (await canonicalOwnerIdentity(ownerDb))?.agentId;
    } catch {
      // Leave selfAgentId undefined if canonical store is unavailable in isolated tests.
    }
  }
  const busRes = handleObserve(
    boundRequest,
    {
      selfName: identity.name,
      ...(selfAgentId ? { selfAgentId } : {}),
      project: identity.project,
    },
  ); // dm/thread/topic
  return identity.devicePrincipal
    ? abortableSseResponse(busRes, boundRequest.signal)
    : busRes;
}

// Durable Agent Session queue read/mutation surface.
//
// `command_intents` remains the only queue authority. This route projects those rows for reconnect
// hydration and performs pending-row mutations with compare-and-set SQL, so the UI never owns a
// second queue and promote-to-steer never decomposes into cancel-plus-send.
import type { Client, Transaction } from "@libsql/client";

import { getConversationStore } from "@server/conversation/store";
import {
  callDaemonQuery,
  DaemonIpcError,
  type DaemonIpcCaller,
} from "@server/daemon/ipc";
import { currentHuman } from "@server/identity/human";
import { clientKeyLookupForms, clientKeyMatches } from "@server/identity/clientKeyHandle";
import { principalIdForHumanUserId } from "@server/store/repos/principals";
import type { DevicePrincipalScope, GatewayCallerIdentity } from "@server/api/http";
import { parseEntityKind } from "@server/identity/entityKind";
import { parseCookies } from "@server/http/cookies";
import {
  resolveGatewayCaller,
  type GatewayIdentityDeps,
} from "@server/auth/requestIdentity";
import {
  checkDeviceOperateGrant,
  deviceScopeFailureResponse,
  isDeviceResourceAllowed,
} from "@server/devices/auth";
import {
  createDaemonDeviceAuthoritySync,
  toDeviceDaemonIpcCaller,
  type DeviceAuthoritySync,
} from "@server/devices/coreSync";
import {
  DeviceStoreError,
  reconcilePendingCoreDeviceAuthoritySync,
} from "@server/devices/store";
import { webAuthModeFromEnv } from "@server/auth/webAuthMode";
import type { PeerLinkManager } from "@server/peer/manager";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionQueueSnapshot,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "@server/peer/sessionProxy";
import { getGatewayStore } from "@server/store/client";
import {
  CommandQueueAction,
  CommandQueueState,
  SteerCapability,
  TurnState,
  type CommandQueueEntry,
  type CommandQueueMutationRequest,
  type CommandQueueSnapshot,
  type CommandQueueTransition,
} from "@shared/types";

const PROMPT = "harness.prompt";
const STEER = "harness.steer";
const MAX_QUEUE_ROWS = 100;
const SESSION_NOT_RETAINED_CODE = "session_not_retained";
const SESSION_NOT_RETAINED_MESSAGE = "exact session is not retained by this agent";
const LEGACY_SESSION_NOT_RETAINED_MESSAGE =
  `invalid request: ${SESSION_NOT_RETAINED_MESSAGE}`;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** True when a daemon IPC or store error indicates the pinned session is gone or unretained. */
export function isSessionNotRetainedError(error: unknown): boolean {
  if (error instanceof DaemonIpcError && isRecord(error.data)) {
    if (error.data.code === SESSION_NOT_RETAINED_CODE) return true;
  }
  if (isRecord(error) && isRecord(error.data)) {
    if (error.data.code === SESSION_NOT_RETAINED_CODE) return true;
  }
  const message = error instanceof Error ? error.message : String(error);
  const trimmed = message.trim();
  return (
    trimmed === SESSION_NOT_RETAINED_MESSAGE ||
    trimmed === LEGACY_SESSION_NOT_RETAINED_MESSAGE
  );
}

function sessionNotRetainedResponse(): Response {
  return json(
    {
      error: {
        code: SESSION_NOT_RETAINED_CODE,
        message: SESSION_NOT_RETAINED_MESSAGE,
      },
    },
    410,
  );
}

function badGatewayResponse(error: unknown): Response {
  return json({ error: error instanceof Error ? error.message : String(error) }, 502);
}

function daemonQueueErrorResponse(
  error: unknown,
  exactSession: boolean,
): Response {
  if (exactSession && isSessionNotRetainedError(error)) {
    return sessionNotRetainedResponse();
  }
  return badGatewayResponse(error);
}

/** Omission retains legacy lookup; an explicit selector must be a complete stable pair. */
export function exactSessionError(value: unknown): string | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value))
    return "body must be a JSON object";
  const body = value as Record<string, unknown>;
  if (!("expectedSessionId" in body)) return undefined;
  if (
    typeof body.expectedSessionId !== "string" ||
    !body.expectedSessionId.trim() ||
    typeof body.agentId !== "string" ||
    !body.agentId.trim()
  ) {
    return "expectedSessionId requires a non-empty session id and stable agentId";
  }
  return undefined;
}

export function exactSessionResultError(
  expectedSessionId: unknown,
  result: { sessionId?: unknown } | undefined,
): string | undefined {
  if (
    expectedSessionId !== undefined &&
    result?.sessionId !== expectedSessionId
  ) {
    return "command acknowledgement session mismatch; outcome for the requested session is unconfirmed";
  }
  return undefined;
}

function getIdentityDbLazy(): Promise<Client> {
  return getConversationStore();
}

interface QueueMutationInput {
  project: string;
  now: number;
  request: CommandQueueMutationRequest;
}

interface QueueMutationWireResponse {
  status: number;
  body: Record<string, unknown>;
}

type QueueReadWireResponse =
  | CommandQueueSnapshot
  | {
  events: CommandQueueTransition[];
  nextSeq: number;
  latestSeq: number;
  gap: boolean;
};

interface QueueReadInput {
  project: string;
  name?: string;
  agentId?: string;
  expectedSessionId?: string;
  requester?: DaemonIpcCaller;
  eventsAfter?: number;
  clientMessageId?: string;
}

export const gatewayCaller: DaemonIpcCaller = {
  name: "Nexus Gateway",
  project: "default",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human",
  tier: "admin",
};

export interface ConversationQueueDeps {
  env?: NodeJS.ProcessEnv;
  /** Explicit direct-store seam for unit tests; production never opens this client. */
  getWriteDb?: () => Promise<Client>;
  /** Gateway-owned human-cookie store; never used for queue/runtime rows. */
  getIdentityDb?: () => Promise<Client>;
  /** Test seam for the daemon-owned atomic mutation RPC. */
  daemonQueueMutation?: (
    input: QueueMutationInput,
  ) => Promise<QueueMutationWireResponse>;
  /** Test seam for daemon-owned queue snapshots and reconnect transitions. */
  daemonQueueRead?: (input: QueueReadInput) => Promise<QueueReadWireResponse>;
  /** Test seam for daemon IPC query calls. */
  daemonQuery?: typeof callDaemonQuery;
  /** Gateway canonical DB getter for resolving device target resources. */
  canonicalDb?: () => Client | Promise<Client>;
  /** Injected direct-DB fixture only. Production observation belongs to the daemon adapter. */
  observeTurn?: (sessionId: string) => NonNullable<CommandQueueSnapshot["observation"]>;
  nexusHome?: string;
  now?: () => number;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens. */
  verifyLocalOperatorToken?: GatewayIdentityDeps["verifyLocalOperatorToken"];
  /** Optional Core device-authority sync client for pending reduction reconciliation. */
  syncDeviceAuthority?: DeviceAuthoritySync;
  /** Process-local peer link manager for Owner-link remote queue snapshot proxying. */
  peerLinks?: () => PeerLinkManager | undefined;
  /** Verified home-side delegated peer caller context (Owner-only). */
  peerAuth?: PeerHomeAuthorizedContext;
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

export async function authorizedProject(
  request: Request,
  deps: ConversationQueueDeps,
  requiredDeviceScope: DevicePrincipalScope = "operate",
): Promise<{ project: string; requester: DaemonIpcCaller; caller: GatewayCallerIdentity } | Response> {
  if (deps.peerAuth) {
    if (deps.peerAuth.linkMode !== "owner") {
      return json({ error: "queue operations are restricted to owner links" }, 403);
    }
    const caller = deps.peerAuth.caller;
    return {
      project: caller.project,
      requester: {
        name: caller.name,
        project: caller.project,
        ...(caller.sessionId ? { sessionId: caller.sessionId } : {}),
        ...(caller.runtimeId ? { runtimeId: caller.runtimeId } : {}),
        kind: caller.kind as DaemonIpcCaller["kind"],
        locality: caller.locality,
        access: "peer:owner",
        ...(caller.principalId ? { principalId: caller.principalId } : {}),
        tier: caller.tier as DaemonIpcCaller["tier"],
      },
      caller,
    };
  }
  const mode = webAuthModeFromEnv(deps.env ?? process.env);
  const token = parseCookies(request.headers.get("cookie")).get("nexus_human");
  const identityDb = deps.getIdentityDb ?? deps.getWriteDb ?? getIdentityDbLazy;
  if (token) {
    const db = await identityDb();
    const cookieIdentity = await currentHuman(token, { db, now: deps.now }).catch(() => null);
    if (cookieIdentity) {
      // A cookie row cannot choose a different account principal or project.
      const account = await db.execute({
        sql: "SELECT project FROM gateway_human_user WHERE client_key = ? AND human_user_id = ?",
        args: [cookieIdentity.clientKey!, cookieIdentity.humanUserId],
      });
      let consistent = false;
      try {
        consistent =
          account.rows.length === 1 &&
          account.rows[0]?.project === cookieIdentity.project &&
          principalIdForHumanUserId(cookieIdentity.humanUserId) ===
            cookieIdentity.principalId;
      } catch {
        /* Malformed stored account identity is not requester evidence. */
      }
      if (!consistent) return json({ error: "invalid requester identity" }, 401);
    }
  }

  const resolved = await resolveGatewayCaller(
    request,
    {
      authMode: mode,
      db: identityDb,
      canonicalDb: deps.canonicalDb,
      now: deps.now,
      verifyLocalOperatorToken: deps.verifyLocalOperatorToken,
    },
    { rejectInvalidExplicit: true, requireIdentity: true },
  );
  if ("rejection" in resolved) return resolved.rejection;
  const identity = resolved.caller;
  if (!identity) return json({ error: "not logged in" }, 401);
  // T-1234: never guess what is calling. A principal without a kind and tier is not evidence.
  if (!identity.kind || !identity.tier) return json({ error: "caller kind is unknown" }, 401);
  const scopeDenied = deviceScopeFailureResponse(identity, requiredDeviceScope);
  if (scopeDenied) return scopeDenied;
  return { project: identity.project, requester: queueRequester(identity), caller: identity };
}

function queueRequester(identity: GatewayCallerIdentity): DaemonIpcCaller {
  if (identity.devicePrincipal) {
    return toDeviceDaemonIpcCaller(identity);
  }
  return {
    name: identity.name,
    project: identity.project,
    kind: identity.kind!,
    tier: identity.tier!,
    ...(identity.locality ? { locality: identity.locality } : {}),
    ...(identity.principalId ? { principalId: identity.principalId } : {}),
    ...(identity.clientKey
      ? { clientKey: identity.clientKey }
      : {
          ...(identity.sessionId ? { sessionId: identity.sessionId } : {}),
          ...(identity.runtimeId ? { runtimeId: identity.runtimeId } : {}),
        }),
  };
}

async function resolveDeviceQueueTargetAgentId(
  target: { agentId?: string; name?: string },
  deps: ConversationQueueDeps,
): Promise<string | undefined> {
  if (target.agentId?.trim()) return target.agentId.trim();
  const name = target.name?.trim();
  if (!name) return undefined;
  const dbGetter = deps.canonicalDb ?? deps.getIdentityDb ?? deps.getWriteDb;
  if (!dbGetter) return undefined;
  try {
    const db = await dbGetter();
    const byId = await db.execute({
      sql: "SELECT agent_id FROM identities_directory_v1 WHERE agent_id = ? OR name = ? LIMIT 1",
      args: [name, name],
    });
    const row = byId.rows[0];
    if (row && typeof row.agent_id === "string" && row.agent_id.trim()) {
      return row.agent_id.trim();
    }
  } catch {
    // Fail closed if target agent cannot be resolved.
  }
  return undefined;
}

/**
 * T-1234: the daemon caller for a queue read or mutation. A paired device is forwarded as its own
 * evidence. A human is the operator of this Gateway and keeps today's local-operator mapping under
 * its own name. Anything else (agent, script, app) is forwarded as itself, so the daemon's
 * operator-only check refuses it instead of seeing the operator.
 */
function queueIpcCaller(requester: DaemonIpcCaller, project: string): DaemonIpcCaller {
  if (requester.deviceAuthority) return requester;
  if (requester.kind === "human") {
    return { ...gatewayCaller, name: requester.name || "operator", project };
  }
  return requester;
}

async function daemonQueueMutation(
  input: QueueMutationInput,
  requester: DaemonIpcCaller,
  deps: ConversationQueueDeps,
): Promise<QueueMutationWireResponse> {
  if (deps.daemonQueueMutation) return deps.daemonQueueMutation(input);
  const queryFn = deps.daemonQuery ?? callDaemonQuery;
  const ipcCaller = queueIpcCaller(requester, input.project);
  return queryFn<QueueMutationWireResponse>(
    "local.sessionQueue.mutate",
    input,
    ipcCaller,
    {
      ...(deps.nexusHome ? { nexusHome: deps.nexusHome } : {}),
    },
  );
}

async function daemonQueueRead(
  input: QueueReadInput,
  requester: DaemonIpcCaller,
  deps: ConversationQueueDeps,
): Promise<QueueReadWireResponse> {
  if (deps.daemonQueueRead) return deps.daemonQueueRead(input);
  const queryFn = deps.daemonQuery ?? callDaemonQuery;
  const ipcCaller = queueIpcCaller(requester, input.project);
  return queryFn<QueueReadWireResponse>(
    "local.sessionQueue.read",
    input,
    ipcCaller,
    {
      ...(deps.nexusHome ? { nexusHome: deps.nexusHome } : {}),
    },
  );
}

type QueueTarget = {
  name?: string;
  agentId?: string;
  expectedSessionId?: string;
};

function targetFromUrl(request: Request): QueueTarget | Response {
  const url = new URL(request.url);
  const name = url.searchParams.get("name")?.trim();
  const agentId = url.searchParams.get("agentId")?.trim() || undefined;
  const expectedSessionId = url.searchParams.has("expectedSessionId")
    ? url.searchParams.get("expectedSessionId")!
    : undefined;
  if (
    expectedSessionId !== undefined &&
    (!expectedSessionId.trim() ||
      !agentId ||
      url.searchParams.getAll("expectedSessionId").length !== 1 ||
      url.searchParams.getAll("agentId").length !== 1)
  ) {
    return json(
      {
        error: "expectedSessionId requires a non-empty session id and stable agentId",
      },
      400,
    );
  }
  if (!name && !agentId) {
    return json({ error: "name or agentId is required" }, 400);
  }
  return {
    ...(name ? { name } : {}),
    ...(agentId ? { agentId } : {}),
    ...(
    expectedSessionId !== undefined ? { expectedSessionId } : {}),
  };
}

function isResponse(value: unknown): value is Response {
  return value instanceof Response;
}

function queueState(status: string, startedAt?: unknown): CommandQueueState {
  switch (status) {
    case "pending":
      return CommandQueueState.Queued;
    case "claimed":
      return startedAt == null
        ? CommandQueueState.Claimed
        : CommandQueueState.Started;
    case "done":
      return CommandQueueState.Completed;
    case "error":
      return CommandQueueState.Failed;
    case "cancelled":
      return CommandQueueState.Cancelled;
    default:
      return CommandQueueState.Failed;
  }
}

function parseObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string") return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function nullableNumber(value: unknown): number | undefined {
  return value == null ? undefined : Number(value);
}

function errorMessage(raw: unknown): string | undefined {
  const value = parseObject(raw);
  return typeof value.message === "string" ? value.message : undefined;
}

function mutationErrorBody(
  body: Partial<CommandQueueMutationRequest>,
  error: string,
): Record<string, unknown> {
  return {
    ...(body.clientMutationId
      ? { clientMutationId: body.clientMutationId }
      : {}),
    ...(body.commandId ? { commandId: body.commandId } : {}),
    error,
  };
}

function mutationError(
  body: Partial<CommandQueueMutationRequest>,
  error: string,
  status: number,
): Response {
  return json(mutationErrorBody(body, error), status);
}

function canonicalMutationRequest(
  body: CommandQueueMutationRequest,
  target: QueueTarget,
): string {
  return JSON.stringify({
    name: target.name,
    agentId: target.agentId ?? null,
    ...(target.expectedSessionId
      ? { expectedSessionId: target.expectedSessionId }
      : {}),
    action: body.action,
    commandId: body.commandId ?? null,
    expectedRevision: body.expectedRevision ?? null,
    text: body.text ?? null,
    commandIds: body.commandIds ?? [],
    expectedRevisions: [...(body.expectedRevisions ?? [])].sort((left, right) =>
      left.commandId.localeCompare(right.commandId),
    ),
  });
}

/** Hydrate the canonical session queue and persisted turn-active state. */
export async function handleConversationQueueGet(
  request: Request,
  deps: ConversationQueueDeps = {},
): Promise<Response> {
  const url = new URL(request.url);
  const requestedName = url.searchParams.get("name")?.trim();
  const hasRemoteHint =
    url.searchParams.has("node") ||
    Boolean(requestedName && parseQualifiedRemoteAddress(requestedName));
  if (!deps.peerAuth && hasRemoteHint) {
    const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
    if (!peerManager) {
      return json({ error: "queue operations are not supported on remote peer sessions" }, 501);
    }
    const auth = await authorizedProject(request, deps, "read");
    if (isResponse(auth)) return auth;
    const db = await Promise.resolve()
      .then(() => (deps.canonicalDb ?? getGatewayStore)())
      .catch(() => undefined);
    if (!db) {
      return json({ error: "queue operations are not supported on remote peer sessions" }, 501);
    }
    const remoteNode = url.searchParams.has("node")
      ? (url.searchParams.get("node") ?? "")
      : undefined;
    const remoteLookup = await resolveRemoteSessionTarget(db, {
      node: remoteNode,
      name: requestedName || undefined,
      agentId: url.searchParams.get("agentId")?.trim() || undefined,
      sessionId: url.searchParams.get("expectedSessionId")?.trim() || undefined,
    }).catch(() => null);
    if (!remoteLookup || "notFound" in remoteLookup) {
      return json({ error: "queue operations are not supported on remote peer sessions" }, 501);
    }
    if (peerManager.currentLinkMode(remoteLookup.target.node) !== "owner") {
      return json({ error: "queue operations are not supported on remote peer sessions" }, 501);
    }
    const originAuth = authorizeOriginRemoteSessionCaller(
      auth.caller,
      peerManager.localNodeName,
      "session.read",
    );
    if (!originAuth.ok) {
      return json({ error: originAuth.message }, originAuth.status);
    }
    return proxyRemoteSessionQueueSnapshot(
      peerManager,
      remoteLookup.target,
      originAuth.peerCaller,
      { clientMessageId: url.searchParams.get("clientMessageId") },
    );
  }
  const withPeerBinding = (res: Response): Response => {
    if (!deps.peerAuth || !res.ok) return res;
    const headers = new Headers(res.headers);
    headers.set("x-nexus-agent-id", deps.peerAuth.target.agentId);
    headers.set("x-nexus-session-id", deps.peerAuth.target.sessionId);
    headers.set("x-nexus-runtime-id", deps.peerAuth.target.runtimeId);
    return new Response(res.body, { status: res.status, headers });
  };
  const auth = await authorizedProject(request, deps, "read");
  if (isResponse(auth)) return auth;
  const clientMessageId = url.searchParams.get("clientMessageId");
  if (clientMessageId !== null) {
    if (!clientMessageId.trim() || Buffer.byteLength(clientMessageId, "utf8") > 256 || /\p{Cc}/u.test(clientMessageId)
      || !url.searchParams.get("agentId")?.trim()
      || !url.searchParams.get("expectedSessionId")?.trim()
      || url.searchParams.has("eventsAfter")) {
      return json({ error: "submission lookup requires a valid clientMessageId and exact session pair, without eventsAfter" }, 400);
    }
    const target = targetFromUrl(request);
    if (isResponse(target)) return target;
    if (auth.caller.devicePrincipal) {
      const agentId = await resolveDeviceQueueTargetAgentId(target, deps);
      if (!agentId || !isDeviceResourceAllowed(auth.caller.devicePrincipal, "agent", agentId)) {
        return json({ error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } }, 403);
      }
    }
    try {
      // Lookup is a daemon read, never an enqueue/retry or a viewport scan.
      return withPeerBinding(json(await daemonQueueRead({
        project: auth.project, requester: auth.requester, agentId: target.agentId, expectedSessionId: target.expectedSessionId,
        clientMessageId,
      }, auth.requester, deps)));
    } catch (error) {
      return daemonQueueErrorResponse(error, Boolean(target.expectedSessionId));
    }
  }
  if (url.searchParams.has("eventsAfter")) {
    if (auth.caller.devicePrincipal) {
      return json(
        { error: { code: "resource_not_granted", message: "global queue stream read is forbidden for owner devices" } },
        403,
      );
    }
    if (url.searchParams.has("expectedSessionId"))
      return json(
        {
          error: "eventsAfter is a global read and cannot select an exact lane",
        },
        400,
      );
    const afterSeq = Number(url.searchParams.get("eventsAfter"));
    if (!Number.isInteger(afterSeq) || afterSeq < 0) {
      return json({ error: "eventsAfter must be a non-negative integer" }, 400);
    }
    const filterPeerEvents = (payload: QueueReadWireResponse): QueueReadWireResponse => {
      if (!deps.peerAuth || !("events" in payload) || !Array.isArray(payload.events)) {
        return payload;
      }
      const allowedSessionId = deps.peerAuth.target.sessionId;
      return {
        ...payload,
        events: payload.events.filter((ev) => ev?.sessionId === allowedSessionId),
      };
    };
    try {
      return json(
        filterPeerEvents(
          await daemonQueueRead({ project: auth.project, requester: auth.requester, eventsAfter: afterSeq }, auth.requester, deps),
        ),
      );
    } catch (error) {
      return badGatewayResponse(error);
    }
  }
  const target = targetFromUrl(request);
  if (isResponse(target)) return target;
  if (auth.caller.devicePrincipal) {
    const agentId = await resolveDeviceQueueTargetAgentId(target, deps);
    if (!agentId || !isDeviceResourceAllowed(auth.caller.devicePrincipal, "agent", agentId)) {
      return json({ error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } }, 403);
    }
  }
  try {
    return withPeerBinding(json(
      await daemonQueueRead(
        {
          project: auth.project,
          requester: auth.requester,
          ...(target.name ? { name: target.name } : {}),
          ...(target.agentId ? { agentId: target.agentId } : {}),
          ...(target.expectedSessionId
            ? { expectedSessionId: target.expectedSessionId }
            : {}),
        },
        auth.requester,
        deps,
      ),
    ));
  } catch (error) {
    return daemonQueueErrorResponse(error, Boolean(target.expectedSessionId));
  }
}

/** Apply one compare-and-set mutation to the daemon-owned pending queue. */
export async function handleConversationQueuePost(
  request: Request,
  deps: ConversationQueueDeps = {},
): Promise<Response> {
  let body: CommandQueueMutationRequest;
  try {
    body = (await request.json()) as CommandQueueMutationRequest;
  } catch {
    return json({ error: "body must be JSON" }, 400);
  }
  const selectorError = exactSessionError(body);
  if (selectorError) return json({ error: selectorError }, 400);
  const remoteNodeField = (body as { node?: unknown }).node;
  if (
    remoteNodeField !== undefined ||
    (typeof body.name === "string" && Boolean(parseQualifiedRemoteAddress(body.name)))
  ) {
    return mutationError(body, "queue operations are not supported on remote peer sessions", 501);
  }
  if (!body.name?.trim() && !body.agentId) {
    return mutationError(body, "name or agentId is required", 400);
  }
  if (!body.clientMutationId?.trim()) {
    return mutationError(body, "clientMutationId is required", 400);
  }
  const target: QueueTarget = {
    ...(body.name?.trim() ? { name: body.name.trim() } : {}),
    ...(body.agentId ? { agentId: String(body.agentId) } : {}),
    ...(body.expectedSessionId
      ? { expectedSessionId: body.expectedSessionId }
      : {}),
  };
  const auth = await authorizedProject(request, deps, "operate");
  if (isResponse(auth)) return auth;
  const now = (deps.now ?? Date.now)();
  if (auth.caller.devicePrincipal) {
    if (body.action !== CommandQueueAction.Cancel) {
      return json(
        { error: { code: "operate_action_not_granted", message: "owner device queue mutation only permits cancel" } },
        403,
      );
    }
    const opCheck = checkDeviceOperateGrant(auth.caller.devicePrincipal, "stop", now);
    if (!opCheck.ok) {
      return json({ error: { code: opCheck.code, message: opCheck.message } }, 403);
    }
    const targetAgentId = await resolveDeviceQueueTargetAgentId(target, deps);
    if (!targetAgentId || !isDeviceResourceAllowed(auth.caller.devicePrincipal, "agent", targetAgentId)) {
      return json(
        { error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } },
        403,
      );
    }
    const dbGetter = deps.canonicalDb ?? deps.getIdentityDb ?? deps.getWriteDb;
    if (dbGetter) {
      const sync =
        deps.syncDeviceAuthority ??
        (deps.daemonQueueMutation || deps.daemonQuery
          ? undefined
          : createDaemonDeviceAuthoritySync({
              ...(deps.nexusHome ? { nexusHome: deps.nexusHome } : {}),
            }));
      try {
        await reconcilePendingCoreDeviceAuthoritySync(await dbGetter(), sync);
      } catch (error) {
        if (error instanceof DeviceStoreError) {
          return json({ error: { code: error.code, message: error.message } }, error.status);
        }
        return json(
          { error: { code: "device_authority_sync_failed", message: "daemon device authority sync failed" } },
          503,
        );
      }
    }
  }
  try {
    const result = await daemonQueueMutation(
      { project: auth.project, now, request: body },
      auth.requester,
      deps,
    );
    const resultError =
      result.status >= 200 && result.status < 300
        ? exactSessionResultError(body.expectedSessionId, result.body)
        : undefined;
    if (resultError) return mutationError(body, resultError, 502);
    return json(result.body, result.status);
  } catch (error) {
    if (target.expectedSessionId && isSessionNotRetainedError(error)) {
      return json(
        {
          ...(body.clientMutationId
            ? { clientMutationId: body.clientMutationId }
            : {}),
          ...(body.commandId ? { commandId: body.commandId } : {}),
          error: {
            code: SESSION_NOT_RETAINED_CODE,
            message: SESSION_NOT_RETAINED_MESSAGE,
          },
        },
        410,
      );
    }
    return mutationError(
      body,
      error instanceof Error ? error.message : String(error),
      502,
    );
  }
}

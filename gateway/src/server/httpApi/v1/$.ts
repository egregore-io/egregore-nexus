// TanStack Start catch-all SERVER ROUTE mounting the public HTTP API under
// `/api/v1/*`. This file is the ONLY framework-coupled part of the public API: it
// adapts the framework `Request` into the plain `ApiRequest` shape and writes the
// router's `{ status, body }` back as a framework `Response`. All the logic —
// routing, auth, validation, dispatch, error mapping — lives in the
// framework-agnostic, fully-tested `@server/api/router` (`handle`).
//
// Cookie→caller wiring: each request reads the `nexus_human` cookie, resolves it
// via `currentHuman`, and carries that identity into both the Message Post
// sender and command-intent writes. No cookie / unknown cookie → existing
// behavior (no caller) for routes that require one.

import { randomUUID } from "node:crypto";
import { readLiveCgroupAgentMemoryBytes } from "@server/api/adminMemoryUsage";
import { handle } from "@server/api/router";
import { canonicalApiPath } from "@server/api/canonicalPath";
import type { ApiRequest, ReadDbGetter } from "@server/api/router";
import {
  GatewayError,
  type CommandIntentSender,
  type HookDiagnosticsReader,
  type MessagePostSender,
  type PrincipalScope,
  type SourceRegistryReader,
} from "@server/api/http";
import { createReadDb, type ReadDb } from "@drizzle/client";
import {
  BearerTokenError,
  issueBearerToken,
  issueOperatorBearerToken,
  refreshBearerToken,
  revokeBearerToken,
} from "@server/identity/bearer";
import type { GatewayCallerIdentity } from "@server/api/http";
import { daemonIpcCallerFor } from "@server/api/daemonQueryCaller";
import { authorize, type Action } from "@server/permissions/authorize";
import { Kind, Locality, Tier, type RuntimeSubagentSummary } from "@shared/types";
import { gatewayNowStore } from "@server/now/index";
import type { GatewayNowStore } from "@server/now/nowStore.mjs";
import {
  isLocalOperatorCaller,
  localOperatorCaller,
  isLocalOperatorWebAuthMode,
  requiresHumanLogin,
  webAuthModeFromEnv,
  type WebAuthMode,
} from "@server/auth/webAuthMode";
import { createConversationStore } from "@server/conversation/store";
import { getGatewayStore } from "@server/store/client";
import {
  gatewayProjectionStatus,
  gatewayStorageStatus,
  type GatewayProjectionStatus,
  type GatewayProjectionStorageStatus,
} from "@server/projection/service";
import {
  createCommandIngressSender,
  type CommandIngressSenderOptions,
} from "@server/messagePost/commandIngress";
import {
  COMMAND_KINDS,
  assertLifecycleOperator,
  createCommandIngressSubmitter,
  daemonQueryCaller,
  type CommandIngressOptions,
} from "@server/command/ingress";
import {
  createHumanReadDeliveryMarker,
  type HumanReadDeliveryMarker,
} from "@server/delivery/humanRead";
import type { Client } from "@libsql/client";
import {
  bindProvenSocketCaller,
  currentSocketLocality,
  hasForwardedProxyHeaders,
  isLoopbackRequestUrl,
  isLoopbackSocketAddress,
  resolveGatewayCaller,
} from "@server/auth/requestIdentity";
import {
  resolveDaemonReplyTarget,
  type ResolvedDaemonReplyTarget,
  type ResolvedLocalCaller,
} from "@server/daemon/ipc";
import { makeAcpAuthorizer } from "@server/acp/authority";
import { makeAcpContextOwnerResolver } from "@server/acp/contextOwner";
export { identityFromBearer, bearerFromAuthorization } from "@server/auth/requestIdentity";
import { handleSessionEvents, type SessionEventsDeps } from "@server/stream/sessionEvents";
import { handleMemberEvents } from "@server/stream/memberEvents";
import {
  handleLogsCatalogHttp,
  handleLogsHttpIngest,
  handleLogsHttpQuery,
  handleLogsSseStream,
} from "@server/logging/nexusLogsDb";
import type { GatewayChangeBus } from "@server/store/changeBus";
import { createDaemonSourceRegistry } from "@server/source/daemonRegistry";
import {
  gatewayHookDiagnostics,
  gatewayHookServiceStatus,
} from "@server/hooks/diagnostics";
import { gatewayTransportStates } from "@server/transport/registry";
import { gatewayPeerBusBridge, gatewayPeerLinkManager, gatewayPeerRelay } from "@server/peer/registry";
import type { PeerBusBridge } from "@server/peer/busBridge";
import type { PeerLinkManager } from "@server/peer/manager";
import type { PeerRelay } from "@server/peer/relay";
import { getPeerLink, isPeerAuthorizedForAgent } from "@server/peer/store";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteAgentDelete,
  proxyRemoteAgentLifecycleStatus,
  proxyRemoteAgentLifecycleSubmit,
  proxyRemoteAgentSpawn,
  proxyRemoteSessionAcpRequestRespond,
  proxyRemoteSessionAcpRequestsList,
  proxyRemoteSessionEvents,
  proxyRemoteSessionFacts,
  proxyRemoteSessionHistory,
  proxyRemoteSessionRecording,
  proxyRemoteSessionSwitchMode,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "@server/peer/sessionProxy";
import { gatewayRecordingReader, gatewayRecordingUnavailable, type RecordingReader, type HistoryQuery } from "@server/recording/registry";
import { RecordingError } from "@server/recording/config";
import {
  gatewayMcpHub,
  type HubBusReadTool,
  type HubCallerGrantCheck,
  type HubForwardGrantVerification,
  type McpHubClient,
} from "@server/mcp/hubClient";
import {
  createDbMcpAclStore,
  createDbMcpRoleResolver,
  recordMcpDenial,
  type McpAclStore,
  type McpRoleResolver,
} from "@server/mcp/acl";
import { browserMutationCsrfFailure } from "@server/auth/browserMutationAuth.mjs";
import { DaemonIpcError } from "@server/daemon/ipc";
import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "@server/daemon/ipcQuery.mjs";
import { boundAcpGrants, canAccessAcpTarget } from "@server/acp/authority";
import { isOperatorControlCaller } from "@server/permissions/authorize";
import { gatewayChangeBus } from "@server/store/changeBus";
import {
  QUEUE_MODEL_SWITCH,
  createSessionAcpBackend,
  parseSessionAcpState,
  projectSessionModels,
  parseAcpRequest,
  acpInitialization,
  acpError,
  ACP_READ_METHODS,
  NEXUS_SESSION_BACKGROUND_TASKS_LIST,
  type SessionAcpBackend,
} from "@server/acp/session";
import { gatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import { buildSessionModelFrame } from "@server/agui/sessionModels";
import {
  canonicalAgentAccessGrantsByAgentId,
  canonicalAgentSessionTarget,
  canonicalSessionModelReport,
  canonicalSessionRuntimeId,
} from "@server/read/canonical";
import {
  getSharedHookDecisionsClient,
  HOOK_DECISIONS_UNAVAILABLE,
  HookDecisionsUnavailableError,
  sanitizeHookRequestItem,
  type HookDecisionsClient,
} from "@server/hookDecisionsClient.mjs";
import type { AgentAccessGrantRow } from "@server/read/queries";
import {
  canObserveAgentSession,
  withAgentSessionBinding,
} from "../agui.observe";
import {
  handleDeviceRoutes,
  isDeviceAdminRoute,
  isDeviceAuthPublicRoute,
  isDeviceAuthRoute,
  isRemoteAccessSettingsRoute,
} from "@server/devices/routes";
import {
  abortableSseResponse,
  bindDeviceSseStream,
  checkDeviceOperateGrant,
  checkDevicePrincipalApiRoute,
  isDeviceResourceAllowed,
  isOwnerPasskeyCaller,
} from "@server/devices/auth";
import {
  createDaemonDeviceAuthoritySync,
  toDeviceDaemonIpcCaller,
  type DeviceAuthoritySync,
} from "@server/devices/coreSync";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "@server/devices/sessionHub";
import {
  DeviceStoreError,
  reconcilePendingCoreDeviceAuthoritySync,
  type RemoteAccessPolicyState,
} from "@server/devices/store";
import type { NodeSigningIdentity } from "@server/peer/nodeIdentity";
import type { TunnelRelay } from "@server/remote/tunnelRelay";
import { gatewayTunnelClient, gatewayTunnelRelay } from "@server/remote/registry";
import type { TunnelClient } from "@server/remote/tunnelClient";
import { inspectTunnelAuthHeaders, MAX_REQ_BODY_BYTES } from "@server/remote/tunnelProtocol";

/** Methods that may carry a JSON body. */
const BODY_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);
const MAX_ACP_RESPOND_BODY_BYTES = 48 * 1024;
/** Shared launch/lifecycle body ceiling matching the full launchConfig and tunnel cap (4 MiB). */
export const MAX_LAUNCH_BODY_BYTES = MAX_REQ_BODY_BYTES;
export const MAX_AGENT_LIFECYCLE_BODY_BYTES = MAX_LAUNCH_BODY_BYTES;
const ALLOWED_ELICITATION_ACTIONS = new Set(["accept", "decline", "cancel"]);

/** Agent launch route; reads bounded body via readBoundedUtf8Body after auth checks. */
function isAgentLaunchPostPath(path: string, method: string): boolean {
  return method.toUpperCase() === "POST" && path.replace(/\/+$/, "") === "/api/v1/agents";
}

/** Operator lifecycle submit/status and role launch-config update; identity is checked before the body or target is read. */
function isAgentLifecyclePath(path: string): boolean {
  return /^\/api\/v1\/agents\/[^/]+\/(?:lifecycle(?:\/[^/]+)?|recovery|launch-config)$/.test(path.replace(/\/+$/, ""));
}

function isAcpRequestRespondPath(path: string, method: string): boolean {
  return (
    method.toUpperCase() === "POST" &&
    /^\/api\/v1\/sessions\/[^/]+\/acp-requests\/[^/]+\/respond$/.test(path)
  );
}

/** Operator auto-approve toggle; reads bounded body via readBoundedUtf8Body after auth checks. */
function isAgentAutoApprovePutPath(path: string, method: string): boolean {
  return (
    method.toUpperCase() === "PUT" &&
    /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/.test(path.replace(/\/+$/, ""))
  );
}

/** Operator per-agent proxy toggle; reads bounded body via readBoundedUtf8Body after auth checks. */
function isAgentProxyPutPath(path: string, method: string): boolean {
  return (
    method.toUpperCase() === "PUT" &&
    /^\/api\/v1\/agents\/[^/]+\/proxy$/.test(path.replace(/\/+$/, ""))
  );
}

function metadataDaemonErrorResponse(error: unknown, fallbackMessage: string): Response {
  const ipcCode =
    error instanceof DaemonIpcError
      ? error.code
      : error && typeof error === "object" && "code" in error
        ? (error as { code?: unknown }).code
        : undefined;
  const message =
    error instanceof Error && error.message.trim().length > 0
      ? error.message
      : fallbackMessage;
  if (ipcCode === -32003 || ipcCode === 404) {
    return json({ error: { code: "not_found", message } }, 404);
  }
  if (ipcCode === -32015 || ipcCode === -32001 || ipcCode === 403) {
    return json({ error: { code: "forbidden", message } }, 403);
  }
  if (ipcCode === -32602 || ipcCode === 400) {
    return json({ error: { code: "bad_request", message } }, 400);
  }
  if (ipcCode === -32012 || ipcCode === 409) {
    return json({ error: { code: "conflict", message } }, 409);
  }
  if (ipcCode === -32014 || ipcCode === 412) {
    return json({ error: { code: "precondition_failed", message } }, 412);
  }
  if (ipcCode === 503 || error instanceof DaemonIpcError) {
    return json({ error: { code: "daemon_unavailable", message } }, 503);
  }
  return json({ error: { code: "bad_gateway", message: fallbackMessage } }, 502);
}

/** Local-only structured log ingest; reads bounded body inside handleLogsHttpIngest after auth checks. */
function isLogsIngestPostPath(path: string, method: string): boolean {
  return method.toUpperCase() === "POST" && path.replace(/\/+$/, "") === "/api/v1/logs";
}

/** Adapt the framework `Request` → the router's plain `ApiRequest`. */
async function toApiRequest(
  request: Request,
  options: { skipBody?: boolean } = {},
): Promise<ApiRequest> {
  const url = new URL(request.url);

  const query: Record<string, string | undefined> = {};
  for (const [k, v] of url.searchParams.entries()) query[k] = v;
  if (url.searchParams.getAll("expectedThreadId").length > 1) {
    // Reject duplicate conditional delete fences instead of silently keeping the last value.
    query.expectedThreadId = "";
  }
  if (isAgentLifecyclePath(url.pathname) && url.searchParams.getAll("sessionId").length > 1) {
    // Reject a duplicated exact-session status fence instead of keeping the last value.
    query.sessionId = "";
  }
  if (url.searchParams.getAll("node").length > 1) {
    // Reject duplicate remote node selectors instead of silently keeping the last value.
    query.node = "";
  }

  const headers: Record<string, string | undefined> = {};
  request.headers.forEach((value, key) => {
    headers[key.toLowerCase()] = value;
  });

  let body: unknown = undefined;
  let rawBody: string | undefined = undefined;
  if (!options.skipBody && BODY_METHODS.has(request.method.toUpperCase())) {
    const text = await request.text();
    if (text) {
      rawBody = text;
      try {
        body = JSON.parse(text);
      } catch {
        // Leave `body` undefined; per-route Zod validation reports the 400 with a
        // clear field-level message rather than a generic parse error.
        body = undefined;
      }
    }
  }

  return {
    method: request.method,
    path: url.pathname,
    query,
    headers,
    body,
    rawBody,
  };
}

// ── lazy, memoized read-DB getter ───────────────────────────────────────────────
// The read handle is built ONCE, on first use by a read handler — never eagerly
// per request. So `/health`, every write/op, and any request that fails
// auth/validation never construct it, and a read-DB misconfig can only ever
// affect actual read routes.
//
// Always the real daemon-IPC read client (`createReadDb()`); the gateway never opens the
// canonical store. There is no `USE_MOCK` seed branch: tests inject a seeded in-memory `db`
// getter via DI (`handle(req, { db, commands })`), so this runtime path is daemon-only.
let readDbPromise: Promise<ReadDb> | undefined;

function getReadDbLazy(): Promise<ReadDb> {
  if (!readDbPromise) {
    readDbPromise = Promise.resolve(createReadDb());
    // If construction fails, don't cache the rejection — let the next read retry
    // (for example, after the daemon restarts and publishes a new boot manifest) instead of
    // wedging every read.
    readDbPromise.catch(() => {
      readDbPromise = undefined;
    });
  }
  return readDbPromise;
}

const dbGetter: ReadDbGetter = () => getReadDbLazy();

// ── DI types for testability ──────────────────────────────────────────────────

export interface DispatchDeps {
  sendNowAvailable?: () => Promise<boolean>;
  agentAvatarAvailable?: () => Promise<boolean>;
  /** Best-effort daemon query returning live subagents keyed by runtimeId. */
  fetchRuntimeSubagents?: () => Promise<Record<string, RuntimeSubagentSummary[]>>;
  /** Best-effort daemon query returning recently finished subagents (T-1523). */
  fetchRecentSubagents?: (opts?: {
    agentId?: string;
    runtimeId?: string;
    limit?: number;
  }) => Promise<import("../../api/http").RecentSubagentSummary[]>;
  /** Typed daemon query seam for settings and authenticated canonical metadata backfill. */
  daemonQuery?: <T = unknown>(
    method: string,
    params: unknown,
    /** Required: pass the request's caller even when the type allows undefined (refused with 401). */
    caller: GatewayCallerIdentity | undefined,
  ) => Promise<T>;
  /** Getter for the write-capable webconsole DB (for currentHuman). */
  db: () => Promise<Client>;
  /** Optional read-view getter for tests; production uses the daemon read DB. */
  readDb?: ReadDbGetter;
  /** Canonical Gateway backend used by migrated REST reads. */
  canonicalDb?: () => Promise<Client> | Client;
  /** Stream transport seam; authorization and exact binding remain enforced by this route. */
  sessionEvents?: SessionEventsDeps;
  /** Process-local invalidation bus; tests may inject a private `GatewayChangeBus`. */
  changeBus?: GatewayChangeBus;
  /** Keepalive cadence for `GET /api/v1/members/events` in ms (test seam). */
  memberEventsHeartbeatMs?: number;
  /** Coalesce window for `GET /api/v1/members/events` in ms (test seam). */
  memberEventsDebounceMs?: number;
  /** Server-configured web auth facet; production resolves from process env. */
  authMode?: WebAuthMode;
  /** Optional local Gateway bus-token verifier for local CLI/MCP bridge requests. */
  verifyLocalIpcToken?: (token: string) => Promise<boolean>;
  /** Optional verifier for daemon-minted `nx_op_...` operator tokens. */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
  /** Optional local daemon client-key resolver for local CLI/MCP agent requests. */
  resolveLocalClientKey?: (clientKey: string) => Promise<ResolvedLocalCaller | null>;
  /** Optional verifier for Hub-forwarded bus read proofs (`x-nexus-hub-grant-proof`). */
  verifyHubForwardGrant?: (
    proof: string,
    tool: HubBusReadTool,
  ) => Promise<HubForwardGrantVerification>;
  /** Optional Hub grant checker for direct local-IPC bus reads (`x-nexus-client-key`). */
  checkHubToolGrant?: (
    agentId: string,
    providerId: string,
    toolId: string,
    origin?: "local" | "remote",
  ) => Promise<HubCallerGrantCheck>;
  /** Authoritative daemon reply-context resolver for implicit `{ verb: "reply" }` sends. */
  resolveReplyTarget?: (
    caller: GatewayCallerIdentity,
  ) => Promise<ResolvedDaemonReplyTarget | null>;
  /** Optional verified peer socket address for unit tests. */
  remoteAddress?: string | null;
  /** Require verified loopback socket provenance when local-IPC headers are presented. */
  requireLocalSocket?: boolean;
  /** Message Post sender; production defaults to command ingress, tests may inject a recorder. */
  messagePost?: MessagePostSender;
  /** Generic command sender; production defaults to command ingress, tests may inject a recorder. */
  commands?: CommandIntentSender;
  /** Typed daemon-owned notification-source identity view. */
  sourceRegistry?: SourceRegistryReader;
  /** Process-local read-only hook diagnostics; resolved per request after service startup. */
  hookDiagnostics?: () => HookDiagnosticsReader | undefined;
  /** Process-local read-only hook resilience status; resolved per request. */
  hookStatus?: () => {
    status: "ok" | "degraded";
    lastError: string | null;
    since: number | null;
    consecutiveFailures: number;
    pendingReceipts: number;
    abandonedReceipts?: number;
  } | undefined;
  /** Process-local read-only projection consumer status; resolved per request. */
  projectionStatus?: () => GatewayProjectionStatus | undefined;
  /** Process-local cached storage and retention diagnostics; resolved per request. */
  storageStatus?: () => GatewayProjectionStorageStatus | undefined;
  /** Process-local live transport host states; resolved for each capability request. */
  transportStates?: typeof gatewayTransportStates;
  /** Process-local peer link manager for `/api/v1/links` and remote session/bus routing. */
  peerLinks?: () => PeerLinkManager | undefined;
  /** Process-local peer bus bridge for cross-node DMs and shared threads. */
  peerBus?: () => PeerBusBridge | undefined;
  /** Process-local opt-in peer relay for NATed peer links. */
  peerRelay?: () => PeerRelay | undefined;
  /** Process-local remote tunnel relay. */
  tunnelRelay?: () => TunnelRelay | undefined;
  /** Process-owned recording service. Called only after exact-session authorization. */
  recording?: () => RecordingReader | undefined;
  /** Native ACP session state/configuration. No new agent or subscriber is opened. */
  sessionAcp?: SessionAcpBackend;
  /** Daemon hook-decisions relay client (T-118); production defaults to shared singleton. */
  hookDecisions?: HookDecisionsClient;
  /** Public notification signing secret; production falls back to `NEXUS_HMAC_SECRET`. */
  notifyHmacSecret?: string;
  /** Optional human read-receipt marker; production defaults to the daemon DB. */
  humanReads?: HumanReadDeliveryMarker;
  /** Raw daemon DB client for command-intent writes; tests inject an in-memory DB. */
  commandIngressDb?: () => Promise<Client> | Client;
  /** Command ingress tuning/test seams. */
  commandIngress?: Omit<CommandIngressOptions, "db">;
  /** Epoch-ms clock used for scoped REST bearer expiry and audit fields. */
  now?: () => number;
  /** Test seam for deterministic REST bearer token ids. */
  genId?: () => string;
  /** Test seam for deterministic REST bearer secrets. */
  randomSecret?: (prefix: string) => string;
  /** Per-machine MCP hub client for the `/mcp/providers` proxy; absent → those routes answer 503. */
  mcpHub?: () => McpHubClient | undefined;
  /** MCP ACL store; production (and default) is the Gateway DB behind `db`. */
  mcpAcl?: McpAclStore;
  /** Role lookup for `role:` ACL entries; default reads `agent_metadata` behind `db`. */
  mcpRoles?: McpRoleResolver;
  /** Optional node signing identity seam for device enrollment/auth tests. */
  nodeSigningIdentity?: () => NodeSigningIdentity;
  /** Optional override for remote_access gate in unit tests. */
  remoteAccessEnabled?: () => Promise<boolean> | boolean;
  /** Optional WebAuthn origin allowlist resolver for tests. */
  allowedWebAuthnOrigins?: (request: Request, policy: RemoteAccessPolicyState) => readonly string[];
  /** Optional Nexus home directory override for device and relay policy resolution. */
  nexusHome?: string;
  /** Optional live remote-device WS/SSE teardown registry. */
  deviceSessionHub?: DeviceSessionHub;
  /** Optional Core device-authority IPC sync client (defaulted in realDispatchDeps). */
  syncDeviceAuthority?: DeviceAuthoritySync;
  /** Optional outbound remote tunnel client status/policy hook. */
  tunnelClient?: () => TunnelClient | undefined;
  /** Gateway-primary RAM NowStore for synchronous Class A reads. */
  nowStore?: GatewayNowStore;
  fetchAgentMemoryBytes?: () => Promise<Record<string, number>>;
  proxyNexusHome?: string;
  proxyEnv?: NodeJS.ProcessEnv;
}

// ── lazy real webconsole DB (mirrors the lazy read-DB pattern) ────────────────
let writeDbPromise: Promise<Client> | undefined;
function getWriteDbLazy(): Promise<Client> {
  if (!writeDbPromise) {
    writeDbPromise = createConversationStore();
    writeDbPromise.catch(() => { writeDbPromise = undefined; });
  }
  return writeDbPromise;
}

const RUNTIME_SUBAGENTS_CACHE_TTL_MS = 1_500;

export function createCachedRuntimeSubagentsFetcher(
  fetchUncached: () => Promise<Record<string, RuntimeSubagentSummary[]>>,
  ttlMs: number = RUNTIME_SUBAGENTS_CACHE_TTL_MS,
  nowFn: () => number = Date.now,
): () => Promise<Record<string, RuntimeSubagentSummary[]>> {
  let cached: { value: Record<string, RuntimeSubagentSummary[]>; expiresAt: number } | null = null;
  let inflight: Promise<Record<string, RuntimeSubagentSummary[]>> | null = null;
  return async () => {
    const now = nowFn();
    if (cached && now < cached.expiresAt) {
      return cached.value;
    }
    if (inflight) {
      return inflight;
    }
    const pending = fetchUncached()
      .then((value) => {
        cached = { value, expiresAt: nowFn() + ttlMs };
        return value;
      })
      .catch(() => ({}))
      .finally(() => {
        if (inflight === pending) {
          inflight = null;
        }
      });
    inflight = pending;
    return pending;
  };
}

const cachedFetchRuntimeSubagents = createCachedRuntimeSubagentsFetcher(async () => {
  const result = await callDaemonQuery<{
    byRuntimeId?: Record<string, RuntimeSubagentSummary[]>;
  }>("local.runtime.subagents", {}, { timeoutMs: 250, caller: GATEWAY_SERVICE_IPC_CALLER });
  return result?.byRuntimeId && typeof result.byRuntimeId === "object"
    ? result.byRuntimeId
    : {};
});

const realDispatchDeps: DispatchDeps = {
  sendNowAvailable: async () =>
    (await callDaemonQuery<{ available?: unknown }>(
      "local.daemon.sendNowCapability", {}, { timeoutMs: 500, caller: GATEWAY_SERVICE_IPC_CALLER },
    ))?.available === true,
  agentAvatarAvailable: async () =>
    (await callDaemonQuery<{ available?: unknown }>(
      "local.daemon.agentAvatarCapability", {}, { timeoutMs: 500, caller: GATEWAY_SERVICE_IPC_CALLER },
    ))?.available === true,
  fetchRuntimeSubagents: cachedFetchRuntimeSubagents,
  fetchRecentSubagents: async (opts) => {
    try {
      const result = await callDaemonQuery<{
        subagents?: import("../../api/http").RecentSubagentSummary[];
      }>(
        "local.runtime.subagentsRecent",
        {
          ...(opts?.agentId ? { agentId: opts.agentId } : {}),
          ...(opts?.runtimeId ? { runtimeId: opts.runtimeId } : {}),
          ...(opts?.limit !== undefined ? { limit: opts.limit } : {}),
        },
        { timeoutMs: 250, caller: GATEWAY_SERVICE_IPC_CALLER },
      );
      return Array.isArray(result?.subagents) ? result.subagents : [];
    } catch {
      return [];
    }
  },
  daemonQuery: async <T = unknown>(
    method: string,
    params: unknown,
    caller: GatewayCallerIdentity | undefined,
  ): Promise<T> => {
    // T-1234 (2c): always the request's own principal; no admin stand-in for a missing caller.
    const ipcCaller = await daemonIpcCallerFor(caller);
    return callDaemonQuery<T>(method, params, { caller: ipcCaller });
  },
  syncDeviceAuthority: createDaemonDeviceAuthoritySync(),
  db: () => getWriteDbLazy(),
  canonicalDb: () => getGatewayStore(),
  sourceRegistry: createDaemonSourceRegistry(),
  hookDiagnostics: gatewayHookDiagnostics,
  hookStatus: gatewayHookServiceStatus,
  projectionStatus: gatewayProjectionStatus,
  storageStatus: gatewayStorageStatus,
  transportStates: gatewayTransportStates,
  peerLinks: gatewayPeerLinkManager,
  peerBus: gatewayPeerBusBridge,
  peerRelay: gatewayPeerRelay,
  tunnelRelay: gatewayTunnelRelay,
  mcpHub: gatewayMcpHub,
  resolveReplyTarget: resolveDaemonReplyTarget,
  recording: gatewayRecordingReader,
  tunnelClient: gatewayTunnelClient,
  nowStore: gatewayNowStore,
  fetchAgentMemoryBytes: async () => {
    const sessionToAgentId = new Map<string, string>();
    for (const m of gatewayNowStore.getMembers({ includeOffline: true })) {
      if (m.remote || !m.agentId) continue;
      if (m.sessionId) sessionToAgentId.set(m.sessionId, m.agentId);
    }
    return readLiveCgroupAgentMemoryBytes({ sessionToAgentId });
  },
  requireLocalSocket: true,
};

/** Server-only authority; shared by both Gateway bootstraps, never an HTTP identity endpoint. */
export const authorizeGatewayAcp = makeAcpAuthorizer(realDispatchDeps);
/** Server-only owner resolution over the same authority deps; flag-on alias wiring only. */
export const resolveGatewayAcpContextOwner = (storeInstanceId: () => Promise<string>) =>
  makeAcpContextOwnerResolver({ ...realDispatchDeps, storeInstanceId });

// ── dispatch factory ──────────────────────────────────────────────────────────

function hookDecisionsUnavailable(): Response {
  const { status, error } = HOOK_DECISIONS_UNAVAILABLE;
  return json({ error }, status);
}

/**
 * Build the per-request dispatch function.  Exported for unit testing via DI.
 * Production code uses `realDispatchDeps`; tests inject in-memory DBs.
 */
export function makeDispatch(deps: DispatchDeps) {
  const commandIngressOptions: CommandIngressSenderOptions = {
    ...deps.commandIngress,
    ...(deps.canonicalDb ? { ingressDb: deps.canonicalDb } : {}),
    ...(deps.commandIngressDb ? { db: deps.commandIngressDb } : {}),
  };
  const commands =
    deps.commands ??
    createCommandIngressSubmitter(commandIngressOptions);
  const messagePost =
    deps.messagePost ??
    createCommandIngressSender(commandIngressOptions);
  const mcpAcl = deps.mcpAcl ?? createDbMcpAclStore(deps.db, { now: deps.now });
  const mcpRoles = deps.mcpRoles ?? createDbMcpRoleResolver(deps.db);
  const humanReads =
    deps.humanReads ??
    createHumanReadDeliveryMarker(commandIngressOptions.db, {
      now: deps.now,
      nexusHome: deps.commandIngress?.nexusHome,
    });

  // Bounded in-memory operator lifecycle status tracker for `POST/GET /api/v1/agents/:id/lifecycle`.
  interface LifecycleRecord {
    commandId: string;
    agentId: string;
    sessionId: string;
    action: "restart" | "stop" | "resume";
    journalStatus: "pending" | "claimed" | "done" | "error";
    phase: "queued" | "waiting_for_idle" | "stopping" | "resuming" | "stopped" | "resumed" | "failed" | "unknown" | "cancelled";
    reason?: "busy" | "not_running" | "resume_failed" | "outcome_unconfirmed" | "external_holder" | "external_holder_ambiguous";
    detail?: string;
    createdAt: number;
    revision: number;
    seq: number;
  }
  const lifecycleJobs = new Map<string, LifecycleRecord>();
  const lifecycleIdemKeys = new Map<string, string>();
  let lifecycleSeq = 0;
  const rememberLifecycleJob = (rec: LifecycleRecord, idemKey?: string) => {
    lifecycleJobs.set(rec.commandId, rec);
    if (idemKey) lifecycleIdemKeys.set(idemKey, rec.commandId);
    if (lifecycleJobs.size > 256) {
      const oldest = lifecycleJobs.keys().next().value;
      if (oldest) {
        lifecycleJobs.delete(oldest);
        for (const [k, v] of lifecycleIdemKeys) {
          if (v === oldest) lifecycleIdemKeys.delete(k);
        }
      }
    }
  };

  return async function dispatch(
    request: Request,
    peerAuth?: PeerHomeAuthorizedContext,
  ): Promise<Response> {
    // One canonical path identity for identity, policy, edge handlers and the router. A path
    // with an empty interior segment has none and is refused before anything else reads it.
    const canonicalPath = canonicalApiPath(new URL(request.url).pathname);
    if (canonicalPath === null) {
      return json({ error: { code: "not_found", message: "no route" } }, 404);
    }
    if (peerAuth) {
      // Defense-in-depth: a remote peer caller must NEVER carry local-operator/admin authority.
      if (isLocalOperatorCaller(peerAuth.caller) || peerAuth.caller.tier === Tier.Admin) {
        return json(
          { error: { code: "forbidden", message: "peer-authorized caller cannot carry local-operator/admin authority" } },
          403,
        );
      }
    }
    const mode = deps.authMode ?? webAuthModeFromEnv(process.env);
    const socketLocality = currentSocketLocality();
    const isTunneled = Boolean(socketLocality?.remoteAddress?.startsWith("tunnel:"));
    if (!peerAuth) {
      const csrfFailure = browserMutationCsrfFailure(request, {
        enforce: !isLocalOperatorWebAuthMode(mode),
        tunneled: isTunneled,
        expectedOrigin: socketLocality?.tunnelPublicOrigin,
      });
      if (csrfFailure) return csrfFailure;
    }
    if (canonicalPath === "/api/v1/admin/desktop-owner") {
      // HTTP is only a wake-up. Neither the incoming headers/body nor the
      // HTTP response carry any operator authority or owner data.
      const id = request.headers.get("x-nexus-owner-request");
      const origin = new URL(request.url).origin;
      const local = deps.remoteAddress ?? socketLocality?.remoteAddress;
      if (peerAuth || request.method !== "POST" || !id || !/^[a-f0-9]{32}$/.test(id)
          || !isLocalOperatorWebAuthMode(mode) || !local || !isLoopbackSocketAddress(local)
          || socketLocality?.forwarded || isTunneled || hasForwardedProxyHeaders(request.headers)
          || !isLoopbackRequestUrl(request.url) || request.headers.has("authorization")
          || request.headers.has("cookie")) {
        return new Response(null, { status: 403 });
      }
      const options = { caller: GATEWAY_SERVICE_IPC_CALLER, nexusHome: deps.nexusHome };
      try {
        const signed = await callDaemonQuery<{
          method: string; origin: string; pathAndQuery: string; bodyBase64: string;
        }>("local.gateway.takeOwnerRequest", { id, origin }, options);
        const url = new URL(signed.pathAndQuery, origin);
        if (signed.origin !== origin || url.origin !== origin
            || url.pathname + url.search !== signed.pathAndQuery
            || !(isDeviceAdminRoute(url.pathname) || isRemoteAccessSettingsRoute(url.pathname)
              || url.pathname === "/api/v1/links" || url.pathname.startsWith("/api/v1/links/"))) {
          return new Response(null, { status: 403 });
        }
        const inner = new Request(url, {
          method: signed.method,
          headers: { "content-type": "application/json" },
          body: signed.bodyBase64 ? Uint8Array.from(Buffer.from(signed.bodyBase64, "base64")) : undefined,
          redirect: "error",
        });
        const response = await dispatch(bindProvenSocketCaller(inner, localOperatorCaller()));
        const body = await response.arrayBuffer();
        if (body.byteLength > 512 * 1024) return new Response(null, { status: 502 });
        await callDaemonQuery("local.gateway.finishOwnerRequest", {
          id, origin, status: response.status, bodyBase64: Buffer.from(body).toString("base64"),
        }, options);
        return new Response(null, { status: 204 });
      } catch {
        return new Response(null, { status: 403 });
      }
    }
    const skipBody = isAcpRequestRespondPath(canonicalPath, request.method)
      || isAgentLaunchPostPath(canonicalPath, request.method)
      || isAgentLifecyclePath(canonicalPath)
      || isAgentAutoApprovePutPath(canonicalPath, request.method)
      || isAgentProxyPutPath(canonicalPath, request.method)
      || isLogsIngestPostPath(canonicalPath, request.method);
    const apiReq = await toApiRequest(request, { skipBody });
    apiReq.path = canonicalPath;

    // ── cookie → _caller resolution ───────────────────────────────────────────
    // DI: command ingress for writes plus a LAZY read-only handle getter that
    // read handlers resolve only when needed.
    // These are REAL here; tests inject mocks through the same seams.
    // Both public probes return the same response for every caller. Resolving a
    // credential here would queue readiness behind the store before its timer starts.
    if (peerAuth) {
      apiReq.caller = peerAuth.caller;
    } else {
      const publicHealth = !isTunneled && apiReq.method === "GET"
        && (apiReq.path === "/api/v1/health" || apiReq.path === "/api/v1/health/live");
      const publicDeviceAuth = isDeviceAuthPublicRoute(apiReq.method, apiReq.path);
      const isDeviceAuthInfo = apiReq.method === "GET" && apiReq.path === "/api/v1/device-auth/info";
      if (isTunneled && !isDeviceAuthRoute(apiReq.path)) {
        const authCheck = inspectTunnelAuthHeaders(request.headers);
        if (authCheck.hasDisallowedAuth) {
          return json(
            {
              error: {
                code: "forbidden",
                message: "only owner device credentials are permitted over remote tunnel",
              },
            },
            403,
          );
        }
        if (!authCheck.hasDeviceCred) {
          return json(
            {
              error: {
                code: "unauthorized",
                message: "owner device authentication required over remote tunnel",
              },
            },
            401,
          );
        }
      }
      const hubClientForAuth = deps.mcpHub?.();
      const identity = (publicHealth || (publicDeviceAuth && !isDeviceAuthInfo)) ? { caller: undefined } : await resolveGatewayCaller(request, {
        ...deps,
        authMode: mode,
        verifyHubForwardGrant:
          deps.verifyHubForwardGrant ??
          (hubClientForAuth
            ? (proof, tool) => hubClientForAuth.verifyForwardGrant(proof, tool)
            : undefined),
        checkHubToolGrant:
          deps.checkHubToolGrant ??
          (hubClientForAuth
            ? (agentId, providerId, toolId, origin) =>
                hubClientForAuth.checkToolGrant(agentId, providerId, toolId, origin)
            : undefined),
      }, {
        rejectInvalidExplicit:
          isDeviceAuthInfo
            ? false
            : isTunneled
              || isCredentialManagementRoute(apiReq) || isSessionAcpRoute(apiReq) || isRelayAdminRoute(apiReq)
              || isDeviceAdminRoute(apiReq.path) || isDeviceAuthRoute(apiReq.path)
              || isRemoteAccessSettingsRoute(apiReq.path) || isAgentLifecyclePath(apiReq.path),
        requireIdentity:
          !isDeviceAuthInfo
          && !isBearerRefreshRoute(apiReq)
          && !isDeviceAuthRoute(apiReq.path)
          && !(isLocalOperatorWebAuthMode(mode) && isLocalLinkAdminPath(apiReq.path))
          && (isTunneled || requiresHumanLogin(apiReq.method, apiReq.path)),
        allowLocalIpc: !isTunneled && isLocalIpcBusRoute(apiReq),
      });
      if ("rejection" in identity) return identity.rejection;
      apiReq.caller = identity.caller;

      if (isTunneled && !isDeviceAuthRoute(apiReq.path)) {
        if (!apiReq.caller) {
          return json(
            {
              error: {
                code: "unauthorized",
                message: "owner device authentication required over remote tunnel",
              },
            },
            401,
          );
        }
        if (!apiReq.caller.devicePrincipal && !isOwnerPasskeyCaller(apiReq.caller)) {
          return json(
            {
              error: {
                code: "forbidden",
                message: "only owner device credentials are permitted over remote tunnel",
              },
            },
            403,
          );
        }
      }

      const tokenRoute = await handleBearerTokenRoute(apiReq, deps);
      if (tokenRoute) return tokenRoute;

      const deviceRoute = await handleDeviceRoutes(request, apiReq, apiReq.caller, {
        db: () => Promise.resolve().then(() => (deps.canonicalDb ?? deps.db)()),
        now: deps.now,
        nodeSigningIdentity: deps.nodeSigningIdentity,
        remoteAccessEnabled: deps.remoteAccessEnabled,
        allowedWebAuthnOrigins: deps.allowedWebAuthnOrigins,
        nexusHome: deps.nexusHome ?? deps.commandIngress?.nexusHome,
        deviceSessionHub: deps.deviceSessionHub,
        syncDeviceAuthority: deps.syncDeviceAuthority,
        tunnelClient: deps.tunnelClient,
        peerLinks: deps.peerLinks,
        isLocalAdmin: (req, caller) => isLocalLinkAdminRequest(req, caller, deps, mode),
      });
      if (deviceRoute) return deviceRoute;

      const deviceGate = checkDevicePrincipalApiRoute(
        apiReq.caller,
        apiReq.method,
        apiReq.path,
      );
      if (deviceGate) {
        return json(
          { error: { code: deviceGate.code, message: deviceGate.message } },
          deviceGate.status,
        );
      }

      // Operator lifecycle: an explicit human admin, before any body or target state is read.
      if (isAgentLifecyclePath(apiReq.path)) {
        try {
          assertLifecycleOperator(apiReq.caller);
        } catch (error) {
          const status = error instanceof GatewayError ? error.code : 403;
          return json({ error: { code: status === 401 ? "unauthorized" : "forbidden",
            message: error instanceof Error ? error.message : "agent lifecycle refused" } }, status);
        }
      }

      const policy = routePolicyFor(apiReq);
      if (policy.action) {
        const decision = authorize(apiReq.caller, policy.action, {
          localLinkAdmin: () => isLocalLinkAdminRequest(request, apiReq.caller, deps, mode),
        });
        if (!decision.allow) {
          if (decision.reason === "scope" && apiReq.caller && apiReq.path.startsWith("/api/v1/mcp/providers")) {
            await recordMcpDenial(mcpAcl, apiReq.caller, mcpProviderIdOf(apiReq), "provide", "scope");
          }
          return json({ error: { code: "forbidden", message: decision.message } }, decision.status);
        }
      }
      if (
        apiReq.caller?.devicePrincipal &&
        apiReq.method.toUpperCase() !== "GET" &&
        deps.syncDeviceAuthority
      ) {
        const deviceDb = deps.canonicalDb
          ? await Promise.resolve().then(() => deps.canonicalDb!())
          : await deps.db();
        try {
          await reconcilePendingCoreDeviceAuthoritySync(deviceDb, deps.syncDeviceAuthority);
        } catch (error) {
          if (error instanceof DeviceStoreError) {
            return json({ error: { code: error.code, message: error.message } }, error.status);
          }
          return json(
            {
              error: {
                code: "device_authority_sync_failed",
                message: "daemon device authority sync failed",
              },
            },
            503,
          );
        }
      }
    }

    if (isAgentLaunchPostPath(apiReq.path, apiReq.method)) {
      const bounded = await readBoundedUtf8Body(request, MAX_LAUNCH_BODY_BYTES);
      if (bounded.tooLarge) {
        return json({ error: { code: "payload_too_large", message: "launch payload exceeds 4 MiB" } }, 413);
      }
      if (bounded.text) {
        apiReq.rawBody = bounded.text;
        try {
          apiReq.body = JSON.parse(bounded.text);
        } catch {
          // Leave `body` undefined so per-route Zod validation reports the 400 clearly.
          apiReq.body = undefined;
        }
      }
    }

    if (
      isAgentLifecyclePath(apiReq.path) &&
      (apiReq.method.toUpperCase() === "POST" || apiReq.method.toUpperCase() === "PUT")
    ) {
      const bounded = await readBoundedUtf8Body(request, MAX_AGENT_LIFECYCLE_BODY_BYTES);
      if (bounded.tooLarge) {
        return json({ error: { code: "payload_too_large", message: "lifecycle payload exceeds 4 MiB" } }, 413);
      }
      try {
        apiReq.body = JSON.parse(bounded.text);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid JSON lifecycle body" } }, 400);
      }
    }

    if (apiReq.path === "/api/v1/permissions" && apiReq.method.toUpperCase() === "GET") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      const isAgentCaller =
        Boolean(apiReq.caller.agentId) || apiReq.caller.kind === Kind.Agent;
      const dp = apiReq.caller.devicePrincipal;
      if (isAgentCaller) {
        return json(
          { error: { code: "forbidden", message: "agents cannot read global pending permissions" } },
          403,
        );
      }
      if (dp) {
        if (!dp.scopes.has("read")) {
          return json(
            { error: { code: "scope_not_granted", message: "owner device lacks required scope: read" } },
            403,
          );
        }
      } else if (!isOperatorControlCaller(apiReq.caller)) {
        return json(
          { error: { code: "forbidden", message: "only operator or granted owner device can read global permissions" } },
          403,
        );
      }
      const query = new URL(request.url).searchParams;
      const filterAgentId = query.get("agentId")?.trim() || undefined;
      const filterSessionId = query.get("sessionId")?.trim() || undefined;
      const hookDecisions = deps.hookDecisions ?? getSharedHookDecisionsClient();
      // The cache is only true while the live subscription runs; otherwise ask the daemon.
      let rawItems: Record<string, unknown>[];
      try {
        rawItems = hookDecisions.isLive?.() && hookDecisions.listAllOpen
          ? hookDecisions.listAllOpen()
          : await hookDecisions.list();
      } catch (error) {
        if (!(error instanceof HookDecisionsUnavailableError)) throw error;
        return hookDecisionsUnavailable();
      }
      const filtered = rawItems
        .filter((item) => {
          if (filterAgentId && item.agentId !== filterAgentId) return false;
          if (filterSessionId && item.sessionId !== filterSessionId) return false;
          if (dp) {
            const itemAgentId = typeof item.agentId === "string" ? item.agentId : "";
            if (!itemAgentId || !isDeviceResourceAllowed(dp, "agent", itemAgentId)) {
              return false;
            }
          }
          return true;
        })
        .map((item) => sanitizeHookRequestItem(item));
      return json({
        ok: true,
        items: filtered,
      });
    }

    const agentAutoApproveMatch = /^\/api\/v1\/agents\/([^/]+)\/permissions\/auto-approve$/.exec(apiReq.path);
    if (agentAutoApproveMatch && (apiReq.method.toUpperCase() === "GET" || apiReq.method.toUpperCase() === "PUT")) {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      let targetAgentId: string;
      try {
        targetAgentId = decodeURIComponent(agentAutoApproveMatch[1]!);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid agentId encoding" } }, 400);
      }
      if (!targetAgentId.trim()) {
        return json({ error: { code: "bad_request", message: "agentId is required" } }, 400);
      }
      if (apiReq.method.toUpperCase() === "GET") {
        const isAgentCaller =
          Boolean(apiReq.caller.agentId) || apiReq.caller.kind === Kind.Agent;
        const dp = apiReq.caller.devicePrincipal;
        const canRead =
          !isAgentCaller &&
          (dp
            ? dp.scopes.has("read") && isDeviceResourceAllowed(dp, "agent", targetAgentId)
            : isOperatorControlCaller(apiReq.caller));
        if (!canRead) {
          return json(
            { error: { code: "forbidden", message: "cannot read agent auto-approve setting" } },
            403,
          );
        }
        if (!deps.daemonQuery) {
          return json({ error: { code: "unavailable", message: "daemon query unavailable" } }, 503);
        }
        let fetched: unknown;
        try {
          fetched = await deps.daemonQuery(
            "metadata.get",
            { entity: "agent", id: targetAgentId },
            apiReq.caller,
          );
        } catch (error) {
          return metadataDaemonErrorResponse(error, "failed to read agent auto-approve setting");
        }
        if (!fetched || typeof fetched !== "object" || Array.isArray(fetched)) {
          return json(
            { error: { code: "bad_gateway", message: "invalid agent metadata response" } },
            502,
          );
        }
        const rawMeta = (fetched as { metadata?: unknown }).metadata;
        if (
          rawMeta !== undefined &&
          rawMeta !== null &&
          (typeof rawMeta !== "object" || Array.isArray(rawMeta))
        ) {
          return json(
            { error: { code: "bad_gateway", message: "invalid agent metadata payload" } },
            502,
          );
        }
        let enabled = true;
        if (rawMeta && typeof rawMeta === "object") {
          const parsed = rawMeta as Record<string, unknown>;
          if (Object.prototype.hasOwnProperty.call(parsed, "autoApprovePermissions")) {
            if (typeof parsed.autoApprovePermissions === "boolean") {
              enabled = parsed.autoApprovePermissions;
            }
          } else if (Object.prototype.hasOwnProperty.call(parsed, "auto_approve_permissions")) {
            if (typeof parsed.auto_approve_permissions === "boolean") {
              enabled = parsed.auto_approve_permissions;
            }
          }
        }
        return json({ ok: true, agentId: targetAgentId, autoApprovePermissions: enabled });
      }
      // PUT: operator-only; ANY agent caller (including self-toggle) is strictly refused 403.
      const isAgentCaller =
        Boolean(apiReq.caller.agentId) || apiReq.caller.kind === Kind.Agent;
      const dp = apiReq.caller.devicePrincipal;
      const operatorAllowed =
        !isAgentCaller &&
        (dp
          ? dp.scopes.has("operate") && isDeviceResourceAllowed(dp, "agent", targetAgentId)
          : isOperatorControlCaller(apiReq.caller));
      if (!operatorAllowed) {
        console.warn("[gateway.permissions] auto-approve toggle refused", {
          status: 403,
          targetAgentId,
          callerAgentId: apiReq.caller.agentId ?? null,
          credentialFacet: apiReq.caller.credentialFacet ?? null,
        });
        return json(
          {
            error: {
              code: "forbidden",
              message: "only operator may toggle auto-approve permissions",
            },
          },
          403,
        );
      }
      const bounded = await readBoundedUtf8Body(request, 4096);
      if (bounded.tooLarge) {
        return json({ error: { code: "payload_too_large", message: "payload too large" } }, 413);
      }
      let parsedBody: any;
      try {
        parsedBody = JSON.parse(bounded.text);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid JSON body" } }, 400);
      }
      if (typeof parsedBody?.enabled !== "boolean") {
        return json({ error: { code: "bad_request", message: "enabled must be a boolean" } }, 400);
      }
      if (!deps.daemonQuery) {
        return json({ error: { code: "unavailable", message: "daemon query unavailable" } }, 503);
      }
      try {
        await deps.daemonQuery(
          "metadata.set",
          {
            entity: "agent",
            id: targetAgentId,
            metadata: { autoApprovePermissions: parsedBody.enabled },
          },
          apiReq.caller,
        );
      } catch (error) {
        return metadataDaemonErrorResponse(error, "failed to update agent auto-approve setting");
      }
      gatewayChangeBus.publish("permissions");
      gatewayChangeBus.publish("fleet-roster");
      return json({
        ok: true,
        agentId: targetAgentId,
        autoApprovePermissions: parsedBody.enabled,
      });
    }

    const agentProxyMatch = /^\/api\/v1\/agents\/([^/]+)\/proxy$/.exec(apiReq.path);
    if (agentProxyMatch && (apiReq.method.toUpperCase() === "GET" || apiReq.method.toUpperCase() === "PUT")) {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      let targetAgentId: string;
      try {
        targetAgentId = decodeURIComponent(agentProxyMatch[1]!);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid agentId encoding" } }, 400);
      }
      if (!targetAgentId.trim()) {
        return json({ error: { code: "bad_request", message: "agentId is required" } }, 400);
      }
      if (apiReq.method.toUpperCase() === "GET") {
        const isAgentCaller =
          Boolean(apiReq.caller.agentId) || apiReq.caller.kind === Kind.Agent;
        const dp = apiReq.caller.devicePrincipal;
        const canRead =
          !isAgentCaller &&
          (dp
            ? dp.scopes.has("read") && isDeviceResourceAllowed(dp, "agent", targetAgentId)
            : isOperatorControlCaller(apiReq.caller));
        if (!canRead) {
          return json(
            { error: { code: "forbidden", message: "cannot read agent proxy setting" } },
            403,
          );
        }
        if (!deps.daemonQuery) {
          return json({ error: { code: "unavailable", message: "daemon query unavailable" } }, 503);
        }
        let fetched: unknown;
        try {
          fetched = await deps.daemonQuery(
            "metadata.get",
            { entity: "agent", id: targetAgentId },
            apiReq.caller,
          );
        } catch (error) {
          return metadataDaemonErrorResponse(error, "failed to read agent proxy setting");
        }
        if (!fetched || typeof fetched !== "object" || Array.isArray(fetched)) {
          return json(
            { error: { code: "bad_gateway", message: "invalid agent metadata response" } },
            502,
          );
        }
        const rawMeta = (fetched as { metadata?: unknown }).metadata;
        if (
          rawMeta !== undefined &&
          rawMeta !== null &&
          (typeof rawMeta !== "object" || Array.isArray(rawMeta))
        ) {
          return json(
            { error: { code: "bad_gateway", message: "invalid agent metadata payload" } },
            502,
          );
        }
        let enabled = true;
        if (rawMeta && typeof rawMeta === "object") {
          const parsed = rawMeta as Record<string, unknown>;
          if (Object.prototype.hasOwnProperty.call(parsed, "proxyEnabled")) {
            if (typeof parsed.proxyEnabled === "boolean") {
              enabled = parsed.proxyEnabled;
            }
          } else if (Object.prototype.hasOwnProperty.call(parsed, "proxy_enabled")) {
            if (typeof parsed.proxy_enabled === "boolean") {
              enabled = parsed.proxy_enabled;
            }
          }
        }
        return json({ ok: true, agentId: targetAgentId, proxyEnabled: enabled });
      }
      // PUT: operator-only; any agent caller is strictly refused 403.
      const isAgentCaller =
        Boolean(apiReq.caller.agentId) || apiReq.caller.kind === Kind.Agent;
      const dp = apiReq.caller.devicePrincipal;
      const operatorAllowed =
        !isAgentCaller &&
        (dp
          ? dp.scopes.has("operate") && isDeviceResourceAllowed(dp, "agent", targetAgentId)
          : isOperatorControlCaller(apiReq.caller));
      if (!operatorAllowed) {
        console.warn("[gateway.proxy] agent proxy toggle refused", {
          status: 403,
          targetAgentId,
          callerAgentId: apiReq.caller.agentId ?? null,
          credentialFacet: apiReq.caller.credentialFacet ?? null,
        });
        return json(
          {
            error: {
              code: "forbidden",
              message: "only operator may toggle agent proxy setting",
            },
          },
          403,
        );
      }
      const bounded = await readBoundedUtf8Body(request, 4096);
      if (bounded.tooLarge) {
        return json({ error: { code: "payload_too_large", message: "payload too large" } }, 413);
      }
      let parsedBody: any;
      try {
        parsedBody = JSON.parse(bounded.text);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid JSON body" } }, 400);
      }
      if (typeof parsedBody?.enabled !== "boolean") {
        return json({ error: { code: "bad_request", message: "enabled must be a boolean" } }, 400);
      }
      if (!deps.daemonQuery) {
        return json({ error: { code: "unavailable", message: "daemon query unavailable" } }, 503);
      }
      try {
        await deps.daemonQuery(
          "metadata.set",
          {
            entity: "agent",
            id: targetAgentId,
            metadata: { proxyEnabled: parsedBody.enabled },
          },
          apiReq.caller,
        );
      } catch (error) {
        return metadataDaemonErrorResponse(error, "failed to update agent proxy setting");
      }
      gatewayChangeBus.publish("fleet-roster");
      return json({
        ok: true,
        agentId: targetAgentId,
        proxyEnabled: parsedBody.enabled,
      });
    }

    const acpRequestsList = /^\/api\/v1\/sessions\/([^/]+)\/acp-requests$/.exec(apiReq.path);
    if (acpRequestsList && apiReq.method.toUpperCase() === "GET") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      let sessionId: string;
      try {
        sessionId = decodeURIComponent(acpRequestsList[1]!);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid sessionId encoding" } }, 400);
      }
      if (!sessionId.trim()) {
        return json({ error: { code: "bad_request", message: "sessionId is required" } }, 400);
      }
      const query = new URL(request.url).searchParams;
      if (query.getAll("node").length > 1) {
        return json({ error: { code: "bad_request", message: "invalid node parameter" } }, 400);
      }
      const agentId = query.has("agentId") ? (query.get("agentId") ?? "") : undefined;
      if (agentId !== undefined && (!agentId.trim() || query.getAll("agentId").length !== 1)) {
        return json({ error: { code: "bad_request", message: "invalid agentId parameter" } }, 400);
      }
      if (!deps.canonicalDb) {
        return json({ error: { code: "unavailable", message: "agent directory unavailable" } }, 503);
      }
      const canonicalDb = await Promise.resolve().then(() => deps.canonicalDb!());
      if (!peerAuth) {
        const remoteNode = query.has("node") ? (query.get("node") ?? "") : undefined;
        const remoteLookup = await resolveRemoteSessionTarget(canonicalDb, {
          node: remoteNode,
          sessionId,
          agentId: agentId || undefined,
        }).catch(() =>
          remoteNode !== undefined
            ? { notFound: `remote agent not found on node ${remoteNode}` }
            : null,
        );
        if (remoteLookup) {
          if ("notFound" in remoteLookup) {
            return json({ error: { code: "not_found", message: remoteLookup.notFound } }, 404);
          }
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            "session.hitl",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          return proxyRemoteSessionAcpRequestsList(peerManager, remoteLookup.target, originAuth.peerCaller);
        }
      }
      const target = await canonicalAgentSessionTarget(canonicalDb, {
        sessionId,
        ...(agentId ? { agentId, exact: true } : {}),
      }).catch(() => undefined);
      if (!target?.sessionId || target.sessionId !== sessionId) {
        return json({ error: { code: "not_found", message: "agent session not found" } }, 404);
      }
      const observedRuntimeId = await canonicalSessionRuntimeId(
        canonicalDb,
        target.owner.agentId,
        sessionId,
      ).catch(() => undefined);
      if (peerAuth) {
        const stillAllowed = await isPeerAuthorizedForAgent(canonicalDb, {
          peerNode: peerAuth.peerNode,
          agentId: target.owner.agentId,
          capability: "session.hitl",
          expectedGeneration: peerAuth.linkGeneration,
        }).catch(() => false);
        if (
          !stillAllowed ||
          peerAuth.operation !== "session.hitl" ||
          peerAuth.target.agentId !== target.owner.agentId ||
          peerAuth.target.sessionId !== sessionId
        ) {
          return json({ error: { code: "forbidden", message: "peer authorization target mismatch" } }, 403);
        }
        if (!observedRuntimeId) {
          return json(
            { error: { code: "runtime_unavailable", message: "observed home runtime evidence unavailable" } },
            409,
          );
        }
        if (observedRuntimeId !== peerAuth.target.runtimeId) {
          return json({ error: { code: "runtime_mismatch", message: "active home runtime changed" } }, 409);
        }
      } else {
        const grants = await canonicalAgentAccessGrantsByAgentId(canonicalDb, target.owner.agentId).catch(() => []);
        const permitted = boundAcpGrants(grants, apiReq.caller, false);
        if (!canObserveAgentSession(target.owner, apiReq.caller, permitted)) {
          return json({ error: { code: "forbidden", message: "agent session access required" } }, 403);
        }
      }
      const runtimeId = observedRuntimeId ?? target.runtimeId ?? sessionId;
      const hookDecisions = deps.hookDecisions ?? getSharedHookDecisionsClient();
      let items: Record<string, unknown>[] = [];
      try {
        const listed = await hookDecisions.list(sessionId);
        items = listed
          .filter(
            (item) =>
              item &&
              typeof item === "object" &&
              item.sessionId === sessionId &&
              item.runtimeId === runtimeId &&
              (!item.agentId || item.agentId === target.owner.agentId),
          )
          .map((item) => sanitizeHookRequestItem(item));
      } catch (error) {
        if (!(error instanceof HookDecisionsUnavailableError)) {
          throw error;
        }
        return withAgentSessionBinding(hookDecisionsUnavailable(), target, runtimeId);
      }
      return withAgentSessionBinding(
        json({
          agentId: target.owner.agentId,
          sessionId,
          runtimeId,
          items,
        }, 200),
        target,
        runtimeId,
      );
    }

    const acpRequestRespond = /^\/api\/v1\/sessions\/([^/]+)\/acp-requests\/([^/]+)\/respond$/.exec(apiReq.path);
    if (acpRequestRespond && apiReq.method.toUpperCase() === "POST") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      let sessionId: string;
      let requestId: string;
      try {
        sessionId = decodeURIComponent(acpRequestRespond[1]!);
        requestId = decodeURIComponent(acpRequestRespond[2]!);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid path encoding" } }, 400);
      }
      if (!sessionId.trim() || !requestId.trim()) {
        return json({ error: { code: "bad_request", message: "sessionId and requestId are required" } }, 400);
      }
      const query = new URL(request.url).searchParams;
      if (query.getAll("node").length > 1) {
        return json({ error: { code: "bad_request", message: "invalid node parameter" } }, 400);
      }
      const agentId = query.has("agentId") ? (query.get("agentId") ?? "") : undefined;
      if (agentId !== undefined && (!agentId.trim() || query.getAll("agentId").length !== 1)) {
        return json({ error: { code: "bad_request", message: "invalid agentId parameter" } }, 400);
      }
      if (!deps.canonicalDb) {
        return json({ error: { code: "unavailable", message: "agent directory unavailable" } }, 503);
      }
      const canonicalDb = await Promise.resolve().then(() => deps.canonicalDb!());
      if (!peerAuth) {
        const remoteNode = query.has("node") ? (query.get("node") ?? "") : undefined;
        const remoteLookup = await resolveRemoteSessionTarget(canonicalDb, {
          node: remoteNode,
          sessionId,
          agentId: agentId || undefined,
        }).catch(() =>
          remoteNode !== undefined
            ? { notFound: `remote agent not found on node ${remoteNode}` }
            : null,
        );
        if (remoteLookup) {
          if ("notFound" in remoteLookup) {
            return json({ error: { code: "not_found", message: remoteLookup.notFound } }, 404);
          }
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            "session.hitl",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          const bounded = await readBoundedUtf8Body(request, MAX_ACP_RESPOND_BODY_BYTES);
          if (bounded.tooLarge) {
            return json(
              { error: { code: "payload_too_large", message: "response payload exceeds 48 KiB limit" } },
              413,
            );
          }
          let parsed: unknown;
          try {
            parsed = JSON.parse(bounded.text);
          } catch {
            return json({ error: { code: "bad_request", message: "invalid JSON body" } }, 400);
          }
          const cleanBody = validateAcpRespondBody(parsed);
          if (!cleanBody) {
            return json({ error: { code: "bad_request", message: "invalid ACP request response payload" } }, 400);
          }
          return proxyRemoteSessionAcpRequestRespond(
            peerManager,
            remoteLookup.target,
            originAuth.peerCaller,
            requestId,
            cleanBody,
          );
        }
      }
      const target = await canonicalAgentSessionTarget(canonicalDb, {
        sessionId,
        ...(agentId ? { agentId, exact: true } : {}),
      }).catch(() => undefined);
      if (!target?.sessionId || target.sessionId !== sessionId) {
        return json({ error: { code: "not_found", message: "agent session not found" } }, 404);
      }
      const observedRuntimeId = await canonicalSessionRuntimeId(
        canonicalDb,
        target.owner.agentId,
        sessionId,
      ).catch(() => undefined);
      if (peerAuth) {
        const stillAllowed = await isPeerAuthorizedForAgent(canonicalDb, {
          peerNode: peerAuth.peerNode,
          agentId: target.owner.agentId,
          capability: "session.hitl",
          expectedGeneration: peerAuth.linkGeneration,
        }).catch(() => false);
        if (
          !stillAllowed ||
          peerAuth.operation !== "session.hitl" ||
          peerAuth.target.agentId !== target.owner.agentId ||
          peerAuth.target.sessionId !== sessionId
        ) {
          return json({ error: { code: "forbidden", message: "peer authorization target mismatch" } }, 403);
        }
        if (!observedRuntimeId) {
          return json(
            { error: { code: "runtime_unavailable", message: "observed home runtime evidence unavailable" } },
            409,
          );
        }
        if (observedRuntimeId !== peerAuth.target.runtimeId) {
          return json({ error: { code: "runtime_mismatch", message: "active home runtime changed" } }, 409);
        }
      } else if (apiReq.caller.devicePrincipal) {
        const dp = apiReq.caller.devicePrincipal;
        if (!isDeviceResourceAllowed(dp, "agent", target.owner.agentId)) {
          console.warn("[gateway.permissions] respond refused", {
            status: 403,
            code: "resource_not_granted",
            sessionId,
            requestId,
            agentId: target.owner.agentId,
          });
          return json(
            { error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } },
            403,
          );
        }
        if (!dp.scopes.has("operate")) {
          console.warn("[gateway.permissions] respond refused", {
            status: 403,
            code: "scope_not_granted",
            sessionId,
            requestId,
            agentId: target.owner.agentId,
          });
          return json(
            { error: { code: "scope_not_granted", message: "owner device lacks required scope: operate" } },
            403,
          );
        }
      } else {
        const grants = await canonicalAgentAccessGrantsByAgentId(canonicalDb, target.owner.agentId).catch(() => []);
        const writeGrants = boundAcpGrants(grants, apiReq.caller, true);
        if (!canAccessAcpTarget(target.owner, apiReq.caller, writeGrants, target.owner.ownerProject)) {
          console.warn("[gateway.permissions] respond refused", {
            status: 403,
            code: "forbidden",
            sessionId,
            requestId,
            agentId: target.owner.agentId,
          });
          return json({ error: { code: "forbidden", message: "agent session control access required" } }, 403);
        }
      }
      const bindingRuntimeId = peerAuth ? observedRuntimeId! : (observedRuntimeId ?? target.runtimeId ?? sessionId);
      const bounded = await readBoundedUtf8Body(request, MAX_ACP_RESPOND_BODY_BYTES);
      if (bounded.tooLarge) {
        return json(
          { error: { code: "payload_too_large", message: "response payload exceeds 48 KiB limit" } },
          413,
        );
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(bounded.text);
      } catch {
        return json({ error: { code: "bad_request", message: "invalid JSON body" } }, 400);
      }
      const cleanBody = validateAcpRespondBody(parsed);
      if (!cleanBody) {
        return json({ error: { code: "bad_request", message: "invalid ACP request response payload" } }, 400);
      }
      const hookDecisions = deps.hookDecisions ?? getSharedHookDecisionsClient();
      try {
        const result = await hookDecisions.respond(sessionId, requestId, cleanBody);
        if (result.status >= 400) {
          console.warn("[gateway.permissions] respond refused by broker", {
            status: result.status,
            sessionId,
            requestId,
            agentId: target.owner.agentId,
            body: result.body,
          });
        }
        return withAgentSessionBinding(json(result.body, result.status), target, bindingRuntimeId);
      } catch (error) {
        if (error instanceof HookDecisionsUnavailableError) {
          return json(
            {
              error: "hook_decisions_unavailable",
              message: error.message || "hook decisions daemon is unavailable",
            },
            503,
          );
        }
        return json(
          {
            error: "hook_decisions_unavailable",
            message: "hook decisions relay failed",
          },
          503,
        );
      }
    }

    const acpRoute = /^\/api\/v1\/sessions\/([^/]+)\/(config|models|acp)$/.exec(apiReq.path);
    if (acpRoute && ((apiReq.method === "GET" && acpRoute[2] !== "acp") || (apiReq.method === "POST" && acpRoute[2] === "acp"))) {
      if (!apiReq.caller) return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      const query = new URL(request.url).searchParams;
      if (query.getAll("node").length > 1) {
        return json({ error: { code: "bad_request", message: "invalid node parameter" } }, 400);
      }
      const agentId = query.get("agentId");
      const sessionId = decodeURIComponent(acpRoute[1]!);
      if (!agentId?.trim() || query.getAll("agentId").length !== 1 ||
          (query.has("expectedSessionId") && (query.getAll("expectedSessionId").length !== 1 || query.get("expectedSessionId") !== sessionId))) {
        return json({ error: { code: "bad_request", message: "ACP requires an exact agentId and matching session" } }, 400);
      }
      if (!deps.canonicalDb) return json({ error: { code: "unavailable", message: "agent directory unavailable" } }, 503);
      const canonicalDb = await Promise.resolve().then(() => deps.canonicalDb!());
      if (!peerAuth) {
        const remoteNode = query.has("node") ? (query.get("node") ?? "") : undefined;
        const remoteLookup = await resolveRemoteSessionTarget(canonicalDb, {
          node: remoteNode,
          sessionId,
          agentId,
        }).catch(() =>
          remoteNode !== undefined
            ? { notFound: `remote agent not found on node ${remoteNode}` }
            : null,
        );
        if (remoteLookup) {
          if ("notFound" in remoteLookup) {
            return json({ error: { code: "not_found", message: remoteLookup.notFound } }, 404);
          }
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const action = acpRoute[2] as "config" | "models" | "acp";
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            action === "acp" ? "session.prompt" : "session.read",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          return proxyRemoteSessionFacts(
            peerManager,
            remoteLookup.target,
            originAuth.peerCaller,
            action,
            apiReq.body,
          );
        }
      }
      const target = await canonicalAgentSessionTarget(canonicalDb, { agentId, sessionId, exact: true }).catch(() => undefined);
      if (!target?.sessionId) return json({ error: { code: "not_found", message: "exact agent session not found" } }, 404);
      const binding = { agentId, sessionId };
      const rpcMethodForWrite = typeof recordBody(apiReq)?.method === "string" ? String(recordBody(apiReq)?.method) : "";
      const write = apiReq.method === "POST"
        && !ACP_READ_METHODS.includes(rpcMethodForWrite as any)
        && rpcMethodForWrite !== NEXUS_SESSION_BACKGROUND_TASKS_LIST;
      const rawObservedRuntimeId = await canonicalSessionRuntimeId(
        canonicalDb,
        agentId,
        sessionId,
      ).catch(() => undefined);
      if (peerAuth) {
        const opOk = write
          ? peerAuth.operation === "session.prompt"
          : (peerAuth.operation === "session.read" || peerAuth.operation === "session.prompt");
        const stillAllowed = await isPeerAuthorizedForAgent(canonicalDb, {
          peerNode: peerAuth.peerNode,
          agentId,
          capability: write ? "session.prompt" : "session.read",
          expectedGeneration: peerAuth.linkGeneration,
        }).catch(() => false);
        if (!opOk || !stillAllowed || peerAuth.target.agentId !== agentId || peerAuth.target.sessionId !== sessionId) {
          return json({ error: { code: "forbidden", message: "peer authorization target mismatch" } }, 403);
        }
        if (!rawObservedRuntimeId) {
          return json(
            { error: { code: "runtime_unavailable", message: "observed home runtime evidence unavailable" } },
            409,
          );
        }
        if (rawObservedRuntimeId !== peerAuth.target.runtimeId) {
          return json({ error: { code: "runtime_mismatch", message: "active home runtime changed" } }, 409);
        }
      } else if (apiReq.caller.devicePrincipal) {
        const dp = apiReq.caller.devicePrincipal;
        if (!isDeviceResourceAllowed(dp, "agent", agentId)) {
          return json({ error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" } }, 403);
        }
        if (write) {
          const rawMethod = recordBody(apiReq)?.method;
          const rpcMethod = typeof rawMethod === "string" ? rawMethod.trim() : "";
          if (rpcMethod !== "session/cancel") {
            return json(
              {
                error: {
                  code: "operate_action_not_granted",
                  message: `ACP method '${rpcMethod}' is not a declared owner-device operate action`,
                },
              },
              403,
            );
          }
          const opCheck = checkDeviceOperateGrant(
            dp,
            "stop",
            (deps.now ?? Date.now)(),
          );
          if (!opCheck.ok) {
            return json({ error: { code: opCheck.code, message: opCheck.message } }, 403);
          }
        }
      } else {
        const grants = await canonicalAgentAccessGrantsByAgentId(canonicalDb, agentId).catch(() => []);
        const permitted = grants.filter(grant => grant.principalProject === apiReq.caller!.project && (!write || grant.role === "co_owner"));
        const queueSwitch = write && recordBody(apiReq)?.method === QUEUE_MODEL_SWITCH;
        const allowed = queueSwitch
          ? (apiReq.caller.agentId === agentId || apiReq.caller.sessionId === sessionId ||
            canAccessAcpTarget(target.owner, apiReq.caller, boundAcpGrants(grants, apiReq.caller, true), target.owner.ownerProject))
          : canObserveAgentSession(target.owner, apiReq.caller, permitted);
        if (!allowed) return json({ error: { code: "forbidden", message: "agent session access required" } }, 403);
      }
      const observedRuntimeId = peerAuth ? rawObservedRuntimeId! : (rawObservedRuntimeId ?? target.runtimeId);
      const bound = (body: unknown, status = 200) => withAgentSessionBinding(json(body, status), target, observedRuntimeId);
      const backend = deps.sessionAcp ?? createSessionAcpBackend(deps.commandIngress);
      if (apiReq.method === "GET") {
        try {
          const state = parseSessionAcpState(await backend.state(binding, apiReq.caller, request.signal), binding);
          if (acpRoute[2] !== "models") return bound(state);
          const report =
            state.backend === "headed"
              ? await canonicalSessionModelReport(canonicalDb, state.binding, deps.nowStore)
              : undefined;
          return bound(projectSessionModels(state, report));
        } catch (error) {
          const status = error instanceof DaemonIpcError ? (error.code === -32003 ? 404 : error.code === -32001 ? 403 : 503) : 502;
          return bound({ error: { code: "acp_state_unavailable", message: "native ACP state unavailable" } }, status);
        }
      }
      let id: string | number | null = null;
      try {
        const rpc = parseAcpRequest(apiReq.body, binding); id = rpc.id ?? null;
        const result = ACP_READ_METHODS.includes(rpc.method as any)
          ? (() => backend.state(binding, apiReq.caller!, request.signal).then(raw => {
            const state = parseSessionAcpState(raw, binding);
            return rpc.method === "initialize" ? acpInitialization(state) : state;
          }))()
          : backend.call(binding, rpc.method, rpc.params, apiReq.caller, request.signal);
        const value = await result;
        if (write && rpc.method !== "session/cancel") {
          void (async () => {
            try {
              const rawState = await backend.state(binding, apiReq.caller!, AbortSignal.timeout(5000));
              const stateObj =
                rawState && typeof rawState === "object" && !Array.isArray(rawState)
                  ? { ...(rawState as Record<string, unknown>) }
                  : undefined;
              const callObj =
                value && typeof value === "object" && !Array.isArray(value)
                  ? (value as Record<string, unknown>)
                  : undefined;
              if (stateObj) {
                if (callObj?.modelSwitch !== undefined && stateObj.modelSwitch === undefined) {
                  stateObj.modelSwitch = callObj.modelSwitch;
                }
                const parsed = parseSessionAcpState(stateObj, binding);
                const report =
                  parsed.backend === "headed"
                    ? await canonicalSessionModelReport(canonicalDb, parsed.binding, deps.nowStore).catch(() => undefined)
                    : undefined;
                const projected = projectSessionModels(parsed, report);
                gatewayPushEvents.publishSessionModel(
                  buildSessionModelFrame({
                    agentId,
                    sessionId,
                    runtimeId: parsed.binding.runtimeId,
                    projected,
                  }),
                );
                return;
              }
            } catch {
              // Fall back to invalidation so mounted sessionModel sources re-read.
            }
            gatewayPushEvents.invalidateSessionModel({
              agentId,
              sessionId,
              runtimeId: observedRuntimeId,
            });
          })();
        }
        if (rpc.id === undefined) return withAgentSessionBinding(new Response(null, { status: 204 }), target, observedRuntimeId);
        return bound({ jsonrpc: "2.0", id: rpc.id, result: value });
      } catch (error) {
        const response = acpError(error, id); return bound(response.body, response.status);
      }
    }

    const sessionEvents = /^\/api\/v1\/agent-sessions\/([^/]+)\/(events|history|recording)$/.exec(apiReq.path);
    if (apiReq.method === "GET" && sessionEvents) {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      if (!deps.canonicalDb) {
        return json({
          error: {
            code: "unavailable",
            message: "canonical agent session projection is unavailable",
          },
        }, 503);
      }
      const sessionId = decodeURIComponent(sessionEvents[1]!);
      const query = new URL(request.url).searchParams;
      if (query.getAll("node").length > 1) {
        return json({ error: { code: "bad_request", message: "invalid node parameter" } }, 400);
      }
      const expected = query.has("expectedSessionId")
        ? query.get("expectedSessionId")!
        : undefined;
      const agentId = query.get("agentId");
      const recordingRead = sessionEvents[2] !== "events";
      if (recordingRead && expected === undefined) {
        return json({ error: { code: "bad_request", message: "recording reads require exact agentId and expectedSessionId" } }, 400);
      }
      if (
        expected !== undefined &&
        (!expected.trim() ||
          expected !== sessionId ||
          !agentId?.trim() ||
          query.getAll("agentId").length !== 1 ||
          query.getAll("expectedSessionId").length !== 1)
      ) {
        return json(
          {
            error: {
              code: "bad_request",
              message:
                "exact session requires matching path and stable agentId",
            },
          },
          400,
        );
      }
      const canonicalDb = await Promise.resolve().then(() => deps.canonicalDb!());
      if (!peerAuth) {
        const remoteNode = query.has("node") ? (query.get("node") ?? "") : undefined;
        const remoteLookup = await resolveRemoteSessionTarget(canonicalDb, {
          node: remoteNode,
          sessionId,
          agentId: agentId ?? undefined,
        }).catch(() =>
          remoteNode !== undefined
            ? { notFound: `remote agent not found on node ${remoteNode}` }
            : null,
        );
        if (remoteLookup) {
          if ("notFound" in remoteLookup) {
            return json({ error: { code: "not_found", message: remoteLookup.notFound } }, 404);
          }
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            "session.read",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          const localGatewayUrl = (
            process.env.NEXUS_RECORDING_GATEWAY_URL?.trim() || new URL(request.url).origin
          ).replace(/\/+$/, "");
          if (sessionEvents[2] === "history") {
            const direction = query.get("direction") ?? "before";
            const rawLimit = query.get("limit") ?? "80";
            const cursor = query.get("cursor");
            if (!["cursor", "direction", "limit"].every(name => query.getAll(name).length <= 1) ||
                !/^[0-9]+$/.test(rawLimit) || Number(rawLimit) < 1 || Number(rawLimit) > 200 ||
                (direction !== "before" && direction !== "after") || (cursor !== null && (!cursor || cursor.length > 4096))) {
              return json({ error: { code: "bad_request", message: "invalid bounded history query" } }, 400);
            }
            return proxyRemoteSessionHistory(
              peerManager,
              remoteLookup.target,
              originAuth.peerCaller,
              { cursor, direction, limit: rawLimit },
              localGatewayUrl,
            );
          }
          const remoteLink = await getPeerLink(canonicalDb, remoteLookup.target.node).catch(() => undefined);
          if (sessionEvents[2] === "recording") {
            if (remoteLink?.mode === "talk") {
              return json(
                { error: { code: "forbidden", message: "raw terminal recordings are restricted to owner links" } },
                403,
              );
            }
            return proxyRemoteSessionRecording(
              peerManager,
              remoteLookup.target,
              originAuth.peerCaller,
              localGatewayUrl,
            );
          }
          if (remoteLink?.mode === "talk") {
            const requestedView = (query.get("view") ?? "agui").trim();
            if (requestedView !== "agui" && requestedView !== "nexus") {
              return json(
                { error: { code: "forbidden", message: "raw terminal stream is restricted to owner links" } },
                403,
              );
            }
          }
          return proxyRemoteSessionEvents(
            peerManager,
            remoteLookup.target,
            originAuth.peerCaller,
            {
              after: query.get("after"),
              replay: query.get("replay"),
              view: query.get("view"),
            },
            request.signal,
          );
        }
      }
      const target = await canonicalAgentSessionTarget(canonicalDb, {
        sessionId,
        ...(expected !== undefined ? { agentId: agentId!, exact: true } : {}),
      }).catch(() => undefined);
      if (!target?.sessionId) {
        return json({
          error: { code: "not_found", message: "agent session stream is not materialized" },
        }, 404);
      }
      const rawObservedRuntimeId = await canonicalSessionRuntimeId(
        canonicalDb,
        target.owner.agentId,
        sessionId,
      ).catch(() => undefined);
      if (peerAuth) {
        const stillAllowed = await isPeerAuthorizedForAgent(canonicalDb, {
          peerNode: peerAuth.peerNode,
          agentId: target.owner.agentId,
          capability: "session.read",
          expectedGeneration: peerAuth.linkGeneration,
        }).catch(() => false);
        if (
          !stillAllowed ||
          peerAuth.operation !== "session.read" ||
          peerAuth.target.agentId !== target.owner.agentId ||
          peerAuth.target.sessionId !== sessionId
        ) {
          return json({ error: { code: "forbidden", message: "peer authorization target mismatch" } }, 403);
        }
        if (!rawObservedRuntimeId) {
          return json(
            { error: { code: "runtime_unavailable", message: "observed home runtime evidence unavailable" } },
            409,
          );
        }
        if (rawObservedRuntimeId !== peerAuth.target.runtimeId) {
          return json({ error: { code: "runtime_mismatch", message: "active home runtime changed" } }, 409);
        }
        if (peerAuth.linkMode === "talk") {
          if (sessionEvents[2] === "recording") {
            return json(
              { error: { code: "forbidden", message: "raw terminal recordings are restricted to owner links" } },
              403,
            );
          }
          if (sessionEvents[2] === "events") {
            const requestedView = (query.get("view") ?? "agui").trim();
            if (requestedView !== "agui" && requestedView !== "nexus") {
              return json(
                { error: { code: "forbidden", message: "raw terminal stream is restricted to owner links" } },
                403,
              );
            }
          }
        }
      } else if (apiReq.caller.devicePrincipal) {
        const dp = apiReq.caller.devicePrincipal;
        if (!isDeviceResourceAllowed(dp, "agent", target.owner.agentId)) {
          return json({
            error: { code: "resource_not_granted", message: "agent resource is not granted to owner device" },
          }, 403);
        }
        if (sessionEvents[2] === "events") {
          const requestedView = (query.get("view") ?? "agui").trim();
          if (requestedView !== "agui" && requestedView !== "nexus") {
            return json({
              error: { code: "forbidden_for_device_read", message: "raw terminal stream is forbidden for owner devices" },
            }, 403);
          }
        }
      } else {
        let grants: AgentAccessGrantRow[] = [];
        if (!canObserveAgentSession(target.owner, apiReq.caller)) {
          grants = await canonicalAgentAccessGrantsByAgentId(canonicalDb, target.owner.agentId)
            .catch(() => []);
        }
        if (!canObserveAgentSession(target.owner, apiReq.caller, grants)) {
          return json({
            error: { code: "forbidden", message: "agent session owner required" },
          }, 403);
        }
      }
      const observedRuntimeId = peerAuth ? rawObservedRuntimeId! : (rawObservedRuntimeId ?? target.runtimeId);
      if (recordingRead) {
        const boundJson = (body: unknown, status: number) => withAgentSessionBinding(json(body, status), target, observedRuntimeId);
        let historyQuery: HistoryQuery | undefined;
        if (sessionEvents[2] === "history") {
          const direction = query.get("direction") ?? "before";
          const rawLimit = query.get("limit") ?? "80";
          const cursor = query.get("cursor");
          if (!["cursor", "direction", "limit"].every(name => query.getAll(name).length <= 1) ||
              !/^[0-9]+$/.test(rawLimit) || Number(rawLimit) < 1 || Number(rawLimit) > 200 ||
              (direction !== "before" && direction !== "after") || (cursor !== null && (!cursor || cursor.length > 4096))) {
            return boundJson({ error: { code: "bad_request", message: "invalid bounded history query" } }, 400);
          }
          historyQuery = { cursor, direction, limit: Number(rawLimit) };
        }
        const reader = deps.recording?.();
        if (!reader) return boundJson({ error: { code: gatewayRecordingUnavailable(), message: "recording service is unavailable" } }, 503);
        const binding = { gateway: reader.gateway, agentId: target.owner.agentId, sessionId: target.sessionId };
        try {
          const result = historyQuery ? await reader.history(binding, historyQuery, request.signal) : await reader.status(binding);
          return boundJson(result, 200);
        } catch (error) {
          const code = error instanceof RecordingError ? error.code : "recording_unavailable";
          const status = code === "invalid_cursor" ? 400 : error instanceof RecordingError ? error.status : 503;
          return boundJson({ error: { code, message: "recording read unavailable" } }, status);
        }
      }
      if (expected === undefined && !apiReq.caller.devicePrincipal)
      void commands.submit(
        COMMAND_KINDS.harnessWarm,
        { name: target.owner.name, agentId: target.owner.agentId },
        apiReq.caller,
      ).catch(() => {});
      const boundRequest = await bindDeviceSseStream(
        request,
        apiReq.caller,
        deps.deviceSessionHub ?? sharedDeviceSessionHub,
        {
          db: canonicalDb,
          resourceKind: "agent",
          resourceId: target.owner.agentId,
          now: deps.now,
        },
      );
      if (boundRequest.signal.aborted && !request.signal.aborted) {
        return json({ error: { code: "device_revoked", message: "device session is no longer active" } }, 403);
      }
      const sessionEventsRes = withAgentSessionBinding(
        handleSessionEvents(boundRequest, target.sessionId, deps.sessionEvents),
        target,
        observedRuntimeId,
      );
      return (apiReq.caller.devicePrincipal || apiReq.caller.ownerSession)
        ? abortableSseResponse(sessionEventsRes, boundRequest.signal)
        : sessionEventsRes;
    }

    // ── T-1084: POST /api/v1/sessions/:sessionId/switch-mode (local + Owner-peer border) ──
    const switchModeMatch = /^\/api\/v1\/sessions\/([^/]+)\/switch-mode$/.exec(apiReq.path);
    if (switchModeMatch && apiReq.method.toUpperCase() === "POST") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      if (apiReq.caller.devicePrincipal) {
        return json(
          { error: { code: "forbidden", message: "mode switch is forbidden for remote devices" } },
          403,
        );
      }
      let sessionId: string;
      try {
        sessionId = decodeURIComponent(switchModeMatch[1]!).trim();
      } catch {
        return json({ error: { code: "bad_request", message: "invalid sessionId encoding" } }, 400);
      }
      if (!sessionId) {
        return json({ error: { code: "bad_request", message: "sessionId is required" } }, 400);
      }
      const body =
        apiReq.body && typeof apiReq.body === "object" && !Array.isArray(apiReq.body)
          ? (apiReq.body as Record<string, unknown>)
          : null;
      const modeVal = typeof body?.mode === "string" ? body.mode.trim().toLowerCase() : "";
      if (modeVal !== "headed" && modeVal !== "headless") {
        return json(
          { error: { code: "bad_request", message: "mode must be 'headed' or 'headless'" } },
          400,
        );
      }
      const requestedAgentId =
        typeof body?.agentId === "string" && body.agentId.trim() ? body.agentId.trim() : undefined;
      const remoteNode =
        typeof body?.node === "string" && body.node.trim()
          ? body.node.trim()
          : new URL(request.url).searchParams.get("node")?.trim() || undefined;
      const canonicalDb = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();

      if (!peerAuth && remoteNode) {
        const remoteLookup = await resolveRemoteSessionTarget(canonicalDb, {
          node: remoteNode,
          sessionId,
          agentId: requestedAgentId,
        }).catch(() => ({ notFound: `remote agent not found on node ${remoteNode}` }));
        if (!remoteLookup || "notFound" in remoteLookup) {
          return json(
            { error: { code: "not_found", message: remoteLookup && "notFound" in remoteLookup ? remoteLookup.notFound : "remote session not found" } },
            404,
          );
        }
        const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
        if (!peerManager) {
          return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
        }
        const originAuth = authorizeOriginRemoteSessionCaller(
          apiReq.caller,
          peerManager.localNodeName,
          "session.switchMode",
        );
        if (!originAuth.ok) {
          return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
        }
        return proxyRemoteSessionSwitchMode(peerManager, remoteLookup.target, originAuth.peerCaller, modeVal);
      }

      if (peerAuth) {
        if (peerAuth.linkMode !== "owner" || peerAuth.operation !== "session.switchMode") {
          return json({ error: { code: "forbidden", message: "mode switch is restricted to owner links" } }, 403);
        }
        if (peerAuth.target.sessionId !== sessionId) {
          return json({ error: { code: "forbidden", message: "peer target session mismatch" } }, 403);
        }
      }

      const target = await canonicalAgentSessionTarget(canonicalDb, {
        sessionId,
        ...(requestedAgentId ? { agentId: requestedAgentId, exact: true } : {}),
      }).catch(() => undefined);
      if (!target?.sessionId || target.sessionId !== sessionId) {
        return json({ error: { code: "not_found", message: "agent session not found" } }, 404);
      }
      const observedRuntimeId =
        (await canonicalSessionRuntimeId(canonicalDb, target.owner.agentId, sessionId).catch(() => undefined)) ??
        target.runtimeId ??
        sessionId;

      try {
        const result = (await commands.submit(
          COMMAND_KINDS.harnessSwitchMode,
          { sessionId, headless: modeVal === "headless" },
          apiReq.caller,
        )) as Record<string, unknown>;
        const outHeadless = typeof result?.headless === "boolean" ? result.headless : modeVal === "headless";
        const outTransport =
          typeof result?.transport === "string" && result.transport
            ? result.transport
            : outHeadless
              ? "acp"
              : "pty";
        const outSessionId =
          typeof result?.sessionId === "string" && result.sessionId ? result.sessionId : sessionId;
        const outAgentId =
          typeof result?.agentId === "string" && result.agentId ? result.agentId : target.owner.agentId;
        return withAgentSessionBinding(
          json(
            {
              ok: true,
              sessionId: outSessionId,
              agentId: outAgentId,
              mode: outHeadless ? "headless" : "headed",
              transportMode: outTransport,
              runtimeId: outSessionId,
              ...(typeof result?.switched === "boolean" ? { switched: result.switched } : {}),
              ...(typeof result?.name === "string" ? { name: result.name } : {}),
              ...(typeof result?.nativeSessionId === "string" ? { nativeSessionId: result.nativeSessionId } : {}),
              ...(typeof result?.attachCommand === "string" ? { attachCommand: result.attachCommand } : {}),
            },
            200,
          ),
          target,
          observedRuntimeId,
        );
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        const lower = message.toLowerCase();
        let status = 502;
        if (err instanceof GatewayError && err.code >= 400 && err.code <= 599) {
          status = err.code;
        } else if (err instanceof DaemonIpcError) {
          status =
            err.code === -32001 ? 401 : err.code === -32003 ? 404 : err.code === -32004 || err.code === -32006 ? 409 : err.code === -32602 ? 400 : 502;
        } else if (lower.includes("busy") || lower.includes("conflict") || lower.includes("in flight")) {
          status = 409;
        } else if (lower.includes("unsupported")) {
          status = 400;
        }
        return json({ error: { code: status === 409 ? "busy" : status === 400 ? "unsupported" : "switch_mode_failed", message } }, status);
      }
    }

    // ── T-1864: Operator takeover of an external non-Nexus conversation holder ──
    const takeoverMatch = /^\/api\/v1\/sessions\/([^/]+)\/takeover$/.exec(apiReq.path);
    if (takeoverMatch && apiReq.method.toUpperCase() === "POST") {
      if (peerAuth || apiReq.caller?.devicePrincipal || !isLocalOperatorCaller(apiReq.caller)) {
        return json({ error: { code: "forbidden", message: "takeover is restricted to local operators" } }, 403);
      }
      let sessionId: string;
      try {
        sessionId = decodeURIComponent(takeoverMatch[1]!).trim();
      } catch {
        return json({ error: { code: "bad_request", message: "invalid sessionId path segment" } }, 400);
      }
      if (!sessionId) {
        return json({ error: { code: "bad_request", message: "sessionId is required" } }, 400);
      }
      if (!deps.daemonQuery) {
        return json({ error: { code: "unavailable", message: "daemon takeover IPC unavailable" } }, 503);
      }
      try {
        const result = await deps.daemonQuery(
          "takeover",
          { sessionId },
          apiReq.caller,
        );
        return json({ ok: true, sessionId, result }, 200);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        const status =
          err instanceof DaemonIpcError
            ? err.code === -32001
              ? 401
              : err.code === -32003
                ? 404
                : err.code === -32004
                  ? 409
                  : 502
            : 502;
        return json({ error: { code: "takeover_failed", message } }, status);
      }
    }

    // ── T-1084: Owner-peer fallback border handlers for /api/v1/sessions/:id/(steer|compact) ──
    const sessionControlMatch = /^\/api\/v1\/sessions\/([^/]+)\/(steer|compact)$/.exec(apiReq.path);
    if (sessionControlMatch && apiReq.method.toUpperCase() === "POST" && peerAuth) {
      if (peerAuth.linkMode !== "owner" || peerAuth.operation !== "session.control") {
        return json({ error: { code: "forbidden", message: "session control is restricted to owner links" } }, 403);
      }
      let sessionId: string;
      try {
        sessionId = decodeURIComponent(sessionControlMatch[1]!).trim();
      } catch {
        return json({ error: { code: "bad_request", message: "invalid sessionId encoding" } }, 400);
      }
      if (!sessionId || sessionId !== peerAuth.target.sessionId) {
        return json({ error: { code: "forbidden", message: "sessionId does not match authorized peer target" } }, 403);
      }
      const action = sessionControlMatch[2]!;
      const body =
        apiReq.body && typeof apiReq.body === "object" && !Array.isArray(apiReq.body)
          ? (apiReq.body as Record<string, unknown>)
          : {};
      const kind = action === "steer" ? COMMAND_KINDS.harnessSteer : COMMAND_KINDS.harnessCompact;
      const result = await commands.submit(
        kind,
        {
          name: typeof body.name === "string" && body.name ? body.name : peerAuth.target.agentId,
          agentId: peerAuth.target.agentId,
          expectedSessionId: sessionId,
          ...(action === "steer" && typeof body.text === "string" ? { text: body.text } : {}),
          ...(typeof body.clientMessageId === "string" ? { clientMessageId: body.clientMessageId } : {}),
        },
        apiReq.caller,
      );
      return json(
        { ok: true, result },
        201,
        {
          "x-nexus-agent-id": peerAuth.target.agentId,
          "x-nexus-session-id": sessionId,
          "x-nexus-runtime-id": peerAuth.target.runtimeId,
        },
      );
    }

    // ── T-1084: Remote/Owner-peer POST /api/v1/agents/:agentId/lifecycle (local requests fall through to T-795 durable router) ──
    const lifecyclePostMatch = /^\/api\/v1\/agents\/([^/]+)\/lifecycle$/.exec(apiReq.path);
    if (lifecyclePostMatch && apiReq.method.toUpperCase() === "POST") {
      const body =
        apiReq.body && typeof apiReq.body === "object" && !Array.isArray(apiReq.body)
          ? (apiReq.body as Record<string, unknown>)
          : null;
      const lifecycleQuery = new URL(request.url).searchParams;
      if (lifecycleQuery.has("node") && !(lifecycleQuery.get("node") ?? "").trim()) {
        return json({ error: { code: "bad_request", message: "invalid node selector" } }, 400);
      }
      const remoteNode =
        typeof body?.node === "string" && body.node.trim()
          ? body.node.trim()
          : lifecycleQuery.get("node")?.trim() || undefined;
      if (peerAuth || remoteNode) {
        if (!apiReq.caller) {
          return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
        }
        if (apiReq.caller.devicePrincipal) {
          return json({ error: { code: "forbidden", message: "agent lifecycle is forbidden for remote devices" } }, 403);
        }
        const agentId = decodeURIComponent(lifecyclePostMatch[1]!).trim();
        const sessionId = typeof body?.sessionId === "string" ? body.sessionId.trim() : "";
        const action = typeof body?.action === "string" ? body.action.trim() : "";
        if (!agentId || !sessionId || (action !== "restart" && action !== "stop" && action !== "resume")) {
          return json(
            { error: { code: "bad_request", message: "agentId, sessionId, and action (restart|stop|resume) are required" } },
            400,
          );
        }
        const idemHeader = request.headers.get("idempotency-key")?.trim() || undefined;

        if (!peerAuth && remoteNode) {
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            "agent.lifecycle",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          return proxyRemoteAgentLifecycleSubmit(peerManager, remoteNode, originAuth.peerCaller, {
            agentId,
            sessionId,
            action,
            ...(idemHeader ? { idempotencyKey: idemHeader } : {}),
          });
        }

        if (peerAuth && (peerAuth.linkMode !== "owner" || peerAuth.operation !== "agent.lifecycle")) {
          return json({ error: { code: "forbidden", message: "agent lifecycle is restricted to owner links" } }, 403);
        }

        const idemScope = idemHeader ? `${agentId}:${sessionId}:${action}:${idemHeader}` : undefined;
        if (idemScope) {
          const existingId = lifecycleIdemKeys.get(idemScope);
          const existing = existingId ? lifecycleJobs.get(existingId) : undefined;
          if (existing) {
            return json(
              {
                commandId: existing.commandId,
                status: existing.journalStatus,
                createdAt: existing.createdAt,
                revision: existing.revision,
                seq: existing.seq,
                sessionId: existing.sessionId,
              },
              202,
            );
          }
        }

        const nowMs = deps.now?.() ?? Date.now();
        lifecycleSeq += 1;
        const commandId = `cmd_lc_${randomUUID()}`;
        const record: LifecycleRecord = {
          commandId,
          agentId,
          sessionId,
          action,
          journalStatus: "pending",
          phase: "queued",
          createdAt: nowMs,
          revision: 1,
          seq: lifecycleSeq,
        };
        rememberLifecycleJob(record, idemScope);

        const callerForJob = apiReq.caller;
        void (async () => {
          record.journalStatus = "claimed";
          record.phase = action === "resume" ? "resuming" : "stopping";
          record.revision += 1;
          try {
            if (action === "stop" || action === "restart") {
              await commands.submit(
                COMMAND_KINDS.adminRemove,
                { name: agentId, agentId, kill: true },
                callerForJob,
              );
            }
            if (action === "resume" || action === "restart") {
              record.phase = "resuming";
              record.revision += 1;
              await commands.submit(
                COMMAND_KINDS.harnessRevive,
                { sessionId },
                callerForJob,
              );
            }
            record.journalStatus = "done";
            record.phase = action === "stop" ? "stopped" : "resumed";
            record.revision += 1;
          } catch (err) {
            const msg = err instanceof Error ? err.message : String(err ?? "");
            const lower = msg.toLowerCase();
            record.journalStatus = "error";
            record.phase = "failed";
            record.reason = lower.includes("ambiguous external holder")
              ? "external_holder_ambiguous"
              : (lower.includes("external holder") || lower.includes("open in another"))
                ? "external_holder"
                : action === "resume" ? "resume_failed" : "outcome_unconfirmed";
            if (msg.trim()) {
              record.detail = msg.trim().slice(0, 300);
            }
            record.revision += 1;
          }
        })();

        return json(
          {
            commandId: record.commandId,
            status: record.journalStatus,
            createdAt: record.createdAt,
            revision: record.revision,
            seq: record.seq,
            sessionId: record.sessionId,
          },
          202,
        );
      }
    }

    const lifecycleGetMatch = /^\/api\/v1\/agents\/([^/]+)\/lifecycle\/([^/]+)$/.exec(apiReq.path);
    if (lifecycleGetMatch && apiReq.method.toUpperCase() === "GET") {
      const query = new URL(request.url).searchParams;
      if (query.has("node") && !(query.get("node") ?? "").trim()) {
        return json({ error: { code: "bad_request", message: "invalid node selector" } }, 400);
      }
      const remoteNode = query.get("node")?.trim() || undefined;
      if (peerAuth || remoteNode) {
        if (!apiReq.caller) {
          return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
        }
        if (apiReq.caller.devicePrincipal) {
          return json({ error: { code: "forbidden", message: "agent lifecycle is forbidden for remote devices" } }, 403);
        }
        const agentId = decodeURIComponent(lifecycleGetMatch[1]!).trim();
        const commandId = decodeURIComponent(lifecycleGetMatch[2]!).trim();
        const sessionId = query.get("sessionId")?.trim() || "";
        if (!agentId || !commandId || !sessionId) {
          return json({ error: { code: "bad_request", message: "agentId, commandId, and sessionId are required" } }, 400);
        }

        if (!peerAuth && remoteNode) {
          const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
          if (!peerManager) {
            return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
          }
          const originAuth = authorizeOriginRemoteSessionCaller(
            apiReq.caller,
            peerManager.localNodeName,
            "agent.lifecycle",
          );
          if (!originAuth.ok) {
            return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
          }
          return proxyRemoteAgentLifecycleStatus(peerManager, remoteNode, originAuth.peerCaller, {
            agentId,
            commandId,
            sessionId,
          });
        }

        if (peerAuth && (peerAuth.linkMode !== "owner" || peerAuth.operation !== "agent.lifecycle")) {
          return json({ error: { code: "forbidden", message: "agent lifecycle is restricted to owner links" } }, 403);
        }

        const rec = lifecycleJobs.get(commandId);
        if (!rec || rec.agentId !== agentId || rec.sessionId !== sessionId) {
          return json({ error: { code: "not_found", message: "lifecycle command not found" } }, 404);
        }
        return json(
          {
            commandId: rec.commandId,
            agentId: rec.agentId,
            sessionId: rec.sessionId,
            action: rec.action,
            phase: rec.phase,
            ...(rec.reason ? { reason: rec.reason } : {}),
            ...(rec.detail ? { detail: rec.detail } : {}),
            revision: rec.revision,
          },
          200,
        );
      }
    }

    // ── T-1084: Remote Owner-peer POST /api/v1/agents (spawn) & DELETE /api/v1/agents/:id ──
    if (apiReq.method.toUpperCase() === "POST" && apiReq.path === "/api/v1/agents") {
      const body =
        apiReq.body && typeof apiReq.body === "object" && !Array.isArray(apiReq.body)
          ? (apiReq.body as Record<string, unknown>)
          : undefined;
      const remoteNode =
        typeof body?.node === "string" && body.node.trim()
          ? body.node.trim()
          : new URL(request.url).searchParams.get("node")?.trim() || undefined;
      if (!peerAuth && remoteNode) {
        if (!apiReq.caller) {
          return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
        }
        const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
        if (!peerManager) {
          return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
        }
        const originAuth = authorizeOriginRemoteSessionCaller(
          apiReq.caller,
          peerManager.localNodeName,
          "agent.lifecycle",
        );
        if (!originAuth.ok) {
          return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
        }
        return proxyRemoteAgentSpawn(peerManager, remoteNode, originAuth.peerCaller, body ?? {});
      }
      if (peerAuth && peerAuth.linkMode === "owner" && peerAuth.operation === "agent.lifecycle") {
        const res = await handle(apiReq, {
          db: deps.readDb ?? dbGetter,
          canonicalDb: deps.canonicalDb,
          commands,
          messagePost,
          now: deps.now ?? Date.now,
          peerLinks: deps.peerLinks,
          peerBus: deps.peerBus,
          peerRelay: deps.peerRelay,
      tunnelRelay: deps.tunnelRelay,
        });
        return json(res.body, res.status);
      }
    }

    const deleteAgentMatch = /^\/api\/v1\/agents\/([^/]+)$/.exec(apiReq.path);
    if (deleteAgentMatch && apiReq.method.toUpperCase() === "DELETE") {
      const query = new URL(request.url).searchParams;
      if (query.has("node") && !(query.get("node") ?? "").trim()) {
        return json({ error: { code: "bad_request", message: "invalid node selector" } }, 400);
      }
      const remoteNode = query.get("node")?.trim() || undefined;
      if (!peerAuth && remoteNode) {
        if (!apiReq.caller) {
          return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
        }
        const peerManager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
        if (!peerManager) {
          return json({ error: { code: "peer_unavailable", message: "peer link manager is unavailable" } }, 503);
        }
        const originAuth = authorizeOriginRemoteSessionCaller(
          apiReq.caller,
          peerManager.localNodeName,
          "agent.lifecycle",
        );
        if (!originAuth.ok) {
          return json({ error: { code: originAuth.code, message: originAuth.message } }, originAuth.status);
        }
        const agentId = decodeURIComponent(deleteAgentMatch[1]!).trim();
        return proxyRemoteAgentDelete(peerManager, remoteNode, originAuth.peerCaller, {
          agentId,
          kill: query.get("kill") === "1" || query.get("kill") === "true",
          evict: query.get("evict") === "1" || query.get("evict") === "true",
          delete: query.get("delete") === "1" || query.get("delete") === "true",
        });
      }
      if (peerAuth && peerAuth.linkMode === "owner" && peerAuth.operation === "agent.lifecycle") {
        const res = await handle(apiReq, {
          db: deps.readDb ?? dbGetter,
          canonicalDb: deps.canonicalDb,
          commands,
          messagePost,
          now: deps.now ?? Date.now,
          peerLinks: deps.peerLinks,
          peerBus: deps.peerBus,
          peerRelay: deps.peerRelay,
      tunnelRelay: deps.tunnelRelay,
        });
        return json(res.body, res.status);
      }
    }

    if (peerAuth) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "peer-authorized dispatch is restricted to bound session border routes",
          },
        },
        403,
      );
    }

    if (apiReq.method.toUpperCase() === "GET" && apiReq.path === "/api/v1/members/events") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      const memberDb = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();
      const boundRequest = await bindDeviceSseStream(
        request,
        apiReq.caller,
        deps.deviceSessionHub ?? sharedDeviceSessionHub,
        {
          db: memberDb,
          now: deps.now,
        },
      );
      if (boundRequest.signal.aborted && !request.signal.aborted) {
        return json({ error: { code: "device_revoked", message: "device session is no longer active" } }, 403);
      }
      return handleMemberEvents(boundRequest, {
        changeBus: deps.changeBus,
        heartbeatIntervalMs: deps.memberEventsHeartbeatMs,
        debounceMs: deps.memberEventsDebounceMs,
        now: deps.now,
      });
    }

    if (apiReq.method.toUpperCase() === "POST" && apiReq.path === "/api/v1/logs") {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      if (!isLocalLogsIngestRequest(request, apiReq.caller, deps, mode)) {
        return json({ error: { code: "forbidden", message: "local operator access required for logs ingest" } }, 403);
      }
      return handleLogsHttpIngest(request, { nexusHome: deps.commandIngress?.nexusHome });
    }

    if (
      apiReq.method.toUpperCase() === "GET"
      && (
        apiReq.path === "/api/v1/logs"
        || apiReq.path === "/api/v1/logs/stream"
        || apiReq.path === "/api/v1/logs/catalog"
      )
    ) {
      if (!apiReq.caller) {
        return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
      }
      if (!isOperatorControlCaller(apiReq.caller) && !isOwnerPasskeyCaller(apiReq.caller)) {
        return json({ error: { code: "forbidden", message: "operator access required for logs" } }, 403);
      }
      if (apiReq.path === "/api/v1/logs/catalog") {
        return handleLogsCatalogHttp();
      }
      if (apiReq.path === "/api/v1/logs/stream") {
        const logDb = deps.canonicalDb
          ? await Promise.resolve().then(() => deps.canonicalDb!())
          : await deps.db();
        const boundRequest = await bindDeviceSseStream(
          request,
          apiReq.caller,
          deps.deviceSessionHub ?? sharedDeviceSessionHub,
          { db: logDb, now: deps.now },
        );
        if (boundRequest.signal.aborted && !request.signal.aborted) {
          return json({ error: { code: "device_revoked", message: "device session is no longer active" } }, 403);
        }
        return handleLogsSseStream(boundRequest);
      }
      return handleLogsHttpQuery(request);
    }

    const res = await handle(apiReq, {
      db: deps.readDb ?? dbGetter,
      canonicalDb: deps.canonicalDb,
      messagePost,
      commands,
      daemonQuery: deps.daemonQuery,
      credentialDb: deps.db,
      sourceRegistry: deps.sourceRegistry,
      hooks: deps.hookDiagnostics?.(),
      hookDecisions: deps.hookDecisions ?? getSharedHookDecisionsClient(),
      hookStatus: deps.hookStatus,
      projectionStatus: deps.projectionStatus,
      storageStatus: deps.storageStatus,
      sendNowAvailable: isLocalOperatorWebAuthMode(mode) ? deps.sendNowAvailable : undefined,
      agentAvatarAvailable: deps.agentAvatarAvailable,
      fetchRuntimeSubagents: deps.fetchRuntimeSubagents,
      fetchRecentSubagents: deps.fetchRecentSubagents,
      transportStates: deps.transportStates,
      peerLinks: deps.peerLinks,
      peerBus: deps.peerBus,
      peerRelay: deps.peerRelay,
      tunnelRelay: deps.tunnelRelay,
      resolveReplyTarget: deps.resolveReplyTarget,
      humanReads,
      notifyHmacSecret: deps.notifyHmacSecret ?? process.env.NEXUS_HMAC_SECRET,
      now: deps.now ?? Date.now,
      mcpHub: deps.mcpHub?.(),
      mcpAcl,
      mcpRoles,
      nowStore: deps.nowStore,
      fetchAgentMemoryBytes: deps.fetchAgentMemoryBytes,
      proxyNexusHome: deps.proxyNexusHome,
      proxyEnv: deps.proxyEnv,
    });
    // Null-body statuses (204 from the MCP provider proxy) must not carry a body.
    if (res.status === 204) return new Response(null, { status: 204, headers: res.headers ?? {} });
    return new Response(JSON.stringify(res.body), {
      status: res.status,
      headers: { "content-type": "application/json", ...(res.headers ?? {}) },
    });
  };
}

async function handleBearerTokenRoute(
  apiReq: ApiRequest,
  deps: DispatchDeps,
): Promise<Response | null> {
  const path = apiReq.path.replace(/\/+$/, "") || "/";
  const method = apiReq.method.toUpperCase();
  if (path === "/api/v1/auth/tokens" && method === "POST") {
    if (!apiReq.caller) {
      return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
    }
    const tokenAdmin = authorize(apiReq.caller, "admin");
    if (!tokenAdmin.allow) {
      const message = tokenAdmin.reason === "scope" ? "requires admin tier and admin:* scope" : tokenAdmin.message;
      return json({ error: { code: "forbidden", message } }, 403);
    }
    const body = recordBody(apiReq);
    const scopes = stringArray(body?.scopes);
    const requestedName = isLocalOperatorCaller(apiReq.caller) ? stringField(body?.name)?.trim() : undefined;
    const requestedProject = isLocalOperatorCaller(apiReq.caller) ? stringField(body?.project)?.trim() : undefined;
    const actor = requestedName
      ? { ...apiReq.caller, name: requestedName, ...(requestedProject ? { project: requestedProject } : {}) }
      : apiReq.caller;
    try {
      const issued = await issueBearerToken(
        {
          actor,
          scopes,
          ttlMs: numberField(body?.ttlMs),
          refreshTtlMs: numberField(body?.refreshTtlMs),
        },
        await bearerDeps(deps),
      );
      return json(issued, 201);
    } catch (err) {
      return bearerError(err);
    }
  }

  if (path === "/api/v1/auth/tokens/refresh" && method === "POST") {
    const body = recordBody(apiReq);
    const refreshToken =
      typeof body?.refreshToken === "string" ? body.refreshToken : "";
    if (!refreshToken) {
      return json(
        { error: { code: "bad_request", message: "refreshToken is required" } },
        400,
      );
    }
    try {
      return json(await refreshBearerToken(refreshToken, await bearerDeps(deps)), 201);
    } catch (err) {
      return bearerError(err);
    }
  }

  const revokeMatch = /^\/api\/v1\/auth\/tokens\/([^/]+)$/.exec(path);
  if (revokeMatch && method === "DELETE") {
    if (!apiReq.caller) {
      return json({ error: { code: "unauthorized", message: "not logged in" } }, 401);
    }
    const tokenAdmin = authorize(apiReq.caller, "admin");
    if (!tokenAdmin.allow) {
      const message = tokenAdmin.reason === "scope" ? "requires admin tier and admin:* scope" : tokenAdmin.message;
      return json({ error: { code: "forbidden", message } }, 403);
    }
    const tokenId = decodeURIComponent(revokeMatch[1]!);
    const revoked = await revokeBearerToken(tokenId, await bearerDeps(deps));
    if (!revoked) {
      return json({ error: { code: "not_found", message: "token not found" } }, 404);
    }
    return json({ ok: true, tokenId });
  }

  return null;
}

function isBearerRefreshRoute(apiReq: ApiRequest): boolean {
  return (
    apiReq.method.toUpperCase() === "POST" &&
    (apiReq.path.replace(/\/+$/, "") || "/") === "/api/v1/auth/tokens/refresh"
  );
}

function isLocalIpcBusRoute(apiReq: ApiRequest): boolean {
  const method = apiReq.method.toUpperCase();
  const path = apiReq.path.replace(/\/+$/, "") || "/";
  if (method === "POST" && path === "/api/v1/messages") return true;
  if (method === "POST" && /^\/api\/v1\/bus\/(register|send|receive|ack|nack|create|subscribe|dlq)$/.test(path)) return true;
  if (
    method === "GET" &&
    (path === "/api/v1/members" || path === "/api/v1/search" || path === "/api/v1/history"
      || path === "/api/v1/identities" || path === "/api/v1/identities/resolve")
  ) {
    return true;
  }
  if (method === "GET" && /^\/api\/v1\/dms\/[^/]+\/history$/.test(path)) return true;
  return method === "GET" && /^\/api\/v1\/messages\/[^/]+$/.test(path);
}

function isCredentialManagementRoute(apiReq: ApiRequest): boolean {
  const path = apiReq.path.replace(/\/+$/, "") || "/";
  const method = apiReq.method.toUpperCase();
  return (method === "POST" && [
    "/api/v1/auth/tokens", "/api/v1/auth/tokens/refresh",
  ].includes(path)) || (method === "DELETE" && /^\/api\/v1\/auth\/tokens\/[^/]+$/.test(path));
}

function isSessionAcpRoute(apiReq: ApiRequest): boolean {
  return (
    /^\/api\/v1\/sessions\/[^/]+\/(config|models|acp|acp-requests|hitl-status)$/.test(apiReq.path) ||
    /^\/api\/v1\/sessions\/[^/]+\/acp-requests\/[^/]+\/respond$/.test(apiReq.path)
  );
}

function isRelayAdminRoute(apiReq: ApiRequest): boolean {
  const path = apiReq.path.replace(/\/+$/, "") || "/";
  return path === "/api/v1/relay" || path.startsWith("/api/v1/relay/");
}

function isLocalLinkAdminPath(rawPath: string): boolean {
  const path = rawPath.replace(/\/+$/, "") || "/";
  return (
    path === "/api/v1/links" ||
    path.startsWith("/api/v1/links/") ||
    path === "/api/v1/relay" ||
    path.startsWith("/api/v1/relay/") ||
    isDeviceAdminRoute(path) ||
    isRemoteAccessSettingsRoute(path)
  );
}

async function bearerDeps(deps: DispatchDeps) {
  return {
    db: await deps.db(),
    now: deps.now ?? Date.now,
    genId: deps.genId,
    randomSecret: deps.randomSecret,
  };
}

interface RoutePolicy {
  /** The permission-module action this route performs; absent = no permission gate. */
  action?: Action;
}

function isLocalLinkAdminRequest(
  request: Request,
  caller: GatewayCallerIdentity | undefined,
  deps: Pick<DispatchDeps, "remoteAddress" | "requireLocalSocket">,
  mode?: WebAuthMode,
): boolean {
  if (!caller) return false;
  if (isOwnerPasskeyCaller(caller)) return true;
  if (caller.credentialFacet === "device" || caller.devicePrincipal) return false;
  if (caller.kind !== Kind.Human || caller.tier !== Tier.Admin) return false;
  if (caller.locality !== Locality.Local) return false;
  if (caller.agentId) return false;

  if (hasForwardedProxyHeaders(request.headers)) return false;
  if (!isLoopbackRequestUrl(request.url)) return false;

  const socketCtx =
    deps.remoteAddress !== undefined
      ? { remoteAddress: deps.remoteAddress, forwarded: false }
      : currentSocketLocality();

  if (socketCtx) {
    if (socketCtx.forwarded || !isLoopbackSocketAddress(socketCtx.remoteAddress)) {
      return false;
    }
  } else if (deps.requireLocalSocket || caller.credentialFacet === "human") {
    return false;
  }

  if (caller.credentialFacet === "human") {
    return !isLocalOperatorWebAuthMode(mode) && caller.sessionLocality === "local";
  }
  if (isLocalOperatorCaller(caller)) {
    return true;
  }
  return caller.credentialFacet === "machine";
}

/**
 * Local-only gate for `POST /api/v1/logs`. Unlike `isLocalLinkAdminRequest`, this never admits
 * `isOwnerPasskeyCaller` (reachable remotely via relay/tunnel); callers must be local human admin
 * on a direct loopback request without forwarded proxy headers.
 */
function isLocalLogsIngestRequest(
  request: Request,
  caller: GatewayCallerIdentity | undefined,
  deps: Pick<DispatchDeps, "remoteAddress" | "requireLocalSocket">,
  mode?: WebAuthMode,
): boolean {
  if (!caller) return false;
  if (isOwnerPasskeyCaller(caller)) return false;
  if (caller.credentialFacet === "device" || caller.devicePrincipal) return false;
  if (caller.kind !== Kind.Human || caller.tier !== Tier.Admin) return false;
  if (caller.locality !== Locality.Local) return false;
  if (caller.agentId) return false;

  if (hasForwardedProxyHeaders(request.headers)) return false;
  if (!isLoopbackRequestUrl(request.url)) return false;

  const socketCtx =
    deps.remoteAddress !== undefined
      ? { remoteAddress: deps.remoteAddress, forwarded: false }
      : currentSocketLocality();

  if (socketCtx) {
    if (socketCtx.forwarded || !isLoopbackSocketAddress(socketCtx.remoteAddress)) {
      return false;
    }
  } else if (deps.requireLocalSocket || caller.credentialFacet === "human") {
    return false;
  }

  if (caller.credentialFacet === "human") {
    return !isLocalOperatorWebAuthMode(mode) && caller.sessionLocality === "local";
  }
  if (isLocalOperatorCaller(caller)) {
    return true;
  }
  return caller.credentialFacet === "machine";
}

function routePolicyFor(apiReq: ApiRequest): RoutePolicy {
  const method = apiReq.method.toUpperCase();
  const path = apiReq.path.replace(/\/+$/, "") || "/";

  if (method === "POST" && path.startsWith("/api/v1/bus/")) {
    // Consumer registration binds a queue, not a process or runtime.
    return { action: /\/(receive|subscribe|ack|nack|dlq)$/.test(path) ? "message.read" : "message.send" };
  }
  if (path === "/api/v1/plugins" || /^\/api\/v1\/plugins\/[^/]+\/(enable|disable|upgrade|remove)$/.test(path)) {
    return { action: "agent.admin" };
  }

  if (method === "GET" && path === "/api/v1/permissions") return { action: "agent.read" };
  if (method === "GET" && /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/.test(path)) return { action: "agent.read" };
  if (method === "PUT" && /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/.test(path)) return { action: "agent.configure" };
  if (method === "GET" && /^\/api\/v1\/agents\/[^/]+\/proxy$/.test(path)) return { action: "agent.read" };
  if (method === "PUT" && /^\/api\/v1\/agents\/[^/]+\/proxy$/.test(path)) return { action: "agent.configure" };
  if (method === "GET" && /^\/api\/v1\/sessions\/[^/]+\/(config|models|acp-requests|hitl-status)$/.test(path)) return { action: "agent.read" };
  if (method === "POST" && /^\/api\/v1\/sessions\/[^/]+\/acp-requests\/[^/]+\/respond$/.test(path)) return { action: "agent.configure" };
  if (method === "POST" && /^\/api\/v1\/sessions\/[^/]+\/acp$/.test(path)) {
    const rpcMethod = typeof recordBody(apiReq)?.method === "string" ? String(recordBody(apiReq)?.method) : "";
    const read = ACP_READ_METHODS.includes(rpcMethod as any) || rpcMethod === NEXUS_SESSION_BACKGROUND_TASKS_LIST;
    return { action: read ? "agent.read" : "agent.configure" };
  }

  if (
    method === "GET"
    && (path === "/api/v1/health" || path === "/api/v1/health/live"
      || path === "/api/v1/projection/status"
      || path === "/api/v1/hooks/status")
  ) {
    return {};
  }
  if (method === "GET" && /^\/api\/v1\/agents\/[^/]+\/terminal$/.test(path)) {
    return { action: "agent.attach" };
  }
  if (
    /^(GET|PATCH)$/.test(method) &&
    /^\/api\/v1\/(messages|sessions|threads|agents)\/[^/]+\/metadata$/.test(path)
  ) {
    return {};
  }
  if (method === "GET" && (
    /^\/api\/v1\/agents\/[^/]+\/activity$/.test(path) ||
    /^\/api\/v1\/agents\/[^/]+$/.test(path) ||
    /^\/api\/v1\/agents\/[^/]+\/runtimes$/.test(path) ||
    /^\/api\/v1\/sessions\/[^/]+\/subagents$/.test(path) ||
    path === "/api/v1/runtimes" ||
    path === "/api/v1/subagents/recent" ||
    path === "/api/v1/harnesses/availability" ||
    /^\/api\/v1\/harnesses\/[^/]+\/models$/.test(path)
  )) {
    return { action: "agent.read" };
  }
  if (
    (method === "POST" && /^\/api\/v1\/agents\/[^/]+\/credentials$/.test(path)) ||
    (method === "DELETE" && /^\/api\/v1\/agents\/[^/]+\/credentials\/[^/]+$/.test(path))
  ) {
    return { action: "agent.admin" };
  }
  if (
    (method === "POST" && /^\/api\/v1\/sessions\/[^/]+\/switch-mode$/.test(path)) ||
    (method === "POST" && /^\/api\/v1\/sessions\/[^/]+\/takeover$/.test(path))
  ) {
    return { action: "agent.lifecycle" };
  }
  if (
    (method === "POST" && /^\/api\/v1\/agents\/[^/]+\/lifecycle$/.test(path)) ||
    (method === "GET" && /^\/api\/v1\/agents\/[^/]+\/lifecycle\/[^/]+$/.test(path))
  ) {
    return { action: "agent.lifecycle" };
  }
  if (method === "POST" && path === "/api/v1/agents") {
    return { action: "agent.launch" };
  }
  if (isAgentLifecyclePath(path)) {
    // Operator restart/stop/resume submit and status; same narrow scope as DELETE /agents/:id.
    return { action: "agent.lifecycle" };
  }
  if (method === "DELETE" && /^\/api\/v1\/agents\/[^/]+$/.test(path)) {
    // Kill / evict / delete one agent. A narrow scope so an operator control
    // credential (Lens) can manage agent lifecycle without holding admin:*.
    // The daemon still requires admin tier and a human admin for protected targets.
    return { action: "agent.lifecycle" };
  }
  if (method === "POST" && path === "/api/v1/register") {
    return { action: "runtime.register" };
  }
  if (method === "POST" && path === "/api/v1/rename") {
    return { action: "message.send" };
  }
  if (
    (method === "POST" && /^\/api\/v1\/threads\/[^/]+\/archive$/.test(path)) ||
    (method === "PATCH" && /^\/api\/v1\/threads\/[^/]+$/.test(path)) ||
    (method === "DELETE" && /^\/api\/v1\/threads\/[^/]+$/.test(path))
  ) {
    return { action: "thread.write" };
  }
  if (method === "POST" && path === "/api/v1/messages") {
    return { action: "message.send" };
  }
  if (method === "POST" && path === "/api/v1/notifications") {
    return { action: "message.send" };
  }
  if (method === "POST" && path === "/api/v1/notifications/read") {
    return { action: "message.read" };
  }
  if (method === "POST" && path === "/api/v1/notify") {
    return {};
  }
  if (method === "GET" && path === "/api/v1/members/events") {
    return { action: "message.read" };
  }
  if (
    method === "GET"
    && (path === "/api/v1/logs" || path === "/api/v1/logs/stream" || path === "/api/v1/logs/catalog")
  ) {
    return { action: "message.read" };
  }
  if (
    path === "/api/v1/mcp/acl"
    || path.startsWith("/api/v1/mcp/acl/")
    || path === "/api/v1/mcp/grants"
    || path.startsWith("/api/v1/mcp/grants/")
  ) {
    // MCP ACL and Nexus-owned MCP grant routes: local operators only (a remote Admin
    // must not edit policy to authorize itself). Must precede the provider catch-all below.
    return { action: "mcp.policy" };
  }
  if (path === "/api/v1/mcp" || path.startsWith("/api/v1/mcp/")) {
    // Hub provider proxy: needs mcp:provide; ownership is also enforced per provider id.
    return { action: "mcp.provide" };
  }
  if (method === "GET" && path === "/api/v1/search") {
    return { action: "search.read" };
  }
  if (path === "/api/v1/links" || path.startsWith("/api/v1/links/")) {
    return { action: "peer.link" };
  }
  if (path === "/api/v1/relay" || path.startsWith("/api/v1/relay/")) {
    return { action: "peer.link" };
  }
  if (path.startsWith("/api/v1/admin/")) {
    return { action: "admin" };
  }
  if (method === "GET") {
    return { action: "message.read" };
  }
  if (path.startsWith("/api/v1/agents")) {
    return { action: "admin" };
  }
  if (path.startsWith("/api/v1/sources") && !path.endsWith("/push")) {
    return { action: "source.manage" };
  }
  return {};
}

/** Provider id named by a `/api/v1/mcp/providers` request (path segment or register body). */
function mcpProviderIdOf(apiReq: ApiRequest): string {
  const fromPath = /^\/api\/v1\/mcp\/providers\/([^/]+)/.exec(apiReq.path)?.[1];
  let id: unknown = fromPath;
  if (fromPath) {
    try {
      id = decodeURIComponent(fromPath);
    } catch {
      id = fromPath;
    }
  } else {
    id = recordBody(apiReq)?.providerId;
  }
  return typeof id === "string" ? id.slice(0, 64) : "";
}

function recordBody(apiReq: ApiRequest): Record<string, unknown> | undefined {
  return apiReq.body && typeof apiReq.body === "object"
    ? (apiReq.body as Record<string, unknown>)
    : undefined;
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];
}

function stringField(value: unknown): string | undefined {
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function numberField(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

async function bearerError(err: unknown): Promise<Response> {
  if (err instanceof BearerTokenError) {
    const code =
      err.status === 400
        ? "bad_request"
        : err.status === 403
          ? "forbidden"
          : "unauthorized";
    return json(
      { error: { code, message: err.message } },
      err.status,
    );
  }
  const message = err instanceof Error ? err.message : "bearer token error";
  return json({ error: { code: "bad_request", message } }, 400);
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

async function readBoundedUtf8Body(
  request: Request,
  maxBytes: number,
): Promise<{ tooLarge: true } | { tooLarge: false; text: string }> {
  const contentLength = Number(request.headers.get("content-length") ?? "");
  if (Number.isFinite(contentLength) && contentLength > maxBytes) {
    return { tooLarge: true };
  }
  if (!request.body) {
    return { tooLarge: false, text: "" };
  }
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!value) continue;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => {});
      return { tooLarge: true };
    }
    chunks.push(value);
  }
  return {
    tooLarge: false,
    text: Buffer.concat(chunks, total).toString("utf8"),
  };
}

function validateAcpRespondBody(raw: unknown): Record<string, unknown> | null {
  if (!isPlainRecord(raw)) return null;
  if (typeof raw.runtimeId !== "string" || !raw.runtimeId.trim()) return null;
  const runtimeId = raw.runtimeId;
  if (raw.method === "session/request_permission") {
    if ("action" in raw || "content" in raw) return null;
    const outcome = raw.outcome;
    if (!isPlainRecord(outcome)) return null;
    if (outcome.outcome === "cancelled") {
      return {
        runtimeId,
        method: "session/request_permission",
        outcome: { outcome: "cancelled" },
      };
    }
    if (
      outcome.outcome === "selected" &&
      typeof outcome.optionId === "string" &&
      outcome.optionId.trim().length > 0
    ) {
      return {
        runtimeId,
        method: "session/request_permission",
        outcome: { outcome: "selected", optionId: outcome.optionId },
      };
    }
    return null;
  }
  if (raw.method === "elicitation/create") {
    if ("outcome" in raw) return null;
    if (typeof raw.action !== "string" || !ALLOWED_ELICITATION_ACTIONS.has(raw.action)) {
      return null;
    }
    if (raw.content !== undefined && !isPlainRecord(raw.content)) {
      return null;
    }
    return {
      runtimeId,
      method: "elicitation/create",
      action: raw.action,
      ...(raw.content !== undefined ? { content: raw.content } : {}),
    };
  }
  return null;
}

function json(body: unknown, status = 200, extraHeaders?: Record<string, string>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...extraHeaders },
  });
}

// ── production dispatch ───────────────────────────────────────────────────────
//
// Exported so the standalone headless gateway can serve the same REST spine
// without booting the webconsole route tree.
export const dispatchApi = makeDispatch(realDispatchDeps);

/**
 * Home-node dispatcher for peer-authenticated session border RPCs/streams.
 * Carries the verified delegated non-admin caller identity end-to-end; NEVER substitutes `local-operator`.
 */
export function dispatchPeerAuthorizedApi(
  request: Request,
  peerAuth: PeerHomeAuthorizedContext,
): Promise<Response> {
  return dispatchApi(request, peerAuth);
}

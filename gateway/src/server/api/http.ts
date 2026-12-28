// Shared HTTP plumbing for the public API: the framework-agnostic request/
// response shapes, the dependency-injection bundle, the handler context, and the
// small result/error helpers. Kept in its own leaf module so `router.ts` and
// `handlers.ts` can both import it without a cycle.
import { z } from "zod";
import type { Client } from "@libsql/client";
import type { CommandEnqueueReceipt } from "@server/command/ingress";

import type { ReadDb } from "@drizzle/client";
import type { HumanReadDeliveryMarker } from "@server/delivery/humanRead";
import type { Ack, SendRequest, Kind, Locality, Tier, RuntimeSubagentSummary } from "@shared/types";
import type { SourceRow, SourceSecretRow } from "@server/read/queries";
import type { PeerBusBridge } from "@server/peer/busBridge";
import type { PeerLinkManager } from "@server/peer/manager";
import type { PeerRelay } from "@server/peer/relay";
import type { TunnelRelay } from "@server/remote/tunnelRelay";
import type { HookDecisionsClient } from "@server/hookDecisionsClient.mjs";
import type { ResolvedDaemonReplyTarget } from "@server/daemon/ipc";
import type { McpHubClient } from "@server/mcp/hubClient";
import type { McpAclStore, McpRoleResolver } from "@server/mcp/acl";
import type { GatewayNowStore } from "@server/now/nowStore.mjs";
import type { AccountsProviderPort } from "@server/accounts/provider";
import type { AccountLoginManager } from "@server/accounts/loginManager";
import type { OpenCodeKeyManager } from "@server/accounts/opencodeKeys";

/** Credential facet that produced the gateway caller Principal. */
export type CredentialFacet =
  | "human"
  | "machine"
  | "remote-mcp"
  | "source"
  | "local"
  | "device";

/** Capability scope carried by a Principal; policy may also layer owner predicates over it. */
export type PrincipalScope = string;

import type { DeviceResourceSelection } from "@server/devices/crypto";

/** Narrow capability scope granted to a paired owner device (never admin:* or approve). */
export type DevicePrincipalScope = "read" | "message" | "operate";

/** Verified remote owner-device identity attached to GatewayCallerIdentity. */
export interface DevicePrincipal {
  deviceId: string;
  sessionId: string;
  keyEpoch: number;
  policyRevision: number;
  grantRevision: number;
  scopes: ReadonlySet<DevicePrincipalScope>;
  resources: DeviceResourceSelection;
  operateExpiresAt: number | null;
  expiresAt?: number;
  idleTimeoutMs?: number;
}

/** Verified owner passkey session attached to GatewayCallerIdentity (role='owner'). */
export interface OwnerSessionPrincipal {
  deviceId: string;
  sessionId: string;
  keyEpoch: number;
  policyRevision: number;
  expiresAt: number;
  idleTimeoutMs: number;
  ownerName?: string | null;
}

/** Gateway caller Principal with durable fields needed for command-ingress writes. */
export interface GatewayCallerIdentity {
  id?: string;
  name: string;
  project: string;
  kind?: Kind;
  locality?: Locality;
  access?: string;
  /** Verified peer link mode (`"owner" | "talk"`) when `access === "peer"`. */
  peerLinkMode?: "owner" | "talk";
  principalId?: string;
  tier?: Tier;
  scopes?: PrincipalScope[];
  credentialFacet?: CredentialFacet;
  /** Whether a human session cookie was created on a direct loopback socket without proxy headers. */
  sessionLocality?: "local" | "remote";
  devicePrincipal?: DevicePrincipal;
  ownerSession?: OwnerSessionPrincipal;
  sessionId?: string;
  agentId?: string;
  runtimeId?: string;
  clientKey?: string;
  tokenId?: string;
  expiresAt?: number;
  /** Verified server-derived delegation scope on a local registered system program (`"full_operator"` | `null`). */
  delegationScope?: string | null;
  /** Whether a registered local system program's entrypoint content changed since registration. */
  contentChanged?: boolean;
  /** Program registration mode (`"manual"` | `"auto"`). */
  registrationMode?: "manual" | "auto";
  /** Whether an operator desktop login session was active when minted. */
  operatorSessionUnlocked?: boolean;
  /** Registered child program names owned by this system program. */
  registeredChildNames?: string[];
  /** Pending unverified operator proof metadata (when present, delegation must never apply). */
  pendingOperatorProof?: Record<string, unknown>;
}

/** Gateway-local operational error used by command-ingress and API handlers. */
export class GatewayError extends Error {
  constructor(
    readonly code: number,
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = "GatewayError";
  }
}

/** Message Post write seam; production submits daemon command intents. */
export interface MessagePostSendOptions {
  /** Stable producer-supplied key used to dedupe retry/double-submit windows. */
  idempotencyKey?: string;
}

export interface MessagePostSender {
  send(
    req: SendRequest,
    caller: GatewayCallerIdentity,
    opts?: MessagePostSendOptions,
  ): Promise<Ack>;
}

/** Generic daemon command seam; production submits `command_intents` rows. */
export interface CommandIntentSender {
  submit<T = unknown>(
    kind: string,
    req: unknown,
    caller?: GatewayCallerIdentity,
    opts?: { idempotencyKey?: string },
  ): Promise<T>;
  /** Durable acceptance without waiting for the daemon to finish the command. */
  enqueue?(
    kind: string,
    req: unknown,
    caller?: GatewayCallerIdentity,
    opts?: { idempotencyKey?: string; retryFailed?: boolean },
  ): Promise<CommandEnqueueReceipt>;
}

/** Daemon-owned notification-source identity view used by the Gateway edge. */
export interface SourceRegistryReader {
  list(): Promise<{ sources: SourceRow[] }>;
  show(name: string): Promise<SourceRow | undefined>;
  secret(name: string): Promise<SourceSecretRow | undefined>;
}

/** Gateway-local, read-only hook registry and attestation diagnostics. */
export interface HookDiagnosticsReader {
  list(includePrivate: boolean): Promise<unknown>;
  publicKey(): Promise<unknown>;
  audit(limit: number, includePrivate: boolean): Promise<unknown>;
}

/**
 * A plain inbound request — NOT the framework `Request`. The TanStack catch-all
 * route (`routes/api/v1/$.ts`) adapts the real request into this shape; tests
 * construct it directly. Keeping the router off the framework type is what makes
 * it unit-testable and portable.
 */
export interface ApiRequest {
  /** Upper-case HTTP method (GET/POST/DELETE/…). */
  method: string;
  /** The full path, e.g. `/api/v1/threads/design/history`. */
  path: string;
  /** Parsed query string as a flat string map. */
  query: Record<string, string | undefined>;
  /** Lower-cased header map (at least `authorization`). */
  headers: Record<string, string | undefined>;
  /**
   * Authenticated gateway caller, when a gateway session cookie resolves.
   * Read handlers use this for caller-relative views such as `/whoami`; command
   * handlers persist it on `command_intents` so the daemon worker can resolve
   * the same caller without gateway HTTP RPC.
   */
  caller?: GatewayCallerIdentity;
  /** The already-parsed JSON body (for POST/PUT/PATCH); `undefined` otherwise. */
  body?: unknown;
  /**
   * The raw body string (the exact bytes received before JSON.parse). Populated
   * by the TanStack catch-all adapter for body-carrying methods (POST/PUT/PATCH).
   * Required by the signed-push edge: HMAC is computed over the raw bytes so that
   * re-serialisation key-reordering never breaks the signature.
   */
  rawBody?: string;
}

/** The router's plain response — the catch-all route writes it to the framework. */
export interface ApiResponse {
  status: number;
  body: unknown;
  headers?: Record<string, string>;
}

/**
 * A LAZY getter for the read-only Drizzle handle. Read handlers call `deps.db()`
 * only when they actually need the read view; non-read routes (health, all
 * writes/ops) and any request that fails auth/validation never invoke it, so the
 * (potentially throwing / I/O-bound) read DB is never constructed for them. The
 * getter is async so a backing handle can be built/awaited on demand (and the
 * adapter memoizes it). Tests can pass `() => Promise.resolve(seededDb)`.
 */
export type ReadDbGetter = () => Promise<ReadDb> | ReadDb;

export interface TransportCapabilityProvider {
  name: string;
  state: "starting" | "running" | "backoff" | "disabled" | "stopped";
}

/**
 * The injected dependencies. Tests pass a seeded `db` getter plus optional
 * command seams; production passes command ingress for daemon-managed writes and
 * a getter over `createReadDb()`. This keeps the router pure and the translation
 * targets swappable.
 */
export interface RecentSubagentSummary {
  id: string;
  who: string;
  kind: string;
  task?: string;
  model?: string;
  runtimeId: string;
  agentId?: string;
  agentName?: string;
  startedAt: number;
  finishedAt: number;
  durationMs: number;
  status: "completed" | "stopped";
  live: false;
}

export interface ApiDeps {
  sendNowAvailable?: () => Promise<boolean>;
  agentAvatarAvailable?: () => Promise<boolean>;
  /** Best-effort daemon query returning live subagents keyed by runtimeId. */
  fetchRuntimeSubagents?: () => Promise<Record<string, RuntimeSubagentSummary[]>>;
  /** Best-effort daemon query returning recently finished subagents (T-1523). */
  fetchRecentSubagents?: (opts?: {
    agentId?: string;
    runtimeId?: string;
    limit?: number;
  }) => Promise<RecentSubagentSummary[]>;
  /** Typed daemon query seam for settings and authenticated canonical metadata backfill.
   * T-1234 (2c): the caller is required. The daemon always learns which principal asked. */
  daemonQuery?: <T = unknown>(
    method: string,
    params: unknown,
    /** Required: pass the request's caller even when the type allows undefined (refused with 401). */
    caller: GatewayCallerIdentity | undefined,
  ) => Promise<T>;
  /** Shared secret used only at the public notification HMAC edge. Empty/unset disables ingress. */
  notifyHmacSecret?: string;
  /** Epoch-ms clock for timestamp freshness checks; injectable for deterministic tests. */
  now?: () => number;
  /** Optional Message Post sender for committed bus writes. */
  messagePost?: MessagePostSender;
  /** Optional generic command sender for migrated writes. */
  commands?: CommandIntentSender;
  /** Optional in-memory tracker for T-1526 `/api/v1/admin/memory` usage & restart history. */
  memoryTracker?: import("./adminMemoryUsage").AdminMemoryTracker;
  /** Optional provider of live per-agent RSS bytes for T-1526 (injectable for tests). */
  fetchAgentMemoryBytes?: () => Promise<Record<string, number>>;
  /** Optional NEXUS_HOME override for T-1529 `/api/v1/admin/proxy/*` (injectable for tests). */
  proxyNexusHome?: string;
  /** Optional env map override for T-1529 `/api/v1/admin/proxy/policy` (injectable for tests). */
  proxyEnv?: NodeJS.ProcessEnv;
  /** Optional voice transcript cleanup runner for `POST /api/v1/voice/cleanup` (injectable for tests). */
  voiceCleanup?: import("@server/voice/cleanup").VoiceCleanupRunner;
  /** The writable Gateway store that holds the one `credentials` table (script credentials). */
  credentialDb?: () => Promise<Pick<Client, "execute">>;
  /** Typed daemon identity seam for source metadata and HMAC credentials. */
  sourceRegistry?: SourceRegistryReader;
  /** Read-only diagnostics for the Gateway-owned message-hook service. */
  hooks?: HookDiagnosticsReader;
  /** Daemon hook-decisions relay client for live/pending HITL queries. */
  hookDecisions?: HookDecisionsClient;
  /** Read-only live resilience status for the Gateway-owned hook service. */
  hookStatus?: () => {
    status: "ok" | "degraded";
    lastError: string | null;
    since: number | null;
    consecutiveFailures: number;
    pendingReceipts: number;
    abandonedReceipts?: number;
    blockingGate?: {
      status: "ok" | "degraded";
      registeredHooks: number;
      activeLanes: number;
      pendingEvents: number;
      pendingVerdictWrites: number;
      totals: {
        allowed: number;
        modified: number;
        blocked: number;
        timedOut: number;
        errored: number;
        aclSkipped: number;
      };
      lastError: string | null;
    };
  } | undefined;
  /** Read-only live status for the Gateway-owned daemon projection consumer. */
  projectionStatus?: () => {
    status: "ok" | "degraded";
    lastError: string | null;
    since: number | null;
    throughSeq: number | null;
    daemonEpoch: string | null;
    consecutiveFailures: number;
  } | undefined;
  /** Read-only cached storage and retention diagnostics for the Gateway store. */
  storageStatus?: () => {
    storage: {
      dbBytes: number;
      freelistBytes: number;
      autoVacuum: "none" | "full" | "incremental";
      reclaimNeedsVacuum: boolean;
    };
    retention: {
      oldestEventAt: number | null;
      retentionDays: number;
      maxRows: number;
      maxBytes: number;
      lastPrunedAt: number | null;
      prunedRowsTotal: number;
      reclaimedPagesTotal: number;
      lastPruneError: string | null;
    };
  } | undefined;
  /** Optional neutral accounts provider port (T-1310 §9.3; defaults to plugin registry). */
  accountsProvider?: AccountsProviderPort;
  /** Optional account login flow supervisor (T-1811; defaults to process singleton). */
  accountLoginManager?: AccountLoginManager;
  /** Optional manager for OpenCode API key verification and CLI storage. */
  openCodeKeyManager?: OpenCodeKeyManager;
  /** Optional env override for registered login harness discovery (tests). */
  loginHarnessEnv?: NodeJS.ProcessEnv;
  /** Live process-local transport host registry; absent means no configured host. */
  transportStates?: () => readonly TransportCapabilityProvider[];
  /** Live process-local peer link manager for two-node Gateway links. */
  peerLinks?: () => PeerLinkManager | undefined;
  /** Live process-local peer bus bridge for cross-node DMs and shared threads. */
  peerBus?: () => PeerBusBridge | undefined;
  /** Live process-local byte-splice peer relay (opt-in via NEXUS_PEER_RELAY=1). */
  peerRelay?: () => PeerRelay | undefined;
  /** Live process-local remote reverse-tunnel relay. */
  tunnelRelay?: () => TunnelRelay | undefined;
  /** Authoritative daemon reply-context resolver for implicit `{ verb: "reply" }` sends. */
  resolveReplyTarget?: (
    caller: GatewayCallerIdentity,
  ) => Promise<ResolvedDaemonReplyTarget | null>;
  /**
   * Lazy provider for the read-only Drizzle handle (display/query). Constructed
   * ONLY when a read handler calls it — never eagerly per request.
   */
  db: ReadDbGetter;
  /** Canonical Gateway store. When present, migrated public reads never touch the daemon view. */
  canonicalDb?: () => Promise<Client> | Client;
  /**
   * Optional daemon-DB write seam for human read receipt. Message-bearing GETs
   * call this after a successful read so human browser sessions drain their own
   * `in_flight` rows without adding writes to `server/read`.
   */
  humanReads?: HumanReadDeliveryMarker;
  /**
   * Per-machine MCP hub seam for the `/mcp/providers` proxy and hub tools on `/api/mcp`.
   * Absent means no hub is wired; those routes answer 503.
   */
  mcpHub?: McpHubClient;
  /**
   * MCP access-control list read per request (and written by `PUT /mcp/acl`). Absent means
   * the seeded default document is enforced and the `/mcp/acl` routes answer 503.
   */
  mcpAcl?: McpAclStore;
  /** Current role of a local agent caller, for `role:` ACL entries; absent = no roles. */
  mcpRoles?: McpRoleResolver;
  /** Gateway-primary RAM NowStore for live Class A reads & cold-boot hydration gate. */
  nowStore?: GatewayNowStore;
}

/** What every handler receives: the request, the deps, and matched path params. */
export interface HandlerCtx {
  req: ApiRequest;
  deps: ApiDeps;
  /** Path params extracted from the route pattern (e.g. `{ name: "design" }`). */
  params: Record<string, string>;
}

/** A route handler — thin: validate → (`commands` | `messagePost` | read-view) → result. */
export type Handler = (ctx: HandlerCtx) => Promise<ApiResponse> | ApiResponse;

// ── result helpers ────────────────────────────────────────────────────────────

/** A 2xx JSON result (defaults to 200). */
export function ok(
  body: unknown,
  status = 200,
  headers?: Record<string, string>,
): ApiResponse {
  return headers ? { status, body, headers } : { status, body };
}

/** A structured error result. The body is a flat `{ error: { code, message, ... } }`
 *  — never a stack, never internal detail. */
export function fail(
  status: number,
  message: string,
  code?: string,
  extra?: Record<string, unknown>,
  headers?: Record<string, string>,
): ApiResponse {
  return {
    status,
    body: {
      error: {
        code: code ?? httpCodeName(status),
        message,
        ...(extra ?? {}),
      },
    },
    ...(headers ? { headers } : {}),
  };
}

function httpCodeName(status: number): string {
  switch (status) {
    case 400:
      return "bad_request";
    case 401:
      return "unauthorized";
    case 403:
      return "forbidden";
    case 404:
      return "not_found";
    case 409:
      return "conflict";
    case 412:
      return "precondition_failed";
    case 422:
      return "unprocessable";
    case 500:
      return "internal_error";
    default:
      return status >= 500 ? "server_error" : "client_error";
  }
}

export function extractPreconditionDetails(
  details: unknown,
): { currentRevision?: number; etag?: string } | undefined {
  if (!details || typeof details !== "object" || Array.isArray(details)) return undefined;
  const record = details as Record<string, unknown>;
  const inner =
    record.data && typeof record.data === "object" && !Array.isArray(record.data)
      ? (record.data as Record<string, unknown>)
      : record;
  const currentRevision =
    typeof inner.currentRevision === "number" && Number.isInteger(inner.currentRevision)
      ? inner.currentRevision
      : undefined;
  const etag =
    typeof inner.etag === "string" && inner.etag.length > 0
      ? inner.etag
      : currentRevision !== undefined
        ? `"${currentRevision}"`
        : undefined;
  if (currentRevision === undefined && etag === undefined) return undefined;
  return { currentRevision, etag };
}

/**
 * Thrown by `parseBody` on a Zod validation failure so the router can map it to a
 * 400. Carries a compact, leak-free message (the flattened field issues).
 */
export class ValidationError extends Error {
  constructor(public issues: string) {
    super(`invalid request body: ${issues}`);
    this.name = "ValidationError";
  }
}

/**
 * Validate `ctx.req.body` against a Zod schema, returning the parsed value or
 * throwing `ValidationError` (→ 400). Centralized so every write handler is one
 * line of validation. The result is structurally the matching contract DTO.
 */
export function parseBody<T>(ctx: HandlerCtx, schema: z.ZodType<T>): T {
  const result = schema.safeParse(ctx.req.body ?? {});
  if (!result.success) {
    // Compact, deterministic, leak-free issue summary.
    const issues = result.error.issues
      .map((i) => `${i.path.join(".") || "<root>"}: ${i.message}`)
      .join("; ");
    throw new ValidationError(issues);
  }
  return result.data;
}

import { AsyncLocalStorage } from "node:async_hooks";
import { timingSafeEqual } from "node:crypto";
import type { Client } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";
import type { GatewayCallerIdentity, PrincipalScope } from "../api/http";
import {
  DaemonIpcError,
  resolveLocalCallerByClientKey,
  verifyDaemonOperatorToken,
  verifyDaemonProgramToken,
  type ResolvedLocalCaller,
  type VerifiedDaemonProgramToken,
} from "../daemon/ipc";
import { GatewayPluginDbError } from "../store/pluginDbClient";
import { verifyGatewayLocalBusToken } from "../gateway/discovery";
import {
  gatewayMcpHub,
  type HubBusReadTool,
  type HubCallerGrantCheck,
  type HubForwardGrantVerification,
} from "../mcp/hubClient";
import { currentHuman } from "../identity/human";
import { currentBearer } from "../identity/bearer";
import { currentScript } from "../identity/script";
import { parseCookies } from "../http/cookies";
import {
  HUMAN_ADMIN_SCOPES,
  LOCAL_IPC_BUS_SCOPES,
  SYSTEM_IDENTITY_SCOPES,
  tierFromToken,
} from "./principal";
import {
  extractDeviceTokenFromRequest,
  resolveDeviceCallerFromToken,
} from "../devices/auth";
import {
  isLocalOperatorWebAuthMode,
  localOperatorCaller,
  resolveLocalOperatorName,
  webAuthModeFromEnv,
  type WebAuthMode,
} from "./webAuthMode";

export const LOCAL_IPC_TOKEN_HEADER = "x-nexus-local-ipc-token";
export const LOCAL_CLIENT_KEY_HEADER = "x-nexus-client-key";
export const HUB_GRANT_PROOF_HEADER = "x-nexus-hub-grant-proof";
export const LOCAL_OPERATOR_TOKEN_HEADER = "x-nexus-operator-token";
export const PROGRAM_TOKEN_HEADER = "x-nexus-program-token";
export const LOCAL_BUS_BRIDGE_SESSION_ID = "local-bus-cli";

export function hubBusReadToolForPath(method: string, rawPath: string): HubBusReadTool | null {
  if (method.toUpperCase() !== "GET") return null;
  const path = rawPath.replace(/\/+$/, "") || "/";
  if (path === "/api/v1/history" || /^\/api\/v1\/dms\/[^/]+\/history$/.test(path)) return "history";
  if (path === "/api/v1/search") return "search";
  if (/^\/api\/v1\/messages\/[^/]+$/.test(path)) return "read";
  return null;
}

function constantTimeStringEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length === 0 || bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

const FORWARDED_PROXY_HEADERS = [
  "x-forwarded-for",
  "forwarded",
  "x-real-ip",
  "x-forwarded-host",
  "x-forwarded-proto",
  "via",
] as const;

export interface SocketLocalityContext {
  remoteAddress: string | null;
  forwarded: boolean;
  tunnelPublicOrigin?: string;
}

const SOCKET_LOCALITY_KEY = Symbol.for("nexus.gateway.socketLocality");

function getSocketLocalityStorage(): AsyncLocalStorage<SocketLocalityContext> {
  const g = globalThis as Record<symbol, unknown>;
  if (!g[SOCKET_LOCALITY_KEY]) {
    g[SOCKET_LOCALITY_KEY] = new AsyncLocalStorage<SocketLocalityContext>();
  }
  return g[SOCKET_LOCALITY_KEY] as AsyncLocalStorage<SocketLocalityContext>;
}

/** Bind verified TCP socket locality to the async request lifecycle. */
export function runWithSocketLocality<T>(
  context: SocketLocalityContext,
  fn: () => T,
): T {
  return getSocketLocalityStorage().run(context, fn);
}

export function currentSocketLocality(): SocketLocalityContext | undefined {
  return getSocketLocalityStorage().getStore();
}

// A WebSocket's frames arrive long after its upgrade call, and shared readers answer them from other
// requests' async context. So the locality of the real socket stays with the connection's Request
// and with every sub-request derived from it. Keyed by object identity: nothing arriving over the
// network can carry it, and a request without it is never local.
const REQUEST_SOCKET_LOCALITY = new WeakMap<Request, SocketLocalityContext>();

/** For a request whose socket is unknown. It names no address and counts as forwarded. */
export const NON_LOCAL_SOCKET: Readonly<SocketLocalityContext> = Object.freeze({ remoteAddress: null, forwarded: true });

export function bindSocketLocality(request: Request, context: SocketLocalityContext): Request {
  REQUEST_SOCKET_LOCALITY.set(request, context);
  return request;
}

/** Build a sub-request that belongs to the same socket as `parent`. */
export function deriveSocketRequest(parent: Request, url: string | URL, init?: RequestInit): Request {
  const request = new Request(url, init);
  const context = REQUEST_SOCKET_LOCALITY.get(parent);
  return context ? bindSocketLocality(request, context) : request;
}

/** Authorize under the locality of the socket `request` came from, never under the caller's own. */
export function runWithRequestLocality<T>(request: Request, fn: () => T): T {
  return runWithSocketLocality(REQUEST_SOCKET_LOCALITY.get(request) ?? NON_LOCAL_SOCKET, fn);
}

export function isLoopbackSocketAddress(address: string | null | undefined): boolean {
  if (typeof address !== "string") return false;
  const cleaned = address.trim().split("%", 1)[0]?.toLowerCase() ?? "";
  if (!cleaned) return false;
  if (cleaned === "::1") return true;
  const ipAddress = cleaned.startsWith("::ffff:") ? cleaned.slice("::ffff:".length) : cleaned;
  return /^127\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)$/.test(ipAddress);
}

export function hasForwardedProxyHeaders(
  headers: Headers | Record<string, string | string[] | undefined>,
): boolean {
  if (headers instanceof Headers) {
    if (FORWARDED_PROXY_HEADERS.some((name) => headers.has(name))) return true;
    for (const name of headers.keys()) {
      if (name.toLowerCase().startsWith("x-forwarded-")) return true;
    }
    return false;
  }
  if (FORWARDED_PROXY_HEADERS.some((name) => headers[name] !== undefined)) return true;
  return Object.entries(headers).some(
    ([name, value]) => value !== undefined && name.toLowerCase().startsWith("x-forwarded-"),
  );
}

export function isLoopbackRequestUrl(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== "http:") return false;
    const host = parsed.hostname.toLowerCase();
    return host === "localhost" || host === "127.0.0.1" || host === "::1" || host === "[::1]";
  } catch {
    return false;
  }
}

export interface GatewayIdentityDeps {
  db(): Promise<Client>;
  canonicalDb?: () => Promise<Client> | Client;
  authMode?: WebAuthMode;
  now?: () => number;
  verifyLocalIpcToken?: (token: string) => Promise<boolean>;
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
  verifyProgramToken?: (token: string, origin?: string) => Promise<VerifiedDaemonProgramToken | null>;
  resolveLocalClientKey?: (clientKey: string) => Promise<ResolvedLocalCaller | null>;
  verifyHubForwardGrant?: (
    proof: string,
    tool: HubBusReadTool,
  ) => Promise<HubForwardGrantVerification>;
  checkHubToolGrant?: (
    agentId: string,
    providerId: string,
    toolId: string,
    origin?: "local" | "remote",
  ) => Promise<HubCallerGrantCheck>;
  remoteAddress?: string | null;
  requireLocalSocket?: boolean;
  remoteAccessEnabled?: () => Promise<boolean> | boolean;
}
export type GatewayIdentityResult = { caller: GatewayCallerIdentity | undefined } | { rejection: Response };

export function isDirectLoopbackRequest(
  request: Request,
  deps: Pick<GatewayIdentityDeps, "remoteAddress"> = {},
): boolean {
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
  }
  return true;
}

// In-process only: the Gateway binds a sub-request it builds for a frame on a direct-loopback
// local operator socket to the identity proven when that socket opened. Keyed by object identity,
// so nothing arriving over the network can carry it.
const PROVEN_SOCKET_CALLERS = new WeakMap<Request, GatewayCallerIdentity>();

export function bindProvenSocketCaller(request: Request, caller: GatewayCallerIdentity): Request {
  PROVEN_SOCKET_CALLERS.set(request, caller);
  return request;
}

/** Shared REST/duplex credential resolution. Scope/ACL/CSRF remain caller policy. */
export async function resolveGatewayCaller(
  request: Request, deps: GatewayIdentityDeps,
  policy: { rejectInvalidExplicit: boolean; requireIdentity: boolean; allowLocalIpc?: boolean },
): Promise<GatewayIdentityResult> {
  const proven = PROVEN_SOCKET_CALLERS.get(request);
  if (proven) return { caller: proven };
  const cookie = parseCookies(request.headers.get("cookie")).get("nexus_human");
  const bearer = bearerFromAuthorization(request.headers.get("authorization"));
  const deviceCred = extractDeviceTokenFromRequest(request);
  const hasLocalIpcToken = request.headers.has(LOCAL_IPC_TOKEN_HEADER);
  const hasClientKey = request.headers.has(LOCAL_CLIENT_KEY_HEADER);
  const hasHubGrantProof = request.headers.has(HUB_GRANT_PROOF_HEADER);
  const opHeader = request.headers.get(LOCAL_OPERATOR_TOKEN_HEADER);
  const hasOpHeader = request.headers.has(LOCAL_OPERATOR_TOKEN_HEADER);
  const hasOpBearer = Boolean(bearer && bearer.startsWith("nx_op_"));
  const programHeader = request.headers.get(PROGRAM_TOKEN_HEADER);
  const hasProgramHeader = request.headers.has(PROGRAM_TOKEN_HEADER);
  const hasProgramBearer = Boolean(bearer && bearer.startsWith("nx_sys_"));

  if (hasLocalIpcToken || hasClientKey || hasHubGrantProof) {
    if (!policy.allowLocalIpc) {
      return unauthorized("local IPC auth is not permitted on this route");
    }
    if (cookie || bearer || deviceCred.hasExplicitDeviceCredential || hasOpHeader || hasProgramHeader) {
      return unauthorized("cannot combine local IPC headers with cookie, bearer, operator, program, or device auth");
    }
    return resolveLocalIpcCaller(request, deps);
  }

  if (hasOpHeader || hasOpBearer) {
    if (cookie || deviceCred.hasExplicitDeviceCredential || (bearer && !hasOpBearer) || hasProgramHeader) {
      return unauthorized("cannot combine local operator token with cookie, bearer, program, or device auth");
    }
    return resolveLocalOperatorTokenCaller(request, deps, opHeader, hasOpBearer ? bearer : undefined);
  }

  if (hasProgramHeader || hasProgramBearer) {
    if (cookie || deviceCred.hasExplicitDeviceCredential || (bearer && !hasProgramBearer)) {
      return unauthorized("cannot combine program token with human cookie, bearer, or device auth");
    }
    return resolveProgramTokenCaller(
      request,
      deps,
      programHeader,
      hasProgramBearer ? bearer : undefined,
    );
  }

  if (deviceCred.hasExplicitDeviceCredential) {
    if (cookie || (bearer && !bearer.startsWith("nx_dev_"))) {
      return unauthorized("cannot combine device session with human cookie or bearer token");
    }
    if (!deviceCred.token) {
      return unauthorized("invalid device session");
    }
    if (deps.remoteAccessEnabled) {
      const enabled = await Promise.resolve(deps.remoteAccessEnabled());
      if (!enabled) return remoteAccessDisabledRejection();
    }
    let db: Client;
    try {
      db = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();
    } catch (err) {
      if (isTransientAuthStoreError(err)) {
        return authStoreUnavailable("device session store temporarily unavailable");
      }
      return unauthorized("device session store unavailable");
    }
    let resolved: Awaited<ReturnType<typeof resolveDeviceCallerFromToken>>;
    try {
      resolved = await resolveDeviceCallerFromToken(db, deviceCred.token, {
        now: deps.now?.(),
        enforceRemoteAccessEnabled: deps.remoteAccessEnabled === undefined,
      });
    } catch (err) {
      if (isTransientAuthStoreError(err)) {
        return authStoreUnavailable("device session verification temporarily unavailable");
      }
      resolved = { kind: "invalid" };
    }
    if (resolved.kind === "disabled") {
      return remoteAccessDisabledRejection();
    }
    if (resolved.kind === "invalid") {
      return unauthorized("invalid or revoked device session");
    }
    if (resolved.kind === "caller") {
      return { caller: resolved.caller };
    }
  }

  const directLoopback = isDirectLoopbackRequest(request, deps);
  if (cookie) {
    const humanOutcome = await resolveIdentityFromToken(cookie, deps);
    if (humanOutcome.kind === "unavailable") {
      return authStoreUnavailable(humanOutcome.message);
    }
    if (humanOutcome.kind === "caller") {
      const human = humanOutcome.caller;
      if (!directLoopback && human.sessionLocality === "local") {
        return { caller: { ...human, sessionLocality: "remote" } };
      }
      return { caller: human };
    }
  }
  if (bearer) {
    const method = request.method.toUpperCase();
    const allowRotatedGrace = method === "GET" || method === "HEAD";
    const bearerOutcome = await resolveIdentityFromBearer(bearer, deps, { allowRotatedGrace });
    if (bearerOutcome.kind === "unavailable") {
      return authStoreUnavailable(bearerOutcome.message);
    }
    return bearerOutcome.kind === "caller"
      ? { caller: bearerOutcome.caller }
      : unauthorized("invalid bearer token");
  }
  if (policy.rejectInvalidExplicit && hasExplicitCredential(request)) return unauthorized("invalid explicit credential");
  if (policy.requireIdentity) return unauthorized("not logged in");
  return { caller: undefined };
}

async function resolveLocalOperatorTokenCaller(
  request: Request,
  deps: GatewayIdentityDeps,
  headerValue: string | null,
  bearerValue: string | undefined,
): Promise<GatewayIdentityResult> {
  if (!isLocalOperatorWebAuthMode(deps.authMode ?? webAuthModeFromEnv(process.env))) {
    return unauthorized("local operator auth is disabled in remote-human mode");
  }
  if (hasForwardedProxyHeaders(request.headers)) {
    return unauthorized("local operator auth is not permitted on forwarded requests");
  }
  if (!isLoopbackRequestUrl(request.url)) {
    return unauthorized("local operator auth requires a loopback request host");
  }
  const socketCtx =
    deps.remoteAddress !== undefined
      ? { remoteAddress: deps.remoteAddress, forwarded: false }
      : currentSocketLocality();
  if (socketCtx) {
    if (socketCtx.forwarded) {
      return unauthorized("local operator auth is not permitted on forwarded requests");
    }
    if (!isLoopbackSocketAddress(socketCtx.remoteAddress)) {
      return unauthorized("local operator auth requires a direct loopback socket");
    }
  } else if (deps.requireLocalSocket) {
    return unauthorized("local operator auth requires verified loopback socket provenance");
  }

  const h = headerValue?.trim() ?? "";
  const b = bearerValue?.trim() ?? "";
  if (h && b && h !== b) {
    return unauthorized("conflicting local operator token credentials");
  }
  const token = h || b;
  if (!token) {
    return unauthorized("local operator token is required");
  }
  const verify = deps.verifyLocalOperatorToken ?? verifyDaemonOperatorToken;
  let valid = false;
  try {
    valid = await verify(token);
  } catch {
    valid = false;
  }
  if (!valid) {
    return unauthorized("invalid local operator token");
  }
  return { caller: localOperatorCaller() };
}

async function resolveLocalIpcCaller(
  request: Request,
  deps: GatewayIdentityDeps,
): Promise<GatewayIdentityResult> {
  if (hasForwardedProxyHeaders(request.headers)) {
    return unauthorized("local IPC auth is not permitted on forwarded requests");
  }
  if (!isLoopbackRequestUrl(request.url)) {
    return unauthorized("local IPC auth requires a loopback request host");
  }
  const socketCtx =
    deps.remoteAddress !== undefined
      ? { remoteAddress: deps.remoteAddress, forwarded: false }
      : currentSocketLocality();
  if (socketCtx) {
    if (socketCtx.forwarded) {
      return unauthorized("local IPC auth is not permitted on forwarded requests");
    }
    if (!isLoopbackSocketAddress(socketCtx.remoteAddress)) {
      return unauthorized("local IPC auth requires a direct loopback socket");
    }
  } else if (deps.requireLocalSocket) {
    return unauthorized("local IPC auth requires verified loopback socket provenance");
  }

  const ipcToken = request.headers.get(LOCAL_IPC_TOKEN_HEADER)?.trim() ?? "";
  if (!ipcToken) {
    return unauthorized("local IPC token is required");
  }
  const verify = deps.verifyLocalIpcToken ?? verifyGatewayLocalBusToken;
  let valid = false;
  try {
    valid = await verify(ipcToken);
  } catch {
    valid = false;
  }
  if (!valid) {
    return unauthorized("invalid local IPC token");
  }

  let requestPathname = "";
  try {
    requestPathname = new URL(request.url).pathname;
  } catch {
    return unauthorized("invalid request URL");
  }
  const busReadTool = hubBusReadToolForPath(request.method, requestPathname);

  if (request.headers.has(HUB_GRANT_PROOF_HEADER)) {
    if (!busReadTool) {
      return unauthorized("Hub grant proof auth is only permitted on bus read routes");
    }
    const proof = request.headers.get(HUB_GRANT_PROOF_HEADER)?.trim() ?? "";
    if (!proof) {
      return unauthorized("Hub grant proof is required");
    }
    const verifyForward =
      deps.verifyHubForwardGrant ??
      ((rawProof: string, tool: HubBusReadTool) =>
        gatewayMcpHub().verifyForwardGrant(rawProof, tool));
    let verified: HubForwardGrantVerification;
    try {
      verified = await verifyForward(proof, busReadTool);
    } catch {
      return hubUnavailable("MCP Hub is unavailable to verify forwarded bus read grant");
    }
    if (!verified.valid || !verified.caller) {
      return unauthorized("invalid or expired Hub grant proof");
    }
    if (!verified.allowed) {
      return forbidden(
        `tool 'nexus_bus/${busReadTool}' is denied by MCP Hub grant policy${verified.reason ? ` (${verified.reason})` : ""}`,
      );
    }
    const agentId = verified.caller.agentId.trim();
    const sessionId = verified.caller.sessionId.trim();
    const name = verified.caller.name.trim();
    const project = verified.caller.project.trim() || "default";
    const clientKey = verified.caller.clientKey?.trim() ?? "";
    if (verified.caller.origin && verified.caller.origin !== "local") {
      return forbidden("Hub grant proof auth is only permitted for local callers");
    }
    if (!agentId || !sessionId || !name || !clientKey) {
      return unauthorized("Hub grant verification returned an incomplete caller identity");
    }
    if (request.headers.has(LOCAL_CLIENT_KEY_HEADER)) {
      const presentedKey = request.headers.get(LOCAL_CLIENT_KEY_HEADER)?.trim() ?? "";
      if (!constantTimeStringEqual(presentedKey, clientKey)) {
        return unauthorized("client key does not match Hub-verified caller identity");
      }
    }
    const kind = parseLocalCallerKind(verified.caller.senderKind);
    const tier = tierFromToken(verified.caller.tier);
    const scopes = resolveLocalCallerScopes(undefined, kind, tier);
    return {
      caller: {
        id: agentId,
        agentId,
        name,
        project,
        kind,
        locality: parseLocalCallerLocality(verified.caller.origin),
        tier,
        credentialFacet: "machine",
        scopes,
        sessionId,
        runtimeId: sessionId,
        clientKey,
      },
    };
  }

  if (request.headers.has(LOCAL_CLIENT_KEY_HEADER)) {
    const clientKey = request.headers.get(LOCAL_CLIENT_KEY_HEADER)?.trim() ?? "";
    if (!clientKey) {
      return unauthorized("agent client key is required");
    }
    const resolveKey = deps.resolveLocalClientKey ?? resolveLocalCallerByClientKey;
    let resolved: ResolvedLocalCaller | null = null;
    try {
      resolved = await resolveKey(clientKey);
    } catch {
      resolved = null;
    }
    if (!resolved || !resolved.name?.trim()) {
      return unauthorized("unregistered agent client key");
    }
    const agentId = resolved.agentId?.trim() || undefined;
    const sessionId = resolved.sessionId?.trim() || undefined;
    const kind = parseLocalCallerKind(resolved.kind);
    const locality = parseLocalCallerLocality(resolved.locality);
    if (busReadTool) {
      // Never trust a raw client key on its own for Gateway-owned bus reads: require an active
      // MCP Hub grant for `(agentId, nexus_bus/<tool>)` and fail closed if the Hub denies or is
      // unreachable.
      if (!agentId) {
        return forbidden("cannot verify MCP Hub grant without a durable agent id");
      }
      const checkGrant =
        deps.checkHubToolGrant ??
        ((aid: string, providerId: string, toolId: string, origin?: "local" | "remote") =>
          gatewayMcpHub().checkToolGrant(aid, providerId, toolId, origin));
      let grant: HubCallerGrantCheck;
      try {
        grant = await checkGrant(
          agentId,
          "nexus_bus",
          busReadTool,
          locality === Locality.Local ? "local" : "remote",
        );
      } catch {
        return hubUnavailable("MCP Hub is unavailable to verify bus read grant");
      }
      if (!grant.allowed) {
        return forbidden(
          `tool 'nexus_bus/${busReadTool}' is denied by MCP Hub grant policy${grant.reason ? ` (${grant.reason})` : ""}`,
        );
      }
    }
    const tier = tierFromToken(resolved.tier);
    const scopes = resolveLocalCallerScopes(resolved.scopes, kind, tier);
    return {
      caller: {
        id: agentId ?? sessionId ?? `local:${clientKey}`,
        name: resolved.name.trim(),
        project: resolved.project?.trim() || "default",
        kind,
        locality,
        tier,
        credentialFacet: "machine",
        scopes,
        ...(agentId ? { agentId } : {}),
        ...(sessionId ? { sessionId, runtimeId: sessionId } : {}),
        clientKey,
      },
    };
  }

  // Distinct, non-admin bus-bridge principal for local CLI human sends (never `local-operator`
  // and never `Tier.Admin` so token-only local-IPC HTTP can never impersonate operator admin).
  return {
    caller: {
      id: LOCAL_BUS_BRIDGE_SESSION_ID,
      name: resolveLocalOperatorName(),
      project: "default",
      kind: Kind.Human,
      locality: Locality.Local,
      tier: Tier.Agent,
      credentialFacet: "machine",
      scopes: [...LOCAL_IPC_BUS_SCOPES],
      sessionId: LOCAL_BUS_BRIDGE_SESSION_ID,
      runtimeId: LOCAL_BUS_BRIDGE_SESSION_ID,
    },
  };
}

const VALID_PRINCIPAL_SCOPES: ReadonlySet<string> = new Set<string>(HUMAN_ADMIN_SCOPES);

function resolveLocalCallerScopes(
  rawScopes: string[] | null | undefined,
  kind: Kind,
  tier: Tier,
): PrincipalScope[] {
  if (Array.isArray(rawScopes)) {
    const out: PrincipalScope[] = [];
    for (const raw of rawScopes) {
      if (typeof raw !== "string") continue;
      const scope = raw.trim();
      if (!VALID_PRINCIPAL_SCOPES.has(scope)) continue;
      if (scope === "admin:*" && kind !== Kind.Human) continue;
      if (!out.includes(scope as PrincipalScope)) {
        out.push(scope as PrincipalScope);
      }
    }
    return out;
  }
  return tier === Tier.System ? [...SYSTEM_IDENTITY_SCOPES] : [...LOCAL_IPC_BUS_SCOPES];
}

function parseLocalCallerKind(kind: string | undefined): Kind {
  switch (kind) {
    case "human":
      return Kind.Human;
    case "app":
      return Kind.App;
    case "notification":
      return Kind.Notification;
    default:
      return Kind.Agent;
  }
}

function parseLocalCallerLocality(locality: string | undefined): Locality {
  switch (locality) {
    case "external":
      return Locality.External;
    case "trusted":
      return Locality.Trusted;
    default:
      return Locality.Local;
  }
}

function unauthorized(message: string): GatewayIdentityResult {
  return { rejection: Response.json({ error: { code: "unauthorized", message } }, { status: 401 }) };
}

function forbidden(message: string): GatewayIdentityResult {
  return { rejection: Response.json({ error: { code: "forbidden", message } }, { status: 403 }) };
}

function hubUnavailable(message: string): GatewayIdentityResult {
  return {
    rejection: Response.json(
      { error: { code: "mcp_hub_unavailable", message } },
      { status: 503 },
    ),
  };
}

function remoteAccessDisabledRejection(): GatewayIdentityResult {
  return {
    rejection: Response.json(
      { error: { code: "remote_access_disabled", message: "remote access is disabled on this node" } },
      { status: 403 },
    ),
  };
}

function authStoreUnavailable(message: string): GatewayIdentityResult {
  return {
    rejection: Response.json(
      { error: { code: "auth_store_unavailable", message } },
      { status: 503, headers: { "retry-after": "1" } },
    ),
  };
}

/**
 * Distinguishes transient credential-store / daemon-IPC / write-budget failures from genuine
 * invalid/expired/revoked credentials so callers receive retryable HTTP 503 instead of a false 401.
 */
export function isTransientAuthStoreError(err: unknown): boolean {
  if (err instanceof GatewayPluginDbError) {
    return (
      err.kind === "rate_limited" ||
      err.kind === "timeout" ||
      err.kind === "resource_exhausted" ||
      err.kind === "transport" ||
      err.kind === "store" ||
      err.kind === "unauthorized"
    );
  }
  if (err instanceof DaemonIpcError) {
    return (
      err.code === undefined ||
      err.code === -32603 ||
      err.code === -32000 ||
      err.code === -32001 ||
      err.code === -32004 ||
      err.code === -32005
    );
  }
  const msg = err instanceof Error ? err.message : String(err ?? "");
  return /write interrupted|budget|rate limit|SQLITE_BUSY|SQLITE_LOCKED|database is locked|timed out|ECONNREFUSED|EPIPE|ECONNRESET|gateway_migrating|daemon IPC|plugin database/i.test(
    msg,
  );
}

type CredentialResolution =
  | { kind: "caller"; caller: GatewayCallerIdentity }
  | { kind: "invalid" }
  | { kind: "unavailable"; message: string };

async function resolveIdentityFromToken(
  token: string,
  deps: GatewayIdentityDeps,
): Promise<CredentialResolution> {
  try {
    const caller = await currentHuman(token, { db: await deps.db(), now: deps.now });
    return caller ? { kind: "caller", caller } : { kind: "invalid" };
  } catch (err) {
    if (isTransientAuthStoreError(err)) {
      return { kind: "unavailable", message: "human session verification temporarily unavailable" };
    }
    return { kind: "invalid" };
  }
}

async function resolveIdentityFromBearer(
  token: string,
  deps: GatewayIdentityDeps,
  options?: { allowRotatedGrace?: boolean },
): Promise<CredentialResolution> {
  if (token.startsWith("nx_dev_")) {
    try {
      const db = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();
      const res = await resolveDeviceCallerFromToken(db, token, { now: deps.now?.() });
      return res.kind === "caller" ? { kind: "caller", caller: res.caller } : { kind: "invalid" };
    } catch (err) {
      if (isTransientAuthStoreError(err)) {
        return { kind: "unavailable", message: "device credential verification temporarily unavailable" };
      }
      return { kind: "invalid" };
    }
  }
  if (token.startsWith("nx_script_")) {
    try {
      const caller = await currentScript(token, { db: await deps.db(), now: deps.now ?? Date.now });
      return caller ? { kind: "caller", caller } : { kind: "invalid" };
    } catch (err) {
      if (isTransientAuthStoreError(err)) {
        return { kind: "unavailable", message: "script credential verification temporarily unavailable" };
      }
      return { kind: "invalid" };
    }
  }
  try {
    const caller = await currentBearer(
      token,
      { db: await deps.db(), now: deps.now ?? Date.now },
      options,
    );
    return caller ? { kind: "caller", caller } : { kind: "invalid" };
  } catch (err) {
    if (isTransientAuthStoreError(err)) {
      return { kind: "unavailable", message: "bearer credential verification temporarily unavailable" };
    }
    return { kind: "invalid" };
  }
}

export async function identityFromBearer(
  token: string,
  deps: GatewayIdentityDeps,
  options?: { allowRotatedGrace?: boolean },
): Promise<GatewayCallerIdentity | null> {
  const res = await resolveIdentityFromBearer(token, deps, options);
  return res.kind === "caller" ? res.caller : null;
}

export function hasExplicitCredential(request: Request): boolean {
  if (request.headers.has("authorization")) return true;
  if (
    request.headers.has(LOCAL_IPC_TOKEN_HEADER) ||
    request.headers.has(LOCAL_CLIENT_KEY_HEADER) ||
    request.headers.has(HUB_GRANT_PROOF_HEADER) ||
    request.headers.has(LOCAL_OPERATOR_TOKEN_HEADER) ||
    request.headers.has(PROGRAM_TOKEN_HEADER)
  ) {
    return true;
  }
  if (extractDeviceTokenFromRequest(request).hasExplicitDeviceCredential) return true;
  // Include empty/name-only cookies, which the ordinary cookie parser drops.
  return (request.headers.get("cookie") ?? "").split(";").some(part =>
    (part.split("=", 1)[0] ?? "").trim() === "nexus_human");
}

function requestOriginOrUndefined(rawUrl: string): string | undefined {
  try {
    const parsed = new URL(rawUrl);
    return parsed.origin && parsed.origin !== "null" ? parsed.origin : undefined;
  } catch {
    return undefined;
  }
}

async function resolveProgramTokenCaller(
  request: Request,
  deps: GatewayIdentityDeps,
  headerValue: string | null,
  bearerValue: string | undefined,
): Promise<GatewayIdentityResult> {
  if (!isDirectLoopbackRequest(request, deps)) {
    return unauthorized("program token auth requires a direct loopback request");
  }
  const h = headerValue?.trim() ?? "";
  const b = bearerValue?.trim() ?? "";
  if (h && b && h !== b) {
    return unauthorized("conflicting program token credentials");
  }
  const token = h || b;
  if (!token || !token.startsWith("nx_sys_")) {
    return unauthorized("program token is required");
  }
  const verify = deps.verifyProgramToken ?? verifyDaemonProgramToken;
  let verified: VerifiedDaemonProgramToken | null = null;
  try {
    verified = await verify(token, requestOriginOrUndefined(request.url));
  } catch {
    verified = null;
  }
  if (!verified) {
    return unauthorized("invalid or revoked program token");
  }
  const hasDelegation =
    verified.delegationScope === "full_operator" &&
    !verified.contentChanged &&
    (verified.operatorSessionUnlocked || !verified.enforceOperatorLoginProof);
  return {
    caller: {
      id: `system:${verified.agentId}`,
      name: verified.name,
      project: "default",
      kind: Kind.System,
      locality: Locality.Local,
      tier: Tier.System,
      credentialFacet: "local",
      principalId: `system:${verified.agentId}`,
      agentId: verified.agentId,
      sessionId: verified.sessionId,
      runtimeId: verified.sessionId,
      access: hasDelegation ? "system:full_operator" : undefined,
      scopes: hasDelegation ? [...HUMAN_ADMIN_SCOPES] : [...SYSTEM_IDENTITY_SCOPES],
      delegationScope: verified.delegationScope,
      operatorSessionUnlocked: verified.operatorSessionUnlocked,
      contentChanged: verified.contentChanged,
      registrationMode: verified.registrationMode,
      registeredChildNames: verified.childNames,
      expiresAt: verified.expiresAt,
    },
  };
}

export function bearerFromAuthorization(header: string | null): string | undefined {
  if (!header) return undefined;
  return /^Bearer\s+(.+)$/i.exec(header.trim())?.[1]?.trim() || undefined;
}

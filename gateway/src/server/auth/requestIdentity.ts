import { AsyncLocalStorage } from "node:async_hooks";
import type { Client } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";
import type { GatewayCallerIdentity, PrincipalScope } from "../api/http";
import {
  resolveLocalCallerByClientKey,
  verifyDaemonOperatorToken,
  type ResolvedLocalCaller,
} from "../daemon/ipc";
import { verifyGatewayLocalBusToken } from "../gateway/discovery";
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
export const LOCAL_OPERATOR_TOKEN_HEADER = "x-nexus-operator-token";
export const LOCAL_BUS_BRIDGE_SESSION_ID = "local-bus-cli";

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
  resolveLocalClientKey?: (clientKey: string) => Promise<ResolvedLocalCaller | null>;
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
  const opHeader = request.headers.get(LOCAL_OPERATOR_TOKEN_HEADER);
  const hasOpHeader = request.headers.has(LOCAL_OPERATOR_TOKEN_HEADER);
  const hasOpBearer = Boolean(bearer && bearer.startsWith("nx_op_"));

  if (hasLocalIpcToken || hasClientKey) {
    if (!policy.allowLocalIpc) {
      return unauthorized("local IPC auth is not permitted on this route");
    }
    if (cookie || bearer || deviceCred.hasExplicitDeviceCredential || hasOpHeader) {
      return unauthorized("cannot combine local IPC headers with cookie, bearer, operator, or device auth");
    }
    return resolveLocalIpcCaller(request, deps);
  }

  if (hasOpHeader || hasOpBearer) {
    if (cookie || deviceCred.hasExplicitDeviceCredential || (bearer && !hasOpBearer)) {
      return unauthorized("cannot combine local operator token with cookie, bearer, or device auth");
    }
    return resolveLocalOperatorTokenCaller(request, deps, opHeader, hasOpBearer ? bearer : undefined);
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
    } catch {
      return unauthorized("device session store unavailable");
    }
    const resolved = await resolveDeviceCallerFromToken(db, deviceCred.token, {
      now: deps.now?.(),
      enforceRemoteAccessEnabled: deps.remoteAccessEnabled === undefined,
    }).catch(() => ({ kind: "invalid" as const }));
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
  const human = cookie ? await identityFromToken(cookie, deps) : null;
  if (human) {
    if (!directLoopback && human.sessionLocality === "local") {
      return { caller: { ...human, sessionLocality: "remote" } };
    }
    return { caller: human };
  }
  if (bearer) {
    const method = request.method.toUpperCase();
    const allowRotatedGrace = method === "GET" || method === "HEAD";
    const caller = await identityFromBearer(bearer, deps, { allowRotatedGrace });
    return caller ? { caller } : unauthorized("invalid bearer token");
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
    const tier = tierFromToken(resolved.tier);
    const scopes = resolveLocalCallerScopes(resolved.scopes, kind, tier);
    return {
      caller: {
        id: agentId ?? sessionId ?? `local:${clientKey}`,
        name: resolved.name.trim(),
        project: resolved.project?.trim() || "default",
        kind,
        locality: parseLocalCallerLocality(resolved.locality),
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

function remoteAccessDisabledRejection(): GatewayIdentityResult {
  return {
    rejection: Response.json(
      { error: { code: "remote_access_disabled", message: "remote access is disabled on this node" } },
      { status: 403 },
    ),
  };
}

async function identityFromToken(token: string, deps: GatewayIdentityDeps): Promise<GatewayCallerIdentity | null> {
  try { return await currentHuman(token, { db: await deps.db(), now: deps.now }); } catch { return null; }
}

export async function identityFromBearer(
  token: string,
  deps: GatewayIdentityDeps,
  options?: { allowRotatedGrace?: boolean },
): Promise<GatewayCallerIdentity | null> {
  if (token.startsWith("nx_dev_")) {
    try {
      const db = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();
      const res = await resolveDeviceCallerFromToken(db, token, { now: deps.now?.() });
      return res.kind === "caller" ? res.caller : null;
    } catch {
      return null;
    }
  }
  if (token.startsWith("nx_script_")) {
    try { return await currentScript(token, { db: await deps.db(), now: deps.now ?? Date.now }); } catch { return null; }
  }
  try {
    return await currentBearer(
      token,
      { db: await deps.db(), now: deps.now ?? Date.now },
      options,
    );
  } catch {
    return null;
  }
}

export function hasExplicitCredential(request: Request): boolean {
  if (request.headers.has("authorization")) return true;
  if (
    request.headers.has(LOCAL_IPC_TOKEN_HEADER) ||
    request.headers.has(LOCAL_CLIENT_KEY_HEADER) ||
    request.headers.has(LOCAL_OPERATOR_TOKEN_HEADER)
  ) {
    return true;
  }
  if (extractDeviceTokenFromRequest(request).hasExplicitDeviceCredential) return true;
  // Include empty/name-only cookies, which the ordinary cookie parser drops.
  return (request.headers.get("cookie") ?? "").split(";").some(part =>
    (part.split("=", 1)[0] ?? "").trim() === "nexus_human");
}

export function bearerFromAuthorization(header: string | null): string | undefined {
  if (!header) return undefined;
  return /^Bearer\s+(.+)$/i.exec(header.trim())?.[1]?.trim() || undefined;
}

import type { IncomingMessage } from "node:http";
import { canonicalApiPath } from "../api/canonicalPath";
import { LENS_STORE_OPEN } from "../api/lensStoreOpen";

export const REMOTE_TUNNEL_WS_PATH = "/api/v1/remote/tunnel";
export const RELAY_BUS_WS_PATH = "/api/v1/relay/bus";

export const MAX_CONCURRENT_STREAMS = 64;
export const MAX_STREAM_BUFFER_BYTES = 4 * 1024 * 1024;
export const MAX_REQ_BODY_BYTES = 4 * 1024 * 1024;
export const MAX_TUNNEL_CHUNK_BYTES = 512 * 1024;
export const MAX_TCP_TUNNEL_CHUNK_BYTES = 64 * 1024;
// Count raw ciphertext, not the larger base64 representation on the carrier.
export const TCP_WRITE_WINDOW = 1024 * 1024;
export const TCP_ACK_INTERVAL = TCP_WRITE_WINDOW / 4;
/** Shared tunnel WebSocket low-latency high/low water marks to prevent FIFO bufferbloat. */
export const TUNNEL_WS_BULK_HIGH_WATER_BYTES = 128 * 1024;
export const TUNNEL_WS_BULK_LOW_WATER_BYTES = 64 * 1024;
/** Small interactive / TLS-handshake chunks bypass the bulk cap up to this headroom. */
export const TUNNEL_INTERACTIVE_CHUNK_BYTES = 4 * 1024;
export const TUNNEL_WS_INTERACTIVE_HIGH_WATER_BYTES = 512 * 1024;
export const TUNNEL_BACKPRESSURE_POLL_MS = 5;
export const MAX_TUNNEL_FRAME_BYTES = 4 * 1024 * 1024 + 64 * 1024;

export const DEFAULT_TUNNEL_HEARTBEAT_INTERVAL_MS = 15_000;
export const DEFAULT_TUNNEL_IDLE_TIMEOUT_MS = 60_000;
export const DEFAULT_TUNNEL_AUTH_TIMEOUT_MS = 10_000;

export const TUNNEL_CLOSE_AUTH_FAILED = 4401;
export const TUNNEL_CLOSE_FORBIDDEN = 4403;
export const TUNNEL_CLOSE_TIMEOUT = 4408;
export const TUNNEL_CLOSE_REPLACED = 4409;
export const TUNNEL_CLOSE_OVERFLOW = 4413;

/** Canonical lowercase RFC 4122 UUIDv4 or UUIDv5 regex used for tunnel node IDs. */
export const TUNNEL_NODE_ID_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

const TUNNEL_SESSION_EVENTS_PATH_REGEX = /^\/api\/v1\/agent-sessions\/[^/]+\/events$/;
const TUNNEL_SESSION_TERMINAL_PATH_REGEX = /^\/api\/v1\/agent-sessions\/[^/]+\/terminal$/;

const TUNNEL_HTTP_METHODS = new Set(["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"]);

const TUNNEL_DENIED_PATHS = new Set([
  "/api/v1/remote/tunnel",
  "/api/v1/peer/ws",
  "/api/v1/peer/relay",
  "/api/v1/relay",
  "/api/v1/relay/bus",
  "/api/v1/relay/members",
]);

const TUNNEL_PUBLIC_POST_PATHS = new Set([
  "/api/v1/device-auth/enroll/claim",
  "/api/v1/device-auth/enroll/status",
  "/api/v1/device-auth/challenge",
  "/api/v1/device-auth/verify",
  "/api/v1/device-auth/android/exchange",
  "/api/v1/device-auth/logout",
]);

const TUNNEL_DEVICE_CONVERSATION_POST_PATHS = new Set([
  "/api/conversation/prompt",
  "/api/conversation/steer",
  "/api/conversation/compact",
  "/api/conversation/interrupt",
]);

const DEVICE_ALLOWED_GET_PATHS = new Set([
  "/api/v1/whoami",
  "/api/v1/capabilities",
  "/api/v1/openapi",
  "/api/v1/members",
  "/api/v1/members/events",
  "/api/v1/runtimes",
  "/api/v1/subagents/recent",
  "/api/v1/threads",
  "/api/v1/topics",
  "/api/v1/notifications",
  "/api/v1/notifications/feed",
  "/api/v1/permissions",
  "/api/v1/projects",
]);

const DEVICE_ALLOWED_GET_PATTERNS: readonly RegExp[] = [
  /^\/api\/v1\/threads\/[^/]+\/(header|history|members)$/,
  /^\/api\/v1\/dms\/[^/]+\/history$/,
  /^\/api\/v1\/messages\/[^/]+$/,
  /^\/api\/v1\/agents\/[^/]+$/,
  /^\/api\/v1\/agents\/[^/]+\/activity$/,
  /^\/api\/v1\/agents\/[^/]+\/runtimes$/,
  /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/,
  /^\/api\/v1\/agent-sessions\/[^/]+\/(events|presence)$/,
  /^\/api\/v1\/sessions\/[^/]+\/(config|models|hitl-status|presence|subagents)$/,
];

export type TunnelHttpRouteClass = "static" | "public" | "device_auth" | "owner_auth" | "lens_entry" | "denied";
export type TunnelWsRouteClass = "device_auth" | "owner_auth" | "denied";

export type TunnelHeaderPair = [name: string, value: string];

export type TunnelFrame =
  | { t: "tunnel.challenge"; nonce: string }
  | {
      t: "tunnel.register";
      nodeId: string;
      keyEpoch: number;
      publicKeySpkiB64: string;
      signatureB64: string;
      previousKeySignatureB64?: string;
    }
  | {
      t: "tunnel.registered";
      nodeId: string;
      publicUrl: string;
      heartbeatIntervalMs: number;
      relayBlind?: boolean;
    }
  | { t: "tunnel.ping"; ts: number }
  | { t: "tunnel.pong"; ts: number }
  | {
      t: "http.req.start";
      streamId: string;
      method: string;
      pathAndQuery: string;
      headers: TunnelHeaderPair[];
      remoteIp: string;
      proto: "http" | "https";
      hasBody: boolean;
    }
  | { t: "http.req.body"; streamId: string; chunkB64: string }
  | { t: "http.req.end"; streamId: string }
  | { t: "http.req.abort"; streamId: string; reason?: string }
  | {
      t: "http.res.start";
      streamId: string;
      status: number;
      headers: TunnelHeaderPair[];
      hasBody: boolean;
    }
  | { t: "http.res.body"; streamId: string; chunkB64: string }
  | { t: "http.res.end"; streamId: string }
  | {
      t: "http.res.error";
      streamId: string;
      status: number;
      code: string;
      message: string;
    }
  | {
      t: "ws.open";
      streamId: string;
      pathAndQuery: string;
      headers: TunnelHeaderPair[];
      protocols?: string[];
      remoteIp: string;
      proto: "http" | "https";
    }
  | { t: "ws.opened"; streamId: string; protocol?: string }
  | { t: "ws.frame"; streamId: string; isBinary: boolean; dataB64: string }
  | { t: "ws.close"; streamId: string; code?: number; reason?: string }
  | { t: "tcp.open"; streamId: string; sni: string; remoteIp: string; flow?: 1 }
  | { t: "tcp.data"; streamId: string; chunkB64: string; flow?: 1 }
  | { t: "tcp.ack"; streamId: string; through: number }
  | { t: "tcp.close"; streamId: string; reason?: string };

export function isValidTunnelNodeId(nodeId: string): boolean {
  return TUNNEL_NODE_ID_REGEX.test(nodeId);
}

/**
 * Build the canonical Ed25519 challenge-response statement signed by a node
 * during `/api/v1/remote/tunnel` registration.
 */
export function canonicalTunnelRegisterStatement(params: {
  nodeId: string;
  keyEpoch: number;
  nonce: string;
}): string {
  return `nexus-remote-tunnel-v1|${params.nodeId}|${params.keyEpoch}|${params.nonce}`;
}

/**
 * Build the canonical Ed25519 key-rotation statement signed by the previously
 * pinned node key when rotating to a higher `keyEpoch` and new public key.
 */
export function canonicalTunnelRotateStatement(params: {
  nodeId: string;
  keyEpoch: number;
  newPublicKeyFingerprint: string;
  nonce: string;
}): string {
  return `nexus-remote-tunnel-rotate-v1|${params.nodeId}|${params.keyEpoch}|${params.newPublicKeyFingerprint}|${params.nonce}`;
}

/**
 * Option A public URL builder: `https://<nodeId>.<relayHost>` (preserving relay scheme/port).
 * Abstracted cleanly behind `resolvePublicNodeUrl` so alternative routing schemes can swap in one place.
 */
export function buildTunnelPublicUrl(relayUrl: string, nodeId: string): string {
  const normalizedId = nodeId.trim().toLowerCase();
  if (!isValidTunnelNodeId(normalizedId)) {
    throw new Error(`invalid tunnel nodeId: ${nodeId}`);
  }
  const parsed = new URL(relayUrl.trim());
  let protocol = parsed.protocol.toLowerCase();
  if (protocol === "ws:") protocol = "http:";
  else if (protocol === "wss:") protocol = "https:";
  if (protocol !== "http:" && protocol !== "https:") {
    throw new Error(`unsupported relay protocol for public URL: ${parsed.protocol}`);
  }
  const candidate = `${protocol}//${normalizedId}.${parsed.host}`;
  return new URL(candidate).origin;
}

export const resolvePublicNodeUrl = buildTunnelPublicUrl;

export type HeaderSource =
  | IncomingMessage
  | Request
  | { headers: Headers | Record<string, string | string[] | undefined> };

export function readRequestHost(req: HeaderSource): string | undefined {
  const headers = req.headers;
  let rawHost: string | undefined;
  if (headers instanceof Headers) {
    rawHost = headers.get("host") ?? undefined;
  } else {
    const val = headers.host;
    rawHost = Array.isArray(val) ? val[0] : val;
  }
  const trimmed = rawHost?.trim().toLowerCase();
  return trimmed || undefined;
}

export function stripPortFromHost(host: string): string {
  const trimmed = host.trim().toLowerCase();
  if (trimmed.startsWith("[")) {
    const endBracket = trimmed.indexOf("]");
    return endBracket >= 0 ? trimmed.slice(0, endBracket + 1) : trimmed;
  }
  const colonIdx = trimmed.indexOf(":");
  return colonIdx >= 0 ? trimmed.slice(0, colonIdx) : trimmed;
}

/**
 * Extract the target `nodeId` from an inbound Relay request.
 *
 * Returns:
 * - `string` when `Host` matches Option A `<uuid>.<relayBaseHost>` (or `<uuid>.<host>` when `relayBaseHost` is unset)
 * - `null` when `Host` is a subdomain of `relayBaseHost` with an invalid nodeId label (should 404)
 * - `undefined` when the request does not target a tunnel subdomain (e.g. direct apex/loopback relay request)
 */
export function extractTunnelNodeIdFromHost(
  hostHeader: string | undefined,
  relayBaseHost?: string,
): string | null | undefined {
  if (!hostHeader) return undefined;
  const host = stripPortFromHost(hostHeader);
  if (!host) return undefined;

  if (relayBaseHost?.trim()) {
    const base = stripPortFromHost(relayBaseHost);
    if (!base) return undefined;
    if (host === base) return undefined;
    const suffix = `.${base}`;
    if (!host.endsWith(suffix)) return undefined;
    const prefix = host.slice(0, host.length - suffix.length);
    if (!prefix || prefix.includes(".")) return null;
    return isValidTunnelNodeId(prefix) ? prefix : null;
  }

  const firstDot = host.indexOf(".");
  if (firstDot <= 0) return undefined;
  const candidate = host.slice(0, firstDot);
  if (isValidTunnelNodeId(candidate)) {
    return candidate;
  }
  return undefined;
}

export function extractTunnelNodeId(
  req: HeaderSource,
  relayBaseHost?: string,
): string | undefined {
  const result = extractTunnelNodeIdFromHost(readRequestHost(req), relayBaseHost);
  return typeof result === "string" ? result : undefined;
}

export const extractNodeIdFromRequest = extractTunnelNodeId;

function decodePathSafely(pathname: string): string | null {
  try {
    const decoded = decodeURIComponent(pathname);
    if (decoded.includes("\0") || decoded.includes("\\")) return null;
    return decoded;
  } catch {
    return null;
  }
}

/** Detect dot-segment (`..`), backslash, or NUL traversal before URL normalization collapses them. */
export function hasRawPathTraversal(rawPathAndQuery: string): boolean {
  const pathOnly = rawPathAndQuery.split(/[?#]/, 1)[0] ?? "";
  if (pathOnly.includes("\0") || pathOnly.includes("\\")) return true;
  for (const rawSeg of pathOnly.split("/")) {
    if (rawSeg === "..") return true;
    try {
      const decodedSeg = decodeURIComponent(rawSeg);
      if (decodedSeg === ".." || decodedSeg.includes("\0") || decodedSeg.includes("\\")) {
        return true;
      }
      if (decodedSeg.split("/").some((s) => s === "..")) {
        return true;
      }
    } catch {
      return true;
    }
  }
  return false;
}

/** Validate that a tunneled `pathAndQuery` is a safe origin-relative path without traversal or control chars. */
export function isValidTunnelPathAndQuery(pathAndQuery: unknown): pathAndQuery is string {
  if (typeof pathAndQuery !== "string") return false;
  if (!pathAndQuery.startsWith("/") || pathAndQuery.startsWith("//")) return false;
  if (pathAndQuery.includes("\\") || /[\u0000-\u001f\u007f]/.test(pathAndQuery)) return false;
  return !hasRawPathTraversal(pathAndQuery);
}

// The Lens store handlers enforce the paired device's scopes for these routes.
export function isDeviceLensStoreRoute(method: string, path: string): boolean {
  return (
    LENS_STORE_OPEN &&
    ((method === "POST" && (path === "/api/v1/lens/store/read" || path === "/api/v1/lens/store/batch")) ||
      (method === "GET" && path === "/api/v1/lens/store/changes"))
  );
}

/**
 * Shared fail-closed `/api/v1/*` route allowlist for `devicePrincipal` callers.
 */
export function isDevicePrincipalAllowedApiRoute(
  method: string,
  canonicalPath: string,
): boolean {
  const upper = method.toUpperCase();
  if (isDeviceLensStoreRoute(upper, canonicalPath)) return true;
  if (upper === "GET") {
    return (
      DEVICE_ALLOWED_GET_PATHS.has(canonicalPath) ||
      DEVICE_ALLOWED_GET_PATTERNS.some((re) => re.test(canonicalPath))
    );
  }
  if (upper === "POST") {
    return (
      canonicalPath === "/api/v1/messages" ||
      canonicalPath === "/api/v1/notifications/read" ||
      /^\/api\/v1\/sessions\/[^/]+\/acp$/.test(canonicalPath) ||
      /^\/api\/v1\/sessions\/[^/]+\/acp-requests\/[^/]+\/respond$/.test(canonicalPath)
    );
  }
  if (upper === "PUT") {
    return /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/.test(canonicalPath);
  }
  return false;
}

/**
 * Strict WS upgrade path allowlist for tunneled WebSockets.
 * Permits AG-UI WS (`/api/agui/ws`), session events WS (`/api/v1/agent-sessions/:id/events`)
 * for device/owner, and interactive terminal WS (`/api/v1/agent-sessions/:id/terminal`) for owner only.
 * Refuses `/api/v1/agents/:id/acp`, `/api/v1/peer/ws`, `/api/v1/peer/relay`, and `/api/v1/remote/tunnel`.
 */
export function classifyTunnelWsPath(rawPathname: string): TunnelWsRouteClass {
  if (rawPathname === "/lens/socket") return "owner_auth";
  const decoded = decodePathSafely(rawPathname);
  if (decoded === null) return "denied";
  const canonical = canonicalApiPath(decoded);
  if (!canonical) return "denied";
  if (canonical.split("/").includes("..")) return "denied";
  if (canonical === "/api/agui/ws") return "device_auth";
  if (TUNNEL_SESSION_EVENTS_PATH_REGEX.test(canonical)) return "device_auth";
  if (TUNNEL_SESSION_TERMINAL_PATH_REGEX.test(canonical)) return "owner_auth";
  return "denied";
}

export function isAllowedTunnelWsPath(rawPathname: string): boolean {
  return classifyTunnelWsPath(rawPathname) !== "denied";
}

/**
 * Classify a tunneled HTTP request against the strict positive allowlist.
 */
export function classifyTunnelHttpRoute(
  method: string,
  rawPathname: string,
): TunnelHttpRouteClass {
  const decoded = decodePathSafely(rawPathname);
  if (decoded === null) return "denied";
  const canonical = canonicalApiPath(decoded);
  if (!canonical) return "denied";
  if (canonical.split("/").includes("..")) return "denied";

  const upper = method.toUpperCase();
  // Reserve the entire namespace before the Webconsole SPA fallback. Only the entry
  // can redirect a missing/expired session to /login; it never serves anonymous bytes.
  if (canonical === "/lens" || canonical.startsWith("/lens/")) {
    if (upper !== "GET" && upper !== "HEAD") return "denied";
    if (rawPathname === "/lens/" || rawPathname === "/lens") return "lens_entry";
    if (!rawPathname.startsWith("/lens/") || canonical === "/lens/socket" ||
        canonical.startsWith("/lens/socket/") || canonical === "/lens") return "denied";
    return "owner_auth";
  }
  if ((upper === "GET" || upper === "HEAD") && canonical !== "/api" && !canonical.startsWith("/api/")) {
    return "static";
  }

  if (
    TUNNEL_DENIED_PATHS.has(canonical) ||
    canonical.startsWith("/api/v1/remote/") ||
    canonical.startsWith("/api/v1/peer/") ||
    canonical.startsWith("/api/v1/relay/")
  ) {
    return "denied";
  }
  if (canonical === "/api/login" && upper !== "GET") {
    return "denied";
  }

  if (upper === "GET" && (canonical === "/api/login" || canonical === "/api/v1/device-auth/info")) {
    return "public";
  }
  if (upper === "POST" && TUNNEL_PUBLIC_POST_PATHS.has(canonical)) {
    return "public";
  }

  if (upper === "GET" && canonical === "/api/agui/observe") {
    return "device_auth";
  }
  if (
    canonical === "/api/conversation/prompt" &&
    (upper === "GET" || upper === "POST" || upper === "PATCH")
  ) {
    return "device_auth";
  }
  if (upper === "POST" && TUNNEL_DEVICE_CONVERSATION_POST_PATHS.has(canonical)) {
    return "device_auth";
  }
  if (isDevicePrincipalAllowedApiRoute(upper, canonical)) {
    return "device_auth";
  }

  if (
    TUNNEL_HTTP_METHODS.has(upper) &&
    (canonical === "/api/v1" ||
      canonical.startsWith("/api/v1/") ||
      canonical.startsWith("/api/conversation/") ||
      canonical === "/api/projects" ||
      canonical.startsWith("/api/projects/") ||
      canonical === "/api/mcp" ||
      canonical.startsWith("/api/mcp/") ||
      canonical === "/api/agui")
  ) {
    return "owner_auth";
  }

  return "denied";
}

export function extractTunnelDeviceToken(
  headers:
    | ReadonlyArray<TunnelHeaderPair>
    | Headers
    | Record<string, string | string[] | undefined>,
): string | undefined {
  let authHeader: string | undefined;
  const cookieParts: string[] = [];
  const handle = (k: string, v: string) => {
    const lower = k.toLowerCase();
    if (lower === "authorization") authHeader = v;
    else if (lower === "cookie") cookieParts.push(v);
  };
  if (Array.isArray(headers)) {
    for (const [k, v] of headers) handle(k, v);
  } else if (headers instanceof Headers) {
    headers.forEach((v, k) => handle(k, v));
  } else {
    for (const [k, v] of Object.entries(headers as Record<string, string | string[] | undefined>)) {
      if (Array.isArray(v)) {
        for (const item of v) handle(k, item);
      } else if (v !== undefined) {
        handle(k, v);
      }
    }
  }
  if (authHeader) {
    const bearer = /^Bearer\s+(.+)$/i.exec(authHeader.trim())?.[1]?.trim();
    if (bearer && bearer.startsWith("nx_dev_")) return bearer;
  }
  for (const part of cookieParts.join("; ").split(";")) {
    const eq = part.indexOf("=");
    if (eq <= 0) continue;
    if (part.slice(0, eq).trim() === "nexus_device_session") {
      const val = part.slice(eq + 1).trim();
      if (val) return val;
    }
  }
  return undefined;
}

export function isAllowedTunnelHttpRoute(method: string, rawPathname: string): boolean {
  return classifyTunnelHttpRoute(method, rawPathname) !== "denied";
}

/** Inspect request headers for device credentials vs forbidden human/non-device credentials. */
export function inspectTunnelAuthHeaders(
  headers:
    | ReadonlyArray<TunnelHeaderPair>
    | Headers
    | Record<string, string | string[] | undefined>,
): { hasDeviceCred: boolean; hasDisallowedAuth: boolean } {
  let authHeader: string | undefined;
  const cookieParts: string[] = [];

  const handleHeader = (key: string, value: string) => {
    const lower = key.toLowerCase();
    if (lower === "authorization") authHeader = value;
    else if (lower === "cookie") cookieParts.push(value);
  };

  if (Array.isArray(headers)) {
    for (const [k, v] of headers) handleHeader(k, v);
  } else if (headers instanceof Headers) {
    headers.forEach((v, k) => handleHeader(k, v));
  } else {
    for (const [k, v] of Object.entries(headers as Record<string, string | string[] | undefined>)) {
      if (Array.isArray(v)) {
        for (const item of v) handleHeader(k, item);
      } else if (v !== undefined) {
        handleHeader(k, v);
      }
    }
  }

  let hasDeviceCred = false;
  let hasDisallowedAuth = false;

  if (authHeader) {
    const bearer = /^Bearer\s+(.+)$/i.exec(authHeader.trim())?.[1]?.trim();
    if (bearer) {
      if (bearer.startsWith("nx_dev_")) {
        hasDeviceCred = true;
      } else {
        hasDisallowedAuth = true;
      }
    } else if (authHeader.trim()) {
      hasDisallowedAuth = true;
    }
  }

  const cookieHeader = cookieParts.join("; ");
  for (const part of cookieHeader.split(";")) {
    const eq = part.indexOf("=");
    if (eq <= 0) continue;
    const name = part.slice(0, eq).trim();
    const val = part.slice(eq + 1).trim();
    if (name === "nexus_human") {
      hasDisallowedAuth = true;
    } else if (name === "nexus_device_session" && val) {
      hasDeviceCred = true;
    }
  }

  return { hasDeviceCred, hasDisallowedAuth };
}

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailers",
  "transfer-encoding",
  "upgrade",
]);

const STRIPPED_SPOOFING_HEADERS = new Set([
  "x-nexus-local-ipc-token",
  "x-nexus-operator-token",
  "x-nexus-client-key",
  "x-nexus-hub-grant-proof",
  "forwarded",
  "x-real-ip",
  "via",
]);

const WS_HANDSHAKE_HEADERS = new Set([
  "sec-websocket-key",
  "sec-websocket-version",
  "sec-websocket-extensions",
  "sec-websocket-accept",
  "sec-websocket-protocol",
]);

export function isHopByHopHeader(name: string): boolean {
  return HOP_BY_HOP_HEADERS.has(name.toLowerCase());
}

export function isSpoofableLocalityHeader(name: string): boolean {
  const lower = name.toLowerCase();
  return STRIPPED_SPOOFING_HEADERS.has(lower) || lower.startsWith("x-forwarded-");
}

export function sanitizeTunneledRequestHeaders(
  headers:
    | ReadonlyArray<TunnelHeaderPair>
    | Headers
    | Record<string, string | string[] | undefined>,
  options: { isWebSocket?: boolean } = {},
): TunnelHeaderPair[] {
  const pairs: TunnelHeaderPair[] = [];
  const push = (rawKey: string, rawVal: string) => {
    const key = rawKey.toLowerCase();
    if (!key) return;
    if (isHopByHopHeader(key)) return;
    if (isSpoofableLocalityHeader(key)) return;
    if (options.isWebSocket && WS_HANDSHAKE_HEADERS.has(key)) return;
    pairs.push([key, rawVal]);
  };

  if (Array.isArray(headers)) {
    for (const [k, v] of headers) push(k, v);
  } else if (headers instanceof Headers) {
    headers.forEach((v, k) => push(k, v));
  } else {
    for (const [k, v] of Object.entries(headers as Record<string, string | string[] | undefined>)) {
      if (Array.isArray(v)) {
        for (const item of v) push(k, item);
      } else if (v !== undefined) {
        push(k, v);
      }
    }
  }
  return pairs;
}

export function sanitizeWsCloseCode(code: unknown, fallback = 1000): number {
  if (typeof code !== "number" || !Number.isInteger(code)) return fallback;
  if (code === 1000) return 1000;
  if (code >= 3000 && code <= 4999) return code;
  return fallback;
}

export function serializeTunnelFrame(frame: TunnelFrame): string {
  return JSON.stringify(frame);
}

export function parseTunnelFrame(raw: unknown): TunnelFrame | null {
  let text: string;
  if (typeof raw === "string") {
    text = raw;
  } else if (Buffer.isBuffer(raw)) {
    text = raw.toString("utf8");
  } else if (raw instanceof ArrayBuffer) {
    text = Buffer.from(raw).toString("utf8");
  } else if (Array.isArray(raw)) {
    text = Buffer.concat(raw).toString("utf8");
  } else {
    return null;
  }
  if (!text) return null;
  try {
    const parsed = JSON.parse(text) as unknown;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const obj = parsed as Record<string, unknown>;
    if (typeof obj.t !== "string") return null;
    return parsed as TunnelFrame;
  } catch {
    return null;
  }
}

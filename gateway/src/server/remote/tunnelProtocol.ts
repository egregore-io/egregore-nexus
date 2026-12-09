import type { IncomingMessage } from "node:http";
import { canonicalApiPath } from "../api/canonicalPath";

export const REMOTE_TUNNEL_WS_PATH = "/api/v1/remote/tunnel";

export const MAX_CONCURRENT_STREAMS = 64;
export const MAX_STREAM_BUFFER_BYTES = 4 * 1024 * 1024;
export const MAX_REQ_BODY_BYTES = 4 * 1024 * 1024;
export const MAX_TUNNEL_CHUNK_BYTES = 512 * 1024;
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
const TUNNEL_ACP_WS_PATH_REGEX = /^\/api\/v1\/agents\/[^/]+\/acp$/;

export type TunnelHeaderPair = [name: string, value: string];

export type TunnelFrame =
  | { t: "tunnel.challenge"; nonce: string }
  | {
      t: "tunnel.register";
      nodeId: string;
      keyEpoch: number;
      publicKeySpkiB64: string;
      signatureB64: string;
    }
  | {
      t: "tunnel.registered";
      nodeId: string;
      publicUrl: string;
      heartbeatIntervalMs: number;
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
  | { t: "ws.close"; streamId: string; code?: number; reason?: string };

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
  return `${protocol}//${normalizedId}.${parsed.host}`;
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

/**
 * Strict WS upgrade path allowlist for tunneled WebSockets.
 * Permits only AG-UI WS, agent-session events WS, and agent ACP WS.
 * Explicitly refuses `/api/v1/peer/ws`, `/api/v1/peer/relay`, and `/api/v1/remote/tunnel`.
 */
export function isAllowedTunnelWsPath(rawPathname: string): boolean {
  const decoded = decodePathSafely(rawPathname);
  if (decoded === null) return false;
  const canonical = canonicalApiPath(decoded);
  if (!canonical) return false;
  if (canonical.split("/").includes("..")) return false;
  if (canonical === "/api/v1/peer/ws" || canonical === "/api/v1/peer/relay") return false;
  if (canonical === REMOTE_TUNNEL_WS_PATH) return false;
  if (canonical === "/api/agui/ws") return true;
  if (TUNNEL_SESSION_EVENTS_PATH_REGEX.test(canonical)) return true;
  if (TUNNEL_ACP_WS_PATH_REGEX.test(canonical)) return true;
  return false;
}

/**
 * Blocked HTTP routes that must NEVER be reachable through a remote tunnel.
 */
export function isBlockedTunnelHttpPath(rawPathname: string): boolean {
  const decoded = decodePathSafely(rawPathname);
  if (decoded === null) return true;
  const canonical = canonicalApiPath(decoded);
  if (!canonical) return true;
  if (canonical.split("/").includes("..")) return true;
  if (canonical === "/api/v1/relay" || canonical.startsWith("/api/v1/relay/")) return true;
  if (canonical === REMOTE_TUNNEL_WS_PATH || canonical.startsWith(`${REMOTE_TUNNEL_WS_PATH}/`)) {
    return true;
  }
  if (canonical === "/api/v1/peer/ws" || canonical === "/api/v1/peer/relay") return true;
  return false;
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
  "x-nexus-client-key",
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

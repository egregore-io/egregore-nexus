import { createHash, createHmac, randomBytes } from "node:crypto";
import { once } from "node:events";
import { lstat, realpath } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { connect } from "node:net";
import { homedir } from "node:os";
import { dirname, isAbsolute, join } from "node:path";
import { Readable } from "node:stream";

import type { Client } from "@libsql/client";
import WebSocket, { type RawData } from "ws";

import { lensLogo } from "../../shared/lensLogo";
import { extractDeviceTokenFromRequest } from "../devices/auth";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "../devices/sessionHub";
import { resolveActiveDeviceSession, type ResolvedDeviceSession } from "../devices/store";
import { loadOrCreateNodeSigningIdentity, type NodeSigningIdentity } from "../peer/nodeIdentity";
import { trackLensBackpressure } from "./responseDrain";
import { monitorLensConnection, type LensCloseCause } from "./lensConnection";
import { createLensOutboundQueue, LENS_PER_MESSAGE_DEFLATE } from "./lensOutbound";
import { currentLensTunnelTrace, type LensTunnelTrace } from "./lensTunnelTrace";
import { inspectTunnelAuthHeaders } from "./tunnelProtocol";

export { LENS_PER_MESSAGE_DEFLATE };

const login = "/login?mode=device&returnTo=%2Flens%2F";
// Vite's assets/[name]-[hash:8].[ext]. Do not cache entry HTML, dynamic
// responses, or unfingerprinted files across desktop upgrades.
const versionedAsset = /^\/lens\/assets\/[\w.-]+-[\w-]{8}\.(?:[cm]?js|css|woff2?|png|webp|svg|wasm)$/;
const privateHeaders = {
  "cache-control": "private, no-store",
  "referrer-policy": "no-referrer",
  "x-content-type-options": "nosniff",
  "x-frame-options": "DENY",
  "cross-origin-resource-policy": "same-origin",
};
type Store = () => Client | undefined | Promise<Client | undefined>;

function acceptsGzip(request: Request): boolean {
  return (request.headers.get("accept-encoding") ?? "").split(",").some((item) => {
    const gzip = /^gzip(?:\s*;\s*q=(0\.\d{1,3}|1(?:\.0{1,3})?))?$/i.exec(item.trim());
    return gzip !== null && Number(gzip[1] ?? 1) > 0;
  });
}

function lensUnavailable(status: 403 | 503): Response {
  const offline = status === 503;
  const title = offline ? "Lens offline" : "Owner passkey required";
  const message = offline
    ? "Open Lens on your desktop and enable mobile access."
    : "Sign in with a paired Nexus owner passkey to open this workspace.";
  return new Response(`<!doctype html><meta name="viewport" content="width=device-width, initial-scale=1">
    <meta name="color-scheme" content="dark"><title>${title}</title>
    <link rel="icon" href="${lensLogo}" type="image/svg+xml">
    <link rel="apple-touch-icon" href="/lens-1c-i.png">
    <style>
      body{margin:0;background:black;color:white;font:1rem/1.5 system-ui;display:grid;place-items:center;min-height:100dvh}
      main{padding:24px;text-align:center;max-width:320px}h1{font-size:1.875rem;letter-spacing:-.03em}
      a{display:block;background:white;color:black;border-radius:12px;padding:12px;font-weight:600;text-decoration:none}
    </style>
    <main><img src="/lens-1c-i.png" width="88" height="88" alt="Lens"><h1>${title}</h1>
    <p>${message}</p><a href="${offline ? "/lens/" : login}">${offline ? "Try again" : "Sign in"}</a></main>`,
    { status, headers: { ...privateHeaders, "content-type": "text/html; charset=utf-8" } });
}

// Same-user, opt-in Lens service. Never fall back to a TCP host or a relative path.
async function lensSocket(env: NodeJS.ProcessEnv): Promise<string> {
  const path = env.LENS_MOBILE_SOCKET ??
    join(homedir(), ".local", "state", "egregore-lens", "mobile", "lens.sock");
  if (!process.getuid || !isAbsolute(path) || Buffer.byteLength(path) > 103) throw Error("invalid Lens socket");
  const [dir, socket, canonical] = await Promise.all([lstat(dirname(path)), lstat(path), realpath(path)]);
  if (canonical !== path || !dir.isDirectory() || !socket.isSocket() ||
      dir.uid !== process.getuid() || socket.uid !== process.getuid() ||
      (dir.mode & 0o777) !== 0o700 || (socket.mode & 0o777) !== 0o600) {
    throw Error("invalid Lens socket");
  }
  return path;
}

// No local-operator, human cookie, scoped device, or bearer fallback. The tunnel
// supplies the expected origin; neither Host nor Forwarded is an authority here.
async function authorize(request: Request, origin: string | undefined, store?: Store) {
  const supplied = request.headers.get("origin");
  if (!origin?.startsWith("https://") || new URL(request.url).origin !== origin ||
      (supplied !== null && supplied !== origin) || request.headers.has("authorization") ||
      inspectTunnelAuthHeaders(request.headers).hasDisallowedAuth) return 403;
  const { token } = extractDeviceTokenFromRequest(request);
  if (!token) return 401;
  const db = await store?.();
  if (!db) return 403;
  const result = await resolveActiveDeviceSession(db, { token });
  if (!result.ok) return result.reason === "remote_access_disabled" ? 403 : 401;
  if (result.session.role !== "owner" || result.session.authKind !== "webauthn_es256") return 403;
  return result.session;
}

export async function serveLens(
  request: Request, origin: string | undefined, store: Store, env: NodeJS.ProcessEnv,
): Promise<Response> {
  const { pathname } = new URL(request.url);
  const session = await authorize(request, origin, store);
  const entry = pathname === "/lens/" || pathname === "/lens";
  if (entry && session === 403) return lensUnavailable(403);
  if (entry && session === 401) {
    return new Response(null, { status: 303, headers: { ...privateHeaders, location: login } });
  }
  if (typeof session === "number") {
    return new Response("An active Nexus owner passkey is required.", { status: session, headers: privateHeaders });
  }
  if (pathname === "/lens") {
    return new Response(null, { status: 308, headers: { ...privateHeaders, location: "/lens/" } });
  }
  try {
    const socketPath = await lensSocket(env);
    // Build a fresh request. Never send browser cookies, origin, query, or arbitrary
    // headers; never let an upstream cookie, redirect or CORS header escape.
    return await new Promise<Response>((resolve, reject) => {
      const upstream = httpRequest({
        socketPath, method: request.method, path: pathname, signal: request.signal,
        agent: false, headers: { host: "localhost" }, timeout: 15_000,
      }, (res) => {
        if (res.statusCode !== 200) {
          res.resume();
          resolve(new Response(null, { status: res.statusCode === 404 ? 404 : 502, headers: privateHeaders }));
          return;
        }
        const headers = new Headers(privateHeaders);
        if (versionedAsset.test(pathname)) headers.set("cache-control", "private, max-age=31536000, immutable");
        for (const key of ["content-type", "content-length"]) {
          const value = res.headers[key];
          if (typeof value === "string") headers.set(key, value);
        }
        if (request.method === "GET") trackLensBackpressure(res);
        let body = request.method === "HEAD" ? null : Readable.toWeb(res) as ReadableStream<Uint8Array<ArrayBuffer>>;
        // The relay chunks HTTP but caps its outstanding bytes. Compress large
        // Vite assets in flight, without buffering a whole bundle or lifting limits.
        if (/\.(?:[cm]?js|css|html|json|svg|wasm)$/i.test(pathname) &&
            Number(res.headers["content-length"] ?? Infinity) >= 1024) {
          headers.set("vary", "Accept-Encoding");
          if (acceptsGzip(request)) {
            headers.delete("content-length");
            headers.set("content-encoding", "gzip");
            if (body) body = body.pipeThrough(new CompressionStream("gzip"));
          }
        }
        resolve(new Response(body, { headers }));
      });
      upstream.once("timeout", () => upstream.destroy(Error("Lens timeout")));
      upstream.once("error", reject);
      upstream.end();
    });
  } catch {
    return entry ? lensUnavailable(503) : new Response(null, { status: 503, headers: privateHeaders });
  }
}

const DEFAULT_PASSIVE_REFRESH_INTERVAL_MS = 5 * 60_000;

export async function upgradeLens(
  request: Request,
  origin: string,
  options: {
    canonicalDb?: Store;
    deviceSessionHub?: DeviceSessionHub;
    passiveRefreshIntervalMs?: number;
  },
  accept: (connected: (ws: WebSocket) => void) => void,
  reject: (status: number) => void,
) {
  if (!request.headers.has("origin")) return reject(403);
  const tunnel = currentLensTunnelTrace();
  const prove = () => authorize(request, origin, options.canonicalDb);
  const session = await prove();
  if (typeof session === "number") return reject(session);
  accept((browser) => {
    const hub = options.deviceSessionHub ?? sharedDeviceSessionHub;
    bridgeSocket(browser, session, hub, prove, tunnel, options.passiveRefreshIntervalMs);
  });
}

const MAX_BYTES = 32 * 1024 * 1024;

function frameSize(data: RawData) {
  return Array.isArray(data) ? data.reduce((n, item) => n + item.byteLength, 0) : data.byteLength;
}

// Lens writes these fields in order, before tapAt, socketAt and args. Match
// only the fixed header of ws text messages, never JSON-parse an invoke.
const sendHeader = /^\{"type":"invoke","id":"\d{1,16}","command":"(?:sessions\.send_message|nexus\.(?:prompt|dm|dm_agent|post|steer|send_now|command))","traceId":"([0-9a-f]{32})"$/;
const endOfSendHeader = Buffer.from(',"tapAt":');

function sendTrace(data: RawData, binary: boolean) {
  if (binary || !Buffer.isBuffer(data)) return;
  const end = data.subarray(0, 128).indexOf(endOfSendHeader);
  if (end === -1) return;
  const traceId = sendHeader.exec(data.toString("latin1", 0, end))?.[1];
  if (!traceId) return;
  const at = Date.now();
  return (forwarded: boolean) => {
    try {
      console.info(JSON.stringify({
        tag: "lens-send", hop: "gateway", traceId, at,
        ...(forwarded ? { forwardAt: Date.now() } : { rejected: true }),
      }));
    } catch {
      // A diagnostic sink must never change forwarding or close the socket.
    }
  };
}

// Projection encryption only. No stored secret or authorization capability.
// Derived stably from the node's private Ed25519 signing identity so Gateway
// restarts preserve the phone's encrypted replica cache, while mixing with
// (deviceId, sessionId, keyEpoch) still invalidates the cache on revoke/logout.
let cachedNodeSeed: Buffer | undefined;
let ephemeralFallbackSeed: Buffer | undefined;

export function deriveLensCacheSeed(signingIdentity?: NodeSigningIdentity): Buffer {
  if (signingIdentity) {
    return createHash("sha256")
      .update(signingIdentity.signNodeStatement("lens-cache-seed-v1"))
      .digest();
  }
  if (!cachedNodeSeed) {
    try {
      const identity = loadOrCreateNodeSigningIdentity();
      cachedNodeSeed = createHash("sha256")
        .update(identity.signNodeStatement("lens-cache-seed-v1"))
        .digest();
    } catch {
      ephemeralFallbackSeed ??= randomBytes(32);
      return ephemeralFallbackSeed;
    }
  }
  return cachedNodeSeed;
}

export function deriveLensCacheKey(
  session: Pick<ResolvedDeviceSession, "deviceId" | "sessionId" | "keyEpoch">,
  signingIdentity?: NodeSigningIdentity,
): string {
  return createHmac("sha256", deriveLensCacheSeed(signingIdentity))
    .update(JSON.stringify(["lens-cache-v1", session.deviceId, session.sessionId, session.keyEpoch]))
    .digest("hex");
}
function bridgeSocket(
  browser: WebSocket, session: ResolvedDeviceSession, hub: DeviceSessionHub,
  prove: () => ReturnType<typeof authorize>, tunnel?: LensTunnelTrace,
  passiveRefreshIntervalMs = DEFAULT_PASSIVE_REFRESH_INTERVAL_MS,
) {
  let lens: WebSocket | undefined;
  let negotiateCache = false;
  let firstFrame = true;
  let closed = false;
  let passiveRefresh: ReturnType<typeof setInterval> | undefined;
  const note = monitorLensConnection(browser, session.deviceId, tunnel);
  const outbound = createLensOutboundQueue(browser, {
    maxBytes: MAX_BYTES,
    onOverflow: () => stop("slow_client", 1013, "Slow client"),
  });
  const stop = (cause?: LensCloseCause, code = 1011, reason = "Lens disconnected") => {
    if (closed) return;
    closed = true;
    outbound.clear();
    if (passiveRefresh) {
      clearInterval(passiveRefresh);
      passiveRefresh = undefined;
    }
    if (cause) note(cause);
    unregister();
    lens?.terminate();
    browser.close(code, reason);
  };
  const unregister = hub.register(session.deviceId, (code, reason) => stop("owner_ended", code, reason), session);
  browser.once("close", () => stop());
  browser.once("error", () => stop("browser_error"));

  // Re-prove after hub registration to cover revocation during the upgrade.
  // Passive keepalive while connected silently refreshes last_activity_at and
  // slides expires_at; idle only counts once the socket actually disconnects.
  async function stillOwner(): Promise<ResolvedDeviceSession | null> {
    const active = await prove().catch(() => null);
    if (!active || typeof active === "number" || active.sessionId !== session.sessionId ||
        active.deviceId !== session.deviceId || active.keyEpoch !== session.keyEpoch) {
      stop("owner_ended", 4403, "Owner session ended");
      return null;
    }
    if (closed) return null;
    unregister.touchActivity(active.expiresAt);
    return active;
  }

  if (Number.isFinite(passiveRefreshIntervalMs) && passiveRefreshIntervalMs > 0) {
    passiveRefresh = setInterval(() => {
      if (closed || browser.readyState !== WebSocket.OPEN) return;
      void stillOwner();
    }, passiveRefreshIntervalMs);
    passiveRefresh.unref?.();
  }

  async function start() {
    if (!await stillOwner()) return;
    const path = await lensSocket(process.env);
    if (closed) return;
    lens = new WebSocket("ws://localhost/lens/socket", {
      createConnection: () => connect({ path }),
      handshakeTimeout: 5000, maxPayload: MAX_BYTES, perMessageDeflate: false,
    });
    lens.once("error", () => stop("lens_error"));
    lens.once("close", () => stop("lens_close"));
    lens.on("message", (data, binary) => {
      if (closed) return;
      if (negotiateCache && !binary && frameSize(data) < 64 && data.toString() === '{"type":"pong"}') {
        negotiateCache = false;
        const cacheKey = deriveLensCacheKey(session);
        outbound.enqueue(Buffer.from(JSON.stringify({ type: "pong", cacheKey })), false);
        return;
      }
      outbound.enqueue(data, binary);
    });
    await once(lens, "open");
  }

  // Preserve order across async credential checks, including frames that arrive
  // with the upgrade. Bound both the logical queue and transport buffers.
  let pending = start().catch(() => stop("lens_error"));
  let count = 0;
  let bytes = 0;
  browser.on("message", (data, binary) => {
    if (closed) return;
    const trace = sendTrace(data, binary);
    const initial = firstFrame;
    firstFrame = false;
    const size = frameSize(data);
    bytes += size;
    if (++count > 256 || bytes > MAX_BYTES) {
      trace?.(false);
      return stop("lens_busy", 1013, "Lens busy");
    }
    pending = pending.then(async () => {
      let forwarded = false;
      try {
        if (closed || !await stillOwner() || !lens) return;
        if (lens.bufferedAmount + size > MAX_BYTES) return stop("lens_busy", 1013, "Lens busy");
        if (initial && !binary && size <= 1024) {
          try {
            const ping = JSON.parse(data.toString());
            negotiateCache = ping?.type === "ping" && ping.replica === 1;
          } catch { /* The Lens peer handles malformed frames. */ }
        }
        lens.send(data, { binary });
        forwarded = true;
        count--;
        bytes -= size;
      } finally {
        trace?.(forwarded);
      }
    }).catch(() => stop("forward_error"));
  });
}

import {
  csrfWebSocketProtocol,
  NEXUS_CSRF_COOKIE as CSRF_COOKIE,
  NEXUS_CSRF_HEADER as CSRF_HEADER,
  NEXUS_CSRF_PROTOCOL_PREFIX as CSRF_PROTOCOL_PREFIX,
} from "../../shared/browserCsrf.mjs";

const HUMAN_COOKIE = "nexus_human";
const DEVICE_SESSION_COOKIE = "nexus_device_session";
const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);
const CSRF_EXEMPT_PATHS = new Set(["/api/login"]);
const PRE_COOKIE_DEVICE_AUTH_PATHS = new Set([
  "/api/v1/device-auth/enroll/claim",
  "/api/v1/device-auth/enroll/status",
  "/api/v1/device-auth/challenge",
  "/api/v1/device-auth/verify",
]);

export { csrfWebSocketProtocol };

/** Return a typed rejection when a cookie-authenticated browser mutation lacks CSRF proof. */
export function browserMutationCsrfFailure(request, options = {}) {
  if (SAFE_METHODS.has(request.method.toUpperCase())) return undefined;
  const pathname = new URL(request.url).pathname.replace(/\/+$/, "") || "/";
  const cookies = parseCookieHeader(request.headers.get("cookie"));

  if (options.tunneled && cookies.has(DEVICE_SESSION_COOKIE) && !PRE_COOKIE_DEVICE_AUTH_PATHS.has(pathname)) {
    const secFetchSite = request.headers.get("sec-fetch-site")?.trim().toLowerCase();
    if (secFetchSite === "cross-site" || secFetchSite === "same-site") {
      return forbiddenResponse("cross-site tunneled mutation rejected");
    }
    let expectedOrigin;
    try {
      expectedOrigin = new URL(options.expectedOrigin || request.url).origin;
    } catch {
      return forbiddenResponse("invalid expected origin for tunneled mutation");
    }
    const rawOrigin = request.headers.get("origin")?.trim();
    const rawReferer = request.headers.get("referer")?.trim();
    const candidateOriginSource = rawOrigin || rawReferer;
    if (!candidateOriginSource) {
      return forbiddenResponse("missing Origin header on tunneled cookie mutation");
    }
    let actualOrigin;
    try {
      actualOrigin = new URL(candidateOriginSource).origin;
    } catch {
      return forbiddenResponse("invalid Origin header on tunneled cookie mutation");
    }
    if (actualOrigin !== expectedOrigin) {
      return forbiddenResponse("Origin mismatch on tunneled cookie mutation");
    }
  }

  if (options.enforce === false) return undefined;
  if (CSRF_EXEMPT_PATHS.has(pathname)) return undefined;
  if (!cookies.has(HUMAN_COOKIE)) return undefined;
  const cookieToken = cookies.get(CSRF_COOKIE);
  const headerToken = request.headers.get(CSRF_HEADER);
  if (cookieToken && headerToken === cookieToken) return undefined;
  return forbiddenResponse("missing or invalid CSRF token");
}

function forbiddenResponse(message) {
  return new Response(JSON.stringify({
    error: { code: "forbidden", message },
  }), {
    status: 403,
    headers: { "content-type": "application/json" },
  });
}

/**
 * Bind a browser WebSocket handshake's double-submit proof to the connection Request.
 *
 * Browsers cannot set an arbitrary `x-nexus-csrf` upgrade header. They can request a
 * subprotocol, so the WebUI supplies `nexus-csrf.<token>` alongside its readable CSRF cookie.
 * Only a matching cookie/protocol pair becomes the internal header inherited by later writes.
 */
export function bindWebSocketCsrf(request) {
  const headers = new Headers(request.headers);
  // Never trust a network-supplied copy of the internal header. Only the
  // browser cookie + negotiated subprotocol pair below may mint it.
  headers.delete(CSRF_HEADER);
  const sanitized = new Request(request, { headers });
  const cookies = parseCookieHeader(request.headers.get("cookie"));
  const cookieToken = cookies.get(CSRF_COOKIE);
  if (!cookieToken) return sanitized;
  const protocols = (request.headers.get("sec-websocket-protocol") ?? "")
    .split(",")
    .map((value) => value.trim());
  const csrfProtocols = protocols.filter((value) => value.startsWith(CSRF_PROTOCOL_PREFIX));
  if (
    csrfProtocols.length !== 1 ||
    csrfProtocols[0].slice(CSRF_PROTOCOL_PREFIX.length) !== cookieToken
  ) {
    return sanitized;
  }
  headers.set(CSRF_HEADER, cookieToken);
  return new Request(request, { headers });
}

function parseCookieHeader(header) {
  const cookies = new Map();
  for (const part of (header ?? "").split(";")) {
    const index = part.indexOf("=");
    if (index <= 0) continue;
    const name = part.slice(0, index).trim();
    const value = part.slice(index + 1).trim();
    if (name) cookies.set(name, value);
  }
  return cookies;
}

// POST /api/login — registers a web-console human and sets the session cookie.
// GET  /api/login — session check: 200 { name, project } when valid, 401 otherwise.
// DI seam: `makeLoginHandler` / `makeGetLoginHandler` are exported for testing;
// the TanStack Route wires in real deps. Keep it additive: no cookie on error.

import {
  registerHuman,
  currentHuman,
  HumanAuthError,
  type HumanDeps,
} from "@server/identity/human";
import type { CommandIntentSender } from "@server/api/http";
import {
  createCommandIngressSubmitter,
  type CommandIngressOptions,
} from "@server/command/ingress";
import { createConversationStore } from "@server/conversation/store";
import type { Client } from "@libsql/client";
import { parseCookies } from "@server/http/cookies";
import {
  localOperatorCaller,
  isLocalOperatorWebAuthMode,
  webAuthModeFromEnv,
  type WebAuthEnv,
  type WebAuthMode,
} from "@server/auth/webAuthMode";
import {
  currentSocketLocality,
  hasForwardedProxyHeaders,
  isLoopbackRequestUrl,
  isLoopbackSocketAddress,
  type SocketLocalityContext,
} from "@server/auth/requestIdentity";
import { extractDeviceTokenFromRequest } from "@server/devices/auth";
import { resolveActiveDeviceSession } from "@server/devices/store";
import { getGatewayStore } from "@server/store/client";

// ── DI types ─────────────────────────────────────────────────────────────────

export interface LoginHandlerDeps {
  /** Getter for the write-capable webconsole DB (lazy for tests). */
  db: () => Promise<Client>;
  /** Store-backed command sender for daemon-owned identity registration. */
  commands: CommandIntentSender;
  /** Random id generator. `registerHuman` uses two ids; the handler uses one more for CSRF. */
  genId: () => string;
  /** Epoch-ms clock. */
  now: () => number;
  /** Server-configured web auth facet; production resolves from process env. */
  authMode?: WebAuthMode;
  /** Optional env override for testing signup/cookie policy. */
  env?: WebAuthEnv & { NEXUS_ALLOW_REMOTE_SIGNUP?: string };
  /** Optional verified peer socket address for unit tests. */
  remoteAddress?: string | null;
}

export interface GetLoginHandlerDeps {
  db: () => Promise<Client>;
  canonicalDb?: () => Promise<Client> | Client;
  authMode?: WebAuthMode;
  env?: WebAuthEnv;
  remoteAddress?: string | null;
  now?: () => number;
  remoteAccessEnabled?: () => Promise<boolean> | boolean;
}

// ── Response helper ───────────────────────────────────────────────────────────

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function resolveSocketLocality(
  deps: Pick<LoginHandlerDeps, "remoteAddress">,
): SocketLocalityContext | undefined {
  if (deps.remoteAddress !== undefined) {
    return { remoteAddress: deps.remoteAddress, forwarded: false };
  }
  return currentSocketLocality();
}

function isDirectLoopback(
  request: Request,
  deps: Pick<LoginHandlerDeps, "remoteAddress">,
): boolean {
  if (hasForwardedProxyHeaders(request.headers)) return false;
  if (!isLoopbackRequestUrl(request.url)) return false;
  const socketCtx = resolveSocketLocality(deps);
  if (!socketCtx || socketCtx.forwarded) return false;
  return isLoopbackSocketAddress(socketCtx.remoteAddress);
}

function isSignupAllowed(
  request: Request,
  mode: WebAuthMode,
  deps: LoginHandlerDeps,
): boolean {
  if (isLocalOperatorWebAuthMode(mode)) return true;
  const env = deps.env ?? process.env;
  if (env.NEXUS_ALLOW_REMOTE_SIGNUP?.trim() === "1") return true;
  return isDirectLoopback(request, deps);
}

function isHttpsRequest(
  request: Request,
  deps: Pick<LoginHandlerDeps, "remoteAddress">,
): boolean {
  try {
    if (new URL(request.url).protocol === "https:") return true;
  } catch {
    // Ignore malformed URL; fall through to proxy checks.
  }

  const socketCtx = resolveSocketLocality(deps);
  const cameThroughLocalProxy = Boolean(
    socketCtx &&
      isLoopbackSocketAddress(socketCtx.remoteAddress) &&
      hasForwardedProxyHeaders(request.headers),
  );
  if (!cameThroughLocalProxy) return false;

  const xfProto = request.headers
    .get("x-forwarded-proto")
    ?.split(",", 1)[0]
    ?.trim()
    .toLowerCase();
  if (xfProto === "https") return true;

  const forwarded = request.headers.get("forwarded") ?? "";
  return /(?:^|[;,])\s*proto\s*=\s*"?https"?(?:\s*[;,]|$)/i.test(forwarded);
}

// ── POST handler factory ──────────────────────────────────────────────────────

/**
 * Build the POST handler for `/api/login`.  Exported for unit testing.
 * The real route wires in command ingress + `createConversationStore`.
 */
export function makeLoginHandler(deps: LoginHandlerDeps) {
  return async function handlePost(request: Request): Promise<Response> {
    let body: { name?: unknown; password?: unknown };
    try {
      body = (await request.json()) as { name?: unknown; password?: unknown };
    } catch {
      return json({ error: "body must be JSON" }, 400);
    }

    const name =
      typeof body.name === "string" ? body.name.trim() : "";
    if (!name) return json({ error: "name is required" }, 400);
    const password = typeof body.password === "string" ? body.password : "";
    if (!password) return json({ error: "password is required" }, 400);

    const env = deps.env ?? process.env;
    const mode = deps.authMode ?? webAuthModeFromEnv(env);
    const directLoopback = isDirectLoopback(request, deps);
    const allowSignup = isSignupAllowed(request, mode, deps);

    const humanDeps: HumanDeps = {
      db: await deps.db(),
      commands: deps.commands,
      genId: deps.genId,
      now: deps.now,
      allowSignup,
      sessionLocality: directLoopback ? "local" : "remote",
    };

    let cookieToken: string;
    try {
      const result = await registerHuman({ name, password }, humanDeps);
      cookieToken = result.cookieToken;
    } catch (err) {
      if (err instanceof HumanAuthError) {
        return json(
          err.code ? { error: err.message, code: err.code } : { error: err.message },
          err.status,
        );
      }
      const msg = err instanceof Error ? err.message : String(err);
      return json({ error: `registration failed: ${msg}` }, 500);
    }

    const csrfToken = deps.genId();
    const secure = isHttpsRequest(request, deps);
    const sessionCookie = [
      `nexus_human=${cookieToken}`,
      "Path=/",
      "HttpOnly",
      "SameSite=Lax",
      ...(secure ? ["Secure"] : []),
    ].join("; ");
    const csrfCookie = [
      `nexus_csrf=${csrfToken}`,
      "Path=/",
      "SameSite=Lax",
      ...(secure ? ["Secure"] : []),
    ].join("; ");

    const headers = new Headers({ "content-type": "application/json" });
    headers.append("set-cookie", sessionCookie);
    headers.append("set-cookie", csrfCookie);

    return new Response(JSON.stringify({ ok: true, csrfToken }), {
      status: 200,
      headers,
    });
  };
}

// ── GET handler factory ───────────────────────────────────────────────────────

/**
 * Build the GET handler for `/api/login`.  Returns 200 { name, project } when
 * the cookie is valid, 401 otherwise.  Exported for unit testing.
 */
export function makeGetLoginHandler(deps: GetLoginHandlerDeps) {
  return async function handleGet(request: Request): Promise<Response> {
    const mode = deps.authMode ?? webAuthModeFromEnv(deps.env ?? process.env);
    const directLoopback = isDirectLoopback(request, deps);
    const isTunneled = Boolean(currentSocketLocality()?.remoteAddress?.startsWith("tunnel:"));
    const humanToken = parseCookies(request.headers.get("cookie")).get("nexus_human");
    const deviceCred = extractDeviceTokenFromRequest(request);

    if (deviceCred.hasExplicitDeviceCredential) {
      if (humanToken) {
        return json({ error: "conflicting credentials", directLoopback }, 401);
      }
      if (deps.remoteAccessEnabled !== undefined) {
        const enabled = await Promise.resolve(deps.remoteAccessEnabled());
        if (!enabled) {
          return json(
            {
              error: "remote access is disabled on this node",
              code: "remote_access_disabled",
              directLoopback,
            },
            403,
          );
        }
      }
      if (!deviceCred.token) {
        return json(
          {
            error: "device session revoked or expired",
            code: "device_revoked",
            directLoopback,
          },
          401,
        );
      }
      const storeDb = deps.canonicalDb
        ? await Promise.resolve().then(() => deps.canonicalDb!())
        : await deps.db();
      const resolved = await resolveActiveDeviceSession(storeDb, {
        token: deviceCred.token,
        now: deps.now?.(),
        enforceRemoteAccessEnabled: deps.remoteAccessEnabled === undefined,
      }).catch(() => ({ ok: false as const, reason: "invalid_session" as const }));

      if (!resolved.ok) {
        if (resolved.reason === "remote_access_disabled") {
          return json(
            {
              error: "remote access is disabled on this node",
              code: "remote_access_disabled",
              directLoopback,
            },
            403,
          );
        }
        return json(
          {
            error: "device session revoked or expired",
            code: "device_revoked",
            directLoopback,
          },
          401,
        );
      }

      return json({
        name: resolved.session.label,
        project: "default",
        principalType: "device",
        directLoopback,
        devicePrincipal: {
          deviceId: resolved.session.deviceId,
          sessionId: resolved.session.sessionId,
          keyEpoch: resolved.session.keyEpoch,
          policyRevision: resolved.session.policyRevision,
          grantRevision: resolved.session.grantRevision,
          scopes: resolved.session.scopes,
          resources: resolved.session.resources,
          operateExpiresAt: resolved.session.operateExpiresAt,
        },
      });
    }

    if (isTunneled) {
      return json({ error: "not logged in", directLoopback: false }, 401);
    }

    const identity = humanToken
      ? await currentHuman(humanToken, { db: await deps.db() }).catch(() => null)
      : null;

    if (!identity && isLocalOperatorWebAuthMode(mode) && directLoopback) {
      const local = localOperatorCaller();
      return json({
        name: local.name,
        project: local.project,
        mode,
        principalType: "human",
        directLoopback,
      });
    }
    if (!identity) {
      return json({ error: "not logged in", directLoopback }, 401);
    }

    return json({
      name: identity.name,
      project: identity.project,
      principalType: "human",
      directLoopback,
    });
  };
}

// ── Lazy real deps ────────────────────────────────────────────────────────────

// The conversation store is lazy (first request) to avoid constructing the DB
// handle at module load time (mirrors the read-DB pattern in api/v1/$.ts).
let dbPromise: Promise<Client> | undefined;
function getDbLazy(): Promise<Client> {
  if (!dbPromise) {
    dbPromise = createConversationStore();
    dbPromise.catch(() => { dbPromise = undefined; });
  }
  return dbPromise;
}

function newId(): string {
  const c = globalThis.crypto;
  if (c?.randomUUID) return c.randomUUID().replace(/-/g, "").slice(0, 24);
  return `${Date.now().toString(36)}${Math.floor(Math.random() * 1e9).toString(36)}`;
}

const realHandler = makeLoginHandler({
  db: () => getDbLazy(),
  commands: createCommandIngressSubmitter({} satisfies CommandIngressOptions),
  genId: newId,
  now: () => Date.now(),
});

const realGetHandler = makeGetLoginHandler({
  db: () => getDbLazy(),
  canonicalDb: () => getGatewayStore(),
});

/** Dispatches the login edge for both TanStack Start and the API-only Gateway. */
export async function handleLoginRequest(request: Request): Promise<Response> {
  switch (request.method) {
    case "GET": return realGetHandler(request);
    case "POST": return realHandler(request);
    default: return json({ error: "method not allowed" }, 405);
  }
}

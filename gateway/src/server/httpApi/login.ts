// POST /api/login — registers a web-console human and sets the session cookie.
// GET  /api/login — session check: 200 { name, project } when valid, 401 otherwise.
// DI seam: `makeLoginHandler` / `makeGetLoginHandler` are exported for testing;
// the TanStack Route wires in real deps. Keep it additive: no cookie on error.

import { randomBytes } from "node:crypto";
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
  isLocalOperatorWebAuthMode,
  webAuthModeFromEnv,
  type WebAuthEnv,
  type WebAuthMode,
} from "@server/auth/webAuthMode";
import {
  bearerFromAuthorization,
  currentSocketLocality,
  hasForwardedProxyHeaders,
  isLoopbackRequestUrl,
  isLoopbackSocketAddress,
  LOCAL_OPERATOR_TOKEN_HEADER,
  resolveGatewayCaller,
  type SocketLocalityContext,
} from "@server/auth/requestIdentity";
import { verifyDaemonOperatorToken } from "@server/daemon/ipc";
import { extractDeviceTokenFromRequest, isOwnerPasskeyCaller } from "@server/devices/auth";
import {
  resolveEffectivePublicUrl,
  resolveEffectiveWebAuthnRpId,
  resolveTunnelStatusSnapshot,
} from "@server/devices/routes";
import {
  getOwnerEnrollmentSummary,
  readRemoteAccessPolicy,
  resolveActiveDeviceSession,
} from "@server/devices/store";
import { loadOrCreateNodeSigningIdentity, type NodeSigningIdentity } from "@server/peer/nodeIdentity";
import { gatewayTunnelClient } from "@server/remote/registry";
import type { TunnelClient } from "@server/remote/tunnelClient";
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
  /** Optional local-operator token verifier override for unit tests. */
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
}

export interface GetLoginHandlerDeps {
  db?: () => Promise<Client>;
  canonicalDb?: () => Promise<Client> | Client;
  authMode?: WebAuthMode;
  env?: WebAuthEnv;
  remoteAddress?: string | null;
  now?: () => number;
  remoteAccessEnabled?: () => Promise<boolean> | boolean;
  verifyLocalOperatorToken?: (token: string) => Promise<boolean>;
  nodeSigningIdentity?: () => NodeSigningIdentity;
  tunnelClient?: () => TunnelClient | undefined;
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
  if (isLocalOperatorWebAuthMode(mode)) return false;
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
    let password = typeof body.password === "string" ? body.password : "";

    const env = deps.env ?? process.env;
    const mode = deps.authMode ?? webAuthModeFromEnv(env);
    const directLoopback = isDirectLoopback(request, deps);

    let localOperatorBootstrap = false;
    if (!password && directLoopback) {
      const opHeader = request.headers.get(LOCAL_OPERATOR_TOKEN_HEADER)?.trim();
      const bearer = bearerFromAuthorization(request.headers.get("authorization"));
      const candidateToken =
        opHeader || (bearer && bearer.startsWith("nx_op_") ? bearer : undefined);
      if (candidateToken) {
        const verify = deps.verifyLocalOperatorToken ?? verifyDaemonOperatorToken;
        if (await verify(candidateToken)) {
          localOperatorBootstrap = true;
          password = randomBytes(32).toString("hex");
        } else {
          return json({ error: "invalid local operator token" }, 401);
        }
      }
    }

    const effectiveName = name || (localOperatorBootstrap ? "local-operator" : "");
    if (!effectiveName) return json({ error: "name is required" }, 400);
    if (!password) return json({ error: "password is required" }, 400);

    const allowSignup = localOperatorBootstrap || isSignupAllowed(request, mode, deps);

    const humanDeps: HumanDeps = {
      db: await deps.db(),
      commands: deps.commands,
      genId: deps.genId,
      now: deps.now,
      allowSignup,
      sessionLocality: directLoopback ? "local" : "remote",
      verifiedLocalOperator: localOperatorBootstrap,
    };

    let cookieToken: string;
    try {
      const result = await registerHuman({ name: effectiveName, password }, humanDeps);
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

    return new Response(
      JSON.stringify(
        localOperatorBootstrap
          ? { ok: true, csrfToken, mode: "local-operator" }
          : { ok: true, csrfToken },
      ),
      {
        status: 200,
        headers,
      },
    );
  };
}

// ── GET handler factory ───────────────────────────────────────────────────────

/**
 * Build the GET handler for `/api/login`.  Returns 200 { name, project } when
 * the cookie is valid, 401 otherwise.  Exported for unit testing.
 */
async function readLoginOwnerMetadata(
  storeDb: Client | undefined,
  deps: GetLoginHandlerDeps,
): Promise<{
  ownerEnrolled: boolean;
  ownerName: string | null;
  remoteAccessEnabled: boolean;
  webAuthnRpId: string | null;
}> {
  const explicitEnabled =
    deps.remoteAccessEnabled !== undefined
      ? await Promise.resolve(deps.remoteAccessEnabled())
      : undefined;
  if (!storeDb) {
    return {
      ownerEnrolled: false,
      ownerName: null,
      remoteAccessEnabled: Boolean(explicitEnabled),
      webAuthnRpId: null,
    };
  }
  const [ownerSummary, policy] = await Promise.all([
    getOwnerEnrollmentSummary(storeDb),
    readRemoteAccessPolicy(storeDb),
  ]);
  const remoteAccessEnabled = explicitEnabled ?? policy.enabled;
  let webAuthnRpId: string | null = null;
  if (remoteAccessEnabled) {
    try {
      const signing = (deps.nodeSigningIdentity ?? (() => loadOrCreateNodeSigningIdentity()))();
      const tunnelClient = (deps.tunnelClient ?? gatewayTunnelClient)();
      const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
      const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
      webAuthnRpId = resolveEffectiveWebAuthnRpId(policy, effectivePublicUrl);
    } catch {
      webAuthnRpId = null;
    }
  }
  return {
    ownerEnrolled: ownerSummary.ownerEnrolled,
    ownerName: ownerSummary.ownerName,
    remoteAccessEnabled,
    webAuthnRpId,
  };
}

export function makeGetLoginHandler(deps: GetLoginHandlerDeps) {
  return async function handleGet(request: Request): Promise<Response> {
    const mode = deps.authMode ?? webAuthModeFromEnv(deps.env ?? process.env);
    const directLoopback = isDirectLoopback(request, deps);
    const isTunneled = Boolean(currentSocketLocality()?.remoteAddress?.startsWith("tunnel:"));
    const humanToken = parseCookies(request.headers.get("cookie")).get("nexus_human");
    const deviceCred = extractDeviceTokenFromRequest(request);
    const storeDb = deps.canonicalDb
      ? await Promise.resolve().then(() => deps.canonicalDb!()).catch(() => undefined)
      : deps.db
        ? await deps.db().catch(() => undefined)
        : await getGatewayStore().catch(() => undefined);
    const meta = await readLoginOwnerMetadata(storeDb, deps);

    if (deviceCred.hasExplicitDeviceCredential) {
      if (humanToken) {
        return json({ error: "conflicting credentials", directLoopback, ...meta, principalType: null }, 401);
      }
      if (!meta.remoteAccessEnabled) {
        return json(
          {
            error: "remote access is disabled on this node",
            code: "remote_access_disabled",
            directLoopback,
            ...meta,
            principalType: null,
          },
          403,
        );
      }
      if (!deviceCred.token || !storeDb) {
        return json(
          {
            error: "device session revoked or expired",
            code: "device_revoked",
            directLoopback,
            ...meta,
            principalType: null,
          },
          401,
        );
      }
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
              ...meta,
              principalType: null,
            },
            403,
          );
        }
        return json(
          {
            error: "device session revoked or expired",
            code: "device_revoked",
            directLoopback,
            ...meta,
            principalType: null,
          },
          401,
        );
      }

      if (resolved.session.role === "owner") {
        return json({
          name: resolved.session.ownerName ?? resolved.session.label,
          project: "default",
          role: "owner",
          principalType: "owner",
          directLoopback,
          ...meta,
          ownerSession: {
            deviceId: resolved.session.deviceId,
            sessionId: resolved.session.sessionId,
            keyEpoch: resolved.session.keyEpoch,
            policyRevision: resolved.session.policyRevision,
            expiresAt: resolved.session.expiresAt,
          },
        });
      }

      return json({
        name: resolved.session.label,
        project: "default",
        role: "device",
        principalType: "device",
        directLoopback,
        ...meta,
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
      return json({ error: "not logged in", directLoopback: false, ...meta, principalType: null }, 401);
    }

    const opHeader = request.headers.has(LOCAL_OPERATOR_TOKEN_HEADER);
    const bearer = bearerFromAuthorization(request.headers.get("authorization"));
    if (opHeader || (bearer && bearer.startsWith("nx_op_")) || (bearer && !bearer.startsWith("nx_dev_"))) {
      const dbFn = deps.db ?? (async () => storeDb!);
      const resolved = await resolveGatewayCaller(
        request,
        {
          db: dbFn,
          canonicalDb: deps.canonicalDb,
          authMode: mode,
          now: deps.now,
          remoteAddress: deps.remoteAddress,
          verifyLocalOperatorToken: deps.verifyLocalOperatorToken ?? verifyDaemonOperatorToken,
          remoteAccessEnabled: deps.remoteAccessEnabled,
        },
        { rejectInvalidExplicit: true, requireIdentity: true },
      );
      if ("rejection" in resolved || !resolved.caller) {
        return json({ error: "not logged in", directLoopback, ...meta, principalType: null }, 401);
      }
      return json({
        name: resolved.caller.name,
        project: resolved.caller.project,
        mode,
        principalType: isOwnerPasskeyCaller(resolved.caller) ? "owner" : "human",
        directLoopback,
        ...meta,
      });
    }

    const identity =
      humanToken && (deps.db || storeDb)
        ? await currentHuman(humanToken, { db: deps.db ? await deps.db() : storeDb!, now: deps.now }).catch(() => null)
        : null;
    if (!identity) {
      return json({ error: "not logged in", directLoopback, ...meta, principalType: null }, 401);
    }

    return json({
      name: identity.name,
      project: identity.project,
      principalType: "human",
      directLoopback,
      ...meta,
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

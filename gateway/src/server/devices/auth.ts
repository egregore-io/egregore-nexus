import type { Client } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";

import type {
  DevicePrincipal,
  DevicePrincipalScope,
  GatewayCallerIdentity,
  PrincipalScope,
} from "../api/http";
import { HUMAN_ADMIN_SCOPES } from "../auth/principal";
import { resolveLocalOperatorName } from "../auth/webAuthMode";
import { parseCookies } from "../http/cookies";
import { isDeviceLensStoreRoute, isDevicePrincipalAllowedApiRoute } from "../remote/tunnelProtocol";
import { ALLOWED_DEVICE_OPERATE_ACTIONS, type DeviceOperateAction } from "./crypto";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "./sessionHub";
import {
  isDeviceSessionStillActive,
  resolveActiveDeviceSession,
} from "./store";

export const DEVICE_SESSION_COOKIE_NAME = "nexus_device_session";

function bearerFromAuthHeader(header: string | null): string | undefined {
  if (!header) return undefined;
  return /^Bearer\s+(.+)$/i.exec(header.trim())?.[1]?.trim() || undefined;
}

/** Check whether a request explicitly carries a device credential (bearer `nx_dev_` or device cookie). */
export function extractDeviceTokenFromRequest(request: Request): {
  token: string | undefined;
  hasExplicitDeviceCredential: boolean;
} {
  const bearer = bearerFromAuthHeader(request.headers.get("authorization"));
  if (bearer && bearer.startsWith("nx_dev_")) {
    return { token: bearer, hasExplicitDeviceCredential: true };
  }
  const cookieHeader = request.headers.get("cookie") ?? "";
  const parsed = parseCookies(cookieHeader);
  if (parsed.has(DEVICE_SESSION_COOKIE_NAME)) {
    const val = parsed.get(DEVICE_SESSION_COOKIE_NAME)?.trim();
    return { token: val || undefined, hasExplicitDeviceCredential: true };
  }
  const hasRawCookieName = cookieHeader.split(";").some((part) => {
    const name = (part.split("=", 1)[0] ?? "").trim();
    return name === DEVICE_SESSION_COOKIE_NAME;
  });
  return { token: undefined, hasExplicitDeviceCredential: hasRawCookieName };
}

export function devicePrincipalToGatewayScopes(
  scopes: ReadonlySet<DevicePrincipalScope>,
): PrincipalScope[] {
  const out = new Set<PrincipalScope>();
  if (scopes.has("read")) {
    out.add("message:read");
    out.add("thread:read");
    out.add("search:read");
    out.add("agent:read");
  }
  if (scopes.has("message")) {
    out.add("message:send");
  }
  if (scopes.has("operate")) {
    out.add("agent:configure");
  }
  return [...out];
}

export type DeviceCallerResolution =
  | { kind: "none" }
  | { kind: "caller"; caller: GatewayCallerIdentity }
  | { kind: "disabled" }
  | { kind: "invalid" };

export function isOwnerPasskeyCaller(caller: GatewayCallerIdentity | undefined): boolean {
  return Boolean(
    caller?.ownerSession &&
      caller.access === "owner" &&
      !caller.devicePrincipal &&
      caller.tier === Tier.Admin &&
      caller.kind === Kind.Human,
  );
}

export async function resolveDeviceCallerFromToken(
  db: Client,
  token: string,
  options: { now?: number; enforceRemoteAccessEnabled?: boolean } = {},
): Promise<DeviceCallerResolution> {
  const res = await resolveActiveDeviceSession(db, {
    token,
    now: options.now,
    enforceRemoteAccessEnabled: options.enforceRemoteAccessEnabled,
  });
  if (!res.ok) {
    return res.reason === "remote_access_disabled" ? { kind: "disabled" } : { kind: "invalid" };
  }
  if (res.session.role === "owner") {
    const ownerName = res.session.ownerName?.trim() || resolveLocalOperatorName();
    const caller: GatewayCallerIdentity = {
      id: `owner:${res.session.deviceId}`,
      name: ownerName,
      project: "default",
      kind: Kind.Human,
      locality: Locality.External,
      access: "owner",
      principalId: `owner:${res.session.deviceId}`,
      tier: Tier.Admin,
      credentialFacet: "device",
      sessionLocality: "remote",
      sessionId: res.session.sessionId,
      runtimeId: res.session.sessionId,
      scopes: [...HUMAN_ADMIN_SCOPES],
      expiresAt: res.session.expiresAt,
      ownerSession: {
        deviceId: res.session.deviceId,
        sessionId: res.session.sessionId,
        keyEpoch: res.session.keyEpoch,
        policyRevision: res.session.policyRevision,
        expiresAt: res.session.expiresAt,
        idleTimeoutMs: res.session.idleTimeoutMs,
        ownerName: res.session.ownerName,
      },
    };
    return { kind: "caller", caller };
  }
  const scopeSet = new Set<DevicePrincipalScope>(res.session.scopes);
  const caller: GatewayCallerIdentity = {
    id: `device:${res.session.deviceId}`,
    name: resolveLocalOperatorName(),
    project: "default",
    kind: Kind.Human,
    locality: Locality.External,
    access: "device",
    principalId: `device:${res.session.deviceId}`,
    tier: Tier.Agent,
    credentialFacet: "device",
    sessionLocality: "remote",
    sessionId: res.session.sessionId,
    runtimeId: res.session.sessionId,
    scopes: devicePrincipalToGatewayScopes(scopeSet),
    expiresAt: res.session.expiresAt,
    devicePrincipal: {
      deviceId: res.session.deviceId,
      sessionId: res.session.sessionId,
      keyEpoch: res.session.keyEpoch,
      policyRevision: res.session.policyRevision,
      grantRevision: res.session.grantRevision,
      scopes: scopeSet,
      resources: res.session.resources,
      operateExpiresAt: res.session.operateExpiresAt,
      expiresAt: res.session.expiresAt,
      idleTimeoutMs: res.session.idleTimeoutMs,
    },
  };
  return { kind: "caller", caller };
}

/**
 * Resource-scoped grant check matching Core `RemoteDeviceResources`:
 * - Explicit denies ALWAYS win over allows.
 * - Empty `agentIds` / `threadIds` NEVER mean "all" (deny by default).
 * - Empty `projectIds` permits the default project; non-empty restricts to listed projects.
 */
export function isDeviceResourceAllowed(
  dp: DevicePrincipal,
  kind: "agent" | "thread" | "project",
  id: string,
): boolean {
  const clean = id.trim();
  if (!clean) return false;
  if (kind === "agent") {
    if (dp.resources.denyAgentIds.includes(clean)) return false;
    return dp.resources.agentIds.includes(clean);
  }
  if (kind === "thread") {
    if (dp.resources.denyThreadIds.includes(clean)) return false;
    return dp.resources.threadIds.includes(clean);
  }
  if (dp.resources.projectIds.length === 0) return true;
  return dp.resources.projectIds.includes(clean);
}

/**
 * Check bounded `operate` scope + `<=24h` expiry + explicit declared action allowlist.
 */
export function checkDeviceOperateGrant(
  dp: DevicePrincipal,
  requiredAction: DeviceOperateAction,
  now = Date.now(),
): { ok: true } | { ok: false; code: string; message: string } {
  if (!dp.scopes.has("operate")) {
    return {
      ok: false,
      code: "scope_not_granted",
      message: "owner device lacks required scope: operate",
    };
  }
  if (dp.operateExpiresAt === null || dp.operateExpiresAt === undefined) {
    return {
      ok: false,
      code: "operate_expired",
      message: "device operate grant requires bounded operateExpiresAt",
    };
  }
  if (now > dp.operateExpiresAt) {
    return {
      ok: false,
      code: "operate_expired",
      message: "device operate grant has expired",
    };
  }
  if (
    !ALLOWED_DEVICE_OPERATE_ACTIONS.includes(requiredAction) ||
    !dp.resources.operateActions.includes(requiredAction)
  ) {
    return {
      ok: false,
      code: "operate_action_not_granted",
      message: `owner device lacks '${requiredAction}' operate action`,
    };
  }
  return { ok: true };
}

export function deviceScopeFailureResponse(
  caller: GatewayCallerIdentity | undefined,
  requiredScope: DevicePrincipalScope,
): Response | null {
  if (!caller?.devicePrincipal) return null;
  if (caller.devicePrincipal.scopes.has(requiredScope)) return null;
  return Response.json(
    {
      error: {
        code: "forbidden",
        message: `owner device lacks required scope: ${requiredScope}`,
      },
    },
    { status: 403 },
  );
}

/**
 * Fail-closed HTTP route gate for `devicePrincipal` callers on `/api/v1/*`.
 * Enforces privilege boundaries:
 * - `acp-requests/respond` requires `operate` scope (phone `/lens` operator approval path).
 * - `PUT /api/v1/agents/:agentId/permissions/auto-approve` requires `operate` scope.
 * - `/devices/*`, `/admin/*`, `/links/*`, `/relay/*`, `/mcp/*`, `/auth/*`, `/sources/*` are forbidden.
 * - `read` allows bounded read/observe endpoints only.
 * - `message` allows `POST /api/v1/messages`.
 * - `operate` allows ACP config (`POST /api/v1/sessions/:id/acp` for non-read methods) and permission answers.
 */
export function checkDevicePrincipalApiRoute(
  caller: GatewayCallerIdentity | undefined,
  method: string,
  rawPath: string,
): { status: 403; code: string; message: string } | null {
  const dp = caller?.devicePrincipal;
  if (!dp) return null;

  const upper = method.toUpperCase();
  const path = rawPath.replace(/\/+$/, "") || "/";

  if (
    upper === "POST" &&
    /^\/api\/v1\/sessions\/[^/]+\/acp-requests\/[^/]+\/respond$/.test(path)
  ) {
    if (!dp.scopes.has("operate")) {
      const requestId = path.split("/").slice(-2, -1)[0] ?? "";
      console.warn("[gateway.permissions] respond refused", {
        status: 403,
        code: "scope_not_granted",
        path,
        requestId,
        deviceId: dp.deviceId,
      });
      return {
        status: 403,
        code: "scope_not_granted",
        message: "owner device lacks required scope: operate",
      };
    }
    return null;
  }

  if (
    upper === "PUT" &&
    /^\/api\/v1\/agents\/[^/]+\/permissions\/auto-approve$/.test(path)
  ) {
    if (!dp.scopes.has("operate")) {
      return {
        status: 403,
        code: "scope_not_granted",
        message: "owner device lacks required scope: operate",
      };
    }
    return null;
  }

  if (
    path === "/api/v1/devices" ||
    path.startsWith("/api/v1/devices/") ||
    path === "/api/v1/admin" ||
    path.startsWith("/api/v1/admin/") ||
    path === "/api/v1/links" ||
    path.startsWith("/api/v1/links/") ||
    path === "/api/v1/relay" ||
    path.startsWith("/api/v1/relay/") ||
    path === "/api/v1/mcp" ||
    path.startsWith("/api/v1/mcp/") ||
    path === "/api/v1/auth" ||
    path.startsWith("/api/v1/auth/") ||
    path === "/api/v1/sources" ||
    path.startsWith("/api/v1/sources/")
  ) {
    return {
      status: 403,
      code: "forbidden",
      message: "owner devices cannot access administration or link endpoints",
    };
  }

  // Delegate store scopes to enforceLensStoreCaller, including reads with a write grant.
  if (isDeviceLensStoreRoute(upper, path)) return null;

  if (upper === "GET") {
    if (!dp.scopes.has("read")) {
      return {
        status: 403,
        code: "forbidden",
        message: "owner device lacks required scope: read",
      };
    }
    if (
      path === "/api/v1/history" ||
      path === "/api/v1/search" ||
      /^\/api\/v1\/sessions\/[^/]+\/acp-requests$/.test(path) ||
      /^\/api\/v1\/agent-sessions\/[^/]+\/(history|recording)$/.test(path)
    ) {
      return {
        status: 403,
        code: "forbidden_for_device_read",
        message: `${path} is forbidden under owner device read scope`,
      };
    }
    const allowedGet = isDevicePrincipalAllowedApiRoute("GET", path);

    if (!allowedGet) {
      return {
        status: 403,
        code: "forbidden",
        message: `owner device is not permitted to read ${path}`,
      };
    }
    return null;
  }

  if (upper === "POST" && path === "/api/v1/notifications/read") {
    if (!dp.scopes.has("read")) {
      return {
        status: 403,
        code: "forbidden",
        message: "owner device lacks required scope: read",
      };
    }
    return null;
  }

  if (upper === "POST" && path === "/api/v1/messages") {
    if (!dp.scopes.has("message")) {
      return {
        status: 403,
        code: "forbidden",
        message: "owner device lacks required scope: message",
      };
    }
    return null;
  }

  if (upper === "POST" && /^\/api\/v1\/sessions\/[^/]+\/acp$/.test(path)) {
    if (!dp.scopes.has("operate")) {
      return {
        status: 403,
        code: "forbidden",
        message: "owner device lacks required scope: operate",
      };
    }
    return null;
  }

  return {
    status: 403,
    code: "forbidden",
    message: `owner device is not permitted to invoke ${upper} ${path}`,
  };
}

export interface BindDeviceSseOptions {
  hub?: DeviceSessionHub;
  db?: Client;
  resourceKind?: "agent" | "thread";
  resourceId?: string;
  now?: () => number;
}

/**
 * Bind an SSE stream Request's AbortSignal to `DeviceSessionHub` for a `devicePrincipal`,
 * so device revocation, `remote_access: false`, expiry, idle timeout, or live grant removal
 * immediately closes active SSE streams.
 *
 * Also closes the held-auth revocation race by re-verifying `isDeviceSessionStillActive`
 * immediately AFTER `hub.register(...)` before any SSE frame is emitted.
 */
export async function bindDeviceSseStream(
  request: Request,
  caller: GatewayCallerIdentity | undefined,
  hubOrOptions: DeviceSessionHub | BindDeviceSseOptions = sharedDeviceSessionHub,
  extraOptions?: Omit<BindDeviceSseOptions, "hub">,
): Promise<Request> {
  const dp = caller?.devicePrincipal;
  const owner = caller?.ownerSession;
  if (!dp && !owner) return request;

  const deviceId = dp?.deviceId ?? owner!.deviceId;
  const sessionId = dp?.sessionId ?? owner!.sessionId;
  const expiresAt = dp?.expiresAt ?? owner!.expiresAt;
  const idleTimeoutMs = dp?.idleTimeoutMs ?? owner!.idleTimeoutMs;
  const policyRevision = dp?.policyRevision ?? owner!.policyRevision;
  const grantRevision = dp?.grantRevision;

  const opts: BindDeviceSseOptions =
    "register" in hubOrOptions
      ? { hub: hubOrOptions, ...extraOptions }
      : hubOrOptions;
  const hub = opts.hub ?? sharedDeviceSessionHub;
  const controller = new AbortController();

  const reg = hub.register(
    deviceId,
    (_code, reason) => {
      controller.abort(new Error(reason));
    },
    {
      sessionId,
      expiresAt,
      idleTimeoutMs,
      now: opts.now,
      ...(dp
        ? {
            onGrantsUpdated: (nextPrincipal: DevicePrincipal) => {
              if (!nextPrincipal.scopes.has("read")) {
                controller.abort(new Error("device_grants_changed"));
                return;
              }
              if (
                opts.resourceKind &&
                opts.resourceId &&
                !isDeviceResourceAllowed(nextPrincipal, opts.resourceKind, opts.resourceId)
              ) {
                controller.abort(new Error("device_grants_changed"));
              }
            },
          }
        : {}),
    },
  );
  const onParentAbort = () => {
    reg();
    controller.abort(request.signal.reason);
  };
  if (request.signal.aborted) {
    onParentAbort();
  } else {
    request.signal.addEventListener("abort", onParentAbort, { once: true });
    controller.signal.addEventListener("abort", () => {
      request.signal.removeEventListener("abort", onParentAbort);
      reg();
    }, { once: true });
  }

  if (opts.db && !controller.signal.aborted) {
    const check = await isDeviceSessionStillActive(
      opts.db,
      sessionId,
      deviceId,
      policyRevision,
      grantRevision,
      {
        now: opts.now?.(),
        idleTimeoutMs,
      },
    ).catch(() => ({ active: false, reason: "device_revoked", principal: undefined }));
    if (!check.active) {
      reg();
      controller.abort(new Error(check.reason ?? "device_revoked"));
    } else if (
      dp &&
      check.principal &&
      opts.resourceKind &&
      opts.resourceId &&
      !isDeviceResourceAllowed(check.principal, opts.resourceKind, opts.resourceId)
    ) {
      reg();
      controller.abort(new Error("resource_not_granted"));
    }
  }

  return new Request(request.url, {
    method: request.method,
    headers: request.headers,
    signal: controller.signal,
  });
}

/**
 * Wrap an SSE Response so aborting `signal` (revocation, remote_access off,
 * expiry, idle timeout, or live grant removal) immediately closes the client
 * stream and cancels the underlying SSE producer.
 */
export function abortableSseResponse(response: Response, signal: AbortSignal): Response {
  const source = response.body;
  if (!source) return response;
  const reader = source.getReader();
  let closed = false;
  let onAbort: (() => void) | undefined;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const closeStream = () => {
        if (closed) return;
        closed = true;
        if (onAbort) {
          signal.removeEventListener("abort", onAbort);
          onAbort = undefined;
        }
        void reader.cancel().catch(() => {});
        try {
          controller.close();
        } catch {
          // Stream may already be closed/errored.
        }
      };
      onAbort = closeStream;
      if (signal.aborted) {
        closeStream();
        return;
      }
      signal.addEventListener("abort", closeStream, { once: true });
    },
    async pull(controller) {
      if (closed || signal.aborted) return;
      try {
        const next = await reader.read();
        if (closed) return;
        if (next.done) {
          closed = true;
          if (onAbort) {
            signal.removeEventListener("abort", onAbort);
            onAbort = undefined;
          }
          controller.close();
          return;
        }
        controller.enqueue(next.value);
      } catch (err) {
        if (closed) return;
        closed = true;
        if (onAbort) {
          signal.removeEventListener("abort", onAbort);
          onAbort = undefined;
        }
        try {
          controller.error(err);
        } catch {
          // Ignore already-closed controller.
        }
      }
    },
    async cancel(reason) {
      closed = true;
      if (onAbort) {
        signal.removeEventListener("abort", onAbort);
        onAbort = undefined;
      }
      await reader.cancel(reason).catch(() => {});
    },
  });

  return new Response(stream, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
}

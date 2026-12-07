import type { Client } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";

import type {
  DevicePrincipalScope,
  GatewayCallerIdentity,
  PrincipalScope,
} from "../api/http";
import { resolveLocalOperatorName } from "../auth/webAuthMode";
import { parseCookies } from "../http/cookies";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "./sessionHub";
import { resolveActiveDeviceSession } from "./store";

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
  const scopeSet = new Set<DevicePrincipalScope>(res.session.scopes);
  const caller: GatewayCallerIdentity = {
    id: `device:${res.session.deviceId}`,
    name: resolveLocalOperatorName(),
    project: "default",
    kind: Kind.Human,
    locality: Locality.External,
    tier: Tier.Agent,
    credentialFacet: "device",
    sessionLocality: "remote",
    sessionId: res.session.sessionId,
    scopes: devicePrincipalToGatewayScopes(scopeSet),
    expiresAt: res.session.expiresAt,
    devicePrincipal: {
      deviceId: res.session.deviceId,
      sessionId: res.session.sessionId,
      keyEpoch: res.session.keyEpoch,
      policyRevision: res.session.policyRevision,
      scopes: scopeSet,
    },
  };
  return { kind: "caller", caller };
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
 * Enforces T-956/T-957 privilege boundaries:
 * - `acp-requests/respond` is ALWAYS `403 remote_permission_approval_disabled` (paul f8bf4ab2).
 * - `/devices/*`, `/admin/*`, `/links/*`, `/relay/*`, `/mcp/*`, `/auth/*`, `/sources/*` are forbidden.
 * - `read` allows bounded read/observe endpoints only.
 * - `message` allows `POST /api/v1/messages`.
 * - `operate` allows non-permission ACP config (`POST /api/v1/sessions/:id/acp` for non-read methods).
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
    return {
      status: 403,
      code: "remote_permission_approval_disabled",
      message: "remote permission approval is disabled until T-976 approval-proof contract ships",
    };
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

  if (upper === "GET") {
    if (!dp.scopes.has("read")) {
      return {
        status: 403,
        code: "forbidden",
        message: "owner device lacks required scope: read",
      };
    }
    const allowedGet =
      path === "/api/v1/whoami" ||
      path === "/api/v1/capabilities" ||
      path === "/api/v1/openapi" ||
      path === "/api/v1/members" ||
      path === "/api/v1/members/events" ||
      path === "/api/v1/runtimes" ||
      path === "/api/v1/threads" ||
      /^\/api\/v1\/threads\/[^/]+\/(header|history|members)$/.test(path) ||
      /^\/api\/v1\/dms\/[^/]+\/history$/.test(path) ||
      path === "/api/v1/history" ||
      path === "/api/v1/search" ||
      path === "/api/v1/topics" ||
      path === "/api/v1/notifications" ||
      path === "/api/v1/projects" ||
      /^\/api\/v1\/messages\/[^/]+$/.test(path) ||
      /^\/api\/v1\/agents\/[^/]+$/.test(path) ||
      /^\/api\/v1\/agents\/[^/]+\/runtimes$/.test(path) ||
      /^\/api\/v1\/agent-sessions\/[^/]+\/(events|history|presence)$/.test(path) ||
      /^\/api\/v1\/sessions\/[^/]+\/(config|models|acp-requests|hitl-status|presence)$/.test(path);

    if (!allowedGet) {
      return {
        status: 403,
        code: "forbidden",
        message: `owner device is not permitted to read ${path}`,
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

/**
 * Bind an SSE stream Request's AbortSignal to `DeviceSessionHub` for a `devicePrincipal`,
 * so device revocation or `remote_access: false` immediately closes active SSE streams.
 */
export function bindDeviceSseStream(
  request: Request,
  caller: GatewayCallerIdentity | undefined,
  hub: DeviceSessionHub = sharedDeviceSessionHub,
): Request {
  const dp = caller?.devicePrincipal;
  if (!dp) return request;
  const controller = new AbortController();
  const unregister = hub.register(
    dp.deviceId,
    (_code, reason) => {
      controller.abort(new Error(reason));
    },
    dp.sessionId,
  );
  const onParentAbort = () => {
    unregister();
    controller.abort(request.signal.reason);
  };
  if (request.signal.aborted) {
    onParentAbort();
  } else {
    request.signal.addEventListener("abort", onParentAbort, { once: true });
    controller.signal.addEventListener("abort", () => {
      request.signal.removeEventListener("abort", onParentAbort);
      unregister();
    }, { once: true });
  }
  return new Request(request.url, {
    method: request.method,
    headers: request.headers,
    signal: controller.signal,
  });
}

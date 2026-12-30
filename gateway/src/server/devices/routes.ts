import { lstatSync, readFileSync } from "node:fs";
import { isIP } from "node:net";
import { androidBinding, androidExchange, bindingId, consumePhoneCode, issuePhoneCode, requirePhoneOrigin } from "./androidLogin";
import {
  resolveAllowedAndroidWebAuthnOrigins,
  type AndroidAppLinkEntry,
} from "./androidAssetLinks";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { z } from "zod";

import type { ApiRequest, GatewayCallerIdentity } from "../api/http";
import {
  isDirectLoopbackRequest,
  bearerFromAuthorization,
  hasForwardedProxyHeaders,
} from "../auth/requestIdentity";
import { isLocalOperatorCaller } from "../auth/webAuthMode";
import { parseCookies } from "../http/cookies";
import {
  loadOrCreateNodeSigningIdentity,
  resolveNexusHome,
  type NodeSigningIdentity,
} from "../peer/nodeIdentity";
import type { PeerLinkManager } from "../peer/manager";
import { gatewayPeerLinkManager } from "../peer/registry";
import { broadcastOwnerCredentialsToOwnerPeers } from "../peer/sessionProxy";
import { listPendingRevocations, recordPendingRevocations } from "./replication";
import { gatewayTunnelClient } from "../remote/registry";
import type { TunnelClient, TunnelStatusSnapshot } from "../remote/tunnelClient";
import { buildTunnelPublicUrl } from "../remote/tunnelProtocol";
import { resolveLocalOwnerAgentId } from "../store/ownerIdBackfill";
import type { DeviceAuthoritySync } from "./coreSync";
import {
  ALLOWED_DEVICE_OPERATE_ACTIONS,
  DEVICE_AUTH_KINDS,
  DEVICE_KINDS,
  type WebAuthnAssertionInput,
} from "./crypto";
import { isOwnerPasskeyCaller } from "./auth";
import { sharedDeviceSessionHub, type DeviceSessionHub } from "./sessionHub";
import {
  approveDeviceEnrollment,
  claimDeviceEnrollment,
  DEFAULT_DEVICE_SESSION_TTL_MS,
  DEFAULT_REVOKE_SCOPE,
  DeviceStoreError,
  FIRST_PASSKEY_DEFAULT,
  getDeviceEnrollmentStatus,
  getOwnerEnrollmentSummary,
  issueDeviceAuthChallenge,
  issueDeviceEnrollment,
  issueOwnerRegistrationChallenge,
  listDeviceEnrollments,
  listOwnerDevices,
  logoutDeviceSession,
  readRemoteAccessPolicy,
  refuseDeviceEnrollment,
  registerOwnerPasskey,
  REMOTE_ACCESS_CARRIER_MODES,
  REQUIRE_SIGNUP_BEFORE_PAIRING,
  resolveDefaultRemoteRelayUrl,
  tryResolveDefaultRemoteRelayUrl,
  resolveActiveDeviceSession,
  revokeAllOwnerPasskeys,
  revokeDevice,
  updateDeviceGrants,
  updateRemoteAccessPolicy,
  verifyDeviceAuthChallenge,
  type RemoteAccessPolicyState,
} from "./store";

function isOperatorOrOwnerCaller(caller: GatewayCallerIdentity | undefined): boolean {
  return isLocalOperatorCaller(caller) || isOwnerPasskeyCaller(caller);
}

export const DEVICE_SESSION_COOKIE = "nexus_device_session";
const DEVICE_SESSION_COOKIE_MAX_AGE_SECONDS = Math.floor(DEFAULT_DEVICE_SESSION_TTL_MS / 1000);

function buildDeviceSessionCookie(token: string, isHttps: boolean): string {
  return `${DEVICE_SESSION_COOKIE}=${token}; HttpOnly; SameSite=Lax; Path=/; Max-Age=${DEVICE_SESSION_COOKIE_MAX_AGE_SECONDS}${isHttps ? "; Secure" : ""}`;
}

const createEnrollmentSchema = z
  .object({
    ttlMs: z.number().finite().optional(),
  })
  .strict();

const nonBlankIdSchema = z.string().trim().min(1);

const deviceResourcesSchema = z
  .object({
    agentIds: z.array(nonBlankIdSchema).optional(),
    threadIds: z.array(nonBlankIdSchema).optional(),
    projectIds: z.array(nonBlankIdSchema).optional(),
    operateActions: z.array(z.enum(ALLOWED_DEVICE_OPERATE_ACTIONS)).optional(),
    denyAgentIds: z.array(nonBlankIdSchema).optional(),
    denyThreadIds: z.array(nonBlankIdSchema).optional(),
  })
  .strict();

const approveEnrollmentSchema = z
  .object({
    confirmationCode: z.string().min(1),
    role: z.enum(["device", "owner"]).optional(),
    ownerName: z.string().max(80).optional(),
    scopes: z.array(z.string()).optional(),
    resources: deviceResourcesSchema.optional(),
    operateTtlMs: z.number().finite().optional(),
  })
  .strict();

const refuseEnrollmentSchema = z
  .object({
    reason: z.string().max(240).optional(),
  })
  .strict();

const updateGrantsSchema = z
  .object({
    scopes: z.array(z.string()),
    resources: deviceResourcesSchema.optional(),
    operateTtlMs: z.number().finite().optional(),
  })
  .strict();

const revokeDeviceSchema = z
  .object({
    reason: z.string().max(240).optional(),
    scope: z.enum(["everywhere", "local"]).optional(),
  })
  .strict();

const revokeOwnerSchema = z
  .object({
    reason: z.string().max(240).optional(),
    scope: z.enum(["everywhere", "local"]).optional(),
  })
  .strict();

const updateRemoteAccessSchema = z
  .object({
    enabled: z.boolean(),
    carrierMode: z.enum(REMOTE_ACCESS_CARRIER_MODES).optional(),
    publicUrl: z.string().nullable().optional(),
    relayUrl: z.string().nullable().optional(),
    relayConsentAccepted: z.boolean().optional(),
  })
  .strict();

const assertionSchema = z
  .object({
    authenticatorDataB64: z.string().min(1),
    clientDataJSONB64: z.string().min(1),
    signatureB64: z.string().min(1),
    type: z.enum(["webauthn.get", "webauthn.create"]).optional(),
  })
  .strict();

const claimEnrollmentSchema = z
  .object({
    pairingCode: z.string().min(1),
    label: z.string().min(1).max(80),
    deviceKind: z.enum(DEVICE_KINDS),
    authKind: z.enum(DEVICE_AUTH_KINDS),
    publicKeySpkiB64: z.string().min(1),
    credentialId: z.string().max(512).optional(),
    proofSignatureB64: z.string().min(1).optional(),
    proofAssertion: assertionSchema.optional(),
  })
  .strict();

const challengeSchema = z
  .object({
    android: androidBinding.optional(),
    deviceId: z.string().min(1).optional(),
    role: z.enum(["device", "owner"]).optional(),
  })
  .strict()
  .refine((v) => Boolean(v.deviceId) || v.role === "owner", {
    message: "deviceId or role='owner' is required",
  });

const verifySchema = z
  .object({
    android: androidBinding.optional(),
    deviceId: z.string().min(1).optional(),
    credentialId: z.string().min(1).max(512).optional(),
    challengeId: z.string().min(1),
    keyEpoch: z.number().int().min(1),
    signatureB64: z.string().min(1).optional(),
    assertion: assertionSchema.optional(),
  })
  .strict()
  .refine((v) => Boolean(v.deviceId) || Boolean(v.credentialId), {
    message: "deviceId or credentialId is required",
  });

const ownerChallengeSchema = z
  .object({
    ownerName: z.string().max(80).optional(),
    label: z.string().max(80).optional(),
  })
  .strict();

const ownerRegisterSchema = z
  .object({
    challengeId: z.string().min(1),
    ownerName: z.string().min(1).max(80),
    label: z.string().min(1).max(80).optional(),
    deviceKind: z.enum(DEVICE_KINDS).optional(),
    authKind: z.enum(DEVICE_AUTH_KINDS).optional(),
    publicKeySpkiB64: z.string().min(1),
    credentialId: z.string().min(1).max(512),
    proofAssertion: assertionSchema,
  })
  .strict();

const enrollStatusSchema = z
  .object({
    enrollmentId: z.string().min(1),
    publicKeyFingerprint: z.string().min(1),
  })
  .strict();

export interface DeviceRoutesDeps {
  db: () => Promise<Client> | Client;
  now?: () => number;
  nodeSigningIdentity?: () => NodeSigningIdentity;
  remoteAccessEnabled?: () => Promise<boolean> | boolean;
  allowedWebAuthnOrigins?: (
    request: Request,
    policy: RemoteAccessPolicyState,
  ) => readonly string[];
  androidAppLinks?: readonly AndroidAppLinkEntry[];
  nexusHome?: string;
  isProcessAlive?: (pid: number) => boolean;
  deviceSessionHub?: DeviceSessionHub;
  syncDeviceAuthority?: DeviceAuthoritySync;
  tunnelClient?: () => TunnelClient | undefined;
  peerLinks?: () => PeerLinkManager | undefined;
  isLocalAdmin: (request: Request, caller: GatewayCallerIdentity | undefined) => boolean;
}

const DEVICE_AUTH_WINDOW_MS = 60_000;
const DEVICE_AUTH_MAX_PER_KEY = 60;
const DEVICE_AUTH_MAX_GLOBAL = 300;
const DEVICE_AUTH_MAX_TRACKED_KEYS = 4_096;
const ENROLLMENT_MAX_CONFIRM_FAILURES = 5;

interface RateWindowEntry {
  count: number;
  resetAt: number;
}

class DeviceAuthRateLimiter {
  private readonly byKey = new Map<string, RateWindowEntry>();
  private readonly globalWindow: RateWindowEntry = { count: 0, resetAt: 0 };
  private readonly confirmFailures = new Map<string, number>();

  private pruneExpired(now: number): void {
    for (const [k, entry] of this.byKey) {
      if (entry.resetAt <= now) this.byKey.delete(k);
    }
  }

  checkPublicRequest(key: string, now: number): { allowed: true } | { allowed: false; retryAfterSec: number } {
    if (this.globalWindow.resetAt <= now) {
      this.globalWindow.count = 0;
      this.globalWindow.resetAt = now + DEVICE_AUTH_WINDOW_MS;
    }
    if (this.globalWindow.count >= DEVICE_AUTH_MAX_GLOBAL) {
      return {
        allowed: false,
        retryAfterSec: Math.max(1, Math.ceil((this.globalWindow.resetAt - now) / 1000)),
      };
    }
    let entry = this.byKey.get(key);
    if (!entry || entry.resetAt <= now) {
      if (this.byKey.size >= DEVICE_AUTH_MAX_TRACKED_KEYS) {
        this.pruneExpired(now);
      }
      if (this.byKey.size >= DEVICE_AUTH_MAX_TRACKED_KEYS) {
        return {
          allowed: false,
          retryAfterSec: Math.max(1, Math.ceil(DEVICE_AUTH_WINDOW_MS / 1000)),
        };
      }
      entry = { count: 0, resetAt: now + DEVICE_AUTH_WINDOW_MS };
      this.byKey.set(key, entry);
    }
    if (entry.count >= DEVICE_AUTH_MAX_PER_KEY) {
      return {
        allowed: false,
        retryAfterSec: Math.max(1, Math.ceil((entry.resetAt - now) / 1000)),
      };
    }
    entry.count += 1;
    this.globalWindow.count += 1;
    return { allowed: true };
  }

  isConfirmBlocked(enrollmentId: string): boolean {
    return (this.confirmFailures.get(enrollmentId) ?? 0) >= ENROLLMENT_MAX_CONFIRM_FAILURES;
  }

  recordConfirmFailure(enrollmentId: string): void {
    const next = (this.confirmFailures.get(enrollmentId) ?? 0) + 1;
    if (this.confirmFailures.size >= DEVICE_AUTH_MAX_TRACKED_KEYS && !this.confirmFailures.has(enrollmentId)) {
      const oldest = this.confirmFailures.keys().next().value;
      if (oldest !== undefined) this.confirmFailures.delete(oldest);
    }
    this.confirmFailures.set(enrollmentId, next);
  }

  clearConfirmFailures(enrollmentId: string): void {
    this.confirmFailures.delete(enrollmentId);
  }
}

const deviceAuthLimitersByDb = new WeakMap<Client, DeviceAuthRateLimiter>();

function getDeviceAuthRateLimiter(db: Client): DeviceAuthRateLimiter {
  let limiter = deviceAuthLimitersByDb.get(db);
  if (!limiter) {
    limiter = new DeviceAuthRateLimiter();
    deviceAuthLimitersByDb.set(db, limiter);
  }
  return limiter;
}

function deviceAuthClientKey(request: Request): string {
  const cf = request.headers.get("cf-connecting-ip")?.trim();
  if (cf) return `ip:${cf}`;
  const realIp = request.headers.get("x-real-ip")?.trim();
  if (realIp) return `ip:${realIp}`;
  const forwarded = request.headers.get("x-forwarded-for")?.split(",")[0]?.trim();
  if (forwarded) return `ip:${forwarded}`;
  return "ip:local";
}

function rateLimitResponse(code: string, message: string, retryAfterSec?: number): Response {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (retryAfterSec !== undefined) headers["retry-after"] = String(retryAfterSec);
  return new Response(JSON.stringify({ error: { code, message } }), { status: 429, headers });
}

export function isDeviceAuthPublicRoute(method: string, path: string): boolean {
  const clean = path.replace(/\/+$/, "") || "/";
  const upper = method.toUpperCase();
  if (upper === "GET") {
    return clean === "/api/v1/device-auth/info";
  }
  if (upper !== "POST") return false;
  return (
    clean === "/api/v1/device-auth/enroll/claim" ||
    clean === "/api/v1/device-auth/enroll/status" ||
    clean === "/api/v1/device-auth/challenge" ||
    clean === "/api/v1/device-auth/verify" ||
    clean === "/api/v1/device-auth/android/exchange"
  );
}

export function isDeviceAuthRoute(path: string): boolean {
  const clean = path.replace(/\/+$/, "") || "/";
  return clean === "/api/v1/device-auth" || clean.startsWith("/api/v1/device-auth/");
}

export function isDeviceAdminRoute(path: string): boolean {
  const clean = path.replace(/\/+$/, "") || "/";
  return clean === "/api/v1/devices" || clean.startsWith("/api/v1/devices/");
}

export function isRemoteAccessSettingsRoute(path: string): boolean {
  const clean = path.replace(/\/+$/, "") || "/";
  return clean === "/api/v1/admin/settings/remote-access";
}

export function extractDeviceSessionToken(request: Request): string | undefined {
  const bearer = bearerFromAuthorization(request.headers.get("authorization"));
  if (bearer && bearer.startsWith("nx_dev_")) return bearer;
  const cookieToken = parseCookies(request.headers.get("cookie")).get(DEVICE_SESSION_COOKIE);
  if (cookieToken?.trim()) return cookieToken.trim();
  return undefined;
}

export async function handleDeviceRoutes(
  request: Request,
  apiReq: ApiRequest,
  caller: GatewayCallerIdentity | undefined,
  deps: DeviceRoutesDeps,
): Promise<Response | null> {
  const path = apiReq.path.replace(/\/+$/, "") || "/";
  const method = apiReq.method.toUpperCase();

  if (isDeviceAdminRoute(path)) {
    if (!deps.isLocalAdmin(request, caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "owner device management requires a local human admin or local operator",
          },
        },
        403,
      );
    }
    try {
      return await dispatchLocalDeviceAdmin(request, path, method, apiReq.body, caller, deps);
    } catch (error) {
      return deviceErrorResponse(error);
    }
  }

  if (isRemoteAccessSettingsRoute(path)) {
    if (!deps.isLocalAdmin(request, caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "remote access settings require a local human admin or local operator",
          },
        },
        403,
      );
    }
    try {
      return await dispatchRemoteAccessSettings(method, apiReq.body, caller, deps);
    } catch (error) {
      return deviceErrorResponse(error);
    }
  }

  if (isDeviceAuthRoute(path)) {
    try {
      return await dispatchRemoteDeviceAuth(request, path, method, apiReq.body, caller, deps);
    } catch (error) {
      return deviceErrorResponse(error);
    }
  }

  return null;
}

async function dispatchRemoteAccessSettings(
  method: string,
  rawBody: unknown,
  caller: GatewayCallerIdentity | undefined,
  deps: DeviceRoutesDeps,
): Promise<Response> {
  const db = await deps.db();
  const now = (deps.now ?? Date.now)();
  const actorId = caller?.principalId ?? caller?.sessionId ?? caller?.name ?? "local-operator";
  const signing = (deps.nodeSigningIdentity ?? (() => loadOrCreateNodeSigningIdentity()))();
  const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;
  const tunnelClient = (deps.tunnelClient ?? gatewayTunnelClient)();
  const defaultRelayUrl = tryResolveDefaultRemoteRelayUrl(process.env, { nexusHome: deps.nexusHome });
  const policyReadOptions = deps.nexusHome ? { nexusHome: deps.nexusHome } : undefined;

  if (method === "GET") {
    const policy = await readRemoteAccessPolicy(db, policyReadOptions);
    const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
    const pairing = resolveRemoteAccessPairing(policy, tunnelStatus);
    return json({
      ...policy,
      defaultRelayUrl,
      effectivePublicUrl,
      tunnelStatus,
      pairing,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      signingFingerprint: signing.fingerprint,
    });
  }

  if (method === "PUT") {
    if (!isOperatorOrOwnerCaller(caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "remote access policy mutations require local operator or owner passkey authority",
          },
        },
        403,
      );
    }
    const body = parseZod(rawBody ?? {}, updateRemoteAccessSchema);
    const updated = await updateRemoteAccessPolicy(db, {
      enabled: body.enabled,
      carrierMode: body.carrierMode,
      publicUrl: body.publicUrl,
      relayUrl: body.relayUrl,
      relayConsentAccepted: body.relayConsentAccepted,
      actorId,
      nexusHome: deps.nexusHome,
      now,
      sync: deps.syncDeviceAuthority,
      onLocalCommit: (committed) => {
        if (!committed.enabled) {
          hub.closeAllRemoteDevices("remote_access_disabled");
        }
        tunnelClient?.syncPolicy(committed);
      },
    });
    const tunnelStatus = resolveTunnelStatusSnapshot(updated, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(updated, tunnelStatus, signing.nodeId);
    const pairing = resolveRemoteAccessPairing(updated, tunnelStatus);
    return json({
      ...updated,
      defaultRelayUrl,
      effectivePublicUrl,
      tunnelStatus,
      pairing,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      signingFingerprint: signing.fingerprint,
    });
  }

  return json(
    { error: { code: "method_not_allowed", message: `method ${method} not allowed on /api/v1/admin/settings/remote-access` } },
    405,
  );
}

async function dispatchLocalDeviceAdmin(
  request: Request,
  path: string,
  method: string,
  rawBody: unknown,
  caller: GatewayCallerIdentity | undefined,
  deps: DeviceRoutesDeps,
): Promise<Response> {
  const db = await deps.db();
  const now = (deps.now ?? Date.now)();
  const actorId = caller?.principalId ?? caller?.sessionId ?? caller?.name ?? "local-operator";
  const signing = (deps.nodeSigningIdentity ?? (() => loadOrCreateNodeSigningIdentity()))();
  const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;
  const tunnelClient = (deps.tunnelClient ?? gatewayTunnelClient)();
  const defaultRelayUrl = tryResolveDefaultRemoteRelayUrl(process.env, { nexusHome: deps.nexusHome });
  const policyReadOptions = deps.nexusHome ? { nexusHome: deps.nexusHome } : undefined;

  if (path === "/api/v1/devices" && method === "GET") {
    const [devices, enrollments, remoteAccess, ownerSummary, pendingRevocations] = await Promise.all([
      listOwnerDevices(db),
      listDeviceEnrollments(db),
      readRemoteAccessPolicy(db, policyReadOptions),
      getOwnerEnrollmentSummary(db),
      listPendingRevocations(db),
    ]);
    const pendingPeersByDevice = new Map<string, string[]>();
    for (const entry of pendingRevocations) {
      const list = pendingPeersByDevice.get(entry.deviceId) ?? [];
      list.push(entry.node);
      pendingPeersByDevice.set(entry.deviceId, list);
    }
    const devicesWithPending = devices.map((device) => ({
      ...device,
      pendingRevocationPeers: pendingPeersByDevice.get(device.deviceId) ?? [],
    }));
    const tunnelStatus = resolveTunnelStatusSnapshot(remoteAccess, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(remoteAccess, tunnelStatus, signing.nodeId);
    const pairing = resolveRemoteAccessPairing(remoteAccess, tunnelStatus);
    return json({
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      signingFingerprint: signing.fingerprint,
      publicKeySpkiB64: signing.publicKeySpkiB64,
      ownerEnrolled: ownerSummary.ownerEnrolled,
      ownerName: ownerSummary.ownerName,
      firstPasskeyDefault: FIRST_PASSKEY_DEFAULT,
      requireSignupBeforePairing: REQUIRE_SIGNUP_BEFORE_PAIRING,
      remoteAccess: {
        ...remoteAccess,
        defaultRelayUrl,
        effectivePublicUrl,
        tunnelStatus,
        pairing,
      },
      devices: devicesWithPending,
      pendingRevocations,
      enrollments,
    });
  }

  if (path === "/api/v1/devices/owner/challenge" && method === "POST") {
    if (!isOperatorOrOwnerCaller(caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "owner passkey setup requires local operator or owner passkey authority",
          },
        },
        403,
      );
    }
    parseZod(rawBody ?? {}, ownerChallengeSchema);
    const policy = await readRemoteAccessPolicy(db);
    const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
    const chg = await issueOwnerRegistrationChallenge(db, {
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      now,
    });
    const rpId =
      resolveLocalWebConsoleRequestRpId(request, policy, deps, defaultRelayUrl) ??
      resolveEffectiveWebAuthnRpId(policy, effectivePublicUrl) ??
      resolveWebAuthnRpId(request.url, policy, defaultRelayUrl);
    return json({ ...chg, rpId }, 200);
  }

  if (path === "/api/v1/devices/owner/register" && method === "POST") {
    if (!isOperatorOrOwnerCaller(caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "owner passkey registration requires local operator or owner passkey authority",
          },
        },
        403,
      );
    }
    const body = parseZod(rawBody ?? {}, ownerRegisterSchema);
    const policy = await readRemoteAccessPolicy(db);
    const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
    const allowedOrigins = resolveAllowedWebAuthnOrigins(
      request,
      policy,
      deps,
      effectivePublicUrl,
      signing.nodeId,
    );
    const allowedRpIds = resolveAllowedWebAuthnRpIds(allowedOrigins, policy);
    const result = await registerOwnerPasskey(db, {
      challengeId: body.challengeId,
      ownerAgentId: (await resolveLocalOwnerAgentId(db)) ?? undefined,
      ownerName: body.ownerName,
      label: body.label ?? `${body.ownerName.trim()}'s passkey`,
      deviceKind: body.deviceKind,
      authKind: body.authKind,
      publicKeySpkiB64: body.publicKeySpkiB64,
      credentialId: body.credentialId,
      keyEpoch: signing.keyEpoch,
      proofAssertion: body.proofAssertion as WebAuthnAssertionInput,
      allowedOrigins,
      allowedRpIds,
      actorId,
      now,
    });
    const peerManager = (deps.peerLinks ?? gatewayPeerLinkManager)();
    if (peerManager) {
      void broadcastOwnerCredentialsToOwnerPeers(peerManager, db, { deviceSessionHub: hub }).catch(
        () => undefined,
      );
    }
    const isHttps = new URL(request.url).protocol === "https:" || isForwardedHttps(request.headers);
    const cookie = buildDeviceSessionCookie(result.token, isHttps);
    return new Response(
      JSON.stringify({
        ok: true,
        device: result.device,
        sessionId: result.sessionId,
        token: result.token,
        expiresAt: result.expiresAt,
        role: "owner",
        ownerName: result.device.ownerName,
      }),
      {
        status: 201,
        headers: {
          "content-type": "application/json",
          "set-cookie": cookie,
        },
      },
    );
  }

  if (path === "/api/v1/devices/owner/revoke" && method === "POST") {
    if (!isOperatorOrOwnerCaller(caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "owner passkey revocation requires local operator or owner passkey authority",
          },
        },
        403,
      );
    }
    const body = parseZod(rawBody ?? {}, revokeOwnerSchema);
    const scope = body.scope ?? DEFAULT_REVOKE_SCOPE;
    const result = await revokeAllOwnerPasskeys(db, {
      reason: body.reason,
      actorId,
      now,
      onLocalCommit: (committed) => {
        for (const deviceId of committed.revokedDeviceIds) {
          hub.closeDevice(deviceId, "device_revoked");
        }
      },
    });
    if (scope === "everywhere") {
      await recordPendingRevocations(db, result.revokedDeviceIds, now);
      const peerManager = (deps.peerLinks ?? gatewayPeerLinkManager)();
      if (peerManager) {
        void broadcastOwnerCredentialsToOwnerPeers(peerManager, db, { deviceSessionHub: hub }).catch(
          () => undefined,
        );
      }
    }
    return json({
      ok: true,
      scope,
      pendingRevocations: scope === "everywhere" ? await listPendingRevocations(db) : [],
      ...result,
    });
  }

  if (path === "/api/v1/devices/enrollments" && method === "POST") {
    const body = parseZod(rawBody ?? {}, createEnrollmentSchema);
    const issued = await issueDeviceEnrollment(db, {
      actorId,
      ttlMs: body.ttlMs,
      now,
    });
    const policy = await readRemoteAccessPolicy(db);
    const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
    const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
    const webAuthnRpId = policy.enabled
      ? resolveEffectiveWebAuthnRpId(policy, effectivePublicUrl)
      : null;
    const qrStatement = `nexus-enroll-qr-v1|${signing.nodeId}|${signing.keyEpoch}|${issued.enrollmentId}|${issued.expiresAt}`;
    return json(
      {
        ...issued,
        qrPayload: {
          version: 1,
          nodeId: signing.nodeId,
          keyEpoch: signing.keyEpoch,
          signingFingerprint: signing.fingerprint,
          publicKeySpkiB64: signing.publicKeySpkiB64,
          enrollmentId: issued.enrollmentId,
          pairingCode: issued.pairingCode,
          expiresAt: issued.expiresAt,
          publicUrl: effectivePublicUrl,
          webAuthnRpId,
          nodeSignature: signing.signNodeStatement(qrStatement),
        },
      },
      201,
    );
  }

  const approveMatch = /^\/api\/v1\/devices\/enrollments\/([^/]+)\/approve$/.exec(path);
  if (approveMatch && method === "POST") {
    const enrollmentId = decodeSegment(approveMatch[1]!);
    const body = parseZod(rawBody ?? {}, approveEnrollmentSchema);
    if (body.role === "owner" && !isOperatorOrOwnerCaller(caller)) {
      return json(
        {
          error: {
            code: "forbidden",
            message: "approving an owner passkey requires local operator or owner passkey authority",
          },
        },
        403,
      );
    }
    const limiter = getDeviceAuthRateLimiter(db);
    if (limiter.isConfirmBlocked(enrollmentId)) {
      return rateLimitResponse(
        "too_many_attempts",
        "too many invalid confirmation code attempts for this enrollment",
      );
    }
    let result: Awaited<ReturnType<typeof approveDeviceEnrollment>>;
    try {
      result = await approveDeviceEnrollment(db, {
        enrollmentId,
        confirmationCode: body.confirmationCode,
        keyEpoch: signing.keyEpoch,
        role: body.role,
        ownerAgentId: body.role === "owner" ? ((await resolveLocalOwnerAgentId(db)) ?? undefined) : undefined,
        ownerName: body.ownerName,
        scopes: body.scopes,
        resources: body.resources,
        operateTtlMs: body.operateTtlMs,
        actorId,
        now,
        sync: deps.syncDeviceAuthority,
      });
    } catch (error) {
      if (error instanceof DeviceStoreError && error.code === "confirmation_code_mismatch") {
        limiter.recordConfirmFailure(enrollmentId);
      }
      throw error;
    }
    limiter.clearConfirmFailures(enrollmentId);
    const peerManager = (deps.peerLinks ?? gatewayPeerLinkManager)();
    if (peerManager) {
      void broadcastOwnerCredentialsToOwnerPeers(peerManager, db, { deviceSessionHub: hub }).catch(
        () => undefined,
      );
    }
    return json({ ok: true, ...result });
  }

  const refuseMatch = /^\/api\/v1\/devices\/enrollments\/([^/]+)\/refuse$/.exec(path);
  if (refuseMatch && method === "POST") {
    const enrollmentId = decodeSegment(refuseMatch[1]!);
    const body = parseZod(rawBody ?? {}, refuseEnrollmentSchema);
    const result = await refuseDeviceEnrollment(db, {
      enrollmentId,
      reason: body.reason,
      actorId,
      now,
    });
    getDeviceAuthRateLimiter(db).clearConfirmFailures(enrollmentId);
    return json({ ok: true, ...result });
  }

  const grantsMatch = /^\/api\/v1\/devices\/([^/]+)\/grants$/.exec(path);
  if (grantsMatch && method === "PUT") {
    const deviceId = decodeSegment(grantsMatch[1]!);
    const body = parseZod(rawBody ?? {}, updateGrantsSchema);
    const result = await updateDeviceGrants(db, {
      deviceId,
      scopes: body.scopes,
      resources: body.resources,
      operateTtlMs: body.operateTtlMs,
      actorId,
      now,
      sync: deps.syncDeviceAuthority,
      onLocalCommit: (committed) => {
        hub.notifyGrantsUpdated(deviceId, {
          deviceId,
          sessionId: "",
          keyEpoch: committed.keyEpoch,
          policyRevision: committed.policyRevision,
          grantRevision: committed.grantRevision,
          scopes: new Set(committed.scopes),
          resources: committed.resources,
          operateExpiresAt: committed.operateExpiresAt,
        });
      },
    });
    const peerManager = (deps.peerLinks ?? gatewayPeerLinkManager)();
    if (peerManager) {
      void broadcastOwnerCredentialsToOwnerPeers(peerManager, db, { deviceSessionHub: hub }).catch(
        () => undefined,
      );
    }
    return json({ ok: true, ...result });
  }

  const revokeMatch = /^\/api\/v1\/devices\/([^/]+)\/revoke$/.exec(path);
  if (revokeMatch && method === "POST") {
    const deviceId = decodeSegment(revokeMatch[1]!);
    const body = parseZod(rawBody ?? {}, revokeDeviceSchema);
    const scope = body.scope ?? DEFAULT_REVOKE_SCOPE;
    const result = await revokeDevice(db, {
      deviceId,
      reason: body.reason,
      actorId,
      now,
      sync: deps.syncDeviceAuthority,
      onLocalCommit: () => {
        hub.closeDevice(deviceId, "device_revoked");
      },
    });
    if (scope === "everywhere") {
      await recordPendingRevocations(db, [deviceId], now);
      const peerManager = (deps.peerLinks ?? gatewayPeerLinkManager)();
      if (peerManager) {
        void broadcastOwnerCredentialsToOwnerPeers(peerManager, db, { deviceSessionHub: hub }).catch(
          () => undefined,
        );
      }
    }
    const pendingRevocations =
      scope === "everywhere"
        ? (await listPendingRevocations(db)).filter((entry) => entry.deviceId === deviceId)
        : [];
    return json({
      ok: true,
      scope,
      pendingRevocationPeers: pendingRevocations.map((entry) => entry.node),
      ...result,
    });
  }

  return json({ error: { code: "not_found", message: `no route for ${method} ${path}` } }, 404);
}

async function dispatchRemoteDeviceAuth(
  request: Request,
  path: string,
  method: string,
  rawBody: unknown,
  caller: GatewayCallerIdentity | undefined,
  deps: DeviceRoutesDeps,
): Promise<Response> {
  const db = await deps.db();
  const policy = await readRemoteAccessPolicy(db);
  const enabled = deps.remoteAccessEnabled
    ? await Promise.resolve(deps.remoteAccessEnabled())
    : policy.enabled;
  const signing = (deps.nodeSigningIdentity ?? (() => loadOrCreateNodeSigningIdentity()))();
  const tunnelClient = (deps.tunnelClient ?? gatewayTunnelClient)();
  const tunnelStatus = resolveTunnelStatusSnapshot(policy, tunnelClient);
  const effectivePublicUrl = resolveEffectivePublicUrl(policy, tunnelStatus, signing.nodeId);
  const localConsoleRpId = resolveLocalWebConsoleRequestRpId(request, policy, deps);
  const webAuthnRpId =
    localConsoleRpId ??
    (enabled ? resolveEffectiveWebAuthnRpId(policy, effectivePublicUrl) : null);

  if (path === "/api/v1/device-auth/info" && method === "GET") {
    const ownerSummary = await getOwnerEnrollmentSummary(db);
    const directLoopback = isDirectLoopbackRequest(request);
    const principalType = caller
      ? isOwnerPasskeyCaller(caller) || isLocalOperatorCaller(caller)
        ? "owner"
        : caller.devicePrincipal
          ? "device"
          : "human"
      : null;
    return json({
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      remoteAccessEnabled: enabled,
      webAuthnRpId,
      ownerEnrolled: ownerSummary.ownerEnrolled,
      ownerName: ownerSummary.ownerName,
      firstPasskeyDefault: FIRST_PASSKEY_DEFAULT,
      requireSignupBeforePairing: REQUIRE_SIGNUP_BEFORE_PAIRING,
      directLoopback,
      principalType,
    });
  }

  if (!enabled) {
    return json(
      {
        error: {
          code: "remote_access_disabled",
          message: "remote access is disabled on this node",
        },
      },
      403,
    );
  }

  const now = (deps.now ?? Date.now)();
  if (method === "POST" && isDeviceAuthPublicRoute(method, path)) {
    const gate = getDeviceAuthRateLimiter(db).checkPublicRequest(deviceAuthClientKey(request), now);
    if (!gate.allowed) {
      return rateLimitResponse(
        "rate_limited",
        "too many device authentication requests; retry later",
        gate.retryAfterSec,
      );
    }
  }
  const allowedOrigins = resolveAllowedWebAuthnOrigins(
    request,
    policy,
    deps,
    effectivePublicUrl,
    signing.nodeId,
  );
  const allowedRpIds = resolveAllowedWebAuthnRpIds(allowedOrigins, policy);
  const hub = deps.deviceSessionHub ?? sharedDeviceSessionHub;

  if (path === "/api/v1/device-auth/enroll/claim" && method === "POST") {
    const body = parseZod(rawBody ?? {}, claimEnrollmentSchema);
    const result = await claimDeviceEnrollment(db, {
      pairingCode: body.pairingCode,
      label: body.label,
      deviceKind: body.deviceKind,
      authKind: body.authKind,
      publicKeySpkiB64: body.publicKeySpkiB64,
      credentialId: body.credentialId,
      nodeId: signing.nodeId,
      proofSignatureB64: body.proofSignatureB64,
      proofAssertion: body.proofAssertion as WebAuthnAssertionInput | undefined,
      allowedOrigins,
      allowedRpIds,
      now,
    });
    return json(result, 202);
  }

  if (path === "/api/v1/device-auth/enroll/status" && method === "POST") {
    const body = parseZod(rawBody ?? {}, enrollStatusSchema);
    const result = await getDeviceEnrollmentStatus(db, {
      enrollmentId: body.enrollmentId,
      publicKeyFingerprint: body.publicKeyFingerprint,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      now,
    });
    return json(result, 200);
  }

  const phoneOrigin = () => requirePhoneOrigin(request, signing.nodeId, {
    nexusHome: deps.nexusHome, explicitEntries: deps.androidAppLinks,
  });
  if (path === "/api/v1/device-auth/android/exchange" && method === "POST") {
    const origin = phoneOrigin();
    const body = parseZod(rawBody ?? {}, androidExchange);
    const grant = consumePhoneCode(origin, body, now);
    const active = grant && await resolveActiveDeviceSession(db, { token: grant.token, now });
    if (!grant || !active?.ok || grant.keyEpoch !== signing.keyEpoch ||
        active.session.deviceId !== grant.deviceId || active.session.role !== "owner" ||
        active.session.authKind !== "webauthn_es256") {
      return json({ error: { code: "invalid_grant", message: "Sign in again." } }, 401);
    }
    return new Response(null, { status: 204, headers: {
      "cache-control": "no-store",
      "set-cookie": buildDeviceSessionCookie(grant.token, true),
    } });
  }
  if (path === "/api/v1/device-auth/challenge" && method === "POST") {
    const body = parseZod(rawBody ?? {}, challengeSchema);
    if (body.android && (body.role !== "owner" || body.deviceId)) {
      return json({ error: { code: "owner_required", message: "Owner passkey required." } }, 403);
    }
    const result = await issueDeviceAuthChallenge(db, {
      androidBindingId: body.android && bindingId(phoneOrigin(), body.android),
      deviceId: body.deviceId,
      role: body.role,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      now,
    });
    return json({ ...result, webAuthnRpId }, 200);
  }

  if (path === "/api/v1/device-auth/verify" && method === "POST") {
    const body = parseZod(rawBody ?? {}, verifySchema);
    const appOrigin = body.android && phoneOrigin();
    if (appOrigin && body.android
      ? !body.assertion || !body.credentialId || body.deviceId || body.signatureB64 ||
        !body.challengeId.startsWith(`dchg_android_${bindingId(appOrigin, body.android)}_`)
      : body.challengeId.startsWith("dchg_android_")) {
      return json({ error: { code: "invalid_binding", message: "Restart phone sign-in." } }, 403);
    }
    const result = await verifyDeviceAuthChallenge(db, {
      deviceId: body.deviceId,
      credentialId: body.credentialId,
      challengeId: body.challengeId,
      nodeId: signing.nodeId,
      expectedNodeKeyEpoch: signing.keyEpoch,
      keyEpoch: body.keyEpoch,
      signatureB64: body.signatureB64,
      assertion: body.assertion as WebAuthnAssertionInput | undefined,
      allowedOrigins: appOrigin ? [appOrigin] : allowedOrigins,
      allowedRpIds,
      now,
    });
    if (appOrigin && body.android) {
      if (result.role !== "owner") throw new DeviceStoreError(403, "owner_required", "Owner passkey required.");
      return Response.json(issuePhoneCode(appOrigin, body.android, result, now), {
        headers: { "cache-control": "no-store" },
      });
    }
    const isHttps = new URL(request.url).protocol === "https:" || isForwardedHttps(request.headers);
    const cookie = buildDeviceSessionCookie(result.token, isHttps);
    return new Response(JSON.stringify(result), {
      status: 200,
      headers: {
        "content-type": "application/json",
        "set-cookie": cookie,
      },
    });
  }

  if (path === "/api/v1/device-auth/logout" && method === "POST") {
    const token = extractDeviceSessionToken(request);
    if (!token) {
      return json({ error: { code: "unauthorized", message: "device session is required" } }, 401);
    }
    const result = await logoutDeviceSession(db, { token, now });
    if (!result.revoked) {
      return json({ error: { code: "unauthorized", message: "invalid device session" } }, 401);
    }
    if (result.deviceId && result.sessionId) {
      hub.closeSession(result.deviceId, result.sessionId, "device_logout");
    }
    const isHttps = new URL(request.url).protocol === "https:" || isForwardedHttps(request.headers);
    return new Response(JSON.stringify({ ok: true }), {
      status: 200,
      headers: {
        "content-type": "application/json",
        "set-cookie": `${DEVICE_SESSION_COOKIE}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0${isHttps ? "; Secure" : ""}`,
      },
    });
  }

  return json({ error: { code: "not_found", message: `no route for ${method} ${path}` } }, 404);
}

function isForwardedHttps(headers: Headers): boolean {
  const xfProto = headers
    .get("x-forwarded-proto")
    ?.split(",", 1)[0]
    ?.trim()
    .toLowerCase();
  if (xfProto === "https") return true;
  const forwarded = headers.get("forwarded") ?? "";
  return /(?:^|[;,])\s*proto\s*=\s*"?https"?(?:\s*[;,]|$)/i.test(forwarded);
}

export function resolveTunnelStatusSnapshot(
  policy: RemoteAccessPolicyState,
  tunnelClient?: TunnelClient,
): TunnelStatusSnapshot {
  if (tunnelClient) {
    return tunnelClient.getStatus();
  }
  return {
    state: "disabled",
    publicUrl: null,
    relayUrl: policy.enabled && policy.carrierMode === "relay" ? policy.relayUrl : null,
    lastError: null,
    connectedAt: null,
  };
}

export function resolveEffectivePublicUrl(
  policy: RemoteAccessPolicyState,
  tunnelStatus: TunnelStatusSnapshot,
  nodeId?: string,
): string | null {
  if (!policy.enabled) return null;
  if (policy.publicUrl) return policy.publicUrl;
  if (policy.carrierMode === "relay") {
    let expectedRelayPublicUrl: string | null = null;
    if (policy.relayUrl && nodeId) {
      try {
        expectedRelayPublicUrl = buildTunnelPublicUrl(policy.relayUrl, nodeId);
      } catch {
        expectedRelayPublicUrl = null;
      }
    }
    if (tunnelStatus.publicUrl) {
      if (!expectedRelayPublicUrl) {
        return null;
      }
      try {
        if (new URL(tunnelStatus.publicUrl).origin === new URL(expectedRelayPublicUrl).origin) {
          return expectedRelayPublicUrl;
        }
      } catch {
        // Ignore invalid tunnelStatus.publicUrl.
      }
    }
    if (expectedRelayPublicUrl) {
      return expectedRelayPublicUrl;
    }
  }
  return null;
}

const WEBCONSOLE_DISCOVERY_MAX_BYTES = 16_384;

function isLoopbackHost(hostname: string): boolean {
  const unbracketed =
    hostname.startsWith("[") && hostname.endsWith("]")
      ? hostname.slice(1, -1)
      : hostname;
  const normalized = unbracketed.replace(/\.+$/, "").toLowerCase();
  return (
    normalized === "localhost" ||
    normalized === "::1" ||
    (isIP(normalized) === 4 && normalized.startsWith("127."))
  );
}

function effectiveUrlPort(url: URL): number | null {
  if (url.port) {
    const parsed = Number(url.port);
    return Number.isInteger(parsed) && parsed >= 1 && parsed <= 65535 ? parsed : null;
  }
  if (url.protocol === "http:") return 80;
  if (url.protocol === "https:") return 443;
  return null;
}

function isOwnProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

/**
 * Fail-closed discovery of the local standalone `nexus-webui` console origins from
 * `<NEXUS_HOME>/webconsole.json`. Only used for direct loopback requests (never proxied/forwarded)
 * when the discovery file is a regular, same-user, non-group/world-writable file whose live PID
 * and loopback `gatewayUrl` match this Gateway's protocol and port.
 */
function readVerifiedLocalWebConsoleOrigins(
  reqUrl: URL,
  deps: Pick<DeviceRoutesDeps, "nexusHome" | "isProcessAlive">,
): string[] {
  const reqPort = effectiveUrlPort(reqUrl);
  if (reqPort === null) return [];
  const nexusHome = deps.nexusHome ?? resolveNexusHome();
  const discoveryPath = join(nexusHome, "webconsole.json");
  let rawText: string;
  try {
    const st = lstatSync(discoveryPath);
    if (!st.isFile() || st.isSymbolicLink() || st.size <= 0 || st.size > WEBCONSOLE_DISCOVERY_MAX_BYTES) {
      return [];
    }
    if (typeof process.getuid === "function") {
      if (st.uid !== process.getuid() || (st.mode & 0o022) !== 0) {
        return [];
      }
    }
    rawText = readFileSync(discoveryPath, "utf8");
  } catch {
    return [];
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch {
    return [];
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return [];
  }
  const record = parsed as Record<string, unknown>;
  const pid = record.pid;
  const port = record.port;
  const urlRaw = record.url;
  const gatewayUrlRaw = record.gatewayUrl;
  if (
    typeof pid !== "number" ||
    !Number.isSafeInteger(pid) ||
    pid <= 0 ||
    typeof port !== "number" ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    typeof urlRaw !== "string" ||
    typeof gatewayUrlRaw !== "string"
  ) {
    return [];
  }
  const checkAlive = deps.isProcessAlive ?? isOwnProcessAlive;
  if (!checkAlive(pid)) {
    return [];
  }

  let consoleUrl: URL;
  let gatewayUrl: URL;
  try {
    consoleUrl = new URL(urlRaw.trim());
    gatewayUrl = new URL(gatewayUrlRaw.trim());
  } catch {
    return [];
  }
  if (
    (consoleUrl.protocol !== "http:" && consoleUrl.protocol !== "https:") ||
    consoleUrl.username ||
    consoleUrl.password ||
    !isLoopbackHost(consoleUrl.hostname) ||
    effectiveUrlPort(consoleUrl) !== port
  ) {
    return [];
  }
  if (
    gatewayUrl.protocol !== reqUrl.protocol ||
    !isLoopbackHost(gatewayUrl.hostname) ||
    effectiveUrlPort(gatewayUrl) !== reqPort
  ) {
    return [];
  }

  const out = new Set<string>();
  out.add(`http://${consoleUrl.host}`);
  out.add(`https://${consoleUrl.host}`);
  out.add(`http://localhost:${port}`);
  out.add(`https://localhost:${port}`);
  if (consoleUrl.hostname.replace(/\.+$/, "").toLowerCase() === "localhost") {
    out.add(`http://127.0.0.1:${port}`);
    out.add(`https://127.0.0.1:${port}`);
  }
  return [...out];
}

function resolveCallerOriginFromHeaders(headers: Headers): string | null {
  const originHeader = headers.get("origin")?.trim();
  if (originHeader && originHeader !== "null") {
    try {
      return new URL(originHeader).origin;
    } catch {
      return null;
    }
  }
  const refererHeader = headers.get("referer")?.trim();
  if (refererHeader) {
    try {
      return new URL(refererHeader).origin;
    } catch {
      return null;
    }
  }
  return null;
}

function resolveLocalWebConsoleRequestRpId(
  request: Request,
  policy: Pick<RemoteAccessPolicyState, "carrierMode" | "relayUrl">,
  deps: Pick<DeviceRoutesDeps, "nexusHome" | "isProcessAlive">,
  defaultRelayUrl: string | null = tryResolveDefaultRemoteRelayUrl(),
): string | null {
  if (hasForwardedProxyHeaders(request.headers)) return null;
  let reqUrl: URL;
  try {
    reqUrl = new URL(request.url);
  } catch {
    return null;
  }
  if (!isLoopbackHost(reqUrl.hostname)) return null;
  const callerOrigin = resolveCallerOriginFromHeaders(request.headers);
  if (!callerOrigin) return null;
  const localOrigins = readVerifiedLocalWebConsoleOrigins(reqUrl, deps);
  if (!localOrigins.includes(callerOrigin)) return null;
  return resolveWebAuthnRpId(callerOrigin, policy, defaultRelayUrl);
}

export function resolveAllowedWebAuthnOrigins(
  request: Request,
  policy: RemoteAccessPolicyState,
  deps: Pick<
    DeviceRoutesDeps,
    "allowedWebAuthnOrigins" | "androidAppLinks" | "nexusHome" | "isProcessAlive"
  >,
  effectivePublicUrl?: string | null,
  nodeId?: string,
): readonly string[] {
  if (deps.allowedWebAuthnOrigins) {
    return deps.allowedWebAuthnOrigins(request, policy);
  }
  const origins = new Set<string>();
  let computedTunnelOrigin: string | null = null;
  if (policy.enabled && policy.carrierMode === "relay" && policy.relayUrl && nodeId) {
    try {
      computedTunnelOrigin = new URL(buildTunnelPublicUrl(policy.relayUrl, nodeId)).origin;
    } catch {
      computedTunnelOrigin = null;
    }
  }
  let validatedEffectivePublicUrl: string | null | undefined = effectivePublicUrl;
  if (policy.enabled && policy.carrierMode === "relay" && !policy.publicUrl && effectivePublicUrl) {
    try {
      const effectiveOrigin = new URL(effectivePublicUrl.trim()).origin;
      if (!computedTunnelOrigin || effectiveOrigin !== computedTunnelOrigin) {
        validatedEffectivePublicUrl = null;
      }
    } catch {
      validatedEffectivePublicUrl = null;
    }
  }
  for (const candidate of [
    policy.publicUrl,
    validatedEffectivePublicUrl,
    computedTunnelOrigin,
    process.env.NEXUS_WEB_PUBLIC_URL,
    process.env.NEXUS_PUBLIC_URL,
  ]) {
    if (!candidate?.trim()) continue;
    try {
      origins.add(new URL(candidate.trim()).origin);
    } catch {
      // Ignore invalid configured URL.
    }
  }
  if (!hasForwardedProxyHeaders(request.headers)) {
    try {
      const reqUrl = new URL(request.url);
      origins.add(reqUrl.origin);
      if (isLoopbackHost(reqUrl.hostname)) {
        origins.add(`https://${reqUrl.host}`);
        origins.add(`http://${reqUrl.host}`);
        for (const consoleOrigin of readVerifiedLocalWebConsoleOrigins(reqUrl, deps)) {
          origins.add(consoleOrigin);
        }
      }
    } catch {
      // Ignore invalid request URL.
    }
  }
  if (policy.enabled) {
    for (const androidOrigin of resolveAllowedAndroidWebAuthnOrigins({
      env: process.env,
      nexusHome: deps.nexusHome,
      explicitEntries: deps.androidAppLinks,
    })) {
      origins.add(androidOrigin);
    }
  }
  return [...origins];
}

function isRegistrableDomainHost(host: string): boolean {
  if (!host || host === "localhost" || host.endsWith(".localhost")) return false;
  const unbracketed = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
  if (isIP(unbracketed) !== 0) return false;
  return host.includes(".") && !host.startsWith(".") && !host.endsWith(".") && !host.includes("..");
}

export function resolveSharedPasskeyDomain(
  policy: Pick<RemoteAccessPolicyState, "carrierMode" | "relayUrl">,
  defaultRelayUrl: string | null = tryResolveDefaultRemoteRelayUrl(),
): string | null {
  if (policy.carrierMode !== "relay") return null;
  const rawRelay = policy.relayUrl?.trim() || defaultRelayUrl;
  if (!rawRelay) return null;
  let parsed: URL;
  try {
    parsed = new URL(rawRelay);
  } catch {
    return null;
  }
  const host = parsed.hostname.replace(/\.+$/, "").toLowerCase();
  return isRegistrableDomainHost(host) ? host : null;
}

export function resolveWebAuthnRpId(
  origin: string,
  policy: Pick<RemoteAccessPolicyState, "carrierMode" | "relayUrl">,
  defaultRelayUrl: string | null = tryResolveDefaultRemoteRelayUrl(),
): string | null {
  let host: string;
  try {
    host = new URL(origin.trim()).hostname.replace(/\.+$/, "").toLowerCase();
  } catch {
    return null;
  }
  if (!host) return null;
  const sharedDomain = resolveSharedPasskeyDomain(policy, defaultRelayUrl);
  if (sharedDomain && (host === sharedDomain || host.endsWith(`.${sharedDomain}`))) {
    return sharedDomain;
  }
  return host;
}

export function resolveEffectiveWebAuthnRpId(
  policy: Pick<RemoteAccessPolicyState, "enabled" | "carrierMode" | "relayUrl">,
  effectivePublicUrl: string | null,
): string | null {
  if (!policy.enabled) return null;
  if (effectivePublicUrl) {
    return resolveWebAuthnRpId(effectivePublicUrl, policy);
  }
  return resolveSharedPasskeyDomain(policy);
}

export function resolveAllowedWebAuthnRpIds(
  allowedOrigins: readonly string[],
  policy: Pick<RemoteAccessPolicyState, "carrierMode" | "relayUrl">,
): readonly string[] {
  const rpIds = new Set<string>();
  const sharedDomain = resolveSharedPasskeyDomain(policy);
  if (sharedDomain) {
    rpIds.add(sharedDomain);
  }
  for (const origin of allowedOrigins) {
    const rpId = resolveWebAuthnRpId(origin, policy);
    if (rpId) rpIds.add(rpId);
  }
  return [...rpIds];
}

export function resolveRemoteAccessPairing(
  policy: Pick<RemoteAccessPolicyState, "carrierMode" | "publicUrl" | "relayUrl">,
  tunnelStatus: Pick<TunnelStatusSnapshot, "relayBlind">,
): {
  sharedPasskeyDomain: string | null;
  relayBlind: boolean;
  ready: boolean;
} {
  const sharedPasskeyDomain = resolveSharedPasskeyDomain(policy);
  const isDirectHttps =
    policy.carrierMode === "direct" &&
    Boolean(policy.publicUrl?.trim().toLowerCase().startsWith("https://"));
  const relayBlind =
    policy.carrierMode === "relay"
      ? tunnelStatus.relayBlind === true
      : isDirectHttps || tunnelStatus.relayBlind === true;
  const ready =
    relayBlind && (policy.carrierMode !== "relay" || Boolean(sharedPasskeyDomain));
  return {
    sharedPasskeyDomain,
    relayBlind,
    ready,
  };
}

function parseZod<T>(raw: unknown, schema: z.ZodType<T>): T {
  const parsed = schema.safeParse(raw);
  if (!parsed.success) {
    const detail = parsed.error.issues
      .map((i) => `${i.path.join(".") || "<root>"}: ${i.message}`)
      .join("; ");
    throw new DeviceStoreError(400, "bad_request", `invalid request body: ${detail}`);
  }
  return parsed.data;
}

function decodeSegment(raw: string): string {
  try {
    const decoded = decodeURIComponent(raw);
    if (!decoded.trim()) {
      throw new DeviceStoreError(400, "bad_request", "path parameter is required");
    }
    return decoded;
  } catch (error) {
    if (error instanceof DeviceStoreError) throw error;
    throw new DeviceStoreError(400, "bad_request", "invalid path encoding");
  }
}

function deviceErrorResponse(error: unknown): Response {
  if (error instanceof DeviceStoreError) {
    return json(
      { error: { code: error.code, message: error.message } },
      error.status,
    );
  }
  return json(
    { error: { code: "internal_error", message: "device operation failed" } },
    500,
  );
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

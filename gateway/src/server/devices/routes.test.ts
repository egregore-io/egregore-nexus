// @vitest-environment node
import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { makeDispatch } from "../../routes/api/v1/$";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedSignedUpOwner } from "../../test/ownerFixture";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Buffer,
} from "./crypto";
import type { DeviceAuthoritySync } from "./coreSync";
import { DeviceSessionHub } from "./sessionHub";
import { emptyDeviceResources } from "./crypto";

import { approveDeviceEnrollment, updateRemoteAccessPolicy } from "./store";

const tempDirs: string[] = [];
const openDbs: Client[] = [];

afterEach(async () => {
  while (openDbs.length > 0) {
    openDbs.pop()!.close();
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function generateEd25519Key() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    spkiB64,
    fingerprint,
    sign(payload: Buffer): string {
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
  };
}

async function createRoutesTestEnv() {
  const folder = await mkdtemp(join(tmpdir(), "nexus-device-routes-"));
  tempDirs.push(folder);
  const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
  openDbs.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);

  let clock = 1_700_000_000_000;
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: folder,
    readMachineId: () => `device-routes-machine-${folder}`,
    now: () => clock,
  });
  const hub = new DeviceSessionHub();
  const rawDispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    now: () => clock,
    nodeSigningIdentity: () => signing,
    allowedWebAuthnOrigins: () => ["https://node.remote.egregorelabs.io"],
    deviceSessionHub: hub,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (tok) => tok === "nx_op_routes_test",
  });
  const dispatch = (req: Request) => {
    const url = new URL(req.url);
    const isAdminPath =
      url.pathname.startsWith("/api/v1/devices") ||
      url.pathname === "/api/v1/admin/settings/remote-access";
    if (
      url.hostname === "127.0.0.1" &&
      isAdminPath &&
      !req.headers.has("authorization") &&
      !req.headers.has("cookie") &&
      !req.headers.has("x-forwarded-for") &&
      !req.headers.has("x-forwarded-proto") &&
      !req.headers.has("forwarded")
    ) {
      const headers = new Headers(req.headers);
      headers.set("x-nexus-operator-token", "nx_op_routes_test");
      return rawDispatch(new Request(req, { headers }));
    }
    return rawDispatch(req);
  };

  return {
    db,
    signing,
    dispatch,
    getClock: () => clock,
    advanceClock: (ms: number) => {
      clock += ms;
    },
  };
}

describe("Device Web-UI auth & enrollment status routes", () => {
  it("serves public GET /api/v1/device-auth/info with remoteAccessEnabled state and zero secrets", async () => {
    const env = await createRoutesTestEnv();

    const offRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/info"),
    );
    expect(offRes.status).toBe(200);
    expect(await offRes.json()).toEqual({
      nodeId: env.signing.nodeId,
      keyEpoch: env.signing.keyEpoch,
      remoteAccessEnabled: false,
      webAuthnRpId: null,
      ownerEnrolled: false,
      ownerName: null,
      firstPasskeyDefault: "owner",
      requireSignupBeforePairing: true,
      directLoopback: false,
      principalType: null,
    });

    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });

    const onRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/info"),
    );
    expect(onRes.status).toBe(200);
    expect(await onRes.json()).toEqual({
      nodeId: env.signing.nodeId,
      keyEpoch: env.signing.keyEpoch,
      remoteAccessEnabled: true,
      webAuthnRpId: null,
      ownerEnrolled: false,
      ownerName: null,
      firstPasskeyDefault: "owner",
      requireSignupBeforePairing: true,
      directLoopback: false,
      principalType: null,
    });
  });

  it("handles POST /api/v1/device-auth/enroll/status across remote-off, pending, mismatch, approved, refused, and expired", async () => {
    const env = await createRoutesTestEnv();
    await seedSignedUpOwner(env.db);

    // Remote access OFF -> 403 remote_access_disabled
    const disabledRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: "denr_missing",
          publicKeyFingerprint: "0".repeat(64),
        }),
      }),
    );
    expect(disabledRes.status).toBe(403);
    expect((await disabledRes.json()) as { error: { code: string } }).toMatchObject({
      error: { code: "remote_access_disabled" },
    });

    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      now: env.getClock(),
    });

    // Issue enrollment 1 -> claimed -> pending_approval -> approved
    const issue1 = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ttlMs: 60_000 }),
      }),
    );
    expect(issue1.status).toBe(201);
    const e1 = (await issue1.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
      expiresAt: number;
    };

    const key1 = generateEd25519Key();

    // Unclaimed enrollment ID cannot be enumerated via status endpoint.
    const unclaimedRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e1.enrollmentId,
          publicKeyFingerprint: key1.fingerprint,
        }),
      }),
    );
    expect(unclaimedRes.status).toBe(404);

    // Claim enrollment 1
    const claim1 = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: e1.pairingCode,
          label: "Desktop 1",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key1.spkiB64,
          proofSignatureB64: key1.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: e1.pairingCode,
              publicKeyFingerprint: key1.fingerprint,
            }),
          ),
        }),
      }),
    );
    expect(claim1.status).toBe(202);

    // Wrong fingerprint returns 404 enrollment_not_found
    const wrongFpRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e1.enrollmentId,
          publicKeyFingerprint: "f".repeat(64),
        }),
      }),
    );
    expect(wrongFpRes.status).toBe(404);
    expect((await wrongFpRes.json()) as { error: { code: string } }).toMatchObject({
      error: { code: "enrollment_not_found" },
    });

    // Pending approval omits deviceId / keyEpoch / nodeId
    const pendingRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e1.enrollmentId,
          publicKeyFingerprint: key1.fingerprint,
        }),
      }),
    );
    expect(pendingRes.status).toBe(200);
    const pendingBody = (await pendingRes.json()) as Record<string, unknown>;
    expect(pendingBody).toEqual({
      status: "pending_approval",
      enrollmentId: e1.enrollmentId,
      expiresAt: e1.expiresAt,
    });
    expect(pendingBody).not.toHaveProperty("deviceId");

    // Approve -> status returns approved with deviceId, keyEpoch, nodeId
    const approveRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${e1.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: e1.confirmationCode }),
      }),
    );
    expect(approveRes.status).toBe(200);
    const approvedDevice = (await approveRes.json()) as { device: { deviceId: string } };

    const approvedStatusRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e1.enrollmentId,
          publicKeyFingerprint: key1.fingerprint,
        }),
      }),
    );
    expect(approvedStatusRes.status).toBe(200);
    expect(await approvedStatusRes.json()).toEqual({
      status: "approved",
      enrollmentId: e1.enrollmentId,
      expiresAt: e1.expiresAt,
      deviceId: approvedDevice.device.deviceId,
      keyEpoch: env.signing.keyEpoch,
      nodeId: env.signing.nodeId,
    });

    // Issue enrollment 2 -> claimed -> refused
    const issue2 = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ttlMs: 60_000 }),
      }),
    );
    const e2 = (await issue2.json()) as {
      enrollmentId: string;
      pairingCode: string;
      expiresAt: number;
    };
    const key2 = generateEd25519Key();
    await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: e2.pairingCode,
          label: "Refused Device",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key2.spkiB64,
          proofSignatureB64: key2.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: e2.pairingCode,
              publicKeyFingerprint: key2.fingerprint,
            }),
          ),
        }),
      }),
    );
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${e2.enrollmentId}/refuse`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "not_mine" }),
      }),
    );
    const refusedRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e2.enrollmentId,
          publicKeyFingerprint: key2.fingerprint,
        }),
      }),
    );
    expect(refusedRes.status).toBe(200);
    expect(await refusedRes.json()).toEqual({
      status: "refused",
      enrollmentId: e2.enrollmentId,
      expiresAt: e2.expiresAt,
    });

    // Issue enrollment 3 -> claimed -> expires after TTL
    const issue3 = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ttlMs: 30_000 }),
      }),
    );
    const e3 = (await issue3.json()) as {
      enrollmentId: string;
      pairingCode: string;
      expiresAt: number;
    };
    const key3 = generateEd25519Key();
    await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: e3.pairingCode,
          label: "Expired Device",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key3.spkiB64,
          proofSignatureB64: key3.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: e3.pairingCode,
              publicKeyFingerprint: key3.fingerprint,
            }),
          ),
        }),
      }),
    );
    env.advanceClock(35_000);
    const expiredRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/status", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enrollmentId: e3.enrollmentId,
          publicKeyFingerprint: key3.fingerprint,
        }),
      }),
    );
    expect(expiredRes.status).toBe(200);
    expect(await expiredRes.json()).toEqual({
      status: "expired",
      enrollmentId: e3.enrollmentId,
      expiresAt: e3.expiresAt,
    });
  });

  it("sets Secure on nexus_device_session cookie behind x-forwarded-proto: https and allows verify even with a stale revoked device cookie", async () => {
    const env = await createRoutesTestEnv();
    await seedSignedUpOwner(env.db);
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      now: env.getClock(),
    });

    const issue = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const e = (await issue.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const key = generateEd25519Key();
    await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: e.pairingCode,
          label: "Proxy Desktop",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: e.pairingCode,
              publicKeyFingerprint: key.fingerprint,
            }),
          ),
        }),
      }),
    );
    const approve = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${e.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: e.confirmationCode }),
      }),
    );
    const { device } = (await approve.json()) as { device: { deviceId: string } };

    // Even if browser still holds a stale revoked cookie, public challenge + verify must work.
    const chRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/challenge", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-forwarded-proto": "https",
          cookie: "nexus_device_session=nx_dev_stale_revoked_token",
        },
        body: JSON.stringify({ deviceId: device.deviceId }),
      }),
    );
    expect(chRes.status).toBe(200);
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      nodeId: string;
      keyEpoch: number;
    };

    const verifyRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/verify", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-forwarded-proto": "https",
          cookie: "nexus_device_session=nx_dev_stale_revoked_token",
        },
        body: JSON.stringify({
          deviceId: device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    expect(verifyRes.status).toBe(200);
    const setCookie = verifyRes.headers.get("set-cookie") ?? "";
    expect(setCookie).toMatch(/nexus_device_session=nx_dev_/);
    expect(setCookie).toMatch(/;\s*HttpOnly/i);
    expect(setCookie).toMatch(/;\s*SameSite=Lax/i);
    expect(setCookie).toMatch(/;\s*Secure\b/i);

    // Plain HTTP without forwarded proto does NOT set Secure.
    const ch2Res = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: device.deviceId }),
      }),
    );
    const ch2 = (await ch2Res.json()) as typeof ch;
    const verifyHttpRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: device.deviceId,
          challengeId: ch2.challengeId,
          keyEpoch: ch2.keyEpoch,
          signatureB64: key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch2.nodeId,
              deviceId: device.deviceId,
              keyEpoch: ch2.keyEpoch,
              challengeB64: ch2.challengeB64,
            }),
          ),
        }),
      }),
    );
    expect(verifyHttpRes.status).toBe(200);
    expect(verifyHttpRes.headers.get("set-cookie") ?? "").not.toMatch(/;\s*Secure\b/i);
  });

  it("syncs policy and device grants/revocations to Core via syncDeviceAuthority and fails closed if daemon sync fails", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-device-sync-"));
    tempDirs.push(folder);
    const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
    openDbs.push(db);
    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
    await seedSignedUpOwner(db);

    let clock = 1_700_000_000_000;
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: folder,
      readMachineId: () => `device-sync-machine-${folder}`,
      now: () => clock,
    });
    const hub = new DeviceSessionHub();
    const policyCalls: unknown[] = [];
    const deviceCalls: unknown[] = [];
    let failSync = false;

    const syncDeviceAuthority: DeviceAuthoritySync = {
      async syncPolicy(params) {
        if (failSync) throw new Error("daemon offline");
        policyCalls.push(params);
      },
      async syncDevice(params) {
        if (failSync) throw new Error("daemon offline");
        deviceCalls.push(params);
      },
    };

    const rawDispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      now: () => clock,
      nodeSigningIdentity: () => signing,
      allowedWebAuthnOrigins: () => ["https://node.remote.egregorelabs.io"],
      deviceSessionHub: hub,
      syncDeviceAuthority,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_sync_test",
    });
    const dispatch = (req: Request) => {
      const url = new URL(req.url);
      const isAdminPath =
        url.pathname.startsWith("/api/v1/devices") ||
        url.pathname === "/api/v1/admin/settings/remote-access";
      if (url.hostname === "127.0.0.1" && isAdminPath && !req.headers.has("authorization") && !req.headers.has("cookie")) {
        const headers = new Headers(req.headers);
        headers.set("x-nexus-operator-token", "nx_op_sync_test");
        return rawDispatch(new Request(req, { headers }));
      }
      return rawDispatch(req);
    };

    const raOn = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    expect(raOn.status).toBe(200);
    expect(policyCalls).toHaveLength(1);
    expect(policyCalls[0]).toEqual({
      enabled: true,
      policyRevision: 1,
      updatedAt: clock,
    });

    const issue = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const e = (await issue.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const key = generateEd25519Key();
    await dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: e.pairingCode,
          label: "Synced Desktop",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(
            canonicalEnrollmentProofPayload({
              nodeId: signing.nodeId,
              enrollmentCode: e.pairingCode,
              publicKeyFingerprint: key.fingerprint,
            }),
          ),
        }),
      }),
    );

    const approve = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${e.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: e.confirmationCode }),
      }),
    );
    expect(approve.status).toBe(200);
    const { device } = (await approve.json()) as { device: { deviceId: string } };
    expect(deviceCalls).toHaveLength(1);
    expect(deviceCalls[0]).toEqual({
      deviceId: device.deviceId,
      label: "Synced Desktop",
      status: "active",
      keyEpoch: signing.keyEpoch,
      grantRevision: 1,
      scopes: [],
      resources: emptyDeviceResources(),
      operateExpiresAt: null,
      updatedAt: clock,
    });

    clock += 1000;
    const grantsRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${device.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
            operateActions: ["stop"],
          },
          operateTtlMs: 60_000,
        }),
      }),
    );
    expect(grantsRes.status).toBe(200);
    expect(deviceCalls).toHaveLength(2);
    expect(deviceCalls[1]).toEqual({
      deviceId: device.deviceId,
      label: "Synced Desktop",
      status: "active",
      keyEpoch: signing.keyEpoch,
      grantRevision: 2,
      scopes: ["read", "message", "operate"],
      resources: {
        agentIds: ["a_triage"],
        threadIds: ["t_design"],
        projectIds: [],
        operateActions: ["stop"],
        denyAgentIds: [],
        denyThreadIds: [],
      },
      operateExpiresAt: clock + 60_000,
      updatedAt: clock,
    });

    // R3: Authority reductions (remote_access OFF) MUST commit locally and NEVER roll back if Core sync fails!
    failSync = true;
    clock += 500;
    const disabledWhileOffline = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: false }),
      }),
    );
    expect(disabledWhileOffline.status).toBe(200);
    expect(await disabledWhileOffline.json()).toMatchObject({
      enabled: false,
      policyRevision: 2,
      synced: false,
      coreSyncWarning: expect.stringContaining("daemon offline"),
    });
    const policyAfterFailedSync = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(await policyAfterFailedSync.json()).toMatchObject({ enabled: false, policyRevision: 2 });

    // Expansions (remote_access ON) STILL fail closed (503) and roll back if Core sync fails.
    const failedEnable = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(failedEnable.status).toBe(503);
    expect(await failedEnable.json()).toMatchObject({
      error: { code: "device_authority_sync_failed" },
    });
    const policyStillDisabled = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(await policyStillDisabled.json()).toMatchObject({ enabled: false, policyRevision: 2 });

    // Restore sync and revoke -> syncs both revoked device and policy revision bump.
    failSync = false;
    clock += 1000;
    const revokeRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${device.deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "lost" }),
      }),
    );
    expect(revokeRes.status).toBe(200);
    expect(await revokeRes.json()).toMatchObject({
      ok: true,
      deviceId: device.deviceId,
      status: "revoked",
      synced: true,
      policyRevision: 3,
      grantRevision: 3,
    });
    expect(deviceCalls).toHaveLength(3);
    expect(deviceCalls[2]).toMatchObject({
      deviceId: device.deviceId,
      status: "revoked",
      grantRevision: 3,
    });
    expect(policyCalls).toHaveLength(2);
    expect(policyCalls[1]).toEqual({
      enabled: false,
      policyRevision: 3,
      updatedAt: clock,
    });
  });

  it("exposes overview.remoteAccess.pairing and webAuthnRpId across relay, custom relay, direct HTTPS, and tunnel relayBlind", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-device-pairing-cap-"));
    tempDirs.push(folder);
    const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
    openDbs.push(db);
    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);

    let clock = 1_700_000_000_000;
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: folder,
      readMachineId: () => `device-pairing-machine-${folder}`,
      now: () => clock,
    });
    let mockRelayBlind = false;
    const mockTunnelClient = {
      syncPolicy: () => undefined,
      getStatus: () => ({
        state: "connected" as const,
        publicUrl: `https://${signing.nodeId}.node.egregorelabs.io`,
        relayUrl: "https://node.egregorelabs.io",
        lastError: null,
        connectedAt: null,
        ...(mockRelayBlind ? { relayBlind: true } : {}),
      }),
    };
    const rawDispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      now: () => clock,
      nodeSigningIdentity: () => signing,
      tunnelClient: () => mockTunnelClient as never,
      deviceSessionHub: new DeviceSessionHub(),
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_batch6_test",
    });
    const dispatch = (req: Request) => {
      const url = new URL(req.url);
      const isAdminPath =
        url.pathname.startsWith("/api/v1/devices") ||
        url.pathname === "/api/v1/admin/settings/remote-access";
      if (url.hostname === "127.0.0.1" && isAdminPath) {
        const headers = new Headers(req.headers);
        headers.set("x-nexus-operator-token", "nx_op_batch6_test");
        return rawDispatch(new Request(req, { headers }));
      }
      return rawDispatch(req);
    };

    // 1. Default OFF: built-in relay catalog provides sharedPasskeyDomain, relayBlind = false, ready = false, webAuthnRpId = null.
    const initialDevices = await dispatch(new Request("http://127.0.0.1/api/v1/devices"));
    expect(initialDevices.status).toBe(200);
    expect(await initialDevices.json()).toMatchObject({
      remoteAccess: {
        enabled: false,
        pairing: {
          sharedPasskeyDomain: "node.egregorelabs.io",
          relayBlind: false,
          ready: false,
        },
      },
    });
    const initialInfo = await dispatch(new Request("http://127.0.0.1/api/v1/device-auth/info"));
    expect(await initialInfo.json()).toMatchObject({
      remoteAccessEnabled: false,
      webAuthnRpId: null,
    });

    // 2. Without explicit consent, carrierMode: "relay" fails closed (400); explicit relay+consent sets sharedPasskeyDomain.
    const missingRelayPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "relay" }),
      }),
    );
    expect(missingRelayPut.status).toBe(400);

    const relayPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.example.org",
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(relayPut.status).toBe(200);
    expect(await relayPut.json()).toMatchObject({
      carrierMode: "relay",
      pairing: {
        sharedPasskeyDomain: "relay.example.org",
        relayBlind: false,
        ready: false,
      },
    });
    const relayDevices = await dispatch(new Request("http://127.0.0.1/api/v1/devices"));
    expect(await relayDevices.json()).toMatchObject({
      remoteAccess: {
        pairing: {
          sharedPasskeyDomain: "relay.example.org",
          relayBlind: false,
          ready: false,
        },
      },
    });
    const relayInfo = await dispatch(
      new Request(`https://${signing.nodeId}.relay.example.org/api/v1/device-auth/info`),
    );
    expect(await relayInfo.json()).toMatchObject({
      remoteAccessEnabled: true,
      webAuthnRpId: "relay.example.org",
    });

    // 3. Custom self-hosted relay: sharedPasskeyDomain = "relay.acme.org", relayBlind = false, ready = false.
    const customPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.acme.org",
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(customPut.status).toBe(200);
    expect(await customPut.json()).toMatchObject({
      relayUrl: "https://relay.acme.org",
      pairing: {
        sharedPasskeyDomain: "relay.acme.org",
        relayBlind: false,
        ready: false,
      },
    });
    const customInfo = await dispatch(
      new Request(`https://${signing.nodeId}.relay.acme.org/api/v1/device-auth/info`),
    );
    expect(await customInfo.json()).toMatchObject({
      remoteAccessEnabled: true,
      webAuthnRpId: "relay.acme.org",
    });

    // 4. Localhost/IP relay: sharedPasskeyDomain = null, relayBlind = false, ready = false.
    const ipRelayPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "http://127.0.0.1:8787",
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(ipRelayPut.status).toBe(200);
    expect(await ipRelayPut.json()).toMatchObject({
      pairing: {
        sharedPasskeyDomain: null,
        relayBlind: false,
        ready: false,
      },
    });

    // 5. Tunnel reporting relayBlind: true on a valid domain relay flips ready -> true.
    mockRelayBlind = true;
    await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.example.org",
          relayConsentAccepted: true,
        }),
      }),
    );
    const blindSettings = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(await blindSettings.json()).toMatchObject({
      pairing: {
        sharedPasskeyDomain: "relay.example.org",
        relayBlind: true,
        ready: true,
      },
    });
    mockRelayBlind = false;

    // 6. Direct HTTPS: sharedPasskeyDomain = null, relayBlind = true, ready = true.
    const directHttpsPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "direct",
          publicUrl: "https://direct.acme.org",
        }),
      }),
    );
    expect(directHttpsPut.status).toBe(200);
    expect(await directHttpsPut.json()).toMatchObject({
      pairing: {
        sharedPasskeyDomain: null,
        relayBlind: true,
        ready: true,
      },
    });
    const directInfo = await dispatch(
      new Request("https://direct.acme.org/api/v1/device-auth/info"),
    );
    expect(await directInfo.json()).toMatchObject({
      remoteAccessEnabled: true,
      webAuthnRpId: "direct.acme.org",
    });

    // 7. Proxy HTTPS: relayBlind = false, ready = false.
    const proxyPut = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "proxy",
          publicUrl: "https://proxy.acme.org",
        }),
      }),
    );
    expect(proxyPut.status).toBe(200);
    expect(await proxyPut.json()).toMatchObject({
      pairing: {
        sharedPasskeyDomain: null,
        relayBlind: false,
        ready: false,
      },
    });
  });

  it("stores chosen rights atomically during approval and leaves no device behind on invalid rights or batch failure", async () => {
    const env = await createRoutesTestEnv();
    await seedSignedUpOwner(env.db);
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      publicUrl: "https://node.remote.egregorelabs.io",
      now: env.getClock(),
    });

    const syncedDevices: Array<Record<string, unknown>> = [];
    const sync: DeviceAuthoritySync = {
      syncPolicy: async () => undefined,
      syncDevice: async (input) => {
        syncedDevices.push(input as unknown as Record<string, unknown>);
      },
    };
    const rawSyncDispatch = makeDispatch({
      db: async () => env.db,
      canonicalDb: () => env.db,
      authMode: "local-operator",
      now: env.getClock,
      nodeSigningIdentity: () => env.signing,
      allowedWebAuthnOrigins: () => ["https://node.remote.egregorelabs.io"],
      deviceSessionHub: new DeviceSessionHub(),
      syncDeviceAuthority: sync,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_atomic_test",
    });
    const dispatch = (req: Request) => {
      const url = new URL(req.url);
      if (url.hostname === "127.0.0.1" && url.pathname.startsWith("/api/v1/devices")) {
        const headers = new Headers(req.headers);
        headers.set("x-nexus-operator-token", "nx_op_atomic_test");
        return rawSyncDispatch(new Request(req, { headers }));
      }
      return rawSyncDispatch(req);
    };

    const issueAndClaim = async (label: string) => {
      const issueRes = await dispatch(
        new Request("http://127.0.0.1/api/v1/devices/enrollments", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({}),
        }),
      );
      expect(issueRes.status).toBe(201);
      const issued = (await issueRes.json()) as {
        enrollmentId: string;
        pairingCode: string;
        confirmationCode: string;
      };
      const key = generateEd25519Key();
      const claimRes = await dispatch(
        new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: issued.pairingCode,
            label,
            deviceKind: "desktop",
            authKind: "ed25519",
            publicKeySpkiB64: key.spkiB64,
            proofSignatureB64: key.sign(
              canonicalEnrollmentProofPayload({
                nodeId: env.signing.nodeId,
                enrollmentCode: issued.pairingCode,
                publicKeyFingerprint: key.fingerprint,
              }),
            ),
          }),
        }),
      );
      expect(claimRes.status).toBe(202);
      return issued;
    };

    const countDevicesAndGrants = async () => {
      const devices = await env.db.execute(
        "SELECT COUNT(*) AS cnt FROM gateway_owner_devices WHERE COALESCE(role, 'device') = 'device'",
      );
      const grants = await env.db.execute("SELECT COUNT(*) AS cnt FROM gateway_device_grants");
      return {
        devices: Number(devices.rows[0]?.cnt ?? 0),
        grants: Number(grants.rows[0]?.cnt ?? 0),
      };
    };

    // 1. Invalid rights (bad scope, bad operate action, out-of-range operate TTL, or custom grants on owner)
    //    must fail 400 and leave zero device/grant rows behind with enrollment still claimed.
    const claimed = await issueAndClaim("Atomic Rights Desktop");
    for (const badBody of [
      { confirmationCode: claimed.confirmationCode, scopes: ["read", "admin:*"] },
      {
        confirmationCode: claimed.confirmationCode,
        scopes: ["read", "operate"],
        resources: { agentIds: ["a_triage"], operateActions: ["restart"] },
      },
      {
        confirmationCode: claimed.confirmationCode,
        scopes: ["read", "operate"],
        operateTtlMs: 25 * 60 * 60 * 1000,
      },
      {
        confirmationCode: claimed.confirmationCode,
        scopes: ["read"],
        operateTtlMs: 0,
      },
      {
        confirmationCode: claimed.confirmationCode,
        role: "owner",
        scopes: ["read"],
      },
      {
        confirmationCode: claimed.confirmationCode,
        scopes: ["read"],
        resources: { projectIds: ["   "] },
      },
      {
        confirmationCode: claimed.confirmationCode,
        scopes: ["read"],
        resources: { agentIds: [""] },
      },
    ]) {
      const badRes = await dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${claimed.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(badBody),
        }),
      );
      expect(badRes.status).toBe(400);
      expect(await countDevicesAndGrants()).toEqual({ devices: 0, grants: 0 });
      expect(syncedDevices).toHaveLength(0);
    }

    // 2. A failing DB batch during atomic approval leaves zero device/grant rows behind and enrollment claimed.
    const failingBatchDb = new Proxy(env.db, {
      get(target, prop) {
        if (prop === "batch") {
          return async () => {
            throw new Error("simulated_batch_write_failure");
          };
        }
        const value = Reflect.get(target, prop, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    await expect(
      approveDeviceEnrollment(failingBatchDb, {
        enrollmentId: claimed.enrollmentId,
        confirmationCode: claimed.confirmationCode,
        keyEpoch: env.signing.keyEpoch,
        scopes: ["read", "message"],
        resources: { agentIds: ["a_triage"], threadIds: ["t_design"] },
        now: env.getClock(),
        sync,
      }),
    ).rejects.toThrow("simulated_batch_write_failure");
    expect(await countDevicesAndGrants()).toEqual({ devices: 0, grants: 0 });
    expect(syncedDevices).toHaveLength(0);
    const enrollmentAfterFail = await env.db.execute({
      sql: "SELECT status, approved_device_id FROM gateway_device_enrollments WHERE enrollment_id = ?",
      args: [claimed.enrollmentId],
    });
    expect(enrollmentAfterFail.rows[0]).toMatchObject({
      status: "claimed",
      approved_device_id: null,
    });

    // 3. Approving the same enrollment with valid chosen rights stores device + grants + resources + operateExpiresAt
    //    together in one call and syncs exact chosen rights at grantRevision 1.
    const okRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${claimed.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          confirmationCode: claimed.confirmationCode,
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
            operateActions: ["stop"],
          },
          operateTtlMs: 60_000,
        }),
      }),
    );
    expect(okRes.status).toBe(200);
    const approved = (await okRes.json()) as {
      grants: string[];
      device: {
        deviceId: string;
        grantRevision: number;
        scopes: string[];
        resources: Record<string, string[]>;
        operateExpiresAt: number | null;
      };
    };
    expect(approved.grants).toEqual(["read", "message", "operate"]);
    expect(approved.device).toMatchObject({
      grantRevision: 1,
      scopes: ["read", "message", "operate"],
      resources: {
        agentIds: ["a_triage"],
        threadIds: ["t_design"],
        projectIds: [],
        operateActions: ["stop"],
        denyAgentIds: [],
        denyThreadIds: [],
      },
      operateExpiresAt: env.getClock() + 60_000,
    });
    expect(syncedDevices).toHaveLength(1);
    expect(syncedDevices[0]).toEqual({
      deviceId: approved.device.deviceId,
      label: "Atomic Rights Desktop",
      status: "active",
      keyEpoch: env.signing.keyEpoch,
      grantRevision: 1,
      scopes: ["read", "message", "operate"],
      resources: {
        agentIds: ["a_triage"],
        threadIds: ["t_design"],
        projectIds: [],
        operateActions: ["stop"],
        denyAgentIds: [],
        denyThreadIds: [],
      },
      operateExpiresAt: env.getClock() + 60_000,
      updatedAt: env.getClock(),
    });
  });
});

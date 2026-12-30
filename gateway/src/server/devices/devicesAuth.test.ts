// @vitest-environment node
import { createHash, generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import * as ipcQuery from "../daemon/ipcQuery.mjs";
import { makeDispatch } from "../../routes/api/v1/$";
import type { CommandIntentSender } from "../api/http";
import {
  isDirectLoopbackRequest,
  resolveGatewayCaller,
  runWithSocketLocality,
} from "../auth/requestIdentity";
import { registerHuman } from "../identity/human";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { registerPeerSessionHandlers, syncOwnerCredentialsWithPeer } from "../peer/sessionProxy";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedSignedUpOwner } from "../../test/ownerFixture";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Base64Url,
  sha256Buffer,
  verifyWebAuthnAssertion,
} from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import {
  DEFAULT_DEVICE_IDLE_TIMEOUT_MS,
  DEFAULT_DEVICE_SESSION_TTL_MS,
  listAccessAudit,
  readRemoteAccessPolicy,
  resolveActiveDeviceSession,
  revokeDevice,
  updateRemoteAccessPolicy,
} from "./store";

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

function generateEd25519Device() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    authKind: "ed25519" as const,
    spkiB64,
    fingerprint,
    sign(payload: Buffer): string {
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
  };
}

function generateEs256Device() {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    authKind: "webauthn_es256" as const,
    spkiB64,
    fingerprint,
    signRaw(payload: Buffer): string {
      return cryptoSign("sha256", payload, privateKey).toString("base64url");
    },
    buildAssertion(opts: {
      challengeB64: string;
      origin: string;
      rpId?: string;
      type?: string;
      flags?: number;
      signCount?: number;
    }) {
      const rpId = opts.rpId ?? new URL(opts.origin).hostname;
      const authData = Buffer.alloc(37);
      sha256Buffer(rpId).copy(authData, 0);
      authData[32] = opts.flags ?? 0x05; // UP | UV
      authData.writeUInt32BE(opts.signCount ?? 1, 33);
      const clientDataJSON = Buffer.from(
        JSON.stringify({
          type: opts.type ?? "webauthn.get",
          challenge: opts.challengeB64,
          origin: opts.origin,
          crossOrigin: false,
        }),
        "utf8",
      );
      const signedData = Buffer.concat([authData, sha256Buffer(clientDataJSON)]);
      const signature = cryptoSign("sha256", signedData, privateKey);
      return {
        authenticatorDataB64: authData.toString("base64url"),
        clientDataJSONB64: clientDataJSON.toString("base64url"),
        signatureB64: signature.toString("base64url"),
      };
    },
  };
}

async function createTestEnv() {
  const folder = await mkdtemp(join(tmpdir(), "nexus-devices-auth-"));
  tempDirs.push(folder);
  const dbUrl = pathToFileURL(join(folder, "gateway.db")).href;
  const db = createClient({ url: dbUrl });
  openDbs.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await seedSignedUpOwner(db);

  let clock = Date.now();
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: folder,
    readMachineId: () => `device-test-machine-${folder}`,
    now: () => clock,
  });
  const hub = new DeviceSessionHub();
  const origin = "https://node.remote.egregorelabs.io";

  const makeDispatcher = (overrides: Record<string, unknown> = {}) =>
    makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      now: () => clock,
      nodeSigningIdentity: () => signing,
      allowedWebAuthnOrigins: () => [origin],
      deviceSessionHub: hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_devices_auth_test",
      ...overrides,
    });
  const rawDispatch = makeDispatcher();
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
      headers.set("x-nexus-operator-token", "nx_op_devices_auth_test");
      return rawDispatch(new Request(req, { headers }));
    }
    return rawDispatch(req);
  };

  return {
    folder,
    dbUrl,
    db,
    signing,
    hub,
    origin,
    getClock: () => clock,
    setClock: (t: number) => {
      clock = t;
    },
    dispatch,
    makeDispatcher,
  };
}

async function pairEd25519Device(
  env: Awaited<ReturnType<typeof createTestEnv>>,
  label = "Owner Phone",
  approveRights: Record<string, unknown> = { scopes: ["read"] },
) {
  const key = generateEd25519Device();
  const issueRes = await env.dispatch(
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
    expiresAt: number;
    qrPayload: Record<string, unknown>;
  };
  expect(issued.confirmationCode).toBeTruthy();
  expect(issued.qrPayload.confirmationCode).toBeUndefined();

  const popPayload = canonicalEnrollmentProofPayload({
    nodeId: env.signing.nodeId,
    enrollmentCode: issued.pairingCode,
    publicKeyFingerprint: key.fingerprint,
  });
  const claimRes = await env.dispatch(
    new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        pairingCode: issued.pairingCode,
        label,
        deviceKind: "desktop",
        authKind: "ed25519",
        publicKeySpkiB64: key.spkiB64,
        proofSignatureB64: key.sign(popPayload),
      }),
    }),
  );
  expect(claimRes.status).toBe(202);

  const approveRes = await env.dispatch(
    new Request(
      `http://127.0.0.1/api/v1/devices/enrollments/${encodeURIComponent(issued.enrollmentId)}/approve`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode, ...approveRights }),
      },
    ),
  );
  expect(approveRes.status).toBe(200);
  const approved = (await approveRes.json()) as {
    device: { deviceId: string; keyEpoch: number; scopes: string[] };
    grants: string[];
  };
  return { key, issued, device: approved.device, grants: approved.grants };
}

describe("owner devices pairing, crypto auth, anti-escalation, and persistence", () => {
  it("enforces single-use pairing code, expiry, PoP signature, pending gate, and confirmationCode match", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      publicUrl: env.origin,
      now: env.getClock(),
    });

    const key = generateEd25519Device();
    const issueRes = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ttlMs: 60_000 }),
      }),
    );
    expect(issueRes.status).toBe(201);
    const issued = (await issueRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
      expiresAt: number;
    };

    // 1. Wrong proof-of-possession signature is rejected (401) and does NOT consume the pairing code.
    const wrongKey = generateEd25519Device();
    const popPayload = canonicalEnrollmentProofPayload({
      nodeId: env.signing.nodeId,
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: key.fingerprint,
    });
    const badPopRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Bad PoP",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: wrongKey.sign(popPayload),
        }),
      }),
    );
    expect(badPopRes.status).toBe(401);

    // 2. Valid PoP claims the code -> returns 202 pending_approval (no session token!).
    const claimRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Owner Desktop",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(popPayload),
        }),
      }),
    );
    expect(claimRes.status).toBe(202);
    const claimBody = (await claimRes.json()) as Record<string, unknown>;
    expect(claimBody.status).toBe("pending_approval");
    expect(claimBody.token).toBeUndefined();

    // 3. Single-use pairing code replay is rejected (409).
    const replayClaimRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Replay",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(popPayload),
        }),
      }),
    );
    expect(replayClaimRes.status).toBe(409);

    // 4. Pending unapproved device cannot request a challenge (403).
    const pendingChallengeRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: issued.enrollmentId }),
      }),
    );
    expect(pendingChallengeRes.status).toBe(403);

    // 5. Wrong confirmationCode fails approval (403).
    const wrongCodeRes = await env.dispatch(
      new Request(
        `http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: "000-000" }),
        },
      ),
    );
    expect(wrongCodeRes.status).toBe(403);

    // 6. Correct confirmationCode without explicit rights approves device with the smallest set ([]).
    const approveRes = await env.dispatch(
      new Request(
        `http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
        },
      ),
    );
    expect(approveRes.status).toBe(200);
    const approved = (await approveRes.json()) as {
      grants: string[];
      device: { deviceId: string; status: string; scopes: string[] };
    };
    expect(approved.grants).toEqual([]);
    expect(approved.device.scopes).toEqual([]);
    expect(approved.device.status).toBe("active");

    // 7. Expired pairing code is rejected (410).
    const issue2Res = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ttlMs: 30_000 }),
      }),
    );
    const issued2 = (await issue2Res.json()) as { pairingCode: string; enrollmentId: string };
    env.setClock(env.getClock() + 31_000);
    const expiredClaimRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued2.pairingCode,
          label: "Late",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: issued2.pairingCode,
              publicKeyFingerprint: key.fingerprint,
            }),
          ),
        }),
      }),
    );
    expect(expiredClaimRes.status).toBe(410);
  });

  it("verifies Ed25519 challenges, rejects replay, expiry, cross-device sigs, and wrong keyEpoch", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });
    const deviceA = await pairEd25519Device(env, "Device A");
    const deviceB = await pairEd25519Device(env, "Device B");

    const chRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: deviceA.device.deviceId }),
      }),
    );
    expect(chRes.status).toBe(200);
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      deviceId: string;
      nodeId: string;
      keyEpoch: number;
    };

    const authPayload = canonicalDeviceAuthPayload({
      nodeId: ch.nodeId,
      deviceId: ch.deviceId,
      keyEpoch: ch.keyEpoch,
      challengeB64: ch.challengeB64,
    });

    // Cross-device signature rejected.
    const crossRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: ch.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: deviceB.key.sign(authPayload),
        }),
      }),
    );
    expect(crossRes.status).toBe(401);

    // Wrong keyEpoch rejected.
    const badEpochRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: ch.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch + 1,
          signatureB64: deviceA.key.sign(authPayload),
        }),
      }),
    );
    expect(badEpochRes.status).toBe(401);

    // Valid verify succeeds and issues nx_dev_ token.
    const okRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: ch.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: deviceA.key.sign(authPayload),
        }),
      }),
    );
    expect(okRes.status).toBe(200);
    const verified = (await okRes.json()) as { token: string; scopes: string[] };
    expect(verified.token).toMatch(/^nx_dev_/);
    expect(verified.scopes).toEqual(["read"]);

    // Replay of the same challenge is rejected (401).
    const replayRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: ch.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: deviceA.key.sign(authPayload),
        }),
      }),
    );
    expect(replayRes.status).toBe(401);

    // Expired challenge is rejected (401).
    const ch2Res = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: deviceA.device.deviceId }),
      }),
    );
    const ch2 = (await ch2Res.json()) as {
      challengeId: string;
      challengeB64: string;
      deviceId: string;
      nodeId: string;
      keyEpoch: number;
    };
    env.setClock(env.getClock() + 3 * 60_000);
    const expRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: ch2.deviceId,
          challengeId: ch2.challengeId,
          keyEpoch: ch2.keyEpoch,
          signatureB64: deviceA.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch2.nodeId,
              deviceId: ch2.deviceId,
              keyEpoch: ch2.keyEpoch,
              challengeB64: ch2.challengeB64,
            }),
          ),
        }),
      }),
    );
    expect(expRes.status).toBe(401);
  });

  it("verifies WebAuthn ES256 assertions end-to-end and rejects bad type/origin/rpId/UP/signature", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      publicUrl: env.origin,
      now: env.getClock(),
    });

    const webAuthnDev = generateEs256Device();
    const issueRes = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const issued = (await issueRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };

    const popPayload = canonicalEnrollmentProofPayload({
      nodeId: env.signing.nodeId,
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: webAuthnDev.fingerprint,
    });
    const claimAssertion = webAuthnDev.buildAssertion({
      challengeB64: sha256Base64Url(popPayload),
      origin: env.origin,
      type: "webauthn.create",
    });

    const claimRes = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/enroll/claim`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Safari Passkey",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: webAuthnDev.spkiB64,
          credentialId: "cred_safari_1",
          proofAssertion: { ...claimAssertion, type: "webauthn.create" },
        }),
      }),
    );
    expect(claimRes.status).toBe(202);

    const approveRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode, scopes: ["read"] }),
      }),
    );
    expect(approveRes.status).toBe(200);
    const approved = (await approveRes.json()) as { device: { deviceId: string; keyEpoch: number } };

    // Unit-level negative checks on WebAuthn assertion verifier.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          type: "webauthn.create",
        }),
      }),
    ).toEqual({ ok: false, reason: "invalid_client_data_type" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: "https://evil.example",
        }),
      }),
    ).toEqual({ ok: false, reason: "origin_not_allowed" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          rpId: "evil.example",
        }),
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x00, // Missing UP bit
        }),
      }),
    ).toEqual({ ok: false, reason: "user_presence_required" });

    // UP=0, UV=1 MUST still be rejected.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x04, // Missing UP bit
        }),
      }),
    ).toEqual({ ok: false, reason: "user_presence_required" });

    // UP=1, UV=0 MUST be rejected unconditionally.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x01, // UP only, UV=0
        }),
      }),
    ).toEqual({ ok: false, reason: "user_verification_required" });

    // T-1164: Hardware-bound (BE=0, BS=0), backup-eligible (BE=1, BS=0), and synced (BE=1, BS=1)
    // passkeys with UP=1 & UV=1 (including signCount=0 per WebAuthn Level 3) MUST be accepted.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x05,
        }),
      }),
    ).toMatchObject({ ok: true, backupEligible: false, backupState: false });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x05 | 0x08,
          signCount: 0,
        }),
      }),
    ).toMatchObject({ ok: true, signCount: 0, backupEligible: true, backupState: false });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x05 | 0x08 | 0x10,
          signCount: 0,
        }),
      }),
    ).toMatchObject({ ok: true, signCount: 0, backupEligible: true, backupState: true });

    // W3C WebAuthn Level 3 invariant: BS=1 with BE=0 is invalid and MUST be rejected.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: webAuthnDev.spkiB64,
        expectedChallengeB64: "chg_1",
        allowedOrigins: [env.origin],
        assertion: webAuthnDev.buildAssertion({
          challengeB64: "chg_1",
          origin: env.origin,
          flags: 0x05 | 0x10,
        }),
      }),
    ).toEqual({ ok: false, reason: "invalid_backup_state_flags" });

    // Full challenge -> verify round-trip over HTTP.
    const chRes = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/challenge`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: approved.device.deviceId }),
      }),
    );
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      keyEpoch: number;
    };

    // Wrong origin in WebAuthn verify fails 401 and leaves challenge intact? Let's test foreign origin rejection.
    const badOriginVerify = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/verify`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: approved.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          assertion: webAuthnDev.buildAssertion({
            challengeB64: ch.challengeB64,
            origin: "https://phisher.example",
          }),
        }),
      }),
    );
    expect(badOriginVerify.status).toBe(401);

    const goodVerify = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/verify`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: approved.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          assertion: webAuthnDev.buildAssertion({
            challengeB64: ch.challengeB64,
            origin: env.origin,
          }),
        }),
      }),
    );
    expect(goodVerify.status).toBe(200);
    const verified = (await goodVerify.json()) as { token: string; scopes: string[] };
    expect(verified.token).toMatch(/^nx_dev_/);
    expect(verified.scopes).toEqual(["read"]);

    // R1 HTTP enforcement: browser/phone + ed25519 rejected, webauthn_es256 without assertion rejected, UV=0/BE=1/BS=1 rejected at claim & verify.
    const edKey = generateEd25519Device();
    for (const kind of ["browser", "phone"] as const) {
      const iRes = await env.dispatch(
        new Request("http://127.0.0.1/api/v1/devices/enrollments", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({}),
        }),
      );
      const iss = (await iRes.json()) as { pairingCode: string };
      const deniedEd = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/enroll/claim`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: iss.pairingCode,
            label: `Bad ${kind}`,
            deviceKind: kind,
            authKind: "ed25519",
            publicKeySpkiB64: edKey.spkiB64,
            proofSignatureB64: edKey.sign(
              canonicalEnrollmentProofPayload({
                nodeId: env.signing.nodeId,
                enrollmentCode: iss.pairingCode,
                publicKeyFingerprint: edKey.fingerprint,
              }),
            ),
          }),
        }),
      );
      expect(deniedEd.status).toBe(400);
      expect(await deniedEd.json()).toMatchObject({ error: { code: "browser_webauthn_required" } });
    }

    const i3Res = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const iss3 = (await i3Res.json()) as { pairingCode: string };
    const pop3 = canonicalEnrollmentProofPayload({
      nodeId: env.signing.nodeId,
      enrollmentCode: iss3.pairingCode,
      publicKeyFingerprint: webAuthnDev.fingerprint,
    });
    const rawFallbackRes = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/enroll/claim`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: iss3.pairingCode,
          label: "Raw Sig Fallback",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: webAuthnDev.spkiB64,
          proofSignatureB64: webAuthnDev.signRaw(pop3),
        }),
      }),
    );
    expect(rawFallbackRes.status).toBe(401);
    expect(await rawFallbackRes.json()).toMatchObject({ error: { code: "missing_webauthn_assertion" } });

    for (const [flags, code] of [
      [0x04, "user_presence_required"],
      [0x01, "user_verification_required"],
      [0x05 | 0x10, "invalid_backup_state_flags"],
    ] as const) {
      const claimFlagRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/enroll/claim`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: iss3.pairingCode,
            label: `Flag ${code}`,
            deviceKind: "browser",
            authKind: "webauthn_es256",
            publicKeySpkiB64: webAuthnDev.spkiB64,
            proofAssertion: {
              ...webAuthnDev.buildAssertion({
                challengeB64: sha256Base64Url(pop3),
                origin: env.origin,
                type: "webauthn.create",
                flags,
              }),
              type: "webauthn.create",
            },
          }),
        }),
      );
      expect(claimFlagRes.status).toBe(401);
      expect(await claimFlagRes.json()).toMatchObject({ error: { code } });

      const chFlagRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/challenge`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: approved.device.deviceId }),
        }),
      );
      const chFlag = (await chFlagRes.json()) as { challengeId: string; challengeB64: string; keyEpoch: number };
      const verifyFlagRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/verify`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId: approved.device.deviceId,
            challengeId: chFlag.challengeId,
            keyEpoch: chFlag.keyEpoch,
            assertion: webAuthnDev.buildAssertion({
              challengeB64: chFlag.challengeB64,
              origin: env.origin,
              flags,
            }),
          }),
        }),
      );
      expect(verifyFlagRes.status).toBe(401);
      expect(await verifyFlagRes.json()).toMatchObject({ error: { code } });
    }
  });

  it("allows synced passkeys (BE=1/BS=1 and BE=1/BS=0 with UP=1/UV=1 and signCount=0) through enrollment, desktop approval, auth, replay check, and instant revoke", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      publicUrl: env.origin,
      now: env.getClock(),
    });

    for (const [label, flags] of [
      ["Backup-Eligible Phone", 0x05 | 0x08],
      ["iCloud Synced iPhone", 0x05 | 0x08 | 0x10],
    ] as const) {
      const passkeyDev = generateEs256Device();
      const issueRes = await env.dispatch(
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

      const popPayload = canonicalEnrollmentProofPayload({
        nodeId: env.signing.nodeId,
        enrollmentCode: issued.pairingCode,
        publicKeyFingerprint: passkeyDev.fingerprint,
      });
      const claimRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/enroll/claim`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: issued.pairingCode,
            label,
            deviceKind: "phone",
            authKind: "webauthn_es256",
            publicKeySpkiB64: passkeyDev.spkiB64,
            credentialId: `cred_${flags}`,
            proofAssertion: {
              ...passkeyDev.buildAssertion({
                challengeB64: sha256Base64Url(popPayload),
                origin: env.origin,
                type: "webauthn.create",
                flags,
                signCount: 0,
              }),
              type: "webauthn.create",
            },
          }),
        }),
      );
      expect(claimRes.status).toBe(202);

      const approveRes = await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: issued.confirmationCode, scopes: ["read"] }),
        }),
      );
      expect(approveRes.status).toBe(200);
      const approved = (await approveRes.json()) as { device: { deviceId: string } };

      const chRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/challenge`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: approved.device.deviceId }),
        }),
      );
      expect(chRes.status).toBe(200);
      const ch = (await chRes.json()) as {
        challengeId: string;
        challengeB64: string;
        keyEpoch: number;
      };

      const verifyAssertion = passkeyDev.buildAssertion({
        challengeB64: ch.challengeB64,
        origin: env.origin,
        flags,
        signCount: 0,
      });
      const verifyRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/verify`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId: approved.device.deviceId,
            challengeId: ch.challengeId,
            keyEpoch: ch.keyEpoch,
            assertion: verifyAssertion,
          }),
        }),
      );
      expect(verifyRes.status).toBe(200);
      const { token } = (await verifyRes.json()) as { token: string };

      // Replay of the same single-use challenge MUST still be rejected even with signCount=0.
      const replayRes = await env.dispatch(
        new Request(`${env.origin}/api/v1/device-auth/verify`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId: approved.device.deviceId,
            challengeId: ch.challengeId,
            keyEpoch: ch.keyEpoch,
            assertion: verifyAssertion,
          }),
        }),
      );
      expect(replayRes.status).toBe(401);
      expect(await replayRes.json()).toMatchObject({ error: { code: "challenge_already_used" } });

      const whoamiOk = await env.dispatch(
        new Request(`${env.origin}/api/v1/whoami`, {
          headers: { authorization: `Bearer ${token}` },
        }),
      );
      expect(whoamiOk.status).toBe(200);

      // Instant revoke immediately cuts off the synced-passkey device session.
      const revokeRes = await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/${approved.device.deviceId}/revoke`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ reason: "phone_lost" }),
        }),
      );
      expect(revokeRes.status).toBe(200);

      const whoamiRevoked = await env.dispatch(
        new Request(`${env.origin}/api/v1/whoami`, {
          headers: { authorization: `Bearer ${token}` },
        }),
      );
      expect(whoamiRevoked.status).toBe(401);
    }
  });

  it("a device session is one device credential, stored only as a hash, revoked with its session", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, { enabled: true, carrierMode: "direct", now: env.getClock() });
    const dev = await pairEd25519Device(env, "Credential Desktop");
    const ch = (await (await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: dev.device.deviceId }),
      }),
    )).json()) as { challengeId: string; challengeB64: string; nodeId: string; keyEpoch: number };
    const { token } = (await (await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: dev.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: dev.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: dev.device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    )).json()) as { token: string };

    const hash = createHash("sha256").update(token).digest("hex");
    const cred = (await env.db.execute({
      sql: "SELECT credential_id, principal_id, kind, revoked_at FROM gateway_credentials WHERE secret_hash = ?",
      args: [hash],
    })).rows[0]!;
    expect(cred).toMatchObject({ kind: "device", principal_id: dev.device.deviceId, revoked_at: null });
    const session = (await env.db.execute({
      sql: "SELECT session_id FROM gateway_device_sessions WHERE session_id = ?",
      args: [String(cred.credential_id)],
    })).rows;
    expect(session).toHaveLength(1);
    for (const table of ["gateway_credentials", "gateway_device_sessions"]) {
      const dump = JSON.stringify((await env.db.execute(`SELECT * FROM ${table}`)).rows.map((r) => Object.values(r)));
      expect(dump).not.toContain(token);
    }
    expect(await resolveActiveDeviceSession(env.db, { token, now: env.getClock() })).toMatchObject({ ok: true });
    await revokeDevice(env.db, { deviceId: dev.device.deviceId, now: env.getClock() });
    expect(await resolveActiveDeviceSession(env.db, { token, now: env.getClock() })).toMatchObject({ ok: false });
    expect(Number((await env.db.execute({
      sql: "SELECT revoked_at FROM gateway_credentials WHERE secret_hash = ?",
      args: [hash],
    })).rows[0]!.revoked_at)).toBe(env.getClock());
  });

  it("enforces 15m idle timeout (sliding on active use) and 8h max session TTL", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });
    const dev = await pairEd25519Device(env, "Idle TTL Desktop");

    const chRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: dev.device.deviceId }),
      }),
    );
    const ch = (await chRes.json()) as { challengeId: string; challengeB64: string; nodeId: string; keyEpoch: number };
    const verifyRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: dev.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: dev.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: dev.device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token } = (await verifyRes.json()) as { token: string };

    // Active use at +20m and +8h stays active and slides expiry forward.
    const t0 = env.getClock();
    env.setClock(t0 + 20 * 60_000);
    expect((await resolveActiveDeviceSession(env.db, { token, now: env.getClock() })).ok).toBe(true);

    env.setClock(t0 + 8 * 60 * 60_000);
    expect((await resolveActiveDeviceSession(env.db, { token, now: env.getClock() })).ok).toBe(true);

    // Idle for 30 days -> rejected with device_session_idle_timeout.
    env.setClock(t0 + 8 * 60 * 60_000 + DEFAULT_DEVICE_IDLE_TIMEOUT_MS);
    const idleRes = await resolveActiveDeviceSession(env.db, { token, now: env.getClock() });
    expect(idleRes).toEqual({ ok: false, reason: "device_session_idle_timeout" });

    // Fresh session kept alive weekly slides past the initial 30d TTL, while an unslid session
    // past its explicit expires_at still fails with device_session_expired.
    env.setClock(t0 + 8 * 60 * 60_000 + DEFAULT_DEVICE_IDLE_TIMEOUT_MS + 60_000);
    const ch2Res = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: dev.device.deviceId }),
      }),
    );
    const ch2 = (await ch2Res.json()) as { challengeId: string; challengeB64: string; nodeId: string; keyEpoch: number };
    const v2Res = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: dev.device.deviceId,
          challengeId: ch2.challengeId,
          keyEpoch: ch2.keyEpoch,
          signatureB64: dev.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch2.nodeId,
              deviceId: dev.device.deviceId,
              keyEpoch: ch2.keyEpoch,
              challengeB64: ch2.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token: t2 } = (await v2Res.json()) as { token: string };
    const t2Start = env.getClock();
    // Touch at +15d and +35d (past original 30d TTL) -> sliding refresh keeps it active.
    env.setClock(t2Start + 15 * 24 * 60 * 60_000);
    expect((await resolveActiveDeviceSession(env.db, { token: t2, now: env.getClock() })).ok).toBe(true);
    env.setClock(t2Start + 35 * 24 * 60 * 60_000);
    const slid = await resolveActiveDeviceSession(env.db, { token: t2, now: env.getClock() });
    expect(slid.ok).toBe(true);
    // With slideTtlMs: 0 and advancing past slid expires_at -> device_session_expired.
    if (slid.ok) {
      env.setClock(slid.session.expiresAt);
      expect(
        await resolveActiveDeviceSession(env.db, {
          token: t2,
          now: env.getClock(),
          idleTimeoutMs: DEFAULT_DEVICE_IDLE_TIMEOUT_MS * 2,
          slideTtlMs: 0,
        }),
      ).toEqual({
        ok: false,
        reason: "device_session_expired",
      });
    }
  });

  it("refuses self-escalation, rejects approve/admin:* scopes, and enforces local-only admin anti-spoofing", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "proxy",
      publicUrl: env.origin,
      now: env.getClock(),
    });
    const dev = await pairEd25519Device(env, "Escalation Tester");

    // Reject unknown/forbidden scopes on grant update.
    for (const badScopes of [["approve"], ["admin:*"], ["read", "approve"], ["unknown"]]) {
      const badGrantRes = await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/${dev.device.deviceId}/grants`, {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ scopes: badScopes }),
        }),
      );
      expect(badGrantRes.status).toBe(400);
    }

    // Grant all 3 valid pilot scopes: read, message, operate.
    const grantRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${dev.device.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read", "message", "operate"] }),
      }),
    );
    expect(grantRes.status).toBe(200);

    // Authenticate device.
    const chRes = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/challenge`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: dev.device.deviceId }),
      }),
    );
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      nodeId: string;
      keyEpoch: number;
    };
    const verifyRes = await env.dispatch(
      new Request(`${env.origin}/api/v1/device-auth/verify`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: dev.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: dev.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: dev.device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token } = (await verifyRes.json()) as { token: string };

    // Device with read+message+operate MUST get 403 on all /devices/* and /admin/settings/remote-access.
    for (const [method, path, body] of [
      ["GET", "/api/v1/devices", undefined],
      ["POST", "/api/v1/devices/enrollments", {}],
      ["PUT", `/api/v1/devices/${dev.device.deviceId}/grants`, { scopes: ["read"] }],
      ["POST", `/api/v1/devices/${dev.device.deviceId}/revoke`, {}],
      ["GET", "/api/v1/admin/settings/remote-access", undefined],
      ["PUT", "/api/v1/admin/settings/remote-access", { enabled: false }],
    ] as const) {
      const res = await env.dispatch(
        new Request(`http://127.0.0.1${path}`, {
          method,
          headers: {
            authorization: `Bearer ${token}`,
            ...(body ? { "content-type": "application/json" } : {}),
          },
          ...(body ? { body: JSON.stringify(body) } : {}),
        }),
      );
      expect(res.status).toBe(403);
    }

    // Forwarded headers or non-loopback socket MUST fail closed (403) on admin endpoints AND never resolve local-operator.
    const forwardedAdmin = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices", {
        headers: { "x-forwarded-for": "203.0.113.5" },
      }),
    );
    expect(forwardedAdmin.status).toBe(403);

    const nonLoopbackDispatch = env.makeDispatcher({ remoteAddress: "203.0.113.5" });
    expect(
      (await nonLoopbackDispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"))).status,
    ).toBe(403);

    // Remote nexus_human session (sessionLocality: "remote") MUST fail closed (403).
    const human = await registerHuman(
      { name: "owner-remote", password: "test-password-123" },
      {
        db: env.db,
        now: () => env.getClock(),
        genId: () => "id_remote_human",
        sessionLocality: "remote",
        commands: { submit: async () => ({ sessionId: "s_remote_human" }) } as unknown as CommandIntentSender,
      },
    );
    expect(
      (
        await env.dispatch(
          new Request("http://127.0.0.1/api/v1/devices", {
            headers: { cookie: `nexus_human=${human.cookieToken}` },
          }),
        )
      ).status,
    ).toBe(403);

    // Direct requestIdentity anti-spoofing checks: forwarded / non-loopback / nx_dev_ never get local-operator or sessionLocality: "local".
    expect(
      isDirectLoopbackRequest(
        new Request("http://127.0.0.1/api/v1/whoami", { headers: { "x-forwarded-for": "127.0.0.1" } }),
      ),
    ).toBe(false);
    const spoofed = await runWithSocketLocality({ remoteAddress: "127.0.0.1", forwarded: true }, () =>
      resolveGatewayCaller(
        new Request("http://127.0.0.1/api/v1/whoami", {
          headers: { "x-forwarded-for": "127.0.0.1", cookie: `nexus_human=${human.cookieToken}` },
        }),
        { db: async () => env.db, authMode: "local-operator" },
        { rejectInvalidExplicit: false, requireIdentity: false },
      ),
    );
    expect("caller" in spoofed && spoofed.caller?.sessionLocality).toBe("remote");

    const deviceIdentity = await resolveGatewayCaller(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
      { db: async () => env.db, authMode: "local-operator" },
      { rejectInvalidExplicit: false, requireIdentity: false },
    );
    expect("caller" in deviceIdentity).toBe(true);
    if ("caller" in deviceIdentity) {
      expect(deviceIdentity.caller?.sessionLocality).toBe("remote");
      expect(deviceIdentity.caller?.credentialFacet).toBe("device");
      expect(deviceIdentity.caller?.tier).toBe("agent");
      expect(deviceIdentity.caller?.devicePrincipal?.deviceId).toBe(dev.device.deviceId);
    }
  });

  it("persists device revocation and policy across database reopen and records access_audit rows", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });
    const dev = await pairEd25519Device(env, "Persistent Phone");

    const chRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: dev.device.deviceId }),
      }),
    );
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      nodeId: string;
      keyEpoch: number;
    };
    const verifyRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: dev.device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: dev.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: dev.device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token } = (await verifyRes.json()) as { token: string };

    // Works before revoke.
    const beforeWhoami = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(beforeWhoami.status).toBe(200);

    // Revoke device.
    const revokeRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${dev.device.deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "lost_phone" }),
      }),
    );
    expect(revokeRes.status).toBe(200);

    // Close DB and reopen fresh client against the same gateway.db file.
    env.db.close();
    const reopened = createClient({ url: env.dbUrl });
    openDbs.push(reopened);
    await migrateGatewayStore(reopened);
    await applyGatewayDurableTestSchema(reopened);

    const reopenedDispatch = makeDispatch({
      db: async () => reopened,
      canonicalDb: () => reopened,
      authMode: "local-operator",
      now: () => env.getClock(),
      nodeSigningIdentity: () => env.signing,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
    });

    const afterWhoami = await reopenedDispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(afterWhoami.status).toBe(401);

    const policy = await readRemoteAccessPolicy(reopened);
    expect(policy.enabled).toBe(true);
    expect(policy.policyRevision).toBeGreaterThanOrEqual(2);

    const audit = await listAccessAudit(reopened, 50);
    const eventTypes = audit.map((row) => row.eventType);
    expect(eventTypes).toEqual(
      expect.arrayContaining([
        "enrollment.issued",
        "enrollment.claimed",
        "enrollment.approved",
        "device.challenge_issued",
        "device.session_created",
        "device.revoked",
      ]),
    );
    expect(JSON.stringify(audit)).not.toContain(token);
  });

  it("accepts shared relay rpId across multiple owned node subdomains and rejects unrelated or bare-TLD rpIds", async () => {
    const passkey = generateEs256Device();
    const relayDomain = "node.egregorelabs.io";
    const originA = `https://node-alpha.${relayDomain}`;
    const originB = `https://node-beta.${relayDomain}`;

    // Unit-level: shared rpId works across two different node subdomains.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: passkey.spkiB64,
        expectedChallengeB64: "chg_shared_a",
        allowedOrigins: [originA, originB],
        allowedRpIds: [relayDomain],
        assertion: passkey.buildAssertion({
          challengeB64: "chg_shared_a",
          origin: originA,
          rpId: relayDomain,
        }),
      }),
    ).toMatchObject({ ok: true, origin: originA, rpId: relayDomain });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: passkey.spkiB64,
        expectedChallengeB64: "chg_shared_b",
        allowedOrigins: [originA, originB],
        allowedRpIds: [relayDomain],
        assertion: passkey.buildAssertion({
          challengeB64: "chg_shared_b",
          origin: originB,
          rpId: relayDomain,
        }),
      }),
    ).toMatchObject({ ok: true, origin: originB, rpId: relayDomain });

    // Unit-level: unrelated rpId, bare TLD ("io"), and non-subdomain origin MUST be rejected.
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: passkey.spkiB64,
        expectedChallengeB64: "chg_evil",
        allowedOrigins: [originA],
        allowedRpIds: [relayDomain],
        assertion: passkey.buildAssertion({
          challengeB64: "chg_evil",
          origin: originA,
          rpId: "evil.example",
        }),
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: passkey.spkiB64,
        expectedChallengeB64: "chg_tld",
        allowedOrigins: [originA],
        allowedRpIds: ["io"],
        assertion: passkey.buildAssertion({
          challengeB64: "chg_tld",
          origin: originA,
          rpId: "io",
        }),
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: passkey.spkiB64,
        expectedChallengeB64: "chg_nonsub",
        allowedOrigins: ["https://badnode.egregorelabs.io"],
        allowedRpIds: [relayDomain],
        assertion: passkey.buildAssertion({
          challengeB64: "chg_nonsub",
          origin: "https://badnode.egregorelabs.io",
          rpId: relayDomain,
        }),
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });

    // End-to-end HTTP on TWO relay-mode nodes (no allowedWebAuthnOrigins override).
    const setupRelayNode = async (suffix: string) => {
      const folder = await mkdtemp(join(tmpdir(), `nexus-shared-rpid-${suffix}-`));
      tempDirs.push(folder);
      const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
      openDbs.push(db);
      await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
      await seedSignedUpOwner(db);
      const clock = 1_700_000_000_000;
      const signing = loadOrCreateNodeSigningIdentity({
        nexusHome: folder,
        readMachineId: () => `shared-rpid-machine-${suffix}-${folder}`,
        now: () => clock,
      });
      await updateRemoteAccessPolicy(db, {
        enabled: true,
        carrierMode: "relay",
        relayUrl: `https://${relayDomain}`,
        relayConsentAccepted: true,
        now: clock,
      });
      const rawNodeDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "local-operator",
        now: () => clock,
        nodeSigningIdentity: () => signing,
        deviceSessionHub: new DeviceSessionHub(),
        remoteAddress: "127.0.0.1",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_shared_rpid",
      });
      const dispatch = (req: Request) => {
        const url = new URL(req.url);
        if (url.hostname === "127.0.0.1" && url.pathname.startsWith("/api/v1/devices")) {
          const headers = new Headers(req.headers);
          headers.set("x-nexus-operator-token", "nx_op_shared_rpid");
          return rawNodeDispatch(new Request(req, { headers }));
        }
        return rawNodeDispatch(req);
      };
      return { signing, dispatch, origin: `https://${signing.nodeId}.${relayDomain}` };
    };

    const nodeA = await setupRelayNode("a");
    const nodeB = await setupRelayNode("b");
    expect(nodeA.origin).not.toBe(nodeB.origin);

    for (const node of [nodeA, nodeB]) {
      const issueRes = await node.dispatch(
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

      const popPayload = canonicalEnrollmentProofPayload({
        nodeId: node.signing.nodeId,
        enrollmentCode: issued.pairingCode,
        publicKeyFingerprint: passkey.fingerprint,
      });

      // Unrelated rpId rejected at enroll/claim.
      const badClaim = await node.dispatch(
        new Request(`${node.origin}/api/v1/device-auth/enroll/claim`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: issued.pairingCode,
            label: "Shared Passkey",
            deviceKind: "browser",
            authKind: "webauthn_es256",
            publicKeySpkiB64: passkey.spkiB64,
            proofAssertion: passkey.buildAssertion({
              challengeB64: sha256Base64Url(popPayload),
              origin: node.origin,
              rpId: "evil.example",
            }),
          }),
        }),
      );
      expect(badClaim.status).toBe(401);

      // Shared parent relay rpId accepted at enroll/claim.
      const claimRes = await node.dispatch(
        new Request(`${node.origin}/api/v1/device-auth/enroll/claim`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: issued.pairingCode,
            label: "Shared Passkey",
            deviceKind: "browser",
            authKind: "webauthn_es256",
            publicKeySpkiB64: passkey.spkiB64,
            proofAssertion: passkey.buildAssertion({
              challengeB64: sha256Base64Url(popPayload),
              origin: node.origin,
              rpId: relayDomain,
            }),
          }),
        }),
      );
      expect(claimRes.status).toBe(202);

      const approveRes = await node.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
        }),
      );
      expect(approveRes.status).toBe(200);
      const { device } = (await approveRes.json()) as { device: { deviceId: string } };

      const chRes = await node.dispatch(
        new Request(`${node.origin}/api/v1/device-auth/challenge`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: device.deviceId }),
        }),
      );
      expect(chRes.status).toBe(200);
      const ch = (await chRes.json()) as {
        challengeId: string;
        challengeB64: string;
        keyEpoch: number;
        webAuthnRpId?: string | null;
      };
      expect(ch.webAuthnRpId).toBe(relayDomain);

      const verifyRes = await node.dispatch(
        new Request(`${node.origin}/api/v1/device-auth/verify`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId: device.deviceId,
            challengeId: ch.challengeId,
            keyEpoch: ch.keyEpoch,
            assertion: passkey.buildAssertion({
              challengeB64: ch.challengeB64,
              origin: node.origin,
              rpId: relayDomain,
            }),
          }),
        }),
      );
      expect(verifyRes.status).toBe(200);
    }
  });

  it("rate-limits public device-auth POST routes and repeated invalid confirmation codes", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });

    // Issue and claim an enrollment so confirmation code checks execute.
    const issuedRes = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const issued = (await issuedRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const key = generateEd25519Device();
    const claimRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Rate Limit Desktop",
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

    // 5 wrong confirmation codes return 403; the 6th locks out with 429 even with the right code.
    for (let i = 0; i < 5; i += 1) {
      const badRes = await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: "000-000" }),
        }),
      );
      expect(badRes.status).toBe(403);
    }
    const blockedRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
      }),
    );
    expect(blockedRes.status).toBe(429);

    // Public POST route limit: 1 claim already consumed slot 1 of 60; 59 more pass, 61st gets 429.
    let saw429: Response | undefined;
    for (let i = 0; i < 60; i += 1) {
      const res = await env.dispatch(
        new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: "dev_missing" }),
        }),
      );
      if (res.status === 429) {
        saw429 = res;
        break;
      }
    }
    expect(saw429?.status).toBe(429);
    expect(Number(saw429?.headers.get("retry-after") ?? 0)).toBeGreaterThanOrEqual(1);
  });

  it("tracks pending owner-peer revocations durably until each approved owner peer confirms sync", async () => {
    const env = await createTestEnv();
    await updateRemoteAccessPolicy(env.db, {
      enabled: true,
      carrierMode: "direct",
      now: env.getClock(),
    });
    await env.db.execute({
      sql: `INSERT INTO gateway_peer_links
              (node_name, link_id, direction, mode, approval_state, token_hash, status, created_at, updated_at)
            VALUES
              ('peer_b', 'lnk_owner_b', 'outbound', 'owner', 'approved', 'hash_b', 'disconnected', 100, 100),
              ('peer_talk', 'lnk_talk_1', 'outbound', 'talk', 'approved', 'hash_t', 'disconnected', 100, 100)`,
    });
    const issued = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const enrolled = (await issued.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const key = generateEd25519Device();
    await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: enrolled.pairingCode,
          label: "Desktop",
          deviceKind: "desktop",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(
            canonicalEnrollmentProofPayload({
              nodeId: env.signing.nodeId,
              enrollmentCode: enrolled.pairingCode,
              publicKeyFingerprint: key.fingerprint,
            }),
          ),
        }),
      }),
    );
    const approveRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${enrolled.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: enrolled.confirmationCode }),
      }),
    );
    const { device } = (await approveRes.json()) as { device: { deviceId: string } };

    const revokeRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${device.deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "lost_phone" }),
      }),
    );
    expect(revokeRes.status).toBe(200);
    expect(await revokeRes.json()).toMatchObject({ pendingRevocationPeers: ["peer_b"] });

    const beforeSync = (await (await env.dispatch(new Request("http://127.0.0.1/api/v1/devices"))).json()) as {
      pendingRevocations: Array<{ deviceId: string; linkId: string; node: string }>;
      devices: Array<{ deviceId: string; pendingRevocationPeers: string[] }>;
    };
    expect(beforeSync.pendingRevocations).toMatchObject([
      { deviceId: device.deviceId, linkId: "lnk_owner_b", node: "peer_b" },
    ]);
    expect(beforeSync.devices.find((d) => d.deviceId === device.deviceId)?.pendingRevocationPeers).toEqual(["peer_b"]);

    const caller = { name: "operator", node: "home", kind: "human" as const, tier: "admin" as const, principalId: "local-operator" };
    const failingManager = {
      localNodeName: "home",
      currentLinkMode: () => "owner" as const,
      callRpc: async () => { throw new Error("peer offline"); },
    };
    await expect(
      syncOwnerCredentialsWithPeer(failingManager as never, "peer_b", caller, env.db),
    ).rejects.toThrow("peer offline");

    const stillPending = (await (await env.dispatch(new Request("http://127.0.0.1/api/v1/devices"))).json()) as {
      pendingRevocations: Array<{ deviceId: string; node: string }>;
    };
    expect(stillPending.pendingRevocations).toHaveLength(1);

    const okManager = {
      localNodeName: "home",
      currentLinkMode: () => "owner" as const,
      callRpc: async () => ({ body: { applied: 1, records: [] } }),
    };
    await syncOwnerCredentialsWithPeer(okManager as never, "peer_b", caller, env.db);

    const afterSync = (await (await env.dispatch(new Request("http://127.0.0.1/api/v1/devices"))).json()) as {
      pendingRevocations: Array<{ deviceId: string; node: string }>;
      devices: Array<{ deviceId: string; pendingRevocationPeers: string[] }>;
    };
    expect(afterSync.pendingRevocations).toEqual([]);
    expect(afterSync.devices.find((d) => d.deviceId === device.deviceId)?.pendingRevocationPeers).toEqual([]);

    // Reconnect path: offline owner gets no broadcast timer; after reconnect + transient failure,
    // the onPeerConnected handler schedules a retry that succeeds while connected.
    vi.useFakeTimers();
    try {
      const device2Res = await env.dispatch(
        new Request("http://127.0.0.1/api/v1/devices/enrollments", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({}),
        }),
      );
      const enrolled2 = (await device2Res.json()) as {
        enrollmentId: string;
        pairingCode: string;
        confirmationCode: string;
      };
      const key2 = generateEd25519Device();
      await env.dispatch(
        new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            pairingCode: enrolled2.pairingCode,
            label: "Desktop 2",
            deviceKind: "desktop",
            authKind: "ed25519",
            publicKeySpkiB64: key2.spkiB64,
            proofSignatureB64: key2.sign(
              canonicalEnrollmentProofPayload({
                nodeId: env.signing.nodeId,
                enrollmentCode: enrolled2.pairingCode,
                publicKeyFingerprint: key2.fingerprint,
              }),
            ),
          }),
        }),
      );
      const approve2 = await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${enrolled2.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: enrolled2.confirmationCode }),
        }),
      );
      const { device: device2 } = (await approve2.json()) as { device: { deviceId: string } };
      await env.dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/${device2.deviceId}/revoke`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ reason: "lost_phone" }),
        }),
      );

      let onConnected: ((node: string) => void) | undefined;
      let rpcAttempts = 0;
      const reconnectManager = {
        localNodeName: "home",
        currentLinkMode: (node: string) => (node === "peer_b" ? "owner" : "talk"),
        connectedPeers: () => ["peer_b"],
        registerRpcHandler: () => undefined,
        registerStreamHandler: () => undefined,
        onLinkRenamed: () => () => undefined,
        onLinkModeChanged: () => () => undefined,
        onGrantChanged: () => () => undefined,
        onPeerConnected: (fn: (node: string) => void) => {
          onConnected = fn;
        },
        callRpc: async () => {
          rpcAttempts += 1;
          if (rpcAttempts === 1) throw new Error("transient reconnect failure");
          return { body: { applied: 1, records: [] } };
        },
      };
      registerPeerSessionHandlers(reconnectManager as never, {
        db: async () => env.db,
        canonicalDb: async () => env.db,
      } as never);
      expect(onConnected).toBeDefined();
      onConnected!("peer_b");
      await vi.advanceTimersByTimeAsync(100);
      expect(rpcAttempts).toBe(1);
      expect(
        ((await (await env.dispatch(new Request("http://127.0.0.1/api/v1/devices"))).json()) as {
          pendingRevocations: Array<{ deviceId: string }>;
        }).pendingRevocations,
      ).toHaveLength(1);

      await vi.advanceTimersByTimeAsync(30_000);
      expect(rpcAttempts).toBe(2);
      expect(
        ((await (await env.dispatch(new Request("http://127.0.0.1/api/v1/devices"))).json()) as {
          pendingRevocations: Array<{ deviceId: string }>;
        }).pendingRevocations,
      ).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });
});

it("returns owner data only over the single-use Gateway exchange", async () => {
  const env = await createTestEnv();
  const origin = "http://127.0.0.1:39817";
  const id = "c".repeat(32);
  const wake = () => new Request(origin + "/api/v1/admin/desktop-owner", {
    method: "POST", headers: { "x-nexus-owner-request": id },
  });
  const rpc = vi.spyOn(ipcQuery, "callDaemonQuery");
  try {
    rpc.mockResolvedValueOnce({ method: "GET", origin, pathAndQuery: "/api/v1/devices", bodyBase64: "" })
      .mockResolvedValueOnce({ accepted: true })
      .mockRejectedValue(new Error("already consumed"));
    const remote = env.makeDispatcher({ remoteAddress: "203.0.113.5" });
    expect((await remote(wake())).status).toBe(403);
    expect(rpc).not.toHaveBeenCalled();
    const dispatch = env.makeDispatcher();
    const response = await dispatch(wake());
    expect(response.status).toBe(204);
    expect(await response.text()).toBe("");
    expect(rpc.mock.calls[0]?.slice(0, 2)).toEqual(["local.gateway.takeOwnerRequest", { id, origin }]);
    const finish = rpc.mock.calls[1]?.[1] as { status: number; bodyBase64: string };
    expect(rpc.mock.calls[1]?.[0]).toBe("local.gateway.finishOwnerRequest");
    expect(finish.status).toBe(200);
    expect(JSON.parse(Buffer.from(finish.bodyBase64, "base64").toString()).ownerEnrolled).toBe(true);
    expect((await dispatch(wake())).status).toBe(403);
  } finally {
    rpc.mockRestore();
  }
});

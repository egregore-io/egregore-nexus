import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { makeDispatch } from "../../routes/api/v1/$";
import type { CommandIntentSender } from "../api/http";
import {
  isDirectLoopbackRequest,
  resolveGatewayCaller,
  runWithSocketLocality,
} from "../auth/requestIdentity";
import { registerHuman } from "../identity/human";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { migrateGatewayStore } from "../store/migrations";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Base64Url,
  sha256Buffer,
  verifyWebAuthnAssertion,
} from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import {
  listAccessAudit,
  readRemoteAccessPolicy,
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
      ...overrides,
    });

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
    dispatch: makeDispatcher(),
    makeDispatcher,
  };
}

async function pairEd25519Device(
  env: Awaited<ReturnType<typeof createTestEnv>>,
  label = "Earl Phone",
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
  };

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
        deviceKind: "phone",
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
        body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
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

describe("T-956 owner devices pairing, crypto auth, anti-escalation, and persistence", () => {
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
          deviceKind: "phone",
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
          label: "Earl Phone",
          deviceKind: "phone",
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
          deviceKind: "phone",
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

    // 6. Correct confirmationCode approves device with STRICTLY ["read"] default scope.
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
    expect(approved.grants).toEqual(["read"]);
    expect(approved.device.scopes).toEqual(["read"]);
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
          deviceKind: "phone",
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
        body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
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
      { name: "earl-remote", password: "test-password-123" },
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
});

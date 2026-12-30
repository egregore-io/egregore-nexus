// @vitest-environment node
// T-1108 Part B r3 H1 (Owner, 12-09): "Sign-up before pairing should be enforced in the Gateway.
// How can we know if it's his device?" With no owner, no device can be approved or paired. The
// phone-QR first passkey is the owner sign-up itself, so approving an enrollment as role "owner"
// stays allowed.
import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { initSchema } from "@server/conversation/store";
import { loadOrCreateNodeSigningIdentity } from "@server/peer/nodeIdentity";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { REQUIRE_SIGNUP_BEFORE_PAIRING } from "../../shared/devicePolicy";
import { makeDispatch } from "../../routes/api/v1/$";
import { canonicalEnrollmentProofPayload, sha256Buffer } from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import {
  approveDeviceEnrollment,
  claimDeviceEnrollment,
  DeviceStoreError,
  issueDeviceEnrollment,
  listOwnerDevices,
  updateRemoteAccessPolicy,
} from "./store";

const OP = "nx_op_t1108_h1";
const dirs: string[] = [];
const dbs: Client[] = [];

afterEach(async () => {
  for (const db of dbs.splice(0)) db.close();
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

async function setup() {
  const dir = await mkdtemp(join(tmpdir(), "nexus-t1108-h1-"));
  dirs.push(dir);
  const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
  dbs.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await initSchema(db);
  const signing = loadOrCreateNodeSigningIdentity({ nexusHome: dir, readMachineId: () => `t1108-h1-${dir}` });
  await updateRemoteAccessPolicy(db, { enabled: true, carrierMode: "direct", actorId: "op", now: Date.now() });
  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    nodeSigningIdentity: () => signing,
    deviceSessionHub: new DeviceSessionHub(),
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (token: string) => token === OP,
  } as Parameters<typeof makeDispatch>[0]);
  return { db, signing, dispatch };
}

type Setup = Awaited<ReturnType<typeof setup>>;

/** A device (Ed25519, e.g. a CLI or laptop key) that has claimed a pairing code. */
async function claimedDevice({ db, signing }: Setup) {
  const issued = await issueDeviceEnrollment(db, { now: Date.now() });
  const pair = generateKeyPairSync("ed25519");
  const spkiB64 = (pair.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  const proof = canonicalEnrollmentProofPayload({
    nodeId: signing.nodeId,
    enrollmentCode: issued.pairingCode,
    publicKeyFingerprint: fingerprint,
  });
  await claimDeviceEnrollment(db, {
    pairingCode: issued.pairingCode,
    label: "Laptop",
    deviceKind: "desktop",
    authKind: "ed25519",
    publicKeySpkiB64: spkiB64,
    nodeId: signing.nodeId,
    proofSignatureB64: cryptoSign(null, proof, pair.privateKey).toString("base64url"),
    allowedOrigins: ["https://127.0.0.1"],
    now: Date.now(),
  });
  return issued;
}

/** A phone passkey (WebAuthn ES256) that has claimed the QR pairing code. */
async function claimedPhonePasskey({ db, signing }: Setup) {
  const issued = await issueDeviceEnrollment(db, { now: Date.now() });
  const key = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiB64 = (key.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  const proof = canonicalEnrollmentProofPayload({
    nodeId: signing.nodeId,
    enrollmentCode: issued.pairingCode,
    publicKeyFingerprint: fingerprint,
  });
  const authData = Buffer.alloc(37);
  sha256Buffer("127.0.0.1").copy(authData, 0);
  authData[32] = 0x05;
  authData.writeUInt32BE(1, 33);
  const clientDataJSON = Buffer.from(
    JSON.stringify({
      type: "webauthn.create",
      challenge: sha256Buffer(proof).toString("base64url"),
      origin: "https://127.0.0.1",
      crossOrigin: false,
    }),
    "utf8",
  );
  const signature = cryptoSign("sha256", Buffer.concat([authData, sha256Buffer(clientDataJSON)]), key.privateKey);
  await claimDeviceEnrollment(db, {
    pairingCode: issued.pairingCode,
    label: "Phone",
    deviceKind: "browser",
    authKind: "webauthn_es256",
    publicKeySpkiB64: spkiB64,
    credentialId: `cred_${issued.enrollmentId}`,
    nodeId: signing.nodeId,
    proofAssertion: {
      authenticatorDataB64: authData.toString("base64url"),
      clientDataJSONB64: clientDataJSON.toString("base64url"),
      signatureB64: signature.toString("base64url"),
      type: "webauthn.create",
    },
    allowedOrigins: ["https://127.0.0.1"],
    now: Date.now(),
  });
  return issued;
}

function approve(s: Setup, enrollmentId: string, body: Record<string, unknown>) {
  return s.dispatch(
    new Request(`http://127.0.0.1/api/v1/devices/enrollments/${enrollmentId}/approve`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-nexus-operator-token": OP },
      body: JSON.stringify(body),
    }),
  );
}

describe("H1: sign-up before pairing is enforced in the Gateway", () => {
  it("is the policy the Gateway advertises", async () => {
    expect(REQUIRE_SIGNUP_BEFORE_PAIRING).toBe(true);
    const s = await setup();
    const res = await s.dispatch(
      new Request("http://127.0.0.1/api/v1/device-auth/info", { headers: { "x-nexus-operator-token": OP } }),
    );
    expect(((await res.json()) as { requireSignupBeforePairing?: boolean }).requireSignupBeforePairing).toBe(true);
  });

  it("refuses to pair a device while no owner has signed up, over HTTP and in the store", async () => {
    const s = await setup();
    const device = await claimedDevice(s);

    const res = await approve(s, device.enrollmentId, { confirmationCode: device.confirmationCode });
    expect(res.status).toBe(409);
    expect(JSON.stringify(await res.json())).toContain("owner_signup_required");

    const explicitDevice = await approve(s, device.enrollmentId, {
      confirmationCode: device.confirmationCode,
      role: "device",
    });
    expect(explicitDevice.status).toBe(409);

    // Every caller of the store is held to the rule, not only this route.
    const refused = await approveDeviceEnrollment(s.db, {
      enrollmentId: device.enrollmentId,
      confirmationCode: device.confirmationCode,
      keyEpoch: s.signing.keyEpoch,
    }).catch((error: unknown) => error);
    expect(refused).toBeInstanceOf(DeviceStoreError);
    expect((refused as DeviceStoreError).code).toBe("owner_signup_required");
    expect((refused as DeviceStoreError).status).toBe(409);

    expect(await listOwnerDevices(s.db)).toEqual([]);
  });

  it("keeps the phone-QR owner sign-up open, then pairs devices once the owner exists", async () => {
    const s = await setup();
    // The QR pairing code itself is issued before any owner exists: that is how the first passkey is made.
    const created = await s.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": OP },
        body: JSON.stringify({}),
      }),
    );
    expect(created.status).toBe(201);

    const phone = await claimedPhonePasskey(s);
    const owner = await approve(s, phone.enrollmentId, {
      confirmationCode: phone.confirmationCode,
      role: "owner",
      ownerName: "Owner",
    });
    expect(owner.status).toBe(200);

    const device = await claimedDevice(s);
    const paired = await approve(s, device.enrollmentId, { confirmationCode: device.confirmationCode });
    expect(paired.status).toBe(200);
    const roles = (await listOwnerDevices(s.db)).map((d) => d.role).sort();
    expect(roles).toEqual(["device", "owner"]);
  });

  it("refuses device pairing again after every owner passkey is revoked", async () => {
    const s = await setup();
    const phone = await claimedPhonePasskey(s);
    expect((await approve(s, phone.enrollmentId, { confirmationCode: phone.confirmationCode, role: "owner" })).status).toBe(200);
    const revoked = await s.dispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/revoke", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": OP },
        body: JSON.stringify({ scope: "local" }),
      }),
    );
    expect(revoked.status).toBe(200);
    const device = await claimedDevice(s);
    const res = await approve(s, device.enrollmentId, { confirmationCode: device.confirmationCode });
    expect(res.status).toBe(409);
  });
});

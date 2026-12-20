// @vitest-environment node
import { createHash, generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { signUpOwnerPasskey } from "../../app/deviceAuth";
import { initSchema } from "@server/conversation/store";
import { loadOrCreateNodeSigningIdentity } from "@server/peer/nodeIdentity";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import { makeDispatch } from "../../routes/api/v1/$";
import { sha256Buffer } from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import { listOwnerDevices, updateRemoteAccessPolicy } from "./store";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

async function makeTestGateway() {
  const dir = await mkdtemp(join(tmpdir(), "nexus-t1230-"));
  tempDirs.push(dir);
  const dbPath = join(dir, "gateway.db");
  const db: Client = createClient({ url: pathToFileURL(dbPath).href });
  cleanups.push(() => {
    db.close();
  });
  await initSchema(db);
  await migrateGatewayStore(db);
  await applyDomain2DurableTestSchema(db);
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: dir,
    readMachineId: () => `t1230-${dir}`,
  });
  const hub = new DeviceSessionHub();
  const nowMs = 1_750_000_000_000;
  const opToken = "nx_op_t1230_test";

  await updateRemoteAccessPolicy(db, {
    enabled: true,
    carrierMode: "direct",
    publicUrl: "http://localhost:4100",
    actorId: "local-operator",
    now: nowMs,
  });

  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    now: () => nowMs,
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    allowedWebAuthnOrigins: () => ["http://localhost:4100"],
    verifyLocalOperatorToken: async (tok: string) => tok === opToken,
  } as Parameters<typeof makeDispatch>[0]);

  return { db, signing, opToken, dispatch };
}

function installSpecFaithfulWebAuthn(origin: string) {
  const key = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiDer = key.publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const rawId = randomBytes(16);
  let signCount = 0;

  const storage = new Map<string, string>();
  const origWindow = (globalThis as Record<string, unknown>).window;
  const origNavigator = (globalThis as Record<string, unknown>).navigator;
  const origPublicKeyCredential = (globalThis as Record<string, unknown>).PublicKeyCredential;

  class FakePublicKeyCredential {}
  const fakeWindow = {
    location: new URL(`${origin}/login`),
    isSecureContext: true,
    localStorage: {
      getItem: (k: string) => storage.get(k) ?? null,
      setItem: (k: string, v: string) => void storage.set(k, v),
      removeItem: (k: string) => void storage.delete(k),
    },
  };
  const fakeNavigator = {
    userAgent: "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/135.0.0.0",
    credentials: {
      create: async (opts: { publicKey: { rp: { id: string } } }) => {
        if (!opts?.publicKey?.rp?.id) throw new Error("missing rp.id");
        return {
          id: rawId.toString("base64url"),
          rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
          type: "public-key",
          response: {
            getPublicKey: () =>
              spkiDer.buffer.slice(spkiDer.byteOffset, spkiDer.byteOffset + spkiDer.byteLength),
          },
        };
      },
      get: async (opts: { publicKey: { challenge: ArrayBuffer; rpId: string } }) => {
        signCount += 1;
        const challengeB64 = Buffer.from(new Uint8Array(opts.publicKey.challenge)).toString(
          "base64url",
        );
        const rpId = opts.publicKey.rpId;
        const authData = Buffer.alloc(37);
        createHash("sha256").update(rpId, "utf8").digest().copy(authData, 0);
        authData[32] = 0x05; // UP | UV
        authData.writeUInt32BE(signCount, 33);
        // Spec-faithful WebAuthn navigator.credentials.get ALWAYS sets type="webauthn.get".
        const clientDataJSON = Buffer.from(
          JSON.stringify({
            type: "webauthn.get",
            challenge: challengeB64,
            origin,
            crossOrigin: false,
          }),
          "utf8",
        );
        const clientDataHash = sha256Buffer(clientDataJSON);
        const sig = cryptoSign("sha256", Buffer.concat([authData, clientDataHash]), key.privateKey);
        return {
          id: rawId.toString("base64url"),
          rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
          type: "public-key",
          response: {
            authenticatorData: authData.buffer.slice(
              authData.byteOffset,
              authData.byteOffset + authData.byteLength,
            ),
            clientDataJSON: clientDataJSON.buffer.slice(
              clientDataJSON.byteOffset,
              clientDataJSON.byteOffset + clientDataJSON.byteLength,
            ),
            signature: sig.buffer.slice(sig.byteOffset, sig.byteOffset + sig.byteLength),
          },
        };
      },
    },
  };

  Object.defineProperty(globalThis, "window", { value: fakeWindow, configurable: true });
  Object.defineProperty(globalThis, "navigator", { value: fakeNavigator, configurable: true });
  Object.defineProperty(globalThis, "PublicKeyCredential", {
    value: FakePublicKeyCredential,
    configurable: true,
  });

  cleanups.push(() => {
    if (origWindow === undefined) delete (globalThis as Record<string, unknown>).window;
    else Object.defineProperty(globalThis, "window", { value: origWindow, configurable: true });
    if (origNavigator === undefined) delete (globalThis as Record<string, unknown>).navigator;
    else Object.defineProperty(globalThis, "navigator", { value: origNavigator, configurable: true });
    if (origPublicKeyCredential === undefined)
      delete (globalThis as Record<string, unknown>).PublicKeyCredential;
    else
      Object.defineProperty(globalThis, "PublicKeyCredential", {
        value: origPublicKeyCredential,
        configurable: true,
      });
  });

  return { key, spkiDer, rawId };
}

describe("desktop owner sign-up ('Claim this workspace') with real browser WebAuthn proof", () => {
  it("succeeds end-to-end when navigator.credentials.get produces clientDataJSON.type=webauthn.get", async () => {
    const { db, opToken, dispatch } = await makeTestGateway();
    const origin = "http://localhost:4100";
    installSpecFaithfulWebAuthn(origin);

    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = typeof input === "string" ? input : input.toString();
      const headers = new Headers(init?.headers);
      headers.set("x-nexus-operator-token", opToken);
      headers.set("origin", origin);
      return await dispatch(
        new Request(`${origin}${path}`, {
          method: init?.method ?? "GET",
          headers,
          body: init?.body,
        }),
      );
    }) as unknown as Parameters<typeof signUpOwnerPasskey>[0]["fetchImpl"];

    const result = await signUpOwnerPasskey({
      ownerName: "Owner",
      label: "Desktop Browser",
      rpId: "localhost",
      fetchImpl,
    });

    expect(result.role).toBe("owner");
    expect(result.ownerName).toBe("Owner");
    expect(result.deviceId).toMatch(/^dev_/);
    const devices = await listOwnerDevices(db);
    expect(devices).toHaveLength(1);
    expect(devices[0]).toMatchObject({
      deviceId: result.deviceId,
      role: "owner",
      ownerName: "Owner",
      status: "active",
    });
  });

  it("still rejects mismatched proofAssertion.type vs clientDataJSON.type and wrong origin", async () => {
    const { opToken, dispatch } = await makeTestGateway();
    const origin = "http://localhost:4100";
    const key = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
    const spkiB64 = (key.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString(
      "base64",
    );

    const chgRes = await dispatch(
      new Request(`${origin}/api/v1/devices/owner/challenge`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({ ownerName: "Owner" }),
      }),
    );
    expect(chgRes.status).toBe(200);
    const chg = (await chgRes.json()) as { challengeId: string; challengeB64: string };

    const makeProof = (clientType: string, proofOrigin: string) => {
      const authData = Buffer.alloc(37);
      sha256Buffer("localhost").copy(authData, 0);
      authData[32] = 0x05;
      authData.writeUInt32BE(1, 33);
      const clientDataJSON = Buffer.from(
        JSON.stringify({
          type: clientType,
          challenge: chg.challengeB64,
          origin: proofOrigin,
          crossOrigin: false,
        }),
        "utf8",
      );
      const sig = cryptoSign(
        "sha256",
        Buffer.concat([authData, sha256Buffer(clientDataJSON)]),
        key.privateKey,
      );
      return {
        authenticatorDataB64: authData.toString("base64url"),
        clientDataJSONB64: clientDataJSON.toString("base64url"),
        signatureB64: sig.toString("base64url"),
      };
    };

    // Declaring webauthn.create while clientDataJSON is webauthn.get must still fail closed.
    const mismatchRes = await dispatch(
      new Request(`${origin}/api/v1/devices/owner/register`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
          origin,
        },
        body: JSON.stringify({
          challengeId: chg.challengeId,
          ownerName: "Owner",
          label: "Mismatch",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: spkiB64,
          credentialId: "cred_mismatch",
          proofAssertion: { ...makeProof("webauthn.get", origin), type: "webauthn.create" },
        }),
      }),
    );
    expect(mismatchRes.status).toBe(401);
    const mismatchBody = (await mismatchRes.json()) as {
      error?: { code?: string; message?: string };
    };
    expect(mismatchBody.error?.code).toBe("invalid_proof_of_possession");
    expect(mismatchBody.error?.message).toContain("invalid_client_data_type");

    // Wrong origin must still fail closed.
    const badOriginRes = await dispatch(
      new Request(`${origin}/api/v1/devices/owner/register`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
          origin,
        },
        body: JSON.stringify({
          challengeId: chg.challengeId,
          ownerName: "Owner",
          label: "Bad Origin",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: spkiB64,
          credentialId: "cred_bad_origin",
          proofAssertion: {
            ...makeProof("webauthn.get", "https://evil.example"),
            type: "webauthn.get",
          },
        }),
      }),
    );
    expect(badOriginRes.status).toBe(401);
    const badOriginBody = (await badOriginRes.json()) as {
      error?: { code?: string; message?: string };
    };
    expect(badOriginBody.error?.code).toBe("invalid_proof_of_possession");
    expect(badOriginBody.error?.message).toContain("origin_not_allowed");
  });
});

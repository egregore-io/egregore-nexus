// @vitest-environment node
import { spawnSync } from "node:child_process";
import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { makeDispatch } from "../../routes/api/v1/$";
import { runWithSocketLocality } from "../auth/requestIdentity";
import { classifyTunnelHttpRoute } from "../remote/tunnelProtocol";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { canonicalEnrollmentProofPayload, sha256Buffer } from "./crypto";
import { resolveAllowedWebAuthnOrigins } from "./routes";
import { DeviceSessionHub } from "./sessionHub";
import {
  type RemoteAccessPolicyState,
  updateRemoteAccessPolicy,
} from "./store";

const TEST_DEFAULT_POLICY: RemoteAccessPolicyState = {
  enabled: false,
  carrierMode: "none",
  publicUrl: null,
  relayUrl: null,
  relayConsentAt: null,
  relayConsentHost: null,
  chosenAt: null,
  policyRevision: 0,
  updatedAt: 0,
};

const tempDirs: string[] = [];
const openDbs: Client[] = [];
const originalNexusHome = process.env.NEXUS_HOME;

afterEach(async () => {
  if (originalNexusHome === undefined) {
    delete process.env.NEXUS_HOME;
  } else {
    process.env.NEXUS_HOME = originalNexusHome;
  }
  while (openDbs.length > 0) {
    openDbs.pop()!.close();
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function getExitedChildPid(): number {
  const child = spawnSync(process.execPath, ["-e", ""], { stdio: "ignore" });
  if (!child.pid || child.pid <= 0) {
    throw new Error("failed to obtain exited child pid");
  }
  return child.pid;
}

function makeWebAuthnKey(credentialId = "cred_t1231_standalone") {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiDer = publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const spkiB64 = spkiDer.toString("base64");
  const fingerprint = sha256Buffer(spkiDer).toString("hex");
  return {
    credentialId,
    spkiB64,
    fingerprint,
    buildAssertion(params: {
      challengeB64: string;
      origin: string;
      rpId: string;
      type: "webauthn.create" | "webauthn.get";
      signCount?: number;
    }) {
      const authData = Buffer.alloc(37);
      sha256Buffer(params.rpId).copy(authData, 0);
      authData[32] = 0x05; // UP | UV
      authData.writeUInt32BE(params.signCount ?? 1, 33);
      const clientDataJSON = Buffer.from(
        JSON.stringify({
          type: params.type,
          challenge: params.challengeB64,
          origin: params.origin,
          crossOrigin: false,
        }),
        "utf8",
      );
      const signed = Buffer.concat([authData, sha256Buffer(clientDataJSON)]);
      const signature = cryptoSign("sha256", signed, privateKey);
      return {
        authenticatorDataB64: authData.toString("base64url"),
        clientDataJSONB64: clientDataJSON.toString("base64url"),
        signatureB64: signature.toString("base64url"),
        type: params.type,
      };
    },
  };
}

async function writeDiscoveryFile(
  nexusHome: string,
  record: Record<string, unknown>,
  mode = 0o600,
): Promise<string> {
  const discoveryPath = join(nexusHome, "webconsole.json");
  await writeFile(discoveryPath, `${JSON.stringify(record)}\n`, { mode });
  await chmod(discoveryPath, mode);
  return discoveryPath;
}

async function createStandaloneConsoleEnv(options?: {
  remoteAccessEnabled?: boolean;
  relayUrl?: string | null;
  publicUrl?: string | null;
}) {
  const folder = await mkdtemp(join(tmpdir(), "nexus-t1231-webconsole-"));
  tempDirs.push(folder);
  const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
  openDbs.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);

  let clock = 1_700_000_000_000;
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: folder,
    readMachineId: () => `t1231-machine-${folder}`,
    now: () => clock,
  });
  await updateRemoteAccessPolicy(db, {
    enabled: options?.remoteAccessEnabled ?? true,
    carrierMode: "relay",
    publicUrl: options?.publicUrl ?? null,
    relayUrl: options?.relayUrl === undefined ? "https://egregorelabs.io" : options.relayUrl,
    relayConsentAccepted: true,
    actorId: "local-operator",
    now: clock,
  });

  const hub = new DeviceSessionHub();
  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    now: () => clock,
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (tok) => tok === "nx_op_t1231_test",
    commandIngress: {
      nexusHome: folder,
    },
  });

  return {
    folder,
    db,
    signing,
    dispatch,
    advanceClock: (ms: number) => {
      clock += ms;
    },
  };
}

it("exchanges a fresh owner proof once on the issuing relay with S256 and a 60s deadline", async () => {
  const rpId = "node.egregorelabs.io";
  const env = await createStandaloneConsoleEnv({ relayUrl: "https://" + rpId });
  const origin = "https://" + env.signing.nodeId + "." + rpId;
  const owner = makeWebAuthnKey("owner_phone");
  const dir = join(env.folder, "android-app-links.d");
  await mkdir(dir, { mode: 0o700 });
  await writeFile(join(dir, "lens.json"), JSON.stringify({
    packageName: "io.egregorelabs.lens.phone", sha256CertFingerprint: Array(32).fill("AA").join(":"),
  }), { mode: 0o600 });
  async function post(path: string, body: object, local = false, site = origin) {
    const req = new Request((local ? "http://127.0.0.1:4100" : site) + "/api/v1/" + path, {
      method: "POST", body: JSON.stringify(body),
      headers: { origin: site, "content-type": "application/json",
        ...(local ? { "x-nexus-operator-token": "nx_op_t1231_test" } : {}) },
    });
    return local ? env.dispatch(req) : runWithSocketLocality({
      forwarded: true, remoteAddress: "tunnel:test", tunnelPublicOrigin: site,
    }, () => env.dispatch(req));
  }
  const ch = await (await post("devices/owner/challenge", { ownerName: "Owner" }, true)).json();
  const enrolled = await post("devices/owner/register", {
    challengeId: ch.challengeId, ownerName: "Owner", deviceKind: "browser",
    authKind: "webauthn_es256", publicKeySpkiB64: owner.spkiB64, credentialId: owner.credentialId,
    proofAssertion: owner.buildAssertion({ challengeB64: ch.challengeB64, origin, rpId, type: "webauthn.create" }),
  }, true);
  expect(enrolled.status).toBe(201);
  const codeVerifier = "a".repeat(43);
  const state = "b".repeat(43);
  const android = { state, codeChallenge: sha256Buffer(codeVerifier).toString("base64url") };
  async function grant() {
    const start = await post("device-auth/challenge", { role: "owner", android });
    expect(start.status).toBe(200);
    const c = await start.json();
    const payload = {
      credentialId: owner.credentialId, challengeId: c.challengeId, keyEpoch: c.keyEpoch, android,
      assertion: owner.buildAssertion({ challengeB64: c.challengeB64, origin, rpId, type: "webauthn.get" }),
    };
    expect((await post("device-auth/verify", { ...payload, android: undefined })).status).toBe(403);
    expect((await post("device-auth/verify", { ...payload, android: { ...android, state: "x".repeat(43) } })).status).toBe(403);
    const proof = await post("device-auth/verify", payload);
    expect(proof.status).toBe(200);
    expect(proof.headers.has("set-cookie")).toBe(false);
    const response = await proof.json();
    expect(response).toEqual({ code: expect.stringMatching(/^[\w-]{43}$/), state });
    return { ...response, codeVerifier };
  }
  const path = "device-auth/android/exchange";
  const first = await grant();
  expect(classifyTunnelHttpRoute("POST", "/api/v1/" + path)).toBe("public");
  expect((await post(path, first, false, "https://other." + rpId)).status).toBe(403);
  expect((await post(path, { ...first, codeVerifier: "c".repeat(43) })).status).toBe(401);
  expect((await post(path, { ...first, state: "d".repeat(43) })).status).toBe(401);
  const pair = await Promise.all([post(path, first), post(path, first)]);
  expect(pair.map(r => r.status).sort()).toEqual([204, 401]);
  expect(pair.find(r => r.ok)?.headers.get("set-cookie")).toMatch(/^nexus_device_session=nx_dev_[\w-]{43}; HttpOnly; SameSite=Lax; Path=\/; Max-Age=2592000; Secure$/);
  const second = await grant();
  env.advanceClock(60_000);
  expect((await post(path, second)).status).toBe(401);
  const third = await grant();
  await rm(join(dir, "lens.json"));
  expect((await post(path, third)).status).toBe(403);
});

describe("standalone webconsole passkey origins, rpId, and fail-closed discovery", () => {
  it("allows owner passkey registration, discoverable sign-in, and device enrollment from the live standalone webconsole without setting publicUrl", async () => {
    const env = await createStandaloneConsoleEnv({
      remoteAccessEnabled: true,
      publicUrl: null,
      relayUrl: "https://egregorelabs.io",
    });
    await writeDiscoveryFile(env.folder, {
      pid: process.pid,
      host: "127.0.0.1",
      port: 4200,
      url: "http://127.0.0.1:4200",
      gatewayUrl: "http://127.0.0.1:4100",
      startedAtMs: Date.now(),
      executable: "/usr/bin/node",
    });

    const ownerKey = makeWebAuthnKey("cred_t1231_owner");
    const consoleOrigin = "http://localhost:4200";

    // 0. GET /api/v1/device-auth/info from standalone console returns rpId="localhost",
    //    while a forwarded remote request keeps the shared relay domain "egregorelabs.io".
    const localInfoRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/info", {
        method: "GET",
        headers: { referer: `${consoleOrigin}/login` },
      }),
    );
    expect(localInfoRes.status).toBe(200);
    expect(((await localInfoRes.json()) as { webAuthnRpId?: string | null }).webAuthnRpId).toBe(
      "localhost",
    );

    const remoteInfoRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/info", {
        method: "GET",
        headers: {
          referer: `${consoleOrigin}/login`,
          "x-forwarded-for": "203.0.113.7",
        },
      }),
    );
    expect(remoteInfoRes.status).toBe(200);
    expect(((await remoteInfoRes.json()) as { webAuthnRpId?: string | null }).webAuthnRpId).toBe(
      "egregorelabs.io",
    );

    // 1. Owner passkey sign-up proxied from standalone console (http://localhost:4200 -> http://127.0.0.1:4100)
    const ownerChgRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/devices/owner/challenge", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin: consoleOrigin,
          "x-nexus-operator-token": "nx_op_t1231_test",
        },
        body: JSON.stringify({ ownerName: "Owner" }),
      }),
    );
    expect(ownerChgRes.status).toBe(200);
    const ownerChg = (await ownerChgRes.json()) as {
      challengeId: string;
      challengeB64: string;
      rpId?: string | null;
    };
    expect(ownerChg.rpId).toBe("localhost");

    const regRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/devices/owner/register", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin: consoleOrigin,
          "x-nexus-operator-token": "nx_op_t1231_test",
        },
        body: JSON.stringify({
          challengeId: ownerChg.challengeId,
          ownerName: "Owner",
          label: "Desktop Chromium",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: ownerKey.spkiB64,
          credentialId: ownerKey.credentialId,
          proofAssertion: ownerKey.buildAssertion({
            challengeB64: ownerChg.challengeB64,
            origin: consoleOrigin,
            rpId: ownerChg.rpId!,
            type: "webauthn.create",
            signCount: 1,
          }),
        }),
      }),
    );
    expect(regRes.status).toBe(201);

    // 2. Discoverable owner sign-in from the standalone console origin (no publicUrl configured)
    const loginChgRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/challenge", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin: consoleOrigin,
        },
        body: JSON.stringify({ role: "owner" }),
      }),
    );
    expect(loginChgRes.status).toBe(200);
    const loginChg = (await loginChgRes.json()) as {
      challengeId: string;
      challengeB64: string;
      keyEpoch: number;
      webAuthnRpId?: string | null;
    };
    expect(loginChg.webAuthnRpId).toBe("localhost");

    const verifyRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/verify", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin: consoleOrigin,
        },
        body: JSON.stringify({
          credentialId: ownerKey.credentialId,
          challengeId: loginChg.challengeId,
          keyEpoch: loginChg.keyEpoch,
          assertion: ownerKey.buildAssertion({
            challengeB64: loginChg.challengeB64,
            origin: consoleOrigin,
            rpId: loginChg.webAuthnRpId!,
            type: "webauthn.get",
            signCount: 2,
          }),
        }),
      }),
    );
    expect(verifyRes.status).toBe(200);
    const verified = (await verifyRes.json()) as { role: string };
    expect(verified.role).toBe("owner");

    // 3. Device enrollment claim from the standalone console origin
    const enrollRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/devices/enrollments", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_t1231_test",
        },
        body: JSON.stringify({}),
      }),
    );
    expect(enrollRes.status).toBe(201);
    const enroll = (await enrollRes.json()) as { pairingCode: string };

    const devKey = makeWebAuthnKey("cred_t1231_device");
    const proofChallengeB64 = sha256Buffer(
      canonicalEnrollmentProofPayload({
        nodeId: env.signing.nodeId,
        enrollmentCode: enroll.pairingCode,
        publicKeyFingerprint: devKey.fingerprint,
      }),
    ).toString("base64url");
    const claimRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin: consoleOrigin,
        },
        body: JSON.stringify({
          pairingCode: enroll.pairingCode,
          label: "Browser Tab",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: devKey.spkiB64,
          credentialId: devKey.credentialId,
          proofAssertion: devKey.buildAssertion({
            challengeB64: proofChallengeB64,
            origin: consoleOrigin,
            rpId: "localhost",
            type: "webauthn.get",
            signCount: 1,
          }),
        }),
      }),
    );
    expect(claimRes.status).toBe(202);
  });

  it("rejects unrelated loopback ports and forwarded proxy requests even when webconsole.json is live", async () => {
    const env = await createStandaloneConsoleEnv({
      remoteAccessEnabled: true,
      publicUrl: null,
      relayUrl: "https://egregorelabs.io",
    });
    await writeDiscoveryFile(env.folder, {
      pid: process.pid,
      host: "127.0.0.1",
      port: 4200,
      url: "http://127.0.0.1:4200",
      gatewayUrl: "http://127.0.0.1:4100",
    });

    const ownerKey = makeWebAuthnKey("cred_t1231_unrelated_port");
    const chgRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/devices/owner/challenge", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_t1231_test",
        },
        body: JSON.stringify({ ownerName: "Owner" }),
      }),
    );
    const chg = (await chgRes.json()) as { challengeId: string; challengeB64: string };

    // Unrelated local port 9999 must be rejected
    const wrongPortRes = await env.dispatch(
      new Request("http://127.0.0.1:4100/api/v1/devices/owner/register", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_t1231_test",
        },
        body: JSON.stringify({
          challengeId: chg.challengeId,
          ownerName: "Owner",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: ownerKey.spkiB64,
          credentialId: ownerKey.credentialId,
          proofAssertion: ownerKey.buildAssertion({
            challengeB64: chg.challengeB64,
            origin: "http://localhost:9999",
            rpId: "localhost",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(wrongPortRes.status).toBe(401);

    // Forwarded proxy headers must NEVER receive standalone webconsole origins
    process.env.NEXUS_HOME = env.folder;
    const policy: RemoteAccessPolicyState = {
      ...TEST_DEFAULT_POLICY,
      enabled: true,
      carrierMode: "relay",
      relayUrl: "https://egregorelabs.io",
      publicUrl: null,
    };
    const forwardedOrigins = resolveAllowedWebAuthnOrigins(
      new Request("http://127.0.0.1:4100/api/v1/device-auth/verify", {
        headers: { "x-forwarded-for": "203.0.113.7" },
      }),
      policy,
      {},
    );
    expect(forwardedOrigins).not.toContain("http://localhost:4200");
    expect(forwardedOrigins).not.toContain("http://127.0.0.1:4200");
  });

  it("fails closed on dead PID, mismatched gatewayUrl port, non-loopback url, symlink, and world-writable webconsole.json", async () => {
    const policy: RemoteAccessPolicyState = {
      ...TEST_DEFAULT_POLICY,
      enabled: false,
      publicUrl: null,
    };
    const directReq = () => new Request("http://127.0.0.1:4100/api/v1/devices/owner/register");

    // 1. Live matching discovery succeeds and includes both 127.0.0.1:4200 and localhost:4200
    const liveDir = await mkdtemp(join(tmpdir(), "nexus-t1231-live-"));
    tempDirs.push(liveDir);
    await writeDiscoveryFile(liveDir, {
      pid: process.pid,
      host: "127.0.0.1",
      port: 4200,
      url: "http://127.0.0.1:4200",
      gatewayUrl: "http://127.0.0.1:4100",
    });
    process.env.NEXUS_HOME = liveDir;
    const liveOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
    expect(liveOrigins).toContain("http://127.0.0.1:4200");
    expect(liveOrigins).toContain("http://localhost:4200");

    // 2. Dead PID is rejected
    const deadDir = await mkdtemp(join(tmpdir(), "nexus-t1231-dead-"));
    tempDirs.push(deadDir);
    await writeDiscoveryFile(deadDir, {
      pid: getExitedChildPid(),
      host: "127.0.0.1",
      port: 4200,
      url: "http://127.0.0.1:4200",
      gatewayUrl: "http://127.0.0.1:4100",
    });
    process.env.NEXUS_HOME = deadDir;
    const deadOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
    expect(deadOrigins).not.toContain("http://127.0.0.1:4200");
    expect(deadOrigins).not.toContain("http://localhost:4200");

    // 3. Mismatched gatewayUrl port (4199 vs request port 4100) is rejected
    const wrongGwDir = await mkdtemp(join(tmpdir(), "nexus-t1231-wrong-gw-"));
    tempDirs.push(wrongGwDir);
    await writeDiscoveryFile(wrongGwDir, {
      pid: process.pid,
      host: "127.0.0.1",
      port: 4200,
      url: "http://127.0.0.1:4200",
      gatewayUrl: "http://127.0.0.1:4199",
    });
    process.env.NEXUS_HOME = wrongGwDir;
    const wrongGwOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
    expect(wrongGwOrigins).not.toContain("http://127.0.0.1:4200");
    expect(wrongGwOrigins).not.toContain("http://localhost:4200");

    // 4. Non-loopback console URL (0.0.0.0 or remote host) is rejected
    const nonLoopbackDir = await mkdtemp(join(tmpdir(), "nexus-t1231-non-loopback-"));
    tempDirs.push(nonLoopbackDir);
    await writeDiscoveryFile(nonLoopbackDir, {
      pid: process.pid,
      host: "0.0.0.0",
      port: 4200,
      url: "http://0.0.0.0:4200",
      gatewayUrl: "http://127.0.0.1:4100",
    });
    process.env.NEXUS_HOME = nonLoopbackDir;
    const nonLoopbackOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
    expect(nonLoopbackOrigins).not.toContain("http://0.0.0.0:4200");
    expect(nonLoopbackOrigins).not.toContain("http://localhost:4200");

    // 5. Symlinked webconsole.json is rejected
    const symlinkDir = await mkdtemp(join(tmpdir(), "nexus-t1231-symlink-"));
    tempDirs.push(symlinkDir);
    await symlink(join(liveDir, "webconsole.json"), join(symlinkDir, "webconsole.json"));
    process.env.NEXUS_HOME = symlinkDir;
    const symlinkOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
    expect(symlinkOrigins).not.toContain("http://127.0.0.1:4200");
    expect(symlinkOrigins).not.toContain("http://localhost:4200");

    // 6. Group/world-writable webconsole.json is rejected on POSIX
    if (typeof process.getuid === "function") {
      const writableDir = await mkdtemp(join(tmpdir(), "nexus-t1231-writable-"));
      tempDirs.push(writableDir);
      await writeDiscoveryFile(
        writableDir,
        {
          pid: process.pid,
          host: "127.0.0.1",
          port: 4200,
          url: "http://127.0.0.1:4200",
          gatewayUrl: "http://127.0.0.1:4100",
        },
        0o666,
      );
      process.env.NEXUS_HOME = writableDir;
      const writableOrigins = resolveAllowedWebAuthnOrigins(directReq(), policy, {});
      expect(writableOrigins).not.toContain("http://127.0.0.1:4200");
      expect(writableOrigins).not.toContain("http://localhost:4200");
    }
  });
});

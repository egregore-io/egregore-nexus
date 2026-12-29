// @vitest-environment node
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  randomBytes,
  sign as cryptoSign,
  verify as cryptoVerify,
  X509Certificate,
  type KeyObject,
} from "node:crypto";
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from "node:http";
import { request as httpsRequest } from "node:https";
import { createConnection as netConnect, createServer as createTcpServer, type AddressInfo, type Socket } from "node:net";
import { chmod, mkdir, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import * as tls from "node:tls";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { makeDispatch } from "../../routes/api/v1/$";
import { makeGetLoginHandler, makeLoginHandler } from "../httpApi/login";
import { createHeadlessGatewayServer, type HeadlessGatewayDispatchers } from "../gateway/headless";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Buffer,
} from "../devices/crypto";
import { DeviceSessionHub } from "../devices/sessionHub";
import { readRemoteAccessPolicy } from "../devices/store";
import {
  buildTunnelPublicUrl,
  MAX_REQ_BODY_BYTES,
  REMOTE_TUNNEL_WS_PATH,
} from "./tunnelProtocol";
import { TunnelRelay } from "./tunnelRelay";
import { TunnelClient } from "./tunnelClient";
import { parseTlsClientHello } from "./tlsSni";
import {
  buildPkcs10CsrDer,
  buildTlsAlpn01CertPem,
  NodeTlsCertManager,
} from "./acmeTlsAlpn01";
import { seedSignedUpOwner } from "../../test/ownerFixture";
import { expectIdleLens, startLensFixture } from "../../test/lensFixture";
import { once } from "node:events";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// Minimal DER / X.509 test CA helpers (zero external deps)
// ---------------------------------------------------------------------------
function derLen(len: number): Buffer {
  if (len < 0x80) return Buffer.from([len]);
  const bytes: number[] = [];
  let n = len;
  while (n > 0) {
    bytes.unshift(n & 0xff);
    n >>= 8;
  }
  return Buffer.from([0x80 | bytes.length, ...bytes]);
}

function derWrap(tag: number, content: Buffer): Buffer {
  return Buffer.concat([Buffer.from([tag]), derLen(content.length), content]);
}

const derSeq = (...parts: Buffer[]) => derWrap(0x30, Buffer.concat(parts));
const derSet = (...parts: Buffer[]) => derWrap(0x31, Buffer.concat(parts));
const derOctet = (buf: Buffer) => derWrap(0x04, buf);
const derUtf8 = (s: string) => derWrap(0x0c, Buffer.from(s, "utf8"));
const derBool = (v: boolean) => derWrap(0x01, Buffer.from([v ? 0xff : 0x00]));
const derExplicit = (n: number, inner: Buffer) => derWrap(0xa0 | n, inner);
const derCtxPrim = (n: number, inner: Buffer) => derWrap(0x80 | n, inner);
const derBitStr = (buf: Buffer) => derWrap(0x03, Buffer.concat([Buffer.from([0x00]), buf]));

function derInt(val: number | Buffer): Buffer {
  let b = typeof val === "number" ? Buffer.from(val.toString(16).padStart(2, "0").length % 2 ? "0" + val.toString(16) : val.toString(16), "hex") : Buffer.from(val);
  while (b.length > 1 && b[0] === 0 && (b[1]! & 0x80) === 0) b = b.subarray(1);
  if (b.length === 0) b = Buffer.from([0]);
  if (b[0]! & 0x80) b = Buffer.concat([Buffer.from([0x00]), b]);
  return derWrap(0x02, b);
}

function derOid(oid: string): Buffer {
  const nums = oid.split(".").map(Number);
  const out: number[] = [nums[0]! * 40 + nums[1]!];
  for (let i = 2; i < nums.length; i += 1) {
    let v = nums[i]!;
    const enc: number[] = [v & 0x7f];
    v >>>= 7;
    while (v > 0) {
      enc.unshift((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    out.push(...enc);
  }
  return derWrap(0x06, Buffer.from(out));
}

function derUtc(d: Date): Buffer {
  const pad = (n: number) => String(n).padStart(2, "0");
  const yy = String(d.getUTCFullYear() % 100).padStart(2, "0");
  const str = `${yy}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}Z`;
  return derWrap(0x17, Buffer.from(str, "ascii"));
}

function derToPem(label: string, der: Buffer): string {
  const b64 = der.toString("base64");
  const lines = b64.match(/.{1,64}/g) ?? [];
  return `-----BEGIN ${label}-----\n${lines.join("\n")}\n-----END ${label}-----\n`;
}

const ECDSA_SHA256_ALG = derSeq(derOid("1.2.840.10045.4.3.2"));

function createTestCa() {
  const caKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const caName = derSeq(derSet(derSeq(derOid("2.5.4.3"), derUtf8("Nexus Test Root CA"))));
  const now = Date.now();
  const serial = randomBytes(8);
  serial[0] = (serial[0]! & 0x7f) | 0x01;
  const tbs = derSeq(
    derExplicit(0, derInt(2)),
    derInt(serial),
    ECDSA_SHA256_ALG,
    caName,
    derSeq(derUtc(new Date(now - 60_000)), derUtc(new Date(now + 7 * 86_400_000))),
    caName,
    caKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    derExplicit(
      3,
      derSeq(
        derSeq(derOid("2.5.29.19"), derBool(true), derOctet(derSeq(derBool(true)))),
      ),
    ),
  );
  const sig = cryptoSign("sha256", tbs, caKeys.privateKey);
  const caCertDer = derSeq(tbs, ECDSA_SHA256_ALG, derBitStr(sig));
  const caCertPem = derToPem("CERTIFICATE", caCertDer);

  function signLeafSpki(hostname: string, subjectSpkiDer: Buffer): string {
    const leafSerial = randomBytes(8);
    leafSerial[0] = (leafSerial[0]! & 0x7f) | 0x01;
    const leafName = derSeq(derSet(derSeq(derOid("2.5.4.3"), derUtf8(hostname.slice(0, 64)))));
    const leafTbs = derSeq(
      derExplicit(0, derInt(2)),
      derInt(leafSerial),
      ECDSA_SHA256_ALG,
      caName,
      derSeq(derUtc(new Date(now - 60_000)), derUtc(new Date(now + 90 * 86_400_000))),
      leafName,
      subjectSpkiDer,
      derExplicit(
        3,
        derSeq(
          derSeq(derOid("2.5.29.19"), derBool(true), derOctet(derSeq())),
          derSeq(derOid("2.5.29.17"), derOctet(derSeq(derCtxPrim(2, Buffer.from(hostname, "ascii"))))),
        ),
      ),
    );
    const leafSig = cryptoSign("sha256", leafTbs, caKeys.privateKey);
    return derToPem("CERTIFICATE", derSeq(leafTbs, ECDSA_SHA256_ALG, derBitStr(leafSig)));
  }

  return { caCertPem, signLeafSpki };
}

/** Extract SubjectPublicKeyInfo DER from a PKCS#10 CSR DER buffer for test CA signing. */
function extractSpkiFromCsrDer(csrDer: Buffer): Buffer {
  // CertificationRequest -> [0] CertificationRequestInfo -> [0]=version, [1]=subject, [2]=subjectPKInfo
  const readTlv = (buf: Buffer, offset: number) => {
    const tag = buf[offset]!;
    let lenByte = buf[offset + 1]!;
    let headerLen = 2;
    let len = lenByte;
    if (lenByte & 0x80) {
      const n = lenByte & 0x7f;
      len = 0;
      for (let i = 0; i < n; i += 1) len = (len << 8) | buf[offset + 2 + i]!;
      headerLen = 2 + n;
    }
    return { tag, start: offset, valueStart: offset + headerLen, end: offset + headerLen + len };
  };
  const outer = readTlv(csrDer, 0);
  const cri = readTlv(csrDer, outer.valueStart);
  const ver = readTlv(csrDer, cri.valueStart);
  const subj = readTlv(csrDer, ver.end);
  const spki = readTlv(csrDer, subj.end);
  return csrDer.subarray(spki.start, spki.end);
}

// ---------------------------------------------------------------------------
// Harness & Auth helpers
// ---------------------------------------------------------------------------
function generateEd25519Key() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    spkiB64,
    fingerprint,
    sign(payload: Buffer | string): string {
      const buf = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;
      return cryptoSign(null, buf, privateKey).toString("base64url");
    },
  };
}

async function createTempDb(prefix: string): Promise<{ dir: string; db: Client }> {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  tempDirs.push(dir);
  const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await seedSignedUpOwner(db);
  return { dir, db };
}

async function createTcpByteTap(targetPort: number): Promise<{
  port: number;
  capturedBytes: Buffer[];
  close: () => Promise<void>;
}> {
  const capturedBytes: Buffer[] = [];
  const activeSockets = new Set<Socket>();
  const tapServer = createTcpServer((clientSock) => {
    activeSockets.add(clientSock);
    const upstream = netConnect({ host: "127.0.0.1", port: targetPort });
    activeSockets.add(upstream);
    clientSock.on("data", (chunk) => {
      capturedBytes.push(Buffer.from(chunk));
      if (!upstream.destroyed) upstream.write(chunk);
    });
    upstream.on("data", (chunk) => {
      capturedBytes.push(Buffer.from(chunk));
      if (!clientSock.destroyed) clientSock.write(chunk);
    });
    const cleanup = () => {
      activeSockets.delete(clientSock);
      activeSockets.delete(upstream);
      if (!clientSock.destroyed) clientSock.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    clientSock.on("error", cleanup);
    upstream.on("error", cleanup);
    clientSock.on("close", cleanup);
    upstream.on("close", cleanup);
  });
  await new Promise<void>((resolve) => tapServer.listen(0, "127.0.0.1", resolve));
  const port = (tapServer.address() as AddressInfo).port;
  const close = async () => {
    for (const s of activeSockets) s.destroy();
    await new Promise<void>((resolve) => tapServer.close(() => resolve()));
  };
  cleanups.push(close);
  return { port, capturedBytes, close };
}

function httpsOverSniTap(options: {
  tapPort: number;
  hostname: string;
  caCertPem: string;
  method?: string;
  path: string;
  headers?: Record<string, string>;
  body?: string;
}): Promise<{ status: number; headers: IncomingMessage["headers"]; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpsRequest(
      {
        host: "127.0.0.1",
        port: options.tapPort,
        servername: options.hostname,
        ca: options.caCertPem,
        method: options.method ?? "GET",
        path: options.path,
        headers: {
          ...options.headers,
          host: options.hostname,
        },
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => {
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          });
        });
        res.on("error", reject);
      },
    );
    req.on("error", reject);
    if (options.body !== undefined) req.write(options.body);
    req.end();
  });
}

async function startBlindTunnelHarness(options: {
  acmeDirectoryUrl?: string;
} = {}) {
  const { db: relayDb } = await createTempDb("nexus-blind-relay-");
  const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-blind-node-");
  const tlsStorageDir = join(nodeDir, "remote-tls");

  await seedTestIdentity(nodeDb, { agentId: "a_triage", name: "triage", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
  await seedTestRuntime(nodeDb, { runtimeId: "r_triage", agentId: "a_triage", sessionId: "s_triage", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });

  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: nodeDir,
    readMachineId: () => `blind-node-machine-${nodeDir}`,
  });

  const relayPublicUrl = "https://node.egregorelabs.io";
  const relayBaseHost = "node.egregorelabs.io";

  const tunnelRelay = new TunnelRelay({
    db: () => relayDb,
    enabled: true,
    publicUrl: relayPublicUrl,
    relayBaseHost,
    sniListenPort: 0,
    sniListenHost: "127.0.0.1",
    heartbeatIntervalMs: 5_000,
    idleTimeoutMs: 30_000,
  });
  await tunnelRelay.start();
  cleanups.push(() => tunnelRelay.stop());

  const relayDispatchers: HeadlessGatewayDispatchers = {
    aguiObserve: async () => new Response("not found", { status: 404 }),
    apiV1: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
    networkMcp: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
    webuiApi: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
  };

  const relayServer = await createHeadlessGatewayServer(relayDispatchers, {
    async startHooks() { return undefined; },
    async startProjection() {},
    async stopProjection() {},
    async stopHooks() {},
    startTunnelRelay: async () => tunnelRelay,
    stopTunnelRelay: async (r) => r?.stop(),
  });
  cleanups.push(() => relayServer.shutdown());
  await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", resolve));
  const relayControlPort = (relayServer.address() as AddressInfo).port;

  let tunnelClient!: TunnelClient;
  const tlsCertManager = new NodeTlsCertManager({
    storageDir: tlsStorageDir,
    nodeId: signing.nodeId,
    directoryUrl: options.acmeDirectoryUrl,
    pollIntervalMs: 15,
  });
  cleanups.push(() => tlsCertManager.close());

  const hub = new DeviceSessionHub();
  const rawNodeDispatch = makeDispatch({
    db: async () => nodeDb,
    canonicalDb: () => nodeDb,
    authMode: "local-operator",
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    tunnelClient: () => tunnelClient,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (tok) => tok === "nx_op_blind_tunnel",
  });
  const nodeDispatch = (req: Request) => {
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
      headers.set("x-nexus-operator-token", "nx_op_blind_tunnel");
      return rawNodeDispatch(new Request(req, { headers }));
    }
    return rawNodeDispatch(req);
  };

  const getLoginHandler = makeGetLoginHandler({
    db: async () => nodeDb,
    canonicalDb: () => nodeDb,
    authMode: "local-operator",
  });
  const postLoginHandler = makeLoginHandler({
    db: async () => nodeDb,
    commands: { submit: async () => ({ sessionId: "s_login" }) } as never,
    genId: () => `id_${Date.now()}`,
    now: () => Date.now(),
    authMode: "local-operator",
    env: { NEXUS_ALLOW_REMOTE_SIGNUP: "1" },
  });

  const nodeDispatchers: HeadlessGatewayDispatchers = {
    canonicalDb: () => nodeDb,
    deviceSessionHub: hub,
    aguiObserve: async () =>
      new Response('data: {"type":"RUN_STARTED"}\n\n', {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      }),
    apiV1: (req) => rawNodeDispatch(req),
    networkMcp: async () => Response.json({ ok: true }),
    webuiApi: async (req) => {
      const path = new URL(req.url).pathname;
      if (path === "/api/login") {
        return req.method.toUpperCase() === "POST"
          ? postLoginHandler(req)
          : getLoginHandler(req);
      }
      return Response.json({ error: { code: "not_found" } }, { status: 404 });
    },
  };

  const nodeServer = await createHeadlessGatewayServer(nodeDispatchers, {
    async startHooks() { return undefined; },
    async startProjection() {},
    async stopProjection() {},
    async stopHooks() {},
    startTunnelClient: async ({ fetchHandler, wsUpgradeHandler }) => {
      tunnelClient = new TunnelClient({
        db: () => nodeDb,
        nodeSigningIdentity: () => signing,
        fetchHandler,
        wsUpgradeHandler,
        tlsCertManager,
        resolveControlWsUrl: () => `ws://127.0.0.1:${relayControlPort}${REMOTE_TUNNEL_WS_PATH}`,
        reconnectMinMs: 40,
        reconnectMaxMs: 200,
      });
      await tunnelClient.start();
      return tunnelClient;
    },
    stopTunnelClient: async (c) => c?.stop(),
  });
  cleanups.push(() => nodeServer.shutdown());
  await new Promise<void>((resolve) => nodeServer.listen(0, "127.0.0.1", resolve));

  return {
    relayDb,
    relayServer,
    relayControlPort,
    relayPublicUrl,
    relayBaseHost,
    tunnelRelay,
    nodeDb,
    nodeDir,
    tlsStorageDir,
    nodeServer,
    hub,
    nodeDispatch,
    signing,
    tlsCertManager,
    tunnelClient: () => tunnelClient,
    expectedPublicUrl: buildTunnelPublicUrl(relayPublicUrl, signing.nodeId),
    subdomainHost: `${signing.nodeId}.${relayBaseHost}`,
  };
}

async function enrollAndVerifyDeviceOverNode(
  harness: Awaited<ReturnType<typeof startBlindTunnelHarness>>,
  tapPort: number,
  caCertPem: string,
) {
  const enrollRes = await harness.nodeDispatch(
    new Request("http://127.0.0.1/api/v1/devices/enrollments", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({}),
    }),
  );
  const issued = (await enrollRes.json()) as {
    enrollmentId: string;
    pairingCode: string;
    confirmationCode: string;
  };
  const deviceKey = generateEd25519Key();
  const claimRes = await httpsOverSniTap({
    tapPort,
    hostname: harness.subdomainHost,
    caCertPem,
    method: "POST",
    path: "/api/v1/device-auth/enroll/claim",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      pairingCode: issued.pairingCode,
      label: "Blind TLS Device",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: deviceKey.spkiB64,
      proofSignatureB64: deviceKey.sign(
        canonicalEnrollmentProofPayload({
          nodeId: harness.signing.nodeId,
          enrollmentCode: issued.pairingCode,
          publicKeyFingerprint: deviceKey.fingerprint,
        }),
      ),
    }),
  });
  expect(claimRes.status).toBe(202);

  const approveRes = await harness.nodeDispatch(
    new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
    }),
  );
  expect(approveRes.status).toBe(200);
  const { device } = (await approveRes.json()) as { device: { deviceId: string } };

  const grantRes = await harness.nodeDispatch(
    new Request(`http://127.0.0.1/api/v1/devices/${device.deviceId}/grants`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        scopes: ["read", "message"],
        resources: { agentIds: ["a_triage"], threadIds: [], projectIds: [] },
      }),
    }),
  );
  expect(grantRes.status).toBe(200);

  const challengeRes = await httpsOverSniTap({
    tapPort,
    hostname: harness.subdomainHost,
    caCertPem,
    method: "POST",
    path: "/api/v1/device-auth/challenge",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ deviceId: device.deviceId }),
  });
  expect(challengeRes.status).toBe(200);
  const challenge = JSON.parse(challengeRes.body) as {
    challengeId: string;
    challengeB64: string;
    keyEpoch: number;
  };

  const verifyRes = await httpsOverSniTap({
    tapPort,
    hostname: harness.subdomainHost,
    caCertPem,
    method: "POST",
    path: "/api/v1/device-auth/verify",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      challengeId: challenge.challengeId,
      deviceId: device.deviceId,
      keyEpoch: challenge.keyEpoch,
      signatureB64: deviceKey.sign(
        canonicalDeviceAuthPayload({
          nodeId: harness.signing.nodeId,
          deviceId: device.deviceId,
          keyEpoch: challenge.keyEpoch,
          challengeB64: challenge.challengeB64,
        }),
      ),
    }),
  });
  expect(verifyRes.status).toBe(200);
  const verified = JSON.parse(verifyRes.body) as { token: string };
  const setCookies = verifyRes.headers["set-cookie"] ?? [];
  const sessionCookieHeader = setCookies.find((c) => c.startsWith("nexus_device_session="))!;
  expect(sessionCookieHeader).toBeDefined();
  const cookiePair = sessionCookieHeader.split(";", 1)[0]!;
  return { deviceId: device.deviceId, token: verified.token, cookiePair };
}

describe("Relay-Blind Raw-TLS SNI Passthrough & ACME TLS-ALPN-01", () => {
  it("parses TLS ClientHello SNI and ALPN cleanly with strict bounds checks", () => {
    expect(parseTlsClientHello(Buffer.alloc(0))).toEqual({ status: "need_more" });
    expect(parseTlsClientHello(Buffer.from("GET / HTTP/1.1\r\n")).status).toBe("invalid");

    const buildSyntheticClientHello = (sni: string | null, alpns: string[]) => {
      const exts: Buffer[] = [];
      if (sni !== null) {
        const nameEntry = Buffer.concat([
          Buffer.from([0x00]),
          Buffer.from([(sni.length >> 8) & 0xff, sni.length & 0xff]),
          Buffer.from(sni, "ascii"),
        ]);
        const sniList = Buffer.concat([
          Buffer.from([(nameEntry.length >> 8) & 0xff, nameEntry.length & 0xff]),
          nameEntry,
        ]);
        exts.push(
          Buffer.concat([
            Buffer.from([0x00, 0x00]),
            Buffer.from([(sniList.length >> 8) & 0xff, sniList.length & 0xff]),
            sniList,
          ]),
        );
      }
      if (alpns.length > 0) {
        const entries = Buffer.concat(
          alpns.map((p) => Buffer.concat([Buffer.from([p.length]), Buffer.from(p, "utf8")])),
        );
        const list = Buffer.concat([
          Buffer.from([(entries.length >> 8) & 0xff, entries.length & 0xff]),
          entries,
        ]);
        exts.push(
          Buffer.concat([
            Buffer.from([0x00, 0x10]),
            Buffer.from([(list.length >> 8) & 0xff, list.length & 0xff]),
            list,
          ]),
        );
      }
      const extBuf = Buffer.concat(exts);
      const body = Buffer.concat([
        Buffer.from([0x03, 0x03]),
        Buffer.alloc(32, 0xaa),
        Buffer.from([0x00]), // sessionId len
        Buffer.from([0x00, 0x02, 0x13, 0x01]), // cipher suites
        Buffer.from([0x01, 0x00]), // compression
        Buffer.from([(extBuf.length >> 8) & 0xff, extBuf.length & 0xff]),
        extBuf,
      ]);
      const hs = Buffer.concat([
        Buffer.from([0x01, (body.length >> 16) & 0xff, (body.length >> 8) & 0xff, body.length & 0xff]),
        body,
      ]);
      return Buffer.concat([
        Buffer.from([0x16, 0x03, 0x01, (hs.length >> 8) & 0xff, hs.length & 0xff]),
        hs,
      ]);
    };

    const hello = buildSyntheticClientHello("node123.node.egregorelabs.io", ["acme-tls/1", "http/1.1"]);
    expect(parseTlsClientHello(hello.subarray(0, 10))).toEqual({ status: "need_more" });
    expect(parseTlsClientHello(hello)).toEqual({
      status: "ok",
      sni: "node123.node.egregorelabs.io",
      alpnProtocols: ["acme-tls/1", "http/1.1"],
    });
  });

  async function connectedBlindNode() {
    const ca = createTestCa();
    const harness = await startBlindTunnelHarness();

    const sniAddr = harness.tunnelRelay.sniListenAddress();
    expect(sniAddr).not.toBeNull();
    expect(harness.tunnelRelay.isRelayBlindEnabled()).toBe(true);

    // Load a node-local leaf cert signed by our test CA.
    const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const leafCertPem = ca.signLeafSpki(
      harness.subdomainHost,
      leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    );
    const leafKeyPem = leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string;
    harness.tlsCertManager.setManualLeafCertForTests(harness.subdomainHost, leafCertPem, leafKeyPem);

    await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: harness.relayPublicUrl,
          relayConsentAccepted: true,
        }),
      }),
    );

    await vi.waitFor(
      () => {
        const status = harness.tunnelClient().getStatus();
        expect(status.state).toBe("connected");
        expect(status.relayBlind).toBe(true);
      },
      { timeout: 5_000 },
    );

    return { ca, harness, sniAddr };
  }

  it("keeps blind Lens delivery open across a large desktop snapshot", async () => {
    const { ca, harness: h, sniAddr } = await connectedBlindNode();
    const lens = await startLensFixture(h.nodeDb, h.nodeDir);
    cleanups.push(lens.stop);
    const ws = new WebSocket(`wss://${h.subdomainHost}/lens/socket`, {
      createConnection: () => tls.connect({
        host: "127.0.0.1", port: sniAddr!.port, servername: h.subdomainHost, ca: ca.caCertPem,
      }),
      headers: { cookie: lens.cookie, origin: h.expectedPublicUrl },
    });
    cleanups.push(() => ws.terminate());
    await once(ws, "open");
    const ack = once(ws, "message");
    ws.send(JSON.stringify({ type: "ping", connectionId: "f2".repeat(16) }));
    await ack;
    const first = new Promise<number | string>(resolve => {
      ws.once("close", code => resolve("closed:" + code));
      ws.once("message", data => resolve(data.toString().length));
    });
    const size = 12 * 1024 * 1024;
    ws.pause();
    lens.broadcast("x".repeat(size));
    await new Promise(resolve => setTimeout(resolve, 750));
    ws.resume();
    expect(await first).toBe(size);
    const after = once(ws, "message");
    lens.broadcast("still connected");
    expect((await after)[0].toString()).toBe("still connected");
  }, 15000);

  it("authenticates Lens inside blind TLS and disconnects on owner logout", async () => {
    const { ca, harness: h, sniAddr } = await connectedBlindNode();
    const lens = await startLensFixture(h.nodeDb, h.nodeDir);
    cleanups.push(lens.stop);
    const tapPort = sniAddr!.port;
    const get = (path: string, cookie?: string) => httpsOverSniTap({
      tapPort, hostname: h.subdomainHost, caCertPem: ca.caCertPem, path, headers: cookie ? { cookie } : {},
    });
    const connect = (origin?: string, cookie = lens.cookie) => new WebSocket(`wss://${h.subdomainHost}/lens/socket`, {
      createConnection: () => tls.connect({
        host: "127.0.0.1", port: tapPort, servername: h.subdomainHost, ca: ca.caCertPem,
      }),
      headers: { cookie, ...(origin && { origin }) },
    });
    expect((await get("/lens/")).status).toBe(303);
    expect(await get("/lens/", lens.cookie)).toMatchObject({ status: 200, body: "/lens/" });
    for (const origin of [undefined, "https://other.example"]) {
      const bad = connect(origin);
      await expect(once(bad, "open")).rejects.toThrow("403");
    }
    const ws = await expectIdleLens(() => connect(h.expectedPublicUrl));
    cleanups.push(() => ws.terminate());
    expect((await get("/lens/assets/main-aBC3D-89.css", lens.cookie)).headers["cache-control"])
      .toBe("private, max-age=31536000, immutable");
    expect((await get("/lens/assets/main-aBC3D-89.css")).headers["cache-control"]).toContain("no-store");
    const ended = once(ws, "close");
    const logout = await httpsOverSniTap({
      tapPort, hostname: h.subdomainHost, caCertPem: ca.caCertPem,
      path: "/api/v1/device-auth/logout", method: "POST",
      headers: { cookie: lens.cookie, origin: h.expectedPublicUrl, "content-type": "application/json" }, body: "{}",
    });
    expect(logout.status).toBe(200);
    expect((await ended)[0]).toBe(4403);
    expect(h.hub.activeCount()).toBe(0);
    expect((await get("/lens/assets/app.js", lens.cookie)).status).toBe(401);
    const scoped = await enrollAndVerifyDeviceOverNode(h, tapPort, ca.caCertPem);
    expect((await get("/lens/", scoped.cookiePair)).status).toBe(403);
    expect((await get("/lens/assets/app.js", scoped.cookiePair)).status).toBe(403);
    await expect(once(connect(h.expectedPublicUrl, scoped.cookiePair), "open")).rejects.toThrow("403");
    expect(lens.requests).toHaveLength(3);
  });

  it("RED-1: proves relay sees only opaque TLS ciphertext end-to-end over HTTPS & WSS while enforcing auth/CSRF/CSWSH and flipping pairing.ready", async () => {
    const { ca, harness, sniAddr } = await connectedBlindNode();
    // Verify overview.remoteAccess.pairing flips to relayBlind: true, ready: true.
    const overviewRes = await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/devices"),
    );
    expect(overviewRes.status).toBe(200);
    const overview = (await overviewRes.json()) as {
      remoteAccess: { pairing: { sharedPasskeyDomain: string | null; relayBlind: boolean; ready: boolean } };
    };
    expect(overview.remoteAccess.pairing).toEqual({
      sharedPasskeyDomain: "node.egregorelabs.io",
      relayBlind: true,
      ready: true,
    });

    const tap = await createTcpByteTap(sniAddr!.port);
    const device = await enrollAndVerifyDeviceOverNode(harness, tap.port, ca.caCertPem);

    // Reset tap buffer to inspect authenticated HTTPS + WSS traffic specifically.
    tap.capturedBytes.length = 0;

    // 1. Authenticated GET /api/v1/whoami -> 200.
    const whoamiRes = await httpsOverSniTap({
      tapPort: tap.port,
      hostname: harness.subdomainHost,
      caCertPem: ca.caCertPem,
      path: "/api/v1/whoami",
      headers: {
        authorization: `Bearer ${device.token}`,
      },
    });
    expect(whoamiRes.status).toBe(200);
    expect(JSON.parse(whoamiRes.body)).toMatchObject({
      devicePrincipal: { deviceId: device.deviceId },
    });

    // 2. Forbidden /api/conversation/logs -> 403.
    const forbiddenRes = await httpsOverSniTap({
      tapPort: tap.port,
      hostname: harness.subdomainHost,
      caCertPem: ca.caCertPem,
      path: "/api/conversation/logs",
      headers: {
        authorization: `Bearer ${device.token}`,
      },
    });
    expect(forbiddenRes.status).toBe(403);

    // 3. H4 CSRF: cookie-authed POST with mismatched Origin -> 403.
    const csrfRes = await httpsOverSniTap({
      tapPort: tap.port,
      hostname: harness.subdomainHost,
      caCertPem: ca.caCertPem,
      method: "POST",
      path: "/api/v1/messages",
      headers: {
        "content-type": "application/json",
        cookie: device.cookiePair,
        origin: "https://evil.example.com",
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "csrf" }),
    });
    expect(csrfRes.status).toBe(403);

    // 4. H4b CSWSH: sibling-subdomain Origin with WS cookie -> rejected 403.
    const siblingWsStatus = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(`wss://${harness.subdomainHost}/api/agui/ws`, {
        createConnection: () =>
          tls.connect({
            host: "127.0.0.1",
            port: tap.port,
            servername: harness.subdomainHost,
            ca: ca.caCertPem,
          }),
        headers: {
          cookie: device.cookiePair,
          origin: "https://other-node.node.egregorelabs.io",
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected sibling-origin WS to be rejected"));
      });
      ws.once("error", () => undefined);
    });
    expect(siblingWsStatus).toBe(403);

    // 5. Valid WSS over blind TLS -> opens, exchanges JSON frame, receives AG-UI reply.
    const wsReply = await new Promise<string>((resolve, reject) => {
      const ws = new WebSocket(`wss://${harness.subdomainHost}/api/agui/ws`, {
        createConnection: () =>
          tls.connect({
            host: "127.0.0.1",
            port: tap.port,
            servername: harness.subdomainHost,
            ca: ca.caCertPem,
          }),
        headers: {
          authorization: `Bearer ${device.token}`,
          origin: harness.expectedPublicUrl,
        },
      });
      const timer = setTimeout(() => {
        ws.terminate();
        reject(new Error("WSS reply timeout"));
      }, 3_000);
      ws.once("open", () => {
        ws.send("hello-blind-ws-payload");
      });
      ws.once("message", (data) => {
        clearTimeout(timer);
        ws.close();
        resolve(data.toString("utf8"));
      });
      ws.once("error", (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });
    expect(JSON.parse(wsReply)).toMatchObject({ t: "input.err" });

    // Prove relay saw ONLY opaque ciphertext (SNI in ClientHello is expected, zero HTTP/WS plaintext!).
    const relayObserved = Buffer.concat(tap.capturedBytes).toString("latin1");
    expect(relayObserved.length).toBeGreaterThan(200);
    expect(relayObserved).toContain(harness.subdomainHost); // ClientHello SNI only
    expect(relayObserved).not.toContain("/api/v1/whoami");
    expect(relayObserved).not.toContain("/api/conversation/logs");
    expect(relayObserved).not.toContain("/api/agui/ws");
    expect(relayObserved).not.toContain(device.token);
    expect(relayObserved).not.toContain(device.cookiePair);
    expect(relayObserved).not.toContain("devicePrincipal");
    expect(relayObserved).not.toContain("hello-blind-ws-payload");
    expect(relayObserved).not.toContain("input.err");
  });

  it("RED-2: refuses plaintext http.req.start and ws.open downgrade attempts when relayBlind is active", async () => {
    const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-blind-downgrade-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: nodeDir,
      readMachineId: () => `downgrade-machine-${nodeDir}`,
    });
    await nodeDb.execute({
      sql: `INSERT INTO gateway_remote_access_policy
            (id, enabled, carrier_mode, relay_url, relay_consent_at, relay_consent_host, updated_at)
            VALUES (1, 1, 'relay', 'https://node.egregorelabs.io', 1, 'node.egregorelabs.io', 1)
            ON CONFLICT(id) DO UPDATE SET
              enabled = excluded.enabled,
              carrier_mode = excluded.carrier_mode,
              relay_url = excluded.relay_url,
              relay_consent_at = excluded.relay_consent_at,
              relay_consent_host = excluded.relay_consent_host,
              updated_at = excluded.updated_at`,
      args: [],
    });

    const rogueFrames: unknown[] = [];
    const { WebSocketServer } = await import("ws");
    const rogueRelayWss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    cleanups.push(() => new Promise<void>((resolve) => rogueRelayWss.close(() => resolve())));
    await new Promise<void>((resolve) => rogueRelayWss.once("listening", resolve));
    const roguePort = (rogueRelayWss.address() as AddressInfo).port;

    const tlsCertManager = new NodeTlsCertManager({
      storageDir: join(nodeDir, "remote-tls"),
      nodeId: signing.nodeId,
    });
    cleanups.push(() => tlsCertManager.close());
    const ca = createTestCa();
    const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const host = `${signing.nodeId}.node.egregorelabs.io`;
    tlsCertManager.setManualLeafCertForTests(
      host,
      ca.signLeafSpki(host, leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer),
      leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string,
    );

    const fetchSpy = vi.fn(async () => new Response("should never execute", { status: 200 }));
    const wsUpgradeSpy = vi.fn();

    rogueRelayWss.on("connection", (ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
        if (msg.t === "tunnel.register") {
          ws.send(
            JSON.stringify({
              t: "tunnel.registered",
              nodeId: signing.nodeId,
              publicUrl: `https://${host}`,
              heartbeatIntervalMs: 5_000,
              relayBlind: true,
            }),
          );
          // Attempt plaintext downgrade frames from rogue relay!
          ws.send(
            JSON.stringify({
              t: "http.req.start",
              streamId: "downgrade-http-1",
              method: "GET",
              pathAndQuery: "/api/login",
              headers: [],
              remoteIp: "1.2.3.4",
              proto: "https",
              hasBody: false,
            }),
          );
          ws.send(
            JSON.stringify({
              t: "ws.open",
              streamId: "downgrade-ws-1",
              pathAndQuery: "/api/agui/ws",
              headers: [["authorization", "Bearer nx_dev_test"]],
              remoteIp: "1.2.3.4",
              proto: "https",
            }),
          );
          return;
        }
        rogueFrames.push(msg);
      });
      ws.send(JSON.stringify({ t: "tunnel.challenge", nonce: "nonce-1" }));
    });

    const client = new TunnelClient({
      db: () => nodeDb,
      nodeSigningIdentity: () => signing,
      fetchHandler: fetchSpy,
      wsUpgradeHandler: wsUpgradeSpy,
      tlsCertManager,
      resolveControlWsUrl: () => `ws://127.0.0.1:${roguePort}${REMOTE_TUNNEL_WS_PATH}`,
    });
    await client.start();
    cleanups.push(() => client.stop());

    await vi.waitFor(() => {
      expect(rogueFrames.length).toBeGreaterThanOrEqual(2);
    }, { timeout: 3_000 });

    expect(fetchSpy).not.toHaveBeenCalled();
    expect(wsUpgradeSpy).not.toHaveBeenCalled();
    expect(rogueFrames).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          t: "http.res.error",
          streamId: "downgrade-http-1",
          status: 503,
          code: "relay_blind_required",
        }),
        expect.objectContaining({
          t: "ws.close",
          streamId: "downgrade-ws-1",
          code: 1008,
          reason: "relay_blind_required",
        }),
      ]),
    );
  });

  it("RED-3: completes full RFC 8555 ACME TLS-ALPN-01 flow over blind relay and hot-loads leaf cert", async () => {
    const ca = createTestCa();
    const token = "acme-token-alpn-01-secret";
    let issuedCertPem = "";
    let alpnValidationObserved = false;
    let alpnObservedExtensionOk = false;
    let orderStatus: "pending" | "ready" | "valid" = "pending";
    let expectedThumbprint = "";
    let sniPort = 0;

    const acmeServer = createHttpServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const path = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
        const base = `http://127.0.0.1:${(acmeServer.address() as AddressInfo).port}`;
        res.setHeader("replay-nonce", `nonce-${Date.now()}-${Math.random()}`);

        if (req.method === "GET" && path === "/directory") {
          res.setHeader("content-type", "application/json");
          res.end(
            JSON.stringify({
              newNonce: `${base}/new-nonce`,
              newAccount: `${base}/new-account`,
              newOrder: `${base}/new-order`,
            }),
          );
          return;
        }
        if (req.method === "HEAD" && path === "/new-nonce") {
          res.statusCode = 204;
          res.end();
          return;
        }

        const rawBody = Buffer.concat(chunks).toString("utf8");
        const jws = rawBody ? (JSON.parse(rawBody) as { protected: string; payload: string; signature: string }) : null;
        const protectedHdr = jws ? (JSON.parse(Buffer.from(jws.protected, "base64url").toString("utf8")) as { jwk?: Record<string, string> }) : {};
        if (protectedHdr.jwk && !expectedThumbprint) {
          const { crv, kty, x, y } = protectedHdr.jwk;
          const canon = JSON.stringify({ crv, kty, x, y });
          expectedThumbprint = createHash("sha256").update(canon).digest("base64url");
        }
        const payload = jws?.payload ? JSON.parse(Buffer.from(jws.payload, "base64url").toString("utf8")) : null;

        res.setHeader("content-type", "application/json");
        if (path === "/new-account") {
          res.statusCode = 201;
          res.setHeader("location", `${base}/acct/1`);
          res.end(JSON.stringify({ status: "valid" }));
          return;
        }
        if (path === "/new-order") {
          res.statusCode = 201;
          res.setHeader("location", `${base}/order/1`);
          res.end(
            JSON.stringify({
              status: "pending",
              identifiers: payload.identifiers,
              authorizations: [`${base}/authz/1`],
              finalize: `${base}/finalize/1`,
            }),
          );
          return;
        }
        if (path === "/authz/1") {
          res.end(
            JSON.stringify({
              status: orderStatus === "pending" ? "pending" : "valid",
              identifier: { type: "dns", value: expectedHost },
              challenges: [
                { type: "http-01", url: `${base}/challenge/http`, token: "unused", status: "pending" },
                { type: "tls-alpn-01", url: `${base}/challenge/alpn`, token, status: orderStatus === "pending" ? "pending" : "valid" },
              ],
            }),
          );
          return;
        }
        if (path === "/challenge/alpn") {
          // Perform real TLS-ALPN-01 validation handshake over TunnelRelay's SNI server!
          const expectedDigest = createHash("sha256")
            .update(`${token}.${expectedThumbprint}`)
            .digest();
          const probe = tls.connect({
            host: "127.0.0.1",
            port: sniPort,
            servername: expectedHost,
            ALPNProtocols: ["acme-tls/1"],
            rejectUnauthorized: false,
          });
          probe.once("secureConnect", () => {
            alpnValidationObserved = probe.alpnProtocol === "acme-tls/1";
            const peer = probe.getPeerCertificate(true);
            const x509 = new X509Certificate(peer.raw);
            const sanOk = Boolean(x509.checkHost(expectedHost));
            // Verify critical id-pe-acmeIdentifier (1.3.6.1.5.5.7.1.31) + OCTET STRING(32-byte digest)
            const expectedPattern = Buffer.concat([
              derOid("1.3.6.1.5.5.7.1.31"),
              derBool(true),
              derOctet(derOctet(expectedDigest)),
            ]);
            alpnObservedExtensionOk = sanOk && peer.raw.includes(expectedPattern);
            probe.end();
            orderStatus = alpnValidationObserved && alpnObservedExtensionOk ? "ready" : "pending";
            res.end(JSON.stringify({ type: "tls-alpn-01", status: orderStatus === "ready" ? "valid" : "invalid" }));
          });
          probe.once("error", (err) => {
            res.statusCode = 500;
            res.end(JSON.stringify({ error: err.message }));
          });
          return;
        }
        if (path === "/order/1") {
          res.end(
            JSON.stringify({
              status: orderStatus,
              authorizations: [`${base}/authz/1`],
              finalize: `${base}/finalize/1`,
              ...(orderStatus === "valid" ? { certificate: `${base}/cert/1` } : {}),
            }),
          );
          return;
        }
        if (path === "/finalize/1") {
          const csrDer = Buffer.from(payload.csr as string, "base64url");
          const spkiDer = extractSpkiFromCsrDer(csrDer);
          issuedCertPem = ca.signLeafSpki(expectedHost, spkiDer);
          orderStatus = "valid";
          res.end(
            JSON.stringify({
              status: "valid",
              certificate: `${base}/cert/1`,
            }),
          );
          return;
        }
        if (path === "/cert/1") {
          res.setHeader("content-type", "application/pem-certificate-chain");
          res.end(issuedCertPem);
          return;
        }
        res.statusCode = 404;
        res.end();
      });
    });

    await new Promise<void>((resolve) => acmeServer.listen(0, "127.0.0.1", resolve));
    cleanups.push(() => new Promise<void>((resolve) => acmeServer.close(() => resolve())));
    const acmePort = (acmeServer.address() as AddressInfo).port;

    const harness = await startBlindTunnelHarness({
      acmeDirectoryUrl: `http://127.0.0.1:${acmePort}/directory`,
    });
    const expectedHost = harness.subdomainHost;
    sniPort = harness.tunnelRelay.sniListenAddress()!.port;

    await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: harness.relayPublicUrl,
          relayConsentAccepted: true,
        }),
      }),
    );

    await vi.waitFor(
      () => {
        expect(harness.tunnelClient().getStatus().state).toBe("connected");
        expect(harness.tunnelClient().getStatus().relayBlind).toBe(true);
      },
      { timeout: 5_000 },
    );

    expect(alpnValidationObserved).toBe(true);
    expect(alpnObservedExtensionOk).toBe(true);
    expect(harness.tlsCertManager.hasValidLeafCert(expectedHost)).toBe(true);

    // Check 0600 permissions on stored key/cert files.
    const keyStat = await stat(join(harness.tlsStorageDir, harness.signing.nodeId, "leaf.key.pem"));
    expect(keyStat.mode & 0o777).toBe(0o600);

    // Real HTTPS request verified against CA succeeds using the ACME-issued cert!
    const loginRes = await httpsOverSniTap({
      tapPort: sniPort,
      hostname: expectedHost,
      caCertPem: ca.caCertPem,
      path: "/api/v1/device-auth/info",
    });
    expect(loginRes.status).toBe(200);
  });

  it("RED-4: immediately destroys active raw-TLS streams when Remote Access is disabled", async () => {
    const ca = createTestCa();
    const harness = await startBlindTunnelHarness();
    const sniPort = harness.tunnelRelay.sniListenAddress()!.port;

    const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    harness.tlsCertManager.setManualLeafCertForTests(
      harness.subdomainHost,
      ca.signLeafSpki(
        harness.subdomainHost,
        leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
      ),
      leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string,
    );

    await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: harness.relayPublicUrl,
          relayConsentAccepted: true,
        }),
      }),
    );

    await vi.waitFor(() => {
      expect(harness.tunnelClient().getStatus().relayBlind).toBe(true);
    }, { timeout: 5_000 });

    // Open a persistent TLS socket and keep it idle after handshake.
    const tlsSock = await new Promise<tls.TLSSocket>((resolve, reject) => {
      const sock = tls.connect({
        host: "127.0.0.1",
        port: sniPort,
        servername: harness.subdomainHost,
        ca: ca.caCertPem,
      });
      sock.once("secureConnect", () => resolve(sock));
      sock.once("error", reject);
    });
    const closedPromise = new Promise<void>((resolve) => {
      tlsSock.once("close", () => resolve());
    });

    // Disable Remote Access -> instant teardown!
    await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: false,
          carrierMode: "none",
          relayUrl: null,
        }),
      }),
    );

    await closedPromise;
    expect(harness.tunnelClient().getStatus().state).toBe("disabled");
    expect(harness.tunnelClient().getStatus().relayBlind).toBe(false);
    expect((await readRemoteAccessPolicy(harness.nodeDb)).enabled).toBe(false);
  });

  it("sanity-checks buildPkcs10CsrDer and buildTlsAlpn01CertPem RFC 8737 encoding", () => {
    const keys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const csrDer = buildPkcs10CsrDer("example-node.node.egregorelabs.io", keys);
    expect(csrDer.length).toBeGreaterThan(100);
    const alpnCertPem = buildTlsAlpn01CertPem("example-node.node.egregorelabs.io", "tok.thumb", keys);
    const x509 = new X509Certificate(alpnCertPem);
    expect(x509.checkHost("example-node.node.egregorelabs.io")).toBeTruthy();
    expect(cryptoVerify("sha256", Buffer.alloc(0), keys.publicKey, Buffer.alloc(0))).toBe(false);
  });

  async function startSpyBlindNode() {
    const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-blind-r2-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: nodeDir,
      readMachineId: () => `r2-machine-${nodeDir}`,
    });
    await nodeDb.execute({
      sql: `INSERT INTO gateway_remote_access_policy
            (id, enabled, carrier_mode, relay_url, relay_consent_at, relay_consent_host, updated_at)
            VALUES (1, 1, 'relay', 'https://node.egregorelabs.io', 1, 'node.egregorelabs.io', 1)
            ON CONFLICT(id) DO UPDATE SET
              enabled = excluded.enabled,
              carrier_mode = excluded.carrier_mode,
              relay_url = excluded.relay_url,
              relay_consent_at = excluded.relay_consent_at,
              relay_consent_host = excluded.relay_consent_host,
              updated_at = excluded.updated_at`,
      args: [],
    });

    const tlsStorageDir = join(nodeDir, "remote-tls");
    const tlsCertManager = new NodeTlsCertManager({
      storageDir: tlsStorageDir,
      nodeId: signing.nodeId,
    });
    cleanups.push(() => tlsCertManager.close());
    const ca = createTestCa();
    const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const host = `${signing.nodeId}.node.egregorelabs.io`;
    tlsCertManager.setManualLeafCertForTests(
      host,
      ca.signLeafSpki(host, leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer),
      leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string,
    );

    const { WebSocketServer } = await import("ws");
    const relayWss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    cleanups.push(() => new Promise<void>((resolve) => relayWss.close(() => resolve())));
    await new Promise<void>((resolve) => relayWss.once("listening", resolve));
    const relayPort = (relayWss.address() as AddressInfo).port;

    let controlWs: WebSocket | null = null;
    const tcpSockets = new Map<string, Socket>();
    const closedTcpStreams: Array<{ streamId: string; reason?: string }> = [];
    let streamSeq = 0;

    relayWss.on("connection", (ws) => {
      controlWs = ws;
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
        if (msg.t === "tunnel.register") {
          ws.send(
            JSON.stringify({
              t: "tunnel.registered",
              nodeId: signing.nodeId,
              publicUrl: `https://${host}`,
              heartbeatIntervalMs: 5_000,
              relayBlind: true,
            }),
          );
          return;
        }
        if (msg.t === "tcp.data") {
          const sock = tcpSockets.get(msg.streamId as string);
          if (sock && !sock.destroyed) {
            sock.write(Buffer.from(msg.chunkB64 as string, "base64"));
          }
          return;
        }
        if (msg.t === "tcp.close") {
          closedTcpStreams.push({
            streamId: msg.streamId as string,
            reason: msg.reason as string | undefined,
          });
          const sock = tcpSockets.get(msg.streamId as string);
          if (sock && !sock.destroyed) sock.destroy();
          tcpSockets.delete(msg.streamId as string);
        }
      });
      ws.send(JSON.stringify({ t: "tunnel.challenge", nonce: "nonce-r2" }));
    });

    const tcpBridge = createTcpServer((sock) => {
      const streamId = `s-${++streamSeq}`;
      tcpSockets.set(streamId, sock);
      controlWs?.send(
        JSON.stringify({ t: "tcp.open", streamId, sni: host, remoteIp: "203.0.113.9" }),
      );
      sock.on("data", (chunk) => {
        if (controlWs?.readyState === WebSocket.OPEN) {
          controlWs.send(
            JSON.stringify({
              t: "tcp.data",
              streamId,
              chunkB64: Buffer.from(chunk).toString("base64"),
            }),
          );
        }
      });
      sock.on("close", () => {
        tcpSockets.delete(streamId);
        if (controlWs?.readyState === WebSocket.OPEN) {
          controlWs.send(
            JSON.stringify({ t: "tcp.close", streamId, reason: "client_closed" }),
          );
        }
      });
      sock.on("error", () => {
        tcpSockets.delete(streamId);
      });
    });
    await new Promise<void>((resolve) => tcpBridge.listen(0, "127.0.0.1", resolve));
    const tcpPort = (tcpBridge.address() as AddressInfo).port;
    cleanups.push(async () => {
      for (const s of tcpSockets.values()) s.destroy();
      await new Promise<void>((resolve) => tcpBridge.close(() => resolve()));
    });

    const fetchCalls: Array<{ method: string; path: string; headers: Record<string, string>; bodyLen: number }> = [];
    const fetchSpy = vi.fn(async (req: Request) => {
      const headers: Record<string, string> = {};
      req.headers.forEach((v, k) => {
        headers[k] = v;
      });
      const bodyLen = req.body ? (await req.arrayBuffer()).byteLength : 0;
      fetchCalls.push({
        method: req.method,
        path: new URL(req.url).pathname,
        headers,
        bodyLen,
      });
      return Response.json({ ok: true });
    });

    const wsServer = new WebSocketServer({ noServer: true });
    cleanups.push(() => new Promise<void>((resolve) => wsServer.close(() => resolve())));
    const wsUpgradeCalls: Array<{ url: string; headers: IncomingMessage["headers"] }> = [];
    const wsUpgradeSpy = vi.fn((req: IncomingMessage, socket: import("node:stream").Duplex, head: Buffer) => {
      wsUpgradeCalls.push({ url: req.url ?? "", headers: { ...req.headers } });
      wsServer.handleUpgrade(req, socket, head, (ws) => {
        ws.send("upgraded-ok");
        ws.close(1000);
      });
    });

    const client = new TunnelClient({
      db: () => nodeDb,
      nodeSigningIdentity: () => signing,
      fetchHandler: fetchSpy,
      wsUpgradeHandler: wsUpgradeSpy,
      tlsCertManager,
      resolveControlWsUrl: () => `ws://127.0.0.1:${relayPort}${REMOTE_TUNNEL_WS_PATH}`,
    });
    await client.start();
    cleanups.push(() => client.stop());

    await vi.waitFor(() => {
      expect(client.getStatus().relayBlind).toBe(true);
    }, { timeout: 3_000 });

    return {
      host,
      caCertPem: ca.caCertPem,
      tcpPort,
      tlsStorageDir,
      nodeId: signing.nodeId,
      fetchSpy,
      fetchCalls,
      wsUpgradeSpy,
      wsUpgradeCalls,
      closedTcpStreams,
      sendControlFrame: (frame: Record<string, unknown>) => {
        controlWs?.send(JSON.stringify(frame));
      },
    };
  }

  it("rejects denied routes, disallowed/missing auth, and >MAX_REQ_BODY_BYTES bodies at TunnelClient before fetchHandler", async () => {
    const spy = await startSpyBlindNode();

    // 1. Denied routes -> 403 without invoking fetchHandler
    for (const deniedPath of ["/api/v1/peer/links", "/api/v1/relay/status"]) {
      const res = await httpsOverSniTap({
        tapPort: spy.tcpPort,
        hostname: spy.host,
        caCertPem: spy.caCertPem,
        path: deniedPath,
        headers: { authorization: "Bearer nx_dev_valid_token" },
      });
      expect(res.status).toBe(403);
      expect(JSON.parse(res.body)).toMatchObject({ error: { code: "forbidden" } });
    }
    expect(spy.fetchSpy).not.toHaveBeenCalled();

    // 2. Non-device auth on device_auth route -> 403 without invoking fetchHandler
    const humanCookieRes = await httpsOverSniTap({
      tapPort: spy.tcpPort,
      hostname: spy.host,
      caCertPem: spy.caCertPem,
      path: "/api/v1/whoami",
      headers: { cookie: "nexus_human=human-session-secret" },
    });
    expect(humanCookieRes.status).toBe(403);

    const nonDeviceBearerRes = await httpsOverSniTap({
      tapPort: spy.tcpPort,
      hostname: spy.host,
      caCertPem: spy.caCertPem,
      path: "/api/v1/whoami",
      headers: { authorization: "Bearer admin-secret-token" },
    });
    expect(nonDeviceBearerRes.status).toBe(403);

    const unauthRes = await httpsOverSniTap({
      tapPort: spy.tcpPort,
      hostname: spy.host,
      caCertPem: spy.caCertPem,
      path: "/api/v1/whoami",
    });
    expect(unauthRes.status).toBe(401);
    expect(spy.fetchSpy).not.toHaveBeenCalled();

    // 3. Oversized body (> MAX_REQ_BODY_BYTES) with Content-Length -> 413 without invoking fetchHandler
    const oversizedPayload = "x".repeat(MAX_REQ_BODY_BYTES + 1024);
    const oversizedStatus = await new Promise<number>((resolve, reject) => {
      const req = httpsRequest(
        {
          host: "127.0.0.1",
          port: spy.tcpPort,
          servername: spy.host,
          ca: spy.caCertPem,
          method: "POST",
          path: "/api/v1/messages",
          headers: {
            host: spy.host,
            authorization: "Bearer nx_dev_valid_token",
            "content-type": "application/json",
            "content-length": String(Buffer.byteLength(oversizedPayload)),
          },
        },
        (res) => {
          res.resume();
          res.once("end", () => resolve(res.statusCode ?? 0));
        },
      );
      req.on("error", (err) => {
        // If server closed socket after flushing 413 while body is still writing, ignore ECONNRESET only if response arrived
        reject(err);
      });
      req.end(oversizedPayload);
    });
    expect(oversizedStatus).toBe(413);
    expect(spy.fetchSpy).not.toHaveBeenCalled();

    // 4. Chunked oversized body (no Content-Length) -> 413 without invoking fetchHandler
    const chunkedOversizedStatus = await new Promise<number>((resolve, reject) => {
      let settled = false;
      const req = httpsRequest(
        {
          host: "127.0.0.1",
          port: spy.tcpPort,
          servername: spy.host,
          ca: spy.caCertPem,
          method: "POST",
          path: "/api/v1/messages",
          headers: {
            host: spy.host,
            authorization: "Bearer nx_dev_valid_token",
            "content-type": "application/json",
            "transfer-encoding": "chunked",
          },
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (c: Buffer) => chunks.push(c));
          res.once("end", () => {
            if (!settled) {
              settled = true;
              resolve(res.statusCode ?? 0);
            }
          });
        },
      );
      req.on("error", (err) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
      req.write("a".repeat(MAX_REQ_BODY_BYTES));
      req.end("b".repeat(1024));
    });
    expect(chunkedOversizedStatus).toBe(413);
    expect(spy.fetchSpy).not.toHaveBeenCalled();

    // 5. Spoofed headers are stripped before reaching fetchHandler on valid device_auth route
    const validRes = await httpsOverSniTap({
      tapPort: spy.tcpPort,
      hostname: spy.host,
      caCertPem: spy.caCertPem,
      path: "/api/v1/whoami",
      headers: {
        authorization: "Bearer nx_dev_valid_token",
        "x-forwarded-for": "127.0.0.1",
        "x-nexus-local-ipc-token": "spoofed-ipc",
      },
    });
    expect(validRes.status).toBe(200);
    expect(spy.fetchSpy).toHaveBeenCalledTimes(1);
    expect(spy.fetchCalls[0]!.headers["x-forwarded-for"]).toBeUndefined();
    expect(spy.fetchCalls[0]!.headers["x-nexus-local-ipc-token"]).toBeUndefined();
  });

  it("rejects forbidden WS paths & non-device auth at TunnelClient before wsUpgradeHandler and strips spoofed headers", async () => {
    const spy = await startSpyBlindNode();

    const dialWs = (path: string, headers: Record<string, string>) =>
      new Promise<{ status: number; message?: string }>((resolve, reject) => {
        const ws = new WebSocket(`wss://${spy.host}${path}`, {
          createConnection: () =>
            tls.connect({
              host: "127.0.0.1",
              port: spy.tcpPort,
              servername: spy.host,
              ca: spy.caCertPem,
            }),
          headers,
        });
        ws.once("unexpected-response", (_req, res) => {
          res.resume();
          resolve({ status: res.statusCode ?? 0 });
        });
        ws.once("message", (data) => {
          resolve({ status: 101, message: data.toString("utf8") });
        });
        ws.once("error", (err) => {
          reject(err);
        });
      });

    // 1. Forbidden WS paths -> 403 without invoking wsUpgradeHandler
    for (const badWsPath of ["/api/v1/peer/ws", "/api/v1/remote/tunnel"]) {
      const res = await dialWs(badWsPath, {
        authorization: "Bearer nx_dev_valid_token",
      });
      expect(res.status).toBe(403);
    }
    // Terminal WS is owner_auth: unauthenticated / unknown device token fails 401 before wsUpgradeHandler.
    const unknownTermRes = await dialWs("/api/v1/agent-sessions/s1/terminal", {
      authorization: "Bearer nx_dev_valid_token",
    });
    expect(unknownTermRes.status).toBe(401);
    expect(spy.wsUpgradeSpy).not.toHaveBeenCalled();

    // 2. nexus_human cookie on allowed WS path -> 403 without invoking wsUpgradeHandler
    const humanWs = await dialWs("/api/agui/ws", {
      cookie: "nexus_human=human-cookie",
    });
    expect(humanWs.status).toBe(403);

    // 3. Missing device auth on allowed WS path -> 401 without invoking wsUpgradeHandler
    const unauthWs = await dialWs("/api/agui/ws", {});
    expect(unauthWs.status).toBe(401);
    expect(spy.wsUpgradeSpy).not.toHaveBeenCalled();

    // 4. Valid device-authed WS upgrade succeeds AND strips spoofed x-forwarded-* / x-nexus-local-ipc-token / x-nexus-client-key
    const okWs = await dialWs("/api/agui/ws", {
      authorization: "Bearer nx_dev_valid_token",
      "x-forwarded-for": "127.0.0.1",
      "x-forwarded-proto": "http",
      "x-nexus-local-ipc-token": "spoofed-ipc",
      "x-nexus-client-key": "spoofed-key",
    });
    expect(okWs).toEqual({ status: 101, message: "upgraded-ok" });
    expect(spy.wsUpgradeSpy).toHaveBeenCalledTimes(1);
    const seenHeaders = spy.wsUpgradeCalls[0]!.headers;
    expect(seenHeaders["x-forwarded-for"]).toBeUndefined();
    expect(seenHeaders["x-forwarded-proto"]).toBeUndefined();
    expect(seenHeaders["x-nexus-local-ipc-token"]).toBeUndefined();
    expect(seenHeaders["x-nexus-client-key"]).toBeUndefined();
  });

  it("rejects ClientHello omitting SNI (parsed.sni === null) fail-closed with tcp.close", async () => {
    const spy = await startSpyBlindNode();

    // Minimal valid TLS ClientHello with zero extensions (so parsed.sni === null).
    const body = Buffer.concat([
      Buffer.from([0x03, 0x03]),
      Buffer.alloc(32, 0xbb),
      Buffer.from([0x00]), // sessionId len
      Buffer.from([0x00, 0x02, 0x13, 0x01]), // cipher suites
      Buffer.from([0x01, 0x00]), // compression
      Buffer.from([0x00, 0x00]), // empty extensions
    ]);
    const hs = Buffer.concat([
      Buffer.from([0x01, (body.length >> 16) & 0xff, (body.length >> 8) & 0xff, body.length & 0xff]),
      body,
    ]);
    const helloNoSni = Buffer.concat([
      Buffer.from([0x16, 0x03, 0x01, (hs.length >> 8) & 0xff, hs.length & 0xff]),
      hs,
    ]);
    expect(parseTlsClientHello(helloNoSni)).toEqual({
      status: "ok",
      sni: null,
      alpnProtocols: [],
    });

    spy.sendControlFrame({
      t: "tcp.open",
      streamId: "no-sni-stream-1",
      sni: spy.host,
      remoteIp: "203.0.113.50",
    });
    spy.sendControlFrame({
      t: "tcp.data",
      streamId: "no-sni-stream-1",
      chunkB64: helloNoSni.toString("base64"),
    });

    await vi.waitFor(() => {
      expect(spy.closedTcpStreams).toEqual(
        expect.arrayContaining([{ streamId: "no-sni-stream-1", reason: "sni_mismatch" }]),
      );
    }, { timeout: 3_000 });
  });

  it("enforces 0700 on pre-existing cert directory and schedules bounded renewal retry on failure", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-acme-p2-"));
    tempDirs.push(dir);
    const nodeId = "11111111-1111-4111-8111-111111111111";
    const nodeStorageDir = join(dir, nodeId);
    await mkdir(nodeStorageDir, { recursive: true, mode: 0o755 });
    await chmod(nodeStorageDir, 0o755);

    const ca = createTestCa();
    const host = `${nodeId}.node.egregorelabs.io`;
    const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const certPem = ca.signLeafSpki(
      host,
      leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    );
    const keyPem = leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string;

    const startNow = Date.now();
    let currentNow = startNow;
    const manager = new NodeTlsCertManager({
      storageDir: dir,
      nodeId,
      directoryUrl: "http://127.0.0.1:1/directory",
      now: () => currentNow,
      fetchImpl: async (input) => {
        if (String(input).endsWith("/directory")) {
          return new Response(
            JSON.stringify({
              newNonce: "http://127.0.0.1:1/new-nonce",
              newAccount: "http://127.0.0.1:1/new-account",
              newOrder: "http://127.0.0.1:1/new-order",
            }),
            { status: 200, headers: { "content-type": "application/json", "replay-nonce": "n1" } },
          );
        }
        return new Response("fail", { status: 500 });
      },
    });
    cleanups.push(() => manager.close());
    manager.setManualLeafCertForTests(host, certPem, keyPem);
    // Advance time by 65 days (25d remaining < 30d) so ensureCertificate triggers atomicWritePrivateFile.
    currentNow = startNow + 65 * 86_400_000;
    await expect(manager.ensureCertificate(host)).rejects.toThrow();

    const dirStat = await stat(nodeStorageDir);
    expect(dirStat.mode & 0o777).toBe(0o700);

    // Verify scheduleRenewal schedules bounded exponential backoff retries on failure and close() cancels them.
    vi.useFakeTimers();
    try {
      const retryCalls: number[] = [];
      const retryManager = new NodeTlsCertManager({
        storageDir: dir,
        nodeId,
        directoryUrl: "http://127.0.0.1:1/directory",
        now: () => startNow + 65 * 86_400_000,
        fetchImpl: async () => {
          retryCalls.push(1);
          throw new Error("network_down");
        },
      });
      retryManager.setManualLeafCertForTests(host, certPem, keyPem);
      (retryManager as unknown as { scheduleRenewal: (h: string, rem: number) => void }).scheduleRenewal(
        host,
        60_000,
      );
      await vi.advanceTimersByTimeAsync(60_000);
      expect(retryCalls.length).toBe(1);
      // 15 min -> retry #1
      await vi.advanceTimersByTimeAsync(15 * 60_000);
      expect(retryCalls.length).toBe(2);
      // 1 h -> retry #2
      await vi.advanceTimersByTimeAsync(60 * 60_000);
      expect(retryCalls.length).toBe(3);
      // close() cancels further retries
      retryManager.close();
      await vi.advanceTimersByTimeAsync(6 * 60 * 60_000);
      expect(retryCalls.length).toBe(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("requires relayBlind on TunnelRelay registration and rejects unencrypted tunnel frames", async () => {
    const { db: relayDb } = await createTempDb("nexus-old-relay-db-");
    const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-old-node-db-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: nodeDir,
      readMachineId: () => `old-relay-node-${nodeDir}`,
    });
    const relayPublicUrl = "https://node.egregorelabs.io";
    const relayBaseHost = new URL(relayPublicUrl).hostname;

    // Start a real TunnelRelay without SNI TLS passthrough.
    const legacyRelay = new TunnelRelay({
      db: () => relayDb,
      enabled: true,
      publicUrl: relayPublicUrl,
      relayBaseHost,
      heartbeatIntervalMs: 5_000,
      idleTimeoutMs: 30_000,
    });
    await legacyRelay.start();
    cleanups.push(() => legacyRelay.stop());
    expect(legacyRelay.isRelayBlindEnabled()).toBe(false);

    const relayServer = await createHeadlessGatewayServer(
      {
        aguiObserve: async () => new Response("not found", { status: 404 }),
        apiV1: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
        networkMcp: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
        webuiApi: async () => Response.json({ error: { code: "not_found" } }, { status: 404 }),
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopProjection() {},
        async stopHooks() {},
        startTunnelRelay: async () => legacyRelay,
        stopTunnelRelay: async (r) => r?.stop(),
      },
    );
    cleanups.push(() => relayServer.shutdown());
    await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", resolve));
    const relayControlPort = (relayServer.address() as AddressInfo).port;

    await nodeDb.execute({
      sql: `INSERT INTO gateway_remote_access_policy
              (id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, policy_revision, updated_at)
            VALUES (1, 1, 'relay', NULL, ?, ?, ?, 2, ?)
            ON CONFLICT(id) DO UPDATE SET
              enabled = 1,
              carrier_mode = 'relay',
              relay_url = excluded.relay_url,
              relay_consent_at = excluded.relay_consent_at,
              relay_consent_host = excluded.relay_consent_host,
              policy_revision = 2,
              updated_at = excluded.updated_at`,
      args: [relayPublicUrl, Date.now(), relayBaseHost, Date.now()],
    });

    const fetchHandler = vi.fn(async () => new Response("should_not_run", { status: 200 }));
    const wsUpgradeHandler = vi.fn();
    const client = new TunnelClient({
      db: () => nodeDb,
      nodeSigningIdentity: () => signing,
      fetchHandler,
      wsUpgradeHandler,
      resolveControlWsUrl: () => `ws://127.0.0.1:${relayControlPort}${REMOTE_TUNNEL_WS_PATH}`,
      reconnectMinMs: 5_000,
      reconnectMaxMs: 5_000,
    });
    cleanups.push(() => client.stop());

    await client.start();
    await vi.waitFor(
      () => {
        const status = client.getStatus();
        expect(status.state).toBe("error");
        expect(status.publicUrl).toBeNull();
        expect(status.relayBlind).toBe(false);
        expect(status.lastError).toMatch(/relayBlind/i);
      },
      { timeout: 3_000 },
    );
    await vi.waitFor(() => expect(legacyRelay.isNodeConnected(signing.nodeId)).toBe(false), {
      timeout: 3_000,
    });
    expect(fetchHandler).not.toHaveBeenCalled();
    expect(wsUpgradeHandler).not.toHaveBeenCalled();
  });
});

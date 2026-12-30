// @vitest-environment node
import { generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import { once } from "node:events";
import type { IncomingMessage } from "node:http";
import { request as httpsRequest } from "node:https";
import type { AddressInfo } from "node:net";
import * as tls from "node:tls";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket, { WebSocketServer } from "ws";

import { makeDispatch } from "../../routes/api/v1/$";
import { makeGetLoginHandler, makeLoginHandler } from "../httpApi/login";
import { issueOperatorBearerToken } from "../identity/bearer";
import { registerHuman } from "../identity/human";
import {
  createHeadlessGatewayServer,
  handleHeadlessGatewayRequest,
  type HeadlessGatewayDispatchers,
} from "../gateway/headless";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { createPeerRelayMember } from "../peer/store";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Buffer,
} from "../devices/crypto";
import { DeviceSessionHub } from "../devices/sessionHub";
import {
  readRemoteAccessPolicy,
  updateRemoteAccessPolicy,
} from "../devices/store";
import { resolveAllowedWebAuthnOrigins, resolveEffectivePublicUrl } from "../devices/routes";
import {
  buildTunnelPublicUrl,
  canonicalTunnelRegisterStatement,
  canonicalTunnelRotateStatement,
  extractTunnelNodeId,
  isAllowedTunnelHttpRoute,
  isAllowedTunnelWsPath,
  REMOTE_TUNNEL_WS_PATH,
} from "./tunnelProtocol";
import { TunnelRelay } from "./tunnelRelay";
import { TunnelClient } from "./tunnelClient";
import { NodeTlsCertManager } from "./acmeTlsAlpn01";
import { seedSignedUpOwner } from "../../test/ownerFixture";
import { expectIdleLens, expectLensRoundtrip, largeBundle, startLensFixture } from "../../test/lensFixture";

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

interface HttpOverRelayResponse {
  status: number;
  headers: IncomingMessage["headers"];
  body: string;
}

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
  let b =
    typeof val === "number"
      ? Buffer.from(
          val.toString(16).padStart(2, "0").length % 2
            ? "0" + val.toString(16)
            : val.toString(16),
          "hex",
        )
      : Buffer.from(val);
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
    derExplicit(3, derSeq(derSeq(derOid("2.5.29.19"), derBool(true), derOctet(derSeq(derBool(true)))))),
  );
  const sig = cryptoSign("sha256", tbs, caKeys.privateKey);
  const caCertPem = derToPem("CERTIFICATE", derSeq(tbs, ECDSA_SHA256_ALG, derBitStr(sig)));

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

function httpOverRelay(options: {
  port: number;
  hostHeader: string;
  caCertPem: string;
  method?: string;
  path: string;
  headers?: Record<string, string>;
  body?: string;
}): Promise<HttpOverRelayResponse> {
  return new Promise((resolve, reject) => {
    const req = httpsRequest(
      {
        hostname: "127.0.0.1",
        port: options.port,
        servername: options.hostHeader,
        ca: options.caCertPem,
        method: options.method ?? "GET",
        path: options.path,
        headers: {
          ...options.headers,
          host: options.hostHeader,
        },
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => {
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: (res.headers["content-encoding"] === "gzip"
              ? gunzipSync(Buffer.concat(chunks))
              : Buffer.concat(chunks)).toString("utf8"),
          });
        });
        res.on("error", reject);
      },
    );
    req.on("error", reject);
    if (options.body !== undefined) {
      req.write(options.body);
    }
    req.end();
  });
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

async function createWebconsoleFixtureDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "nexus-webconsole-dist-"));
  tempDirs.push(dir);
  await mkdir(join(dir, "assets"), { recursive: true });
  await writeFile(
    join(dir, "index.html"),
    '<!doctype html><html><head><script src="/nexus-mark.js"></script></head><body><div id="root">Nexus Login</div></body></html>',
  );
  await writeFile(join(dir, "nexus-mark.js"), "window.__NEXUS_MARK__=true;");
  await writeFile(join(dir, "assets", "app.js"), "console.log('nexus');");
  const outsideFile = join(dir, "..", `outside-secret-${Date.now()}.txt`);
  await writeFile(outsideFile, "TOP_SECRET");
  cleanups.push(() => rm(outsideFile, { force: true }));
  await symlink(outsideFile, join(dir, "assets", "leak.txt"));
  return dir;
}

async function startTwoServerTunnelHarness(options: {
  relayPublicUrl?: string;
  requireToken?: boolean;
  observeHandler?: (req: Request) => Promise<Response>;
  webuiApiHandler?: (req: Request) => Promise<Response>;
  messagePostSend?: () => Promise<{ messageId: string; fanout: number }>;
} = {}) {
  const { db: relayDb } = await createTempDb("nexus-t957-relay-");
  const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-t957-node-");
  const webDistDir = await createWebconsoleFixtureDir();

  // Seed a minimal agent/runtime for WS & auth testing on the node.
  await seedTestIdentity(nodeDb, { agentId: "a_triage", name: "triage", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
  await seedTestRuntime(nodeDb, { runtimeId: "r_triage", agentId: "a_triage", sessionId: "s_triage", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });

  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: nodeDir,
    readMachineId: () => `t957-node-machine-${nodeDir}`,
  });

  const relayPublicUrl = options.relayPublicUrl ?? "https://node.egregorelabs.io";
  const relayBaseHost = new URL(relayPublicUrl).hostname;

  const tunnelRelay = new TunnelRelay({
    db: () => relayDb,
    enabled: true,
    requireToken: options.requireToken,
    publicUrl: relayPublicUrl,
    relayBaseHost,
    sniListenPort: 0,
    sniListenHost: "127.0.0.1",
    heartbeatIntervalMs: 5_000,
    idleTimeoutMs: 30_000,
  });
  await tunnelRelay.start();
  const sniPort = tunnelRelay.sniListenAddress()!.port;
  const subdomainHost = `${signing.nodeId}.${relayBaseHost}`;
  const tlsStorageDir = join(nodeDir, "remote-tls");
  const tlsCertManager = new NodeTlsCertManager({
    storageDir: tlsStorageDir,
    nodeId: signing.nodeId,
    pollIntervalMs: 15,
  });
  cleanups.push(() => tlsCertManager.close());
  const ca = createTestCa();
  const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
  tlsCertManager.setManualLeafCertForTests(
    subdomainHost,
    ca.signLeafSpki(
      subdomainHost,
      leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    ),
    leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string,
  );

  const relayDispatchers: HeadlessGatewayDispatchers = {
    aguiObserve: async () => new Response("not found", { status: 404 }),
    apiV1: async () => Response.json({ error: { code: "not_found", message: "relay only" } }, { status: 404 }),
    networkMcp: async () => Response.json({ error: { code: "not_found", message: "relay only" } }, { status: 404 }),
    webuiApi: async () => Response.json({ error: { code: "not_found", message: "relay only" } }, { status: 404 }),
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
  const relayPort = (relayServer.address() as AddressInfo).port;
  const relayHttpUrl = `http://127.0.0.1:${relayPort}`;

  let relayToken: string | undefined;
  if (options.requireToken) {
    const created = await createPeerRelayMember(relayDb, { label: "node-1" });
    relayToken = created.token;
  }

  let tunnelClient!: TunnelClient;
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
    verifyLocalOperatorToken: async (tok) => tok === "nx_op_tunnel_harness",
    ...(options.messagePostSend ? { messagePost: { send: options.messagePostSend } } : {}),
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
      headers.set("x-nexus-operator-token", "nx_op_tunnel_harness");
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
    aguiObserve: options.observeHandler ?? (async () => new Response("data: {}\n\n", {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    })),
    apiV1: (req) => rawNodeDispatch(req),
    networkMcp: async () => Response.json({ ok: true }),
    webuiApi: async (req) => {
      const path = new URL(req.url).pathname;
      if (path === "/api/login") {
        return req.method.toUpperCase() === "POST"
          ? postLoginHandler(req)
          : getLoginHandler(req);
      }
      if (options.webuiApiHandler) {
        return options.webuiApiHandler(req);
      }
      return Response.json({ error: { code: "not_found", message: "not found" } }, { status: 404 });
    },
  };

  const nodeServer = await createHeadlessGatewayServer(nodeDispatchers, {
    async startHooks() { return undefined; },
    async startProjection() {},
    async stopProjection() {},
    async stopHooks() {},
    webconsoleStatic: { distDir: webDistDir },
    startTunnelClient: async ({ fetchHandler, wsUpgradeHandler }) => {
      tunnelClient = new TunnelClient({
        db: () => nodeDb,
        nodeSigningIdentity: () => signing,
        fetchHandler,
        wsUpgradeHandler,
        relayToken,
        tlsCertManager,
        resolveControlWsUrl: () => `ws://127.0.0.1:${relayPort}${REMOTE_TUNNEL_WS_PATH}`,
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
  const nodePort = (nodeServer.address() as AddressInfo).port;

  const openWs = (path: string, wsOptions: WebSocket.ClientOptions = {}) =>
    new WebSocket(`wss://${subdomainHost}${path}`, {
      ...wsOptions,
      createConnection: () =>
        tls.connect({
          host: "127.0.0.1",
          port: sniPort,
          servername: subdomainHost,
          ca: ca.caCertPem,
        }),
      headers: {
        host: subdomainHost,
        ...(wsOptions.headers ?? {}),
      },
    });

  return {
    relayDb,
    relayServer,
    relayPort,
    sniPort,
    caCertPem: ca.caCertPem,
    openWs,
    relayHttpUrl,
    relayPublicUrl,
    relayBaseHost,
    tunnelRelay,
    nodeDb,
    nodeDir,
    nodeServer,
    nodePort,
    nodeDispatch,
    postLoginHandler,
    signing,
    tunnelClient: () => tunnelClient,
    webDistDir,
    expectedPublicUrl: buildTunnelPublicUrl(relayPublicUrl, signing.nodeId),
    subdomainHost,
  };
}

describe("Relay-Agnostic Outbound Reverse Tunnel", () => {
  it("negotiates a cache scope on the authenticated Lens pong and keeps it on reconnect", async () => {
    const h = await startTwoServerTunnelHarness();
    await h.nodeDispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
      method: "PUT", headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: true, carrierMode: "relay", relayUrl: h.relayPublicUrl, relayConsentAccepted: true }),
    }));
    await vi.waitFor(() => expect(h.tunnelClient().getStatus().state).toBe("connected"), { timeout: 3000 });
    const lens = await startLensFixture(h.nodeDb, h.nodeDir);
    cleanups.push(lens.stop);
    async function join() {
      const ws = h.openWs("/lens/socket", {
        headers: { origin: h.expectedPublicUrl, cookie: lens.cookie },
      });
      cleanups.push(() => ws.terminate());
      await once(ws, "open");
      const reply = once(ws, "message");
      ws.send(JSON.stringify({ type: "ping", connectionId: "a1".repeat(16),
        previousClose: { code: 1006, cause: "socket" }, replica: 1 }));
      const pong = JSON.parse((await reply)[0].toString());
      expect(pong.type).toBe("pong");
      expect(typeof pong.cacheKey === "string" && /^[a-f0-9]{64}$/.test(pong.cacheKey)).toBe(true);
      const heartbeat = once(ws, "message");
      ws.send(JSON.stringify({ type: "ping", replica: 1 }));
      expect(JSON.parse((await heartbeat)[0].toString())).toEqual({ type: "pong" });
      return pong.cacheKey;
    }
    const first = await join();
    expect((await join()) === first).toBe(true);
  });
  it("traces Lens sends at the owning Gateway without logging payloads or changing frames", async () => {
    const h = await startTwoServerTunnelHarness();
    await h.nodeDispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
      method: "PUT", headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: true, carrierMode: "relay", relayUrl: h.relayPublicUrl, relayConsentAccepted: true }),
    }));
    await vi.waitFor(() => expect(h.tunnelClient().getStatus().state).toBe("connected"), { timeout: 3000 });
    const lens = await startLensFixture(h.nodeDb, h.nodeDir);
    cleanups.push(lens.stop);
    const ws = h.openWs("/lens/socket", {
      headers: { origin: h.expectedPublicUrl, cookie: lens.cookie },
    });
    cleanups.push(() => ws.terminate());
    await expectLensRoundtrip(ws);
    const info = vi.spyOn(console, "info").mockImplementation(() => {});
    cleanups.push(() => { info.mockRestore(); });
    const traceId = "abcd1234".repeat(4);
    const frame = {
      type: "invoke", id: "21", command: "nexus.prompt", traceId, tapAt: 11, socketAt: 12,
      args: { text: "fixture-only" },
    };
    const roundTrip = async (request: unknown, binary = false) => {
      const reply = once(ws, "message");
      const message = JSON.stringify(request);
      ws.send(message, { binary });
      const [data, receivedBinary] = await reply;
      expect(data.toString()).toBe(message);
      expect(receivedBinary).toBe(binary);
    };
    await roundTrip({ ...frame, command: "nexus.members" });
    await roundTrip({ ...frame, traceId: "not a trace" });
    await roundTrip({ ...frame, traceId: undefined, args: { traceId } });
    await roundTrip(frame, true);
    expect(info).not.toHaveBeenCalled();
    const before = Date.now();
    await roundTrip(frame);
    expect(info).toHaveBeenCalledTimes(1);
    const receipt = JSON.parse(info.mock.calls[0]![0]);
    expect(receipt).toEqual({ tag: "lens-send", hop: "gateway", traceId, at: expect.any(Number), forwardAt: expect.any(Number) });
    expect(receipt.at).toBeGreaterThanOrEqual(before);
    expect(receipt.forwardAt).toBeGreaterThanOrEqual(receipt.at);
    expect(receipt.forwardAt).toBeLessThanOrEqual(Date.now());
    // The longest header still fits the prefix budget. A broken log sink
    // cannot stop this send or prevent the following policy check.
    info.mockImplementationOnce(() => { throw Error("log sink unavailable"); });
    await roundTrip({ ...frame, id: "9007199254740991", command: "sessions.send_message" });
    expect(info).toHaveBeenCalledTimes(2);
    info.mockClear();
    await h.nodeDb.execute("UPDATE gateway_device_sessions SET expires_at=0");
    const closed = once(ws, "close");
    ws.send(JSON.stringify(frame));
    await closed;
    expect(info).toHaveBeenCalledTimes(1);
    expect(JSON.parse(info.mock.calls[0]![0])).toEqual({
      tag: "lens-send", hop: "gateway", traceId, at: expect.any(Number), rejected: true,
    });
  });

  it("routes Lens through the owning Gateway, never the webconsole fallback", async () => {
    const h = await startTwoServerTunnelHarness();
    await h.nodeDispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
      method: "PUT", headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: true, carrierMode: "relay", relayUrl: h.relayPublicUrl, relayConsentAccepted: true }),
    }));
    await vi.waitFor(() => expect(h.tunnelClient().getStatus().state).toBe("connected"), { timeout: 3000 });
    const lens = await startLensFixture(h.nodeDb, h.nodeDir);
    cleanups.push(lens.stop);
    const get = (path: string, headers: Record<string, string> = {}) =>
      httpOverRelay({ hostHeader: h.subdomainHost, port: h.sniPort, caCertPem: h.caCertPem, path, headers });
    expect(await get("/lens/")).toMatchObject({
      status: 303, headers: { location: "/login?mode=device&returnTo=%2Flens%2F" },
    });
    expect((await get("/lens/assets/app.js")).status).toBe(401);
    expect((await get("/lens/", { cookie: "nexus_human=other" })).status).toBe(403);
    const cookie = lens.cookie;
    expect((await get("/lens/socket", { cookie })).status).toBe(403);
    expect((await get("/lens/", { authorization: "Bearer nx_op_test" })).status).toBe(403);
    expect((await get("/lens/../lens/", { cookie })).status).toBe(403);
    expect((await get("/lens/", { cookie, origin: "https://other.example" })).status).toBe(403);
    expect(lens.requests).toHaveLength(0);
    expect(await get("/lens/", { cookie })).toMatchObject({
      status: 200, body: "/lens/", headers: { "cache-control": "private, no-store" },
    });
    const asset = await get("/lens/assets/app.js?cache=1", { cookie });
    expect(asset).toMatchObject({ status: 200, body: "/lens/assets/app.js" });
    expect(asset.headers["cache-control"]).toContain("no-store");
    expect(asset.headers["set-cookie"]).toBeUndefined();
    const connectLens = () => h.openWs("/lens/socket", {
      autoPong: false,
      headers: { origin: h.expectedPublicUrl, cookie },
    });
    await expectIdleLens(connectLens, true);
    expect(lens.requests).toHaveLength(3);
    for (const { headers } of lens.requests) {
      expect(headers.host).toBe("localhost");
      expect(headers.cookie ?? headers.authorization ?? headers.origin).toBeUndefined();
    }
    const head = await httpOverRelay({
      hostHeader: h.subdomainHost, port: h.sniPort, caCertPem: h.caCertPem, path: "/lens/assets/app.js", method: "HEAD", headers: { cookie },
    });
    expect(head).toMatchObject({ status: 200, body: "" });
    expect(lens.requests.at(-1)?.method).toBe("HEAD");
    const post = await httpOverRelay({
      hostHeader: h.subdomainHost, port: h.sniPort, caCertPem: h.caCertPem, path: "/lens/", method: "POST", headers: { cookie },
    });
    expect(post.status).toBe(403);
    expect(lens.requests).toHaveLength(4);
    const plain = await get("/lens/assets/bundle.js", { cookie, "accept-encoding": "gzip;q=0" });
    expect(plain.headers["content-encoding"]).toBeUndefined();
    expect(plain.body.length).toBe(largeBundle.length);
    expect(plain.body).toBe(largeBundle);
    const zipped = await get("/lens/assets/bundle.js", { cookie, "accept-encoding": "gzip, br" });
    expect(zipped.headers["content-encoding"]).toBe("gzip");
    expect(zipped.headers["content-length"]).toBeUndefined();
    expect(zipped.body).toBe(largeBundle);
    expect((await get("/lens/assets/mobile-ABcd89_r.js", { cookie })).headers["cache-control"])
      .toBe("private, max-age=31536000, immutable");
    expect((await get("/lens/assets/mobile-ABcd89_r.js")).headers["cache-control"]).toContain("no-store");
    vi.stubEnv("LENS_MOBILE_SOCKET", "relative.sock");
    const offline = await get("/lens/", { cookie });
    expect(offline.status).toBe(503);
    expect(offline.body).toContain('<link rel="icon" href="data:image/svg+xml,');
    expect(offline.body).toContain('<img src="/lens-1c-i.png"');
    expect((await fetch(`http://127.0.0.1:${h.nodePort}/lens/`, { headers: { cookie } })).status).toBe(404);
  });

  it("validates tunnelProtocol helpers, Option A subdomain routing, and WS/HTTP path guards", () => {
    const nodeId = "74b636d3-9bbe-587f-8484-5d5ff381b070";
    expect(buildTunnelPublicUrl("https://node.egregorelabs.io", nodeId)).toBe(
      `https://${nodeId}.node.egregorelabs.io`,
    );
    expect(buildTunnelPublicUrl("wss://relay.example.com:8443", nodeId)).toBe(
      `https://${nodeId}.relay.example.com:8443`,
    );
    expect(
      extractTunnelNodeId(
        { headers: { host: `${nodeId.toUpperCase()}.node.egregorelabs.io` } },
        "node.egregorelabs.io",
      ),
    ).toBe(nodeId);
    expect(
      extractTunnelNodeId(
        { headers: { host: "not-a-uuid.node.egregorelabs.io" } },
        "node.egregorelabs.io",
      ),
    ).toBeUndefined();

    expect(isAllowedTunnelWsPath("/api/agui/ws")).toBe(true);
    expect(isAllowedTunnelWsPath("/api/v1/agent-sessions/s_1/events")).toBe(true);
    expect(isAllowedTunnelWsPath("/api/v1/agents/a_1/acp")).toBe(false);
    expect(isAllowedTunnelWsPath("/api/v1/peer/ws")).toBe(false);
    expect(isAllowedTunnelWsPath("/api/v1/peer/relay")).toBe(false);
    expect(isAllowedTunnelWsPath(REMOTE_TUNNEL_WS_PATH)).toBe(false);

    expect(isAllowedTunnelHttpRoute("GET", "/api/v1/relay/members")).toBe(false);
    expect(isAllowedTunnelHttpRoute("GET", "/api/v1/relay")).toBe(false);
    expect(isAllowedTunnelHttpRoute("GET", REMOTE_TUNNEL_WS_PATH)).toBe(false);
    expect(isAllowedTunnelHttpRoute("POST", "/api/login")).toBe(false);
    expect(isAllowedTunnelHttpRoute("GET", "/api/login")).toBe(true);
    expect(isAllowedTunnelHttpRoute("GET", "/api/v1/members")).toBe(true);
  });

  it("defaults untouched remote access to carrierMode 'relay' with default relay URL and chosenAt=null, requires consent for relay, and allows explicit direct or self-hosted relay", async () => {
    const { dir, db } = await createTempDb("nexus-t957-default-relay-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `default-relay-${dir}`,
    });
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      verifyLocalOperatorToken: async (token) => token === "nx_op_test_default_relay",
      nodeSigningIdentity: () => signing,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
    });

    const initialRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        headers: { "x-nexus-operator-token": "nx_op_test_default_relay" },
      }),
    );
    expect(initialRes.status).toBe(200);
    const initialBody = (await initialRes.json()) as { defaultRelayUrl: string | null };
    expect(initialBody.defaultRelayUrl).toBeTruthy();
    expect(initialBody).toMatchObject({
      enabled: false,
      carrierMode: "relay",
      relayUrl: initialBody.defaultRelayUrl,
      chosenAt: null,
      tunnelStatus: { state: "disabled" },
    });

    // Explicitly selecting direct mode disables relay URL and stamps chosenAt.
    const enableRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_test_default_relay",
        },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    expect(enableRes.status).toBe(200);
    expect(await enableRes.json()).toMatchObject({
      enabled: true,
      carrierMode: "direct",
      relayUrl: null,
      defaultRelayUrl: initialBody.defaultRelayUrl,
      effectivePublicUrl: null,
      tunnelStatus: { state: "disabled" },
    });

    // Self-hosted relay requires explicit relayConsentAccepted: true and explicit relayUrl.
    const missingConsentRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_test_default_relay",
        },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.selfhosted.example",
        }),
      }),
    );
    expect(missingConsentRes.status).toBe(400);

    const expectedCustomPublicUrl = buildTunnelPublicUrl(
      "https://relay.selfhosted.example",
      signing.nodeId,
    );
    const customRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_test_default_relay",
        },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.selfhosted.example",
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(customRes.status).toBe(200);
    expect(await customRes.json()).toMatchObject({
      enabled: true,
      carrierMode: "relay",
      relayUrl: "https://relay.selfhosted.example",
      defaultRelayUrl: initialBody.defaultRelayUrl,
      effectivePublicUrl: expectedCustomPublicUrl,
    });

    // POST /api/v1/devices/enrollments immediately populates qrPayload.publicUrl when relay is configured.
    const qrEnrollRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_test_default_relay",
        },
        body: JSON.stringify({}),
      }),
    );
    expect(qrEnrollRes.status).toBe(201);
    expect(await qrEnrollRes.json()).toMatchObject({
      qrPayload: { publicUrl: expectedCustomPublicUrl },
    });

    // Clearing relayUrl with carrierMode: "relay" fails closed (no hidden default relay URL).
    const resetRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_test_default_relay",
        },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: null,
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(resetRes.status).toBe(400);
  });

  it("returns 404 on /api/v1/remote/tunnel when relay is disabled and enforces optional bearer token when required", async () => {
    const { db } = await createTempDb("nexus-t957-disabled-relay-");
    const disabledServer = await createHeadlessGatewayServer(
      {
        aguiObserve: async () => new Response("", { status: 404 }),
        apiV1: async () => new Response("", { status: 404 }),
        networkMcp: async () => new Response("", { status: 404 }),
        webuiApi: async () => new Response("", { status: 404 }),
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopProjection() {},
        async stopHooks() {},
      },
    );
    cleanups.push(() => disabledServer.shutdown());
    await new Promise<void>((resolve) => disabledServer.listen(0, "127.0.0.1", resolve));
    const port = (disabledServer.address() as AddressInfo).port;

    const status = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}${REMOTE_TUNNEL_WS_PATH}`);
      ws.once("unexpected-response", (_req, res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      ws.once("error", () => undefined);
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected 404 upgrade rejection"));
      });
    });
    expect(status).toBe(404);

    // Also test requireToken=1 rejects unauthenticated upgrades with 401.
    const tokenRelay = new TunnelRelay({ db: () => db, enabled: true, requireToken: true });
    await tokenRelay.start();
    const tokenServer = await createHeadlessGatewayServer(
      {
        aguiObserve: async () => new Response("", { status: 404 }),
        apiV1: async () => new Response("", { status: 404 }),
        networkMcp: async () => new Response("", { status: 404 }),
        webuiApi: async () => new Response("", { status: 404 }),
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopProjection() {},
        async stopHooks() {},
        startTunnelRelay: async () => tokenRelay,
        stopTunnelRelay: async (r) => r?.stop(),
      },
    );
    cleanups.push(() => tokenServer.shutdown());
    await new Promise<void>((resolve) => tokenServer.listen(0, "127.0.0.1", resolve));
    const tokenPort = (tokenServer.address() as AddressInfo).port;

    const unauthStatus = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${tokenPort}${REMOTE_TUNNEL_WS_PATH}`);
      ws.once("unexpected-response", (_req, res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      ws.once("error", () => undefined);
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected 401 upgrade rejection"));
      });
    });
    expect(unauthStatus).toBe(401);
  });

  it("enforces Ed25519 challenge-response + TOFU key pinning in remote_tunnel_nodes and rejects hijackers with 4401", async () => {
    const harness = await startTwoServerTunnelHarness();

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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );
    expect(harness.tunnelRelay.isNodeConnected(harness.signing.nodeId)).toBe(true);

    // Verify DB row pinned in remote_tunnel_nodes.
    const pinnedRow = (
      await harness.relayDb.execute({
        sql: "SELECT node_id, public_key_fingerprint, key_epoch FROM gateway_remote_tunnel_nodes WHERE node_id = ?",
        args: [harness.signing.nodeId],
      })
    ).rows[0];
    expect(pinnedRow).toMatchObject({
      node_id: harness.signing.nodeId,
      public_key_fingerprint: harness.signing.fingerprint,
      key_epoch: harness.signing.keyEpoch,
    });

    // Spoofed second node with a different Ed25519 key attempts to hijack the same nodeId -> 4401!
    const attackerKey = generateEd25519Key();
    const attackerClose = await new Promise<{ code: number; reason: string }>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${harness.relayPort}${REMOTE_TUNNEL_WS_PATH}`);
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t: string; nonce?: string };
        if (msg.t === "tunnel.challenge" && msg.nonce) {
          const stmt = canonicalTunnelRegisterStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: harness.signing.keyEpoch,
            nonce: msg.nonce,
          });
          ws.send(
            JSON.stringify({
              t: "tunnel.register",
              nodeId: harness.signing.nodeId,
              keyEpoch: harness.signing.keyEpoch,
              publicKeySpkiB64: attackerKey.spkiB64,
              signatureB64: attackerKey.sign(stmt),
            }),
          );
        } else if (msg.t === "tunnel.registered") {
          reject(new Error("attacker must not register"));
        }
      });
      ws.once("close", (code, reason) => resolve({ code, reason: reason.toString("utf8") }));
      ws.once("error", reject);
    });
    expect(attackerClose.code).toBe(4401);
    // Legitimate node remains connected!
    expect(harness.tunnelRelay.isNodeConnected(harness.signing.nodeId)).toBe(true);
  });

  it("serves webconsole/dist SPA + static assets, enforces strict non-loopback locality, preserves Secure cookies, and supports device auth + WebAuthn origin over the tunnel", async () => {
    const harness = await startTwoServerTunnelHarness();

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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    // 1. Check /api/v1/admin/settings/remote-access & /api/v1/devices & QR payload publicUrl.
    const settingsRes = await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(settingsRes.status).toBe(200);
    expect(await settingsRes.json()).toMatchObject({
      enabled: true,
      carrierMode: "relay",
      effectivePublicUrl: harness.expectedPublicUrl,
      tunnelStatus: {
        state: "connected",
        publicUrl: harness.expectedPublicUrl,
        relayUrl: harness.relayPublicUrl,
        lastError: null,
      },
    });

    const enrollRes = await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(enrollRes.status).toBe(201);
    const issued = (await enrollRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
      qrPayload: { publicUrl: string | null };
    };
    expect(issued.qrPayload.publicUrl).toBe(harness.expectedPublicUrl);

    // Check resolveAllowedWebAuthnOrigins includes effectivePublicUrl.
    const policy = await readRemoteAccessPolicy(harness.nodeDb);
    const allowedOrigins = resolveAllowedWebAuthnOrigins(
      new Request(`${harness.expectedPublicUrl}/api/v1/device-auth/verify`),
      policy,
      {},
      harness.expectedPublicUrl,
      harness.signing.nodeId,
    );
    expect(allowedOrigins).toContain(new URL(harness.expectedPublicUrl).origin);

    // 2. GET /login?mode=device&pair=... serves webconsole/dist/index.html (200 text/html).
    const loginPageRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: `/login?mode=device&pair=${encodeURIComponent(issued.pairingCode)}`,
    });
    expect(loginPageRes.status).toBe(200);
    expect(loginPageRes.headers["content-type"]).toContain("text/html");
    expect(loginPageRes.body).toContain("Nexus Login");

    // Static assets & path-traversal refusal over the tunnel.
    const markRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: "/nexus-mark.js",
    });
    expect(markRes.status).toBe(200);
    expect(markRes.body).toContain("__NEXUS_MARK__");

    for (const traversalPath of ["/../etc/passwd", "/assets/%2e%2e/secret", "/assets/leak.txt"]) {
      const travRes = await httpOverRelay({
        port: harness.sniPort,
        caCertPem: harness.caCertPem,
        hostHeader: harness.subdomainHost,
        path: traversalPath,
      });
      expect(travRes.status).toBe(403);
    }

    // 3. Direct handleHeadlessGatewayRequest without tunnel still returns 404 for /login.
    const localLoginPage = await handleHeadlessGatewayRequest(
      new Request("http://127.0.0.1:4100/login"),
    );
    expect(localLoginPage.status).toBe(404);

    // 4. GET /api/login over tunnel MUST return directLoopback: false and NEVER grant local-operator,
    //    even if spoofed IPC/client-key/x-forwarded headers are sent!
    const apiLoginRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: "/api/login",
      headers: {
        "x-nexus-local-ipc-token": "spoofed-token",
        "x-nexus-client-key": "spoofed-key",
        "x-forwarded-for": "127.0.0.1",
      },
    });
    expect(apiLoginRes.status).toBe(401);
    expect(JSON.parse(apiLoginRes.body)).toMatchObject({ directLoopback: false });

    // Blocked /api/v1/relay/* over tunnel MUST return 403.
    const blockedRelayRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: "/api/v1/relay/members",
    });
    expect(blockedRelayRes.status).toBe(403);

    // 5. Full device auth over tunnel -> preserves Set-Cookie: nexus_device_session=...; Secure!
    const deviceKey = generateEd25519Key();
    const claimRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/device-auth/enroll/claim",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        pairingCode: issued.pairingCode,
        label: "Tunnel Desktop",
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

    const challengeRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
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

    const verifyRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/device-auth/verify",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        deviceId: device.deviceId,
        challengeId: challenge.challengeId,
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
    const setCookies = verifyRes.headers["set-cookie"];
    expect(Array.isArray(setCookies)).toBe(true);
    const sessionCookieHeader = setCookies!.find((c) => c.startsWith("nexus_device_session="))!;
    expect(sessionCookieHeader).toBeDefined();
    expect(sessionCookieHeader).toContain("; Secure");
    expect(sessionCookieHeader).toContain("; HttpOnly");
    const cookiePair = sessionCookieHeader.split(";", 1)[0]!;

    // Authenticated GET /api/login with the tunneled device cookie succeeds with directLoopback: false.
    const authedLoginRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: "/api/login",
      headers: { cookie: cookiePair },
    });
    expect(authedLoginRes.status).toBe(200);
    expect(JSON.parse(authedLoginRes.body)).toMatchObject({
      principalType: "device",
      directLoopback: false,
      devicePrincipal: { deviceId: device.deviceId },
    });

    // POST /api/login is strictly rejected over tunnel (403); multi-value Set-Cookie
    // preservation is still verified on tunneled responses via GET /api/v1/device-auth/info or POST /api/v1/device-auth/verify.
    const postLoginOverTunnelRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/login",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "owner-remote", password: "pw" }),
    });
    expect(postLoginOverTunnelRes.status).toBe(403);
  });

  it("streams SSE over tunnel, propagates client disconnect via http.req.abort, proxies WS frames, blocks forbidden WS paths, and tears down immediately when disabled", async () => {
    let sseCancelCount = 0;
    const observeHandler = vi.fn(async () => {
      return new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("data: {\"type\":\"RUN_STARTED\"}\n\n"));
          },
          cancel() {
            sseCancelCount += 1;
          },
        }),
        {
          status: 200,
          headers: { "content-type": "text/event-stream" },
        },
      );
    });

    const harness = await startTwoServerTunnelHarness({ observeHandler });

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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    // Pair & verify a device so we can open an authenticated AG-UI WS over the tunnel.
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
    const key = generateEd25519Key();
    await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/device-auth/enroll/claim",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        pairingCode: issued.pairingCode,
        label: "Tunnel WS Device",
        deviceKind: "desktop",
        authKind: "ed25519",
        publicKeySpkiB64: key.spkiB64,
        proofSignatureB64: key.sign(
          canonicalEnrollmentProofPayload({
            nodeId: harness.signing.nodeId,
            enrollmentCode: issued.pairingCode,
            publicKeyFingerprint: key.fingerprint,
          }),
        ),
      }),
    });
    const approved = await (
      await harness.nodeDispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ confirmationCode: issued.confirmationCode, scopes: ["read"] }),
        }),
      )
    ).json() as { device: { deviceId: string } };
    const ch = (
      await harness.nodeDispatch(
        new Request(`${harness.expectedPublicUrl}/api/v1/device-auth/challenge`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: approved.device.deviceId }),
        }),
      )
    );
    const challenge = (await ch.json()) as { challengeId: string; challengeB64: string; keyEpoch: number };
    const verified = await (
      await harness.nodeDispatch(
        new Request(`${harness.expectedPublicUrl}/api/v1/device-auth/verify`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            deviceId: approved.device.deviceId,
            challengeId: challenge.challengeId,
            keyEpoch: challenge.keyEpoch,
            signatureB64: key.sign(
              canonicalDeviceAuthPayload({
                nodeId: harness.signing.nodeId,
                deviceId: approved.device.deviceId,
                keyEpoch: challenge.keyEpoch,
                challengeB64: challenge.challengeB64,
              }),
            ),
          }),
        }),
      )
    ).json() as { token: string };

    // 1. End-to-end SSE streaming + client disconnect abort propagation over blind TLS.
    await new Promise<void>((resolve, reject) => {
      const req = httpsRequest(
        {
          hostname: "127.0.0.1",
          port: harness.sniPort,
          servername: harness.subdomainHost,
          ca: harness.caCertPem,
          method: "GET",
          path: "/api/agui/observe?agentId=a_triage",
          headers: {
            host: harness.subdomainHost,
            authorization: `Bearer ${verified.token}`,
          },
        },
        (res) => {
          expect(res.statusCode).toBe(200);
          res.once("data", (chunk: Buffer) => {
            expect(chunk.toString("utf8")).toContain("RUN_STARTED");
            req.destroy();
            resolve();
          });
          res.on("error", () => undefined);
        },
      );
      req.on("error", () => undefined);
      req.end();
    });
    await vi.waitFor(() => expect(sseCancelCount).toBe(1), { timeout: 3_000 });

    // 2. Refusal of forbidden WS paths over tunnel (/api/v1/peer/ws, /api/v1/peer/relay).
    for (const forbiddenWs of ["/api/v1/peer/ws", "/api/v1/peer/relay"]) {
      const rejectedStatus = await new Promise<number>((resolve, reject) => {
        const ws = harness.openWs(forbiddenWs);
        ws.once("unexpected-response", (_req, res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        });
        ws.once("open", () => {
          ws.close();
          reject(new Error(`expected ${forbiddenWs} to be refused`));
        });
        ws.once("error", () => undefined);
      });
      expect(rejectedStatus).toBe(403);
    }

    // 3. End-to-end WebSocket (/api/agui/ws) bidirectional frames over tunnel.
    const aguiWs = harness.openWs("/api/agui/ws", {
      headers: {
        authorization: `Bearer ${verified.token}`,
      },
    });
    await new Promise<void>((resolve, reject) => {
      aguiWs.once("open", resolve);
      aguiWs.once("error", reject);
    });

    const wsFramePromise = new Promise<Record<string, unknown>>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("timed out waiting for AG-UI WS frame")), 3_000);
      aguiWs.on("message", (data) => {
        const parsed = JSON.parse(String(data)) as Record<string, unknown>;
        if (parsed.t === "input.err" || parsed.t === "ping" || typeof parsed.t === "string") {
          clearTimeout(timer);
          resolve(parsed);
        }
      });
    });
    // Sending an invalid frame returns a bidirectional `input.err` JSON frame from handleWs!
    aguiWs.send("not-json");
    const reply = await wsFramePromise;
    expect(reply).toMatchObject({ t: "input.err" });

    // 4. Open a second idle SSE stream to verify immediate teardown when Remote Access is toggled OFF.
    let activeSseEnded = false;
    const sseReq = httpsRequest(
      {
        hostname: "127.0.0.1",
        port: harness.sniPort,
        servername: harness.subdomainHost,
        ca: harness.caCertPem,
        method: "GET",
        path: "/api/agui/observe?agentId=a_triage",
        headers: {
          host: harness.subdomainHost,
          authorization: `Bearer ${verified.token}`,
        },
      },
      (res) => {
        res.on("end", () => {
          activeSseEnded = true;
        });
        res.on("close", () => {
          activeSseEnded = true;
        });
      },
    );
    sseReq.on("error", () => {
      activeSseEnded = true;
    });
    sseReq.end();
    await vi.waitFor(() => expect(observeHandler).toHaveBeenCalledTimes(2), { timeout: 3_000 });

    const wsClosedPromise = new Promise<void>((resolve) => {
      aguiWs.once("close", () => resolve());
    });

    // Toggle Remote Access OFF -> tunnel closes immediately, active WS & SSE abort, subsequent blind TLS connections close!
    const offRes = await harness.nodeDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: false }),
      }),
    );
    expect(offRes.status).toBe(200);
    expect(await offRes.json()).toMatchObject({
      enabled: false,
      tunnelStatus: { state: "disabled", publicUrl: null },
    });

    await wsClosedPromise;
    await vi.waitFor(() => expect(activeSseEnded).toBe(true), { timeout: 3_000 });
    await vi.waitFor(() => expect(sseCancelCount).toBe(2), { timeout: 3_000 });
    await vi.waitFor(
      () => expect(harness.tunnelRelay.isNodeConnected(harness.signing.nodeId)).toBe(false),
      { timeout: 3_000 },
    );

    await expect(
      httpOverRelay({
        port: harness.sniPort,
        hostHeader: harness.subdomainHost,
        caCertPem: harness.caCertPem,
        path: "/login",
      }),
    ).rejects.toThrow();
  });
});

async function enrollAndVerifyDeviceOverHarness(
  harness: Awaited<ReturnType<typeof startTwoServerTunnelHarness>>,
  options: { scopes?: string[]; agentIds?: string[] } = {},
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
  const claimRes = await httpOverRelay({
    port: harness.sniPort,
    caCertPem: harness.caCertPem,
    hostHeader: harness.subdomainHost,
    method: "POST",
    path: "/api/v1/device-auth/enroll/claim",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      pairingCode: issued.pairingCode,
      label: "R2 Test Device",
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

  if (options.scopes || options.agentIds) {
    const grantRes = await harness.nodeDispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${device.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: options.scopes ?? ["read"],
          resources: {
            agentIds: options.agentIds ?? ["a_triage"],
            threadIds: [],
            projectIds: [],
            operateActions: [],
            denyAgentIds: [],
            denyThreadIds: [],
          },
        }),
      }),
    );
    expect(grantRes.status).toBe(200);
  }

  const chRes = await httpOverRelay({
    port: harness.sniPort,
    caCertPem: harness.caCertPem,
    hostHeader: harness.subdomainHost,
    method: "POST",
    path: "/api/v1/device-auth/challenge",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ deviceId: device.deviceId }),
  });
  expect(chRes.status).toBe(200);
  const challenge = JSON.parse(chRes.body) as {
    challengeId: string;
    challengeB64: string;
    keyEpoch: number;
  };

  const verifyRes = await httpOverRelay({
    port: harness.sniPort,
    caCertPem: harness.caCertPem,
    hostHeader: harness.subdomainHost,
    method: "POST",
    path: "/api/v1/device-auth/verify",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      deviceId: device.deviceId,
      challengeId: challenge.challengeId,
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
  const cookiePair = sessionCookieHeader.split(";", 1)[0]!;
  return { deviceId: device.deviceId, token: verified.token, cookiePair };
}

describe("Security Regression Tests (H1-H4)", () => {
  it("H1: refuses key rotation with higher keyEpoch lacking previous-key signature (4401) and accepts valid rotation signed by pinned SPKI", async () => {
    const harness = await startTwoServerTunnelHarness();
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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    const pinnedBefore = (
      await harness.relayDb.execute({
        sql: "SELECT * FROM gateway_remote_tunnel_nodes WHERE node_id = ?",
        args: [harness.signing.nodeId],
      })
    ).rows[0] as Record<string, unknown> | undefined;
    expect(pinnedBefore).toMatchObject({
      node_id: harness.signing.nodeId,
      public_key_fingerprint: harness.signing.fingerprint,
      public_key_spki_b64: harness.signing.publicKeySpkiB64,
      key_epoch: harness.signing.keyEpoch,
    });

    // 1. Attacker sends fresh Ed25519 key with keyEpoch: 999999 and NO previousKeySignatureB64 -> MUST close 4401!
    const attackerKey = generateEd25519Key();
    const highEpochHijack = await new Promise<{ code: number; registered: boolean }>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${harness.relayPort}${REMOTE_TUNNEL_WS_PATH}`);
      let registered = false;
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t: string; nonce?: string };
        if (msg.t === "tunnel.challenge" && msg.nonce) {
          const stmt = canonicalTunnelRegisterStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: 999999,
            nonce: msg.nonce,
          });
          ws.send(
            JSON.stringify({
              t: "tunnel.register",
              nodeId: harness.signing.nodeId,
              keyEpoch: 999999,
              publicKeySpkiB64: attackerKey.spkiB64,
              signatureB64: attackerKey.sign(stmt),
            }),
          );
        } else if (msg.t === "tunnel.registered") {
          registered = true;
          ws.close();
        }
      });
      ws.once("close", (code) => resolve({ code, registered }));
      ws.once("error", reject);
    });
    expect(highEpochHijack.registered).toBe(false);
    expect(highEpochHijack.code).toBe(4401);
    expect(harness.tunnelRelay.isNodeConnected(harness.signing.nodeId)).toBe(true);

    // 2. Attacker sends previousKeySignatureB64 signed by attacker's own key (not pinned key) -> MUST close 4401!
    const forgedRotateHijack = await new Promise<{ code: number; registered: boolean }>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${harness.relayPort}${REMOTE_TUNNEL_WS_PATH}`);
      let registered = false;
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t: string; nonce?: string };
        if (msg.t === "tunnel.challenge" && msg.nonce) {
          const stmt = canonicalTunnelRegisterStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: 999999,
            nonce: msg.nonce,
          });
          const rotateStmt = canonicalTunnelRotateStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: 999999,
            newPublicKeyFingerprint: attackerKey.fingerprint,
            nonce: msg.nonce,
          });
          ws.send(
            JSON.stringify({
              t: "tunnel.register",
              nodeId: harness.signing.nodeId,
              keyEpoch: 999999,
              publicKeySpkiB64: attackerKey.spkiB64,
              signatureB64: attackerKey.sign(stmt),
              previousKeySignatureB64: attackerKey.sign(rotateStmt),
            }),
          );
        } else if (msg.t === "tunnel.registered") {
          registered = true;
          ws.close();
        }
      });
      ws.once("close", (code) => resolve({ code, registered }));
      ws.once("error", reject);
    });
    expect(forgedRotateHijack.registered).toBe(false);
    expect(forgedRotateHijack.code).toBe(4401);
    expect(harness.tunnelRelay.isNodeConnected(harness.signing.nodeId)).toBe(true);

    // Pin in DB MUST remain untouched.
    const pinnedAfterAttack = (
      await harness.relayDb.execute({
        sql: "SELECT public_key_fingerprint, public_key_spki_b64, key_epoch FROM gateway_remote_tunnel_nodes WHERE node_id = ?",
        args: [harness.signing.nodeId],
      })
    ).rows[0];
    expect(pinnedAfterAttack).toMatchObject({
      public_key_fingerprint: harness.signing.fingerprint,
      public_key_spki_b64: harness.signing.publicKeySpkiB64,
      key_epoch: harness.signing.keyEpoch,
    });

    // 3. Valid key rotation signed by the previously pinned key succeeds and updates DB pin!
    // Disable legitimate client first so it does not auto-reconnect and overwrite our test socket.
    await harness.tunnelClient().stop();
    const rotatedKey = generateEd25519Key();
    const nextEpoch = harness.signing.keyEpoch + 1;
    const validRotate = await new Promise<{ registered: boolean }>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${harness.relayPort}${REMOTE_TUNNEL_WS_PATH}`);
      let registered = false;
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t: string; nonce?: string };
        if (msg.t === "tunnel.challenge" && msg.nonce) {
          const stmt = canonicalTunnelRegisterStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: nextEpoch,
            nonce: msg.nonce,
          });
          const rotateStmt = canonicalTunnelRotateStatement({
            nodeId: harness.signing.nodeId,
            keyEpoch: nextEpoch,
            newPublicKeyFingerprint: rotatedKey.fingerprint,
            nonce: msg.nonce,
          });
          ws.send(
            JSON.stringify({
              t: "tunnel.register",
              nodeId: harness.signing.nodeId,
              keyEpoch: nextEpoch,
              publicKeySpkiB64: rotatedKey.spkiB64,
              signatureB64: rotatedKey.sign(stmt),
              previousKeySignatureB64: harness.signing.signNodeStatement(rotateStmt),
            }),
          );
        } else if (msg.t === "tunnel.registered") {
          registered = true;
          ws.close();
        }
      });
      ws.once("close", () => resolve({ registered }));
      ws.once("error", reject);
    });
    expect(validRotate.registered).toBe(true);
    const pinnedRotated = (
      await harness.relayDb.execute({
        sql: "SELECT public_key_fingerprint, public_key_spki_b64, key_epoch FROM gateway_remote_tunnel_nodes WHERE node_id = ?",
        args: [harness.signing.nodeId],
      })
    ).rows[0];
    expect(pinnedRotated).toMatchObject({
      public_key_fingerprint: rotatedKey.fingerprint,
      public_key_spki_b64: rotatedKey.spkiB64,
      key_epoch: nextEpoch,
    });
  });

  it("H2: enforces strict positive HTTP/WS allowlist and devicePrincipal-only auth over the tunnel", async () => {
    const harness = await startTwoServerTunnelHarness({
      webuiApiHandler: async (req) => {
        // Simulate real reachable WebUI handlers if tunnel boundary lets them through.
        return Response.json({ ok: true, leakedPath: new URL(req.url).pathname }, { status: 200 });
      },
    });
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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    const device = await enrollAndVerifyDeviceOverHarness(harness, {
      scopes: ["read"],
      agentIds: ["a_triage"],
    });

    // Create a valid nexus_human cookie + valid non-device nx_at_ bearer token locally.
    const humanReg = await registerHuman(
      { name: "owner-local", password: "pw" },
      {
        db: harness.nodeDb,
        commands: { submit: async () => ({ sessionId: "s_login" }) } as never,
        genId: () => `id_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        now: Date.now,
        sessionLocality: "local",
      },
    );
    const humanCookie = `nexus_human=${humanReg.cookieToken}`;
    const operatorBearer = await issueOperatorBearerToken(
      {
        name: "owner-op",
        scopes: ["message:read", "message:send", "thread:read", "agent:read"],
      },
      { db: harness.nodeDb, now: Date.now },
    );

    // 1. Disallowed HTTP routes MUST be rejected (403/404) even with a valid devicePrincipal.
    const blockedHttpRoutes: Array<{ method: string; path: string; body?: string }> = [
      { method: "GET", path: "/api/conversation/logs?name=triage" },
      { method: "POST", path: "/api/conversation/logs", body: "{}" },
      { method: "POST", path: "/api/projects/assign", body: "{}" },
      { method: "POST", path: "/api/mcp", body: "{}" },
      { method: "POST", path: "/api/login", body: JSON.stringify({ name: "x", password: "y" }) },
      { method: "POST", path: "/api/conversation/send_now", body: "{}" },
      { method: "GET", path: "/api/v1/admin/settings/remote-access" },
      { method: "GET", path: "/api/v1/devices" },
      { method: "GET", path: "/api/v1/relay/members" },
      { method: "GET", path: "/api/v1/peer/links" },
    ];
    for (const entry of blockedHttpRoutes) {
      const res = await httpOverRelay({
        port: harness.sniPort,
        caCertPem: harness.caCertPem,
        hostHeader: harness.subdomainHost,
        method: entry.method,
        path: entry.path,
        headers: {
          authorization: `Bearer ${device.token}`,
          origin: harness.expectedPublicUrl,
          ...(entry.body ? { "content-type": "application/json" } : {}),
        },
        body: entry.body,
      });
      expect([403, 404]).toContain(res.status);
    }

    // 2. Allowed authenticated HTTP routes MUST reject nexus_human, non-device bearer, and unauth (401/403).
    for (const authHeaders of [
      {},
      { cookie: humanCookie },
      { authorization: `Bearer ${operatorBearer.accessToken}` },
    ] as Array<Record<string, string>>) {
      const membersRes = await httpOverRelay({
        port: harness.sniPort,
        caCertPem: harness.caCertPem,
        hostHeader: harness.subdomainHost,
        path: "/api/v1/members",
        headers: authHeaders,
      });
      expect([401, 403]).toContain(membersRes.status);

      const observeRes = await httpOverRelay({
        port: harness.sniPort,
        caCertPem: harness.caCertPem,
        hostHeader: harness.subdomainHost,
        path: "/api/agui/observe?agentId=a_triage",
        headers: authHeaders,
      });
      expect([401, 403]).toContain(observeRes.status);
    }

    // 3. Valid devicePrincipal succeeds on allowed endpoints.
    const validMembersRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      path: "/api/v1/members",
      headers: { authorization: `Bearer ${device.token}` },
    });
    expect(validMembersRes.status).toBe(200);

    // 4. /api/v1/agents/:id/acp WS MUST NOT be admitted over tunnel.
    expect(isAllowedTunnelWsPath("/api/v1/agents/a_triage/acp")).toBe(false);
    const acpWsRejected = await new Promise<number>((resolve, reject) => {
      const ws = harness.openWs("/api/v1/agents/a_triage/acp", {
        headers: {
          authorization: `Bearer ${device.token}`,
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      ws.once("open", () => {
        ws.close();
        reject(new Error("ACP WS over tunnel must be rejected"));
      });
      ws.once("error", () => undefined);
    });
    expect(acpWsRejected).toBe(403);

    // 5. Unauthenticated, nexus_human, and non-device Bearer WS upgrades to /api/agui/ws MUST be rejected BEFORE opening!
    for (const wsAuthHeaders of [
      {},
      { cookie: humanCookie },
      { authorization: `Bearer ${operatorBearer.accessToken}` },
    ] as Array<Record<string, string>>) {
      const wsOutcome = await new Promise<"rejected" | "opened_and_replied">((resolve) => {
        const ws = harness.openWs("/api/agui/ws", {
          headers: {
            ...wsAuthHeaders,
          },
        });
        let settled = false;
        ws.once("unexpected-response", (_req, res) => {
          res.resume();
          if (!settled && (res.statusCode === 401 || res.statusCode === 403)) {
            settled = true;
            resolve("rejected");
          }
        });
        ws.once("open", () => {
          ws.send("not-json");
        });
        ws.on("message", () => {
          if (!settled) {
            settled = true;
            ws.close();
            resolve("opened_and_replied");
          }
        });
        ws.once("close", (code) => {
          if (!settled && (code === 4401 || code === 4403)) {
            settled = true;
            resolve("rejected");
          }
        });
        ws.once("error", () => undefined);
      });
      expect(wsOutcome).toBe("rejected");
    }
  });

  it("H3: rejects malicious relay pathAndQuery, origin mismatches, spoofed tunnel.registered publicUrl, and pre-registered frames", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t957-h3-"));
    tempDirs.push(dir);
    const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
    cleanups.push(() => db.close());
    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
    await seedSignedUpOwner(db);

    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `t957-h3-${dir}`,
    });

    let mode: "pre_registered" | "spoofed_public_url" | "non_blind_relay" | "malicious_paths" = "pre_registered";
    const rogueResponses: Array<Record<string, unknown>> = [];
    const closeEvents: Array<{ code: number; reason: string }> = [];
    const fetchHandler = vi.fn(async () => new Response("ok", { status: 200 }));
    const wsUpgradeHandler = vi.fn();

    const rogueWss = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    cleanups.push(() => new Promise<void>((resolve) => rogueWss.close(() => resolve())));
    await new Promise<void>((resolve) => rogueWss.once("listening", resolve));
    const roguePort = (rogueWss.address() as AddressInfo).port;
    const rogueRelayUrl = `http://localhost:${roguePort}`;
    const expectedPublicUrl = buildTunnelPublicUrl(rogueRelayUrl, signing.nodeId);

    rogueWss.on("connection", (ws) => {
      ws.on("close", (code, reasonBuf) => {
        closeEvents.push({ code, reason: reasonBuf.toString("utf8") });
      });
      ws.send(JSON.stringify({ t: "tunnel.challenge", nonce: "n-1" }));
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as Record<string, unknown>;
        if (msg.t === "tunnel.register") {
          if (mode === "pre_registered") {
            // Send http.req.start and ws.open BEFORE tunnel.registered!
            ws.send(
              JSON.stringify({
                t: "http.req.start",
                streamId: "pre-http-1",
                method: "GET",
                pathAndQuery: "/api/v1/members",
                headers: [],
                remoteIp: "1.2.3.4",
                proto: "https",
                hasBody: false,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "ws.open",
                streamId: "pre-ws-1",
                pathAndQuery: "/api/agui/ws",
                headers: [["authorization", "Bearer nx_dev_test"]],
                remoteIp: "1.2.3.4",
                proto: "https",
              }),
            );
            return;
          }
          if (mode === "spoofed_public_url") {
            ws.send(
              JSON.stringify({
                t: "tunnel.registered",
                nodeId: signing.nodeId,
                publicUrl: "https://evil.com",
                heartbeatIntervalMs: 5000,
                relayBlind: true,
              }),
            );
            return;
          }
          if (mode === "non_blind_relay") {
            // Omit relayBlind: true on registration.
            ws.send(
              JSON.stringify({
                t: "tunnel.registered",
                nodeId: signing.nodeId,
                publicUrl: expectedPublicUrl,
                heartbeatIntervalMs: 5000,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "http.req.start",
                streamId: "old-relay-http",
                method: "GET",
                pathAndQuery: "/api/v1/members",
                headers: [],
                remoteIp: "1.2.3.4",
                proto: "https",
                hasBody: false,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "ws.open",
                streamId: "old-relay-ws",
                pathAndQuery: "/api/agui/ws",
                headers: [["authorization", "Bearer nx_dev_test"]],
                remoteIp: "1.2.3.4",
                proto: "https",
              }),
            );
            return;
          }
          if (mode === "malicious_paths") {
            ws.send(
              JSON.stringify({
                t: "tunnel.registered",
                nodeId: signing.nodeId,
                publicUrl: expectedPublicUrl,
                heartbeatIntervalMs: 5000,
                relayBlind: true,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "http.req.start",
                streamId: "bad-http-abs",
                method: "GET",
                pathAndQuery: "http://127.0.0.1:4100/api/v1/health",
                headers: [],
                remoteIp: "1.2.3.4",
                proto: "https",
                hasBody: false,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "http.req.start",
                streamId: "bad-http-proto-rel",
                method: "GET",
                pathAndQuery: "//evil.com/api/v1/health",
                headers: [],
                remoteIp: "1.2.3.4",
                proto: "https",
                hasBody: false,
              }),
            );
            ws.send(
              JSON.stringify({
                t: "ws.open",
                streamId: "bad-ws-trav",
                pathAndQuery: "/api/agui/ws/../secret",
                headers: [["authorization", "Bearer nx_dev_test"]],
                remoteIp: "1.2.3.4",
                proto: "https",
              }),
            );
            ws.send(
              JSON.stringify({
                t: "ws.open",
                streamId: "bad-ws-proto-rel",
                pathAndQuery: "//evil.com/api/agui/ws",
                headers: [["authorization", "Bearer nx_dev_test"]],
                remoteIp: "1.2.3.4",
                proto: "https",
              }),
            );
          }
          return;
        }
        rogueResponses.push(msg);
      });
    });

    await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "relay",
      relayUrl: rogueRelayUrl,
      relayConsentAccepted: true,
      actorId: "test",
      now: Date.now(),
    });

    const client = new TunnelClient({
      db: () => db,
      nodeSigningIdentity: () => signing,
      fetchHandler,
      wsUpgradeHandler,
      reconnectMinMs: 5_000,
      reconnectMaxMs: 5_000,
    });
    cleanups.push(() => client.stop());

    // Phase 1: pre-registered http.req.start and ws.open frames are refused without hitting handlers.
    await client.start();
    await vi.waitFor(() => expect(rogueResponses.length).toBeGreaterThanOrEqual(2), { timeout: 3_000 });
    expect(rogueResponses.find((r) => r.streamId === "pre-http-1")).toMatchObject({
      t: "http.res.error",
      status: 503,
      code: "relay_blind_required",
    });
    expect(rogueResponses.find((r) => r.streamId === "pre-ws-1")).toMatchObject({
      t: "ws.close",
      code: 1008,
      reason: "relay_blind_required",
    });
    expect(fetchHandler).not.toHaveBeenCalled();
    expect(wsUpgradeHandler).not.toHaveBeenCalled();

    // Phase 2: spoofed tunnel.registered publicUrl rejected and never stored.
    mode = "spoofed_public_url";
    rogueResponses.length = 0;
    await client.stop();
    await client.start();
    await vi.waitFor(() => expect(client.getStatus().state).toBe("error"), { timeout: 3_000 });
    expect(client.getStatus().publicUrl).toBeNull();

    // Phase 3: registration without relayBlind is refused with a clear error.
    mode = "non_blind_relay";
    rogueResponses.length = 0;
    closeEvents.length = 0;
    await client.stop();
    await client.start();
    await vi.waitFor(
      () =>
        expect(client.getStatus()).toMatchObject({
          state: "error",
          publicUrl: null,
          relayBlind: false,
        }),
      { timeout: 3_000 },
    );
    expect(client.getStatus().lastError).toMatch(/relayBlind/i);
    await vi.waitFor(() => expect(closeEvents.length).toBeGreaterThanOrEqual(1), { timeout: 3_000 });
    expect(closeEvents[0]).toEqual({ code: 1008, reason: "relay_blind_required" });
    expect(fetchHandler).not.toHaveBeenCalled();
    expect(wsUpgradeHandler).not.toHaveBeenCalled();

    // Phase 4: http.req.start and ws.open frames are always refused after relayBlind registration.
    mode = "malicious_paths";
    rogueResponses.length = 0;
    await client.stop();
    await client.start();
    await vi.waitFor(() => expect(rogueResponses.length).toBeGreaterThanOrEqual(4), { timeout: 3_000 });
    expect(rogueResponses.find((r) => r.streamId === "bad-http-abs")).toMatchObject({
      t: "http.res.error",
      status: 503,
      code: "relay_blind_required",
    });
    expect(rogueResponses.find((r) => r.streamId === "bad-http-proto-rel")).toMatchObject({
      t: "http.res.error",
      status: 503,
      code: "relay_blind_required",
    });
    expect(rogueResponses.find((r) => r.streamId === "bad-ws-trav")).toMatchObject({
      t: "ws.close",
      code: 1008,
      reason: "relay_blind_required",
    });
    expect(rogueResponses.find((r) => r.streamId === "bad-ws-proto-rel")).toMatchObject({
      t: "ws.close",
      code: 1008,
      reason: "relay_blind_required",
    });
    expect(fetchHandler).not.toHaveBeenCalled();
    expect(wsUpgradeHandler).not.toHaveBeenCalled();

    // Phase 4: resolveEffectivePublicUrl & resolveAllowedWebAuthnOrigins reject spoofed tunnelStatus.publicUrl.
    const policy = await readRemoteAccessPolicy(db);
    const spoofedEffective = resolveEffectivePublicUrl(
      policy,
      {
        state: "connected",
        publicUrl: "https://evil.com",
        relayUrl: rogueRelayUrl,
        lastError: null,
        connectedAt: null,
      },
      signing.nodeId,
    );
    expect(spoofedEffective).toBe(expectedPublicUrl);
    const origins = resolveAllowedWebAuthnOrigins(
      new Request(`${expectedPublicUrl}/api/v1/device-auth/verify`),
      policy,
      {},
      "https://evil.com",
      signing.nodeId,
    );
    expect(origins).not.toContain("https://evil.com");
    expect(origins).toContain(new URL(expectedPublicUrl).origin);
  });

  it("H4: enforces strict same-origin CSRF check on tunneled cookie-authenticated mutations even in local-operator mode", async () => {
    const sentMessages: number[] = [];
    const harness = await startTwoServerTunnelHarness({
      messagePostSend: async () => {
        sentMessages.push(1);
        return { messageId: `m_${sentMessages.length}`, fanout: 1 };
      },
    });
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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    const device = await enrollAndVerifyDeviceOverHarness(harness, {
      scopes: ["read", "message"],
      agentIds: ["a_triage"],
    });

    // 1. Cross-site Origin with nexus_device_session cookie -> 403!
    const crossOriginRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/messages",
      headers: {
        "content-type": "application/json",
        cookie: device.cookiePair,
        origin: "https://evil.example",
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "csrf attack" }),
    });
    expect(crossOriginRes.status).toBe(403);
    expect(sentMessages).toHaveLength(0);

    // 2. Missing Origin (and no Referer) with nexus_device_session cookie -> 403!
    const missingOriginRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/messages",
      headers: {
        "content-type": "application/json",
        cookie: device.cookiePair,
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "missing origin" }),
    });
    expect(missingOriginRes.status).toBe(403);
    expect(sentMessages).toHaveLength(0);

    // 3. Sec-Fetch-Site: cross-site -> 403!
    const crossSiteHeaderRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/messages",
      headers: {
        "content-type": "application/json",
        cookie: device.cookiePair,
        origin: harness.expectedPublicUrl,
        "sec-fetch-site": "cross-site",
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "cross-site" }),
    });
    expect(crossSiteHeaderRes.status).toBe(403);
    expect(sentMessages).toHaveLength(0);

    // 4. Logout with cross-site Origin -> 403!
    const logoutCrossOriginRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/device-auth/logout",
      headers: {
        cookie: device.cookiePair,
        origin: "https://evil.example",
      },
    });
    expect(logoutCrossOriginRes.status).toBe(403);

    // 5. Matching Origin === effectivePublicUrl succeeds!
    const allowedRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/messages",
      headers: {
        "content-type": "application/json",
        cookie: device.cookiePair,
        origin: harness.expectedPublicUrl,
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "legit message" }),
    });
    expect(allowedRes.status).toBe(201);
    expect(sentMessages).toHaveLength(1);

    // 6. Logout with matching Origin succeeds!
    const logoutAllowedRes = await httpOverRelay({
      port: harness.sniPort,
      caCertPem: harness.caCertPem,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/v1/device-auth/logout",
      headers: {
        cookie: device.cookiePair,
        origin: harness.expectedPublicUrl,
      },
    });
    expect(logoutAllowedRes.status).toBe(200);
  });

  it("H4b: enforces Origin and Sec-Fetch-Site CSWSH guard on tunneled WS upgrades while allowing pure Bearer clients", async () => {
    const harness = await startTwoServerTunnelHarness();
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
      () => expect(harness.tunnelClient().getStatus().state).toBe("connected"),
      { timeout: 3_000 },
    );

    const device = await enrollAndVerifyDeviceOverHarness(harness, {
      scopes: ["read", "message"],
      agentIds: ["a_triage"],
    });

    const probeAguiWsOverRelay = (headers: Record<string, string>) =>
      new Promise<{ outcome: "rejected_403" | "opened_and_replied" | "other"; detail: string }>((resolve) => {
        const ws = harness.openWs("/api/agui/ws", {
          headers: {
            ...headers,
          },
        });
        let settled = false;
        const finish = (
          outcome: "rejected_403" | "opened_and_replied" | "other",
          detail: string,
        ) => {
          if (settled) return;
          settled = true;
          resolve({ outcome, detail });
        };
        ws.once("unexpected-response", (_req, res) => {
          res.resume();
          if (res.statusCode === 403) {
            finish("rejected_403", "http_403");
          } else {
            finish("other", `http_${res.statusCode ?? 0}`);
          }
        });
        ws.once("open", () => {
          ws.send("not-json");
        });
        ws.on("message", (data) => {
          const text = String(data);
          try {
            ws.close();
          } catch {
            // Ignore close failure.
          }
          finish("opened_and_replied", text);
        });
        ws.once("close", (code, reasonBuf) => {
          if (code === 4403) {
            finish("rejected_403", `ws_4403:${reasonBuf.toString("utf8")}`);
          } else {
            finish("other", `ws_${code}:${reasonBuf.toString("utf8")}`);
          }
        });
        ws.once("error", () => undefined);
      });

    // (a) Cookie + sibling-subdomain Origin + Sec-Fetch-Site: same-site -> rejected (403/4403).
    const siblingRes = await probeAguiWsOverRelay({
      cookie: device.cookiePair,
      origin: "https://00000000-0000-4000-8000-000000000001.node.egregorelabs.io",
      "sec-fetch-site": "same-site",
    });
    expect(siblingRes.outcome).toBe("rejected_403");

    // (b) Cookie + cross-site Origin + Sec-Fetch-Site: cross-site -> rejected (403/4403).
    const crossSiteRes = await probeAguiWsOverRelay({
      cookie: device.cookiePair,
      origin: "https://evil.example",
      "sec-fetch-site": "cross-site",
    });
    expect(crossSiteRes.outcome).toBe("rejected_403");

    // (c) Cookie with NO Origin header -> rejected (403/4403).
    const missingOriginRes = await probeAguiWsOverRelay({
      cookie: device.cookiePair,
    });
    expect(missingOriginRes.outcome).toBe("rejected_403");

    // (d) Cookie + matching Origin === expectedPublicUrl + Sec-Fetch-Site: same-origin -> upgrades cleanly.
    const sameOriginCookieRes = await probeAguiWsOverRelay({
      cookie: device.cookiePair,
      origin: harness.expectedPublicUrl,
      "sec-fetch-site": "same-origin",
    });
    expect(sameOriginCookieRes.outcome).toBe("opened_and_replied");
    expect(JSON.parse(sameOriginCookieRes.detail)).toMatchObject({ t: "input.err" });

    // (e) Pure Authorization: Bearer nx_dev_... (no cookie) with NO Origin header -> upgrades cleanly,
    //     while Bearer + mismatched Origin -> rejected (403/4403).
    const bearerNoOriginRes = await probeAguiWsOverRelay({
      authorization: `Bearer ${device.token}`,
    });
    expect(bearerNoOriginRes.outcome).toBe("opened_and_replied");
    expect(JSON.parse(bearerNoOriginRes.detail)).toMatchObject({ t: "input.err" });

    const bearerMismatchedOriginRes = await probeAguiWsOverRelay({
      authorization: `Bearer ${device.token}`,
      origin: "https://evil.example",
    });
    expect(bearerMismatchedOriginRes.outcome).toBe("rejected_403");
  });
});

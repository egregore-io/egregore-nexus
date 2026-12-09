// @vitest-environment node
import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { request as httpRequest, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { makeDispatch } from "../../routes/api/v1/$";
import { makeGetLoginHandler, makeLoginHandler } from "../httpApi/login";
import {
  createHeadlessGatewayServer,
  handleHeadlessGatewayRequest,
  type HeadlessGatewayDispatchers,
} from "../gateway/headless";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { createPeerRelayMember } from "../peer/store";
import { migrateGatewayStore } from "../store/migrations";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Buffer,
} from "../devices/crypto";
import { DeviceSessionHub } from "../devices/sessionHub";
import {
  DEFAULT_REMOTE_RELAY_URL,
  readRemoteAccessPolicy,
  updateRemoteAccessPolicy,
} from "../devices/store";
import { resolveAllowedWebAuthnOrigins } from "../devices/routes";
import {
  buildTunnelPublicUrl,
  canonicalTunnelRegisterStatement,
  extractTunnelNodeId,
  isAllowedTunnelWsPath,
  isBlockedTunnelHttpPath,
  REMOTE_TUNNEL_WS_PATH,
} from "./tunnelProtocol";
import { TunnelRelay } from "./tunnelRelay";
import { TunnelClient } from "./tunnelClient";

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

function httpOverRelay(options: {
  port: number;
  hostHeader: string;
  method?: string;
  path: string;
  headers?: Record<string, string>;
  body?: string;
}): Promise<HttpOverRelayResponse> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(
      {
        hostname: "127.0.0.1",
        port: options.port,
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
            body: Buffer.concat(chunks).toString("utf8"),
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
} = {}) {
  const { db: relayDb } = await createTempDb("nexus-t957-relay-");
  const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-t957-node-");
  const webDistDir = await createWebconsoleFixtureDir();

  // Seed a minimal agent/runtime for WS & auth testing on the node.
  await nodeDb.batch(
    [
      `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
       VALUES ('a_trisha', 'trisha', 'earl', 'agent', 'agent', '{"ownerSessionId":"local-operator"}', 100)`,
      `INSERT INTO runtime_descriptors
         (runtime_id, agent_id, session_id, harness, mode, status, updated_at)
       VALUES ('r_trisha', 'a_trisha', 's_trisha', 'codex', 'headless', 'online', 100)`,
    ],
    "write",
  );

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
    heartbeatIntervalMs: 5_000,
    idleTimeoutMs: 30_000,
  });
  await tunnelRelay.start();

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
  const nodeDispatch = makeDispatch({
    db: async () => nodeDb,
    canonicalDb: () => nodeDb,
    authMode: "local-operator",
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    tunnelClient: () => tunnelClient,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
  });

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
    aguiObserve: options.observeHandler ?? (async () => new Response("data: {}\n\n", {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    })),
    apiV1: (req) => nodeDispatch(req),
    networkMcp: async () => Response.json({ ok: true }),
    webuiApi: async (req) => {
      const path = new URL(req.url).pathname;
      if (path === "/api/login") {
        return req.method.toUpperCase() === "POST"
          ? postLoginHandler(req)
          : getLoginHandler(req);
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

  return {
    relayDb,
    relayServer,
    relayPort,
    relayHttpUrl,
    relayPublicUrl,
    relayBaseHost,
    tunnelRelay,
    nodeDb,
    nodeDir,
    nodeServer,
    nodePort,
    nodeDispatch,
    signing,
    tunnelClient: () => tunnelClient,
    webDistDir,
    expectedPublicUrl: buildTunnelPublicUrl(relayPublicUrl, signing.nodeId),
    subdomainHost: `${signing.nodeId}.${relayBaseHost}`,
  };
}

describe("T-957 Relay-Agnostic Outbound Reverse Tunnel", () => {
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
    expect(isAllowedTunnelWsPath("/api/v1/agents/a_1/acp")).toBe(true);
    expect(isAllowedTunnelWsPath("/api/v1/peer/ws")).toBe(false);
    expect(isAllowedTunnelWsPath("/api/v1/peer/relay")).toBe(false);
    expect(isAllowedTunnelWsPath(REMOTE_TUNNEL_WS_PATH)).toBe(false);

    expect(isBlockedTunnelHttpPath("/api/v1/relay/members")).toBe(true);
    expect(isBlockedTunnelHttpPath("/api/v1/relay")).toBe(true);
    expect(isBlockedTunnelHttpPath(REMOTE_TUNNEL_WS_PATH)).toBe(true);
    expect(isBlockedTunnelHttpPath("/api/v1/members")).toBe(false);
  });

  it("pre-fills DEFAULT_REMOTE_RELAY_URL (https://node.egregorelabs.io) when enabled without explicit carrier/relay and allows self-hosted override", async () => {
    const { dir, db } = await createTempDb("nexus-t957-default-relay-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `default-relay-${dir}`,
    });
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      nodeSigningIdentity: () => signing,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
    });

    // Enable without carrierMode/relayUrl -> defaults to carrierMode: "relay" and DEFAULT_REMOTE_RELAY_URL,
    // and computes deterministic effectivePublicUrl immediately even before tunnel handshake completes.
    const expectedDefaultPublicUrl = buildTunnelPublicUrl(DEFAULT_REMOTE_RELAY_URL, signing.nodeId);
    const enableRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(enableRes.status).toBe(200);
    expect(await enableRes.json()).toMatchObject({
      enabled: true,
      carrierMode: "relay",
      relayUrl: DEFAULT_REMOTE_RELAY_URL,
      defaultRelayUrl: DEFAULT_REMOTE_RELAY_URL,
      effectivePublicUrl: expectedDefaultPublicUrl,
      tunnelStatus: { state: "disabled" },
    });

    // POST /api/v1/devices/enrollments immediately populates qrPayload.publicUrl without racing handshake.
    const qrEnrollRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(qrEnrollRes.status).toBe(201);
    expect(await qrEnrollRes.json()).toMatchObject({
      qrPayload: { publicUrl: expectedDefaultPublicUrl },
    });

    // Self-hosted relay override works seamlessly.
    const customRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.selfhosted.example",
        }),
      }),
    );
    expect(customRes.status).toBe(200);
    expect(await customRes.json()).toMatchObject({
      enabled: true,
      carrierMode: "relay",
      relayUrl: "https://relay.selfhosted.example",
      defaultRelayUrl: DEFAULT_REMOTE_RELAY_URL,
    });

    // Clearing relayUrl while keeping carrierMode: "relay" restores DEFAULT_REMOTE_RELAY_URL.
    const resetRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "relay", relayUrl: null }),
      }),
    );
    expect(resetRes.status).toBe(200);
    expect(await resetRes.json()).toMatchObject({
      carrierMode: "relay",
      relayUrl: DEFAULT_REMOTE_RELAY_URL,
    });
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
          relayUrl: harness.relayHttpUrl,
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
        sql: "SELECT node_id, public_key_fingerprint, key_epoch FROM remote_tunnel_nodes WHERE node_id = ?",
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
          relayUrl: harness.relayHttpUrl,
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
      defaultRelayUrl: DEFAULT_REMOTE_RELAY_URL,
      effectivePublicUrl: harness.expectedPublicUrl,
      tunnelStatus: {
        state: "connected",
        publicUrl: harness.expectedPublicUrl,
        relayUrl: harness.relayHttpUrl,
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
      port: harness.relayPort,
      hostHeader: harness.subdomainHost,
      path: `/login?mode=device&pair=${encodeURIComponent(issued.pairingCode)}`,
    });
    expect(loginPageRes.status).toBe(200);
    expect(loginPageRes.headers["content-type"]).toContain("text/html");
    expect(loginPageRes.body).toContain("Nexus Login");

    // Static assets & path-traversal refusal over the tunnel.
    const markRes = await httpOverRelay({
      port: harness.relayPort,
      hostHeader: harness.subdomainHost,
      path: "/nexus-mark.js",
    });
    expect(markRes.status).toBe(200);
    expect(markRes.body).toContain("__NEXUS_MARK__");

    for (const traversalPath of ["/../etc/passwd", "/assets/%2e%2e/secret", "/assets/leak.txt"]) {
      const travRes = await httpOverRelay({
        port: harness.relayPort,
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
      port: harness.relayPort,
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
      port: harness.relayPort,
      hostHeader: harness.subdomainHost,
      path: "/api/v1/relay/members",
    });
    expect(blockedRelayRes.status).toBe(403);

    // 5. Full device auth over tunnel -> preserves Set-Cookie: nexus_device_session=...; Secure!
    const deviceKey = generateEd25519Key();
    const claimRes = await httpOverRelay({
      port: harness.relayPort,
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
      port: harness.relayPort,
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
      port: harness.relayPort,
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
      port: harness.relayPort,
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

    // Multi-value Set-Cookie preservation check via POST /api/login:
    // POST /api/login emits BOTH nexus_human and nexus_csrf cookies!
    const multiCookieRes = await httpOverRelay({
      port: harness.relayPort,
      hostHeader: harness.subdomainHost,
      method: "POST",
      path: "/api/login",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "earl-remote", password: "pw" }),
    });
    expect(multiCookieRes.status).toBe(200);
    const multiCookies = multiCookieRes.headers["set-cookie"] ?? [];
    expect(multiCookies.some((c) => c.startsWith("nexus_human=") && c.includes("; Secure"))).toBe(true);
    expect(multiCookies.some((c) => c.startsWith("nexus_csrf=") && c.includes("; Secure"))).toBe(true);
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
          relayUrl: harness.relayHttpUrl,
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
      port: harness.relayPort,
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
          body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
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

    // 1. End-to-end SSE streaming + client disconnect abort propagation (http.req.abort).
    await new Promise<void>((resolve, reject) => {
      const req = httpRequest(
        {
          hostname: "127.0.0.1",
          port: harness.relayPort,
          method: "GET",
          path: "/api/agui/observe?agentId=a_trisha",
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
        const ws = new WebSocket(`ws://127.0.0.1:${harness.relayPort}${forbiddenWs}`, {
          headers: { host: harness.subdomainHost },
        });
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
    const aguiWs = new WebSocket(`ws://127.0.0.1:${harness.relayPort}/api/agui/ws`, {
      headers: {
        host: harness.subdomainHost,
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
    const sseReq = httpRequest(
      {
        hostname: "127.0.0.1",
        port: harness.relayPort,
        method: "GET",
        path: "/api/agui/observe?agentId=a_trisha",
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

    // Toggle Remote Access OFF -> tunnel closes immediately, active WS & SSE abort, subsequent requests return 503!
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

    const offlineRes = await httpOverRelay({
      port: harness.relayPort,
      hostHeader: harness.subdomainHost,
      path: "/login",
    });
    expect(offlineRes.status).toBe(503);
  });
});

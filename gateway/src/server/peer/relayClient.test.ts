// @vitest-environment node
import { createHash } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";

import { COMMAND_KINDS } from "@server/command/ingress";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import type { HookDecisionsClient } from "@server/hookDecisionsClient.mjs";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalMembers } from "@server/read/canonical";
import type { SessionFanoutHub } from "@server/stream/sessionFanout";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { PeerBusBridge } from "./busBridge";
import {
  E2E_CLOSE_BUFFER_OVERFLOW,
  acceptEncryptedPeerSocket,
  connectEncryptedPeerSocket,
  rawDataToBuffer,
} from "./e2e";
import { PeerLinkManager } from "./manager";
import {
  PEER_PROTOCOL_VERSION,
  LINK_PROTOCOL_CLOSE_REASON,
  PEER_RELAY_REDACTED_FRAGMENT,
  PEER_RELAY_WS_PATH,
  decodePeerInviteCode,
} from "./protocol";
import {
  PeerRelay,
  RELAY_CLOSE_BUFFER_OVERFLOW,
  RELAY_CLOSE_MEMBER_REVOKED,
  RELAY_CLOSE_RATE_LIMITED,
  RELAY_CLOSE_SLOT_REPLACED,
  RELAY_ROLE_HEADER,
  RELAY_SESSION_HEADER,
  RELAY_SLOT_HEADER,
  type PeerRelayLimits,
} from "./relay";
import { registerPeerSessionHandlers } from "./sessionProxy";
import {
  authenticateInboundPeerToken, expireLegacyPeerLinks, getPeerLink,
  getOrCreatePeerRelaySlot, hashPeerTokenRaw, LEGACY_PEER_LINK_RENEWAL_ERROR,
} from "./store";

interface CapturedRelayTraffic {
  upgradeHeaders: string[];
  frames: Buffer[];
}

interface RelayServerHarness {
  folder: string;
  db: Client;
  relay: PeerRelay;
  server: Server;
  port: number;
  httpUrl: string;
  wsUrl: string;
  captured: CapturedRelayTraffic;
  stopRelay: () => Promise<void>;
  restartRelayOnSamePort: () => Promise<void>;
  close: () => Promise<void>;
}

interface PeerNodeHarness {
  name: string;
  ownerName: string;
  folder: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  dispatch: (request: Request) => Promise<Response>;
  close: () => Promise<void>;
}

const activeRelays: RelayServerHarness[] = [];
const activeNodes: PeerNodeHarness[] = [];

afterEach(async () => {
  vi.useRealTimers();
  for (const node of activeNodes.splice(0).reverse()) {
    await node.close().catch(() => undefined);
  }
  for (const relay of activeRelays.splice(0).reverse()) {
    await relay.close().catch(() => undefined);
  }
});

async function createRelayHarness(limits: PeerRelayLimits = {}): Promise<RelayServerHarness> {
  const folder = await mkdtemp(join(tmpdir(), "nexus-relay-client-srv-"));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "relay.sqlite")).href });
  const captured: CapturedRelayTraffic = { upgradeHeaders: [], frames: [] };

  const resolvedLimits: PeerRelayLimits = {
    maxFrameBytes: 256 * 1024,
    maxListenersPerMember: 4,
    maxTotalListeners: 32,
    maxSessionsPerMember: 8,
    maxPendingDialersPerSlot: 4,
    maxPendingFramesPerDialer: 64,
    maxPendingBytesPerDialer: 1024 * 1024,
    maxGlobalPendingBytes: 4 * 1024 * 1024,
    maxOutboundBufferedBytes: 2 * 1024 * 1024,
    dialerAcceptTimeoutMs: 2_000,
    idleTimeoutMs: 30_000,
    pingIntervalMs: 5_000,
    maxTotalSessions: 32,
    ...limits,
  };

  const makeWrappedWss = () => {
    const wss = new WebSocketServer({
      noServer: true,
      maxPayload: resolvedLimits.maxFrameBytes ?? 256 * 1024,
    });
    const origHandleUpgrade = wss.handleUpgrade.bind(wss);
    wss.handleUpgrade = ((req, socket, head, cb) => {
      captured.upgradeHeaders.push(JSON.stringify(req.headers));
      return origHandleUpgrade(req, socket, head, (ws, request) => {
        const origSend = ws.send.bind(ws);
        ws.send = ((data: unknown, ...rest: unknown[]) => {
          if (typeof data === "string") {
            captured.frames.push(Buffer.from(data, "utf8"));
          } else if (Buffer.isBuffer(data) || Array.isArray(data) || data instanceof ArrayBuffer) {
            captured.frames.push(rawDataToBuffer(data as RawData));
          }
          return (origSend as (...args: unknown[]) => unknown)(data, ...rest);
        }) as typeof ws.send;
        ws.on("message", (data: RawData) => {
          captured.frames.push(rawDataToBuffer(data));
        });
        cb(ws, request);
      });
    }) as WebSocketServer["handleUpgrade"];
    return wss;
  };

  let relay = new PeerRelay({
    db: () => db,
    enabled: true,
    wss: makeWrappedWss(),
    limits: resolvedLimits,
  });
  await relay.start();

  const startHttpServer = (targetRelay: PeerRelay, listenPort: number) => {
    const srv = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    srv.on("upgrade", (req, socket, head) => {
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (pathname === PEER_RELAY_WS_PATH) {
        void targetRelay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
        return;
      }
      socket.destroy();
    });
    return new Promise<Server>((resolve, reject) => {
      srv.once("error", reject);
      srv.listen(listenPort, "127.0.0.1", () => {
        srv.removeListener("error", reject);
        resolve(srv);
      });
    });
  };

  const server = await startHttpServer(relay, 0);
  const addr = server.address() as AddressInfo;

  const harness: RelayServerHarness = {
    folder,
    db,
    relay,
    server,
    port: addr.port,
    httpUrl: `http://127.0.0.1:${addr.port}`,
    wsUrl: `ws://127.0.0.1:${addr.port}${PEER_RELAY_WS_PATH}`,
    captured,
    async stopRelay() {
      await harness.relay.stop();
      if (harness.server.listening) {
        await new Promise<void>((resolve) => harness.server.close(() => resolve()));
      }
    },
    async restartRelayOnSamePort() {
      relay = new PeerRelay({
        db: () => db,
        enabled: true,
        wss: makeWrappedWss(),
        limits: resolvedLimits,
      });
      await relay.start();
      harness.relay = relay;
      harness.server = await startHttpServer(relay, harness.port);
    },
    async close() {
      await harness.stopRelay();
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  activeRelays.push(harness);
  return harness;
}

async function createPeerNode(
  name: string,
  ownerName: string,
  options: {
    relayUrl?: string;
    relayToken?: string;
    allowTalkMode?: boolean;
    e2eHandshakeTimeoutMs?: number;
    relayAcceptOpenTimeoutMs?: number;
    maxPendingRelayAccepts?: number;
    maxPreAuthBytesPerChannel?: number;
    maxTotalPreAuthBytes?: number;
    reconnectInitialMs?: number;
    reconnectMaxMs?: number;
    pingIntervalMs?: number;
    now?: () => number;
    dbFactory?: (realDb: Client) => Promise<Client> | Client;
    existingDb?: { db: Client; folder: string };
  } = {},
): Promise<PeerNodeHarness> {
  const folder = options.existingDb?.folder ?? (await mkdtemp(join(tmpdir(), `nexus-relay-node-${name}-`)));
  const db =
    options.existingDb?.db ??
    (await createGatewayStore({ url: pathToFileURL(join(folder, "node.sqlite")).href }));
  const bus = new GatewayChangeBus();
  const seenIdem = new Map<string, string>();
  let seq = 0;
  let msgSeq = 0;
  let bridgeRef: PeerBusBridge | undefined;

  const projectEvent = async (kind: CanonicalProjectionEvent["kind"], payload: Record<string, unknown>) => {
    seq += 1;
    const event: CanonicalProjectionEvent = {
      version: 1,
      daemonEpoch: `epoch_${name}`,
      seq,
      eventId: `ev_${name}_${seq}`,
      occurredAt: Date.now(),
      kind,
      payload,
    };
    const applied = await applyCanonicalProjection(db, event);
    if (applied === "applied" && kind === "message.accepted" && bridgeRef) {
      await bridgeRef.onLocalMessageAccepted(event);
    }
  };

  const commands: CommandIntentSender = {
    async submit<T = unknown>(
      kind: string,
      req: unknown,
      caller?: GatewayCallerIdentity,
      opts?: { idempotencyKey?: string },
    ): Promise<T> {
      if (kind === COMMAND_KINDS.messagePostSend) {
        const sendReq = req as SendRequest;
        const idemKey = opts?.idempotencyKey ?? sendReq.idempotencyKey;
        if (idemKey && seenIdem.has(idemKey)) {
          return { messageId: seenIdem.get(idemKey)! } as T;
        }
        if (sendReq.to.verb === "dm") {
          const byId = sendReq.to.agentId
            ? await db.execute({
                sql: "SELECT agent_id, name FROM identities WHERE agent_id = ? LIMIT 1",
                args: [sendReq.to.agentId],
              })
            : { rows: [] };
          if (!byId.rows[0]) {
            throw new GatewayError(404, "dm recipient not found");
          }
          msgSeq += 1;
          const messageId = `m_${name}_${msgSeq}`;
          if (idemKey) seenIdem.set(idemKey, messageId);
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName: caller?.name ?? ownerName,
            fromAgentId: caller?.agentId,
            toName: String(byId.rows[0].name),
            toAgentId: String(byId.rows[0].agent_id),
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: caller?.name ?? ownerName,
              kind: caller?.kind ?? Kind.Human,
              locality: caller?.locality ?? Locality.Local,
            },
            createdAt: Date.now(),
          });
          return { messageId } as T;
        }
      }
      return null as T;
    },
  };

  const hookDecisions = {
    list: async () => [],
    subscribe: () => () => {},
  } as unknown as HookDecisionsClient;

  const fanout = {
    subscribe: () => ({ close() {} }),
  } as unknown as SessionFanoutHub;

  let managerRef: PeerLinkManager | undefined;
  const dispatch = makeDispatch({
    db: async () => db,
    readDb: async () => {
      throw new Error("legacy read DB unused");
    },
    canonicalDb: () => db,
    authMode: "local",
    commands,
    messagePost: {
      send: (req, caller, opts) =>
        commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
    },
    humanReads: {
      markDelivered: async () => 0,
    },
    hookDecisions,
    sessionEvents: { fanout, heartbeatIntervalMs: 10 },
    recording: () => ({
      gateway: `gw_${name}`,
      status: async () => ({ available: true, sizeBytes: 128 }),
      history: async () => ({ items: [], hasMore: false }),
    }),
    peerLinks: () => managerRef,
    peerBus: () => bridgeRef,
  });

  const manager = new PeerLinkManager({
    db: () => (options.dbFactory ? options.dbFactory(db) : db),
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    localOwnerName: () => ownerName,
    allowTalkMode: options.allowTalkMode ?? true,
    relayUrl: options.relayUrl ?? "",
    relayToken: options.relayToken ?? "",
    changeBus: bus,
    reconnectInitialMs: options.reconnectInitialMs ?? 50,
    reconnectMaxMs: options.reconnectMaxMs ?? 150,
    pingIntervalMs: options.pingIntervalMs ?? 5_000,
    rosterDebounceMs: 15,
    ...(options.e2eHandshakeTimeoutMs !== undefined
      ? { e2eHandshakeTimeoutMs: options.e2eHandshakeTimeoutMs }
      : {}),
    ...(options.relayAcceptOpenTimeoutMs !== undefined
      ? { relayAcceptOpenTimeoutMs: options.relayAcceptOpenTimeoutMs }
      : {}),
    ...(options.maxPendingRelayAccepts !== undefined
      ? { maxPendingRelayAccepts: options.maxPendingRelayAccepts }
      : {}),
    ...(options.maxPreAuthBytesPerChannel !== undefined
      ? { maxPreAuthBytesPerChannel: options.maxPreAuthBytesPerChannel }
      : {}),
    ...(options.maxTotalPreAuthBytes !== undefined
      ? { maxTotalPreAuthBytes: options.maxTotalPreAuthBytes }
      : {}),
    ...(options.now ? { now: options.now } : {}),
  });
  managerRef = manager;

  const bridge = new PeerBusBridge({
    manager,
    db: () => db,
    commands,
    changeBus: bus,
    localOperatorName: () => ownerName,
  });
  bridgeRef = bridge;
  bridge.register();

  registerPeerSessionHandlers(manager, {
    db: () => db,
    hookDecisions: () => hookDecisions,
    apiV1: async (request) => dispatch(request),
    prompt: async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
    interrupt: async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
  });

  await manager.start();

  const node: PeerNodeHarness = {
    name,
    ownerName,
    folder,
    db,
    bus,
    manager,
    bridge,
    dispatch: (request) => dispatch(request),
    async close() {
      await manager.stop();
      if (!options.existingDb) {
        db.close();
        await rm(folder, { recursive: true, force: true });
      }
    },
  };
  activeNodes.push(node);
  return node;
}

async function seedLocalAgent(
  db: Client,
  bus: GatewayChangeBus,
  agent: { agentId: string; name: string; sessionId: string },
): Promise<void> {
  const now = Date.now();
  await db.execute({
    sql: `INSERT INTO identities (agent_id, name, owner, tier, metadata_json, updated_at)
          VALUES (?, ?, 'earl', 'agent', ?, ?)`,
    args: [
      agent.agentId,
      agent.name,
      JSON.stringify({ kind: "agent", defaultHarness: "claude" }),
      now,
    ],
  });
  await db.execute({
    sql: `INSERT INTO runtime_descriptors
          (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
          VALUES (?, ?, ?, 'claude', 'headless', 'acp', '/tmp', 'online', ?)`,
    args: [agent.sessionId, agent.agentId, agent.sessionId, now],
  });
  bus.publish("runtime-snapshots");
  bus.publish("fleet-roster");
}

async function jsonRequest(
  node: PeerNodeHarness,
  method: string,
  path: string,
  body?: unknown,
): Promise<{ status: number; body: unknown }> {
  const res = await node.dispatch(
    new Request(`http://127.0.0.1${path}`, {
      method,
      headers: body !== undefined ? { "content-type": "application/json" } : {},
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    }),
  );
  return { status: res.status, body: await res.json().catch(() => null) };
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("timed out waiting for relay client condition");
}

describe("Peer relay client + E2E integration", () => {
  it("T1006: decrypts a legacy rejection PSK only to return an actionable 4403 before application admission", async () => {
    const relay = await createRelayHarness();
    const { token: relayToken } = await relay.relay.createMember("legacy-host");
    const host = await createPeerNode("legacy-host", "Earl", { relayUrl: relay.httpUrl, relayToken });
    const { token } = await host.manager.createInboundLink("legacy-guest", undefined, "talk");
    await host.db.execute("UPDATE peer_links SET protocol_version=1 WHERE node_name='legacy-guest'");
    await expireLegacyPeerLinks(host.db);
    const retired = await getPeerLink(host.db, "legacy-guest");
    expect(retired).toMatchObject({ protocolVersion: 1, status: "error", lastError: LEGACY_PEER_LINK_RENEWAL_ERROR });
    expect(await authenticateInboundPeerToken(host.db, token, "legacy-guest", Date.now(), "legacy-host")).toBeNull();
    const slot = await getOrCreatePeerRelaySlot(host.db);
    await waitFor(() => relay.relay.getStats().activeListeners === 1);
    const ws = new WebSocket(relay.wsUrl, { headers: { [RELAY_ROLE_HEADER]: "connect", [RELAY_SLOT_HEADER]: slot } });
    ws.on("error", () => undefined);
    let encrypted: Awaited<ReturnType<typeof connectEncryptedPeerSocket>> | undefined;
    try {
      await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
      encrypted = await connectEncryptedPeerSocket(ws, { psk: hashPeerTokenRaw(token), handshakeTimeoutMs: 2000 });
      const applicationFrames: string[] = [];
      encrypted.on("message", data => applicationFrames.push(rawDataToBuffer(data).toString("utf8")));
      encrypted.on("error", () => undefined);
      const closed = new Promise<{ code: number; reason: string }>((resolve, reject) => {
        const timer = setTimeout(() => { encrypted?.terminate(); reject(new Error("legacy relay rejection timed out")); }, 2000);
        encrypted!.once("close", (code, reason) => { clearTimeout(timer); resolve({ code, reason: reason.toString("utf8") }); });
      });
      // Pre-floor binaries send this old peer.auth shape after the unchanged E2E handshake.
      encrypted.send(JSON.stringify({ t: "peer.auth", node: "legacy-guest", token }));
      expect(await closed).toEqual({ code: 4403, reason: LINK_PROTOCOL_CLOSE_REASON });
      expect(applicationFrames).toEqual([]);
      expect(host.manager.isPeerConnected("legacy-guest")).toBe(false);
      expect(await getPeerLink(host.db, "legacy-guest")).toMatchObject({
        protocolVersion: 1, status: "error", generation: retired!.generation,
        lastError: LEGACY_PEER_LINK_RENEWAL_ERROR,
      });
      expect((await getPeerLink(host.db, "legacy-guest"))?.remoteNodeId).toBeUndefined();
      expect((await host.db.execute("SELECT COUNT(*) AS n FROM peer_remote_agents")).rows[0]?.n).toBe(0);
    } finally {
      encrypted?.terminate();
      ws.terminate();
    }
  });

  it("establishes a Talk link through the relay, delivers DMs without leaking token/plaintext, redacts slot, and reconnects after relay drop", async () => {
    const relayHarness = await createRelayHarness();
    const { token: earlRelayToken } = await relayHarness.relay.createMember("earl-laptop");

    const earl = await createPeerNode("earl", "Earl", {
      relayUrl: relayHarness.httpUrl,
      relayToken: earlRelayToken,
    });
    // Milan is behind NAT too and needs NO relay token to dial.
    const milan = await createPeerNode("milan", "Milan");

    await seedLocalAgent(earl.db, earl.bus, {
      agentId: "a_earl_claude",
      name: "claude",
      sessionId: "s_earl_claude",
    });

    // Slot ID is persisted in DB and remains identical across restarts.
    const slot = await getOrCreatePeerRelaySlot(earl.db);
    expect(slot).toMatch(/^[A-Za-z0-9_-]{43}$/);

    // Wait for Earl's listen control socket to register on the relay.
    await waitFor(() => relayHarness.relay.getStats().activeListeners === 1);

    // 1. Earl creates a Talk invite (relay URL emitted automatically since no publicUrl given).
    const createRes = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(createRes.status).toBe(201);
    const created = createRes.body as { token: string; inviteCode: string };
    expect(created.inviteCode).toMatch(/^nxinvite_/);
    const decoded = decodePeerInviteCode(created.inviteCode)!;
    expect(decoded.url).toBe(`relay+ws://127.0.0.1:${relayHarness.port}${PEER_RELAY_WS_PATH}#${slot}`);

    // Preview redacts the secret slot fragment and skips direct HTTP probe for relay URLs.
    const previewRes = await jsonRequest(milan, "POST", "/api/v1/links/accept/preview", {
      inviteCode: created.inviteCode,
    });
    expect(previewRes.status).toBe(200);
    expect(previewRes.body).toMatchObject({
      machine: "earl",
      mode: "talk",
      url: `relay+ws://127.0.0.1:${relayHarness.port}${PEER_RELAY_WS_PATH}${PEER_RELAY_REDACTED_FRAGMENT}`,
      status: "valid",
    });

    // 2. Milan accepts -> link goes `pending` and `connected` over E2E-encrypted relay splice.
    const acceptRes = await jsonRequest(milan, "POST", "/api/v1/links/accept", {
      inviteCode: created.inviteCode,
    });
    expect(acceptRes.status).toBe(201);
    const acceptBody = acceptRes.body as { link: { url?: string } };
    expect(acceptBody.link.url).toBe(
      `relay+ws://127.0.0.1:${relayHarness.port}${PEER_RELAY_WS_PATH}${PEER_RELAY_REDACTED_FRAGMENT}`,
    );

    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "milan" && l.approvalState === "pending" && l.status === "connected",
      ),
    );
    await waitFor(async () =>
      (await milan.manager.listLinks()).some(
        (l) => l.node === "earl" && l.approvalState === "pending" && l.status === "connected",
      ),
    );

    // 3. Slot redaction in GET /api/v1/links and link detail.
    const linksRes = await jsonRequest(milan, "GET", "/api/v1/links");
    expect(linksRes.status).toBe(200);
    expect(JSON.stringify(linksRes.body)).not.toContain(slot);
    const milanLink = (linksRes.body as { links: Array<{ node: string; url?: string }> }).links.find(
      (l) => l.node === "earl",
    );
    expect(milanLink?.url).toBe(
      `relay+ws://127.0.0.1:${relayHarness.port}${PEER_RELAY_WS_PATH}${PEER_RELAY_REDACTED_FRAGMENT}`,
    );

    const detailRes = await jsonRequest(milan, "GET", "/api/v1/links/earl");
    expect(detailRes.status).toBe(200);
    expect(JSON.stringify(detailRes.body)).not.toContain(slot);

    // Zero agents visible before Earl approves.
    expect(await canonicalMembers(milan.db)).toHaveLength(0);

    // 4. Earl approves Milan and grants `a_earl_claude`.
    const approveRes = await jsonRequest(earl, "POST", "/api/v1/links/milan/approve");
    expect(approveRes.status).toBe(200);

    const grantRes = await jsonRequest(earl, "POST", "/api/v1/links/milan/grants", {
      subjectKind: "agent",
      subjectId: "a_earl_claude",
    });
    expect(grantRes.status).toBe(201);

    await waitFor(async () =>
      (await canonicalMembers(milan.db)).some(
        (m) => m.name === "claude@earl" && m.presence === "online",
      ),
    );

    // 5. Milan sends a DM to `claude@earl`; verify delivery and E2E secrecy on the relay.
    const dmBodyText = "secret-relay-dm-body-e2e-check-987654";
    const dmRes = await jsonRequest(milan, "POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_earl_claude", name: "claude@earl" },
      body: dmBodyText,
    });
    expect(dmRes.status).toBe(201);

    await waitFor(async () => {
      const rows = await earl.db.execute("SELECT body FROM bus_messages WHERE kind = 'dm'");
      return rows.rows.some((r) => String(r.body) === dmBodyText);
    });

    const allRelayHeaders = relayHarness.captured.upgradeHeaders.join("\n");
    const allRelayFramesUtf8 = Buffer.concat(relayHarness.captured.frames).toString("utf8");
    expect(allRelayHeaders).not.toContain(created.token);
    expect(allRelayFramesUtf8).not.toContain(created.token);
    expect(allRelayFramesUtf8).not.toContain(dmBodyText);

    // 6. Drop the relay and bring it back on the same port -> both listener and dialer reconnect.
    await relayHarness.stopRelay();
    await waitFor(async () =>
      (await canonicalMembers(milan.db)).some(
        (m) => m.name === "claude@earl" && m.presence === "unreachable",
      ),
    );

    await relayHarness.restartRelayOnSamePort();
    await waitFor(() => relayHarness.relay.getStats().activeListeners === 1);
    await waitFor(async () =>
      (await canonicalMembers(milan.db)).some(
        (m) => m.name === "claude@earl" && m.presence === "online",
      ),
    );

    // Verify Earl's persistent slot survives a manager restart on the same DB.
    await earl.manager.stop();
    const restartedEarl = await createPeerNode("earl", "Earl", {
      relayUrl: relayHarness.httpUrl,
      relayToken: earlRelayToken,
      existingDb: { db: earl.db, folder: earl.folder },
    });
    expect(await getOrCreatePeerRelaySlot(restartedEarl.db)).toBe(slot);
    await waitFor(async () =>
      (await canonicalMembers(milan.db)).some(
        (m) => m.name === "claude@earl" && m.presence === "online",
      ),
    );
  });

  it("detects a dead peer behind a live relay within ~15s via encrypted peer.ping/peer.pong", async () => {
    const relayHarness = await createRelayHarness({
      idleTimeoutMs: 60_000,
      pingIntervalMs: 15_000,
    });
    const { token: earlRelayToken } = await relayHarness.relay.createMember("earl-silent");
    const slot = "slot_silent_dead_peer_test_1234567890";
    const linkToken = "nxlink_silent_relay_peer_token_123456";
    const psk = hashPeerTokenRaw(linkToken);

    let fakeNow = 2_000_000;
    const milan = await createPeerNode("milan", "Milan", {
      pingIntervalMs: 5_000,
      now: () => fakeNow,
    });

    // Emulate a listening peer behind the live relay that completes handshake + roster
    // and then stops sending encrypted frames (`peer.pong`), while the relay stays open.
    const listenerWs = new WebSocket(relayHarness.wsUrl, {
      headers: {
        [RELAY_ROLE_HEADER]: "listen",
        [RELAY_SLOT_HEADER]: slot,
        authorization: `Bearer ${earlRelayToken}`,
      },
    });
    await new Promise<void>((resolve, reject) => {
      listenerWs.once("open", () => resolve());
      listenerWs.once("error", reject);
    });

    const acceptSockets: WebSocket[] = [];
    listenerWs.on("message", (raw) => {
      const msg = JSON.parse(String(raw)) as { t?: string; session?: string };
      if (msg.t !== "relay.incoming" || !msg.session) return;
      const acceptWs = new WebSocket(relayHarness.wsUrl, {
        headers: {
          [RELAY_ROLE_HEADER]: "accept",
          [RELAY_SESSION_HEADER]: msg.session,
          authorization: `Bearer ${earlRelayToken}`,
        },
      });
      acceptSockets.push(acceptWs);
      acceptWs.once("open", () => {
        void acceptEncryptedPeerSocket(acceptWs, { candidatePsks: [psk] })
          .then((enc) => {
            enc.on("message", (plainRaw) => {
              const frame = JSON.parse(String(plainRaw)) as { t?: string };
              if (frame.t === "peer.hello") {
                enc.send(
                  JSON.stringify({
                    t: "peer.welcome",
                    linkProtocolVersion: 2,
                    version: PEER_PROTOCOL_VERSION,
                    node: "earl",
                    ownerName: "Earl",
                    fingerprint: "nxk_earl",
                    approvalState: "approved",
                    capabilities: ["roster", "session-proxy", "bus"],
                  }),
                );
                enc.send(
                  JSON.stringify({
                    t: "roster.snapshot",
                    node: "earl",
                    revision: 1,
                    agents: [
                      {
                        agentId: "a_earl_claude",
                        name: "claude",
                        sessionId: "s_earl_claude",
                        runtimeId: "s_earl_claude",
                        harness: "claude",
                        mode: "headless",
                        presence: "online",
                        active: true,
                        startedAt: fakeNow,
                        updatedAt: fakeNow,
                      },
                    ],
                  }),
                );
              }
              // Intentionally ignore `peer.ping` frames to simulate a dead peer behind a live relay.
            });
          })
          .catch(() => undefined);
      });
    });

    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    try {
      await milan.manager.addOutboundLink(
        "earl",
        `relay+ws://127.0.0.1:${relayHarness.port}${PEER_RELAY_WS_PATH}#${slot}`,
        linkToken,
        "talk",
      );

      await waitFor(async () =>
        (await canonicalMembers(milan.db)).some(
          (m) => m.name === "claude@earl" && m.presence === "online",
        ),
      );

      // Tick 1 (5s) and Tick 2 (10s): within 11s cutoff (5_000 * 2 + 1_000), still online.
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(
        (await canonicalMembers(milan.db)).find((m) => m.name === "claude@earl")?.presence,
      ).toBe("online");

      // Tick 3 (15s > 11s): encrypted heartbeat cutoff terminates socket and marks unreachable.
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      await waitFor(async () =>
        (await canonicalMembers(milan.db)).some(
          (m) => m.name === "claude@earl" && m.presence === "unreachable",
        ),
      );
    } finally {
      vi.useRealTimers();
      for (const s of acceptSockets) {
        try {
          s.terminate();
        } catch {
          /* ignore */
        }
      }
      try {
        listenerWs.terminate();
      } catch {
        /* ignore */
      }
    }
  });

  it("reconnects listener control socket with backoff on 4413, 4429, and 4409 closes", async () => {
    const closeSequence = [
      RELAY_CLOSE_BUFFER_OVERFLOW,
      RELAY_CLOSE_RATE_LIMITED,
      RELAY_CLOSE_SLOT_REPLACED,
    ];
    let connectionCount = 0;
    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      wss.handleUpgrade(req, socket, head, (ws) => {
        connectionCount += 1;
        const code = closeSequence.shift();
        if (code !== undefined) {
          ws.close(code, `simulated-${code}`);
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.removeListener("error", reject);
        resolve();
      });
    });

    const port = (server.address() as AddressInfo).port;
    try {
      const node = await createPeerNode("earl-backoff", "Earl", {
        relayUrl: `http://127.0.0.1:${port}`,
        relayToken: "nxrelay_test_backoff_token_1234567890",
      });
      await waitFor(() => connectionCount >= 4 && closeSequence.length === 0);
      await node.close();
    } finally {
      for (const client of wss.clients) {
        try {
          client.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("does not auto-reconnect listener control socket on 4401 (member revoked) and logs a clear error", async () => {
    const relayHarness = await createRelayHarness();
    const { member, token } = await relayHarness.relay.createMember("revoked-listener");
    const stderrChunks: string[] = [];
    const stderrSpy = vi
      .spyOn(process.stderr, "write")
      .mockImplementation(((chunk: unknown) => {
        stderrChunks.push(String(chunk));
        return true;
      }) as typeof process.stderr.write);

    try {
      await createPeerNode("earl-revoked", "Earl", {
        relayUrl: relayHarness.httpUrl,
        relayToken: token,
      });

      await waitFor(() => relayHarness.relay.getStats().activeListeners === 1);

      await relayHarness.relay.revokeMember(member.memberId);
      await waitFor(() => relayHarness.relay.getStats().activeListeners === 0);
      await waitFor(() =>
        stderrChunks.some((line) => line.includes("4401") && line.includes("auto-reconnect disabled")),
      );

      const failuresBefore = relayHarness.relay.getStats().totalAuthFailures;
      await new Promise((resolve) => setTimeout(resolve, 250));
      expect(relayHarness.relay.getStats().activeListeners).toBe(0);
      expect(relayHarness.relay.getStats().totalAuthFailures).toBe(failuresBefore);
      expect(RELAY_CLOSE_MEMBER_REVOKED).toBe(4401);
    } finally {
      stderrSpy.mockRestore();
    }
  });

  it("R1: guards failed responder accepts and early direct-upgrade refusals against raw errors while CLOSING", async () => {
    // 1. Failed responder accept (E2E timeout) followed by malformed raw frame during CLOSING.
    let listenerWs: WebSocket | undefined;
    let acceptRawSocket: Socket | undefined;
    let acceptWs: WebSocket | undefined;
    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      const role = req.headers[RELAY_ROLE_HEADER];
      if (role === "accept") {
        acceptRawSocket = socket as Socket;
      }
      wss.handleUpgrade(req, socket, head, (ws) => {
        if (role === "listen") {
          listenerWs = ws;
        } else if (role === "accept") {
          acceptWs = ws;
        }
      });
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.removeListener("error", reject);
        resolve();
      });
    });
    const port = (server.address() as AddressInfo).port;
    try {
      await createPeerNode("earl-r1-resp", "Earl", {
        relayUrl: `http://127.0.0.1:${port}`,
        relayToken: "nxrelay_r1_resp_token_1234567890",
        e2eHandshakeTimeoutMs: 70,
      });
      await waitFor(() => listenerWs?.readyState === WebSocket.OPEN);

      listenerWs!.send(
        JSON.stringify({ t: "relay.incoming", session: "sess_r1_closing_err_00000001" }),
      );
      await waitFor(() => acceptWs?.readyState === WebSocket.OPEN);

      // Keep server side from echoing a close frame immediately; wait for client E2E timeout close,
      // then inject an invalid/malformed WS frame (RSV1 + invalid opcode/UTF-8) while CLOSING.
      const closeFrameReceived = new Promise<void>((resolve) => {
        acceptWs!.once("close", () => resolve());
      });
      await new Promise((r) => setTimeout(r, 95));
      if (acceptRawSocket && !acceptRawSocket.destroyed) {
        // Send an unmasked malformed control frame with invalid payload/RSV bits to trigger ws error on client.
        acceptRawSocket.write(Buffer.from([0xf8, 0x02, 0x03, 0xe8]));
      }
      await closeFrameReceived;

      // 2. Early direct-upgrade refusal (stopped between auth and wss.handleUpgrade callback) -> 1008 + malformed frame during CLOSING without uncaught error.
      const hostNode = await createPeerNode("earl-r1-direct", "Earl");
      const { token: talkToken } = await hostNode.manager.createInboundLink("milan", undefined, "talk");
      const directSrv = createServer((_req, res) => {
        res.statusCode = 404;
        res.end();
      });
      directSrv.on("upgrade", (req, socket, head) => {
        const origWrite = socket.write.bind(socket);
        let triggeredStop = false;
        socket.write = ((chunk: unknown, ...rest: unknown[]) => {
          if (!triggeredStop && String(chunk).includes("101 Switching Protocols")) {
            triggeredStop = true;
            void hostNode.manager.stop();
          }
          return (origWrite as (...a: unknown[]) => boolean)(chunk, ...rest);
        }) as typeof socket.write;
        void hostNode.manager.handleUpgrade(req, socket, head);
      });
      await new Promise<void>((resolve, reject) => {
        directSrv.once("error", reject);
        directSrv.listen(0, "127.0.0.1", () => {
          directSrv.removeListener("error", reject);
          resolve();
        });
      });
      const directPort = (directSrv.address() as AddressInfo).port;
      try {
        const client = new WebSocket(`ws://127.0.0.1:${directPort}/api/v1/peer/ws`, {
          headers: {
            authorization: `Bearer ${talkToken}`,
            "x-nexus-link-protocol": "2",
            "x-nexus-peer-node": "milan",
          },
        });
        client.once("open", () => {
          // Send a malformed frame (RSV bits set) so server ws Receiver emits error while CLOSING.
          const rawSock = (client as unknown as { _socket?: Socket })._socket;
          if (rawSock && !rawSock.destroyed) {
            rawSock.write(Buffer.from([0xf8, 0x02, 0x03, 0xe8]));
          }
        });
        const clientClosed = await new Promise<{ code: number }>((resolve, reject) => {
          client.once("close", (code) => resolve({ code }));
          client.once("error", reject);
        });
        expect(clientClosed.code).toBe(1008);
      } finally {
        await new Promise<void>((resolve) => directSrv.close(() => resolve()));
      }
    } finally {
      for (const c of wss.clients) {
        try {
          c.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("R2: handles 101 Switching Protocols coalesced in one write with initiator e2e.hello", async () => {
    let listenerWs: WebSocket | undefined;
    let acceptSocket: Socket | undefined;
    const wss = new WebSocketServer({ noServer: true });
    let pendingHelloPayload: Buffer | undefined;

    const encodeServerTextFrame = (payload: Buffer): Buffer => {
      if (payload.byteLength < 126) {
        return Buffer.concat([Buffer.from([0x81, payload.byteLength]), payload]);
      }
      const hdr = Buffer.allocUnsafe(4);
      hdr[0] = 0x81;
      hdr[1] = 126;
      hdr.writeUInt16BE(payload.byteLength, 2);
      return Buffer.concat([hdr, payload]);
    };

    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      const role = req.headers[RELAY_ROLE_HEADER];
      if (role === "listen") {
        wss.handleUpgrade(req, socket, head, (ws) => {
          listenerWs = ws;
        });
        return;
      }
      if (role === "accept") {
        // Manually write HTTP 101 + initiator `e2e.hello` frame in ONE single `socket.write` call!
        acceptSocket = socket as Socket;
        const wsKey = String(req.headers["sec-websocket-key"] ?? "");
        const acceptDigest = createHash("sha1")
          .update(`${wsKey}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
          .digest("base64");
        const http101 = Buffer.from(
          "HTTP/1.1 101 Switching Protocols\r\n" +
            "Upgrade: websocket\r\n" +
            "Connection: Upgrade\r\n" +
            `Sec-WebSocket-Accept: ${acceptDigest}\r\n` +
            "\r\n",
          "utf8",
        );
        const coalesced = Buffer.concat([http101, encodeServerTextFrame(pendingHelloPayload!)]);
        acceptSocket.write(coalesced);
      }
    });

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.removeListener("error", reject);
        resolve();
      });
    });
    const port = (server.address() as AddressInfo).port;

    try {
      const earl = await createPeerNode("earl-r2", "Earl", {
        relayUrl: `http://127.0.0.1:${port}`,
        relayToken: "nxrelay_r2_token_123456789012345",
      });
      const { token: linkToken } = await earl.manager.createInboundLink("milan", undefined, "talk");
      const psk = hashPeerTokenRaw(linkToken);
      await waitFor(() => listenerWs?.readyState === WebSocket.OPEN);

      // Build a raw WebSocket pair to drive `connectEncryptedPeerSocket` through our coalesced raw TCP pipe.
      const bridgeWss = new WebSocketServer({ noServer: true });
      const bridgeSrv = createServer((_req, res) => {
        res.statusCode = 404;
        res.end();
      });
      let initiatorServerWs: WebSocket | undefined;
      bridgeSrv.on("upgrade", (req, socket, head) => {
        bridgeWss.handleUpgrade(req, socket, head, (ws) => {
          initiatorServerWs = ws;
        });
      });
      await new Promise<void>((resolve, reject) => {
        bridgeSrv.once("error", reject);
        bridgeSrv.listen(0, "127.0.0.1", () => {
          bridgeSrv.removeListener("error", reject);
          resolve();
        });
      });
      const bridgePort = (bridgeSrv.address() as AddressInfo).port;

      try {
        const initClientWs = new WebSocket(`ws://127.0.0.1:${bridgePort}`);
        await new Promise<void>((resolve, reject) => {
          initClientWs.once("open", () => resolve());
          initClientWs.once("error", reject);
        });
        await waitFor(() => initiatorServerWs?.readyState === WebSocket.OPEN);

        const firstHelloCaptured = new Promise<Buffer>((resolve) => {
          initiatorServerWs!.once("message", (raw) => resolve(rawDataToBuffer(raw)));
        });
        const initE2ePromise = connectEncryptedPeerSocket(initClientWs, { psk });
        pendingHelloPayload = await firstHelloCaptured;

        // Parse responder WebSocket frames from `acceptSocket` and forward directly to `initiatorServerWs`,
        // and vice versa, AFTER the coalesced 101+hello write.
        let recvBuf = Buffer.alloc(0);
        const parseClientFrames = (chunk: Buffer) => {
          recvBuf = Buffer.concat([recvBuf, chunk]);
          while (recvBuf.byteLength >= 2) {
            const b0 = recvBuf[0]!;
            const b1 = recvBuf[1]!;
            const masked = (b1 & 0x80) !== 0;
            let len = b1 & 0x7f;
            let offset = 2;
            if (len === 126) {
              if (recvBuf.byteLength < 4) return;
              len = recvBuf.readUInt16BE(2);
              offset = 4;
            } else if (len === 127) {
              if (recvBuf.byteLength < 10) return;
              len = Number(recvBuf.readBigUInt64BE(2));
              offset = 10;
            }
            const maskLen = masked ? 4 : 0;
            if (recvBuf.byteLength < offset + maskLen + len) return;
            const maskKey = masked ? recvBuf.subarray(offset, offset + 4) : undefined;
            const payload = Buffer.from(recvBuf.subarray(offset + maskLen, offset + maskLen + len));
            if (maskKey) {
              for (let i = 0; i < payload.byteLength; i += 1) {
                payload[i] = payload[i]! ^ maskKey[i % 4]!;
              }
            }
            recvBuf = recvBuf.subarray(offset + maskLen + len);
            const opcode = b0 & 0x0f;
            if (opcode === 0x01 || opcode === 0x02) {
              initiatorServerWs!.send(payload, { binary: opcode === 0x02 });
            }
          }
        };

        initiatorServerWs!.on("message", (raw, isBinary) => {
          const data = rawDataToBuffer(raw);
          if (acceptSocket && !acceptSocket.destroyed) {
            const opcodeByte = isBinary ? 0x82 : 0x81;
            const hdr =
              data.byteLength < 126
                ? Buffer.from([opcodeByte, data.byteLength])
                : (() => {
                    const b = Buffer.allocUnsafe(4);
                    b[0] = opcodeByte;
                    b[1] = 126;
                    b.writeUInt16BE(data.byteLength, 2);
                    return b;
                  })();
            acceptSocket.write(Buffer.concat([hdr, data]));
          }
        });

        listenerWs!.send(
          JSON.stringify({ t: "relay.incoming", session: "sess_r2_coalesced_101_00001" }),
        );
        await waitFor(() => acceptSocket !== undefined);
        acceptSocket!.on("data", parseClientFrames);

        const initEnc = await initE2ePromise;
        const welcomed = new Promise<{ t: string; node: string; approvalState: string }>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("timed out waiting for peer.welcome")), 3_000);
          initEnc.on("message", (plain) => {
            const msg = JSON.parse(rawDataToBuffer(plain).toString("utf8")) as {
              t: string;
              node: string;
              approvalState: string;
            };
            if (msg.t === "peer.welcome") {
              clearTimeout(timer);
              resolve(msg);
            }
          });
        });

        // Coalesce `peer.auth` and `peer.hello` right after E2E confirm.
        initEnc.send(JSON.stringify({ t: "peer.auth", linkProtocolVersion: 2, node: "milan", token: linkToken }));
        initEnc.send(
          JSON.stringify({
            t: "peer.hello",
            linkProtocolVersion: 2,
            version: PEER_PROTOCOL_VERSION,
            node: "milan",
            ownerName: "Milan",
            fingerprint: "nxk_milan",
          }),
        );

        const welcome = await welcomed;
        expect(welcome.t).toBe("peer.welcome");
        expect(welcome.node).toBe("earl-r2");
        expect(welcome.approvalState).toBe("approved");
        initEnc.close();
      } finally {
        for (const c of bridgeWss.clients) {
          try {
            c.terminate();
          } catch {
            /* ignore */
          }
        }
        await new Promise<void>((resolve) => bridgeWss.close(() => resolve()));
        await new Promise<void>((resolve) => bridgeSrv.close(() => resolve()));
      }
    } finally {
      try {
        acceptSocket?.destroy();
      } catch {
        /* ignore */
      }
      for (const c of wss.clients) {
        try {
          c.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("R3: deduplicates relay.incoming sessions, caps concurrent pending accepts, enforces opening deadline, and enforces per-channel & aggregate pre-auth byte budgets", async () => {
    // Part A: session deduplication, concurrent cap (2), opening deadline (120ms), and slot release.
    let listenerWs: WebSocket | undefined;
    const seenSessions: string[] = [];
    const stalledSockets: Socket[] = [];
    let stallUpgrades = true;
    let openUpgrades = 0;

    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      const role = req.headers[RELAY_ROLE_HEADER];
      if (role === "listen") {
        wss.handleUpgrade(req, socket, head, (ws) => {
          listenerWs = ws;
        });
        return;
      }
      if (role === "accept") {
        const sid = String(req.headers[RELAY_SESSION_HEADER] ?? "");
        seenSessions.push(sid);
        if (stallUpgrades) {
          const sock = socket as Socket;
          sock.resume();
          sock.on("error", () => sock.destroy());
          sock.on("end", () => sock.destroy());
          stalledSockets.push(sock);
          return;
        }
        openUpgrades += 1;
        wss.handleUpgrade(req, socket, head, () => undefined);
      }
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.removeListener("error", reject);
        resolve();
      });
    });
    const port = (server.address() as AddressInfo).port;

    try {
      await createPeerNode("earl-r3-cap", "Earl", {
        relayUrl: `http://127.0.0.1:${port}`,
        relayToken: "nxrelay_r3_cap_token_1234567890",
        maxPendingRelayAccepts: 2,
        relayAcceptOpenTimeoutMs: 120,
      });
      await waitFor(() => listenerWs?.readyState === WebSocket.OPEN);

      // Repeated notice for the same session ID -> only 1 accept opened.
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_dup_000000000001" }));
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_dup_000000000001" }));
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_dup_000000000001" }));
      await waitFor(() => seenSessions.length === 1);
      await new Promise((r) => setTimeout(r, 25));
      expect(seenSessions).toEqual(["sess_r3_dup_000000000001"]);

      // Second distinct session fills cap=2; 3rd & 4th must be capped locally.
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_cap_000000000002" }));
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_cap_000000000003" }));
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_cap_000000000004" }));
      await waitFor(() => seenSessions.length === 2);
      await new Promise((r) => setTimeout(r, 25));
      expect(seenSessions).toEqual([
        "sess_r3_dup_000000000001",
        "sess_r3_cap_000000000002",
      ]);

      // Opening deadline (~120ms) terminates stalled sockets and frees the admission slots.
      await waitFor(() => stalledSockets.every((s) => s.destroyed));
      stallUpgrades = false;
      listenerWs!.send(JSON.stringify({ t: "relay.incoming", session: "sess_r3_cap_000000000005" }));
      await waitFor(() => openUpgrades === 1);
    } finally {
      for (const s of stalledSockets) {
        try {
          s.destroy();
        } catch {
          /* ignore */
        }
      }
      for (const c of wss.clients) {
        try {
          c.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }

    // Part B: held-authentication multi-frame per-channel (4 KiB) & aggregate (5 KiB) byte budgets.
    const relayHarness = await createRelayHarness();
    const { token: earlRelayToken } = await relayHarness.relay.createMember("earl-r3-bytes");
    let holdNextAuthDb = false;
    let releaseAuthDb: (() => void) | undefined;

    const earlBytes = await createPeerNode("earl-r3-bytes", "Earl", {
      relayUrl: relayHarness.httpUrl,
      relayToken: earlRelayToken,
      maxPendingRelayAccepts: 4,
      maxPreAuthBytesPerChannel: 4096,
      maxTotalPreAuthBytes: 5120,
      dbFactory: async (realDb) => {
        if (holdNextAuthDb) {
          holdNextAuthDb = false;
          await new Promise<void>((resolve) => {
            releaseAuthDb = resolve;
          });
        }
        return realDb;
      },
    });
    const { token: linkToken } = await earlBytes.manager.createInboundLink("milan", undefined, "talk");
    const slot = await getOrCreatePeerRelaySlot(earlBytes.db);
    const psk = hashPeerTokenRaw(linkToken);
    await waitFor(() => relayHarness.relay.getStats().activeListeners === 1);

    const openDialer = async () => {
      const ws = new WebSocket(relayHarness.wsUrl, {
        headers: {
          [RELAY_ROLE_HEADER]: "connect",
          [RELAY_SLOT_HEADER]: slot,
        },
      });
      await new Promise<void>((resolve, reject) => {
        ws.once("open", () => resolve());
        ws.once("error", reject);
      });
      return connectEncryptedPeerSocket(ws, { psk });
    };

    let releaseFirstAuth: (() => void) | undefined;
    let releaseSecondAuth: (() => void) | undefined;
    let releaseThirdAuth: (() => void) | undefined;
    let d1: Awaited<ReturnType<typeof openDialer>> | undefined;
    try {
      // Session 1: hold auth DB, buffer 3 KiB (within 4 KiB per-channel and 5 KiB aggregate).
      d1 = await openDialer();
      holdNextAuthDb = true;
      d1.send(JSON.stringify({ t: "peer.auth", linkProtocolVersion: 2, node: "milan", token: linkToken }));
      await waitFor(() => releaseAuthDb !== undefined);
      releaseFirstAuth = releaseAuthDb!;
      releaseAuthDb = undefined;
      d1.send(JSON.stringify({ t: "peer.ping", ts: 1, pad: "x".repeat(1500) }));
      d1.send(JSON.stringify({ t: "peer.ping", ts: 2, pad: "x".repeat(1500) }));

      // Session 2: hold auth DB, buffer 3 KiB -> aggregate 6 KiB > 5 KiB -> closes with 1008!
      const d2 = await openDialer();
      holdNextAuthDb = true;
      d2.send(JSON.stringify({ t: "peer.auth", linkProtocolVersion: 2, node: "milan", token: linkToken }));
      await waitFor(() => releaseAuthDb !== undefined);
      releaseSecondAuth = releaseAuthDb!;
      releaseAuthDb = undefined;
      const d2Closed = new Promise<number>((resolve) => {
        d2.once("close", (code) => resolve(code));
      });
      d2.send(JSON.stringify({ t: "peer.ping", ts: 3, pad: "y".repeat(1500) }));
      d2.send(JSON.stringify({ t: "peer.ping", ts: 4, pad: "y".repeat(1500) }));
      expect(await d2Closed).toBe(E2E_CLOSE_BUFFER_OVERFLOW);
      releaseSecondAuth();
      releaseSecondAuth = undefined;

      // Release Session 1 auth (frees its 3 KiB reservation), then Session 3 exceeds 4 KiB per-channel -> 1008!
      releaseFirstAuth();
      releaseFirstAuth = undefined;
      await new Promise((r) => setTimeout(r, 30));

      const d3 = await openDialer();
      holdNextAuthDb = true;
      d3.send(JSON.stringify({ t: "peer.auth", linkProtocolVersion: 2, node: "milan", token: linkToken }));
      await waitFor(() => releaseAuthDb !== undefined);
      releaseThirdAuth = releaseAuthDb!;
      releaseAuthDb = undefined;
      const d3Closed = new Promise<number>((resolve) => {
        d3.once("close", (code) => resolve(code));
      });
      d3.send(JSON.stringify({ t: "peer.ping", ts: 5, pad: "z".repeat(1500) }));
      d3.send(JSON.stringify({ t: "peer.ping", ts: 6, pad: "z".repeat(1500) }));
      d3.send(JSON.stringify({ t: "peer.ping", ts: 7, pad: "z".repeat(1500) }));
      expect(await d3Closed).toBe(E2E_CLOSE_BUFFER_OVERFLOW);
      releaseThirdAuth();
      releaseThirdAuth = undefined;
    } finally {
      releaseFirstAuth?.();
      releaseSecondAuth?.();
      releaseThirdAuth?.();
      releaseAuthDb?.();
      d1?.close();
    }
  });

  it("R4: grows outbound reconnect backoff across repeated pre-welcome failures and resets on peer.welcome", async () => {
    let connIndex = 0;
    const recordedDelays: number[] = [];
    const origSetTimeout = globalThis.setTimeout;
    const timeoutSpy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
      fn: (...args: unknown[]) => void,
      delay?: number,
      ...args: unknown[]
    ) => {
      if (delay !== undefined && delay >= 60 && delay <= 480) {
        recordedDelays.push(delay);
      }
      return origSetTimeout(fn, delay, ...args);
    }) as typeof setTimeout);

    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      wss.handleUpgrade(req, socket, head, (ws) => {
        connIndex += 1;
        const idx = connIndex;
        if (idx <= 3) {
          // Close immediately before sending `peer.welcome`.
          ws.close(1011, `pre-welcome-fail-${idx}`);
          return;
        }
        if (idx === 4) {
          ws.once("message", () => {
            ws.send(
              JSON.stringify({
                t: "peer.welcome",
                linkProtocolVersion: 2,
                version: PEER_PROTOCOL_VERSION,
                node: "host-r4",
                ownerName: "Host",
                fingerprint: "nxk_host_r4",
                approvalState: "approved",
                capabilities: ["roster", "session-proxy", "bus"],
              }),
            );
            setTimeout(() => {
              ws.close(1012, "post-welcome-drop");
            }, 30);
          });
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.removeListener("error", reject);
        resolve();
      });
    });
    const port = (server.address() as AddressInfo).port;

    try {
      const node = await createPeerNode("milan-r4", "Milan", {
        reconnectInitialMs: 60,
        reconnectMaxMs: 480,
      });
      await node.manager.addOutboundLink(
        "host-r4",
        `http://127.0.0.1:${port}/api/v1/peer/ws`,
        "nxlink_r4_outbound_backoff_123456",
        "talk",
      );

      // Attempts 1, 2, 3 fail pre-welcome -> delays 60, 120, 240; Attempt 4 gets welcome then drops -> delay resets to 60.
      await waitFor(() => recordedDelays.length >= 4 && connIndex >= 5);
      expect(recordedDelays.slice(0, 4)).toEqual([60, 120, 240, 60]);
      await node.close();
    } finally {
      timeoutSpy.mockRestore();
      for (const c of wss.clients) {
        try {
          c.terminate();
        } catch {
          /* ignore */
        }
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

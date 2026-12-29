// @vitest-environment node
import { createServer as createHttpServer, type Server as HttpServer } from "node:http";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { createServer as createTcpServer, type Server as TcpServer, type Socket } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { handle, type ApiDeps } from "@server/api/router";
import type { GatewayCallerIdentity } from "@server/api/http";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier } from "@shared/types";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkError, PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import { PeerRelay, PEER_RELAY_WS_PATH, resolvePeerRelayLimits } from "./relay";
import { getPeerLink } from "./store";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn().catch(() => undefined);
  }
});

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 8_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

function humanCaller(name: string): GatewayCallerIdentity {
  return {
    id: `human:${name}`,
    name,
    project: "default",
    kind: Kind.Human,
    locality: Locality.Local,
    sessionId: `human_${name}`,
    tier: Tier.Admin,
  };
}

interface TestPeerNode {
  name: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  server: HttpServer;
  url: string;
  receivedDms: Array<{ to: string; from: string; body: string; deliveryId?: string }>;
  stopServer: () => Promise<void>;
  restartServer: () => Promise<void>;
}

async function createPeerNode(
  name: string,
  ownerName: string,
  opts: {
    localNexusVersion?: string;
    dialTimeoutMs?: number;
    reconnectInitialMs?: number;
    reconnectMaxMs?: number;
    pingIntervalMs?: number;
    heartbeatIdleTimeoutMs?: number;
    relayHeartbeatIdleTimeoutMs?: number;
    relayUrl?: string;
    relayToken?: string;
    machineId?: string;
    outboxRetryInitialMs?: number;
    outboxRetryMaxMs?: number;
    now?: () => number;
  } = {},
): Promise<TestPeerNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-t1680-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.db")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const receivedDms: TestPeerNode["receivedDms"] = [];

  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    machineIdReader: () => opts.machineId ?? `t1680-machine-${name}`,
    localOwnerName: () => ownerName,
    localNexusVersion: opts.localNexusVersion,
    allowTalkMode: true,
    changeBus: bus,
    dialTimeoutMs: opts.dialTimeoutMs ?? 2_000,
    reconnectInitialMs: opts.reconnectInitialMs ?? 60,
    reconnectMaxMs: opts.reconnectMaxMs ?? 200,
    pingIntervalMs: opts.pingIntervalMs ?? 5_000,
    heartbeatIdleTimeoutMs: opts.heartbeatIdleTimeoutMs,
    relayHeartbeatIdleTimeoutMs: opts.relayHeartbeatIdleTimeoutMs,
    relayUrl: opts.relayUrl,
    relayToken: opts.relayToken,
    relayCatalogPath: null,
    now: opts.now,
  });

  const bridge = new PeerBusBridge({
    manager,
    db: () => db,
    changeBus: bus,
    localOperatorName: () => ownerName,
    outboxRetryInitialMs: opts.outboxRetryInitialMs,
    outboxRetryMaxMs: opts.outboxRetryMaxMs,
    commands: {
      submit: async <T = unknown>(_kind: string, payload: unknown): Promise<T> => {
        const rec = payload as Record<string, unknown>;
        const to = (rec.to ?? {}) as Record<string, unknown>;
        const id = `m_remote_${receivedDms.length + 1}`;
        receivedDms.push({
          to: String(to.name ?? to.agentId ?? ""),
          from: String(rec.from ?? ""),
          body: String(rec.body ?? ""),
        });
        return { messageId: id } as T;
      },
    },
  });
  bridge.register();

  const attachUpgrade = (srv: HttpServer) => {
    srv.on("upgrade", (req, socket, head) => {
      const path = (req.url ?? "").split("?")[0];
      if (path === PEER_WS_PATH) {
        manager.handleUpgrade(req, socket, head);
      } else {
        socket.destroy();
      }
    });
  };

  let server = createHttpServer((_req, res) => {
    res.writeHead(404);
    res.end();
  });
  attachUpgrade(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("failed to bind http server");
  const port = addr.port;
  const url = `http://127.0.0.1:${port}`;

  await manager.start();

  const node: TestPeerNode = {
    name,
    db,
    bus,
    manager,
    bridge,
    server,
    url,
    receivedDms,
    stopServer: async () => {
      await new Promise<void>((resolve) => node.server.close(() => resolve()));
    },
    restartServer: async () => {
      node.server = createHttpServer((_req, res) => {
        res.writeHead(404);
        res.end();
      });
      attachUpgrade(node.server);
      await new Promise<void>((resolve) => node.server.listen(port, "127.0.0.1", () => resolve()));
    },
  };

  cleanups.push(async () => {
    bridge.stop();
    await manager.stop();
    node.server.closeAllConnections?.();
    await new Promise<void>((resolve) => node.server.close(() => resolve()));
    db.close();
    await rm(folder, { recursive: true, force: true });
  });

  return node;
}

function routerDepsFor(node: TestPeerNode): ApiDeps {
  return {
    db: (() => node.db) as unknown as ApiDeps["db"],
    canonicalDb: () => node.db,
    peerLinks: () => node.manager,
    peerBus: () => node.bridge,
  };
}

async function seedLocalAgent(
  db: Client,
  input: { agentId: string; name: string; harness?: string },
): Promise<void> {
  const now = Date.now();
  await seedTestIdentity(db, {
    agentId: input.agentId, name: input.name, owner: "operator", role: "agent", tier: "agent",
    metadataJson: JSON.stringify({ kind: "local.agent", defaultHarness: input.harness ?? "codex" }),
    updatedAt: now,
  });
  await seedTestRuntime(db, {
    runtimeId: `rt_${input.agentId}`, agentId: input.agentId, sessionId: `s_${input.agentId}`,
    harness: input.harness ?? "codex", mode: "headless", backend: "acp", cwd: "/workspace", status: "online", updatedAt: now,
  });
}

describe("peer link resilience, heartbeat tuning, store-and-forward DMs, and Nexus version reporting", () => {
  it("keeps direct heartbeat at 35s while giving relay links and relay server 90s idle tolerances", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-t1680-defaults-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.db")).href });
    await applyGatewayDurableTestSchema(db);
    cleanups.push(async () => {
      db.close();
      await rm(folder, { recursive: true, force: true });
    });

    const mgr = new PeerLinkManager({
      db: () => db,
      localNodeName: "defaults-check",
      machineIdReader: () => "t1680-defaults-machine",
      relayCatalogPath: null,
    });
    expect(mgr.pingIntervalMs).toBe(10_000);
    expect(mgr.heartbeatIdleTimeoutMs).toBe(35_000);
    expect(mgr.relayHeartbeatIdleTimeoutMs).toBe(90_000);
    expect(mgr.dialTimeoutMs).toBe(15_000);

    const relayLimits = resolvePeerRelayLimits();
    expect(relayLimits.idleTimeoutMs).toBe(90_000);
  });

  it("recovers outbound dial from a blackholed/stalled TCP handshake via dialTimeoutMs and system wake", async () => {
    const sockets = new Set<Socket>();
    let acceptedCount = 0;
    const stallServer: TcpServer = createTcpServer((sock) => {
      // Accept TCP and stay completely silent — simulates NAT/sleep blackhole where WS never opens.
      acceptedCount += 1;
      sockets.add(sock);
      sock.on("close", () => sockets.delete(sock));
    });
    await new Promise<void>((resolve) => stallServer.listen(0, "127.0.0.1", () => resolve()));
    const addr = stallServer.address();
    if (!addr || typeof addr === "string") throw new Error("tcp listen failed");
    const blackholePort = addr.port;
    let blackholeClosed = false;
    const closeBlackhole = async () => {
      if (blackholeClosed) return;
      blackholeClosed = true;
      for (const s of sockets) s.destroy();
      sockets.clear();
      await new Promise<void>((resolve) => stallServer.close(() => resolve()));
    };
    cleanups.push(closeBlackhole);

    const milan = await createPeerNode("milan-mac", "Milan", {
      localNexusVersion: "0.2.5",
      dialTimeoutMs: 120,
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
    });
    const hostNode = await createPeerNode("owner-pop", "Owner", {
      localNexusVersion: "0.2.5",
    });

    // Pair with Owner first using a valid invite, then point Milan's stored link at the blackhole port
    // by creating a manual outbound link to the blackhole port first, observing timeout + retry,
    // then replacing the blackhole server on the same port with Owner's peer WebSocket handler.
    const { token } = await hostNode.manager.createInboundLink("milan-mac", undefined, "talk");
    await hostNode.manager.approveLink("milan-mac");

    await milan.manager.addOutboundLink(
      "owner-pop",
      `http://127.0.0.1:${blackholePort}`,
      token,
      "talk",
    );

    // Wait for dial timeout to fire, release dialOwners, and retry at least once against the blackhole.
    await waitFor(async () => {
      const link = await getPeerLink(milan.db, "owner-pop");
      return acceptedCount >= 2 && Boolean(link?.lastError?.toLowerCase().includes("timed out"));
    }, 3_000);

    // Swap the blackhole TCP socket for a real HTTP/WS server handled by Owner's PeerLinkManager on the same port!
    await closeBlackhole();
    const revivedServer = createHttpServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });
    revivedServer.on("upgrade", (req, socket, head) => {
      const path = (req.url ?? "").split("?")[0];
      if (path === PEER_WS_PATH) {
        hostNode.manager.handleUpgrade(req, socket, head);
      } else {
        socket.destroy();
      }
    });
    await new Promise<void>((resolve) => revivedServer.listen(blackholePort, "127.0.0.1", () => resolve()));
    cleanups.unshift(async () => {
      revivedServer.closeAllConnections?.();
      await new Promise<void>((resolve) => revivedServer.close(() => resolve()));
    });

    // Trigger wake recovery and verify Milan connects automatically.
    milan.manager.handleSystemWake();
    await waitFor(() => milan.manager.isPeerConnected("owner-pop") && hostNode.manager.isPeerConnected("milan-mac"));
  });

  it("exchanges and persists Nexus versions across disconnect and exposes them via /api/v1/links", async () => {
    const hostNode = await createPeerNode("owner-ver", "Owner", { localNexusVersion: "0.2.5" });
    const milan = await createPeerNode("milan-ver", "Milan", { localNexusVersion: "0.2.4-mac" });

    const { token } = await hostNode.manager.createInboundLink("milan-ver", undefined, "talk");
    await hostNode.manager.approveLink("milan-ver");
    await milan.manager.addOutboundLink("owner-ver", hostNode.url, token, "talk");

    await waitFor(() => hostNode.manager.isPeerConnected("milan-ver") && milan.manager.isPeerConnected("owner-ver"));

    // Verify both sides recorded the remote Nexus version and return localNexusVersion.
    const hostLinksList = await handle(
      { method: "GET", path: "/api/v1/links", query: {}, headers: {}, caller: humanCaller("owner") },
      routerDepsFor(hostNode),
    );
    expect(hostLinksList.status).toBe(200);
    expect((hostLinksList.body as { localNexusVersion?: string }).localNexusVersion).toBe("0.2.5");

    const hostLinkDetail = await handle(
      { method: "GET", path: "/api/v1/links/milan-ver", query: {}, headers: {}, caller: humanCaller("owner") },
      routerDepsFor(hostNode),
    );
    expect(hostLinkDetail.status).toBe(200);
    expect(hostLinkDetail.body).toMatchObject({
      localNexusVersion: "0.2.5",
      link: {
        node: "milan-ver",
        remoteNexusVersion: "0.2.4-mac",
        status: "connected",
      },
    });

    const milanDetail = await handle(
      { method: "GET", path: "/api/v1/links/owner-ver", query: {}, headers: {}, caller: humanCaller("milan") },
      routerDepsFor(milan),
    );
    expect(milanDetail.status).toBe(200);
    expect(milanDetail.body).toMatchObject({
      localNexusVersion: "0.2.4-mac",
      link: {
        node: "owner-ver",
        remoteNexusVersion: "0.2.5",
        status: "connected",
      },
    });

    // Disconnect Milan and verify last-reported remoteNexusVersion stays visible for debugging.
    await milan.manager.stop();
    await waitFor(() => !hostNode.manager.isPeerConnected("milan-ver"));
    const afterDisconnect = await handle(
      { method: "GET", path: "/api/v1/links/milan-ver", query: {}, headers: {}, caller: humanCaller("owner") },
      routerDepsFor(hostNode),
    );
    expect(afterDisconnect.status).toBe(200);
    expect(afterDisconnect.body).toMatchObject({
      localNexusVersion: "0.2.5",
      link: {
        node: "milan-ver",
        remoteNexusVersion: "0.2.4-mac",
        status: "disconnected",
      },
    });
  });

  it("queues DMs to a disconnected approved peer ('waiting for Milan\\'s machine') and flushes FIFO with zero duplicates on reconnect", async () => {
    const hostNode = await createPeerNode("owner-q", "Owner", { localNexusVersion: "0.2.5" });
    const milan = await createPeerNode("milan-q", "Milan", {
      localNexusVersion: "0.2.5",
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
    });
    await seedLocalAgent(milan.db, { agentId: "a_milan_agent", name: "milan-agent" });

    const { token } = await hostNode.manager.createInboundLink("milan-q", undefined, "talk");
    await hostNode.manager.approveLink("milan-q");
    await milan.manager.addOutboundLink("owner-q", hostNode.url, token, "talk");

    await waitFor(async () => {
      const rows = await hostNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_milan_agent'");
      return rows.rows.length === 1 && hostNode.manager.isPeerConnected("milan-q");
    });

    // Drop Milan's link completely (simulating sleep / disconnect).
    await milan.manager.stop();
    await waitFor(() => !hostNode.manager.isPeerConnected("milan-q"));

    // Send 1st DM while Milan is disconnected -> queues cleanly with waiting_for_peer status.
    const dm1 = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "milan-offline-1" },
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "milan-agent@milan-q" }, body: "first while offline" },
      },
      routerDepsFor(hostNode),
    );
    expect(dm1.status).toBe(201);
    expect(dm1.body).toMatchObject({
      queued: true,
      deliveryStatus: "waiting_for_peer",
      waitingReason: "waiting for Milan's machine",
    });

    // Idempotent retry of 1st DM must not duplicate the queued outbox row.
    const dm1Dup = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "milan-offline-1" },
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "milan-agent@milan-q" }, body: "first while offline" },
      },
      routerDepsFor(hostNode),
    );
    expect(dm1Dup.status).toBe(201);
    expect((dm1Dup.body as { messageId: string }).messageId).toBe((dm1.body as { messageId: string }).messageId);

    // Send 2nd DM while still disconnected.
    const dm2 = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "milan-offline-2" },
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "milan-agent@milan-q" }, body: "second while offline" },
      },
      routerDepsFor(hostNode),
    );
    expect(dm2.status).toBe(201);
    expect(dm2.body).toMatchObject({
      queued: true,
      deliveryStatus: "waiting_for_peer",
      waitingReason: "waiting for Milan's machine",
    });

    // Verify link detail exposes queuedDmCount = 2 and bus_messages holds waiting_for_peer metadata.
    const linkDetailWhileDown = await handle(
      { method: "GET", path: "/api/v1/links/milan-q", query: {}, headers: {}, caller: humanCaller("Owner") },
      routerDepsFor(hostNode),
    );
    expect(linkDetailWhileDown.status).toBe(200);
    expect((linkDetailWhileDown.body as { link: { queuedDmCount: number } }).link.queuedDmCount).toBe(2);

    const msg1Before = await hostNode.db.execute({
      sql: "SELECT metadata_json FROM gateway_peer_messages WHERE message_id = ?",
      args: [(dm1.body as { messageId: string }).messageId],
    });
    expect(JSON.parse(String(msg1Before.rows[0]?.metadata_json ?? "{}"))).toMatchObject({
      deliveryStatus: "waiting_for_peer",
      waitingReason: "waiting for Milan's machine",
      peerQueued: true,
    });
    expect(milan.receivedDms).toHaveLength(0);

    // Reconnect Milan (simulating Mac waking up and restarting Gateway against the same DB).
    const milanRevived = new PeerLinkManager({
      db: () => milan.db,
      localNodeName: "milan-q",
      machineIdReader: () => "t1680-machine-milan-q",
      localOwnerName: () => "Milan",
      localNexusVersion: "0.2.5",
      allowTalkMode: true,
      changeBus: milan.bus,
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
      pingIntervalMs: 5_000,
      relayCatalogPath: null,
    });
    const milanRevivedBridge = new PeerBusBridge({
      manager: milanRevived,
      db: () => milan.db,
      changeBus: milan.bus,
      localOperatorName: () => "Milan",
      commands: {
        submit: async <T = unknown>(_kind: string, payload: unknown): Promise<T> => {
          const rec = payload as Record<string, unknown>;
          const to = (rec.to ?? {}) as Record<string, unknown>;
          const id = `m_revived_${milan.receivedDms.length + 1}`;
          milan.receivedDms.push({
            to: String(to.name ?? to.agentId ?? ""),
            from: String(rec.from ?? ""),
            body: String(rec.body ?? ""),
          });
          return { messageId: id } as T;
        },
      },
    });
    milanRevivedBridge.register();
    await milanRevived.start();
    cleanups.push(async () => {
      milanRevivedBridge.stop();
      await milanRevived.stop();
    });

    // Both queued DMs flush automatically in FIFO order with zero duplicates!
    await waitFor(() => milan.receivedDms.length === 2, 6_000);
    expect(milan.receivedDms.map((m) => m.body)).toEqual([
      "first while offline",
      "second while offline",
    ]);

    await waitFor(async () => {
      const link = await getPeerLink(hostNode.db, "milan-q");
      return link?.queuedDmCount === 0;
    });

    // DM history and single-message reads surface delivered status after flush.
    const firstMessageId = (dm1.body as { messageId: string }).messageId;
    const historyAfter = await handle(
      {
        method: "GET",
        path: "/api/v1/dms/milan-agent@milan-q/history",
        query: { limit: "10" },
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(historyAfter.status).toBe(200);
    const rowsAfter = historyAfter.body as Array<Record<string, unknown>>;
    const firstHistoryRow = rowsAfter.find((r) => r.messageId === firstMessageId);
    expect(firstHistoryRow?.deliveryStatus).toBe("delivered");
    expect(firstHistoryRow?.waitingReason).toBeUndefined();
    expect(firstHistoryRow?.deliveryError).toBeUndefined();

    const singleAfter = await handle(
      {
        method: "GET",
        path: `/api/v1/messages/${firstMessageId}`,
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(singleAfter.status).toBe(200);
    expect((singleAfter.body as Record<string, unknown>).deliveryStatus).toBe("delivered");
    expect((singleAfter.body as Record<string, unknown>).waitingReason).toBeUndefined();
    expect((singleAfter.body as Record<string, unknown>).deliveryError).toBeUndefined();

    const msg1After = await hostNode.db.execute({
      sql: "SELECT metadata_json FROM gateway_peer_messages WHERE message_id = ?",
      args: [(dm1.body as { messageId: string }).messageId],
    });
    expect(JSON.parse(String(msg1After.rows[0]?.metadata_json ?? "{}"))).toMatchObject({
      deliveryStatus: "delivered",
    });
  });

  it("never queues DMs for a refused peer link (fails closed with 503)", async () => {
    const hostNode = await createPeerNode("owner-refuse", "Owner");
    const remotePeer = await createPeerNode("bravo-refuse", "Bravo");
    await seedLocalAgent(remotePeer.db, { agentId: "a_bravo", name: "bravo-bot" });

    const { token } = await hostNode.manager.createInboundLink("bravo-refuse", undefined, "talk");
    await hostNode.manager.approveLink("bravo-refuse");
    await remotePeer.manager.addOutboundLink("owner-refuse", hostNode.url, token, "talk");
    await waitFor(async () => {
      const rows = await hostNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_bravo'");
      return rows.rows.length === 1;
    });

    await hostNode.manager.refuseLink("bravo-refuse");
    await waitFor(() => !hostNode.manager.isPeerConnected("bravo-refuse"));

    const res = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "bravo-bot@bravo-refuse" }, body: "should fail closed" },
      },
      routerDepsFor(hostNode),
    );
    expect(res.status).toBe(403);
    expect((res.body as { error?: { code?: string; message?: string } }).error?.code).toBe("link_refused");
    expect((await getPeerLink(hostNode.db, "bravo-refuse"))?.queuedDmCount).toBe(0);
  });

  it("exposes waiting_for_peer and not_delivered delivery state on DM history, single-message reads, and provenance", async () => {
    const hostNode = await createPeerNode("owner-deliv", "Owner", {
      localNexusVersion: "0.2.5",
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
    });
    const milan = await createPeerNode("milan-deliv", "Milan", {
      localNexusVersion: "0.2.5",
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
    });
    await seedLocalAgent(milan.db, { agentId: "a_milan_d", name: "milan-bot" });

    const { token } = await hostNode.manager.createInboundLink("milan-deliv", undefined, "talk");
    await hostNode.manager.approveLink("milan-deliv");
    await milan.manager.addOutboundLink("owner-deliv", hostNode.url, token, "talk");
    await waitFor(async () => {
      const rows = await hostNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_milan_d'");
      return rows.rows.length === 1;
    });

    // Disconnect Milan and queue one DM while offline.
    milan.bridge.stop();
    await milan.manager.stop();
    await waitFor(() => !hostNode.manager.isPeerConnected("milan-deliv"));

    const queuedRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "t1680-deliv-1" },
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "milan-bot@milan-deliv" }, body: "queued then failed" },
      },
      routerDepsFor(hostNode),
    );
    expect(queuedRes.status).toBe(201);
    const queuedId = (queuedRes.body as { messageId: string }).messageId;

    // While queued, both GET DM history and GET /messages/:id expose waiting_for_peer + waitingReason.
    const historyQueued = await handle(
      {
        method: "GET",
        path: "/api/v1/dms/milan-bot@milan-deliv/history",
        query: { limit: "10" },
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(historyQueued.status).toBe(200);
    const queuedHistRow = (historyQueued.body as Array<Record<string, unknown>>).find(
      (r) => r.messageId === queuedId,
    );
    expect(queuedHistRow?.deliveryStatus).toBe("waiting_for_peer");
    expect(String(queuedHistRow?.waitingReason ?? "")).toContain("Milan's machine");

    const singleQueued = await handle(
      {
        method: "GET",
        path: `/api/v1/messages/${queuedId}`,
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(singleQueued.status).toBe(200);
    expect((singleQueued.body as Record<string, unknown>).deliveryStatus).toBe("waiting_for_peer");
    expect(String((singleQueued.body as Record<string, unknown>).waitingReason ?? "")).toContain(
      "Milan's machine",
    );

    // Refuse the link and trigger outbox flush -> permanently fails queued DM and updates both metadata + provenance.
    await hostNode.manager.refuseLink("milan-deliv");
    await hostNode.bridge.flushQueuedDmsForPeer("milan-deliv");

    const historyFailed = await handle(
      {
        method: "GET",
        path: "/api/v1/dms/milan-bot@milan-deliv/history",
        query: { limit: "10" },
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(historyFailed.status).toBe(200);
    const failedHistRow = (historyFailed.body as Array<Record<string, unknown>>).find(
      (r) => r.messageId === queuedId,
    );
    expect(failedHistRow?.deliveryStatus).toBe("not_delivered");
    expect(failedHistRow?.waitingReason).toBeUndefined();
    expect(String(failedHistRow?.deliveryError ?? "")).toContain("peer link changed or was refused");

    const singleFailed = await handle(
      {
        method: "GET",
        path: `/api/v1/messages/${queuedId}`,
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(singleFailed.status).toBe(200);
    expect((singleFailed.body as Record<string, unknown>).deliveryStatus).toBe("not_delivered");
    expect((singleFailed.body as Record<string, unknown>).waitingReason).toBeUndefined();
    expect(String((singleFailed.body as Record<string, unknown>).deliveryError ?? "")).toContain(
      "peer link changed or was refused",
    );

    // Provenance on bus_messages must no longer claim waiting_for_peer / peerQueued: true.
    const rawRow = await hostNode.db.execute({
      sql: "SELECT provenance_json, metadata_json FROM gateway_peer_messages WHERE message_id = ?",
      args: [queuedId],
    });
    const prov = JSON.parse(String(rawRow.rows[0]?.provenance_json ?? "{}")) as Record<string, unknown>;
    expect(prov.deliveryStatus).toBe("not_delivered");
    expect(prov.peerQueued).toBe(false);
    expect(prov.waitingReason).toBeUndefined();
    expect(String(prov.deliveryError ?? "")).toContain("peer link changed or was refused");
  });

  it("tolerates stalls above direct heartbeat timeout on relay-backed peer links", async () => {
    const relayFolder = await mkdtemp(join(tmpdir(), "nexus-t1680-relay-"));
    const relayDb = await createGatewayStore({ url: pathToFileURL(join(relayFolder, "relay.db")).href });
    await applyGatewayDurableTestSchema(relayDb);
    const relay = new PeerRelay({
      db: () => relayDb,
      enabled: true,
      requireToken: false,
      limits: { idleTimeoutMs: 60_000, pingIntervalMs: 10_000 },
    });
    const relayServer = createHttpServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });
    relayServer.on("upgrade", (req, socket, head) => {
      const path = (req.url ?? "").split("?")[0];
      if (path === PEER_RELAY_WS_PATH) {
        relay.handleUpgrade(req, socket, head);
      } else {
        socket.destroy();
      }
    });
    await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", () => resolve()));
    const rAddr = relayServer.address();
    if (!rAddr || typeof rAddr === "string") throw new Error("relay listen failed");
    const relayUrl = `http://127.0.0.1:${rAddr.port}`;
    cleanups.push(async () => {
      await relay.stop();
      await new Promise<void>((resolve) => relayServer.close(() => resolve()));
      relayDb.close();
      await rm(relayFolder, { recursive: true, force: true });
    });

    let fakeNow = Date.now();
    const hostNode = await createPeerNode("owner-relay", "Owner", {
      localNexusVersion: "0.2.5",
      relayUrl,
      pingIntervalMs: 250,
      heartbeatIdleTimeoutMs: 750,
      relayHeartbeatIdleTimeoutMs: 2_500,
      now: () => fakeNow,
    });
    const milan = await createPeerNode("milan-relay", "Milan", {
      localNexusVersion: "0.2.5",
      pingIntervalMs: 250,
      heartbeatIdleTimeoutMs: 750,
      relayHeartbeatIdleTimeoutMs: 2_500,
      now: () => fakeNow,
    });

    const invite = await hostNode.manager.createInvite({ node: "milan-relay", mode: "talk" });
    await milan.manager.acceptInvite({ inviteCode: invite.inviteCode });
    await waitFor(() => hostNode.manager.isPeerConnected("milan-relay") && milan.manager.isPeerConnected("owner-relay"));

    // Advance fake clock past direct heartbeatIdleTimeoutMs (750ms) but under relayHeartbeatIdleTimeoutMs (2500ms).
    fakeNow += 1_200;
    await new Promise((resolve) => setTimeout(resolve, 350));
    expect(hostNode.manager.isPeerConnected("milan-relay")).toBe(true);
    expect(milan.manager.isPeerConnected("owner-relay")).toBe(true);
  });

  it("keeps strict FIFO order when a new DM arrives behind a draining outbox and retries transient failures while connected", async () => {
    const senderNode = await createPeerNode("sender-fifo", "Sender", {
      localNexusVersion: "0.3.9",
      outboxRetryInitialMs: 40,
      outboxRetryMaxMs: 80,
    });
    const peerNode = await createPeerNode("peer-fifo", "Peer", {
      localNexusVersion: "0.3.9",
      machineId: "machine-peer-fifo",
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
    });
    await seedLocalAgent(peerNode.db, { agentId: "a_peer_fifo", name: "worker" });

    const { token } = await senderNode.manager.createInboundLink("peer-fifo", undefined, "talk");
    await senderNode.manager.approveLink("peer-fifo");
    await peerNode.manager.addOutboundLink("sender-fifo", senderNode.url, token, "talk");

    await waitFor(async () => {
      const rows = await senderNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_peer_fifo'");
      return rows.rows.length === 1 && senderNode.manager.isPeerConnected("peer-fifo");
    });

    // Disconnect peer so the first DM queues offline.
    await peerNode.manager.stop();
    await waitFor(() => !senderNode.manager.isPeerConnected("peer-fifo"));

    const dm1 = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "fifo-offline-1" },
        caller: humanCaller("Sender"),
        body: { to: { verb: "dm", name: "worker@peer-fifo" }, body: "first queued" },
      },
      routerDepsFor(senderNode),
    );
    expect(dm1.status).toBe(201);
    expect(dm1.body).toMatchObject({ queued: true, deliveryStatus: "waiting_for_peer" });

    // Reconnect peer with 3 transient failures on dm1 (exhausts single RPC receipt recovery so the
    // outbox retry timer must fire while connected), then succeed on the 4th attempt.
    const seenDeliveryIds = new Set<string>();
    const deliveredBodies: string[] = [];
    let transientFailures = 0;
    let releaseFirstAttempt!: () => void;
    const firstAttemptEntered = new Promise<void>((resolve) => {
      releaseFirstAttempt = resolve;
    });
    let unblockFirstAttempt!: () => void;
    const holdFirstAttempt = new Promise<void>((resolve) => {
      unblockFirstAttempt = resolve;
    });

    const peerRevived = new PeerLinkManager({
      db: () => peerNode.db,
      localNodeName: "peer-fifo",
      machineIdReader: () => "machine-peer-fifo",
      localOwnerName: () => "Peer",
      localNexusVersion: "0.3.9",
      allowTalkMode: true,
      changeBus: peerNode.bus,
      reconnectInitialMs: 60,
      reconnectMaxMs: 120,
      pingIntervalMs: 5_000,
      relayCatalogPath: null,
    });
    const peerRevivedBridge = new PeerBusBridge({
      manager: peerRevived,
      db: () => peerNode.db,
      changeBus: peerNode.bus,
      localOperatorName: () => "Peer",
      commands: {
        submit: async <T = unknown>(_kind: string, payload: unknown): Promise<T> => {
          const rec = payload as Record<string, unknown>;
          const body = String(rec.body ?? "");
          const key = String(rec.idempotencyKey ?? body);
          if (body === "first queued" && transientFailures < 3) {
            transientFailures += 1;
            if (transientFailures === 1) {
              releaseFirstAttempt();
              await holdFirstAttempt;
            }
            throw new PeerLinkError("peer_delivery_uncertain", "transient daemon restart", 504);
          }
          if (!seenDeliveryIds.has(key)) {
            seenDeliveryIds.add(key);
            deliveredBodies.push(body);
          }
          return { messageId: `m_fifo_${deliveredBodies.length}` } as T;
        },
      },
    });
    peerRevivedBridge.register();
    await peerRevived.start();
    cleanups.push(async () => {
      peerRevivedBridge.stop();
      await peerRevived.stop();
    });

    // While dm1 is actively draining over a live connection, send dm2.
    await firstAttemptEntered;
    const dm2 = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "fifo-draining-2" },
        caller: humanCaller("Sender"),
        body: { to: { verb: "dm", name: "worker@peer-fifo" }, body: "second while draining" },
      },
      routerDepsFor(senderNode),
    );
    expect(dm2.status).toBe(201);
    expect(dm2.body).toMatchObject({ queued: true, deliveryStatus: "waiting_for_peer" });

    // Inject one failed DB read when the retry timer fires so recovery must catch and reschedule.
    const senderBridgeInternal = senderNode.bridge as unknown as {
      getDb: () => Promise<Client> | Client;
    };
    const origGetDb = senderBridgeInternal.getDb;
    let failedTimerDbReads = 0;
    senderBridgeInternal.getDb = async () => {
      if (transientFailures === 3 && failedTimerDbReads === 0) {
        failedTimerDbReads += 1;
        throw new Error("simulated outbox DB read failure");
      }
      return origGetDb();
    };
    const unhandled: unknown[] = [];
    const onUnhandled = (err: unknown) => {
      unhandled.push(err);
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      unblockFirstAttempt();

      // Without disconnecting, the outbox retry timer recovers from the failed DB read and drains
      // both messages once in strict FIFO order.
      await waitFor(() => deliveredBodies.length === 2, 10_000);
      expect(transientFailures).toBe(3);
      expect(failedTimerDbReads).toBe(1);
      expect(unhandled).toHaveLength(0);
      expect(deliveredBodies).toEqual(["first queued", "second while draining"]);
      await waitFor(async () => {
        const link = await getPeerLink(senderNode.db, "peer-fifo");
        return link?.queuedDmCount === 0;
      });
    } finally {
      senderBridgeInternal.getDb = origGetDb;
      process.off("unhandledRejection", onUnhandled);
    }
  });
});

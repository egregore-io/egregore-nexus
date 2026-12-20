// @vitest-environment node
import { randomUUID } from "node:crypto";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { createServer as createHttpServer, type Server as HttpServer } from "node:http";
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
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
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
  machineId: string;
  receivedDms: Array<{ to: string; from: string; body: string }>;
}

async function createPeerNode(name: string, ownerName: string): Promise<TestPeerNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-t1715-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.db")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const machineId = `t1715-machine-${name}-${randomUUID()}`;
  const receivedDms: Array<{ to: string; from: string; body: string }> = [];

  const manager = new PeerLinkManager({
    db: () => db,
    changeBus: bus,
    localNodeName: name,
    machineIdReader: () => machineId,
    localOwnerName: () => ownerName,
    localNexusVersion: "0.2.5",
    allowTalkMode: true,
    reconnectInitialMs: 50,
    reconnectMaxMs: 120,
    pingIntervalMs: 30_000,
    heartbeatIdleTimeoutMs: 60_000,
    relayCatalogPath: null,
  });

  const bridge = new PeerBusBridge({
    manager,
    db: () => db,
    changeBus: bus,
    localOperatorName: () => ownerName,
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
        return { messageId: id, ok: true } as T;
      },
    },
  });

  const server = createHttpServer((_req, res) => {
    res.writeHead(404).end();
  });
  server.on("upgrade", (req, socket, head) => {
    const u = new URL(req.url ?? "/", "http://127.0.0.1");
    if (u.pathname === PEER_WS_PATH) {
      manager.handleUpgrade(req, socket, head);
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("server address unavailable");
  const url = `http://127.0.0.1:${addr.port}`;

  bridge.register();
  await manager.start();

  cleanups.push(async () => {
    bridge.stop();
    await manager.stop();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    db.close();
    await rm(folder, { recursive: true, force: true });
  });

  return { name, db, bus, manager, bridge, server, url, machineId, receivedDms };
}

function routerDepsFor(node: TestPeerNode): ApiDeps {
  return {
    db: (() => node.db) as unknown as ApiDeps["db"],
    canonicalDb: () => node.db,
    peerLinks: () => node.manager,
    peerBus: () => node.bridge,
  };
}

async function seedLocalAgent(db: Client, agentId: string, name: string): Promise<void> {
  const now = Date.now();
  await db.execute({
    sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
          VALUES (?, ?, 'operator', 'agent', 'agent', ?, ?)`,
    args: [agentId, name, JSON.stringify({ kind: "local.agent", defaultHarness: "codex" }), now],
  });
  await db.execute({
    sql: `INSERT INTO runtime_descriptors
          (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
          VALUES (?, ?, ?, 'codex', 'headless', 'acp', '/workspace', 'online', ?)`,
    args: [`rt_${agentId}`, agentId, `s_${agentId}`, now],
  });
}

describe("refused peer link status, error reason, and outbox attempt counts", () => {
  it("marks both sides disconnected on refuseLink and rejects DMs with 403 link_refused instead of unreachable", async () => {
    const hostNode = await createPeerNode("owner-refuse", "Owner");
    const milan = await createPeerNode("milan-refuse", "Milan");
    await seedLocalAgent(milan.db, "a_delta", "delta");

    const { token } = await hostNode.manager.createInboundLink("milan-refuse", undefined, "talk");
    await hostNode.manager.approveLink("milan-refuse");
    await milan.manager.addOutboundLink("owner-refuse", hostNode.url, token, "talk");

    await waitFor(async () => {
      const a = await getPeerLink(hostNode.db, "milan-refuse");
      const b = await getPeerLink(milan.db, "owner-refuse");
      const agents = await hostNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_delta'");
      return a?.status === "connected" && b?.status === "connected" && agents.rows.length === 1;
    });

    // Refuse the active inbound link on Owner's side.
    const refusedRow = await hostNode.manager.refuseLink("milan-refuse");
    expect(refusedRow.approvalState).toBe("refused");
    expect(refusedRow.status).toBe("disconnected");
    expect(refusedRow.rosterSynced).toBe(false);

    // Persisted DB and GET /api/v1/links on Owner must immediately report refused + disconnected.
    const hostLinksRes = await handle(
      {
        method: "GET",
        path: "/api/v1/links",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
      },
      routerDepsFor(hostNode),
    );
    expect(hostLinksRes.status).toBe(200);
    const linksBody = hostLinksRes.body as { links: Array<{ node: string; status: string; approvalState: string }> };
    const milanView = linksBody.links.find((l) => l.node === "milan-refuse");
    expect(milanView).toMatchObject({
      node: "milan-refuse",
      approvalState: "refused",
      status: "disconnected",
    });

    // Remote outbound side (Milan) must also transition to refused + disconnected.
    await waitFor(async () => {
      const b = await getPeerLink(milan.db, "owner-refuse");
      return b?.approvalState === "refused" && b?.status === "disconnected";
    });

    // Sending a DM on the refused link must return 403 link_refused (NOT 503 peer_unreachable).
    const dmRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "delta@milan-refuse" }, body: "should be refused" },
      },
      routerDepsFor(hostNode),
    );
    expect(dmRes.status).toBe(403);
    const err = (dmRes.body as { error?: { code?: string; message?: string } }).error;
    expect(err?.code).toBe("link_refused");
    expect(String(err?.message ?? "").toLowerCase()).toContain("refused");
    expect(String(err?.message ?? "").toLowerCase()).not.toContain("unreachable");
    expect((await getPeerLink(hostNode.db, "milan-refuse"))?.queuedDmCount).toBe(0);
  });

  it("increments peer_dm_outbox attempts to 1 when a queued DM is delivered on reconnect", async () => {
    const hostNode = await createPeerNode("owner-att", "Owner");
    const milan = await createPeerNode("milan-att", "Milan");
    await seedLocalAgent(milan.db, "a_delta_att", "delta");

    const { token } = await hostNode.manager.createInboundLink("milan-att", undefined, "talk");
    await hostNode.manager.approveLink("milan-att");
    await milan.manager.addOutboundLink("owner-att", hostNode.url, token, "talk");
    await waitFor(async () => {
      const rows = await hostNode.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_delta_att'");
      return rows.rows.length === 1;
    });

    // Disconnect Milan, queue one DM while offline, then revive Milan -> outbox flushes with attempts=1.
    milan.bridge.stop();
    await milan.manager.stop();
    await waitFor(() => !hostNode.manager.isPeerConnected("milan-att"));

    const queuedRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { to: { verb: "dm", name: "delta@milan-att" }, body: "count my attempt" },
      },
      routerDepsFor(hostNode),
    );
    expect(queuedRes.status).toBe(201);
    expect((queuedRes.body as { deliveryStatus?: string }).deliveryStatus).toBe("waiting_for_peer");

    const milanRevived = new PeerLinkManager({
      db: () => milan.db,
      changeBus: milan.bus,
      localNodeName: "milan-att",
      machineIdReader: () => milan.machineId,
      localOwnerName: () => "Milan",
      localNexusVersion: "0.2.5",
      allowTalkMode: true,
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
      pingIntervalMs: 30_000,
      heartbeatIdleTimeoutMs: 60_000,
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
          return { messageId: id, ok: true } as T;
        },
      },
    });
    milanRevivedBridge.register();
    await milanRevived.start();
    cleanups.push(async () => {
      milanRevivedBridge.stop();
      await milanRevived.stop();
    });

    await waitFor(() => milan.receivedDms.length === 1);
    await waitFor(async () => {
      const res = await hostNode.db.execute("SELECT status, attempts FROM gateway_peer_dm_outbox");
      return res.rows.length === 1 && String(res.rows[0]?.status) === "delivered";
    });
    const outbox = await hostNode.db.execute("SELECT status, attempts FROM gateway_peer_dm_outbox");
    expect(String(outbox.rows[0]?.status)).toBe("delivered");
    expect(Number(outbox.rows[0]?.attempts)).toBe(1);
  });
});

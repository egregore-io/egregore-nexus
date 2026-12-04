import { createServer, type Server } from "node:http";
import { access, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import {
  canonicalAgentRuntimesFor,
  canonicalAgentShow,
  canonicalMembers,
  canonicalRuntimes,
} from "@server/read/canonical";
import { handle } from "@server/api/router";
import { Kind, Tier } from "@shared/types";
import { collectLocalAgentSnapshots, PeerLinkError, PeerLinkManager } from "./manager";
import { loadOrCreateLocalNodeId, nodeIdentityPath } from "./nodeIdentity";
import {
  PEER_NODE_UUID_REGEX,
  PEER_WS_PATH,
  decodePeerInviteCode,
  parseQualifiedRemoteAddress,
  resolvePeerWsUrl,
} from "./protocol";
import {
  PeerNodeIdConflictError,
  PeerNodeIdMismatchError,
  getPeerGrant,
  getPeerLink,
  getPeerLinkByRemoteNodeId,
  getPeerSharedThread,
  insertPeerLink,
  pinPeerRemoteNodeId,
  replacePeerRemoteAgents,
  setPeerLinkStatus,
  upsertPeerGrant,
} from "./store";

interface NodeHarness {
  name: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  server: Server;
  url: string;
  port: number;
  startServer: (port?: number) => Promise<void>;
  stopServer: () => Promise<void>;
  close: () => Promise<void>;
}

const harnesses: NodeHarness[] = [];

afterEach(async () => {
  while (harnesses.length > 0) {
    const h = harnesses.pop()!;
    await h.close().catch(() => undefined);
  }
});

async function createNode(
  name: string,
  options: { allowTalkMode?: boolean } = {},
): Promise<NodeHarness> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-peer-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  const bus = new GatewayChangeBus();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    ...(options.allowTalkMode !== undefined ? { allowTalkMode: options.allowTalkMode } : {}),
    changeBus: bus,
    reconnectInitialMs: 60,
    reconnectMaxMs: 150,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();

  const makeServer = () => {
    const srv = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    srv.on("upgrade", (req, socket, head) => {
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (pathname === PEER_WS_PATH) {
        void manager.handleUpgrade(req, socket, head);
        return;
      }
      socket.destroy();
    });
    return srv;
  };

  const harness: NodeHarness = {
    name,
    db,
    bus,
    manager,
    server: makeServer(),
    url: "",
    port: 0,
    async startServer(port = 0) {
      if (harness.server.listening) return;
      harness.server = makeServer();
      await new Promise<void>((resolve, reject) => {
        harness.server.once("error", reject);
        harness.server.listen(port, "127.0.0.1", () => {
          harness.server.removeListener("error", reject);
          resolve();
        });
      });
      const addr = harness.server.address() as AddressInfo;
      harness.port = addr.port;
      harness.url = `http://127.0.0.1:${addr.port}`;
    },
    async stopServer() {
      if (!harness.server.listening) return;
      await new Promise<void>((resolve) => {
        harness.server.close(() => resolve());
      });
    },
    async close() {
      await manager.stop();
      await harness.stopServer();
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  await harness.startServer();
  harnesses.push(harness);
  return harness;
}

async function seedLocalAgent(
  db: Client,
  bus: GatewayChangeBus,
  agent: {
    agentId: string;
    name: string;
    sessionId: string;
    harness: string;
    mode?: string;
    backend?: string;
    status?: string;
    cwd?: string;
  },
): Promise<void> {
  const now = Date.now();
  await db.batch(
    [
      {
        sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
              VALUES (?, ?, 'earl', 'agent', 'agent', ?, ?)
              ON CONFLICT(agent_id) DO UPDATE SET name = excluded.name, updated_at = excluded.updated_at`,
        args: [
          agent.agentId,
          agent.name,
          JSON.stringify({ kind: "local.agent", project: "default", defaultHarness: agent.harness }),
          now,
        ],
      },
      {
        sql: `INSERT INTO runtime_descriptors
              (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
              ON CONFLICT(runtime_id) DO UPDATE SET
                status = excluded.status,
                backend = excluded.backend,
                updated_at = excluded.updated_at`,
        args: [
          agent.sessionId,
          agent.agentId,
          agent.sessionId,
          agent.harness,
          agent.mode ?? "headed",
          agent.backend ?? "pty",
          agent.cwd ?? "/work/remote",
          agent.status ?? "online",
          now,
        ],
      },
    ],
    "write",
  );
  bus.publish("runtime-snapshots");
  bus.publish("fleet-roster");
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`timed out after ${timeoutMs}ms waiting for peer link condition`);
}

const adminCaller = {
  id: "local:default:local-operator",
  name: "earl",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  scopes: ["admin:*", "message:read", "message:send", "agent:read"],
  sessionId: "local-operator",
  runtimeId: "local-operator",
};

describe("Gateway two-node peer link (Slice 1: link + roster + presence)", () => {
  it("parses qualified name@node addresses and resolves canonical peer WS URLs", () => {
    expect(parseQualifiedRemoteAddress("claude@box2")).toEqual({ name: "claude", node: "box2" });
    expect(parseQualifiedRemoteAddress("claude")).toBeNull();
    expect(parseQualifiedRemoteAddress("@box2")).toBeNull();
    expect(parseQualifiedRemoteAddress("a@b@c")).toBeNull();
    expect(resolvePeerWsUrl("http://10.0.0.2:4100")).toBe("ws://10.0.0.2:4100/api/v1/peer/ws");
    expect(resolvePeerWsUrl("https://box2.example.com/gw/")).toBe(
      "wss://box2.example.com/gw/api/v1/peer/ws",
    );
  });

  it("rejects unauthorized or wrong-token peer WS upgrades fail-closed with 401", async () => {
    const box2 = await createNode("box2");
    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");

    // Duplicate createInboundLink on an existing name must refuse with 409 node_name_conflict.
    await expect(
      box2.manager.createInboundLink("desk", undefined, "owner"),
    ).rejects.toMatchObject({
      code: "node_name_conflict",
      status: 409,
      extra: { conflictingNode: "desk", reason: "existing_link", suggestedAlias: "desk-2" },
    });

    for (const headers of [
      {},
      { authorization: "Bearer wrong-token-1234567890" },
    ] as Array<Record<string, string>>) {
      const statusCode = await new Promise<number>((resolve, reject) => {
        const ws = new WebSocket(resolvePeerWsUrl(box2.url), { headers });
        ws.once("unexpected-response", (_req, res) => {
          resolve(res.statusCode ?? 0);
          ws.close();
        });
        ws.once("open", () => {
          ws.close();
          reject(new Error("expected unauthorized peer WS upgrade to fail"));
        });
        ws.once("error", () => {
          // Handled by unexpected-response.
        });
      });
      expect(statusCode).toBe(401);
    }

    // Wrong x-nexus-peer-node header with valid token must also fail 401 (strict identity binding).
    const mismatchStatus = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(resolvePeerWsUrl(box2.url), {
        headers: {
          authorization: `Bearer ${token}`,
          "x-nexus-peer-node": "impostor",
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        resolve(res.statusCode ?? 0);
        ws.close();
      });
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected mismatched peer node header to fail"));
      });
      ws.once("error", () => {});
    });
    expect(mismatchStatus).toBe(401);
  });

  it("exports live agents when another agent has been provisioned but never started", async () => {
    const desk = await createNode("desk");
    await seedLocalAgent(desk.db, desk.bus, {
      agentId: "a_live",
      name: "live",
      sessionId: "s_live",
      harness: "claude",
    });
    await desk.db.execute({
      sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
            VALUES (?, ?, 'earl', 'agent', 'agent', ?, ?)`,
      args: ["a_provisioned", "provisioned", JSON.stringify({ kind: "local.agent" }), Date.now()],
    });
    const roster = await collectLocalAgentSnapshots(desk.db);
    expect(roster).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ agentId: "a_live", presence: "online", active: true }),
        expect.objectContaining({ agentId: "a_provisioned", presence: "offline", active: false }),
      ]),
    );
    expect(roster.find((r) => r.agentId === "a_provisioned")?.stoppedAt).toBeUndefined();
  });

  it("keeps cached remote rows unreachable until fresh monotonic snapshot commits and fences stale generations", async () => {
    const desk = await createNode("desk");
    const { link } = await desk.manager.createInboundLink("box2", undefined, "owner");
    const gen1 = link.generation;

    // Connected without fresh snapshot -> cached rows MUST project as unreachable.
    await setPeerLinkStatus(desk.db, "box2", "connected", {
      expectedGeneration: gen1,
      resetRosterSync: true,
    });
    const firstCommit = await replacePeerRemoteAgents(
      desk.db,
      "box2",
      [
        {
          agentId: "a_box2_1",
          name: "claude",
          sessionId: "s_box2_1",
          runtimeId: "s_box2_1",
          harness: "claude",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: Date.now(),
          updatedAt: Date.now(),
        },
      ],
      { expectedGeneration: gen1, revision: 2 },
    );
    expect(firstCommit).toBe(true);
    expect((await canonicalMembers(desk.db)).find((m) => m.name === "claude@box2")?.presence).toBe("online");

    // Stale lower-revision snapshot must be rejected (monotonic ordering).
    const staleRev = await replacePeerRemoteAgents(desk.db, "box2", [], {
      expectedGeneration: gen1,
      revision: 1,
    });
    expect(staleRev).toBe(false);
    expect((await canonicalMembers(desk.db)).some((m) => m.name === "claude@box2")).toBe(true);

    // Reconnect resets roster_synced = 0 -> cached row stays unreachable until fresh snapshot!
    await setPeerLinkStatus(desk.db, "box2", "connected", {
      expectedGeneration: gen1,
      resetRosterSync: true,
    });
    expect((await canonicalMembers(desk.db)).find((m) => m.name === "claude@box2")?.presence).toBe(
      "unreachable",
    );

    // Implicit createInboundLink on an existing name refuses 409; explicit generation-fenced rotation succeeds.
    await expect(
      desk.manager.createInboundLink("box2", undefined, "owner"),
    ).rejects.toMatchObject({ code: "node_name_conflict", status: 409 });

    // Disallowed mode, wrong mode, or stale generation must refuse rotation without mutating the slot.
    await expect(
      desk.manager.rotateInboundLink("box2", gen1, undefined, "talk"),
    ).rejects.toMatchObject({ code: "talk_mode_disabled", status: 501 });
    await expect(
      desk.manager.rotateInboundLink("box2", gen1 + 99, undefined, "owner"),
    ).rejects.toMatchObject({ code: "generation_conflict", status: 409 });

    const talkEnabledHost = await createNode("talkhost", { allowTalkMode: true });
    const talkSlot = await talkEnabledHost.manager.createInboundLink("peer1", undefined, "talk");
    await expect(
      talkEnabledHost.manager.rotateInboundLink("peer1", talkSlot.link.generation, undefined, "owner"),
    ).rejects.toMatchObject({ code: "mode_conflict", status: 409 });

    // Link rotation bumps generation -> writes fenced to gen1 become completely inert.
    const rotated = await desk.manager.rotateInboundLink("box2", gen1, undefined, "owner");
    expect(rotated.link.generation).toBeGreaterThan(gen1);
    await expect(
      desk.manager.rotateInboundLink("box2", gen1, undefined, "owner"),
    ).rejects.toMatchObject({ code: "generation_conflict", status: 409 });
    const staleGenStatus = await setPeerLinkStatus(desk.db, "box2", "connected", {
      expectedGeneration: gen1,
    });
    expect(staleGenStatus).toBe(false);
    const staleGenRoster = await replacePeerRemoteAgents(desk.db, "box2", [], {
      expectedGeneration: gen1,
      revision: 99,
    });
    expect(staleGenRoster).toBe(false);
  });

  it("refuses owner-only capabilities on Talk invites/grants and supports single-use expiring Owner invites", async () => {
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    await seedLocalAgent(host.db, host.bus, {
      agentId: "a_shared",
      name: "shared-claude",
      sessionId: "s_shared",
      harness: "claude",
    });

    // Talk-only invites and grants MUST reject owner-only `session.hitl` and `thread.manage` (403).
    await expect(
      host.manager.createInvite({
        node: "peer",
        mode: "talk",
        publicUrl: host.url,
        grants: [{ subjectKind: "agent", subjectId: "a_shared", capabilities: ["session.hitl"] }],
      }),
    ).rejects.toMatchObject({
      code: "forbidden",
      status: 403,
    });
    await expect(
      host.manager.createInvite({
        node: "peer",
        mode: "talk",
        publicUrl: host.url,
        grants: [{ subjectKind: "thread", subjectId: "ops", capabilities: ["thread.manage"] }],
      }),
    ).rejects.toMatchObject({
      code: "forbidden",
      status: 403,
    });
    await expect(
      host.manager.grantPeerAccess("peer", "agent", "a_shared"),
    ).rejects.toMatchObject({
      code: "not_found",
      status: 404,
    });

    // Explicit single-use expiring Owner invite connects cleanly and rejects replay.
    const inviteRes = await host.manager.createInvite({
      node: "peer",
      mode: "owner",
      expiresInMs: 60_000,
      publicUrl: host.url,
    });
    expect(inviteRes.inviteCode).toMatch(/^nxinvite_/);

    await peer.manager.acceptInvite({ inviteCode: inviteRes.inviteCode });
    await waitFor(async () =>
      (await canonicalMembers(peer.db)).some((m) => m.name === "shared-claude@host" && m.presence === "online"),
    );

    // Invite token is single-use: re-using it on a fresh node fails 401.
    const replayStatus = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(resolvePeerWsUrl(host.url), {
        headers: {
          authorization: `Bearer ${inviteRes.token}`,
          "x-nexus-peer-node": "impostor",
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        resolve(res.statusCode ?? 0);
        ws.close();
      });
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected replayed invite to fail"));
      });
      ws.once("error", () => {});
    });
    expect(replayStatus).toBe(401);
  });

  it("pairs two Gateways, projects remote agents as name@node, propagates live presence, marks unreachable on drop, and recovers on reconnect", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");

    await seedLocalAgent(desk.db, desk.bus, {
      agentId: "a_desk_local",
      name: "neon",
      sessionId: "s_desk_local",
      harness: "agy",
      status: "online",
    });
    await seedLocalAgent(box2.db, box2.bus, {
      agentId: "a_box2_claude",
      name: "claude",
      sessionId: "s_box2_claude",
      harness: "claude",
      mode: "headed",
      backend: "mux",
      status: "online",
    });

    // Pair through the public Gateway router endpoints (`/api/v1/links`) as an explicit owner link.
    const createRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: {},
        caller: adminCaller,
        body: { node: "desk", mode: "owner" },
      },
      { db: async () => { throw new Error("unused"); }, canonicalDb: () => box2.db, peerLinks: () => box2.manager },
    );
    expect(createRes.status).toBe(201);
    const createdBody = createRes.body as { token: string; link: { node: string; direction: string } };
    expect(createdBody.token).toMatch(/^nxlink_/);
    expect(createdBody.link.node).toBe("desk");
    expect(createdBody.link.direction).toBe("inbound");

    const addRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: {},
        caller: adminCaller,
        body: { node: "box2", url: box2.url, token: createdBody.token, mode: "owner" },
      },
      { db: async () => { throw new Error("unused"); }, canonicalDb: () => desk.db, peerLinks: () => desk.manager },
    );
    expect(addRes.status).toBe(201);
    // Outbound link response must never echo secrets.
    expect(JSON.stringify(addRes.body)).not.toContain(createdBody.token);

    // Wait for both sides to complete handshake and project each other's local agents.
    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "claude@box2" && m.presence === "online");
    });

    const deskMembers = await canonicalMembers(desk.db);
    const remoteClaude = deskMembers.find((m) => m.name === "claude@box2");
    expect(remoteClaude).toMatchObject({
      name: "claude@box2",
      agentId: "a_box2_claude",
      sessionId: "s_box2_claude",
      agent: "claude",
      kind: "trusted.agent",
      presence: "online",
      remote: true,
      node: "box2",
      remoteName: "claude",
    });

    // No transitive echo loop: desk still sees only its own local agent + box2's agent (2 total).
    expect(deskMembers.map((m) => m.name).sort()).toEqual(["claude@box2", "neon"]);

    // Project-filtered members must omit unproved remote rows (matching project-filtered runtimes).
    const projectFiltered = await canonicalMembers(desk.db, { project: "default" });
    expect(projectFiltered.map((m) => m.name)).toEqual(["neon"]);

    // Remote agent is queryable via canonical runtimes, agent show (by name@node or home agentId),
    // and normalizes headed mux -> pty transport.
    const deskRuntimes = await canonicalRuntimes(desk.db);
    expect(deskRuntimes.find((r) => r.agentId === "a_box2_claude")).toMatchObject({
      agentId: "a_box2_claude",
      runtimeId: "s_box2_claude",
      name: "claude@box2",
      harness: "claude",
      transport: "pty",
      presence: "online",
      active: true,
      remote: true,
      node: "box2",
    });
    const shownByQualified = await canonicalAgentShow(desk.db, "claude@box2");
    expect(shownByQualified?.agent).toMatchObject({
      agentId: "a_box2_claude",
      name: "claude@box2",
      remote: true,
      node: "box2",
    });
    const runtimesByHomeId = await canonicalAgentRuntimesFor(desk.db, "a_box2_claude");
    expect(runtimesByHomeId?.runtimes).toHaveLength(1);
    expect(runtimesByHomeId?.runtimes[0]?.presence).toBe("online");

    // Live presence change on box2 propagates to desk without polling.
    const snapshotRevBefore = desk.bus.revision("runtime-snapshots");
    await seedLocalAgent(box2.db, box2.bus, {
      agentId: "a_box2_claude",
      name: "claude",
      sessionId: "s_box2_claude",
      harness: "claude",
      status: "busy",
    });
    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "claude@box2" && m.presence === "busy");
    });
    expect(desk.bus.revision("runtime-snapshots")).toBeGreaterThan(snapshotRevBefore);

    // Border allowlist: unregistered/non-bus RPC methods are rejected with 403.
    await expect(
      desk.manager.callRpc("box2", "mcp.tools.call", { tool: "fs.read" }),
    ).rejects.toMatchObject({
      name: "PeerLinkError",
      code: "unsupported_method",
      status: 403,
    } satisfies Partial<PeerLinkError>);

    // Link drop: box2 goes offline -> claude@box2 stays present on desk as `unreachable` (not deleted!).
    const box2Port = box2.port;
    await box2.manager.stop();
    await box2.stopServer();

    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "claude@box2" && m.presence === "unreachable");
    });
    const unreachableShow = await canonicalAgentShow(desk.db, "claude@box2");
    expect(unreachableShow?.agent.agentId).toBe("a_box2_claude");
    expect(unreachableShow?.runtimes[0]?.presence).toBe("unreachable");
    expect(unreachableShow?.runtimes[0]?.active).toBe(false);

    // Reconnect: bring box2 back on the same port with a fresh PeerLinkManager -> desk auto-reconnects
    // and claude@box2 recovers to `busy` (its durable home presence) with the exact same home agentId.
    const box2Reborn = new PeerLinkManager({
      db: () => box2.db,
      localNodeName: "box2",
      localNodeId: box2.manager.localNodeId,
      changeBus: box2.bus,
      reconnectInitialMs: 60,
      reconnectMaxMs: 150,
      pingIntervalMs: 5_000,
      rosterDebounceMs: 15,
    });
    await box2Reborn.start();
    const rebornServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    rebornServer.on("upgrade", (req, socket, head) => {
      if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
        void box2Reborn.handleUpgrade(req, socket, head);
        return;
      }
      socket.destroy();
    });
    await new Promise<void>((resolve) => rebornServer.listen(box2Port, "127.0.0.1", () => resolve()));

    try {
      await waitFor(async () => {
        const members = await canonicalMembers(desk.db);
        return members.some((m) => m.name === "claude@box2" && m.presence === "busy");
      }, 5_000);

      // GET /api/v1/links reports connected status and never leaks token secrets/hashes.
      const listRes = await handle(
        {
          method: "GET",
          path: "/api/v1/links",
          query: {},
          headers: {},
          caller: adminCaller,
        },
        { db: async () => { throw new Error("unused"); }, canonicalDb: () => desk.db, peerLinks: () => desk.manager },
      );
      expect(listRes.status).toBe(200);
      const serialized = JSON.stringify(listRes.body);
      expect(serialized).not.toContain(createdBody.token);
      expect(serialized).not.toContain("tokenHash");
      expect(serialized).not.toContain("tokenSecret");
      expect((listRes.body as { links: Array<{ node: string; status: string; remoteAgentCount: number }> }).links)
        .toEqual([
          expect.objectContaining({
            node: "box2",
            status: "connected",
            remoteAgentCount: 1,
          }),
        ]);

      // DELETE /api/v1/links/box2 removes the link and cleans up its projected remote agents.
      const delRes = await handle(
        {
          method: "DELETE",
          path: "/api/v1/links/box2",
          query: {},
          headers: {},
          caller: adminCaller,
        },
        { db: async () => { throw new Error("unused"); }, canonicalDb: () => desk.db, peerLinks: () => desk.manager },
      );
      expect(delRes.status).toBe(200);
      expect((await canonicalMembers(desk.db)).map((m) => m.name)).toEqual(["neon"]);
    } finally {
      await box2Reborn.stop();
      await new Promise<void>((resolve) => rebornServer.close(() => resolve()));
    }
  });

  it("defaults pingIntervalMs to 5_000 and terminates silent peers within ~15s (3 ticks) while publishing all presence/link keys", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-peer-heartbeat-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
    const bus = new GatewayChangeBus();
    let fakeNow = 1_000_000;
    const manager = new PeerLinkManager({
      db: () => db,
      localNodeName: "desk",
      changeBus: bus,
      now: () => fakeNow,
    });
    expect(manager.pingIntervalMs).toBe(5_000);

    const wss = new WebSocketServer({ noServer: true });
    const server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const peerSockets = new Set<WebSocket>();
    wss.on("connection", (ws) => {
      peerSockets.add(ws);
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { t?: string };
        if (msg.t === "peer.hello") {
          ws.send(JSON.stringify({
            t: "peer.welcome",
            version: 1,
            node: "box2",
            ownerName: "earl",
            fingerprint: "fp-box2",
            approvalState: "approved",
            capabilities: ["roster", "session-proxy", "bus"],
          }));
          ws.send(JSON.stringify({
            t: "roster.snapshot",
            node: "box2",
            revision: 1,
            agents: [
              {
                agentId: "a_box2_claude",
                name: "claude",
                sessionId: "s_box2_claude",
                runtimeId: "s_box2_claude",
                harness: "claude",
                mode: "headed",
                transport: "pty",
                presence: "online",
                active: true,
                startedAt: fakeNow,
                updatedAt: fakeNow,
              },
            ],
          }));
        }
        // Intentionally ignore `peer.ping` to simulate a half-open silent TCP peer.
      });
      ws.once("close", () => {
        peerSockets.delete(ws);
      });
    });
    server.on("upgrade", (req, socket, head) => {
      wss.handleUpgrade(req, socket, head, (ws) => {
        wss.emit("connection", ws, req);
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const port = (server.address() as AddressInfo).port;
    const silentUrl = `http://127.0.0.1:${port}`;

    await manager.start();
    // Only fake intervals so real TCP sockets, ws handshake, and SQLite promises run normally.
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    try {
      await manager.addOutboundLink(
        "box2",
        silentUrl,
        "nxlink_silent_test_token_123456",
        "owner",
      );

      await waitFor(async () => {
        const members = await canonicalMembers(db);
        return members.some((m) => m.name === "claude@box2" && m.presence === "online");
      });

      const beforeTimeout = {
        fleet: bus.revision("fleet-roster"),
        snapshots: bus.revision("runtime-snapshots"),
        runtimes: bus.revision("runtimes"),
        peerLinks: bus.revision("peer-links"),
      };

      // Tick 1 (5s) and Tick 2 (10s): within 11s threshold -> link remains online.
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(
        (await canonicalMembers(db)).find((m) => m.name === "claude@box2")?.presence,
      ).toBe("online");

      // Tick 3 (15s > 5_000 * 2 + 1_000 = 11_000ms): socket terminates and marks unreachable.
      fakeNow += 5_000;
      await vi.advanceTimersByTimeAsync(5_000);
      await waitFor(async () => {
        const members = await canonicalMembers(db);
        return members.some((m) => m.name === "claude@box2" && m.presence === "unreachable");
      });

      expect(bus.revision("fleet-roster")).toBeGreaterThan(beforeTimeout.fleet);
      expect(bus.revision("runtime-snapshots")).toBeGreaterThan(beforeTimeout.snapshots);
      expect(bus.revision("runtimes")).toBeGreaterThan(beforeTimeout.runtimes);
      expect(bus.revision("peer-links")).toBeGreaterThan(beforeTimeout.peerLinks);
    } finally {
      vi.useRealTimers();
      for (const ws of peerSockets) ws.terminate();
      await manager.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      await rm(folder, { recursive: true, force: true });
    }
  });

  it("publishes fleet-roster, runtime-snapshots, runtimes, and peer-links across snapshot, disconnect, reconnect, refuseLink, and removeLink", async () => {
    const box2 = await createNode("box2", { allowTalkMode: true });
    const desk = await createNode("desk", { allowTalkMode: true });
    await seedLocalAgent(box2.db, box2.bus, {
      agentId: "a_box2_claude",
      name: "claude",
      sessionId: "s_box2_claude",
      harness: "claude",
      status: "online",
    });

    const revSnapshot = () => ({
      fleet: desk.bus.revision("fleet-roster"),
      snapshots: desk.bus.revision("runtime-snapshots"),
      runtimes: desk.bus.revision("runtimes"),
      peerLinks: desk.bus.revision("peer-links"),
    });
    const expectAllAdvanced = (prev: ReturnType<typeof revSnapshot>) => {
      const next = revSnapshot();
      expect(next.fleet).toBeGreaterThan(prev.fleet);
      expect(next.snapshots).toBeGreaterThan(prev.snapshots);
      expect(next.runtimes).toBeGreaterThan(prev.runtimes);
      expect(next.peerLinks).toBeGreaterThan(prev.peerLinks);
    };

    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");

    // 1. Connect + roster.snapshot
    const beforeConnect = revSnapshot();
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "claude@box2" && m.presence === "online");
    });
    expectAllAdvanced(beforeConnect);

    // 2. Disconnect
    const box2Port = box2.port;
    const beforeDisconnect = revSnapshot();
    await box2.manager.stop();
    await box2.stopServer();
    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "claude@box2" && m.presence === "unreachable");
    });
    expectAllAdvanced(beforeDisconnect);

    // 3. Reconnect + resync
    const beforeReconnect = revSnapshot();
    await seedLocalAgent(box2.db, box2.bus, {
      agentId: "a_box2_claude",
      name: "claude",
      sessionId: "s_box2_claude",
      harness: "claude",
      status: "busy",
    });
    const box2Reborn = new PeerLinkManager({
      db: () => box2.db,
      localNodeName: "box2",
      localNodeId: box2.manager.localNodeId,
      allowTalkMode: true,
      changeBus: box2.bus,
      reconnectInitialMs: 60,
      reconnectMaxMs: 150,
      pingIntervalMs: 5_000,
      rosterDebounceMs: 15,
    });
    await box2Reborn.start();
    const rebornServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    rebornServer.on("upgrade", (req, socket, head) => {
      if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
        void box2Reborn.handleUpgrade(req, socket, head);
        return;
      }
      socket.destroy();
    });
    await new Promise<void>((resolve) => rebornServer.listen(box2Port, "127.0.0.1", () => resolve()));

    try {
      await waitFor(async () => {
        const members = await canonicalMembers(desk.db);
        return members.some((m) => m.name === "claude@box2" && m.presence === "busy");
      }, 5_000);
      expectAllAdvanced(beforeReconnect);

      // 4. refuseLink
      const beforeRefuse = revSnapshot();
      await desk.manager.refuseLink("box2");
      expectAllAdvanced(beforeRefuse);

      // 5. removeLink
      const beforeRemove = revSnapshot();
      const removed = await desk.manager.removeLink("box2");
      expect(removed).toBe(true);
      expectAllAdvanced(beforeRemove);
    } finally {
      await box2Reborn.stop();
      await new Promise<void>((resolve) => rebornServer.close(() => resolve()));
    }
  });

  it("GET /api/v1/links/:node returns 503 service_unavailable without touching ReadDb when canonicalDb is omitted", async () => {
    const desk = await createNode("desk");
    await desk.manager.createInboundLink("box2", undefined, "owner");
    const legacyDb = vi.fn(async () => {
      throw new Error("ReadDb must not be called");
    });

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/links/box2",
        query: {},
        headers: {},
        caller: adminCaller,
      },
      { db: legacyDb, peerLinks: () => desk.manager },
    );

    expect(res.status).toBe(503);
    expect(res.body).toEqual({
      error: {
        code: "service_unavailable",
        message: "Gateway peer link store is unavailable",
      },
    });
    expect(legacyDb).not.toHaveBeenCalled();
  });

  it("GET /api/v1/links/:node reads link detail from canonicalDb without touching ReadDb", async () => {
    const desk = await createNode("desk");
    await desk.manager.createInboundLink("box2", undefined, "owner");
    const legacyDb = vi.fn(async () => {
      throw new Error("ReadDb must not be called");
    });

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/links/box2",
        query: {},
        headers: {},
        caller: adminCaller,
      },
      { db: legacyDb, canonicalDb: () => desk.db, peerLinks: () => desk.manager },
    );

    expect(res.status).toBe(200);
    expect(legacyDb).not.toHaveBeenCalled();
    expect(res.body).toMatchObject({
      link: expect.objectContaining({
        node: "box2",
        mode: "owner",
      }),
      grants: [],
      sharedThreads: [],
      remoteAgents: [],
      inUse: [],
    });
  });

  it("loadOrCreateLocalNodeId creates 0o600 node.json, persists across restarts, and refuses corrupt files", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-node-id-test-"));
    try {
      const first = loadOrCreateLocalNodeId(folder);
      expect(first).toMatch(PEER_NODE_UUID_REGEX);

      const filePath = nodeIdentityPath(folder);
      const raw = await readFile(filePath, "utf8");
      expect(JSON.parse(raw)).toEqual({ version: 1, nodeId: first });
      const fileStat = await stat(filePath);
      expect(fileStat.mode & 0o777).toBe(0o600);

      expect(loadOrCreateLocalNodeId(folder)).toBe(first);

      const corruptCases = [
        "{bad-json",
        JSON.stringify({ version: 2, nodeId: first }),
        JSON.stringify({ version: 1, nodeId: "not-a-uuid" }),
        JSON.stringify({ version: 1, nodeId: "" }),
      ];
      for (const body of corruptCases) {
        const corruptDir = await mkdtemp(join(tmpdir(), "nexus-node-id-corrupt-"));
        try {
          const corruptPath = nodeIdentityPath(corruptDir);
          await writeFile(corruptPath, body, "utf8");
          expect(() => loadOrCreateLocalNodeId(corruptDir)).toThrow();
          expect(await readFile(corruptPath, "utf8")).toBe(body);
        } finally {
          await rm(corruptDir, { recursive: true, force: true });
        }
      }
    } finally {
      await rm(folder, { recursive: true, force: true });
    }
  });

  it("IDENTITY-PUBLICATION: unsupported-hardlink fallback publishes atomically via lock+rename with 0o600 and cleans up lock", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-node-id-fallback-"));
    try {
      const enotsupLink = () => {
        const err = new Error("ENOTSUP: operation not supported") as NodeJS.ErrnoException;
        err.code = "ENOTSUP";
        throw err;
      };
      const first = loadOrCreateLocalNodeId(folder, { linkFile: enotsupLink });
      expect(first).toMatch(PEER_NODE_UUID_REGEX);

      const filePath = nodeIdentityPath(folder);
      const raw = await readFile(filePath, "utf8");
      expect(JSON.parse(raw)).toEqual({ version: 1, nodeId: first });
      const fileStat = await stat(filePath);
      expect(fileStat.mode & 0o777).toBe(0o600);

      // Init lock must not remain after fallback publication.
      await expect(access(join(folder, ".node.json.init.lock"))).rejects.toThrow();

      // Re-invoking (even via fallback) returns the winner without clobbering.
      expect(loadOrCreateLocalNodeId(folder, { linkFile: enotsupLink })).toBe(first);
    } finally {
      await rm(folder, { recursive: true, force: true });
    }
  });

  it("invites carry nodeId, self-invite is rejected 409 node_id_conflict, accept pins remoteNodeId, and GET /api/v1/links exposes nodeId", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");

    const { inviteCode } = await box2.manager.createInvite({
      node: "desk",
      mode: "owner",
      publicUrl: box2.url,
    });
    expect(inviteCode).toBeTruthy();
    const decoded = decodePeerInviteCode(inviteCode!);
    expect(decoded?.nodeId).toBe(box2.manager.localNodeId);

    // Same nodeId (even on a manager with a distinct localNodeName) is rejected 409 node_id_conflict.
    const sameIdDir = await mkdtemp(join(tmpdir(), "nexus-same-node-id-"));
    const sameIdDb = await createGatewayStore({ url: pathToFileURL(join(sameIdDir, "peer.sqlite")).href });
    const sameIdManager = new PeerLinkManager({
      db: () => sameIdDb,
      localNodeName: "box2-alias",
      localNodeId: box2.manager.localNodeId,
      changeBus: new GatewayChangeBus(),
    });
    await sameIdManager.start();
    try {
      await expect(sameIdManager.acceptInvite({ inviteCode })).rejects.toMatchObject({
        code: "node_id_conflict",
        status: 409,
      });
    } finally {
      await sameIdManager.stop();
      sameIdDb.close();
      await rm(sameIdDir, { recursive: true, force: true });
    }

    const accepted = await desk.manager.acceptInvite({ inviteCode });
    expect(accepted.link.remoteNodeId).toBe(box2.manager.localNodeId);

    await waitFor(() => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));

    const linksRes = await handle(
      {
        method: "GET",
        path: "/api/v1/links",
        query: {},
        headers: {},
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
      },
    );
    expect(linksRes.status).toBe(200);
    expect(linksRes.body).toMatchObject({
      node: "desk",
      nodeId: desk.manager.localNodeId,
      links: [
        expect.objectContaining({
          node: "box2",
          remoteNodeId: box2.manager.localNodeId,
        }),
      ],
    });
    expect(await getPeerLinkByRemoteNodeId(desk.db, box2.manager.localNodeId)).toMatchObject({
      node: "box2",
      remoteNodeId: box2.manager.localNodeId,
    });
  });

  it("pins remoteNodeId on first handshake and fails closed 4403 node_id_mismatch on mismatched or missing nodeId without reconnecting", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");
    const sharedToken = "nxlink_pin_mismatch_shared_secret_123456";

    await box2.manager.createInboundLink("desk", sharedToken, "owner");
    const added = await desk.manager.addOutboundLink("box2", box2.url, sharedToken, "owner");
    expect(added.link.remoteNodeId).toBeUndefined();

    await waitFor(() => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));
    expect((await getPeerLink(desk.db, "box2"))?.remoteNodeId).toBe(box2.manager.localNodeId);
    expect((await getPeerLink(box2.db, "desk"))?.remoteNodeId).toBe(desk.manager.localNodeId);

    // Replace box2 with a server that impersonates node "box2" with (a) wrong nodeId, then (b) omitted nodeId.
    const box2Port = box2.port;
    await box2.manager.stop();
    await box2.stopServer();
    await desk.manager.stop();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));

    for (const impersonatedNodeId of ["99999999-9999-4999-8999-999999999999", undefined]) {
      let seenHellos = 0;
      const closeCodes: number[] = [];
      const wss = new WebSocketServer({ noServer: true });
      const fakeServer = createServer((_req, res) => {
        res.statusCode = 404;
        res.end();
      });
      fakeServer.on("upgrade", (req, socket, head) => {
        if (req.headers.authorization !== `Bearer ${sharedToken}`) {
          socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
          socket.destroy();
          return;
        }
        wss.handleUpgrade(req, socket, head, (ws) => {
          ws.on("message", (raw) => {
            const msg = JSON.parse(raw.toString()) as { t?: string };
            if (msg.t === "peer.hello") {
              seenHellos += 1;
              ws.send(
                JSON.stringify({
                  t: "peer.welcome",
                  version: 1,
                  node: "box2",
                  ...(impersonatedNodeId !== undefined ? { nodeId: impersonatedNodeId } : {}),
                  approvalState: "approved",
                  capabilities: ["roster", "session-proxy", "bus"],
                }),
              );
            }
          });
          ws.on("close", (code) => {
            closeCodes.push(code);
          });
        });
      });
      await new Promise<void>((resolve) => fakeServer.listen(box2Port, "127.0.0.1", () => resolve()));

      // Fresh manager reusing desk's persisted DB (pinned remoteNodeId) to observe dial + 4403 refusal.
      const deskProbe = new PeerLinkManager({
        db: () => desk.db,
        localNodeName: "desk",
        localNodeId: desk.manager.localNodeId,
        changeBus: desk.bus,
        reconnectInitialMs: 40,
        reconnectMaxMs: 80,
      });
      await deskProbe.start();
      try {
        await waitFor(() => closeCodes.includes(4403), 4_000);
        expect(deskProbe.isPeerConnected("box2")).toBe(false);
        const linkRow = await getPeerLink(desk.db, "box2");
        expect(linkRow?.status).toBe("error");
        expect(linkRow?.lastError).toContain("node_id_mismatch");
        expect(linkRow?.remoteNodeId).toBe(box2.manager.localNodeId);

        // 4403 is non-reconnectable: no second hello dial occurs after the refusal.
        await new Promise((r) => setTimeout(r, 250));
        expect(seenHellos).toBe(1);
      } finally {
        await deskProbe.stop();
        await new Promise<void>((resolve) => fakeServer.close(() => resolve()));
      }
    }
  });

  it("rejects duplicate remoteNodeId across links at insert, pin, and handshake, and rejects self-connection 4409", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");
    const dupNodeId = "22222222-2222-4222-8222-222222222222";

    await insertPeerLink(desk.db, {
      node: "box2-primary",
      direction: "inbound",
      mode: "owner",
      remoteNodeId: dupNodeId,
      token: "nxlink_primary_dup_nodeid_123456",
    });

    // 1. Store-level insert rejects duplicate remoteNodeId with PeerNodeIdConflictError.
    await expect(
      insertPeerLink(desk.db, {
        node: "box2-secondary",
        direction: "inbound",
        mode: "owner",
        remoteNodeId: dupNodeId,
        token: "nxlink_secondary_dup_nodeid_123456",
      }),
    ).rejects.toBeInstanceOf(PeerNodeIdConflictError);

    // 2. Store-level pinPeerRemoteNodeId rejects duplicate remoteNodeId and mismatched UUID.
    await insertPeerLink(desk.db, {
      node: "box2-unpinned",
      direction: "inbound",
      mode: "owner",
      token: "nxlink_unpinned_dup_nodeid_123456",
    });
    await expect(
      pinPeerRemoteNodeId(desk.db, {
        node: "box2-unpinned",
        remoteNodeId: dupNodeId,
        expectedGeneration: 1,
      }),
    ).rejects.toBeInstanceOf(PeerNodeIdConflictError);
    await expect(
      pinPeerRemoteNodeId(desk.db, {
        node: "box2-primary",
        remoteNodeId: "33333333-3333-4333-8333-333333333333",
        expectedGeneration: 1,
      }),
    ).rejects.toBeInstanceOf(PeerNodeIdMismatchError);

    // 3. Handshake-level pin fails closed 4409 node_id_conflict when peer presents an already-pinned nodeId.
    const dupToken = "nxlink_handshake_dup_conflict_123456";
    const impersonatorDir = await mkdtemp(join(tmpdir(), "nexus-dup-impersonator-"));
    const impersonatorDb = await createGatewayStore({
      url: pathToFileURL(join(impersonatorDir, "peer.sqlite")).href,
    });
    const impersonator = new PeerLinkManager({
      db: () => impersonatorDb,
      localNodeName: "box2-impostor",
      localNodeId: dupNodeId,
      changeBus: new GatewayChangeBus(),
      reconnectInitialMs: 40,
      reconnectMaxMs: 80,
    });
    await impersonator.start();
    try {
      await desk.manager.createInboundLink("box2-impostor", dupToken, "owner");
      await impersonator.addOutboundLink("desk", desk.url, dupToken, "owner");

      await waitFor(async () => {
        const link = await getPeerLink(desk.db, "box2-impostor");
        return link?.status === "error" && Boolean(link.lastError?.includes("node_id_conflict"));
      }, 4_000);
      expect(desk.manager.isPeerConnected("box2-impostor")).toBe(false);
      expect((await getPeerLink(desk.db, "box2-impostor"))?.remoteNodeId).toBeUndefined();
    } finally {
      await impersonator.stop();
      impersonatorDb.close();
      await rm(impersonatorDir, { recursive: true, force: true });
    }

    // 4. Self-connection over WS (peer presents desk's own localNodeId) fails closed 4409 node_id_conflict.
    const selfToken = "nxlink_self_ws_conflict_123456";
    const cloneDir = await mkdtemp(join(tmpdir(), "nexus-self-ws-clone-"));
    const cloneDb = await createGatewayStore({
      url: pathToFileURL(join(cloneDir, "peer.sqlite")).href,
    });
    const clone = new PeerLinkManager({
      db: () => cloneDb,
      localNodeName: "desk-clone",
      localNodeId: desk.manager.localNodeId,
      changeBus: new GatewayChangeBus(),
      reconnectInitialMs: 40,
      reconnectMaxMs: 80,
    });
    await clone.start();
    try {
      await desk.manager.createInboundLink("desk-clone", selfToken, "owner");
      await clone.addOutboundLink("desk", desk.url, selfToken, "owner");

      await waitFor(async () => {
        const link = await getPeerLink(desk.db, "desk-clone");
        return link?.status === "error" && Boolean(link.lastError?.includes("node_id_conflict"));
      }, 4_000);
      expect(desk.manager.isPeerConnected("desk-clone")).toBe(false);
    } finally {
      await clone.stop();
      cloneDb.close();
      await rm(cloneDir, { recursive: true, force: true });
      await box2.manager.stop();
    }
  });

  it("accepts a legacy peer omitting nodeId on an unpinned link in compatibility mode", async () => {
    const desk = await createNode("desk");
    const legacyToken = "nxlink_legacy_no_nodeid_123456";
    const wss = new WebSocketServer({ noServer: true });
    const legacyServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    legacyServer.on("upgrade", (req, socket, head) => {
      if (req.headers.authorization !== `Bearer ${legacyToken}`) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
      }
      wss.handleUpgrade(req, socket, head, (ws) => {
        ws.on("message", (raw) => {
          const msg = JSON.parse(raw.toString()) as { t?: string };
          if (msg.t === "peer.hello") {
            ws.send(
              JSON.stringify({
                t: "peer.welcome",
                version: 1,
                node: "legacy-box",
                approvalState: "approved",
                capabilities: ["roster", "session-proxy", "bus"],
              }),
            );
          }
        });
      });
    });
    await new Promise<void>((resolve) => legacyServer.listen(0, "127.0.0.1", () => resolve()));
    const legacyPort = (legacyServer.address() as AddressInfo).port;
    try {
      await desk.manager.addOutboundLink(
        "legacy-box",
        `http://127.0.0.1:${legacyPort}`,
        legacyToken,
        "owner",
      );
      await waitFor(() => desk.manager.isPeerConnected("legacy-box"));
      const link = await getPeerLink(desk.db, "legacy-box");
      expect(link?.status).toBe("connected");
      expect(link?.remoteNodeId).toBeUndefined();
    } finally {
      await desk.manager.stop();
      await new Promise<void>((resolve) => legacyServer.close(() => resolve()));
    }
  });

  it("STALE-REFUSAL-OWNER: stale replaced connection hitting failClosedIdentityError never clobbers replacement link", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");
    const token = "nxlink_stale_owner_fence_1234567";

    await box2.manager.createInboundLink("desk", token, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(() => desk.manager.isPeerConnected("box2"));

    const replacementConn = (desk.manager as unknown as {
      active: Map<string, unknown>;
    }).active.get("box2") as Record<string, unknown>;
    expect(replacementConn).toBeTruthy();

    // Seed replacement activePresence for box2; a stale connection refusal MUST NOT clear it.
    const activePresence = (desk.manager as unknown as {
      activePresence: Map<string, { peerNode: string; sessionId: string }>;
    }).activePresence;
    activePresence.set("s_box2_rep", {
      peerNode: "box2",
      sessionId: "s_box2_rep",
    });

    // Construct a stale/replaced connection object claiming the same node & generation (e.g. a superseded socket).
    const fakeStaleWs = new WebSocketServer({ noServer: true });
    let closedStale = false;
    const staleConn = {
      node: "box2",
      wireNodeName: "box2",
      generation: 1,
      mode: "owner" as const,
      approvalState: "approved" as const,
      ws: {
        readyState: WebSocket.OPEN,
        close: () => {
          closedStale = true;
        },
        terminate: () => {
          closedStale = true;
        },
        once: () => undefined,
        on: () => undefined,
        removeListener: () => undefined,
      },
      direction: "outbound" as const,
      handshakeComplete: false,
      controlChain: Promise.resolve(),
      lastActivityAt: Date.now(),
      pendingRpcs: new Map(),
      outboundStreams: new Map(),
      inboundStreams: new Map(),
    };
    fakeStaleWs.close();

    await (desk.manager as unknown as {
      failClosedIdentityError: (
        conn: unknown,
        closeCode: number,
        closeReason: string,
        lastError: string,
      ) => Promise<void>;
    }).failClosedIdentityError(
      staleConn,
      4409,
      "node_id_conflict",
      "node_id_conflict: stale socket error",
    );

    expect(closedStale).toBe(true);
    // Replacement active connection, activePresence, outbound target, and DB connected status remain untouched.
    expect(desk.manager.isPeerConnected("box2")).toBe(true);
    expect(activePresence.get("s_box2_rep")).toMatchObject({
      peerNode: "box2",
      sessionId: "s_box2_rep",
    });
    expect(
      (desk.manager as unknown as { active: Map<string, unknown> }).active.get("box2"),
    ).toBe(replacementConn);
    expect(
      (desk.manager as unknown as { outboundTargets: Map<string, unknown> }).outboundTargets.has("box2"),
    ).toBe(true);
    const linkRow = await getPeerLink(desk.db, "box2");
    expect(linkRow?.status).toBe("connected");
    expect(linkRow?.lastError).toBeUndefined();
  });

  it("auto-disambiguates colliding wire node names, supports atomic POST /api/v1/links/:node/rename, and preserves live connection & state", async () => {
    const earlA = await createNode("earl", { allowTalkMode: true });
    const earlB = await createNode("earl", { allowTalkMode: true });
    await seedLocalAgent(earlB.db, earlB.bus, {
      agentId: "a_earlb_1",
      name: "coder",
      sessionId: "s_earlb_1",
      harness: "claude",
      status: "online",
    });

    const inv = await earlA.manager.createInvite({
      mode: "talk",
      publicUrl: earlA.url,
    });
    expect(inv.inviteCode).toBeTruthy();

    // Even though earlB has localNodeName === "earl" (same as earlA!), distinct localNodeId auto-disambiguates to "earl-2".
    const accepted = await earlB.manager.acceptInvite({ inviteCode: inv.inviteCode });
    expect(accepted.link.node).toBe("earl-2");
    expect(accepted.link.wireNodeName).toBe("earl");
    expect(accepted.link.remoteNodeId).toBe(earlA.manager.localNodeId);

    await waitFor(async () => {
      const a = await getPeerLink(earlA.db, "earl-2");
      return Boolean(a && a.status === "connected");
    });
    await earlA.manager.approveLink("earl-2");
    await earlB.manager.grantPeerAccess("earl-2", "agent", "a_earlb_1");

    await waitFor(
      () => earlA.manager.isPeerConnected("earl-2") && earlB.manager.isPeerConnected("earl-2"),
    );

    const earlALink = await getPeerLink(earlA.db, "earl-2");
    expect(earlALink?.wireNodeName).toBe("earl");
    expect(earlALink?.remoteNodeId).toBe(earlB.manager.localNodeId);

    // earlA immediately sees coder@earl-2 in members.
    await waitFor(async () =>
      (await canonicalMembers(earlA.db)).some(
        (m) => m.name === "coder@earl-2" && m.presence === "online",
      ),
    );

    // Seed grants, shared thread, and delivery rows on earlA for "earl-2" and verify atomic rename cascades all of them.
    await upsertPeerGrant(earlA.db, {
      node: "earl-2",
      subjectKind: "agent",
      subjectId: "a_local_grant_1",
      capabilities: ["dm", "session.read"],
    });
    await earlA.db.execute({
      sql: `INSERT INTO peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
            VALUES ('proj', 'earl-2', 'th_local_1', 'th_remote_1', NULL, 100)`,
    });
    await earlA.db.execute({
      sql: `INSERT INTO peer_thread_deliveries (peer_node, message_id, thread_name, origin_thread_id, remote_thread_id, remote_message_id, created_at)
            VALUES ('earl-2', 'm_1', 'proj', 'th_local_1', 'th_remote_1', 'rm_1', 100)`,
    });
    await earlA.db.execute({
      sql: `INSERT INTO peer_dm_deliveries (origin_node, delivery_id, caller_key, peer_node, target_name, target_agent_id, remote_message_id, local_message_id, created_at)
            VALUES ('earl', 'd_1', 'earl', 'earl-2', 'coder', 'a_earlb_1', 'rm_dm_1', 'lm_dm_1', 100)`,
    });

    // Colliding rename to localNodeName returns 409 node_name_conflict.
    const conflictRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/earl-2/rename",
        query: {},
        headers: { "content-type": "application/json" },
        body: { label: "earl" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => earlA.db,
        peerLinks: () => earlA.manager,
      },
    );
    expect(conflictRes.status).toBe(409);
    expect(conflictRes.body).toMatchObject({ error: { code: "node_name_conflict" } });

    // Valid rename to "earl-laptop" via POST /api/v1/links/earl-2/rename preserves everything + live connection.
    const renameRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/earl-2/rename",
        query: {},
        headers: { "content-type": "application/json" },
        body: { label: "earl-laptop" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => earlA.db,
        peerLinks: () => earlA.manager,
      },
    );
    expect(renameRes.status).toBe(200);
    expect(renameRes.body).toMatchObject({
      ok: true,
      from: "earl-2",
      to: "earl-laptop",
      link: {
        node: "earl-laptop",
        wireNodeName: "earl",
        remoteNodeId: earlB.manager.localNodeId,
        generation: 1,
        status: "connected",
      },
    });
    expect(earlA.manager.isPeerConnected("earl-laptop")).toBe(true);
    expect(earlA.manager.isPeerConnected("earl-2")).toBe(false);
    expect(await getPeerLink(earlA.db, "earl-2")).toBeUndefined();
    expect(await getPeerGrant(earlA.db, "earl-laptop", "agent", "a_local_grant_1")).toBeTruthy();
    expect(await getPeerSharedThread(earlA.db, "proj", "earl-laptop")).toMatchObject({
      threadId: "th_local_1",
      remoteThreadId: "th_remote_1",
    });
    expect(
      (await earlA.db.execute("SELECT peer_node FROM peer_thread_deliveries WHERE message_id = 'm_1'"))
        .rows[0]?.peer_node,
    ).toBe("earl-laptop");
    expect(
      (await earlA.db.execute("SELECT peer_node FROM peer_dm_deliveries WHERE delivery_id = 'd_1'"))
        .rows[0]?.peer_node,
    ).toBe("earl-laptop");
    expect(
      (await canonicalMembers(earlA.db)).some(
        (m) => m.name === "coder@earl-laptop" && m.presence === "online",
      ),
    ).toBe(true);

    // Explicit POST /api/v1/links without distinct label still conflicts 409; with distinct label succeeds.
    const explicitConflict = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: { "content-type": "application/json" },
        body: { node: "earl", url: "http://127.0.0.1:49991", token: "nxlink_explicit_conflict_123456" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => earlA.db,
        peerLinks: () => earlA.manager,
      },
    );
    expect(explicitConflict.status).toBe(409);

    const explicitLabeled = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: { "content-type": "application/json" },
        body: {
          node: "earl",
          label: "earl-desk",
          url: "http://127.0.0.1:49991",
          token: "nxlink_explicit_labeled_123456",
        },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => earlA.db,
        peerLinks: () => earlA.manager,
      },
    );
    expect(explicitLabeled.status).toBe(201);
    expect(explicitLabeled.body).toMatchObject({
      link: {
        node: "earl-desk",
        wireNodeName: "earl",
      },
    });
  });
});

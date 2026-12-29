// @vitest-environment node
import { EventEmitter } from "node:events";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { createServer, type Server } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer } from "ws";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { gatewayChangeBus, GatewayChangeBus } from "@server/store/changeBus";
import { applyCanonicalProjection } from "@server/projection/apply";
import { handleWs } from "@server/agui/ws.mjs";
import {
  canonicalAgentRuntimesFor,
  canonicalAgentShow,
  canonicalMembers,
  canonicalRuntimes,
} from "@server/read/canonical";
import { handle } from "@server/api/router";
import { Kind, Tier } from "@shared/types";
import { collectLocalAgentSnapshots, PeerLinkError, PeerLinkManager } from "./manager";
import { deriveLocalNodeId, deriveNodeIdFromMachineId } from "./nodeIdentity";
import {
  LINK_PROTOCOL_VERSION,
  PEER_NODE_UUID_REGEX,
  PEER_PROTOCOL_VERSION,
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
  listProjectedRemoteAgents,
  getLatestRemovedPeerByRemoteNodeId,
  markAllPeerLinksDisconnected,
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
  options: {
    allowTalkMode?: boolean;
    now?: () => number;
    pingIntervalMs?: number;
    changeBus?: GatewayChangeBus;
    remoteRemovalRetryInitialMs?: number;
    remoteRemovalRetryMaxMs?: number;
  } = {},
): Promise<NodeHarness> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-peer-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = options.changeBus ?? new GatewayChangeBus();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    ...(options.allowTalkMode !== undefined ? { allowTalkMode: options.allowTalkMode } : {}),
    changeBus: bus,
    reconnectInitialMs: 60,
    reconnectMaxMs: 150,
    ...(options.remoteRemovalRetryInitialMs !== undefined
      ? { remoteRemovalRetryInitialMs: options.remoteRemovalRetryInitialMs }
      : {}),
    ...(options.remoteRemovalRetryMaxMs !== undefined
      ? { remoteRemovalRetryMaxMs: options.remoteRemovalRetryMaxMs }
      : {}),
    pingIntervalMs: options.pingIntervalMs ?? 5_000,
    now: options.now,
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
  await seedTestIdentity(db, {
    agentId: agent.agentId, name: agent.name, owner: "owner", role: "agent", tier: "agent",
    metadataJson: JSON.stringify({ kind: "local.agent", project: "default", defaultHarness: agent.harness }),
    updatedAt: now,
  });
  await seedTestRuntime(db, {
    runtimeId: agent.sessionId, agentId: agent.agentId, sessionId: agent.sessionId,
    harness: agent.harness, mode: agent.mode ?? "headed", backend: agent.backend ?? "pty",
    cwd: agent.cwd ?? "/work/remote", status: agent.status ?? "online", updatedAt: now,
  });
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
  name: "owner",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  scopes: ["admin:*", "message:read", "message:send", "agent:read"],
  sessionId: "local-operator",
  runtimeId: "local-operator",
};

describe("opt-in peer lifecycle trace", () => {
  const sockets: WebSocket[] = [];
  const token = "fixture-pairing-secret-t1040";
  const wireNode = "fixture-wire-peer";
  const peerLabel = "fixture-stored-alias";
  const remoteId = "a315b98b-8ba2-4aba-952b-e824183758c8";

  afterEach(() => {
    for (const socket of sockets.splice(0)) socket.terminate();
    vi.unstubAllEnvs();
  });

  async function open(host: NodeHarness): Promise<{ socket: WebSocket; hello: () => Promise<void> }> {
    const socket = new WebSocket(resolvePeerWsUrl(host.url), {
      headers: {
        authorization: `Bearer ${token}`,
        "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION),
        "x-nexus-peer-node": wireNode,
        "x-nexus-peer-node-id": remoteId,
      },
      handshakeTimeout: 2_000,
    });
    sockets.push(socket);
    await new Promise<void>((resolve, reject) => {
      socket.once("open", resolve);
      socket.once("error", reject);
    });
    let pendingWelcome = 0;
    let welcomes = 0;
    socket.on("message", raw => {
      if (JSON.parse(raw.toString()).t === "peer.welcome") welcomes++;
    });
    return {
      socket,
      async hello() {
        pendingWelcome++;
        socket.send(JSON.stringify({
          t: "peer.hello", node: wireNode, nodeId: remoteId,
          version: PEER_PROTOCOL_VERSION, linkProtocolVersion: LINK_PROTOCOL_VERSION,
          ownerName: "fixture-untrusted-owner", capabilities: [],
        }));
        await waitFor(() => welcomes === pendingWelcome);
      },
    };
  }

  async function hostWithStoredLink(options?: Parameters<typeof createNode>[1]): Promise<NodeHarness> {
    const host = await createNode("trace-host", options);
    await insertPeerLink(host.db, {
      node: peerLabel, wireNodeName: wireNode, remoteNodeId: remoteId,
      direction: "inbound", mode: "owner", token,
    });
    return host;
  }

  it("does not log lifecycle events without the opt-in", async () => {
    vi.stubEnv("NEXUS_PEER_LIFECYCLE_TRACE", undefined);
    const stderr = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const host = await hostWithStoredLink();
      await (await open(host)).hello();
      expect(host.manager.isPeerConnected(peerLabel)).toBe(true);
      expect(stderr.mock.calls.flat().join("\n")).not.toContain("nexus.peer.");
    } finally {
      stderr.mockRestore();
    }
  });

  it("correlates a repeated hello and a replacement without leaking remote text", async () => {
    vi.stubEnv("NEXUS_PEER_LIFECYCLE_TRACE", "1");
    const stderr = vi.spyOn(console, "error").mockImplementation(() => {});
    const lines = () => stderr.mock.calls.map(([line]) => String(line)).filter(line => line.includes('"event":"nexus.peer.'));
    const events = () => lines().map(line => JSON.parse(line));
    try {
      const host = await hostWithStoredLink();
      const first = await open(host);
      await first.hello();
      await first.hello();
      await first.hello();
      const firstId = events().find(event => event.event === "nexus.peer.attached")?.connectionId;
      expect(firstId).toEqual(expect.any(Number));
      expect(events().filter(event => event.event === "nexus.peer.repeated_handshake")).toEqual([
        expect.objectContaining({ connectionId: firstId }),
      ]);

      const next = await open(host);
      await next.hello();
      const nextId = events().filter(event => event.event === "nexus.peer.attached").at(-1)?.connectionId;
      expect(nextId).toEqual(expect.any(Number));
      expect(nextId).not.toBe(firstId);
      expect(events().filter(event => event.event === "nexus.peer.handshake_verified").map(event => event.connectionId))
        .toEqual([firstId, nextId]);
      expect(events()).toContainEqual(expect.objectContaining({
        event: "nexus.peer.replacement", connectionId: firstId, successorId: nextId,
      }));
      next.socket.close(1000, "fixture-close-reason-secret");
      await waitFor(() => events().filter(event => event.event === "nexus.peer.close").length === 2);
      expect(events()).toContainEqual(expect.objectContaining({
        event: "nexus.peer.close", connectionId: firstId, localCause: "manager_replacement", code: 1000, wasActive: false,
      }));
      expect(events()).toContainEqual(expect.objectContaining({
        event: "nexus.peer.close", connectionId: nextId, localCause: "unknown", code: 1000, wasActive: true,
        activityAgeMs: expect.any(Number),
      }));
      for (const event of events()) {
        expect(event).toMatchObject({ peer: peerLabel, direction: "inbound", generation: 1, transport: "direct" });
      }
      for (const secret of [token, wireNode, remoteId, "fixture-untrusted-owner", "fixture-close-reason-secret"]) {
        expect(lines().join("\n")).not.toContain(secret);
      }
    } finally {
      stderr.mockRestore();
    }
  }, 12_000);

  it("keeps the outbound dial ID through handshake even when the diagnostic sink throws", async () => {
    vi.stubEnv("NEXUS_PEER_LIFECYCLE_TRACE", "1");
    const stderr = vi.spyOn(console, "error").mockImplementation(() => { throw new Error("sink down"); });
    try {
      const host = await createNode("trace-host");
      const guest = await createNode("trace-guest");
      const { token: inboundToken } = await host.manager.createInboundLink(guest.name, undefined, "owner");
      await guest.manager.addOutboundLink(host.name, host.url, inboundToken, "owner");
      await waitFor(() => guest.manager.isPeerConnected(host.name));
      const outbound = stderr.mock.calls
        .map(([line]) => String(line))
        .filter(line => line.includes('"event":"nexus.peer.'))
        .map(line => JSON.parse(line))
        .filter(event => event.direction === "outbound");
      expect(outbound.map(event => event.event)).toEqual([
        "nexus.peer.dial", "nexus.peer.attached", "nexus.peer.handshake_verified",
      ]);
      expect(new Set(outbound.map(event => event.connectionId)).size).toBe(1);
    } finally {
      stderr.mockRestore();
    }
  });

  it("labels an observed local heartbeat termination without logging each check", async () => {
    vi.stubEnv("NEXUS_PEER_LIFECYCLE_TRACE", "1");
    const stderr = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      let now = Date.now();
      const host = await hostWithStoredLink({ now: () => now, pingIntervalMs: 250 });
      await (await open(host)).hello();
      now += 2_000;
      await waitFor(() =>
        !host.manager.isPeerConnected(peerLabel) &&
        stderr.mock.calls.some(([line]) => String(line).includes('"nexus.peer.close"')),
      );
      const trace = stderr.mock.calls.map(([line]) => String(line))
        .filter(line => line.includes('"event":"nexus.peer.')).map(line => JSON.parse(line));
      expect(trace.map(event => event.event)).toEqual([
        "nexus.peer.attached", "nexus.peer.handshake_verified", "nexus.peer.close",
      ]);
      expect(trace.at(-1)).toMatchObject({ code: 1006, localCause: "heartbeat_timeout", activityAgeMs: 2_000 });
    } finally {
      stderr.mockRestore();
    }
  });
});

describe("Gateway two-node peer link (link + roster + presence)", () => {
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
        const ws = new WebSocket(resolvePeerWsUrl(box2.url), { headers: { ...headers, "x-nexus-link-protocol": "2" } });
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
          "x-nexus-link-protocol": "2",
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
    await seedTestIdentity(desk.db, {
      agentId: "a_provisioned", name: "provisioned", owner: "owner", role: "agent", tier: "agent",
      metadataJson: JSON.stringify({ kind: "local.agent" }),
      updatedAt: Date.now(),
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

  it("retires peer grants and supports single-use expiring Owner invites", async () => {
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    await seedLocalAgent(host.db, host.bus, {
      agentId: "a_shared",
      name: "shared-claude",
      sessionId: "s_shared",
      harness: "claude",
    });

    // Bundled grants and the compatibility management API are retired, including owner-only capabilities.
    await expect(
      host.manager.createInvite({
        node: "peer",
        mode: "talk",
        publicUrl: host.url,
        grants: [{ subjectKind: "agent", subjectId: "a_shared", capabilities: ["session.hitl"] }],
      }),
    ).rejects.toMatchObject({
      code: "peer_grants_retired",
      status: 410,
    });
    await expect(
      host.manager.createInvite({
        node: "peer",
        mode: "talk",
        publicUrl: host.url,
        grants: [{ subjectKind: "thread", subjectId: "ops", capabilities: ["thread.manage"] }],
      }),
    ).rejects.toMatchObject({
      code: "peer_grants_retired",
      status: 410,
    });
    await expect(
      host.manager.grantPeerAccess("peer", "agent", "a_shared"),
    ).rejects.toMatchObject({
      code: "peer_grants_retired",
      status: 410,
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
          "x-nexus-link-protocol": "2",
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
    expect(replayStatus).toBe(409);
  });

  it("pairs two Gateways, projects remote agents as name@node, propagates live presence, marks unreachable on drop, and recovers on reconnect", async () => {
    const desk = await createNode("desk");
    const box2 = await createNode("box2");

    await seedLocalAgent(desk.db, desk.bus, {
      agentId: "a_desk_local",
      name: "nimbus",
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
    expect(deskMembers.map((m) => m.name).sort()).toEqual(["claude@box2", "nimbus"]);

    // Project-filtered members must omit unproved remote rows (matching project-filtered runtimes).
    const projectFiltered = await canonicalMembers(desk.db, { project: "default" });
    expect(projectFiltered.map((m) => m.name)).toEqual(["nimbus"]);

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
      expect((await canonicalMembers(desk.db)).map((m) => m.name)).toEqual(["nimbus"]);
    } finally {
      await box2Reborn.stop();
      await new Promise<void>((resolve) => rebornServer.close(() => resolve()));
    }
  });

  it("defaults pingIntervalMs to 10_000 and heartbeatIdleTimeoutMs to 35_000 (tolerating >11s stalls) while publishing all presence/link keys", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-peer-heartbeat-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
    await applyGatewayDurableTestSchema(db);
    const bus = new GatewayChangeBus();
    let fakeNow = 1_000_000;
    const manager = new PeerLinkManager({
      db: () => db,
      localNodeName: "desk",
      machineIdReader: () => `test-machine-${folder}`,
      changeBus: bus,
      now: () => fakeNow,
    });
    expect(manager.pingIntervalMs).toBe(10_000);
    expect(manager.heartbeatIdleTimeoutMs).toBe(35_000);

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
            linkProtocolVersion: 2,
            version: 1,
            node: "box2",
            ownerName: "owner",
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

      // Ticks 1-3 (10s, 20s, 30s): tolerates transient >11s stalls up to 35_000ms.
      for (let i = 0; i < 3; i++) {
        fakeNow += 10_000;
        await vi.advanceTimersByTimeAsync(10_000);
      }
      expect(
        (await canonicalMembers(db)).find((m) => m.name === "claude@box2")?.presence,
      ).toBe("online");

      // Tick 4 (40s > 10_000 * 3 + 5_000 = 35_000ms): socket terminates and marks unreachable.
      fakeNow += 10_000;
      await vi.advanceTimersByTimeAsync(10_000);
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
      sharedThreads: [],
      remoteAgents: [],
      inUse: [],
    });
    expect(res.body).not.toHaveProperty("grants");
  });

  it("deriveLocalNodeId derives a deterministic UUIDv5 without creating node.json and fails closed when machine ID is missing", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-node-id-test-"));
    try {
      const first = deriveLocalNodeId({ readMachineId: () => "test-machine-id-0123456789abcdef" });
      expect(first).toBe("9e84c36b-1e22-5da4-bf86-128e47ff9edf");
      expect(first).toMatch(PEER_NODE_UUID_REGEX);
      expect(
        deriveLocalNodeId({ readMachineId: () => "  TEST-MACHINE-ID-0123456789ABCDEF \n" }),
      ).toBe(first);
      expect(
        deriveLocalNodeId({ readMachineId: () => "other-machine-id-0123456789abcdef" }),
      ).not.toBe(first);
      expect(() => deriveLocalNodeId({ readMachineId: () => "uninitialized\n" })).toThrow();
      expect(() =>
        deriveLocalNodeId({ readMachineId: () => "00000000-0000-0000-0000-000000000000" }),
      ).toThrow();
      // Never persists node.json.
      expect(deriveNodeIdFromMachineId("test-machine-id-0123456789abcdef")).toBe(first);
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
    await applyGatewayDurableTestSchema(sameIdDb);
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
                  linkProtocolVersion: 2,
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
    await applyGatewayDurableTestSchema(impersonatorDb);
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
    await applyGatewayDurableTestSchema(cloneDb);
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
                linkProtocolVersion: 2,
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
    const primaryHost = await createNode("owner", { allowTalkMode: true });
    const secondaryHost = await createNode("owner", { allowTalkMode: true });
    await seedLocalAgent(secondaryHost.db, secondaryHost.bus, {
      agentId: "a_ownerb_1",
      name: "coder",
      sessionId: "s_ownerb_1",
      harness: "claude",
      status: "online",
    });

    await seedLocalAgent(secondaryHost.db, secondaryHost.bus, {
      agentId: "a_ownerb_2",
      name: "reviewer",
      sessionId: "s_ownerb_2",
      harness: "claude",
      status: "online",
    });

    const inv = await primaryHost.manager.createInvite({
      mode: "talk",
      publicUrl: primaryHost.url,
    });
    expect(inv.inviteCode).toBeTruthy();

    // Even though ownerB has localNodeName === "owner" (same as ownerA!), distinct localNodeId auto-disambiguates to "owner-2".
    const accepted = await secondaryHost.manager.acceptInvite({ inviteCode: inv.inviteCode });
    expect(accepted.link.node).toBe("owner-2");
    expect(accepted.link.wireNodeName).toBe("owner");
    expect(accepted.link.remoteNodeId).toBe(primaryHost.manager.localNodeId);
    expect(accepted.link.approvalState).toBe("approved");

    await waitFor(async () => {
      const a = await getPeerLink(primaryHost.db, "owner-2");
      return Boolean(a && a.status === "connected" && a.approvalState === "approved");
    });

    await waitFor(
      () => primaryHost.manager.isPeerConnected("owner-2") && secondaryHost.manager.isPeerConnected("owner-2"),
    );

    const primaryHostLink = await getPeerLink(primaryHost.db, "owner-2");
    expect(primaryHostLink?.wireNodeName).toBe("owner");
    expect(primaryHostLink?.remoteNodeId).toBe(secondaryHost.manager.localNodeId);

    // Own-invite consumption approves both ends and exports every local agent without grants.
    await waitFor(async () => {
      const members = await canonicalMembers(primaryHost.db);
      return ["coder@owner-2", "reviewer@owner-2"].every(
        (name) => members.some((member) => member.name === name && member.presence === "online"),
      );
    });
    expect((await getPeerLink(secondaryHost.db, "owner-2"))?.approvalState).toBe("approved");

    // Seed historical grant storage, shared thread, and delivery rows on ownerA for "owner-2" and verify atomic rename cascades all of them.
    await upsertPeerGrant(primaryHost.db, {
      node: "owner-2",
      subjectKind: "agent",
      subjectId: "a_local_grant_1",
      capabilities: ["dm", "session.read"],
    });
    await primaryHost.db.execute({
      sql: `INSERT INTO gateway_peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
            VALUES ('proj', 'owner-2', 'th_local_1', 'th_remote_1', NULL, 100)`,
    });
    await primaryHost.db.execute({
      sql: `INSERT INTO gateway_peer_thread_deliveries (peer_node, message_id, thread_name, origin_thread_id, remote_thread_id, remote_message_id, created_at)
            VALUES ('owner-2', 'm_1', 'proj', 'th_local_1', 'th_remote_1', 'rm_1', 100)`,
    });
    await primaryHost.db.execute({
      sql: `INSERT INTO gateway_peer_dm_deliveries (origin_node, delivery_id, caller_key, peer_node, target_name, target_agent_id, remote_message_id, local_message_id, created_at)
            VALUES ('owner', 'd_1', 'owner', 'owner-2', 'coder', 'a_ownerb_1', 'rm_dm_1', 'lm_dm_1', 100)`,
    });

    // Colliding rename to localNodeName returns 409 node_name_conflict.
    const conflictRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/owner-2/rename",
        query: {},
        headers: { "content-type": "application/json" },
        body: { label: "owner" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => primaryHost.db,
        peerLinks: () => primaryHost.manager,
      },
    );
    expect(conflictRes.status).toBe(409);
    expect(conflictRes.body).toMatchObject({ error: { code: "node_name_conflict" } });

    // Valid rename to "owner-laptop" via POST /api/v1/links/owner-2/rename preserves everything + live connection.
    const renameRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/owner-2/rename",
        query: {},
        headers: { "content-type": "application/json" },
        body: { label: "owner-laptop" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => primaryHost.db,
        peerLinks: () => primaryHost.manager,
      },
    );
    expect(renameRes.status).toBe(200);
    expect(renameRes.body).toMatchObject({
      ok: true,
      from: "owner-2",
      to: "owner-laptop",
      link: {
        node: "owner-laptop",
        wireNodeName: "owner",
        remoteNodeId: secondaryHost.manager.localNodeId,
        generation: 1,
        status: "connected",
      },
    });
    expect(primaryHost.manager.isPeerConnected("owner-laptop")).toBe(true);
    expect(primaryHost.manager.isPeerConnected("owner-2")).toBe(false);
    expect(await getPeerLink(primaryHost.db, "owner-2")).toBeUndefined();
    expect(await getPeerGrant(primaryHost.db, "owner-laptop", "agent", "a_local_grant_1")).toBeTruthy();
    expect(await getPeerSharedThread(primaryHost.db, "proj", "owner-laptop")).toMatchObject({
      threadId: "th_local_1",
      remoteThreadId: "th_remote_1",
    });
    expect(
      (await primaryHost.db.execute("SELECT peer_node FROM gateway_peer_thread_deliveries WHERE message_id = 'm_1'"))
        .rows[0]?.peer_node,
    ).toBe("owner-laptop");
    expect(
      (await primaryHost.db.execute("SELECT peer_node FROM gateway_peer_dm_deliveries WHERE delivery_id = 'd_1'"))
        .rows[0]?.peer_node,
    ).toBe("owner-laptop");
    const renamedMembers = await canonicalMembers(primaryHost.db);
    expect(
      ["coder@owner-laptop", "reviewer@owner-laptop"].every(
        (name) => renamedMembers.some((member) => member.name === name && member.presence === "online"),
      ),
    ).toBe(true);

    // Explicit POST /api/v1/links without distinct label still conflicts 409; with distinct label succeeds.
    const explicitConflict = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: { "content-type": "application/json" },
        body: { node: "owner", url: "http://127.0.0.1:49991", token: "nxlink_explicit_conflict_123456" },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => primaryHost.db,
        peerLinks: () => primaryHost.manager,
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
          node: "owner",
          label: "owner-desk",
          url: "http://127.0.0.1:49991",
          token: "nxlink_explicit_labeled_123456",
        },
        caller: adminCaller,
      },
      {
        db: async () => {
          throw new Error("ReadDb must not be called");
        },
        canonicalDb: () => primaryHost.db,
        peerLinks: () => primaryHost.manager,
      },
    );
    expect(explicitLabeled.status).toBe(201);
    expect(explicitLabeled.body).toMatchObject({
      link: {
        node: "owner-desk",
        wireNodeName: "owner",
      },
    });
  });

  it("fences outbound dials against an already-open socket and cancels pending dials on attach", async () => {
    let fakeNow = 5_000_000;
    const host = await createNode("fence-host", { now: () => fakeNow });
    const guest = await createNode("fence-guest", { now: () => fakeNow });
    const { token } = await host.manager.createInboundLink(guest.name, undefined, "owner");
    await guest.manager.addOutboundLink(host.name, host.url, token, "owner");
    await waitFor(() => guest.manager.isPeerConnected(host.name));

    const mgr = guest.manager as unknown as {
      active: Map<string, { ws: WebSocket; generation: number }>;
      outboundTargets: Map<string, unknown>;
      dialOwners: Map<string, { generation: number; ws: WebSocket }>;
      reconnectTimers: Map<string, ReturnType<typeof setTimeout>>;
      dialOutbound: (target: unknown) => void;
      scheduleReconnect: (node: string, generation: number) => void;
    };
    const originalConn = mgr.active.get(host.name);
    expect(originalConn).toBeTruthy();

    // Calling dialOutbound or scheduleReconnect while OPEN at current generation must be a no-op.
    const target = mgr.outboundTargets.get(host.name);
    mgr.dialOutbound(target);
    mgr.scheduleReconnect(host.name, originalConn!.generation);
    expect(mgr.dialOwners.size).toBe(0);
    expect(mgr.reconnectTimers.size).toBe(0);
    expect(mgr.active.get(host.name)).toBe(originalConn);

    // An attachConnection must cancel any pending reconnect timer and unattached dialOwner.
    const staleWs = { readyState: WebSocket.CONNECTING, close: vi.fn(), terminate: vi.fn(), on: vi.fn(), once: vi.fn(), removeListener: vi.fn() } as unknown as WebSocket;
    mgr.dialOwners.set("manual-peer", { generation: 1, ws: staleWs });
    const fakeTimer = setTimeout(() => undefined, 60_000);
    mgr.reconnectTimers.set("manual-peer", fakeTimer);
    (guest.manager as unknown as { linkGenerations: Map<string, number> }).linkGenerations.set("manual-peer", 1);
    const replacementWs = new WebSocket(resolvePeerWsUrl(host.url), {
      headers: { authorization: `Bearer ${token}`, "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION) },
    });
    await new Promise<void>((resolve) => replacementWs.once("open", () => resolve()));
    (guest.manager as unknown as {
      attachConnection: (...args: unknown[]) => void;
    }).attachConnection("manual-peer", 1, "owner", "approved", replacementWs, "inbound");
    expect(mgr.dialOwners.has("manual-peer")).toBe(false);
    expect(mgr.reconnectTimers.has("manual-peer")).toBe(false);
    expect((staleWs.close as unknown as ReturnType<typeof vi.fn>)).toHaveBeenCalled();
    replacementWs.terminate();
  });

  it("records last_disconnected_at on attach replacement and does not freeze stale disconnect timestamps across reconnects", async () => {
    let fakeNow = 10_000;
    const peerName = "peer-disconnect-ts";
    const remoteUuid = "b315b98b-8ba2-4aba-952b-e824183758c8";
    const token = "fixture-disconnect-secret-1234";
    const host = await createNode("disconnect-host", { now: () => fakeNow, pingIntervalMs: 5_000 });
    await insertPeerLink(host.db, {
      node: peerName, wireNodeName: peerName, remoteNodeId: remoteUuid,
      direction: "inbound", mode: "owner", token,
    });
    const openPeer = async () => {
      const socket = new WebSocket(resolvePeerWsUrl(host.url), {
        headers: {
          authorization: `Bearer ${token}`,
          "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION),
          "x-nexus-peer-node": peerName,
          "x-nexus-peer-node-id": remoteUuid,
        },
      });
      await new Promise<void>((resolve, reject) => {
        socket.once("open", resolve);
        socket.once("error", reject);
      });
      let welcomed = false;
      socket.on("message", (raw) => {
        if (JSON.parse(raw.toString()).t === "peer.welcome") welcomed = true;
      });
      return {
        socket,
        async hello() {
          socket.send(JSON.stringify({
            t: "peer.hello", node: peerName, nodeId: remoteUuid,
            version: PEER_PROTOCOL_VERSION, linkProtocolVersion: LINK_PROTOCOL_VERSION,
            ownerName: "owner", capabilities: [],
          }));
          await waitFor(() => welcomed);
        },
      };
    };

    const first = await openPeer();
    try {
      await first.hello();
      await waitFor(async () => (await getPeerLink(host.db, peerName))?.status === "connected");
      expect((await getPeerLink(host.db, peerName))?.lastConnectedAt).toBe(10_000);

      // Replace active socket at t=20_000 without overwriting the successor's connected status.
      fakeNow = 20_000;
      const second = await openPeer();
      try {
        fakeNow = 20_500;
        await second.hello();
        await waitFor(async () => {
          const row = await getPeerLink(host.db, peerName);
          return row?.status === "connected" && row.lastConnectedAt === 20_500 && row.lastDisconnectedAt === 20_000;
        });

        // Startup/shutdown markAllPeerLinksDisconnected must advance last_disconnected_at when connected > last_disconnected_at.
        await markAllPeerLinksDisconnected(host.db, 30_000);
        const afterStop = await getPeerLink(host.db, peerName);
        expect(afterStop?.status).toBe("disconnected");
        expect(afterStop?.lastDisconnectedAt).toBe(30_000);

        // Subsequent call while already disconnected (30_000 > 20_500) must not overwrite 30_000 unless reconnected.
        await setPeerLinkStatus(host.db, peerName, "connecting", { now: 31_000 });
        await markAllPeerLinksDisconnected(host.db, 35_000);
        const afterConnectingStop = await getPeerLink(host.db, peerName);
        expect(afterConnectingStop?.lastDisconnectedAt).toBe(30_000);
      } finally {
        second.socket.terminate();
      }
    } finally {
      first.socket.terminate();
    }
  });

  it("updates activity on WS pong and does not emit default-on console.info lifecycle logs when NEXUS_PEER_LIFECYCLE_TRACE is unset", async () => {
    vi.stubEnv("NEXUS_PEER_LIFECYCLE_TRACE", undefined);
    const infoLogs: string[] = [];
    const infoSpy = vi.spyOn(console, "info").mockImplementation((...args: unknown[]) => {
      const line = String(args[0] ?? "");
      if (line.includes("[gateway:peer]") || line.includes("peer.connection.")) {
        infoLogs.push(line);
      }
    });
    const peerName = "peer-info-logs";
    const remoteUuid = "c315b98b-8ba2-4aba-952b-e824183758c8";
    const token = "fixture-info-log-secret-1234";
    const sockets: WebSocket[] = [];
    try {
      let fakeNow = 50_000;
      const host = await createNode("info-log-host", { now: () => fakeNow, pingIntervalMs: 250 });
      await insertPeerLink(host.db, {
        node: peerName, wireNodeName: peerName, remoteNodeId: remoteUuid,
        direction: "inbound", mode: "owner", token,
      });
      const openPeer = async () => {
        const socket = new WebSocket(resolvePeerWsUrl(host.url), {
          headers: {
            authorization: `Bearer ${token}`,
            "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION),
            "x-nexus-peer-node": peerName,
            "x-nexus-peer-node-id": remoteUuid,
          },
        });
        sockets.push(socket);
        await new Promise<void>((resolve, reject) => {
          socket.once("open", resolve);
          socket.once("error", reject);
        });
        let welcomed = false;
        socket.on("message", (raw) => {
          if (JSON.parse(raw.toString()).t === "peer.welcome") welcomed = true;
        });
        socket.send(JSON.stringify({
          t: "peer.hello", node: peerName, nodeId: remoteUuid,
          version: PEER_PROTOCOL_VERSION, linkProtocolVersion: LINK_PROTOCOL_VERSION,
          ownerName: "owner", capabilities: [],
        }));
        await waitFor(() => welcomed);
      };

      await openPeer();

      // WebSocket pong refreshes lastActivityAt so heartbeat does not time out prematurely.
      fakeNow += 600;
      const hostActive = (host.manager as unknown as {
        active: Map<string, { ws: WebSocket; lastActivityAt: number }>;
      }).active.get(peerName)!;
      hostActive.ws.emit("pong", Buffer.alloc(0));
      expect(hostActive.lastActivityAt).toBe(50_600);

      // Replace first connection -> still no default-on console.info lifecycle logs.
      fakeNow += 100;
      await openPeer();
      await waitFor(() =>
        (host.manager as unknown as { active: Map<string, unknown> }).active.get(peerName) !== hostActive,
      );

      // Advance past heartbeatIdleTimeoutMs (250 * 3 + 125 = 875ms) -> closes without default-on console.info logs.
      fakeNow += 2_000;
      await waitFor(() => !host.manager.isPeerConnected(peerName));
      expect(infoLogs).toEqual([]);
    } finally {
      for (const s of sockets) s.terminate();
      infoSpy.mockRestore();
      vi.unstubAllEnvs();
    }
  });

  it("preserves startedAt across telemetry/heartbeat updates for the same session_id and updates it on relaunch", async () => {
    const desk = await createNode("desk");
    const project = async (event: Parameters<typeof applyCanonicalProjection>[1]) => {
      await mirrorTestProjectionEvent(desk.db, event);
      await applyCanonicalProjection(desk.db, event);
    };
    await project({
      eventId: "id:hb:1",
      daemonEpoch: "boot-1",
      seq: 1,
      occurredAt: 900,
      kind: "identity.upserted",
      version: 1,
      payload: { agentId: "a_hb", name: "hb-agent", project: "default", defaultHarness: "claude" },
    });
    await project({
      eventId: "rt:hb:1",
      daemonEpoch: "boot-1",
      seq: 2,
      occurredAt: 1000,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "s_hb_1",
        sessionId: "s_hb_1",
        agentId: "a_hb",
        harness: "claude",
        transport: "pty",
        cwd: "/work",
        presence: "online",
        active: true,
        startedAt: 1000,
      },
    });

    const first = (await collectLocalAgentSnapshots(desk.db)).find((a) => a.agentId === "a_hb")!;
    expect(first.startedAt).toBe(1000);
    expect(first.lastHeartbeat).toBe(1000);

    // Heartbeat/telemetry tick advances runtime updated_at for the same session_id.
    await project({
      eventId: "pres:hb:1",
      daemonEpoch: "boot-1",
      seq: 3,
      occurredAt: 2000,
      kind: "presence.changed",
      version: 1,
      payload: { runtimeId: "s_hb_1", presence: "busy" },
    });
    const tick = (await collectLocalAgentSnapshots(desk.db)).find((a) => a.agentId === "a_hb")!;
    expect(tick.presence).toBe("busy");
    expect(tick.startedAt).toBe(1000);
    expect(tick.lastHeartbeat).toBe(2000);
    expect(tick.updatedAt).toBe(2000);

    // Relaunch with a new session_id updates startedAt cleanly.
    await project({
      eventId: "stop:hb:1",
      daemonEpoch: "boot-1",
      seq: 4,
      occurredAt: 2500,
      kind: "runtime.stopped",
      version: 1,
      payload: { runtimeId: "s_hb_1" },
    });
    await project({
      eventId: "rt:hb:2",
      daemonEpoch: "boot-1",
      seq: 5,
      occurredAt: 3000,
      kind: "runtime.upserted",
      version: 1,
      payload: {
        runtimeId: "s_hb_2",
        sessionId: "s_hb_2",
        agentId: "a_hb",
        harness: "claude",
        transport: "pty",
        cwd: "/work",
        presence: "online",
        active: true,
        startedAt: 3000,
      },
    });
    const relaunched = (await collectLocalAgentSnapshots(desk.db)).find((a) => a.agentId === "a_hb")!;
    expect(relaunched.sessionId).toBe("s_hb_2");
    expect(relaunched.startedAt).toBe(3000);
    expect(relaunched.lastHeartbeat).toBe(3000);

    // A legacy descriptor with no persisted start uses updatedAt, and roster export does one query.
    const coldDb = await createGatewayStore({ url: ":memory:" });
    await applyGatewayDurableTestSchema(coldDb);
    try {
      await seedTestIdentity(coldDb, {
        agentId: "a_cold", name: "cold-agent", owner: "owner", role: "agent", tier: "agent",
        metadataJson: JSON.stringify({ kind: "local.agent", defaultHarness: "codex" }),
        updatedAt: 900,
      });
      await seedTestRuntime(coldDb, {
        runtimeId: "s_cold_1", agentId: "a_cold", sessionId: "s_cold_1",
        harness: "codex", mode: "headless", backend: "native", cwd: "/work", status: "busy",
        startedAt: null, updatedAt: 2500,
      });
      await coldDb.execute("UPDATE core_shared_runtime_status_v1 SET started_at = NULL WHERE runtime_id = 's_cold_1'");
      const execute = vi.spyOn(coldDb, "execute");
      try {
        const coldSnap = (await collectLocalAgentSnapshots(coldDb)).find((a) => a.agentId === "a_cold")!;
        expect(coldSnap.startedAt).toBe(2500);
        expect(coldSnap.updatedAt).toBe(2500);
        expect(execute).toHaveBeenCalledTimes(1);
        expect(execute).toHaveBeenCalledWith(expect.stringContaining("LEFT JOIN core_shared_runtime_status_v1"));
      } finally {
        execute.mockRestore();
      }
    } finally {
      coldDb.close();
    }

    // replacePeerRemoteAgents preserves started_at for the same session_id and updates on new session_id.
    const { link } = await desk.manager.createInboundLink("box2", undefined, "owner");
    await setPeerLinkStatus(desk.db, "box2", "connected", {
      expectedGeneration: link.generation,
      resetRosterSync: true,
    });
    expect(
      await replacePeerRemoteAgents(
        desk.db,
        "box2",
        [
          {
            agentId: "a_box2_1",
            name: "claude",
            sessionId: "s_box2_1",
            runtimeId: "s_box2_1",
            harness: "claude",
            mode: "headed",
            presence: "online",
            active: true,
            startedAt: 1000,
            lastHeartbeat: 1000,
            updatedAt: 1000,
          },
        ],
        { expectedGeneration: link.generation, revision: 1 },
      ),
    ).toBe(true);
    expect(
      await replacePeerRemoteAgents(
        desk.db,
        "box2",
        [
          {
            agentId: "a_box2_1",
            name: "claude",
            sessionId: "s_box2_1",
            runtimeId: "s_box2_1",
            harness: "claude",
            mode: "headed",
            presence: "busy",
            active: true,
            startedAt: 2000,
            lastHeartbeat: 2000,
            updatedAt: 2000,
          },
        ],
        { expectedGeneration: link.generation, revision: 2 },
      ),
    ).toBe(true);
    const sameSession = (await listProjectedRemoteAgents(desk.db, { node: "box2" }))[0]!;
    expect(sameSession.startedAt).toBe(1000);
    expect(sameSession.updatedAt).toBe(2000);
    expect(sameSession.presence).toBe("busy");

    expect(
      await replacePeerRemoteAgents(
        desk.db,
        "box2",
        [
          {
            agentId: "a_box2_1",
            name: "claude",
            sessionId: "s_box2_2",
            runtimeId: "s_box2_2",
            harness: "claude",
            mode: "headed",
            presence: "online",
            active: true,
            startedAt: 3000,
            lastHeartbeat: 3000,
            updatedAt: 3000,
          },
        ],
        { expectedGeneration: link.generation, revision: 3 },
      ),
    ).toBe(true);
    const relaunchedRemote = (await listProjectedRemoteAgents(desk.db, { node: "box2" }))[0]!;
    expect(relaunchedRemote.sessionId).toBe("s_box2_2");
    expect(relaunchedRemote.startedAt).toBe(3000);
  });

  it("emits a sys.fleet.status resync event to connected WS clients when remote roster.snapshot triggers notifyRosterChanged", async () => {
    const desk = await createNode("desk", { changeBus: gatewayChangeBus });
    const box2 = await createNode("box2");
    await seedLocalAgent(box2.db, box2.bus, {
      agentId: "a_vertex",
      name: "vertex",
      sessionId: "s_vertex",
      harness: "claude",
    });

    class WsSocket extends EventEmitter {
      sent: string[] = [];
      send(value: string) {
        this.sent.push(String(value));
      }
      close() {
        this.emit("close");
      }
    }

    const wsSocket = new WsSocket();
    const control = handleWs(wsSocket, new Request("http://localhost/api/agui/ws"), {
      daemonFleetStatusEvents: { subscribe: () => () => {} },
    });
    try {
      wsSocket.emit("message", JSON.stringify({ t: "subscribe", topic: "sys.fleet.status", afterSeq: 5 }));
      await waitFor(() =>
        wsSocket.sent.some((raw) => (JSON.parse(raw) as { t?: string }).t === "subscribe.ack"),
      );

      const { token } = await desk.manager.createInboundLink("box2", undefined, "owner");
      await box2.manager.addOutboundLink("desk", desk.url, token, "owner");

      await waitFor(async () =>
        (await canonicalMembers(desk.db)).some((m) => m.name === "vertex@box2" && m.presence === "online"),
      );

      await waitFor(() =>
        wsSocket.sent
          .map((raw) => JSON.parse(raw) as { type?: string; event?: Record<string, unknown> })
          .some(
            (frame) =>
              frame.type === "developer.event" &&
              frame.event?.topic === "sys.fleet.status" &&
              frame.event?.lifecycle === "resync" &&
              (frame.event?.data as { reason?: string } | undefined)?.reason === "peer_roster",
          ),
      );
      const resyncEvents = wsSocket.sent
        .map((raw) => JSON.parse(raw) as { type?: string; event?: Record<string, unknown> })
        .filter((frame) => frame.type === "developer.event");
      expect(resyncEvents[0]).toMatchObject({
        type: "developer.event",
        event: {
          kind: "agent_lifecycle",
          topic: "sys.fleet.status",
          lifecycle: "resync",
          seq: 5,
          data: { reason: "peer_roster", source: "members" },
        },
      });
    } finally {
      control.close();
      await control.closed;
    }
  });

  it("retains durable local startedAt across complete projection_events pruning, cold Gateway reopen, and peer export without unbounded cache growth", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-r1-durable-start-"));
    const url = pathToFileURL(join(dir, "gateway.db")).toString();
    const peerDb = await createGatewayStore({ url: ":memory:" });
    await applyGatewayDurableTestSchema(peerDb);
    let db1: Client | undefined;
    let db2: Client | undefined;
    try {
      db1 = await createGatewayStore({ url });
      await applyGatewayDurableTestSchema(db1);
      const projectOn = async (targetDb: Client, event: Parameters<typeof applyCanonicalProjection>[1]) => {
        await mirrorTestProjectionEvent(targetDb, event);
        await applyCanonicalProjection(targetDb, event);
      };
      await projectOn(db1, {
        eventId: "id:pruned:1",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 900,
        kind: "identity.upserted",
        version: 1,
        payload: { agentId: "a_durable", name: "durable-agent", project: "default", defaultHarness: "codex" },
      });
      await projectOn(db1, {
        eventId: "rt:pruned:1",
        daemonEpoch: "boot-1",
        seq: 2,
        occurredAt: 1000,
        kind: "runtime.upserted",
        version: 1,
        payload: {
          runtimeId: "r_durable",
          sessionId: "s_durable_1",
          agentId: "a_durable",
          harness: "codex",
          transport: "acp",
          presence: "online",
          active: true,
          startedAt: 950,
        },
      });
      // Advance telemetry/heartbeat and unrelated cursor head past the runtime upsert.
      await projectOn(db1, {
        eventId: "pres:pruned:1",
        daemonEpoch: "boot-1",
        seq: 3,
        occurredAt: 2000,
        kind: "presence.changed",
        version: 1,
        payload: { runtimeId: "r_durable", presence: "busy" },
      });
      await projectOn(db1, {
        eventId: "msg:pruned:1",
        daemonEpoch: "boot-1",
        seq: 4,
        occurredAt: 2500,
        kind: "message.accepted",
        version: 1,
        payload: { messageId: "m_pruned_1", scope: "dm", body: "advance head", createdAt: 2500 },
      });

      db1.close();
      db1 = undefined;

      // Reopen a brand-new cold Client and export to a fresh peer row.
      db2 = await createGatewayStore({ url });
      await applyGatewayDurableTestSchema(db2);
      const snapshots = await collectLocalAgentSnapshots(db2);
      const local = snapshots.find((a) => a.agentId === "a_durable")!;
      expect(local.startedAt).toBe(950);
      expect(local.updatedAt).toBe(2000);
      expect(local.lastHeartbeat).toBe(2000);

      await insertPeerLink(peerDb, {
        node: "origin",
        direction: "inbound",
        mode: "owner",
        approvalState: "approved",
        token: "nxlink_origin_durable_start_123456",
      });
      await setPeerLinkStatus(peerDb, "origin", "connected", { expectedGeneration: 1, resetRosterSync: true });
      expect(
        await replacePeerRemoteAgents(peerDb, "origin", [local], { expectedGeneration: 1, revision: 1 }),
      ).toBe(true);
      const exported = (await listProjectedRemoteAgents(peerDb, { node: "origin" })).find((a) => a.agentId === "a_durable")!;
      expect(exported.startedAt).toBe(950);
      expect(exported.updatedAt).toBe(2000);

      // Deleted, disabled, and non-local agents are filtered cleanly and never retained in any start cache.
      for (const suffix of ["del", "dis", "human"]) {
        const agentId = `a_churn_${suffix}`;
        await projectOn(db2, {
          eventId: `id:churn:${suffix}`,
          daemonEpoch: "boot-1",
          seq: suffix === "del" ? 5 : suffix === "dis" ? 6 : 7,
          occurredAt: 3000,
          kind: "identity.upserted",
          version: 1,
          payload: {
            agentId,
            name: `churn-${suffix}`,
            project: "default",
            kind: suffix === "human" ? "local.human" : "local.agent",
            ...(suffix === "dis" ? { disabledAt: 3001 } : {}),
          },
        });
        await projectOn(db2, {
          eventId: `rt:churn:${suffix}`,
          daemonEpoch: "boot-1",
          seq: suffix === "del" ? 8 : suffix === "dis" ? 9 : 10,
          occurredAt: 3100,
          kind: "runtime.upserted",
          version: 1,
          payload: {
            runtimeId: `r_churn_${suffix}`,
            sessionId: `s_churn_${suffix}`,
            agentId,
            harness: "codex",
            presence: "online",
            active: true,
            startedAt: 3050,
          },
        });
      }
      await projectOn(db2, {
        eventId: "id:churn:del:removed",
        daemonEpoch: "boot-1",
        seq: 11,
        occurredAt: 3200,
        kind: "identity.removed",
        version: 1,
        payload: { agentId: "a_churn_del" },
      });

      const afterChurn = await collectLocalAgentSnapshots(db2);
      expect(afterChurn.map((a) => a.agentId)).toEqual(["a_durable"]);
      expect(
        (await db2.execute("SELECT agent_id FROM core_shared_runtime_status_v1 WHERE agent_id LIKE 'a_churn_%' ORDER BY agent_id")).rows.map(
          (row) => String(row.agent_id),
        ),
      ).toEqual(["a_churn_dis", "a_churn_human"]);
    } finally {
      db1?.close();
      db2?.close();
      peerDb.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("returns plain sentences for malformed, expired, revoked, used, and unknown invitations on both direct and relay auth paths", async () => {
    let clock = 1_700_000_000_000;
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    (host.manager as unknown as { now: () => number }).now = () => clock;
    (peer.manager as unknown as { now: () => number }).now = () => clock;

    await expect(peer.manager.previewInvite({ inviteCode: "nxinvite_not-valid" })).rejects.toMatchObject({
      code: "invite_malformed",
      status: 400,
      message: "This invitation code is incomplete or wrong. Copy the full code again.",
    });
    await expect(peer.manager.acceptInvite({ inviteCode: "nxinvite_not-valid" })).rejects.toMatchObject({
      code: "invite_malformed",
      status: 400,
      message: "This invitation code is incomplete or wrong. Copy the full code again.",
    });

    const expiring = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
      expiresInMs: 5_000,
    });
    const revoking = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
      expiresInMs: 60_000,
    });
    const used = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
      expiresInMs: 60_000,
    });

    await host.manager.revokeInvite(revoking.invite.inviteId);
    await host.db.execute({
      sql: "UPDATE gateway_peer_invites SET consumed_at = ? WHERE invite_id = ?",
      args: [clock, used.invite.inviteId],
    });

    clock += 10_000;

    // Host-side verifyInboundPeerAuth returns distinct HTTP statuses + plain wsReason strings.
    const verify = (token: string) =>
      (host.manager as unknown as {
        verifyInboundPeerAuth: (
          tok: string,
          node?: string,
          nodeId?: string,
          transport?: "direct" | "relay",
        ) => Promise<{ ok: boolean; httpStatus: number; wsReason: string }>;
      }).verifyInboundPeerAuth(token, "peer", peer.manager.localNodeId, "relay");

    const expiredAuth = await verify(expiring.token);
    expect(expiredAuth).toMatchObject({
      ok: false,
      httpStatus: 410,
      wsReason: "This invitation has expired. Ask the other computer for a new invitation.",
    });

    const usedAuth = await verify(used.token);
    expect(usedAuth).toMatchObject({
      ok: false,
      httpStatus: 409,
      wsReason: "This invitation has already been used. Ask the other computer for a new invitation.",
    });

    const revokedAuth = await verify(revoking.token);
    expect(revokedAuth).toMatchObject({
      ok: false,
      httpStatus: 403,
      wsReason: "This invitation was revoked or refused. Ask the other computer for a new invitation.",
    });

    const unknownAuth = await verify("unknown-token-0123456789abcdef");
    expect(unknownAuth).toMatchObject({
      ok: false,
      httpStatus: 401,
      wsReason: "This invitation code is not valid for this computer.",
    });

    // Accept-side rejects expired invite locally before dialing.
    await expect(peer.manager.acceptInvite({ inviteCode: expiring.inviteCode })).rejects.toMatchObject({
      code: "invite_expired",
      status: 410,
      message: "This invitation has expired. Ask the other computer for a new invitation.",
    });

    // End-to-end direct WebSocket acceptance of a revoked invite displays the plain sentence
    // and stops retrying (never replaced by "Unexpected server response: 403").
    await peer.manager.acceptInvite({ inviteCode: revoking.inviteCode });
    await waitFor(async () => {
      const link = await getPeerLink(peer.db, "host");
      return (
        link?.status === "error" &&
        link?.lastError === "This invitation was revoked or refused. Ask the other computer for a new invitation."
      );
    });

    // Untagged HTTP 409 preserves the exact HTTP status after ws.close() and still reconnects.
    let conflictAttempts = 0;
    const conflictServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    conflictServer.on("upgrade", (_req, socket) => {
      conflictAttempts += 1;
      socket.write("HTTP/1.1 409 Conflict\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      socket.end();
    });
    await new Promise<void>((resolve, reject) => {
      conflictServer.once("error", reject);
      conflictServer.listen(0, "127.0.0.1", () => {
        conflictServer.removeListener("error", reject);
        resolve();
      });
    });
    try {
      const addr = conflictServer.address() as AddressInfo;
      const conflictUrl = `http://127.0.0.1:${addr.port}`;
      const conflictPeer = await createNode("conflict-peer", { allowTalkMode: true });
      await conflictPeer.manager.addOutboundLink(
        "conflict-host",
        conflictUrl,
        "untagged-conflict-token-0123456789",
        "talk",
      );
      await waitFor(async () => {
        const link = await getPeerLink(conflictPeer.db, "conflict-host");
        return conflictAttempts >= 2 && link?.lastError === "Unexpected server response: 409";
      });
      const finalLink = await getPeerLink(conflictPeer.db, "conflict-host");
      expect(finalLink?.lastError).toBe("Unexpected server response: 409");
      expect(conflictAttempts).toBeGreaterThanOrEqual(2);
    } finally {
      await new Promise<void>((resolve) => conflictServer.close(() => resolve()));
    }
  });

  it("removes a live peer mutually, records tombstones and audit rows, blocks stale pre-removal invites regardless of peer clock skew, and allows fresh re-linking", async () => {
    let hostClock = 1_700_000_000_000;
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    const hostMgr = host.manager as unknown as { now: () => number };
    const peerMgr = peer.manager as unknown as { now: () => number };
    hostMgr.now = () => hostClock;
    // Skew the peer clock far ahead to prove host-side invite checks never mix clocks.
    peerMgr.now = () => hostClock + 60 * 60 * 1000;

    await seedLocalAgent(host.db, host.bus, {
      agentId: "a_host_bot",
      name: "host-bot",
      sessionId: "s_host_bot",
      harness: "claude",
    });
    await seedLocalAgent(peer.db, peer.bus, {
      agentId: "a_peer_bot",
      name: "peer-bot",
      sessionId: "s_peer_bot",
      harness: "claude",
    });

    const initialInvite = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
    });
    expect(initialInvite.inviteCode).toBeTruthy();

    // Create an extra wildcard invite BEFORE removal to verify it cannot bypass removal later.
    hostClock += 1_000;
    const staleWildcardInvite = await host.manager.createInvite({
      node: "*",
      mode: "talk",
      publicUrl: host.url,
      expiresInMs: 7_200_000,
    });
    expect(staleWildcardInvite.inviteCode).toBeTruthy();

    hostClock += 1_000;
    await peer.manager.acceptInvite({ inviteCode: initialInvite.inviteCode });
    await waitFor(() => host.manager.isPeerConnected("peer") && peer.manager.isPeerConnected("host"));
    await waitFor(async () =>
      (await canonicalMembers(peer.db)).some((m) => m.name === "host-bot@host"),
    );

    const oldHostLink = await getPeerLink(host.db, "peer");
    expect(oldHostLink?.linkId).toBeTruthy();

    hostClock += 1_000;
    const removeRes = await handle(
      {
        method: "DELETE",
        path: "/api/v1/links/peer",
        query: {},
        headers: {},
        caller: adminCaller,
      },
      { db: async () => { throw new Error("unused"); }, canonicalDb: () => host.db, peerLinks: () => host.manager },
    );
    expect(removeRes.status).toBe(200);
    expect(removeRes.body).toMatchObject({
      ok: true,
      node: "peer",
      linkId: oldHostLink!.linkId,
      remoteNodeId: peer.manager.localNodeId,
      notified: true,
      tombstoned: true,
    });

    // Both sides drop the link and projected remote agents immediately.
    await waitFor(async () => {
      const hostLink = await getPeerLink(host.db, "peer");
      const peerLink = await getPeerLink(peer.db, "host");
      return !hostLink && !peerLink;
    });
    expect(await listProjectedRemoteAgents(peer.db, { node: "host" })).toEqual([]);
    expect(await listProjectedRemoteAgents(host.db, { node: "peer" })).toEqual([]);

    // Durable tombstone + audit row recorded on host using host's own clock.
    const hostTombstone = await getLatestRemovedPeerByRemoteNodeId(host.db, peer.manager.localNodeId);
    expect(hostTombstone).toMatchObject({
      linkId: oldHostLink!.linkId,
      nodeLabel: "peer",
      remoteNodeId: peer.manager.localNodeId,
      removedBy: `local_admin:${adminCaller.name}`,
      removedAt: hostClock,
    });

    // Stale wildcard invite created BEFORE removal is rejected with peer_removed (403).
    hostClock += 1_000;
    const staleAttempt = await peer.manager.acceptInvite({
      inviteCode: staleWildcardInvite.inviteCode,
    });
    expect(staleAttempt.link.node).toBe("host");
    await waitFor(async () => !(await getPeerLink(peer.db, "host")));

    // A brand-new invite created AFTER removal cleanly re-links the same peer node.
    hostClock += 1_000;
    const freshInvite = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
    });
    await peer.manager.acceptInvite({ inviteCode: freshInvite.inviteCode });
    await waitFor(() => host.manager.isPeerConnected("peer") && peer.manager.isPeerConnected("host"));

    // Old link tombstone stays permanently recorded even after fresh re-link.
    const stillTombstoned = await host.db.execute({
      sql: "SELECT link_id FROM gateway_peer_removed_links WHERE link_id = ?",
      args: [oldHostLink!.linkId],
    });
    expect(stillTombstoned.rows).toHaveLength(1);
  });

  it("drops an offline-removed peer on its next direct reconnect attempt with 403 and x-nexus-peer-removed", async () => {
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    const invite = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
    });
    await peer.manager.acceptInvite({ inviteCode: invite.inviteCode });
    await waitFor(() => host.manager.isPeerConnected("peer") && peer.manager.isPeerConnected("host"));

    // Simulate offline host-side removal without sending peer.removed first.
    const removed = await host.manager.removeLinkDetailed("peer", {
      actorKind: "local_admin",
      actorId: "operator",
      notifyPeer: false,
    });
    expect(removed.removed).toBe(true);
    expect(removed.tombstoned).toBe(true);
    expect(removed.notified).toBe(false);

    // Wait for peer to observe the close (4410) and drop its local link automatically.
    await waitFor(async () => !(await getPeerLink(peer.db, "host")));
  });

  it("keeps the live connection and tracking intact when durable removal fails", async () => {
    const host = await createNode("host", {
      allowTalkMode: true,
      remoteRemovalRetryInitialMs: 40,
      remoteRemovalRetryMaxMs: 80,
    });
    const peer = await createNode("peer", { allowTalkMode: true });
    const invite = await host.manager.createInvite({
      node: "peer",
      mode: "talk",
      publicUrl: host.url,
    });
    await peer.manager.acceptInvite({ inviteCode: invite.inviteCode });
    await waitFor(() => host.manager.isPeerConnected("peer") && peer.manager.isPeerConnected("host"));

    await host.db.execute(`
      CREATE TRIGGER fail_removed_links_insert
      BEFORE INSERT ON gateway_peer_removed_links
      BEGIN
        SELECT RAISE(ABORT, 'simulated tombstone write failure');
      END
    `);

    // 1. Local removal failure leaves host socket open and link intact.
    await expect(host.manager.removeLinkDetailed("peer")).rejects.toThrow();
    expect(host.manager.isPeerConnected("peer")).toBe(true);
    expect(await getPeerLink(host.db, "peer")).toBeTruthy();

    // 2. Inbound remote removal (dialing peer removes host and never dials again) while host
    //    tombstone writes fail through peer.removed + 4410 close: host catches the rejection,
    //    preserves the link, and retries persistence locally without another dial after recovery.
    const unhandled: unknown[] = [];
    const onUnhandled = (err: unknown) => {
      unhandled.push(err);
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      const removedByPeer = await peer.manager.removeLinkDetailed("host");
      expect(removedByPeer.removed).toBe(true);
      expect(removedByPeer.tombstoned).toBe(true);
      expect(await getPeerLink(peer.db, "host")).toBeUndefined();

      await waitFor(async () => {
        const hostLink = await getPeerLink(host.db, "peer");
        return hostLink?.lastError === "peer removal could not be saved locally; retrying";
      });
      expect(unhandled).toHaveLength(0);
      expect(await getPeerLink(host.db, "peer")).toBeTruthy();

      await host.db.execute("DROP TRIGGER fail_removed_links_insert");
      await waitFor(async () => !(await getPeerLink(host.db, "peer")), 6_000);
      const hostTombstones = await host.db.execute("SELECT link_id FROM gateway_peer_removed_links");
      expect(hostTombstones.rows).toHaveLength(1);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("keeps a pinned link alive after remote hostname change while still rejecting mismatched nodeId and unpinned name changes", async () => {
    const host = await createNode("host", { allowTalkMode: true });
    const peer = await createNode("peer", { allowTalkMode: true });
    const peerNodeId = peer.manager.localNodeId;

    const invite = await host.manager.createInvite({
      mode: "talk",
      publicUrl: host.url,
    });
    await peer.manager.acceptInvite({ inviteCode: invite.inviteCode });
    await waitFor(() => host.manager.isPeerConnected("peer") && peer.manager.isPeerConnected("host"));

    const initialLink = await getPeerLink(host.db, "peer");
    expect(initialLink?.remoteNodeId).toBe(peerNodeId);
    expect(initialLink?.wireNodeName).toBe("peer");

    // Simulate peer machine rename keeping nodeId, signing key, and link token unchanged.
    const peerSecretRes = await peer.db.execute({
      sql: "SELECT token_secret FROM gateway_peer_links WHERE node_name = ?",
      args: ["host"],
    });
    const linkToken = String(peerSecretRes.rows[0]?.token_secret ?? "");
    expect(linkToken.length).toBeGreaterThan(0);

    const openRawHandshake = async (
      claimedNode: string,
      claimedNodeId: string,
      headerNodeId = claimedNodeId,
      headerNode = claimedNode,
    ) =>
      await new Promise<{ code?: number; reason?: string; welcomed: boolean }>((resolve) => {
        const ws = new WebSocket(resolvePeerWsUrl(host.url), {
          headers: {
            authorization: `Bearer ${linkToken}`,
            "x-nexus-link-protocol": String(LINK_PROTOCOL_VERSION),
            "x-nexus-peer-node": headerNode,
            "x-nexus-peer-node-id": headerNodeId,
          },
        });
        let settled = false;
        const done = (result: { code?: number; reason?: string; welcomed: boolean }) => {
          if (settled) return;
          settled = true;
          try { ws.close(); } catch { /* ignore */ }
          resolve(result);
        };
        ws.on("open", () => {
          ws.send(JSON.stringify({
            t: "peer.hello",
            version: PEER_PROTOCOL_VERSION,
            linkProtocolVersion: LINK_PROTOCOL_VERSION,
            node: claimedNode,
            nodeId: claimedNodeId,
            capabilities: ["roster"],
          }));
        });
        ws.on("message", (raw) => {
          const msg = JSON.parse(String(raw)) as { t?: string };
          if (msg.t === "peer.welcome") {
            ws.send(JSON.stringify({
              t: "roster.snapshot",
              node: claimedNode,
              revision: 2,
              agents: [],
            }));
            done({ welcomed: true });
          }
        });
        ws.on("close", (code, reasonBuf) => {
          done({ code, reason: reasonBuf.toString("utf8"), welcomed: false });
        });
        ws.on("error", (err) => {
          done({ reason: err.message, welcomed: false });
        });
      });

    // 1. Renamed peer with matching pinned nodeId + valid link token stays connected and updates wireNodeName.
    const renamed = await openRawHandshake("peer-renamed", peerNodeId);
    expect(renamed.welcomed).toBe(true);
    await waitFor(async () => (await getPeerLink(host.db, "peer"))?.wireNodeName === "peer-renamed");
    expect((await getPeerLink(host.db, "peer"))?.node).toBe("peer");
    expect((await getPeerLink(host.db, "peer"))?.remoteNodeId).toBe(peerNodeId);

    // 2. Mismatched nodeId on the pinned link is still refused (both at upgrade and in peer.hello).
    const wrongHeaderNodeId = await openRawHandshake("peer-spoofed", "00000000-0000-4000-8000-00000000dead");
    expect(wrongHeaderNodeId.welcomed).toBe(false);
    expect((await getPeerLink(host.db, "peer"))?.wireNodeName).toBe("peer-renamed");

    const wrongFrameNodeId = await openRawHandshake(
      "peer-spoofed",
      "00000000-0000-4000-8000-00000000dead",
      peerNodeId,
    );
    expect(wrongFrameNodeId.welcomed).toBe(false);
    expect(wrongFrameNodeId.code).toBe(4403);
    expect((await getPeerLink(host.db, "peer"))?.wireNodeName).toBe("peer-renamed");

    // 3. Unpinned link still rejects a mismatched wire node name before pinning remoteNodeId
    //    (both at upgrade and in peer.hello).
    await host.db.execute({
      sql: "UPDATE gateway_peer_links SET remote_node_id = NULL, wire_node_name = 'peer-orig' WHERE node_name = ?",
      args: ["peer"],
    });
    const unpinnedHeaderMismatch = await openRawHandshake("peer-unpinned-rename", peerNodeId);
    expect(unpinnedHeaderMismatch.welcomed).toBe(false);
    expect((await getPeerLink(host.db, "peer"))?.remoteNodeId).toBeUndefined();

    const unpinnedFrameMismatch = await openRawHandshake(
      "peer-unpinned-rename",
      peerNodeId,
      peerNodeId,
      "peer-orig",
    );
    expect(unpinnedFrameMismatch.welcomed).toBe(false);
    expect(unpinnedFrameMismatch.code).toBe(1008);
    expect((await getPeerLink(host.db, "peer"))?.remoteNodeId).toBeUndefined();
  });
});

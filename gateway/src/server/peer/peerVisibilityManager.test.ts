// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client, InArgs, InStatement } from "@libsql/client";
import WebSocket from "ws";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../daemon/ipc", async importOriginal => ({
  ...await importOriginal<typeof import("../daemon/ipc")>(), callDaemonQuery: vi.fn(),
}));
import { callDaemonQuery } from "../daemon/ipc";
import type { CommandIntentSender } from "../api/http";
import { COMMAND_KINDS } from "../command/ingress";
import { GatewayChangeBus } from "../store/changeBus";
import { createGatewayStore } from "../store/client";
import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";
import { PeerLinkManager } from "./manager";
import { PeerBusBridge, PEER_BUS_RPC_METHODS } from "./busBridge";
import { getPeerLink, listPeerInvites, listProjectedRemoteAgents } from "./store";
import {
  PEER_WS_PATH, LINK_PROTOCOL_CLOSE_REASON, LINK_PROTOCOL_VERSION,
  encodePeerInviteCode, resolvePeerWsUrl,
} from "./protocol";

interface Node {
  name: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  server: Server;
  url: string;
  queued: Array<{ kind: string; params: unknown }>;
  restart(): Promise<void>;
  close(): Promise<void>;
}
const nodes: Node[] = [];
const sockets: WebSocket[] = [];
const groups = new Map<string, string[]>();
const failedGroups = new Set<string>();

beforeEach(() => {
  groups.clear(); failedGroups.clear(); vi.clearAllMocks();
  vi.mocked(callDaemonQuery).mockImplementation(async <T>(method: string, raw: unknown): Promise<T> => {
    if (method !== "local.peerVisibility.resolveGroup") throw new Error("unexpected non-group IPC query");
    const name = (raw as { group: string }).group;
    if (failedGroups.has(name)) throw new Error("fixture group backend unavailable");
    return { exists: groups.has(name), agentIds: groups.get(name) ?? [] } as T;
  });
});

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.terminate();
  while (nodes.length) await nodes.pop()!.close();
});

async function node(name: string): Promise<Node> {
  const directory = await mkdtemp(join(tmpdir(), "nexus-t1005-manager-"));
  const db = await createGatewayStore({ url: pathToFileURL(join(directory, "gateway.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const queued: Node["queued"] = [];
  const commands: CommandIntentSender = {
    async submit<T>(kind: string, params: unknown): Promise<T> {
      if (kind !== COMMAND_KINDS.messagePostSend) throw new Error("unexpected command in visibility fixture");
      queued.push({ kind, params });
      return { messageId: `local-message-${queued.length}`, fanout: 1 } as T;
    },
  };
  const makeManager = () => new PeerLinkManager({ db: () => db, localNodeName: name,
    machineIdReader: () => `test-machine-${directory}`, localOwnerName: () => "operator",
    allowTalkMode: true, nexusHome: directory, changeBus: bus,
    reconnectInitialMs: 50, reconnectMaxMs: 120, rosterDebounceMs: 10, pingIntervalMs: 5000 });
  const server = createServer((_req, res) => { res.statusCode = 404; res.end(); });
  const harness: Node = {
    name, db, bus, manager: makeManager(), bridge: undefined as unknown as PeerBusBridge, server, url: "", queued,
    async restart() {
      await harness.manager.stop();
      harness.manager = makeManager();
      harness.bridge = new PeerBusBridge({ manager: harness.manager, db: () => db, commands, changeBus: bus, localOperatorName: () => "operator" });
      harness.bridge.register();
      await harness.manager.start();
    },
    async close() {
      await harness.manager.stop();
      await new Promise<void>(resolve => server.close(() => resolve()));
      db.close();
      await collectClosedSqliteHandles();
      await rm(directory, { recursive: true, force: true });
    },
  };
  harness.bridge = new PeerBusBridge({ manager: harness.manager, db: () => db, commands, changeBus: bus, localOperatorName: () => "operator" });
  harness.bridge.register();
  server.on("upgrade", (req, socket, head) => {
    if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) void harness.manager.handleUpgrade(req, socket, head);
    else socket.destroy();
  });
  await harness.manager.start();
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  harness.url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  nodes.push(harness);
  return harness;
}

async function seed(h: Node, id: string, name: string) {
  await h.db.execute({ sql: `INSERT INTO identities(agent_id,name,tier,metadata_json,updated_at) VALUES(?,?,'agent',?,1)`,
    args: [id, name, JSON.stringify({ kind: "local.agent", project: "default", defaultHarness: "other" })] });
  h.bus.publish("fleet-roster");
}
async function waitFor(predicate: () => boolean | Promise<boolean>) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error("timed out waiting for peer visibility fixture");
}
async function roster(h: Node, remote: string) {
  return (await listProjectedRemoteAgents(h.db, { node: remote })).map(agent => agent.agentId).sort();
}
async function linked(host: Node, guest: Node, visibility?: string) {
  const invitation = await host.manager.createInvite({ node: guest.name, mode: "talk", publicUrl: host.url, visibility });
  expect(invitation.inviteCode).toBeTruthy();
  await guest.manager.acceptInvite({ inviteCode: invitation.inviteCode! });
  await waitFor(() => host.manager.isPeerConnected(guest.name) && guest.manager.isPeerConnected(host.name));
  return invitation;
}
function dm(guest: Node, host: Node, id: string, target: { to?: string; toAgentId?: string }) {
  return guest.manager.callRpc(host.name, PEER_BUS_RPC_METHODS.dmSend, {
    deliveryId: id, originNode: guest.name, via: [guest.name], from: "sender", fromKind: "agent",
    fromAgentId: "guest-sender", targetKind: "agent", body: "fixture peer DM", ...target,
  }, 2000);
}

describe("Manager visibility and real peer admission", () => {
  it("does not publish a broader roster when a held visibility lookup races a link rename", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible"); await seed(host, "agent-hidden", "hidden");
    await linked(host, guest, "visible");
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-visible"]));
    const sent = vi.spyOn(host.manager as unknown as {
      sendFrame(socket: unknown, frame: { t: string; agents?: Array<{ agentId: string }> }): void;
    }, "sendFrame");
    const execute = host.db.execute.bind(host.db);
    let enter!: () => void, release!: () => void;
    const entered = new Promise<void>(resolve => { enter = resolve; });
    const gate = new Promise<void>(resolve => { release = resolve; });
    let held = false;
    const lookup = vi.spyOn(host.db, "execute").mockImplementation(async (statement: InStatement, args?: InArgs) => {
      const sql = typeof statement === "string" ? statement : statement.sql;
      if (!held && sql.startsWith("SELECT visibility_json")) { held = true; enter(); await gate; }
      return typeof statement === "string" ? execute(statement, args) : execute(statement);
    });
    const syncing = host.manager.syncLocalRosterNow(true);
    try {
      await entered;
      await host.manager.renameLink("guest", "renamed-guest");
    } finally { release(); }
    await syncing;
    lookup.mockRestore();
    await host.manager.syncLocalRosterNow(true);
    for (const [, frame] of sent.mock.calls) {
      if (frame.t === "roster.snapshot") expect(frame.agents?.map(agent => agent.agentId)).not.toContain("agent-hidden");
    }
    expect(await roster(guest, "host")).not.toContain("agent-hidden");
  });

  it("filters the first accepted-invite roster immediately, keeps the reverse default all, and applies later toggles", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible"); await seed(host, "agent-hidden", "hidden");
    await seed(guest, "guest-sender", "sender");
    const invitation = await linked(host, guest, "visible");
    expect(invitation.invite.visibility).toEqual({ mode: "selected", agentIds: ["agent-visible"], groups: [] });
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-visible"]));
    expect(await roster(guest, "host")).not.toContain("agent-hidden");
    await waitFor(async () => (await roster(host, "guest")).includes("guest-sender"));
    expect(await host.manager.isAgentVisibleToPeer("guest", "agent-visible")).toBe(true);
    expect(await host.manager.isAgentVisibleToPeer("guest", "agent-hidden")).toBe(false);
    await host.manager.setVisibility("guest", "none");
    await waitFor(async () => (await roster(guest, "host")).length === 0);
    await host.manager.setVisibility("guest", "all");
    await waitFor(async () => (await roster(guest, "host")).length === 2);
    await host.manager.setVisibility("guest", "agent-hidden");
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-hidden"]));
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({ mode: "selected", agentIds: ["agent-hidden"], groups: [] });
  });

  it("keeps a none invite private and refuses hidden exact-ID/name DMs without enqueue while visible DMs deliver", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible"); await seed(host, "agent-hidden", "hidden");
    await seed(guest, "guest-sender", "sender");
    await linked(host, guest, "none");
    await waitFor(async () => (await getPeerLink(guest.db, "host"))?.rosterSynced === true);
    expect(await roster(guest, "host")).toEqual([]);
    for (const [index, target] of [{ toAgentId: "agent-hidden" }, { to: "hidden" }].entries()) {
      await expect(dm(guest, host, `hidden-${index}`, target)).rejects.toMatchObject({ code: "dm_target_not_found", status: 404, message: "recipient not found" });
    }
    expect(host.queued).toEqual([]);
    expect((await host.db.execute("SELECT COUNT(*) AS n FROM bus_messages")).rows[0]?.n).toBe(0);
    await host.manager.setVisibility("guest", "visible");
    await expect(dm(guest, host, "visible-id", { toAgentId: "agent-visible" })).resolves.toMatchObject({ ok: true, messageId: "local-message-1" });
    await expect(dm(guest, host, "visible-name", { to: "visible" })).resolves.toMatchObject({ ok: true });
    expect(host.queued).toHaveLength(2);
    expect(host.queued[0]?.params).toMatchObject({ to: { verb: "dm", agentId: "agent-visible", name: "visible" } });
    await host.manager.setVisibility("guest", "none");
    await expect(dm(guest, host, "visible-now-hidden", { toAgentId: "agent-visible" })).rejects.toMatchObject({ status: 404 });
    expect(host.queued).toHaveLength(2);
  });

  it("uses existing Core groups dynamically and hides failed group members while retaining explicit local IDs", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible"); await seed(host, "agent-hidden", "hidden");
    groups.set("old-team", ["agent-visible", "not-local"]);
    await linked(host, guest, "old-team");
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-visible"]));
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({ mode: "selected", agentIds: [], groups: ["old-team"] });
    groups.set("old-team", ["agent-hidden"]);
    await host.manager.syncLocalRosterNow(true);
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-hidden"]));
    await host.manager.setVisibility("guest", "visible,old-team");
    failedGroups.add("old-team");
    await host.manager.syncLocalRosterNow(true);
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-visible"]));
    await expect(dm(guest, host, "group-hidden", { toAgentId: "agent-hidden" })).rejects.toMatchObject({ status: 404 });
    expect(host.queued).toEqual([]);
    expect(vi.mocked(callDaemonQuery).mock.calls.every(call => call[0] === "local.peerVisibility.resolveGroup")).toBe(true);
  });

  it("closes a missing-floor direct WebSocket with 4403 before invite consumption and rejects legacy invite payloads before link creation", async () => {
    const host = await node("host"); const guest = await node("guest");
    const invitation = await host.manager.createInvite({ node: "guest", mode: "talk", publicUrl: host.url });
    const socket = new WebSocket(resolvePeerWsUrl(host.url), { headers: {
      authorization: "Bearer " + invitation.token, "x-nexus-peer-node": "guest",
    } });
    sockets.push(socket);
    const closed = await new Promise<{ code: number; reason: string }>((resolve, reject) => {
      const timer = setTimeout(() => { socket.terminate(); reject(new Error("legacy floor close timed out")); }, 2000);
      socket.once("close", (code, reason) => { clearTimeout(timer); resolve({ code, reason: reason.toString("utf8") }); });
      socket.once("unexpected-response", (_req, res) => { clearTimeout(timer); res.resume(); reject(new Error("legacy peer did not receive a WebSocket upgrade explanation")); });
      socket.on("error", () => undefined);
    });
    expect(closed).toEqual({ code: 4403, reason: LINK_PROTOCOL_CLOSE_REASON });
    expect((await listPeerInvites(host.db))[0]?.consumedAt).toBeUndefined();
    expect(await getPeerLink(host.db, "guest")).toBeUndefined();
    const old = encodePeerInviteCode({ v: 1, node: "host", url: host.url, token: invitation.token, mode: "talk" });
    await expect(guest.manager.acceptInvite({ inviteCode: old })).rejects.toMatchObject({ code: "link_protocol_upgrade_required", status: 426 });
    expect(await getPeerLink(guest.db, "host")).toBeUndefined();
    expect((await listPeerInvites(host.db))[0]?.consumedAt).toBeUndefined();
    await guest.manager.acceptInvite({ inviteCode: invitation.inviteCode! });
    await waitFor(() => host.manager.isPeerConnected("guest") && guest.manager.isPeerConnected("host"));
    expect((await getPeerLink(host.db, "guest"))?.protocolVersion).toBe(LINK_PROTOCOL_VERSION);
  });

  it("accepts a future floor in v1 hello/direct headers and preserves current negotiated links and visibility through restart", async () => {
    const host = await node("host"); const guest = await node("guest");
    const future = await host.manager.createInvite({ node: "future", mode: "talk", publicUrl: host.url });
    const socket = new WebSocket(resolvePeerWsUrl(host.url), { headers: {
      authorization: "Bearer " + future.token, "x-nexus-peer-node": "future", "x-nexus-link-protocol": "7",
      "x-nexus-peer-node-id": "ffffffff-ffff-4fff-8fff-ffffffffffff",
    } });
    sockets.push(socket);
    const welcomed = await new Promise<Record<string, unknown>>((resolve, reject) => {
      const timer = setTimeout(() => { socket.terminate(); reject(new Error("future floor welcome timed out")); }, 2000);
      socket.once("open", () => socket.send(JSON.stringify({ t: "peer.hello", version: 1, linkProtocolVersion: 7,
        node: "future", nodeId: "ffffffff-ffff-4fff-8fff-ffffffffffff", capabilities: [] })));
      socket.on("message", bytes => { const frame = JSON.parse(bytes.toString()) as Record<string, unknown>;
        if (frame.t === "peer.welcome") { clearTimeout(timer); resolve(frame); } });
      socket.on("error", () => undefined);
    });
    expect(welcomed).toMatchObject({ t: "peer.welcome", version: 1, linkProtocolVersion: LINK_PROTOCOL_VERSION });
    socket.close();
    await seed(host, "opaque-local-id", "visible");
    await linked(host, guest, "visible");
    await waitFor(async () => (await roster(guest, "host")).includes("opaque-local-id"));
    await guest.manager.stop();
    await host.restart();
    await guest.restart();
    await waitFor(() => host.manager.isPeerConnected("guest") && guest.manager.isPeerConnected("host"));
    await waitFor(async () => (await roster(guest, "host")).includes("opaque-local-id"));
    expect((await getPeerLink(host.db, "guest"))?.protocolVersion).toBe(LINK_PROTOCOL_VERSION);
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({ mode: "selected", agentIds: ["opaque-local-id"], groups: [] });
    expect((await getPeerLink(guest.db, "host"))?.protocolVersion).toBe(LINK_PROTOCOL_VERSION);
  });
});

describe("fail-closed publication ownership and recipient indistinguishability", () => {
  it.each([
    ["normal", "normal"], ["initial", "normal"], ["normal", "initial"],
  ] as const)("discards an older held %s publication after a newer %s publishes current empty group membership", async (older, newer) => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible");
    groups.set("held-team", ["agent-visible"]);
    await linked(host, guest, "held-team");
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-visible"]));
    // Let initial handshake-triggered debounces finish before arranging the exact interleaving.
    await new Promise(resolve => setTimeout(resolve, 60));
    const internal = host.manager as unknown as {
      active: Map<string, unknown>;
      pushLocalRosterTo(connection: unknown): Promise<void>;
      sendFrame(socket: unknown, frame: { t: string; revision?: number; agents?: Array<{ agentId: string }> }): void;
    };
    const connection = internal.active.get("guest");
    expect(connection).toBeDefined();
    const sent = vi.spyOn(internal, "sendFrame");
    const originalQuery = vi.mocked(callDaemonQuery).getMockImplementation()!;
    let enter!: () => void, release!: () => void;
    const entered = new Promise<void>(resolve => { enter = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    let capture = true;
    vi.mocked(callDaemonQuery).mockImplementation(async <T>(...args: Parameters<typeof callDaemonQuery>): Promise<T> => {
      const captured = await originalQuery(...args);
      if (capture && (args[1] as { group?: string }).group === "held-team") {
        capture = false;
        enter();
        await held;
      }
      return captured as T;
    });
    const publish = (kind: "normal" | "initial") => kind === "normal"
      ? host.manager.syncLocalRosterNow(true) : internal.pushLocalRosterTo(connection);
    const old = publish(older);
    try {
      await entered;
      groups.set("held-team", []);
      await publish(newer);
      await waitFor(async () => (await roster(guest, "host")).length === 0);
      const cutover = sent.mock.calls.length;
      const currentRevision = Math.max(...sent.mock.calls.filter(([, frame]) => frame.t === "roster.snapshot").map(([, frame]) => frame.revision ?? 0));
      release();
      await old;
      // Assert the actual send edge as well as the eventually projected real remote roster:
      // a stale task must neither send a higher revision nor briefly restore hidden agents.
      for (const [, frame] of sent.mock.calls.slice(cutover)) if (frame.t === "roster.snapshot") {
        expect(frame.agents).toEqual([]);
        expect(frame.revision).toBeLessThanOrEqual(currentRevision);
      }
      expect(await roster(guest, "host")).toEqual([]);
    } finally {
      release();
      await old;
      vi.mocked(callDaemonQuery).mockImplementation(originalQuery);
      sent.mockRestore();
    }
  });

  it("returns identical raw RPC error frames for hidden and absent names/IDs with zero enqueue or dedupe effects", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-visible", "visible"); await seed(host, "agent-hidden", "hidden");
    await seed(guest, "guest-sender", "sender");
    await linked(host, guest, "visible");
    const internal = guest.manager as unknown as {
      active: Map<string, { ws: {
        on(event: "message", listener: (data: unknown) => void): void;
        removeListener(event: "message", listener: (data: unknown) => void): void;
      } }>;
    };
    const socket = internal.active.get("host")!.ws;
    const received: Array<Record<string, unknown>> = [];
    const listener = (data: unknown) => {
      const frame = JSON.parse(Buffer.isBuffer(data) ? data.toString("utf8") : String(data)) as Record<string, unknown>;
      if (frame.t === "rpc.response" && frame.ok === false) received.push(frame);
    };
    socket.on("message", listener);
    try {
      const targets = [
        { toAgentId: "agent-hidden" }, { toAgentId: "absent-id" }, { to: "hidden" }, { to: "absent-name" },
      ];
      for (const [index, target] of targets.entries()) {
        await expect(dm(guest, host, `indistinguishable-${index}`, target)).rejects.toMatchObject({
          code: "dm_target_not_found", status: 404, message: "recipient not found",
        });
      }
      expect(received).toHaveLength(4);
      const canonical = { t: "rpc.response", id: "<rpc-id>", ok: false,
        error: { code: "dm_target_not_found", status: 404, message: "recipient not found" } };
      for (const frame of received) {
        expect(Object.keys(frame).sort()).toEqual(["error", "id", "ok", "t"]);
        expect(typeof frame.id).toBe("string");
        expect({ ...frame, id: "<rpc-id>" }).toEqual(canonical);
      }
      expect(host.queued).toEqual([]);
      expect((await host.db.execute("SELECT COUNT(*) AS n FROM bus_messages")).rows[0]?.n).toBe(0);
      expect((await host.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_dm_deliveries")).rows[0]?.n).toBe(0);
      await host.manager.setVisibility("guest", "hidden");
      // The refused delivery ID remains unspent; visible admission still executes exactly once.
      await expect(dm(guest, host, "indistinguishable-0", { toAgentId: "agent-hidden" }))
        .resolves.toMatchObject({ ok: true, messageId: "local-message-1" });
      expect(host.queued).toHaveLength(1);
    } finally { socket.removeListener("message", listener); }
  });
});

describe("visibility add/remove on a real link", () => {
  it("adds and removes atomically, resyncs the peer roster, and drops to none when emptied", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-a", "alpha"); await seed(host, "agent-b", "beta"); await seed(host, "agent-c", "gamma");
    await linked(host, guest, "none");
    await waitFor(async () => (await getPeerLink(guest.db, "host"))?.rosterSynced === true);
    const first = await host.manager.changeVisibility("guest", { add: "alpha,agent-b" });
    expect(first.change.added).toEqual([{ kind: "agent", agentId: "agent-a", name: "alpha" }, { kind: "agent", agentId: "agent-b", name: "beta" }]);
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-a", "agent-b"]));
    const second = await host.manager.changeVisibility("guest", { add: "gamma", remove: "alpha" });
    expect(second.link.visibility).toEqual({ mode: "selected", agentIds: ["agent-b", "agent-c"], groups: [] });
    await waitFor(async () => JSON.stringify(await roster(guest, "host")) === JSON.stringify(["agent-b", "agent-c"]));
    await host.manager.changeVisibility("guest", { remove: "beta gamma" });
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({ mode: "none", agentIds: [] });
    await waitFor(async () => (await roster(guest, "host")).length === 0);
  });

  it("does not lose concurrent additions", async () => {
    const host = await node("host"); const guest = await node("guest");
    const names = ["n0", "n1", "n2", "n3", "n4", "n5"];
    for (const name of names) await seed(host, `agent-${name}`, name);
    await linked(host, guest, "none");
    await Promise.all(names.map(name => host.manager.changeVisibility("guest", { add: name })));
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({
      mode: "selected", agentIds: names.map(name => `agent-${name}`), groups: [],
    });
  });

  it("refuses removal from all without writing, and warns when a group still exposes a removed agent", async () => {
    const host = await node("host"); const guest = await node("guest");
    await seed(host, "agent-a", "alpha"); await seed(host, "agent-b", "beta");
    groups.set("crew", ["agent-a"]);
    await linked(host, guest);
    await expect(host.manager.changeVisibility("guest", { remove: "alpha" }))
      .rejects.toMatchObject({ code: "visibility_is_all", status: 409 });
    expect((await getPeerLink(host.db, "guest"))?.visibility).toEqual({ mode: "all", agentIds: [] });
    await host.manager.setVisibility("guest", "alpha,beta,crew");
    const result = await host.manager.changeVisibility("guest", { remove: "alpha" });
    expect(result.change.removed).toEqual([{ kind: "agent", agentId: "agent-a", name: "alpha" }]);
    expect(result.change.warnings).toEqual(["alpha is still visible via group crew"]);
    await expect(host.manager.changeVisibility("guest", { add: "no-such-group" }))
      .rejects.toMatchObject({ code: "invalid_visibility", status: 400 });
  });
});
